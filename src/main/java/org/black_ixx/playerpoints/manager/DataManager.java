package org.black_ixx.playerpoints.manager;

import com.google.common.collect.Iterables;
import com.google.common.io.ByteArrayDataOutput;
import com.google.common.io.ByteStreams;
import dev.rosewood.rosegarden.RosePlugin;
import dev.rosewood.rosegarden.database.DataMigration;
import dev.rosewood.rosegarden.database.SQLiteConnector;
import dev.rosewood.rosegarden.manager.AbstractDataManager;
import dev.rosewood.rosegarden.scheduler.task.ScheduledTask;
import java.nio.charset.StandardCharsets;
import java.sql.Connection;
import java.sql.DriverManager;
import java.sql.PreparedStatement;
import java.sql.ResultSet;
import java.sql.SQLException;
import java.sql.Statement;
import java.sql.Types;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collections;
import java.util.HashMap;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.UUID;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicReference;
import java.util.concurrent.locks.ReentrantLock;
import java.util.function.Supplier;
import java.util.logging.Level;
import java.util.stream.Collectors;
import org.black_ixx.playerpoints.config.SettingKey;
import org.black_ixx.playerpoints.database.migrations._1_Create_Tables;
import org.black_ixx.playerpoints.database.migrations._2_Add_Table_Username_Cache;
import org.black_ixx.playerpoints.database.migrations._3_Add_Table_Transaction_Log;
import org.black_ixx.playerpoints.listeners.PointsMessageListener;
import org.black_ixx.playerpoints.models.PendingTransaction;
import org.black_ixx.playerpoints.models.SortedPlayer;
import org.black_ixx.playerpoints.models.TransactionType;
import org.black_ixx.playerpoints.models.UpdateType;
import org.bukkit.Bukkit;
import org.bukkit.entity.Player;
import org.bukkit.event.EventHandler;
import org.bukkit.event.EventPriority;
import org.bukkit.event.Listener;
import org.bukkit.event.player.AsyncPlayerPreLoginEvent;
import org.bukkit.event.player.PlayerJoinEvent;

public class DataManager extends AbstractDataManager implements Listener {

    private ScheduledTask updateTask;
    private ScheduledTask accountUpdateTask;
    private final WalletLedger wallets = new WalletLedger();
    // Only database writers use this lock. Neither a purchase nor a balance read waits on it.
    private final ReentrantLock writer = new ReentrantLock();
    private Map<UUID, List<WalletLedger.Change>> batch;
    private boolean commitUnknown;
    private int failures;
    private volatile boolean running;
    private long cacheNanos;
    private String sqliteUrl;
    private final Map<UUID, String> pendingUsernameUpdates;
    private final Set<String> allAccountNames;
    private boolean isModernSqlite;
    private boolean logTransactions;

    public DataManager(RosePlugin rosePlugin) {
        super(rosePlugin);

        this.pendingUsernameUpdates = new ConcurrentHashMap<>();
        this.allAccountNames = Collections.newSetFromMap(new ConcurrentHashMap<>());

        Bukkit.getPluginManager().registerEvents(this, rosePlugin);
    }

    @Override
    public void reload() {
        super.reload();

        this.cacheNanos = TimeUnit.SECONDS.toNanos(SettingKey.CACHE_DURATION.get());
        this.sqliteUrl = null;
        if (this.databaseConnector instanceof SQLiteConnector) {
            this.databaseConnector.connect(connection -> {
                this.sqliteUrl = connection.getMetaData().getURL();
                // Get SQLite version
                try (Statement stmt = connection.createStatement();
                     ResultSet rs = stmt.executeQuery("SELECT sqlite_version()")) {
                    if (rs.next()) {
                        String version = rs.getString(1);
                        // Parse version to check if it's >= 3.24.0
                        String[] parts = version.split("\\.");
                        int major = Integer.parseInt(parts[0]);
                        int minor = Integer.parseInt(parts[1]);
                        this.isModernSqlite = (major > 3) || (major == 3 && minor >= 24);
                    }
                }
            });
        } else {
            this.isModernSqlite = false;
        }

        this.logTransactions = SettingKey.LOG_TRANSACTIONS.get();
        this.running = true;
        this.wallets.resume();
        this.updateTask = this.rosePlugin.getScheduler().runTaskTimerAsync(this::update, 10L, 10L);
        if (SettingKey.TAB_COMPLETE_SHOW_ALL_PLAYERS.get())
            this.accountUpdateTask = this.rosePlugin.getScheduler().runTaskTimerAsync(this::updateAccountUUIDMaps, 10L, org.black_ixx.playerpoints.config.SettingKey.CACHED_ACCOUNT_LIST_REFRESH_INTERVAL.get() * 20);
    }

    @Override
    public void disable() {
        this.running = false;
        this.wallets.pause();
        if (this.updateTask != null) {
            this.updateTask.cancel();
            this.updateTask = null;
        }

        if (this.accountUpdateTask != null) {
            this.accountUpdateTask.cancel();
            this.accountUpdateTask = null;
        }

        try {
            if (this.writer.tryLock(10, TimeUnit.SECONDS)) {
                try {
                    this.flush();
                    this.flushNames();
                } finally {
                    this.writer.unlock();
                }
            }
        } catch (InterruptedException ex) {
            Thread.currentThread().interrupt();
        } finally {
            int count = this.wallets.unsaved();
            if (count != 0)
                this.rosePlugin.getLogger().severe("Shutdown with " + count + " wallets still unconfirmed!");
            this.pendingUsernameUpdates.clear();
            this.allAccountNames.clear();
            super.disable();
        }
    }

    private void update() {
        if (!this.writer.tryLock())
            return;
        try {
            if (this.running) {
                this.flush();
                this.flushNames();
            }
        } finally {
            this.writer.unlock();
        }
    }

    private void flushNames() {
        if (!this.pendingUsernameUpdates.isEmpty()) {
            Map<UUID, String> names = new HashMap<>(this.pendingUsernameUpdates);
            this.updateCachedUsernames(names);
            names.forEach(this.pendingUsernameUpdates::remove);
        }
    }

    // The caller holds writer, never the wallet monitor. A failed batch stays ahead of newer changes.
    private boolean flush() {
        if (this.commitUnknown)
            return false;
        while (true) {
            if (this.batch == null)
                this.batch = this.wallets.detach();
            if (this.batch.isEmpty()) {
                this.batch = null;
                return true;
            }

            Map<UUID, Integer> balances = new HashMap<>();
            boolean committing = false;
            boolean committed = false;
            try (Connection connection = this.openWriter()) {
                connection.setAutoCommit(false);
                try {
                    this.writeBatch(connection, balances);
                    committing = true;
                    connection.commit();
                    committed = true;
                } catch (SQLException | RuntimeException ex) {
                    try {
                        connection.rollback();
                    } catch (SQLException rollbackError) {
                        ex.addSuppressed(rollbackError);
                    }
                    throw ex;
                }
            } catch (SQLException | RuntimeException ex) {
                if (!committed) {
                    this.commitUnknown = committing;
                    this.wallets.failed(true);
                    if (committing || this.failures++ % 60 == 0 || !this.running)
                        this.rosePlugin.getLogger().log(Level.SEVERE, committing
                                ? "Commit outcome unknown. Wallet changes paused. Reconcile before restart: " + this.batch.keySet()
                                : "Batch not committed. Wallet changes paused until retry.", ex);
                    return false;
                }
                this.rosePlugin.getLogger().log(Level.WARNING, "Connection close failed after commit", ex);
            }

            Map<UUID, List<WalletLedger.Change>> saved = this.batch;
            this.batch = null;
            saved.forEach((id, changes) ->
                    this.wallets.committed(id, balances.get(id), changes.get(changes.size() - 1).expected));
            if (this.failures != 0) {
                this.failures = 0;
                this.rosePlugin.getLogger().info("Retried wallet batch committed. Wallet changes resumed.");
            }
            this.wallets.failed(false);
            if (this.running && SettingKey.BUNGEECORD_SEND_UPDATES.get() && this.rosePlugin.isEnabled()) {
                try {
                    for (UUID id : saved.keySet())
                        this.notifyProxy(id);
                } catch (RuntimeException ex) {
                    this.rosePlugin.getLogger().log(Level.WARNING, "Proxy refresh failed after wallet commit", ex);
                }
            }
            if (this.wallets.available())
                return true;
            // Maintenance and shutdown have closed admission. Drain any remaining tail.
        }
    }

    private Connection openWriter() throws SQLException {
        // RoseGarden shares its SQLite connection and commits after every callback.
        // A private connection prevents unrelated reads from committing half a payment.
        return this.databaseConnector instanceof SQLiteConnector
                ? DriverManager.getConnection(this.sqliteUrl) : this.databaseConnector.connect();
    }

    private <T> T maintenance(Supplier<T> operation) {
        this.writer.lock();
        try {
            this.wallets.pause();
            if (!this.flush())
                throw new IllegalStateException("Cannot edit accounts while wallet changes are unconfirmed");
            return operation.get();
        } finally {
            if (this.running)
                this.wallets.resume();
            this.writer.unlock();
        }
    }

    private void updateAccountUUIDMaps() {
        Set<String> allAccountNames = new HashSet<>();
        this.databaseConnector.connect(connection -> {
            String accountUUIDMapQuery = "SELECT username FROM " + this.getTablePrefix() + "username_cache";
            try (Statement statement = connection.createStatement()) {
                ResultSet result = statement.executeQuery(accountUUIDMapQuery);
                while (result.next())
                    allAccountNames.add(result.getString(1));
            }
        });

        this.allAccountNames.clear();
        this.allAccountNames.addAll(allAccountNames);
    }

    /**
     * @return a set of all account names registered by PlayerPoints, will be empty if tab-complete-show-all-players is false
     */
    public Set<String> getAllAccountNames() {
        return this.allAccountNames;
    }

    @EventHandler(priority = EventPriority.MONITOR)
    public void onPlayerPreLogin(AsyncPlayerPreLoginEvent event) {
        if (event.getLoginResult() == AsyncPlayerPreLoginEvent.Result.ALLOWED)
            this.loadBalance(event.getUniqueId(), true);
    }

    @EventHandler(priority = EventPriority.MONITOR)
    public void onPlayerJoin(PlayerJoinEvent event) {
        Player player = event.getPlayer();
        this.pendingUsernameUpdates.put(player.getUniqueId(), player.getName());
        this.allAccountNames.add(player.getName());
    }

    /**
     * Gets the effective amount of points that a player has (includes pending transactions)
     *
     * @param playerId The player ID to use to get the points
     * @return the effective points value
     */
    public int getEffectivePoints(UUID playerId) {
        this.loadBalance(playerId, false);
        Integer balance = this.wallets.balance(playerId);
        return balance == null ? 0 : balance;
    }

    public int getEffectivePoints(UUID playerId, int points) {
        return this.wallets.leaderboard(playerId, points);
    }

    public void refreshPoints(UUID uuid) {
        if (this.running)
            this.rosePlugin.getScheduler().runTaskAsync(() -> this.loadBalance(uuid, true));
    }

    private void loadBalance(UUID id, boolean force) {
        WalletLedger.Snapshot ticket = this.wallets.beginRead(id, force ? 0 : this.cacheNanos);
        if (ticket == null)
            return;
        if (!force && ticket.value != null && Bukkit.isPrimaryThread()) {
            this.rosePlugin.getScheduler().runTaskAsync(() -> this.readBalance(id, ticket));
        } else {
            this.readBalance(id, ticket);
        }
    }

    private void readBalance(UUID id, WalletLedger.Snapshot ticket) {
        AtomicReference<Integer> stored = new AtomicReference<>();
        try {
            if (!this.running)
                return;
            this.databaseConnector.connect(connection -> {
                String query = "SELECT points FROM " + this.getPointsTableName() + " WHERE " + this.getUuidColumnName() + " = ?";
                try (PreparedStatement statement = connection.prepareStatement(query)) {
                    statement.setString(1, id.toString());
                    try (ResultSet result = statement.executeQuery()) {
                        stored.set(result.next() ? Math.max(0, result.getInt(1)) : -1);
                    }
                }
            });
        } finally {
            this.wallets.finishRead(id, ticket, stored.get(), Math.max(0, SettingKey.STARTING_BALANCE.get()));
        }
    }

    /**
     * Adds a pending transaction to set the player's points to a specified amount
     *
     * @param transactionType The type of transaction
     * @param playerId The Player to set the points of
     * @param sourceDescription The description of how the points were given
     * @param source The UUID source of the points, nullable
     * @param amount The amount to set to
     * @return true if the transaction was successful, false otherwise
     */
    public boolean setPoints(TransactionType transactionType, UUID playerId, String sourceDescription, UUID source, int amount) {
        return this.wallets.set(playerId, new PendingTransaction(UpdateType.SET, transactionType, sourceDescription, source, amount));
    }

    /**
     * Adds a pending transaction to offset the player's points by a specified amount
     *
     * @param transactionType The type of transaction
     * @param playerId The Player to offset the points of
     * @param amount The amount to offset by
     * @return true if the transaction was successful, false otherwise
     */
    public boolean offsetPoints(TransactionType transactionType, UUID playerId, String sourceDescription, UUID source, int amount) {
        this.loadBalance(playerId, false);
        return this.wallets.offset(playerId, new PendingTransaction(UpdateType.OFFSET, transactionType, sourceDescription, source, amount));
    }

    public boolean payPoints(UUID sender, UUID receiver, int debit, int credit) {
        this.loadBalance(sender, false);
        this.loadBalance(receiver, false);
        return this.wallets.pay(sender, receiver, debit, credit);
    }

    private void writeBatch(Connection connection, Map<UUID, Integer> balances) throws SQLException {
        String table = this.getPointsTableName();
        String key = this.getUuidColumnName();
        String insert = "INSERT INTO " + table + " (" + key + ", points) VALUES (?, ?)";
        String set = this.sqliteUrl == null ? insert + " ON DUPLICATE KEY UPDATE points = ?"
                : this.isModernSqlite ? insert + " ON CONFLICT(" + key + ") DO UPDATE SET points = ?"
                : "INSERT OR REPLACE INTO " + table + " (" + key + ", points) VALUES (?, ?)";
        String offset = "UPDATE " + table + " SET points = points + ? WHERE " + key + " = ? AND points BETWEEN ? AND ?";
        String read = "SELECT points FROM " + table + " WHERE " + key + " = ?";
        try (PreparedStatement createRow = connection.prepareStatement(insert);
             PreparedStatement setRow = connection.prepareStatement(set);
             PreparedStatement changeRow = connection.prepareStatement(offset);
             PreparedStatement readRow = connection.prepareStatement(read)) {
            for (Map.Entry<UUID, List<WalletLedger.Change>> entry : this.batch.entrySet()) {
                String uuid = entry.getKey().toString();
                for (WalletLedger.Change change : entry.getValue()) {
                    PendingTransaction tx = change.transaction;
                    int amount = tx.getAmount();
                    if (tx.getUpdateType() == UpdateType.SET) {
                        PreparedStatement statement = change.create ? createRow : setRow;
                        statement.setString(1, uuid);
                        statement.setInt(2, amount);
                        if (!change.create && (this.sqliteUrl == null || this.isModernSqlite))
                            statement.setInt(3, amount);
                        statement.executeUpdate();
                    } else if (amount != 0) {
                        // Never turn a partial deduction into a full debit in the transaction log.
                        changeRow.setInt(1, amount);
                        changeRow.setString(2, uuid);
                        changeRow.setLong(3, Math.max(0L, -(long) amount));
                        changeRow.setInt(4, Integer.MAX_VALUE - Math.max(0, amount));
                        if (changeRow.executeUpdate() != 1)
                            throw new SQLException("Wallet changed outside this writer: " + uuid);
                    }
                    this.logTransaction(connection, entry.getKey(), tx);
                }

                readRow.setString(1, uuid);
                try (ResultSet rows = readRow.executeQuery()) {
                    if (!rows.next())
                        throw new SQLException("Missing wallet: " + uuid);
                    balances.put(entry.getKey(), rows.getInt(1));
                }
            }
        }
    }

    private void notifyProxy(UUID id) {
        Player attachedPlayer = Iterables.getFirst(Bukkit.getOnlinePlayers(), null);
        if (attachedPlayer == null)
            return;
        ByteArrayDataOutput output = ByteStreams.newDataOutput();
        output.writeUTF("Forward");
        output.writeUTF("ONLINE");
        output.writeUTF(PointsMessageListener.REFRESH_SUBCHANNEL);
        byte[] bytes = id.toString().getBytes(StandardCharsets.UTF_8);
        output.writeShort(bytes.length);
        output.write(bytes);
        attachedPlayer.sendPluginMessage(this.rosePlugin, PointsMessageListener.CHANNEL, output.toByteArray());
    }

    public void offsetAllPoints(int amount) {
        this.maintenance(() -> {
            this.offsetAllPointsNow(amount);
            return null;
        });
    }

    private void offsetAllPointsNow(int amount) {
        if (amount == 0)
            return;

        this.databaseConnector.connect(connection -> {
            String function = this.databaseConnector instanceof SQLiteConnector ? "MAX" : "GREATEST";
            String query = "UPDATE " + this.getPointsTableName() + " SET points = " + function + "(0, points + ?)";
            try (PreparedStatement statement = connection.prepareStatement(query)) {
                statement.setInt(1, amount);
                statement.executeUpdate();
            }
        });
    }

    public boolean doesDataExist() {
        AtomicInteger count = new AtomicInteger();
        this.databaseConnector.connect(connection -> {
            try (Statement statement = connection.createStatement()) {
                ResultSet result = statement.executeQuery("SELECT COUNT(*) FROM " + this.getPointsTableName());
                result.next();
                count.set(result.getInt(1));
            }
        });
        return count.get() > 0;
    }

    public List<SortedPlayer> getTopSortedPoints() {
        return this.getTopSortedPoints(null, null);
    }

    public List<SortedPlayer> getTopSortedPoints(Integer limit) {
        return this.getTopSortedPoints(limit, null);
    }

    public List<SortedPlayer> getTopSortedPoints(Integer limit, Integer offset) {
        List<SortedPlayer> players = new ArrayList<>();
        this.databaseConnector.connect(connection -> {
            String query = "SELECT t." + this.getUuidColumnName() + ", username, points FROM " + this.getPointsTableName() + " t " +
                           "LEFT JOIN " + this.getTablePrefix() + "username_cache c ON t." + this.getUuidColumnName() + " = c.uuid " +
                           "ORDER BY points DESC" + (limit != null ? " LIMIT " + limit : "") + (limit != null && offset != null ? " OFFSET " + offset : "");
            try (Statement statement = connection.createStatement()) {
                ResultSet result = statement.executeQuery(query);
                while (result.next()) {
                    UUID uuid = UUID.fromString(result.getString(1));
                    String username = result.getString(2);
                    int pointsValue = this.getEffectivePoints(uuid, result.getInt(3));

                    if (username != null) {
                        if (org.black_ixx.playerpoints.config.SettingKey.SHOW_NON_PLAYER_ACCOUNTS_ON_LEADERBOARDS.get()) {
                            players.add(new SortedPlayer(uuid, username, pointsValue));
                        } else {
                            if (!username.startsWith("*")) {
                                players.add(new SortedPlayer(uuid, username, pointsValue));
                            }
                        }
                    } else {
                        players.add(new SortedPlayer(uuid, pointsValue));
                    }
                }
            }
        });
        return players;
    }

    public int getLeaderboardSize() {
        AtomicInteger size = new AtomicInteger();
        this.databaseConnector.connect(connection -> {
            String query = "SELECT COUNT(*) FROM " + this.getPointsTableName();
            try (Statement statement = connection.createStatement()) {
                ResultSet result = statement.executeQuery(query);
                if (result.next()) {
                    size.set(result.getInt(1));
                }
            }
        });
        return size.get();
    }

    public Map<UUID, Long> getOnlineTopSortedPointPositions() {
        Map<UUID, Long> players = new HashMap<>();
        if (Bukkit.getOnlinePlayers().isEmpty())
            return players;

        String uuidList = Bukkit.getOnlinePlayers().stream().map(Player::getUniqueId).map(x -> "'" + x + "'").collect(Collectors.joining(", "));
        this.databaseConnector.connect(connection -> {
            String tableName = this.getPointsTableName();
            String query = "SELECT t." + this.getUuidColumnName() + ", (SELECT COUNT(*) FROM " + tableName + " x WHERE x.points >= t.points) AS position " +
                           "FROM " + tableName + " t " +
                           "WHERE t." + this.getUuidColumnName() + " IN (" + uuidList + ")";
            try (Statement statement = connection.createStatement()) {
                ResultSet result = statement.executeQuery(query);
                while (result.next()) {
                    UUID uuid = UUID.fromString(result.getString(1));
                    players.put(uuid, result.getLong(2));
                }
            }
        });
        return players;
    }

    public UUID createNonPlayerAccount(String accountName) {
        UUID existing = this.lookupCachedUUID(accountName);
        if (existing != null)
            return existing;

        UUID uuid = UUID.randomUUID();
        this.pendingUsernameUpdates.put(uuid, accountName);
        int startingBalance = org.black_ixx.playerpoints.config.SettingKey.STARTING_BALANCE.get();
        this.setPoints(TransactionType.SET, uuid, "Starting balance", null, startingBalance);
        this.allAccountNames.add(accountName);
        return uuid;
    }

    public void deleteAccount(UUID accountID) {
        this.maintenance(() -> {
            this.deleteAccountNow(accountID);
            return null;
        });
    }

    private void deleteAccountNow(UUID accountID) {
        this.pendingUsernameUpdates.remove(accountID);
        String username = this.lookupCachedUsername(accountID);

        this.databaseConnector.connect(connection -> {
            String usernameDeleteQuery = "DELETE FROM " + this.getPointsTableName() + " WHERE " + this.getUuidColumnName() + " = ?";
            try (PreparedStatement statement = connection.prepareStatement(usernameDeleteQuery)) {
                statement.setString(1, accountID.toString());
                statement.executeUpdate();
            }
            String pointsDeleteQuery = "DELETE FROM " + this.getTablePrefix() + "username_cache WHERE uuid = ?";
            try (PreparedStatement statement = connection.prepareStatement(pointsDeleteQuery)) {
                statement.setString(1, accountID.toString());
                statement.executeUpdate();
            }
        });

        this.allAccountNames.remove(username);
    }

    public void importData(Map<UUID, Integer> data, Map<UUID, String> cachedUsernames) {
        this.maintenance(() -> {
            this.importDataNow(data, cachedUsernames);
            return null;
        });
    }

    private void importDataNow(Map<UUID, Integer> data, Map<UUID, String> cachedUsernames) {
        this.databaseConnector.connect(connection -> {
            String purgeQuery = "DELETE FROM " + this.getPointsTableName();
            try (Statement statement = connection.createStatement()) {
                statement.executeUpdate(purgeQuery);
            }

            String batchInsert = "INSERT INTO " + this.getPointsTableName() + " (" + this.getUuidColumnName() + ", points) VALUES (?, ?)";
            try (PreparedStatement statement = connection.prepareStatement(batchInsert)) {
                for (Map.Entry<UUID, Integer> entry : data.entrySet()) {
                    statement.setString(1, entry.getKey().toString());
                    statement.setInt(2, entry.getValue());
                    statement.addBatch();
                }
                statement.executeBatch();
            }
        });

        if (!cachedUsernames.isEmpty())
            this.updateCachedUsernames(cachedUsernames);
    }

    public boolean importLegacyTable(String tableName) {
        return this.maintenance(() -> this.importLegacyTableNow(tableName));
    }

    private boolean importLegacyTableNow(String tableName) {
        AtomicBoolean value = new AtomicBoolean();
        this.databaseConnector.connect(connection -> {
            try {
                String selectQuery = "SELECT playername, points FROM " + tableName;
                Map<UUID, Integer> points = new HashMap<>();
                try (Statement statement = connection.createStatement()) {
                    ResultSet result = statement.executeQuery(selectQuery);
                    while (result.next()) {
                        UUID uuid = UUID.fromString(result.getString(1));
                        int pointValue = result.getInt(2);
                        points.put(uuid, pointValue);
                    }
                }

                boolean isSqlite = this.databaseConnector instanceof SQLiteConnector;
                String insertQuery;
                if (isSqlite) {
                    insertQuery = "REPLACE INTO " + this.getPointsTableName() + " (" + this.getUuidColumnName() + ", points) VALUES (?, ?)";
                } else {
                    insertQuery = "INSERT INTO " + this.getPointsTableName() + " (" + this.getUuidColumnName() + ", points) VALUES (?, ?) ON DUPLICATE KEY UPDATE points = ?";
                }

                try (PreparedStatement statement = connection.prepareStatement(insertQuery)) {
                    for (Map.Entry<UUID, Integer> entry : points.entrySet()) {
                        statement.setString(1, entry.getKey().toString());
                        statement.setInt(2, entry.getValue());
                        if (!isSqlite)
                            statement.setInt(3, entry.getValue());
                        statement.addBatch();
                    }
                    statement.executeBatch();
                }

                value.set(true);
            } catch (Exception e) {
                value.set(false);
                e.printStackTrace();
            }
        });
        return value.get();
    }

    public void updateCachedUsernames(Map<UUID, String> cachedUsernames) {
        this.databaseConnector.connect(connection -> {
            String query;
            boolean isSqlite = this.databaseConnector instanceof SQLiteConnector;
            if (isSqlite) {
                query = "REPLACE INTO " + this.getTablePrefix() + "username_cache (uuid, username) VALUES (?, ?)";
            } else {
                query = "INSERT INTO " + this.getTablePrefix() + "username_cache (uuid, username) VALUES (?, ?) ON DUPLICATE KEY UPDATE username = ?";
            }

            try (PreparedStatement statement = connection.prepareStatement(query)) {
                for (Map.Entry<UUID, String> entry : cachedUsernames.entrySet()) {
                    statement.setString(1, entry.getKey().toString());
                    statement.setString(2, entry.getValue());
                    if (!isSqlite)
                        statement.setString(3, entry.getValue());
                    statement.addBatch();
                }
                statement.executeBatch();
            }
        });
    }

    public String lookupCachedUsername(UUID uuid) {
        AtomicReference<String> value = new AtomicReference<>();
        this.databaseConnector.connect(connection -> {
            String query = "SELECT username FROM " + this.getTablePrefix() + "username_cache WHERE uuid = ?";
            try (PreparedStatement statement = connection.prepareStatement(query)) {
                statement.setString(1, uuid.toString());
                ResultSet result = statement.executeQuery();
                if (result.next())
                    value.set(result.getString(1));
            }
        });

        String name = value.get();
        if (name == null) {
            return "Unknown";
        } else {
            return name;
        }
    }

    public UUID lookupCachedUUID(String username) {
        AtomicReference<UUID> value = new AtomicReference<>();
        this.databaseConnector.connect(connection -> {
            String query = "SELECT uuid FROM " + this.getTablePrefix() + "username_cache WHERE LOWER(username) = LOWER(?)";
            try (PreparedStatement statement = connection.prepareStatement(query)) {
                statement.setString(1, username);
                ResultSet result = statement.executeQuery();
                if (result.next())
                    value.set(UUID.fromString(result.getString(1)));
            }
        });

        return value.get();
    }

    private void logTransaction(Connection connection, UUID receiver, PendingTransaction transaction) throws SQLException {
        if (!this.logTransactions)
            return;

        String query = "INSERT INTO " + this.getTablePrefix() + "transaction_log (transaction_type, description, source, receiver, amount) VALUES (?, ?, ?, ?, ?)";
        try (PreparedStatement statement = connection.prepareStatement(query)) {
            statement.setString(1, transaction.getTransactionType().name());
            statement.setString(2, transaction.getSourceDescription());
            if (transaction.getSource() == null) {
                statement.setNull(3, Types.VARCHAR);
            } else {
                statement.setString(3, transaction.getSource().toString());
            }
            statement.setString(4, receiver.toString());
            statement.setInt(5, transaction.getAmount());
            statement.executeUpdate();
        }
    }

    private String getPointsTableName() {
        if (org.black_ixx.playerpoints.config.SettingKey.LEGACY_DATABASE_MODE.get()) {
            return org.black_ixx.playerpoints.config.SettingKey.LEGACY_DATABASE_NAME.get();
        } else {
            return super.getTablePrefix() + "points";
        }
    }

    private String getUuidColumnName() {
        if (org.black_ixx.playerpoints.config.SettingKey.LEGACY_DATABASE_MODE.get()) {
            return "playername";
        } else {
            return "uuid";
        }
    }

    @Override
    public List<Supplier<? extends DataMigration>> getDataMigrations() {
        return Arrays.asList(
                _1_Create_Tables::new,
                _2_Add_Table_Username_Cache::new,
                _3_Add_Table_Transaction_Log::new
        );
    }

}
