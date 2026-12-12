package org.black_ixx.playerpoints.manager;

import com.google.common.cache.Cache;
import com.google.common.cache.CacheBuilder;
import java.util.ArrayList;
import java.util.Collections;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.UUID;
import java.util.concurrent.TimeUnit;
import org.black_ixx.playerpoints.models.PendingTransaction;
import org.black_ixx.playerpoints.models.TransactionType;
import org.black_ixx.playerpoints.models.UpdateType;

/**
 * The monitor protects only memory. A dirty balance already includes BOTH the detached
 * writer batch and any later changes. Only clean balances may expire or be refreshed.
 */
final class WalletLedger {

    static final class Change {
        final int expected;
        final PendingTransaction transaction;
        final boolean create;

        Change(int expected, PendingTransaction transaction, boolean create) {
            this.expected = expected;
            this.transaction = transaction;
            this.create = create;
        }
    }

    static final class Snapshot {
        final Integer value;
        final long time = System.nanoTime();
        boolean refreshing;

        Snapshot(Integer value) {
            this.value = value;
        }
    }

    // At most one detached batch and one waiting batch. Reserve both slots for a transfer.
    private static final int MAX_PENDING = 65536;
    private int pendingCount;
    private final Cache<UUID, Snapshot> clean = CacheBuilder.newBuilder()
            .expireAfterAccess(5, TimeUnit.MINUTES).build();
    private final Map<UUID, Integer> dirty = new HashMap<>();
    private Map<UUID, List<Change>> pending = new HashMap<>();
    private boolean accepting;
    private boolean failed;

    synchronized void resume() {
        this.clean.invalidateAll();
        this.accepting = true;
    }

    synchronized void pause() {
        this.accepting = false;
        this.clean.invalidateAll();
    }

    synchronized boolean available() {
        return this.accepting && !this.failed;
    }

    synchronized Integer balance(UUID id) {
        Integer value = this.dirty.get(id);
        if (value != null)
            return value;

        Snapshot cached = this.clean.getIfPresent(id);
        return cached == null ? null : cached.value;
    }

    synchronized int leaderboard(UUID id, int databaseValue) {
        return this.dirty.getOrDefault(id, databaseValue);
    }

    // Snapshot identity is a read ticket. A later write, eviction or reload invalidates it.
    synchronized Snapshot beginRead(UUID id, long maxAge) {
        if (!this.accepting || this.dirty.containsKey(id))
            return null;

        Snapshot snapshot = this.clean.getIfPresent(id);
        if (snapshot == null) {
            snapshot = new Snapshot(null);
            this.clean.put(id, snapshot);
        } else if (snapshot.value != null && (snapshot.refreshing || System.nanoTime() - snapshot.time < maxAge)) {
            return null;
        }
        snapshot.refreshing = true;
        return snapshot;
    }

    synchronized void finishRead(UUID id, Snapshot ticket, Integer stored, int startingBalance) {
        if (this.clean.getIfPresent(id) != ticket)
            return;
        ticket.refreshing = false;
        if (!this.accepting || stored == null)
            return;

        if (stored >= 0) {
            this.clean.put(id, new Snapshot(stored));
        } else if (this.available() && this.pendingCount < MAX_PENDING) {
            PendingTransaction initial = new PendingTransaction(UpdateType.SET, TransactionType.SET,
                    "Starting balance", null, startingBalance);
            this.add(id, initial, startingBalance, true);
        }
    }

    private void add(UUID id, PendingTransaction transaction, int after, boolean create) {
        this.clean.invalidate(id);
        this.dirty.put(id, after);
        this.pending.computeIfAbsent(id, key -> new ArrayList<>()).add(new Change(after, transaction, create));
        this.pendingCount++;
    }

    private static boolean valid(long points) {
        return points >= 0 && points <= Integer.MAX_VALUE;
    }

    synchronized boolean set(UUID id, PendingTransaction transaction) {
        if (!this.available() || this.pendingCount >= MAX_PENDING || !valid(transaction.getAmount()))
            return false;
        this.add(id, transaction, transaction.getAmount(), false);
        return true;
    }

    synchronized boolean offset(UUID id, PendingTransaction transaction) {
        Integer before = this.balance(id);
        if (!this.available() || this.pendingCount >= MAX_PENDING || before == null
                || !valid((long) before + transaction.getAmount()))
            return false;
        this.add(id, transaction, before + transaction.getAmount(), false);
        return true;
    }

    synchronized boolean pay(UUID sender, UUID receiver, int debit, int credit) {
        Integer from = this.balance(sender);
        Integer to = this.balance(receiver);
        if (!this.available() || this.pendingCount > MAX_PENDING - 2 || from == null || to == null
                || debit >= 0 || credit <= 0 || from + debit < 0)
            return false;
        if (sender.equals(receiver))
            to = from + debit;
        if (!valid((long) to + credit))
            return false;

        this.add(sender, new PendingTransaction(UpdateType.OFFSET, TransactionType.PAY_SENDER,
                "Pay", receiver, debit), from + debit, false);
        this.add(receiver, new PendingTransaction(UpdateType.OFFSET, TransactionType.PAY_RECEIVER,
                "Pay", sender, credit), to + credit, false);
        return true;
    }

    synchronized Map<UUID, List<Change>> detach() {
        if (this.pending.isEmpty())
            return Collections.emptyMap();
        Map<UUID, List<Change>> batch = this.pending;
        this.pending = new HashMap<>();
        this.pendingCount = 0;
        return batch;
    }

    synchronized void committed(UUID id, int stored, int expected) {
        List<Change> tail = this.pending.get(id);
        if (tail == null) {
            this.dirty.remove(id);
            this.clean.put(id, new Snapshot(stored));
            return;
        }

        if (stored == expected)
            return;

        // A credit may also have been posted by an external system. Only the tail is outstanding.
        long value = stored;
        for (Change change : tail) {
            PendingTransaction tx = change.transaction;
            value = tx.getUpdateType() == UpdateType.SET ? tx.getAmount() : value + tx.getAmount();
        }
        this.dirty.put(id, (int) Math.max(0, Math.min(Integer.MAX_VALUE, value)));
    }

    synchronized void failed(boolean failed) {
        this.failed = failed;
    }

    synchronized int unsaved() {
        return this.dirty.size();
    }
}
