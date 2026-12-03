package com.de.pgcdc;

import java.util.Map;
import java.util.TreeMap;

/**
 * Knows which source transactions are completely in Kafka, so the replication slot is told
 * "you may free the WAL up to here" (flushed LSN) only for data that can no longer be lost.
 *
 * A transaction (key = its final LSN) is done when its Commit message was read AND Kafka acknowledged
 * every record it produced. Transactions finish in LSN order, so the flushable LSN is the last one of the
 * unbroken run of done transactions from the oldest.
 *
 * emitted / closed are called by the task thread, acked by the producer thread: all methods are synchronized.
 */
public class TxTracker {

    private static final class Tx {
        int pending;
        boolean closed;
    }

    private final TreeMap<Long, Tx> transactions = new TreeMap<>();

    public synchronized void begin(long finalLsn) {
        transactions.computeIfAbsent(finalLsn, k -> new Tx());
    }

    public synchronized void emitted(long finalLsn) {
        transactions.computeIfAbsent(finalLsn, k -> new Tx()).pending++;
    }

    public synchronized void acked(long finalLsn) {
        Tx tx = transactions.get(finalLsn);
        if (tx != null && tx.pending > 0) {
            tx.pending--;
        }
    }

    public synchronized void closed(long finalLsn) {
        transactions.computeIfAbsent(finalLsn, k -> new Tx()).closed = true;
    }

    /** Removes the done transactions at the front and returns the LSN of the last one, or null. */
    public synchronized Long takeFlushable() {
        Long flushable = null;
        while (!transactions.isEmpty()) {
            Map.Entry<Long, Tx> first = transactions.firstEntry();
            if (!first.getValue().closed || first.getValue().pending > 0) {
                break;
            }
            flushable = first.getKey();
            transactions.pollFirstEntry();
        }
        return flushable;
    }

    /** true = every transaction read so far is completely in Kafka. */
    public synchronized boolean isEmpty() {
        return transactions.isEmpty();
    }

    /** After a reconnect the server sends the open transactions again: forget their partial state. */
    public synchronized void dropOpen() {
        transactions.values().removeIf(tx -> !tx.closed && tx.pending == 0);
    }
}
