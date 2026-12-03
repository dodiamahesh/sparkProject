package com.de.pgcdc;

import org.junit.jupiter.api.Test;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertTrue;

class TxTrackerTest {

    @Test
    void flushOnlyWhenAllEarlierTransactionsAreInKafka() {
        TxTracker tracker = new TxTracker();
        tracker.begin(100);
        tracker.emitted(100);
        tracker.emitted(100);
        tracker.closed(100);
        tracker.begin(200);
        tracker.emitted(200);
        tracker.closed(200);
        tracker.begin(300);               // still open, no records yet

        tracker.acked(200);               // 200 is in Kafka, but 100 is not complete
        assertNull(tracker.takeFlushable());

        tracker.acked(100);
        tracker.acked(100);
        assertEquals(200L, tracker.takeFlushable());   // 100 and 200 done, 300 still open
        tracker.closed(300);
        assertEquals(300L, tracker.takeFlushable());   // empty transaction (no mapped table)
        assertTrue(tracker.isEmpty());
    }
}
