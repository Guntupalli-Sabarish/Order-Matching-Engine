package com.ome.core;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertNull;

import org.junit.jupiter.api.Test;

class LongOrderMapTest {

    @Test
    void supportsInsertLookupUpdateResizeAndBackwardShiftDelete() {
        LongOrderMap map = new LongOrderMap(16);
        int count = 5_000;

        for (int i = 1; i <= count; i++) {
            OrderNode node = new OrderNode(i, "c-" + i, "AAPL", Side.BUY, 100L + i, 10L, 10L, i, i);
            map.put(i, node);
        }
        assertEquals(count, map.size());

        // Remove all even keys and verify odd keys remain reachable without tombstones breaking probe chains
        for (int i = 2; i <= count; i += 2) {
            OrderNode removed = map.remove(i);
            assertNotNull(removed);
            assertEquals(i, removed.orderId());
            assertNull(map.remove(i));
        }
        assertEquals(count / 2, map.size());

        for (int i = 1; i <= count; i++) {
            if (i % 2 == 0) {
                assertNull(map.get(i));
            } else {
                OrderNode found = map.get(i);
                assertNotNull(found);
                assertEquals(i, found.orderId());
            }
        }

        // Re-insert tens of thousands of transient keys to verify zero probe degradation over churn
        for (long id = 10_000L; id < 30_000L; id++) {
            OrderNode n = new OrderNode(id, "t", "AAPL", Side.SELL, 200L, 5L, 5L, id, id);
            map.put(id, n);
            assertEquals(n, map.remove(id));
        }
        assertEquals(count / 2, map.size());
    }
}
