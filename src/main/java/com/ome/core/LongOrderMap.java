package com.ome.core;

/**
 * Open-addressing primitive {@code long -> OrderNode} hash table with backward-shift deletion.
 * Eliminates {@link Long} boxing and {@code HashMap$Node} allocations on the matching hot path.
 */
final class LongOrderMap {

    private long[] keys;
    private OrderNode[] values;
    private int mask;
    private int size;
    private int resizeThreshold;

    LongOrderMap(int initialCapacity) {
        int cap = 16;
        while (cap < initialCapacity) {
            cap <<= 1;
        }
        this.keys = new long[cap];
        this.values = new OrderNode[cap];
        this.mask = cap - 1;
        this.resizeThreshold = cap >>> 1; // 0.50 load factor keeps probe chains ~1 slot
    }

    int size() {
        return size;
    }

    OrderNode get(long key) {
        int idx = slotIndex(key);
        while (true) {
            OrderNode val = values[idx];
            if (val == null) {
                return null;
            }
            if (keys[idx] == key) {
                return val;
            }
            idx = (idx + 1) & mask;
        }
    }

    void put(long key, OrderNode value) {
        int idx = slotIndex(key);
        while (true) {
            OrderNode existing = values[idx];
            if (existing == null) {
                keys[idx] = key;
                values[idx] = value;
                if (++size >= resizeThreshold) {
                    rehash(keys.length << 1);
                }
                return;
            }
            if (keys[idx] == key) {
                values[idx] = value;
                return;
            }
            idx = (idx + 1) & mask;
        }
    }

    OrderNode remove(long key) {
        int idx = slotIndex(key);
        while (true) {
            OrderNode existing = values[idx];
            if (existing == null) {
                return null;
            }
            if (keys[idx] == key) {
                size--;
                shiftDelete(idx);
                return existing;
            }
            idx = (idx + 1) & mask;
        }
    }

    private void shiftDelete(int freeSlot) {
        int free = freeSlot;
        int cur = (free + 1) & mask;
        while (values[cur] != null) {
            int home = slotIndex(keys[cur]);
            if ((cur > free && (home <= free || home > cur))
                    || (cur < free && (home <= free && home > cur))) {
                keys[free] = keys[cur];
                values[free] = values[cur];
                free = cur;
            }
            cur = (cur + 1) & mask;
        }
        keys[free] = 0L;
        values[free] = null;
    }

    private void rehash(int newCapacity) {
        long[] oldKeys = keys;
        OrderNode[] oldValues = values;

        keys = new long[newCapacity];
        values = new OrderNode[newCapacity];
        mask = newCapacity - 1;
        resizeThreshold = newCapacity >>> 1;

        for (int i = 0; i < oldValues.length; i++) {
            OrderNode val = oldValues[i];
            if (val != null) {
                long k = oldKeys[i];
                int idx = slotIndex(k);
                while (values[idx] != null) {
                    idx = (idx + 1) & mask;
                }
                keys[idx] = k;
                values[idx] = val;
            }
        }
    }

    private int slotIndex(long key) {
        long h = key * 0x9E3779B97F4A7C15L;
        h ^= (h >>> 32);
        return ((int) h) & mask;
    }
}
