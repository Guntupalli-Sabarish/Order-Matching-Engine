package com.ome.core;

/**
 * FIFO queue of resting orders at a single tick price, backed by an intrusive doubly-linked list.
 */
public final class PriceLevel {
    private final long price;
    private final Long boxedPrice;
    private OrderNode head;
    private OrderNode tail;
    private long totalQuantity;
    private int orderCount;

    public PriceLevel(long price) {
        this.price = price;
        this.boxedPrice = price;
    }

    public long price() {
        return price;
    }

    Long boxedPrice() {
        return boxedPrice;
    }

    public OrderNode head() {
        return head;
    }

    public OrderNode tail() {
        return tail;
    }

    public long totalQuantity() {
        return totalQuantity;
    }

    public int orderCount() {
        return orderCount;
    }

    public boolean isEmpty() {
        return orderCount == 0;
    }

    public void addLast(OrderNode node) {
        long updatedTotal = Math.addExact(totalQuantity, node.remainingQuantity());
        node.parentLevel = this;
        node.prev = tail;
        node.next = null;
        if (tail == null) {
            head = node;
        } else {
            tail.next = node;
        }
        tail = node;
        totalQuantity = updatedTotal;
        orderCount++;
    }

    /**
     * Removes an arbitrary resting node in O(1) time (used for cancellations).
     */
    public void remove(OrderNode node) {
        if (node.parentLevel != this) {
            throw new IllegalStateException("Order " + node.orderId() + " does not belong to price level " + price);
        }
        totalQuantity -= node.remainingQuantity();
        unlink(node);
    }

    /**
     * Fills {@code fillQuantity} units from the head order without double-subtracting {@code totalQuantity}.
     *
     * @return {@code true} if the head order was completely filled and removed from this level
     */
    public boolean fillHead(long fillQuantity) {
        OrderNode currentHead = head;
        if (currentHead == null) {
            throw new IllegalStateException("Cannot fill from empty price level " + price);
        }
        if (fillQuantity <= 0 || fillQuantity > currentHead.remainingQuantity()) {
            throw new IllegalArgumentException(
                    "Invalid fillQuantity " + fillQuantity + " for remaining " + currentHead.remainingQuantity());
        }
        currentHead.reduceRemainingQuantity(fillQuantity);
        totalQuantity -= fillQuantity;
        if (currentHead.remainingQuantity() == 0) {
            unlink(currentHead);
            return true;
        }
        return false;
    }

    private void unlink(OrderNode node) {
        OrderNode prev = node.prev;
        OrderNode next = node.next;
        if (prev != null) {
            prev.next = next;
        } else {
            head = next;
        }
        if (next != null) {
            next.prev = prev;
        } else {
            tail = prev;
        }
        node.prev = null;
        node.next = null;
        node.parentLevel = null;
        orderCount--;
    }
}
