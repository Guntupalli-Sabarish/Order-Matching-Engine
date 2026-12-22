package com.ome.engine;

import com.ome.core.OrderType;
import com.ome.core.Side;
import java.util.concurrent.ArrayBlockingQueue;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.atomic.AtomicLong;

/**
 * Thread-safe entry point for submitting commands into the bounded inbound queue.
 * Tracks pending {@link CompletableFuture} instances by {@code requestId}.
 */
public final class CommandGateway {

    private final ArrayBlockingQueue<EngineCommand> inboundQueue;
    private final ConcurrentHashMap<Long, CompletableFuture<EngineOutput>> pendingFutures =
            new ConcurrentHashMap<>();
    private final AtomicLong requestIds = new AtomicLong(1L);
    private volatile boolean accepting = true;

    public CommandGateway(ArrayBlockingQueue<EngineCommand> inboundQueue) {
        this.inboundQueue = inboundQueue;
    }

    public CompletableFuture<EngineOutput> submitOrder(
            String clientOrderId,
            String symbol,
            Side side,
            OrderType orderType,
            long price,
            long quantity) {
        long requestId = requestIds.getAndIncrement();
        EngineCommand.SubmitOrderCommand cmd = new EngineCommand.SubmitOrderCommand(
                requestId, clientOrderId, symbol, side, orderType, price, quantity);
        return enqueue(requestId, cmd);
    }

    public CompletableFuture<EngineOutput> cancelOrder(long orderId) {
        long requestId = requestIds.getAndIncrement();
        EngineCommand.CancelOrderCommand cmd = new EngineCommand.CancelOrderCommand(requestId, orderId);
        return enqueue(requestId, cmd);
    }

    private CompletableFuture<EngineOutput> enqueue(long requestId, EngineCommand cmd) {
        if (!accepting) {
            throw new QueueFullException("Engine is shutting down");
        }
        CompletableFuture<EngineOutput> future = new CompletableFuture<>();
        pendingFutures.put(requestId, future);
        if (!inboundQueue.offer(cmd)) {
            pendingFutures.remove(requestId);
            throw new QueueFullException("Command queue is full (capacity=" + inboundQueue.remainingCapacity()
                    + " remaining)");
        }
        return future;
    }

    public void complete(EngineOutput output) {
        CompletableFuture<EngineOutput> future = pendingFutures.remove(output.requestId());
        if (future != null) {
            future.complete(output);
        }
    }

    public void cancelPending(long requestId) {
        pendingFutures.remove(requestId);
    }

    public void stopAccepting() {
        accepting = false;
    }

    public void failAllPending(Throwable cause) {
        pendingFutures.forEach((id, future) -> {
            if (pendingFutures.remove(id, future)) {
                future.completeExceptionally(cause);
            }
        });
    }

    public int pendingCount() {
        return pendingFutures.size();
    }

    public int queueSize() {
        return inboundQueue.size();
    }
}
