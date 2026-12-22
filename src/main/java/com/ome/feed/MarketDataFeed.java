package com.ome.feed;

import com.fasterxml.jackson.core.JsonProcessingException;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.ome.api.EngineOutputListener;
import com.ome.api.OmeProperties;
import com.ome.core.LevelDelta;
import com.ome.engine.EngineEvent;
import com.ome.engine.EngineOutput;
import jakarta.annotation.PostConstruct;
import jakarta.annotation.PreDestroy;
import java.io.Closeable;
import java.util.concurrent.ArrayBlockingQueue;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicLong;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.autoconfigure.condition.ConditionalOnProperty;
import org.springframework.stereotype.Component;
import org.springframework.web.socket.WebSocketSession;

/**
 * Asynchronous WebSocket market data feed fanning out {@code TRADE} and {@code BOOK_DELTA} events.
 *
 * <p>Consumes from a bounded queue off the matching thread and pushes into per-client bounded queues.
 * Clients that fall behind are dropped asynchronously with {@code CloseStatus.POLICY_VIOLATION}.
 */
@Component
@ConditionalOnProperty(name = "ome.feed.enabled", havingValue = "true", matchIfMissing = true)
public class MarketDataFeed implements EngineOutputListener, Closeable {

    private static final Logger log = LoggerFactory.getLogger(MarketDataFeed.class);

    private final ObjectMapper objectMapper;
    private final ArrayBlockingQueue<EngineOutput> broadcastQueue;
    private final int clientQueueCapacity;
    private final CopyOnWriteArrayList<ClientFeedSession> sessions = new CopyOnWriteArrayList<>();

    private final AtomicBoolean running = new AtomicBoolean(false);
    private final AtomicLong droppedSlowClientsCount = new AtomicLong(0L);
    private final AtomicLong droppedBroadcastEventsCount = new AtomicLong(0L);
    private final AtomicLong publishedMessageCount = new AtomicLong(0L);

    private Thread broadcasterThread;

    @Autowired
    public MarketDataFeed(OmeProperties properties, ObjectMapper objectMapper) {
        this(
                properties.getFeed().getBroadcastQueueCapacity(),
                properties.getFeed().getClientQueueCapacity(),
                objectMapper);
    }

    public MarketDataFeed(int broadcastQueueCapacity, int clientQueueCapacity, ObjectMapper objectMapper) {
        if (broadcastQueueCapacity <= 0 || clientQueueCapacity <= 0) {
            throw new IllegalArgumentException("Feed queue capacities must be > 0");
        }
        this.objectMapper = objectMapper;
        this.broadcastQueue = new ArrayBlockingQueue<>(broadcastQueueCapacity);
        this.clientQueueCapacity = clientQueueCapacity;
    }

    @PostConstruct
    public void start() {
        if (!running.compareAndSet(false, true)) {
            return;
        }
        broadcasterThread = new Thread(this::runBroadcasterLoop, "ome-ws-broadcaster");
        broadcasterThread.setDaemon(true);
        broadcasterThread.start();
    }

    @Override
    public void accept(EngineOutput output) {
        if (output.duplicate()) {
            return;
        }
        if (output.events().isEmpty() && output.levelDeltas().isEmpty()) {
            return;
        }
        if (!broadcastQueue.offer(output)) {
            droppedBroadcastEventsCount.incrementAndGet();
        }
    }

    public void registerSession(WebSocketSession session, String symbolFilter) {
        String normalized = (symbolFilter == null || symbolFilter.isBlank())
                ? null
                : symbolFilter.trim().toUpperCase(java.util.Locale.ROOT);
        ClientFeedSession[] holder = new ClientFeedSession[1];
        ClientFeedSession client = new ClientFeedSession(
                session,
                normalized,
                clientQueueCapacity,
                () -> {
                    if (holder[0] != null) {
                        sessions.remove(holder[0]);
                    }
                });
        holder[0] = client;
        sessions.add(client);
    }

    public void unregisterSession(WebSocketSession session) {
        for (ClientFeedSession client : sessions) {
            if (client.session().getId().equals(session.getId())) {
                sessions.remove(client);
                client.close();
            }
        }
    }

    private void runBroadcasterLoop() {
        while (running.get() || !broadcastQueue.isEmpty()) {
            try {
                EngineOutput output = broadcastQueue.poll(100, TimeUnit.MILLISECONDS);
                if (output == null) {
                    continue;
                }
                if (sessions.isEmpty()) {
                    continue;
                }
                for (EngineEvent event : output.events()) {
                    if (event instanceof EngineEvent.TradeEvent te) {
                        FeedMessage.TradeMessage msg = FeedMessage.TradeMessage.from(te.trade());
                        broadcastMessage(msg);
                    }
                }
                for (LevelDelta delta : output.levelDeltas()) {
                    FeedMessage.BookDeltaMessage msg =
                            FeedMessage.BookDeltaMessage.from(delta, output.seq(), output.timestamp());
                    broadcastMessage(msg);
                }
            } catch (InterruptedException e) {
                if (!running.get()) {
                    Thread.currentThread().interrupt();
                    break;
                }
            } catch (Exception e) {
                log.debug("Market data broadcast error: {}", e.getMessage());
            }
        }
    }

    private void broadcastMessage(FeedMessage message) {
        String json;
        try {
            json = objectMapper.writeValueAsString(message);
        } catch (JsonProcessingException e) {
            log.warn("Failed to serialize feed message seq={}: {}", message.seq(), e.getMessage());
            return;
        }

        publishedMessageCount.incrementAndGet();
        for (ClientFeedSession client : sessions) {
            if (!client.matchesSymbol(message.symbol())) {
                continue;
            }
            if (client.isClosed()) {
                sessions.remove(client);
                client.close();
                continue;
            }
            if (!client.tryEnqueue(json)) {
                if (sessions.remove(client)) {
                    droppedSlowClientsCount.incrementAndGet();
                }
                client.dropAsSlowClient();
            }
        }
    }

    public int activeClientCount() {
        return sessions.size();
    }

    public long droppedSlowClientsCount() {
        return droppedSlowClientsCount.get();
    }

    public long droppedBroadcastEventsCount() {
        return droppedBroadcastEventsCount.get();
    }

    public long publishedMessageCount() {
        return publishedMessageCount.get();
    }

    @PreDestroy
    @Override
    public void close() {
        running.set(false);
        if (broadcasterThread != null) {
            broadcasterThread.interrupt();
            try {
                broadcasterThread.join(5_000L);
            } catch (InterruptedException e) {
                Thread.currentThread().interrupt();
            }
        }
        for (ClientFeedSession client : sessions) {
            client.close();
        }
        sessions.clear();
    }
}
