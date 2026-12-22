package com.ome.feed;

import java.net.URI;
import org.springframework.boot.autoconfigure.condition.ConditionalOnProperty;
import org.springframework.stereotype.Component;
import org.springframework.web.socket.CloseStatus;
import org.springframework.web.socket.WebSocketSession;
import org.springframework.web.socket.handler.TextWebSocketHandler;

@Component
@ConditionalOnProperty(name = "ome.feed.enabled", havingValue = "true", matchIfMissing = true)
public class MarketDataWebSocketHandler extends TextWebSocketHandler {

    private final MarketDataFeed feed;

    public MarketDataWebSocketHandler(MarketDataFeed feed) {
        this.feed = feed;
    }

    @Override
    public void afterConnectionEstablished(WebSocketSession session) {
        String symbol = extractSymbolQueryParam(session.getUri());
        feed.registerSession(session, symbol);
    }

    @Override
    public void afterConnectionClosed(WebSocketSession session, CloseStatus status) {
        feed.unregisterSession(session);
    }

    @Override
    public void handleTransportError(WebSocketSession session, Throwable exception) {
        feed.unregisterSession(session);
    }

    static String extractSymbolQueryParam(URI uri) {
        if (uri == null || uri.getRawQuery() == null) {
            return null;
        }
        for (String pair : uri.getRawQuery().split("&")) {
            int eq = pair.indexOf('=');
            if (eq <= 0) {
                continue;
            }
            String key = pair.substring(0, eq);
            if ("symbol".equalsIgnoreCase(key)) {
                String value = pair.substring(eq + 1);
                return value.isBlank() ? null : value;
            }
        }
        return null;
    }
}
