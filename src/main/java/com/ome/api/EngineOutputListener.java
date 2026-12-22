package com.ome.api;

import com.ome.engine.EngineOutput;
import java.util.function.Consumer;

/**
 * Marker interface for Spring-managed non-blocking outbound event consumers
 * (e.g. PostgreSQL projector and WebSocket market data feed).
 */
@FunctionalInterface
public interface EngineOutputListener extends Consumer<EngineOutput> {
}
