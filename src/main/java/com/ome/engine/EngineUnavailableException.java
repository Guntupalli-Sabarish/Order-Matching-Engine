package com.ome.engine;

/**
 * Thrown when the engine is shut down or has halted due to a fatal pipeline thread failure.
 */
public class EngineUnavailableException extends RuntimeException {

    public EngineUnavailableException(String message) {
        super(message);
    }

    public EngineUnavailableException(String message, Throwable cause) {
        super(message, cause);
    }
}
