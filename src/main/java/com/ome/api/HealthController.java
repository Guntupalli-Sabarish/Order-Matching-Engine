package com.ome.api;

import com.ome.engine.EngineRuntime;
import com.ome.projection.PostgresProjector;
import java.util.LinkedHashMap;
import java.util.Map;
import org.springframework.beans.factory.ObjectProvider;
import org.springframework.http.HttpStatus;
import org.springframework.http.ResponseEntity;
import org.springframework.web.bind.annotation.GetMapping;
import org.springframework.web.bind.annotation.RestController;

@RestController
public class HealthController {

    private final EngineRuntime engineRuntime;
    private final ObjectProvider<PostgresProjector> projectorProvider;

    public HealthController(
            EngineRuntime engineRuntime,
            ObjectProvider<PostgresProjector> projectorProvider) {
        this.engineRuntime = engineRuntime;
        this.projectorProvider = projectorProvider;
    }

    @GetMapping("/health")
    public ResponseEntity<Map<String, Object>> health() {
        boolean healthy = engineRuntime.isHealthy();
        Map<String, Object> body = new LinkedHashMap<>();
        body.put("status", healthy ? "UP" : "DOWN");
        body.put("lastSeq", engineRuntime.lastSeq());
        Throwable failure = engineRuntime.fatalFailure();
        if (failure != null) {
            body.put("error", failure.getMessage());
        }
        PostgresProjector projector = projectorProvider.getIfAvailable();
        if (projector != null) {
            body.put("projectorHealthy", projector.isHealthy());
            body.put("projectorLastAppliedSeq", projector.lastAppliedSeq());
            if (projector.lastError() != null) {
                body.put("projectorError", projector.lastError());
            }
        }
        return ResponseEntity.status(healthy ? HttpStatus.OK : HttpStatus.SERVICE_UNAVAILABLE).body(body);
    }
}
