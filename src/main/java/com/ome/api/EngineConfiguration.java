package com.ome.api;

import com.ome.engine.EngineConfig;
import com.ome.engine.EngineRuntime;
import java.nio.file.Path;
import java.util.List;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;

@Configuration
public class EngineConfiguration {

    @Bean(destroyMethod = "close")
    public EngineRuntime engineRuntime(OmeProperties properties, List<EngineOutputListener> listeners) {
        EngineConfig config = new EngineConfig(
                Path.of(properties.getJournalPath()),
                properties.getFlushPolicy(),
                properties.getInboundQueueCapacity(),
                properties.getSequencedQueueCapacity(),
                properties.getOutboundQueueCapacity(),
                properties.getMaxBatchSize());
        EngineRuntime runtime = new EngineRuntime(config);
        for (EngineOutputListener listener : listeners) {
            runtime.addOutboundListener(listener);
        }
        runtime.start();
        return runtime;
    }
}
