package com.ome.api;

import com.ome.journal.FlushPolicy;
import org.springframework.boot.context.properties.ConfigurationProperties;

@ConfigurationProperties(prefix = "ome")
public class OmeProperties {

    private String journalPath = "./data/engine.wal";
    private FlushPolicy flushPolicy = FlushPolicy.FSYNC_EVERY_BATCH;
    private int inboundQueueCapacity = 16_384;
    private int sequencedQueueCapacity = 16_384;
    private int outboundQueueCapacity = 32_768;
    private int maxBatchSize = 256;
    private Api api = new Api();
    private Projection projection = new Projection();
    private Feed feed = new Feed();

    public String getJournalPath() {
        return journalPath;
    }

    public void setJournalPath(String journalPath) {
        this.journalPath = journalPath;
    }

    public FlushPolicy getFlushPolicy() {
        return flushPolicy;
    }

    public void setFlushPolicy(FlushPolicy flushPolicy) {
        this.flushPolicy = flushPolicy;
    }

    public int getInboundQueueCapacity() {
        return inboundQueueCapacity;
    }

    public void setInboundQueueCapacity(int inboundQueueCapacity) {
        this.inboundQueueCapacity = inboundQueueCapacity;
    }

    public int getSequencedQueueCapacity() {
        return sequencedQueueCapacity;
    }

    public void setSequencedQueueCapacity(int sequencedQueueCapacity) {
        this.sequencedQueueCapacity = sequencedQueueCapacity;
    }

    public int getOutboundQueueCapacity() {
        return outboundQueueCapacity;
    }

    public void setOutboundQueueCapacity(int outboundQueueCapacity) {
        this.outboundQueueCapacity = outboundQueueCapacity;
    }

    public int getMaxBatchSize() {
        return maxBatchSize;
    }

    public void setMaxBatchSize(int maxBatchSize) {
        this.maxBatchSize = maxBatchSize;
    }

    public Api getApi() {
        return api;
    }

    public void setApi(Api api) {
        this.api = api;
    }

    public Projection getProjection() {
        return projection;
    }

    public void setProjection(Projection projection) {
        this.projection = projection;
    }

    public Feed getFeed() {
        return feed;
    }

    public void setFeed(Feed feed) {
        this.feed = feed;
    }

    public static class Api {
        private long requestTimeoutMs = 2000L;

        public long getRequestTimeoutMs() {
            return requestTimeoutMs;
        }

        public void setRequestTimeoutMs(long requestTimeoutMs) {
            this.requestTimeoutMs = requestTimeoutMs;
        }
    }

    public static class Projection {
        private boolean enabled = true;
        private int queueCapacity = 32_768;
        private int batchSize = 256;
        private long retryBackoffMs = 1000L;

        public boolean isEnabled() {
            return enabled;
        }

        public void setEnabled(boolean enabled) {
            this.enabled = enabled;
        }

        public int getQueueCapacity() {
            return queueCapacity;
        }

        public void setQueueCapacity(int queueCapacity) {
            this.queueCapacity = queueCapacity;
        }

        public int getBatchSize() {
            return batchSize;
        }

        public void setBatchSize(int batchSize) {
            this.batchSize = batchSize;
        }

        public long getRetryBackoffMs() {
            return retryBackoffMs;
        }

        public void setRetryBackoffMs(long retryBackoffMs) {
            this.retryBackoffMs = retryBackoffMs;
        }
    }

    public static class Feed {
        private boolean enabled = true;
        private int broadcastQueueCapacity = 32_768;
        private int clientQueueCapacity = 1024;

        public boolean isEnabled() {
            return enabled;
        }

        public void setEnabled(boolean enabled) {
            this.enabled = enabled;
        }

        public int getBroadcastQueueCapacity() {
            return broadcastQueueCapacity;
        }

        public void setBroadcastQueueCapacity(int broadcastQueueCapacity) {
            this.broadcastQueueCapacity = broadcastQueueCapacity;
        }

        public int getClientQueueCapacity() {
            return clientQueueCapacity;
        }

        public void setClientQueueCapacity(int clientQueueCapacity) {
            this.clientQueueCapacity = clientQueueCapacity;
        }
    }
}
