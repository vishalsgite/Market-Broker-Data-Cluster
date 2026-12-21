package com.marketdata.publishing.dlq;

import com.marketdata.publishing.metrics.PublishingMetricsRecorder;
import com.marketdata.publishing.model.MarketEventEnvelope;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.stereotype.Component;

@Component
public class PublishingDlqHandler {

    private static final Logger log = LoggerFactory.getLogger(PublishingDlqHandler.class);

    private final FallbackDiskSpooler diskSpooler;
    private final PublishingMetricsRecorder metrics;

    public PublishingDlqHandler(FallbackDiskSpooler diskSpooler, PublishingMetricsRecorder metrics) {
        this.diskSpooler = diskSpooler;
        this.metrics = metrics;
    }

    public <T> void routeToFallback(MarketEventEnvelope<T> envelope, Throwable failureReason) {
        log.warn("Diverting dropped market event to fallback spool. Token: {}, EventType: {}, Cause: {}",
                envelope.metadata().instrumentToken(),
                envelope.metadata().eventType(),
                failureReason.getClass().getSimpleName());

        try {
            diskSpooler.spoolToFile(envelope);
        } catch (SpoolWriteException spoolFailure) {
            // Both Kafka publication AND the emergency disk spool have now failed for this
            // event: there is no remaining durability path. This must never be silently
            // swallowed (finding D3) -- surface it as a critical condition and propagate so
            // the caller's publish future completes exceptionally rather than appearing to
            // have been safely recovered.
            metrics.recordSpoolWriteFailure();
            log.error("CRITICAL: Event LOST -- Kafka publish failed AND fallback disk spool write failed. "
                            + "Token: {}, EventType: {}",
                    envelope.metadata().instrumentToken(), envelope.metadata().eventType(), spoolFailure);
            throw spoolFailure;
        }
    }
}