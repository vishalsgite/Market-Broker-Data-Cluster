package com.marketdata.quality.quarantine;

import com.marketdata.common.constants.MarketTimeConstants;
import com.marketdata.common.models.NormalizedTick;
import com.marketdata.config.kafka.KafkaTopicProperties;
import com.marketdata.instrument.canonical.CanonicalInstrumentIdResolver;
import com.marketdata.instrument.canonical.LiveMarketDataProvider;
import com.marketdata.instrument.canonical.ProviderName;
import com.marketdata.publishing.dlq.FallbackDiskSpooler;
import com.marketdata.publishing.dlq.SpoolWriteException;
import com.marketdata.publishing.kafka.PartitionKeyResolver;
import com.marketdata.publishing.metrics.PublishingMetricsRecorder;
import com.marketdata.publishing.model.EventMetadata;
import com.marketdata.publishing.model.EventType;
import com.marketdata.publishing.model.MarketEventEnvelope;
import com.marketdata.quality.model.QualityViolationRecord;
import com.marketdata.quality.model.QualityViolationType;
import com.marketdata.quality.model.QuarantineEnvelope;
import com.marketdata.quality.model.ValidationSeverity;
import com.marketdata.observability.tracing.KafkaTraceHeaders;
import org.apache.kafka.clients.producer.ProducerRecord;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.beans.factory.annotation.Qualifier;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.stereotype.Component;

import java.time.Instant;
import java.util.List;
import java.util.UUID;
import java.util.concurrent.atomic.AtomicLongArray;

@Component
public class KafkaDlqQuarantineHandler implements QuarantineHandler {

    private static final Logger log = LoggerFactory.getLogger(KafkaDlqQuarantineHandler.class);
    private static final long LOG_INTERVAL_MS = 60_000L;
    /** Fixed, structurally-valid placeholder trace id for spooled quarantine envelopes -- this
     * path is a last-resort disk fallback, not a live trace, so a stable sentinel (rather than
     * a Redis-backed {@code NumericTraceIdAllocator} call on the quarantine hot path) is used. */
    private static final String SPOOL_TRACE_ID = "0000000000";

    private final KafkaTemplate<String, Object> kafkaTemplate;
    private final String dlqTopic;
    private final CanonicalInstrumentIdResolver canonicalIdResolver;
    private final LiveMarketDataProvider liveProvider;
    private final PublishingMetricsRecorder metrics;
    private final FallbackDiskSpooler diskSpooler;
    private final AtomicLongArray lastReasonLogMillis = new AtomicLongArray(QualityViolationType.values().length);

    @org.springframework.beans.factory.annotation.Autowired(required=false)
    private com.marketdata.candle.reconstruction.ReviewStore reviews;

    public KafkaDlqQuarantineHandler(
            @Qualifier("durableKafkaTemplate") KafkaTemplate<String, Object> kafkaTemplate,
            KafkaTopicProperties topicProperties,
            CanonicalInstrumentIdResolver canonicalIdResolver,
            LiveMarketDataProvider liveProvider,
            PublishingMetricsRecorder metrics,
            FallbackDiskSpooler diskSpooler
    ) {
        this.kafkaTemplate = kafkaTemplate;
        this.dlqTopic = topicProperties.qualityDlq();
        this.canonicalIdResolver = canonicalIdResolver;
        this.liveProvider = liveProvider;
        this.metrics = metrics;
        this.diskSpooler = diskSpooler;
    }

    @Override
    public void handleQuarantine(NormalizedTick tick, List<QualityViolationRecord> violations, String pipelineSource) {
        ProviderName provider = liveProvider.legacySource();
        String canonicalId = CanonicalInstrumentIdResolver.captured(canonicalIdResolver, provider, tick).orElse(null);
        QuarantineEnvelope envelope = QuarantineEnvelope.create(
                UUID.randomUUID(),
                tick.instrumentToken(),
                Instant.now(),
                tick,
                violations,
                pipelineSource,
                provider.name(),
                canonicalId
        );

        if (reviews != null) {
            try { reviews.retain(envelope); }
            catch (RuntimeException failure) {
                // The immutable original still has to reach its existing DLQ/spool.
                log.error("Quarantine {} unavailable for financial review ({})",
                        envelope.quarantineId(),failure.getClass().getSimpleName());
            }
        }
        EventMetadata metadata = new EventMetadata(
                envelope.quarantineId(),
                EventType.QUALITY_QUARANTINE,
                EventType.QUALITY_QUARANTINE.getCurrentSchemaVersion(),
                tick.instrumentToken(),
                envelope.quarantinedAt(),
                System.nanoTime(),
                SPOOL_TRACE_ID,
                pipelineSource,
                canonicalId
        );

        String partitionKey = PartitionKeyResolver.resolve(metadata, metrics);

        violations.stream().filter(v -> v.severity() == ValidationSeverity.CRITICAL).findFirst()
                .ifPresent(reason -> logQuarantineSample(tick, reason));

        // Async non-blocking write to Kafka DLQ
        ProducerRecord<String, Object> record = new ProducerRecord<>(dlqTopic, partitionKey, envelope);
        KafkaTraceHeaders.add(record.headers(), null);
        java.util.concurrent.CompletableFuture<?> pending;
        try {
            pending = kafkaTemplate.send(record);
        } catch (RuntimeException refused) {
            // Metadata, serialization or producer admission can fail before there is a future.
            retainFailure(metadata, envelope, refused, true);
            return;
        }
        pending.whenComplete((result, failure) -> {
            if (failure != null) retainFailure(metadata, envelope, failure, false);
        });
    }

    private void retainFailure(EventMetadata metadata, QuarantineEnvelope envelope,
                               Throwable failure, boolean callerPresent) {
        log.error("Failed to emit quarantined tick to Kafka DLQ. Spooling token {} ({})",
                envelope.instrumentToken(), failure.getClass().getSimpleName());
        try {
            diskSpooler.spoolToFile(new MarketEventEnvelope<>(metadata, envelope.withRecordedFailure(Instant.now())));
        } catch (SpoolWriteException unavailable) {
            metrics.recordSpoolWriteFailure();
            log.error("CRITICAL: Quarantine unavailable in Kafka and disk spool for token {}",
                    envelope.instrumentToken(), unavailable);
            if (callerPresent) throw unavailable;
        }
    }

    private void logQuarantineSample(NormalizedTick tick, QualityViolationRecord reason) {
        int index = reason.violationType().ordinal();
        long now = System.currentTimeMillis();
        long last = lastReasonLogMillis.get(index);
        if (last != 0 && now - last < LOG_INTERVAL_MS) {
            return;
        }
        if (!lastReasonLogMillis.compareAndSet(index, last, now)) {
            return;
        }
        log.warn("Quarantine sample reason={} instrumentToken={} observed={} threshold={} exchangeTimestamp={} timestampSource={} ingressTimestamp={} ingressDateIST={}",
                reason.violationType(), tick.instrumentToken(), reason.observedValue(), reason.thresholdValue(),
                tick.exchangeTimestamp(), tick.timestampSource(), tick.systemIngressTimestamp(),
                tick.systemIngressTimestamp().atZone(MarketTimeConstants.IST_ZONE_ID).toLocalDate());
    }
}