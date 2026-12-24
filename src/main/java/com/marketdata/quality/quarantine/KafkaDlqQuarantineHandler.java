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
        kafkaTemplate.send(record)
                .whenComplete((result, ex) -> {
                    if (ex != null) {
                        log.error("CRITICAL: Failed to emit quarantined tick to Kafka DLQ! Token: {}. Spooling to disk "
                                        + "to avoid silent loss (Phase 3 zero-silent-loss mandate).",
                                tick.instrumentToken(), ex);
                        QuarantineEnvelope failedEnvelope = envelope.withRecordedFailure(Instant.now());
                        MarketEventEnvelope<QuarantineEnvelope> wrapped = new MarketEventEnvelope<>(metadata, failedEnvelope);
                        try {
                            diskSpooler.spoolToFile(wrapped);
                        } catch (SpoolWriteException spoolFailure) {
                            // Kafka DLQ publish AND the emergency disk spool have both failed:
                            // this quarantined tick has no remaining durability path. Never
                            // silently swallow this (finding D3) -- record a critical metric so
                            // it is alertable even though this is an async best-effort callback
                            // with no caller left to propagate an exception to.
                            metrics.recordSpoolWriteFailure();
                            log.error("CRITICAL: Quarantined tick LOST -- Kafka DLQ publish failed AND fallback disk "
                                            + "spool write failed. Token: {}",
                                    tick.instrumentToken(), spoolFailure);
                        }
                    }
                });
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