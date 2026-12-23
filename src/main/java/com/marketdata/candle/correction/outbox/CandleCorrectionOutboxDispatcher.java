package com.marketdata.candle.correction.outbox;

import com.marketdata.candle.model.CandleCorrectionRecord;
import com.marketdata.historical.archive.HistoricalArchiveEventPublisher;
import com.marketdata.instrument.canonical.CanonicalInstrumentIdResolver;
import com.marketdata.instrument.canonical.LiveMarketDataProvider;
import com.marketdata.observability.logging.MdcLoggingContext;
import com.marketdata.observability.tracing.NumericTraceIdAllocator;
import com.marketdata.publishing.kafka.KafkaCandleCorrectionEventPublisher;
import com.marketdata.publishing.kafka.KafkaDurableEventPublisher;
import org.springframework.beans.factory.annotation.Autowired;
import com.marketdata.publishing.model.EventMetadata;
import com.marketdata.publishing.model.EventType;
import com.marketdata.publishing.model.MarketEventEnvelope;
import com.marketdata.publishing.schema.MarketEventSchemaRegistry;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.slf4j.MDC;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.scheduling.annotation.Scheduled;
import org.springframework.stereotype.Component;

import java.util.List;
import java.util.UUID;
import java.util.concurrent.TimeUnit;

/**
 * Durable dispatcher for {@code candle_correction_outbox} rows (rem-4.1).
 *
 * <p>Replaces the previous AFTER_COMMIT fire-and-forget publish: the correction's
 * publish intent is now durably persisted in the same DB transaction as the
 * correction write ({@code CandleCorrectionEngine} -&gt;
 * {@link CandleCorrectionOutboxRepository#insertPending}). This dispatcher is the
 * only thing that ever reads those rows and attempts the actual Kafka/archive
 * publish, via two independent paths:
 *
 * <ul>
 *     <li>{@link #dispatchNow(UUID)} -- an immediate, low-latency "fast path" nudge
 *     invoked by {@code CandleCorrectionPublishingListener} right after commit, for
 *     the overwhelmingly common case where the process does not crash.</li>
 *     <li>{@link #sweepPending()} -- an independent scheduled sweep that finds and
 *     publishes any row still {@code PENDING}/{@code DISPATCHING} after a crash,
 *     restart, or a nudge that failed. This is the actual recovery mechanism: even
 *     if the fast path never runs at all (process died before the AFTER_COMMIT
 *     listener fired), the row survives in Postgres and this sweep finds it.</li>
 * </ul>
 *
 * <p>Delivery semantics are at-least-once, not exactly-once: {@code correctionId}
 * is the stable Kafka partition-ordering/event identity carried through to every
 * downstream consumer, so a duplicate re-dispatch (e.g. the process crashes after
 * a successful Kafka ack but before {@code markPublished} commits) produces a
 * duplicate event with the same {@code correctionId}, which downstream consumers
 * are expected to de-duplicate by -- the same approach already used for the rest
 * of this platform's Kafka publishers (idempotent producer + stable record ids),
 * not a new assumption.</p>
 */
@Component
public class CandleCorrectionOutboxDispatcher {

    private static final Logger log = LoggerFactory.getLogger(CandleCorrectionOutboxDispatcher.class);

    private final CandleCorrectionOutboxRepository outboxRepository;
    private final KafkaCandleCorrectionEventPublisher correctionPublisher;
    @Autowired
    private KafkaDurableEventPublisher finalizedPublisher;
    private final MarketEventSchemaRegistry schemaRegistry;
    private final NumericTraceIdAllocator traceIdAllocator;
    private final CanonicalInstrumentIdResolver canonicalIdResolver;
    private final LiveMarketDataProvider liveProvider;
    private final HistoricalArchiveEventPublisher archiveEventPublisher;
    private final int maxAttempts;
    private final int sweepBatchSize;
    private final long publishAckTimeoutSeconds;
    private final String instanceId;

    public CandleCorrectionOutboxDispatcher(
            CandleCorrectionOutboxRepository outboxRepository,
            KafkaCandleCorrectionEventPublisher correctionPublisher,
            MarketEventSchemaRegistry schemaRegistry,
            NumericTraceIdAllocator traceIdAllocator,
            CanonicalInstrumentIdResolver canonicalIdResolver,
            LiveMarketDataProvider liveProvider,
            HistoricalArchiveEventPublisher archiveEventPublisher,
            @Value("${marketdata.candle.correction.outbox.max-attempts:10}") int maxAttempts,
            @Value("${marketdata.candle.correction.outbox.sweep-batch-size:100}") int sweepBatchSize,
            @Value("${marketdata.candle.correction.outbox.publish-ack-timeout-seconds:10}") long publishAckTimeoutSeconds
    ) {
        this.outboxRepository = outboxRepository;
        this.correctionPublisher = correctionPublisher;
        this.schemaRegistry = schemaRegistry;
        this.traceIdAllocator = traceIdAllocator;
        this.canonicalIdResolver = canonicalIdResolver;
        this.liveProvider = liveProvider;
        this.archiveEventPublisher = archiveEventPublisher;
        this.maxAttempts = maxAttempts;
        this.sweepBatchSize = sweepBatchSize;
        this.publishAckTimeoutSeconds = publishAckTimeoutSeconds;
        this.instanceId = "market-data-service-" + System.getenv().getOrDefault("HOSTNAME", "node-1");
    }

    /**
     * Fast-path nudge: attempts to claim and immediately dispatch exactly one
     * just-committed row. A no-op (not an error) if the row was already claimed or
     * published by a concurrent {@link #sweepPending()} run.
     */
    public void dispatchNow(UUID correctionId) {
        outboxRepository.claimById(correctionId).ifPresent(this::dispatch);
    }

    @Scheduled(fixedDelayString = "${marketdata.candle.correction.outbox.sweep-interval-ms:15000}")
    public void sweepPending() {
        List<CandleCorrectionOutboxEntry> batch = outboxRepository.claimBatch(sweepBatchSize);
        if (batch.isEmpty()) {
            return;
        }
        log.info("Correction outbox sweep claimed {} pending row(s) for dispatch", batch.size());
        for (CandleCorrectionOutboxEntry entry : batch) {
            dispatch(entry);
        }
    }

    private void dispatch(CandleCorrectionOutboxEntry entry) {
        CandleCorrectionRecord record = entry.payload();
        try {
            String traceId = resolveTraceId();
            if (entry.finalizedCandle() != null) {
                var candle = entry.finalizedCandle();
                EventType type = switch (candle.timeFrame()) {
                    case ONE_MINUTE -> EventType.CANDLE_ONE_MINUTE;
                    case FIVE_MINUTE -> EventType.CANDLE_FIVE_MINUTE;
                    case FIFTEEN_MINUTE -> EventType.CANDLE_FIFTEEN_MINUTE;
                    default -> EventType.CANDLE_HIGHER_TIMEFRAME;
                };
                var metadata = stableMetadata(entry, type, candle.instrumentToken(), candle.generatedAt(), traceId);
                var envelope = new MarketEventEnvelope<>(metadata, candle);
                schemaRegistry.validateOrThrow(envelope);
                finalizedPublisher.publish(envelope).get(publishAckTimeoutSeconds, TimeUnit.SECONDS);
                outboxRepository.markPublished(entry.correctionId());
                return;
            }
            String canonicalId = entry.canonicalId() == null
                    ? CanonicalInstrumentIdResolver.interval(canonicalIdResolver, liveProvider.current(), record.instrumentToken(),
                            record.correctedCandle().bucketStartTime(), record.correctedCandle().bucketEndTime()).orElse(null)
                    : entry.canonicalId().toString();
            EventMetadata metadata = "COMMITTED_TICK_RECONSTRUCTION".equals(record.reason())
                    ? stableMetadata(entry, EventType.CANDLE_CORRECTED, record.instrumentToken(), record.appliedAt(), traceId)
                    : EventMetadata.create(EventType.CANDLE_CORRECTED, record.instrumentToken(), traceId, instanceId, canonicalId);

            MarketEventEnvelope<CandleCorrectionRecord> envelope = new MarketEventEnvelope<>(metadata, record);
            schemaRegistry.validateOrThrow(envelope);

            // Synchronous ack wait (unlike the old fire-and-forget listener): only a
            // confirmed broker ack (or an already-durable DLQ-spool fallback inside the
            // publisher itself) justifies marking this row PUBLISHED.
            var receipt = correctionPublisher.publish(envelope).get(publishAckTimeoutSeconds, TimeUnit.SECONDS);

            log.info("Published candle correction {} for token {} ({}): topic={}, partition={}, offset={}",
                    record.correctionId(), record.instrumentToken(), record.timeFrame().getCode(),
                    receipt.topic(), receipt.partition(), receipt.offset());

            // Archive/data-lake publish (Phase 5.2): fire-and-forget by design (never
            // allowed to affect correction outbox outcome), with its own independent
            // disk-spool + replay durability path for Kafka-send failures
            // (HistoricalArchiveSpooler/HistoricalArchiveSpoolReplayEngine). The outbox's
            // job is only to guarantee this call is actually *attempted* at least once,
            // even across a process crash -- not to retry it itself.
            if (!"COMMITTED_TICK_RECONSTRUCTION".equals(record.reason())) {
                archiveEventPublisher.publishCorrectedCandle(record.correctedCandle(), record);
            }

            outboxRepository.markPublished(entry.correctionId());
        } catch (Exception e) {
            log.error("Failed to dispatch candle correction outbox row {} (attempt {}): {}",
                    entry.correctionId(), entry.attemptCount() + 1, e.toString());
            outboxRepository.markFailed(entry.correctionId(), e.toString(), maxAttempts);
        }
    }

    private EventMetadata stableMetadata(CandleCorrectionOutboxEntry entry, EventType type, long token,
                                         java.time.Instant generatedAt, String traceId) {
        return new EventMetadata(entry.correctionId(), type, type.getCurrentSchemaVersion(), token,
                generatedAt, System.nanoTime(), traceId, instanceId, entry.canonicalId().toString());
    }

    private String resolveTraceId() {
        String activeTraceId = MDC.get(MdcLoggingContext.KEY_TRACE_ID);
        return NumericTraceIdAllocator.isValid(activeTraceId) ? activeTraceId : traceIdAllocator.nextId();
    }
}
