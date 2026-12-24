package com.marketdata.historical.archive;

import com.marketdata.config.kafka.KafkaTopicProperties;
import org.apache.kafka.clients.producer.RecordMetadata;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.beans.factory.annotation.Qualifier;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.kafka.support.SendResult;
import org.springframework.scheduling.annotation.Scheduled;
import org.springframework.stereotype.Component;

import java.util.List;
import java.util.UUID;
import java.util.concurrent.TimeUnit;

/**
 * Durable dispatcher for {@code historical_archive_outbox} rows (Batch 2: R1.10/R1.11/R1.12/
 * R1.13), generalizing {@code CandleCorrectionOutboxDispatcher}'s proven dual-path design to
 * ALL data-lake archive publication (historical backfill, live-correction, live-normal-close).
 *
 * <ul>
 *     <li>{@link #dispatchNow(UUID)} -- a low-latency "fast path" nudge, called right after a
 *     row is durably inserted, for the overwhelmingly common no-crash case.</li>
 *     <li>{@link #sweepPending()} -- an independent scheduled sweep that finds and publishes
 *     any row still {@code PENDING}/{@code DISPATCHING} (including one abandoned mid-dispatch
 *     by a crashed worker, per the stale-claim reclaim in
 *     {@link JdbcHistoricalArchiveOutboxRepository}) -- the actual crash-recovery mechanism.</li>
 * </ul>
 *
 * <p>Delivery is at-least-once: {@code logicalEventId} (derived from canonical instrument,
 * provider, timeframe, bucket, source system and revision -- never a random id) is the stable
 * idempotency key every downstream consumer de-duplicates by.</p>
 */
@Component
public class HistoricalArchiveOutboxDispatcher {

    private static final Logger log = LoggerFactory.getLogger(HistoricalArchiveOutboxDispatcher.class);

    private final HistoricalArchiveOutboxRepository outboxRepository;
    private final KafkaTemplate<String, Object> kafkaTemplate;
    private final String archiveTopic;
    private final int maxAttempts;
    private final int sweepBatchSize;
    private final long publishAckTimeoutSeconds;

    public HistoricalArchiveOutboxDispatcher(
            HistoricalArchiveOutboxRepository outboxRepository,
            @Qualifier("durableKafkaTemplate") KafkaTemplate<String, Object> kafkaTemplate,
            KafkaTopicProperties topicProperties,
            @Value("${marketdata.historical.archive.outbox.max-attempts:10}") int maxAttempts,
            @Value("${marketdata.historical.archive.outbox.sweep-batch-size:200}") int sweepBatchSize,
            @Value("${marketdata.historical.archive.outbox.publish-ack-timeout-seconds:10}") long publishAckTimeoutSeconds
    ) {
        this.outboxRepository = outboxRepository;
        this.kafkaTemplate = kafkaTemplate;
        this.archiveTopic = topicProperties.historicalArchive();
        this.maxAttempts = maxAttempts;
        this.sweepBatchSize = sweepBatchSize;
        this.publishAckTimeoutSeconds = publishAckTimeoutSeconds;
    }

    /**
     * Fast-path nudge: attempts to claim and immediately dispatch exactly one just-inserted
     * row. A no-op (not an error) if the row was already claimed/published by a concurrent
     * {@link #sweepPending()} run.
     */
    public void dispatchNow(UUID logicalEventId) {
        outboxRepository.claimByLogicalEventId(logicalEventId).ifPresent(this::dispatch);
    }

    @Scheduled(fixedDelayString = "${marketdata.historical.archive.outbox.sweep-interval-ms:15000}")
    public void sweepPending() {
        List<HistoricalArchiveOutboxEntry> batch = outboxRepository.claimBatch(sweepBatchSize);
        if (batch.isEmpty()) {
            return;
        }
        log.info("Historical archive outbox sweep claimed {} pending row(s) for dispatch", batch.size());
        for (HistoricalArchiveOutboxEntry entry : batch) {
            if (Thread.currentThread().isInterrupted()) return;
            dispatch(entry);
        }
    }

    private void dispatch(HistoricalArchiveOutboxEntry entry) {
        // Earlier sends in this batch may have used the entire lease.
        if (!outboxRepository.renew(entry)) {
            stale(entry, "renewal");
            return;
        }
        HistoricalArchiveRecord event = entry.payload();
        try {
            event.checkCompletion();
            var message = new org.apache.kafka.clients.producer.ProducerRecord<String, Object>(
                    archiveTopic, event.canonicalInstrumentId(), event);
            message.headers().add("mbdc-candle-scope", "UNVERIFIED_V1".getBytes(java.nio.charset.StandardCharsets.US_ASCII));
            SendResult<String, Object> receipt = kafkaTemplate.send(message)
                    .get(publishAckTimeoutSeconds, TimeUnit.SECONDS);
            RecordMetadata metadata = receipt.getRecordMetadata();
            log.debug("Published historical archive event {} (canonical instrument {}, source={}): "
                            + "topic={}, partition={}, offset={}",
                    event.recordId(), event.canonicalInstrumentId(), event.sourceSystem(),
                    metadata.topic(), metadata.partition(), metadata.offset());

            if (!outboxRepository.markPublished(entry)) stale(entry, "acknowledgement");
        } catch (Exception e) {
            log.error("Failed to dispatch historical archive outbox row {} (canonical instrument {}, attempt {}): {}",
                    entry.logicalEventId(), event.canonicalInstrumentId(), entry.attemptCount() + 1, e.getClass().getSimpleName());
            if (e instanceof InterruptedException) Thread.currentThread().interrupt();
            if (!outboxRepository.markFailed(entry, e.getClass().getSimpleName(), maxAttempts)) stale(entry, "failure");
        }
    }

    private static void stale(HistoricalArchiveOutboxEntry entry, String operation) {
        log.warn("Rejected stale archive {} for {} generation {}", operation,
                entry.logicalEventId(), entry.claimGeneration());
    }
}
