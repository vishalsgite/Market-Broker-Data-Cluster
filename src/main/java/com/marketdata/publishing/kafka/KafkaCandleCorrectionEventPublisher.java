package com.marketdata.publishing.kafka;

import com.marketdata.candle.model.CandleCorrectionRecord;
import com.marketdata.config.kafka.KafkaTopicProperties;
import com.marketdata.publishing.circuitbreaker.PublisherCircuitBreaker;
import com.marketdata.publishing.dlq.PublishingDlqHandler;
import com.marketdata.publishing.metrics.PublishedEventType;
import com.marketdata.publishing.metrics.PublishingMetricsRecorder;
import com.marketdata.publishing.model.MarketEventEnvelope;
import com.marketdata.publishing.model.PublishReceipt;
import com.marketdata.observability.tracing.KafkaTraceHeaders;
import org.apache.kafka.clients.producer.ProducerRecord;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.beans.factory.annotation.Qualifier;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.kafka.support.SendResult;
import org.springframework.stereotype.Component;

import java.time.Instant;
import java.util.concurrent.CompletableFuture;

/**
 * Publishes durable {@link CandleCorrectionRecord} events (G2/X2) carrying both the
 * original and corrected OHLCV values, the correction reason, and a stable
 * correction identity for downstream idempotency. Uses the same durable,
 * idempotent, acks=all producer template as finalized candle publication
 * ({@link KafkaDurableEventPublisher}) since corrections carry equivalent
 * financial-data importance.
 */
@Component
public class KafkaCandleCorrectionEventPublisher implements KafkaEventPublisher<CandleCorrectionRecord> {

    private static final Logger log = LoggerFactory.getLogger(KafkaCandleCorrectionEventPublisher.class);

    private final KafkaTemplate<String, Object> kafkaTemplate;
    private final KafkaTopicProperties topicProperties;
    private final PublisherCircuitBreaker circuitBreaker;
    private final PublishingDlqHandler dlqHandler;
    private final PublishingMetricsRecorder metrics;

    public KafkaCandleCorrectionEventPublisher(
            @Qualifier("durableKafkaTemplate") KafkaTemplate<String, Object> kafkaTemplate,
            KafkaTopicProperties topicProperties,
            PublisherCircuitBreaker circuitBreaker,
            PublishingDlqHandler dlqHandler,
            PublishingMetricsRecorder metrics
    ) {
        this.kafkaTemplate = kafkaTemplate;
        this.topicProperties = topicProperties;
        this.circuitBreaker = circuitBreaker;
        this.dlqHandler = dlqHandler;
        this.metrics = metrics;
    }

    @Override
    public CompletableFuture<PublishReceipt> publish(MarketEventEnvelope<CandleCorrectionRecord> envelope) {
        long startNanos = System.nanoTime();
        long token = envelope.metadata().instrumentToken();
        // Same partition-key resolution as the original candle/tick topics so correction
        // events for a given instrument are ordered relative to each other.
        String partitionKey = PartitionKeyResolver.resolve(envelope.metadata(), metrics);
        String targetTopic = topicProperties.candlesCorrected();

        if (!circuitBreaker.allowExecution()) {
            log.error("Correction publisher tripped. Routing candle correction to disk spool! Token: {}, Topic: {}",
                    token, targetTopic);
            dlqHandler.routeToFallback(envelope, new RuntimeException("Circuit breaker open"));
            return CompletableFuture.completedFuture(
                    new PublishReceipt(token, targetTopic, -1, -1, 0, Instant.now())
            );
        }

        ProducerRecord<String, Object> record = new ProducerRecord<>(targetTopic, partitionKey, envelope);
        KafkaTraceHeaders.add(record.headers(), envelope.metadata().traceId());
        record.headers().add("mbdc-candle-scope", "UNVERIFIED_V1".getBytes(java.nio.charset.StandardCharsets.US_ASCII));

        CompletableFuture<SendResult<String, Object>> sendFuture = kafkaTemplate.send(record);

        return sendFuture.handle((result, ex) -> {
            long latencyMicros = (System.nanoTime() - startNanos) / 1_000;

            if (ex != null) {
                circuitBreaker.recordFailure();
                metrics.recordPublishFailed(PublishedEventType.CANDLE_CORRECTION);
                log.error("CRITICAL: Failed to publish candle correction event to Kafka topic [{}]! Spooling to disk.",
                        targetTopic, ex);
                dlqHandler.routeToFallback(envelope, ex);
                throw new RuntimeException("Candle correction publish failed", ex);
            }

            circuitBreaker.recordSuccess();
            metrics.recordPublishSuccess(PublishedEventType.CANDLE_CORRECTION);

            var metadata = result.getRecordMetadata();
            return new PublishReceipt(
                    token,
                    metadata.topic(),
                    metadata.partition(),
                    metadata.offset(),
                    latencyMicros * 1_000,
                    Instant.now()
            );
        });
    }
}
