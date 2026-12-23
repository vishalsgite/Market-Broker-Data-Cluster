package com.marketdata.publishing.kafka;

import com.marketdata.common.models.NormalizedTick;
import com.marketdata.config.kafka.KafkaTopicProperties;
import com.marketdata.publishing.circuitbreaker.CircuitBreakerOpenException;
import com.marketdata.publishing.circuitbreaker.PublisherCircuitBreaker;
import com.marketdata.publishing.dlq.PublishingDlqHandler;
import com.marketdata.publishing.metrics.PublishedEventType;
import com.marketdata.publishing.metrics.PublishingMetricsRecorder;
import com.marketdata.publishing.model.MarketEventEnvelope;
import com.marketdata.publishing.model.PublishReceipt;
import org.apache.kafka.clients.producer.ProducerRecord;
import com.marketdata.observability.tracing.KafkaTraceHeaders;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.beans.factory.annotation.Qualifier;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.kafka.support.SendResult;
import org.springframework.stereotype.Component;

import java.time.Instant;
import java.util.concurrent.CompletableFuture;

@Component
public class KafkaTickEventPublisher implements KafkaEventPublisher<NormalizedTick> {

    private static final Logger log = LoggerFactory.getLogger(KafkaTickEventPublisher.class);

    // Required in the Spring application. Standalone repository fixtures have no live context.
    @org.springframework.beans.factory.annotation.Autowired
    private com.marketdata.connectivity.ownership.LiveGatewayOwnership gateway;

    private final KafkaTemplate<String, Object> kafkaTemplate;
    private final String targetTopic;
    private final PublisherCircuitBreaker circuitBreaker;
    private final PublishingMetricsRecorder metrics;
    private final PublishingDlqHandler dlqHandler;

    public KafkaTickEventPublisher(
            @Qualifier("tickKafkaTemplate") KafkaTemplate<String, Object> kafkaTemplate,
            KafkaTopicProperties topicProperties,
            PublisherCircuitBreaker circuitBreaker,
            PublishingMetricsRecorder metrics,
            PublishingDlqHandler dlqHandler
    ) {
        this.kafkaTemplate = kafkaTemplate;
        this.targetTopic = topicProperties.normalizedTicks();
        this.circuitBreaker = circuitBreaker;
        this.metrics = metrics;
        this.dlqHandler = dlqHandler;
    }

    /** The Kafka future still fails. This exception confirms independent fallback custody. */
    public static final class Spooled extends RuntimeException {
        private final boolean unknownAck;
        private Spooled(Throwable failure, boolean unknownAck) {
            super("Tick retained for replay", failure);
            this.unknownAck = unknownAck;
        }
        public boolean unknownAck() { return unknownAck; }
    }

    @Override
    public CompletableFuture<PublishReceipt> publish(MarketEventEnvelope<NormalizedTick> envelope) {
        if (gateway != null && !gateway.acceptsLiveWork()) {
            return fallback(envelope, new IllegalStateException("Gateway unavailable"), false);
        }
        if (!circuitBreaker.allowExecution()) {
            metrics.recordDroppedDueToCircuitBreaker();
            return fallback(envelope, new CircuitBreakerOpenException("Tick publisher OPEN"), false);
        }
        long startNanos = System.nanoTime();
        var record = new ProducerRecord<String, Object>(targetTopic,
                PartitionKeyResolver.resolve(envelope.metadata(), metrics), envelope);
        KafkaTraceHeaders.add(record.headers(), envelope.metadata().traceId());
        CompletableFuture<SendResult<String, Object>> send;
        try {
            send = java.util.Objects.requireNonNull(kafkaTemplate.send(record));
        } catch (RuntimeException failure) {
            return fallback(envelope, failure, true);
        }
        return send.handle((result, failure) -> {
            long elapsed = System.nanoTime() - startNanos;
            metrics.recordPublishLatency(elapsed / 1_000);
            var metadata = result == null ? null : result.getRecordMetadata();
            if (failure != null || metadata == null || metadata.offset() < 0) {
                return fallback(envelope, failure != null ? failure : new IllegalStateException("Missing Kafka ack"), true);
            }
            circuitBreaker.recordSuccess();
            metrics.recordPublishSuccess(PublishedEventType.TICK);
            return CompletableFuture.completedFuture(new PublishReceipt(envelope.metadata().instrumentToken(),
                    metadata.topic(), metadata.partition(), metadata.offset(), elapsed, Instant.now()));
        }).thenCompose(future -> future);
    }

    private CompletableFuture<PublishReceipt> fallback(MarketEventEnvelope<NormalizedTick> envelope,
                                                       Throwable cause, boolean attempted) {
        if (attempted) circuitBreaker.recordFailure();
        metrics.recordPublishFailed(PublishedEventType.TICK);
        try {
            dlqHandler.routeToFallback(envelope, cause);
            return CompletableFuture.failedFuture(new Spooled(cause, attempted));
        } catch (RuntimeException storageFailure) {
            log.error("CRITICAL tick spool failed event={} cause={}", envelope.metadata().eventId(),
                    storageFailure.getClass().getSimpleName());
            return CompletableFuture.failedFuture(storageFailure);
        }
    }
}
