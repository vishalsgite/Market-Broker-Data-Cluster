package com.marketdata.publishing.kafka;

import com.marketdata.candle.model.CandleBar;
import com.marketdata.candle.model.TimeFrame;
import com.marketdata.config.kafka.KafkaTopicProperties;
import com.marketdata.publishing.circuitbreaker.PublisherCircuitBreaker;
import com.marketdata.publishing.dlq.PublishingDlqHandler;
import com.marketdata.publishing.metrics.PublishedEventType;
import com.marketdata.publishing.metrics.PublishingMetricsRecorder;
import com.marketdata.publishing.model.EventType;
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
public class KafkaDurableEventPublisher implements KafkaEventPublisher<CandleBar> {

    private static final Logger log = LoggerFactory.getLogger(KafkaDurableEventPublisher.class);

    private final KafkaTemplate<String, Object> kafkaTemplate;
    private final KafkaTopicProperties topicProperties;
    private final PublisherCircuitBreaker circuitBreaker;
    private final PublishingDlqHandler dlqHandler;
    private final PublishingMetricsRecorder metrics;

    public KafkaDurableEventPublisher(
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
    public CompletableFuture<PublishReceipt> publish(MarketEventEnvelope<CandleBar> envelope) {
        long startNanos = System.nanoTime();
        long token = envelope.metadata().instrumentToken();
        String partitionKey = PartitionKeyResolver.resolve(envelope.metadata(), metrics);
        String targetTopic = resolveTargetTopic(envelope);

        if (!circuitBreaker.allowExecution()) {
            log.error("Durable publisher tripped. Routing finalized candle to disk spool! Token: {}, Topic: {}",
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
                metrics.recordPublishFailed(PublishedEventType.CANDLE);
                log.error("CRITICAL: Failed to publish durable candle event to Kafka topic [{}]! Spooling to disk.",
                        targetTopic, ex);
                dlqHandler.routeToFallback(envelope, ex);
                throw new RuntimeException("Durable candle publish failed", ex);
            }

            circuitBreaker.recordSuccess();
            metrics.recordPublishSuccess(PublishedEventType.CANDLE);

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

    private String resolveTargetTopic(MarketEventEnvelope<CandleBar> envelope) {
        if (envelope.payload() != null && envelope.payload().timeFrame() != null) {
            TimeFrame tf = envelope.payload().timeFrame();
            if (tf == TimeFrame.FIVE_MINUTE) {
                return topicProperties.candles5m();
            }
            if (tf == TimeFrame.FIFTEEN_MINUTE) {
                return topicProperties.candles15m();
            }
            if (tf == TimeFrame.ONE_MINUTE) {
                return topicProperties.candles1m();
            }
        }

        EventType eventType = envelope.metadata().eventType();
        if (eventType == EventType.CANDLE_FIVE_MINUTE) {
            return topicProperties.candles5m();
        }
        if (eventType == EventType.CANDLE_FIFTEEN_MINUTE) {
            return topicProperties.candles15m();
        }
        if (eventType == EventType.CANDLE_HIGHER_TIMEFRAME) {
            return eventType.getDefaultTopic();
        }
        return topicProperties.candles1m();
    }
}