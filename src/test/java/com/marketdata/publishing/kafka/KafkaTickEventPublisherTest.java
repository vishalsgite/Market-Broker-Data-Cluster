package com.marketdata.publishing.kafka;

import com.marketdata.common.models.NormalizedTick;
import com.marketdata.config.kafka.KafkaTopicProperties;
import com.marketdata.normalization.model.TimestampSource;
import com.marketdata.publishing.circuitbreaker.PublisherCircuitBreaker;
import com.marketdata.publishing.dlq.PublishingDlqHandler;
import com.marketdata.publishing.metrics.PublishedEventType;
import com.marketdata.publishing.metrics.PublishingMetricsRecorder;
import com.marketdata.publishing.model.EventMetadata;
import com.marketdata.publishing.model.EventType;
import com.marketdata.publishing.model.MarketEventEnvelope;
import org.apache.kafka.clients.producer.ProducerRecord;
import org.apache.kafka.clients.producer.RecordMetadata;
import org.apache.kafka.common.TopicPartition;
import org.junit.jupiter.api.Test;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.kafka.support.SendResult;

import java.math.BigDecimal;
import java.time.Clock;
import java.time.Instant;
import java.util.concurrent.CompletableFuture;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertSame;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;
import org.mockito.ArgumentCaptor;

class KafkaTickEventPublisherTest {

    @Test
    void stalePublisherRetainsTheOriginalWithoutCallingKafka() {
        @SuppressWarnings("unchecked")
        KafkaTemplate<String, Object> kafka = mock(KafkaTemplate.class);
        var dlq = mock(PublishingDlqHandler.class);
        var publisher = new KafkaTickEventPublisher(kafka,
                new KafkaTopicProperties("marketdata.ticks.normalized", "1m", "dlq", "events"),
                new PublisherCircuitBreaker(3, 1000, Clock.systemUTC()), mock(PublishingMetricsRecorder.class), dlq);
        org.springframework.test.util.ReflectionTestUtils.setField(publisher, "gateway",
                mock(com.marketdata.connectivity.ownership.LiveGatewayOwnership.class));
        var tick = NormalizedTick.withoutDepth(12345L, Instant.parse("2026-11-08T10:00:00Z"), BigDecimal.TEN,
                1, 10L, BigDecimal.TEN, null, null, null, null, TimestampSource.MISSING);
        var original = new MarketEventEnvelope<>(
                EventMetadata.create(EventType.TICK_NORMALIZED, 12345L, "1234567890", "fixture"),tick);
        var failure = org.junit.jupiter.api.Assertions.assertThrows(java.util.concurrent.CompletionException.class,
                () -> publisher.publish(original).join());
        assertTrue(failure.getCause() instanceof KafkaTickEventPublisher.Spooled stored && !stored.unknownAck());
        verify(dlq).routeToFallback(org.mockito.ArgumentMatchers.same(original), any(Throwable.class));
        org.mockito.Mockito.verifyNoInteractions(kafka);
    }

    @Test
    void publishesNormalizedEnvelopeToConfiguredTopicPartitionedByInstrumentToken() {
        @SuppressWarnings("unchecked")
        KafkaTemplate<String, Object> kafkaTemplate = mock(KafkaTemplate.class);
        PublishingMetricsRecorder metrics = mock(PublishingMetricsRecorder.class);
        KafkaTopicProperties topics = new KafkaTopicProperties("marketdata.ticks.normalized", "1m", "dlq", "events");
        PublisherCircuitBreaker circuitBreaker =
                new PublisherCircuitBreaker(3, 1000, Clock.systemUTC());
        RecordMetadata recordMetadata = mock(RecordMetadata.class);
        when(recordMetadata.topic()).thenReturn("marketdata.ticks.normalized");
        when(recordMetadata.partition()).thenReturn(2);
        when(recordMetadata.offset()).thenReturn(17L);
        @SuppressWarnings("unchecked")
        SendResult<String, Object> sendResult = mock(SendResult.class);
        when(sendResult.getRecordMetadata()).thenReturn(recordMetadata);
        when(kafkaTemplate.send(any(ProducerRecord.class)))
                .thenReturn(CompletableFuture.completedFuture(sendResult));

        KafkaTickEventPublisher publisher =
                new KafkaTickEventPublisher(kafkaTemplate, topics, circuitBreaker, metrics, mock(PublishingDlqHandler.class));
        NormalizedTick tick = NormalizedTick.withoutDepth(
                12345L,
                Instant.parse("2026-11-08T10:00:00Z"),
                new BigDecimal("123.45"),
                1,
                10L,
                new BigDecimal("123.45"),
                null,
                null,
                null,
                null,
                TimestampSource.MISSING
        );
        MarketEventEnvelope<NormalizedTick> envelope = new MarketEventEnvelope<>(
                EventMetadata.create(EventType.TICK_NORMALIZED, 12345L, "1234567890", "test-instance"),
                tick
        );

        var receipt = publisher.publish(envelope).join();

        ArgumentCaptor<ProducerRecord<String, Object>> recordCaptor = ArgumentCaptor.forClass(ProducerRecord.class);
        verify(kafkaTemplate).send(recordCaptor.capture());
        ProducerRecord<String, Object> sentRecord = recordCaptor.getValue();
        assertEquals("marketdata.ticks.normalized", sentRecord.topic());
        assertEquals("kite:12345", sentRecord.key());
        assertEquals("1234567890", new String(
                sentRecord.headers().lastHeader("trace-id").value(),
                java.nio.charset.StandardCharsets.US_ASCII));
        assertTrue(new String(
                sentRecord.headers().lastHeader("traceparent").value(),
                java.nio.charset.StandardCharsets.US_ASCII).matches(
                "00-000000000000000000000000499602d2-[0-9a-f]{16}-01"));
        assertSame(envelope, sentRecord.value());
        assertEquals(17L, receipt.offset());
        verify(metrics).recordPublishSuccess(PublishedEventType.TICK);
    }

    @Test
    void partitionsByCanonicalInstrumentIdWhenResolved() {
        @SuppressWarnings("unchecked")
        KafkaTemplate<String, Object> kafkaTemplate = mock(KafkaTemplate.class);
        PublishingMetricsRecorder metrics = mock(PublishingMetricsRecorder.class);
        KafkaTopicProperties topics = new KafkaTopicProperties("marketdata.ticks.normalized", "1m", "dlq", "events");
        PublisherCircuitBreaker circuitBreaker = new PublisherCircuitBreaker(3, 1000, Clock.systemUTC());
        RecordMetadata recordMetadata = mock(RecordMetadata.class);
        when(recordMetadata.topic()).thenReturn("marketdata.ticks.normalized");
        when(recordMetadata.partition()).thenReturn(0);
        when(recordMetadata.offset()).thenReturn(1L);
        @SuppressWarnings("unchecked")
        SendResult<String, Object> sendResult = mock(SendResult.class);
        when(sendResult.getRecordMetadata()).thenReturn(recordMetadata);
        when(kafkaTemplate.send(any(ProducerRecord.class)))
                .thenReturn(CompletableFuture.completedFuture(sendResult));

        KafkaTickEventPublisher publisher =
                new KafkaTickEventPublisher(kafkaTemplate, topics, circuitBreaker, metrics, mock(PublishingDlqHandler.class));
        NormalizedTick tick = NormalizedTick.withoutDepth(
                12345L, Instant.parse("2026-11-08T10:00:00Z"), new BigDecimal("123.45"), 1, 10L,
                new BigDecimal("123.45"), null, null, null, null, TimestampSource.MISSING);
        MarketEventEnvelope<NormalizedTick> envelope = new MarketEventEnvelope<>(
                EventMetadata.create(EventType.TICK_NORMALIZED, 12345L, "1234567890", "test-instance",
                        "11111111-1111-1111-1111-111111111111"),
                tick
        );

        publisher.publish(envelope).join();

        ArgumentCaptor<ProducerRecord<String, Object>> recordCaptor = ArgumentCaptor.forClass(ProducerRecord.class);
        verify(kafkaTemplate).send(recordCaptor.capture());
        assertEquals("11111111-1111-1111-1111-111111111111", recordCaptor.getValue().key());
        verify(metrics, org.mockito.Mockito.never()).recordCanonicalIdFallback();
    }

    @Test
    void fallsBackToTokenPartitioningAndRecordsMetricWhenCanonicalIdUnresolved() {
        @SuppressWarnings("unchecked")
        KafkaTemplate<String, Object> kafkaTemplate = mock(KafkaTemplate.class);
        PublishingMetricsRecorder metrics = mock(PublishingMetricsRecorder.class);
        KafkaTopicProperties topics = new KafkaTopicProperties("marketdata.ticks.normalized", "1m", "dlq", "events");
        PublisherCircuitBreaker circuitBreaker = new PublisherCircuitBreaker(3, 1000, Clock.systemUTC());
        RecordMetadata recordMetadata = mock(RecordMetadata.class);
        when(recordMetadata.topic()).thenReturn("marketdata.ticks.normalized");
        when(recordMetadata.partition()).thenReturn(0);
        when(recordMetadata.offset()).thenReturn(1L);
        @SuppressWarnings("unchecked")
        SendResult<String, Object> sendResult = mock(SendResult.class);
        when(sendResult.getRecordMetadata()).thenReturn(recordMetadata);
        when(kafkaTemplate.send(any(ProducerRecord.class)))
                .thenReturn(CompletableFuture.completedFuture(sendResult));

        KafkaTickEventPublisher publisher =
                new KafkaTickEventPublisher(kafkaTemplate, topics, circuitBreaker, metrics, mock(PublishingDlqHandler.class));
        NormalizedTick tick = NormalizedTick.withoutDepth(
                12345L, Instant.parse("2026-11-08T10:00:00Z"), new BigDecimal("123.45"), 1, 10L,
                new BigDecimal("123.45"), null, null, null, null, TimestampSource.MISSING);
        MarketEventEnvelope<NormalizedTick> envelope = new MarketEventEnvelope<>(
                EventMetadata.create(EventType.TICK_NORMALIZED, 12345L, "1234567890", "test-instance"),
                tick
        );

        publisher.publish(envelope).join();

        ArgumentCaptor<ProducerRecord<String, Object>> recordCaptor = ArgumentCaptor.forClass(ProducerRecord.class);
        verify(kafkaTemplate).send(recordCaptor.capture());
        assertEquals("kite:12345", recordCaptor.getValue().key());
        verify(metrics).recordCanonicalIdFallback();
    }

    @Test
    void spoolsToDiskFallbackOnKafkaPublishFailureInsteadOfSilentlyDroppingTheTick() {
        @SuppressWarnings("unchecked")
        KafkaTemplate<String, Object> kafkaTemplate = mock(KafkaTemplate.class);
        PublishingMetricsRecorder metrics = mock(PublishingMetricsRecorder.class);
        KafkaTopicProperties topics = new KafkaTopicProperties("marketdata.ticks.normalized", "1m", "dlq", "events");
        PublisherCircuitBreaker circuitBreaker = new PublisherCircuitBreaker(3, 1000, Clock.systemUTC());
        PublishingDlqHandler dlqHandler = mock(PublishingDlqHandler.class);
        CompletableFuture<SendResult<String, Object>> failed = new CompletableFuture<>();
        failed.completeExceptionally(new RuntimeException("broker unavailable"));
        when(kafkaTemplate.send(any(ProducerRecord.class))).thenReturn(failed);

        KafkaTickEventPublisher publisher =
                new KafkaTickEventPublisher(kafkaTemplate, topics, circuitBreaker, metrics, dlqHandler);
        NormalizedTick tick = NormalizedTick.withoutDepth(
                12345L, Instant.parse("2026-11-08T10:00:00Z"), new BigDecimal("123.45"), 1, 10L,
                new BigDecimal("123.45"), null, null, null, null, TimestampSource.MISSING);
        MarketEventEnvelope<NormalizedTick> envelope = new MarketEventEnvelope<>(
                EventMetadata.create(EventType.TICK_NORMALIZED, 12345L, "1234567890", "test-instance"),
                tick
        );

        org.junit.jupiter.api.Assertions.assertThrows(
                java.util.concurrent.CompletionException.class,
                () -> publisher.publish(envelope).join());

        verify(dlqHandler).routeToFallback(org.mockito.ArgumentMatchers.eq(envelope), any(Throwable.class));
        verify(metrics).recordPublishFailed(PublishedEventType.TICK);
    }
}
