package com.marketdata.quality.quarantine;

import ch.qos.logback.classic.Level;
import ch.qos.logback.classic.Logger;
import ch.qos.logback.classic.spi.ILoggingEvent;
import ch.qos.logback.core.read.ListAppender;
import com.marketdata.common.models.NormalizedTick;
import com.marketdata.config.kafka.KafkaTopicProperties;
import com.marketdata.instrument.canonical.CanonicalInstrumentIdResolver;
import com.marketdata.normalization.model.TimestampSource;
import com.marketdata.publishing.dlq.FallbackDiskSpooler;
import com.marketdata.publishing.metrics.PublishingMetricsRecorder;
import com.marketdata.publishing.model.MarketEventEnvelope;
import com.marketdata.quality.model.QualityViolationRecord;
import com.marketdata.quality.model.QualityViolationType;
import com.marketdata.quality.model.QuarantineEnvelope;
import com.marketdata.quality.model.ValidationSeverity;
import org.apache.kafka.clients.producer.ProducerRecord;
import org.junit.jupiter.api.Test;
import org.slf4j.LoggerFactory;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.kafka.support.SendResult;

import java.math.BigDecimal;
import java.nio.charset.StandardCharsets;
import java.time.Instant;
import java.util.List;
import java.util.Optional;
import java.util.concurrent.CompletableFuture;

import static org.junit.jupiter.api.Assertions.*;
import static org.mockito.ArgumentMatchers.*;
import static org.mockito.Mockito.*;

class KafkaDlqQuarantineHandlerTest {
    @Test
    void rateLimitsDiagnosticsWithoutSuppressingDlqEvents() {
        @SuppressWarnings("unchecked")
        KafkaTemplate<String, Object> kafka = mock(KafkaTemplate.class);
        when(kafka.send(any(ProducerRecord.class)))
                .thenReturn(CompletableFuture.<SendResult<String, Object>>completedFuture(null));
        CanonicalInstrumentIdResolver canonicalIdResolver = mock(CanonicalInstrumentIdResolver.class);
        when(canonicalIdResolver.resolve(any(), anyLong())).thenReturn(Optional.empty());
        KafkaDlqQuarantineHandler handler = new KafkaDlqQuarantineHandler(
                kafka, new KafkaTopicProperties("ticks", "candles", "quality-dlq", "events"),
                canonicalIdResolver, new com.marketdata.instrument.canonical.LiveMarketDataProvider(), mock(PublishingMetricsRecorder.class), mock(FallbackDiskSpooler.class));
        Instant time = Instant.parse("2026-11-12T04:00:00Z");
        NormalizedTick tick = NormalizedTick.withoutDepth(501, time, BigDecimal.TEN, null, 90L,
                null, null, null, null, time, TimestampSource.EXCHANGE_WIRE);
        QualityViolationRecord reason = new QualityViolationRecord(QualityViolationType.NEGATIVE_VOLUME_DELTA,
                ValidationSeverity.CRITICAL, "VOLUME", "decreased", "90", ">= 100");
        Logger logger = (Logger) LoggerFactory.getLogger(KafkaDlqQuarantineHandler.class);
        ListAppender<ILoggingEvent> logs = new ListAppender<>();
        logs.start();
        logger.addAppender(logs);
        try {
            org.slf4j.MDC.put("traceId", "1234567890");
            org.slf4j.MDC.put("spanId", "0123456789abcdef");
            org.slf4j.MDC.put("tracestate", "vendor=value");
            handler.handleQuarantine(tick, List.of(reason), "test");
            handler.handleQuarantine(tick, List.of(reason), "test");

            org.mockito.ArgumentCaptor<ProducerRecord<String, Object>> records =
                    org.mockito.ArgumentCaptor.forClass(ProducerRecord.class);
            verify(kafka, times(2)).send(records.capture());
            assertEquals("quality-dlq", records.getValue().topic());
            assertEquals("kite:501", records.getValue().key());
            assertEquals("00-000000000000000000000000499602d2-0123456789abcdef-01",
                    new String(records.getValue().headers().lastHeader("traceparent").value(),
                            StandardCharsets.US_ASCII));
            assertEquals("vendor=value",
                    new String(records.getValue().headers().lastHeader("tracestate").value(),
                            StandardCharsets.US_ASCII));
            assertInstanceOf(QuarantineEnvelope.class, records.getValue().value());
            assertEquals(1, logs.list.size());
            assertEquals(Level.WARN, logs.list.get(0).getLevel());
            String message = logs.list.get(0).getFormattedMessage();
            assertTrue(message.contains("reason=NEGATIVE_VOLUME_DELTA"));
            assertTrue(message.contains("instrumentToken=501"));
            assertTrue(message.contains("observed=90"));
            assertTrue(message.contains("threshold=>= 100"));
            assertTrue(message.contains("timestampSource=EXCHANGE_WIRE"));
            assertTrue(message.contains("ingressDateIST=2026-11-12"));
        } finally {
            org.slf4j.MDC.clear();
            logger.detachAppender(logs);
            logs.stop();
        }
    }

    @Test
    @SuppressWarnings({"unchecked","rawtypes"})
    void synchronousProducerRefusalAlsoRetainsTheQuarantinedDelivery() {
        KafkaTemplate<String,Object> kafka=mock(KafkaTemplate.class);
        when(kafka.send(any(ProducerRecord.class))).thenThrow(
                new org.apache.kafka.common.errors.TimeoutException("metadata unavailable"));
        var spool=mock(FallbackDiskSpooler.class);
        var metrics=mock(PublishingMetricsRecorder.class);
        var handler=new KafkaDlqQuarantineHandler(kafka,new KafkaTopicProperties("ticks","bars","dlq","events"),
                mock(CanonicalInstrumentIdResolver.class),new com.marketdata.instrument.canonical.LiveMarketDataProvider(),
                metrics,spool);
        var at=Instant.parse("2026-11-12T04:00:00Z");
        var tick=NormalizedTick.withoutDepth(501,at,BigDecimal.TEN,null,90L,null,null,null,null,at,TimestampSource.EXCHANGE_WIRE);
        var violations=List.of(new QualityViolationRecord(QualityViolationType.NEGATIVE_VOLUME_DELTA,
                ValidationSeverity.CRITICAL,"VOLUME","decreased","90",">= 100"));
        handler.handleQuarantine(tick,violations,"offline");
        var delivery=org.mockito.ArgumentCaptor.forClass(ProducerRecord.class);
        var persisted=org.mockito.ArgumentCaptor.forClass(MarketEventEnvelope.class);
        verify(kafka).send(delivery.capture());
        verify(spool).spoolToFile(persisted.capture());
        var refused=(QuarantineEnvelope)delivery.getValue().value();
        var retained=(QuarantineEnvelope)persisted.getValue().payload();
        org.junit.jupiter.api.Assertions.assertEquals(refused.quarantineId(),retained.quarantineId());
        org.junit.jupiter.api.Assertions.assertEquals(tick,retained.rejectedTick());
        org.junit.jupiter.api.Assertions.assertEquals(violations,retained.violations());
        org.junit.jupiter.api.Assertions.assertEquals(1,retained.retryCount());
        var full=new com.marketdata.publishing.dlq.SpoolWriteException("capacity",null);
        org.mockito.Mockito.doThrow(full).when(spool).spoolToFile(any(MarketEventEnvelope.class));
        org.junit.jupiter.api.Assertions.assertThrows(full.getClass(),()->handler.handleQuarantine(tick,violations,"offline"));
        verify(metrics).recordSpoolWriteFailure();
    }

    @Test
    void reportsAsynchronousDlqDeliveryFailure() {
        @SuppressWarnings("unchecked")
        KafkaTemplate<String, Object> kafka = mock(KafkaTemplate.class);
        CompletableFuture<SendResult<String, Object>> failed = new CompletableFuture<>();
        failed.completeExceptionally(new IllegalStateException("test send failure"));
        when(kafka.send(any(ProducerRecord.class))).thenReturn(failed);
        CanonicalInstrumentIdResolver canonicalIdResolver = mock(CanonicalInstrumentIdResolver.class);
        when(canonicalIdResolver.resolve(any(), anyLong())).thenReturn(Optional.empty());
        FallbackDiskSpooler diskSpooler = mock(FallbackDiskSpooler.class);
        KafkaDlqQuarantineHandler handler = new KafkaDlqQuarantineHandler(
                kafka, new KafkaTopicProperties("ticks", "candles", "quality-dlq", "events"),
                canonicalIdResolver, new com.marketdata.instrument.canonical.LiveMarketDataProvider(), mock(PublishingMetricsRecorder.class), diskSpooler);
        Instant time = Instant.parse("2026-11-12T04:00:00Z");
        NormalizedTick tick = NormalizedTick.withoutDepth(501, time, BigDecimal.TEN, null, 90L,
                null, null, null, null, time, TimestampSource.EXCHANGE_WIRE);
        QualityViolationRecord reason = new QualityViolationRecord(QualityViolationType.NEGATIVE_VOLUME_DELTA,
                ValidationSeverity.CRITICAL, "VOLUME", "decreased", "90", ">= 100");
        Logger logger = (Logger) LoggerFactory.getLogger(KafkaDlqQuarantineHandler.class);
        ListAppender<ILoggingEvent> logs = new ListAppender<>();
        logs.start();
        logger.addAppender(logs);
        try {
            handler.handleQuarantine(tick, List.of(reason), "test");
            assertTrue(logs.list.stream().anyMatch(event -> event.getLevel() == Level.ERROR
                    && event.getFormattedMessage().contains("Failed to emit quarantined tick")));
            verify(diskSpooler, times(1)).spoolToFile(any(MarketEventEnvelope.class));
        } finally {
            org.slf4j.MDC.clear();
            logger.detachAppender(logs);
            logs.stop();
        }
    }
}
