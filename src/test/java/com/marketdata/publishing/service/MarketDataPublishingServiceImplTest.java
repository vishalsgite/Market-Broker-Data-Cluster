package com.marketdata.publishing.service;

import com.marketdata.candle.model.CandleBar;
import com.marketdata.candle.model.TimeFrame;
import com.marketdata.candle.repository.CandleRepository;
import com.marketdata.config.kafka.KafkaTopicProperties;
import com.marketdata.historical.archive.HistoricalArchiveEventPublisher;
import com.marketdata.instrument.canonical.CanonicalInstrumentIdResolver;
import com.marketdata.instrument.canonical.LiveMarketDataProvider;
import com.marketdata.publishing.kafka.KafkaDurableEventPublisher;
import com.marketdata.publishing.kafka.KafkaTickEventPublisher;
import com.marketdata.publishing.model.MarketEventEnvelope;
import com.marketdata.publishing.schema.MarketEventSchemaRegistry;
import com.marketdata.observability.tracing.NumericTraceIdAllocator;
import org.apache.kafka.clients.producer.ProducerRecord;
import org.apache.kafka.clients.producer.RecordMetadata;
import org.apache.kafka.common.TopicPartition;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.kafka.support.SendResult;
import org.slf4j.MDC;
import org.junit.jupiter.api.Test;

import java.math.BigDecimal;
import java.time.Instant;
import java.util.concurrent.ExecutionException;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.eq;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.verifyNoInteractions;
import static org.mockito.Mockito.when;
import static org.mockito.Mockito.verify;
import org.mockito.ArgumentCaptor;
import java.util.concurrent.CompletableFuture;

class MarketDataPublishingServiceImplTest {

    private static final KafkaTopicProperties TOPIC_PROPERTIES =
            new KafkaTopicProperties("ticks", "candles1m", "quality-dlq", "system-events");

    @Test
    void continuesActiveTraceForFinalizedCandleWhenNoExplicitTraceIsProvided() {
        KafkaDurableEventPublisher durablePublisher = mock(KafkaDurableEventPublisher.class);
        MarketDataPublishingServiceImpl service = new MarketDataPublishingServiceImpl(
                mock(KafkaTickEventPublisher.class),
                durablePublisher,
                mock(MarketEventSchemaRegistry.class),
                mock(CandleRepository.class),
                qualifiedResolver(),
                new LiveMarketDataProvider(),
                "test",
                mock(NumericTraceIdAllocator.class),
                mock(KafkaTemplate.class),
                TOPIC_PROPERTIES,
                mock(HistoricalArchiveEventPublisher.class)
        );
        when(durablePublisher.publish(any())).thenReturn(CompletableFuture.completedFuture(null));
        Instant start = Instant.parse("2026-11-12T04:00:00Z");
        CandleBar candle = new CandleBar(12345L, start, start.plusSeconds(60), TimeFrame.ONE_MINUTE,
                BigDecimal.TEN, BigDecimal.TEN, BigDecimal.TEN, BigDecimal.TEN,
                1L, null, 1, true, false, start.plusSeconds(60));

        try {
            MDC.put("traceId", "1234567890");
            org.junit.jupiter.api.Assertions.assertThrows(IllegalStateException.class, () ->
                    service.publishPinnedCandle(candle,null,new java.util.UUID(12345,2).toString()));
            service.publishFinalizedCandle(candle, null);

            ArgumentCaptor<MarketEventEnvelope<CandleBar>> envelope =
                    ArgumentCaptor.forClass(MarketEventEnvelope.class);
            verify(durablePublisher).publish(envelope.capture());
            org.junit.jupiter.api.Assertions.assertEquals("1234567890", envelope.getValue().metadata().traceId());
        } finally {
            MDC.clear();
        }
    }

    @Test
    void retainsSyntheticCandleForLocalUseButNeverPublishesItAsFinalized() {
        KafkaDurableEventPublisher durablePublisher = mock(KafkaDurableEventPublisher.class);
        MarketEventSchemaRegistry schemaRegistry = mock(MarketEventSchemaRegistry.class);
        CandleRepository candleRepository = mock(CandleRepository.class);
        MarketDataPublishingServiceImpl service = new MarketDataPublishingServiceImpl(
                mock(KafkaTickEventPublisher.class),
                durablePublisher,
                schemaRegistry,
                candleRepository,
                qualifiedResolver(),
                new LiveMarketDataProvider(),
                "test",
                mock(NumericTraceIdAllocator.class),
                mock(KafkaTemplate.class),
                TOPIC_PROPERTIES,
                mock(HistoricalArchiveEventPublisher.class)
        );
        Instant start = Instant.parse("2026-11-12T04:00:00Z");
        CandleBar synthetic = CandleBar.createSyntheticGap(
                12345L, start, start.plusSeconds(60), TimeFrame.ONE_MINUTE,
                new BigDecimal("100"), null
        );

        service.onCandleClosedEvent(synthetic);

        verify(candleRepository).upsertBatch(java.util.List.of(synthetic));
        verifyNoInteractions(durablePublisher, schemaRegistry);
        assertThrows(IllegalArgumentException.class,
                () -> service.publishFinalizedCandle(synthetic, "synthetic-test"));
        verify(durablePublisher, never()).publish(any());
    }

    @Test
    void archivesNormalCompletedOneMinuteCandlesButNotHigherTimeframes() {
        KafkaDurableEventPublisher durablePublisher = mock(KafkaDurableEventPublisher.class);
        when(durablePublisher.publish(any())).thenReturn(CompletableFuture.completedFuture(null));
        CandleRepository candleRepository = mock(CandleRepository.class);
        HistoricalArchiveEventPublisher archivePublisher = mock(HistoricalArchiveEventPublisher.class);
        NumericTraceIdAllocator traceIdAllocator = mock(NumericTraceIdAllocator.class);
        when(traceIdAllocator.nextId()).thenReturn("1234567890");
        MarketDataPublishingServiceImpl service = new MarketDataPublishingServiceImpl(
                mock(KafkaTickEventPublisher.class),
                durablePublisher,
                mock(MarketEventSchemaRegistry.class),
                candleRepository,
                qualifiedResolver(),
                new LiveMarketDataProvider(),
                "test",
                traceIdAllocator,
                mock(KafkaTemplate.class),
                TOPIC_PROPERTIES,
                archivePublisher
        );
        Instant start = Instant.parse("2026-11-12T04:00:00Z");
        CandleBar oneMinute = new CandleBar(12345L, start, start.plusSeconds(60), TimeFrame.ONE_MINUTE,
                BigDecimal.TEN, BigDecimal.TEN, BigDecimal.TEN, BigDecimal.TEN,
                1L, null, 1, true, false, start.plusSeconds(60));
        CandleBar fiveMinute = new CandleBar(12345L, start, start.plusSeconds(300), TimeFrame.FIVE_MINUTE,
                BigDecimal.TEN, BigDecimal.TEN, BigDecimal.TEN, BigDecimal.TEN,
                1L, null, 1, true, false, start.plusSeconds(300));

        service.onCandleClosedEvent(oneMinute);
        service.onCandleClosedEvent(fiveMinute);

        // R1.10: the 1-minute non-synthetic candle now records durable archival intent
        // atomically via CandleRepository#upsertWithArchiveIntent (JdbcCandleRepository calls
        // HistoricalArchiveEventPublisher internally, inside its own DB transaction), rather
        // than this service calling HistoricalArchiveEventPublisher#publishNormalLiveCandle
        // separately after persistence. Higher timeframes still go through the plain upsertBatch
        // path and are never routed through archival at all.
        verify(candleRepository).upsertWithArchiveIntent(oneMinute);
        verify(candleRepository).upsertBatch(java.util.List.of(fiveMinute));
        verify(candleRepository, never()).upsertWithArchiveIntent(fiveMinute);
        verifyNoInteractions(archivePublisher);
    }

    @Test
    void doesNotArchiveWhenCandlePersistenceFails() {
        KafkaDurableEventPublisher durablePublisher = mock(KafkaDurableEventPublisher.class);
        CandleRepository candleRepository = mock(CandleRepository.class);
        org.mockito.Mockito.doThrow(new RuntimeException("simulated DB outage"))
                .when(candleRepository).upsertWithArchiveIntent(any());
        HistoricalArchiveEventPublisher archivePublisher = mock(HistoricalArchiveEventPublisher.class);
        MarketDataPublishingServiceImpl service = new MarketDataPublishingServiceImpl(
                mock(KafkaTickEventPublisher.class),
                durablePublisher,
                mock(MarketEventSchemaRegistry.class),
                candleRepository,
                qualifiedResolver(),
                new LiveMarketDataProvider(),
                "test",
                mock(NumericTraceIdAllocator.class),
                mock(KafkaTemplate.class),
                TOPIC_PROPERTIES,
                archivePublisher
        );
        Instant start = Instant.parse("2026-11-12T04:00:00Z");
        CandleBar oneMinute = new CandleBar(12345L, start, start.plusSeconds(60), TimeFrame.ONE_MINUTE,
                BigDecimal.TEN, BigDecimal.TEN, BigDecimal.TEN, BigDecimal.TEN,
                1L, null, 1, true, false, start.plusSeconds(60));

        service.onCandleClosedEvent(oneMinute);

        verifyNoInteractions(archivePublisher);
    }

    @Test
    void publishSystemEventActuallySendsToTheConfiguredSystemEventsKafkaTopic() {
        KafkaTemplate<String, Object> systemEventKafkaTemplate = mock(KafkaTemplate.class);
        RecordMetadata recordMetadata =
                new RecordMetadata(new TopicPartition("system-events", 0), 0L, 0, 0L, 0, 0);
        when(systemEventKafkaTemplate.send(any(ProducerRecord.class)))
                .thenReturn(CompletableFuture.completedFuture(new SendResult<>(null, recordMetadata)));
        MarketDataPublishingServiceImpl service = new MarketDataPublishingServiceImpl(
                mock(KafkaTickEventPublisher.class),
                mock(KafkaDurableEventPublisher.class),
                mock(MarketEventSchemaRegistry.class),
                mock(CandleRepository.class),
                qualifiedResolver(),
                new LiveMarketDataProvider(),
                "test",
                mock(NumericTraceIdAllocator.class),
                systemEventKafkaTemplate,
                TOPIC_PROPERTIES,
                mock(HistoricalArchiveEventPublisher.class)
        );

        service.publishSystemEvent("MARKET_PAUSED", "payload");

        ArgumentCaptor<ProducerRecord<String, Object>> captor = ArgumentCaptor.forClass(ProducerRecord.class);
        verify(systemEventKafkaTemplate).send(captor.capture());
        ProducerRecord<String, Object> sentRecord = captor.getValue();
        assertEquals("system-events", sentRecord.topic());
        assertEquals("MARKET_PAUSED", sentRecord.key());
        assertEquals("payload", sentRecord.value());
    }

    @Test
    void publishSystemEventLogsButDoesNotThrowWhenKafkaSendFails() throws ExecutionException, InterruptedException {
        KafkaTemplate<String, Object> systemEventKafkaTemplate = mock(KafkaTemplate.class);
        CompletableFuture<SendResult<String, Object>> failedFuture = new CompletableFuture<>();
        failedFuture.completeExceptionally(new RuntimeException("broker unavailable"));
        when(systemEventKafkaTemplate.send(any(ProducerRecord.class))).thenReturn(failedFuture);
        MarketDataPublishingServiceImpl service = new MarketDataPublishingServiceImpl(
                mock(KafkaTickEventPublisher.class),
                mock(KafkaDurableEventPublisher.class),
                mock(MarketEventSchemaRegistry.class),
                mock(CandleRepository.class),
                qualifiedResolver(),
                new LiveMarketDataProvider(),
                "test",
                mock(NumericTraceIdAllocator.class),
                systemEventKafkaTemplate,
                TOPIC_PROPERTIES,
                mock(HistoricalArchiveEventPublisher.class)
        );

        service.publishSystemEvent("MARKET_PAUSED", "payload");

        verify(systemEventKafkaTemplate).send(any(ProducerRecord.class));
    }

    private static CanonicalInstrumentIdResolver qualifiedResolver() {
        var resolver = mock(CanonicalInstrumentIdResolver.class);
        when(resolver.resolve(com.marketdata.instrument.canonical.ProviderName.KITE,12345L))
                .thenReturn(java.util.Optional.of(new java.util.UUID(12345,1).toString()));
        return resolver;
    }
}
