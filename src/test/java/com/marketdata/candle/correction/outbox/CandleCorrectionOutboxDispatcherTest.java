package com.marketdata.candle.correction.outbox;

import com.marketdata.candle.model.CandleBar;
import com.marketdata.candle.model.CandleCorrectionRecord;
import com.marketdata.candle.model.TimeFrame;
import com.marketdata.historical.archive.HistoricalArchiveEventPublisher;
import com.marketdata.instrument.canonical.CanonicalInstrumentIdResolver;
import com.marketdata.instrument.canonical.LiveMarketDataProvider;
import com.marketdata.observability.tracing.NumericTraceIdAllocator;
import com.marketdata.publishing.kafka.KafkaCandleCorrectionEventPublisher;
import com.marketdata.publishing.model.MarketEventEnvelope;
import com.marketdata.publishing.model.PublishReceipt;
import com.marketdata.publishing.schema.MarketEventSchemaRegistry;
import org.junit.jupiter.api.Test;
import org.mockito.ArgumentCaptor;

import java.math.BigDecimal;
import java.time.Instant;
import java.util.Collections;
import java.util.List;
import java.util.Optional;
import java.util.UUID;
import java.util.concurrent.CompletableFuture;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.eq;
import static org.mockito.Mockito.*;

/**
 * Covers the rem-4.1 durable outbox dispatch contract: a row is only ever marked
 * {@code PUBLISHED} after a confirmed Kafka ack, a dispatch failure reverts the row
 * to {@code PENDING} for retry (recording the attempt), and the fast-path nudge is a
 * safe no-op when a concurrent sweep already claimed the row.
 */
class CandleCorrectionOutboxDispatcherTest {

    private static CandleCorrectionRecord sampleRecord(UUID correctionId) {
        Instant bucketStart = Instant.parse("2026-11-11T06:59:00Z");
        CandleBar old = new CandleBar(
                501, bucketStart, bucketStart.plusSeconds(60), TimeFrame.ONE_MINUTE,
                new BigDecimal("10"), new BigDecimal("10"), new BigDecimal("10"),
                new BigDecimal("10"), 100L, 15L, 10, true, false, bucketStart.plusSeconds(60)
        );
        CandleBar corrected = new CandleBar(
                501, bucketStart, bucketStart.plusSeconds(60), TimeFrame.ONE_MINUTE,
                new BigDecimal("10"), new BigDecimal("11"), new BigDecimal("10"),
                new BigDecimal("10"), 100L, 15L, 11, true, false, bucketStart.plusSeconds(60)
        );
        return new CandleCorrectionRecord(
                correctionId, 501, bucketStart, TimeFrame.ONE_MINUTE,
                old, corrected, "LATE_EXCHANGE_TICK_INSERTION", Instant.now(), 1
        );
    }

    private CandleCorrectionOutboxDispatcher newDispatcher(
            CandleCorrectionOutboxRepository outboxRepository,
            KafkaCandleCorrectionEventPublisher correctionPublisher,
            HistoricalArchiveEventPublisher archiveEventPublisher
    ) {
        NumericTraceIdAllocator traceIdAllocator = mock(NumericTraceIdAllocator.class);
        when(traceIdAllocator.nextId()).thenReturn("1234567890");
        return new CandleCorrectionOutboxDispatcher(
                outboxRepository,
                correctionPublisher,
                new MarketEventSchemaRegistry(),
                traceIdAllocator,
                mock(CanonicalInstrumentIdResolver.class),
                new LiveMarketDataProvider(),
                archiveEventPublisher,
                10,
                100,
                5
        );
    }

    @Test
    void dispatchNowMarksRowPublishedOnlyAfterConfirmedKafkaAck() {
        UUID correctionId = UUID.randomUUID();
        CandleCorrectionRecord record = sampleRecord(correctionId);
        CandleCorrectionOutboxRepository outboxRepository = mock(CandleCorrectionOutboxRepository.class);
        KafkaCandleCorrectionEventPublisher correctionPublisher = mock(KafkaCandleCorrectionEventPublisher.class);
        HistoricalArchiveEventPublisher archiveEventPublisher = mock(HistoricalArchiveEventPublisher.class);

        when(outboxRepository.claimById(correctionId))
                .thenReturn(Optional.of(new CandleCorrectionOutboxEntry(correctionId, record, 0, new UUID(1,2),null,"KITE")));
        when(correctionPublisher.publish(any())).thenReturn(CompletableFuture.completedFuture(
                new PublishReceipt(501, "marketdata.candles.corrected", 0, 42, 1000, Instant.now())));

        CandleCorrectionOutboxDispatcher dispatcher =
                newDispatcher(outboxRepository, correctionPublisher, archiveEventPublisher);

        dispatcher.dispatchNow(correctionId);

        verify(outboxRepository).markPublished(correctionId);
        verify(outboxRepository, never()).markFailed(any(), any(), anyInt());
        verify(archiveEventPublisher).recordCorrectionIntent(record,new UUID(1,2),"KITE");

        ArgumentCaptor<MarketEventEnvelope> captor = ArgumentCaptor.forClass(MarketEventEnvelope.class);
        verify(correctionPublisher).publish(captor.capture());
        assertEquals(record, captor.getValue().payload());
    }

    @Test
    void dispatchNowIsANoOpWhenRowAlreadyClaimedByAConcurrentSweep() {
        UUID correctionId = UUID.randomUUID();
        CandleCorrectionOutboxRepository outboxRepository = mock(CandleCorrectionOutboxRepository.class);
        KafkaCandleCorrectionEventPublisher correctionPublisher = mock(KafkaCandleCorrectionEventPublisher.class);
        HistoricalArchiveEventPublisher archiveEventPublisher = mock(HistoricalArchiveEventPublisher.class);

        when(outboxRepository.claimById(correctionId)).thenReturn(Optional.empty());

        CandleCorrectionOutboxDispatcher dispatcher =
                newDispatcher(outboxRepository, correctionPublisher, archiveEventPublisher);

        dispatcher.dispatchNow(correctionId);

        verifyNoInteractions(correctionPublisher);
        verifyNoInteractions(archiveEventPublisher);
        verify(outboxRepository, never()).markPublished(any());
    }

    @Test
    void sweepPendingRevertsRowToPendingForRetryWhenPublishFails() {
        UUID correctionId = UUID.randomUUID();
        CandleCorrectionRecord record = sampleRecord(correctionId);
        CandleCorrectionOutboxRepository outboxRepository = mock(CandleCorrectionOutboxRepository.class);
        KafkaCandleCorrectionEventPublisher correctionPublisher = mock(KafkaCandleCorrectionEventPublisher.class);
        HistoricalArchiveEventPublisher archiveEventPublisher = mock(HistoricalArchiveEventPublisher.class);

        CandleCorrectionOutboxEntry entry = new CandleCorrectionOutboxEntry(correctionId, record, 2, new UUID(1,2),null,"KITE");
        when(outboxRepository.claimBatch(100)).thenReturn(List.of(entry));
        CompletableFuture<PublishReceipt> failedFuture = new CompletableFuture<>();
        failedFuture.completeExceptionally(new RuntimeException("broker unavailable"));
        when(correctionPublisher.publish(any())).thenReturn(failedFuture);

        CandleCorrectionOutboxDispatcher dispatcher =
                newDispatcher(outboxRepository, correctionPublisher, archiveEventPublisher);

        dispatcher.sweepPending();

        verify(outboxRepository, never()).markPublished(any());
        verify(outboxRepository).markFailed(eq(correctionId), any(), eq(10));
        verifyNoInteractions(archiveEventPublisher);
    }

    @Test
    void sweepPendingIsANoOpWhenNothingIsClaimed() {
        CandleCorrectionOutboxRepository outboxRepository = mock(CandleCorrectionOutboxRepository.class);
        KafkaCandleCorrectionEventPublisher correctionPublisher = mock(KafkaCandleCorrectionEventPublisher.class);
        HistoricalArchiveEventPublisher archiveEventPublisher = mock(HistoricalArchiveEventPublisher.class);

        when(outboxRepository.claimBatch(100)).thenReturn(Collections.emptyList());

        CandleCorrectionOutboxDispatcher dispatcher =
                newDispatcher(outboxRepository, correctionPublisher, archiveEventPublisher);

        dispatcher.sweepPending();

        verifyNoInteractions(correctionPublisher);
        verifyNoInteractions(archiveEventPublisher);
    }
    @Test
    void finalizedOutboxRedeliveryRetainsEventIdentityAndWaitsForDurableDelivery() {
        UUID eventId = UUID.randomUUID();
        UUID canonical = UUID.randomUUID();
        var bar = sampleRecord(UUID.randomUUID()).originalCandle();
        var outbox = mock(CandleCorrectionOutboxRepository.class);
        var durable = mock(com.marketdata.publishing.kafka.KafkaDurableEventPublisher.class);
        var entry = new CandleCorrectionOutboxEntry(eventId, null, 0, canonical, bar);
        when(outbox.claimById(eventId)).thenReturn(Optional.of(entry));
        when(durable.publish(any())).thenReturn(
                CompletableFuture.failedFuture(new IllegalStateException("Kafka and spool unavailable")),
                CompletableFuture.completedFuture(new PublishReceipt(501, "marketdata.candles.1m",
                        0, 42, 1000, Instant.now())));
        var dispatcher = newDispatcher(outbox, mock(KafkaCandleCorrectionEventPublisher.class),
                mock(HistoricalArchiveEventPublisher.class));
        org.springframework.test.util.ReflectionTestUtils.setField(dispatcher, "finalizedPublisher", durable);
        dispatcher.dispatchNow(eventId);
        verify(outbox, never()).markPublished(eventId);
        dispatcher.dispatchNow(eventId);
        verify(outbox).markPublished(eventId);
        verify(outbox).markFailed(eq(eventId), anyString(), eq(10));
        var messages = ArgumentCaptor.forClass(MarketEventEnvelope.class);
        verify(durable, times(2)).publish(messages.capture());
        for (var message : messages.getAllValues()) {
            assertEquals(eventId, message.metadata().eventId());
            assertEquals(canonical.toString(), message.metadata().canonicalInstrumentId());
            assertEquals(bar.generatedAt(), message.metadata().timestamp());
            assertEquals(bar, message.payload());
        }
    }

    @Test void archiveFailureMustLeaveARecoverableCorrection() {
        var id=UUID.randomUUID();
        var record=sampleRecord(id);
        var jobs=mock(CandleCorrectionOutboxRepository.class);
        var publisher=mock(KafkaCandleCorrectionEventPublisher.class);
        var mapping=mock(com.marketdata.instrument.canonical.CanonicalInstrumentMappingService.class);
        var archive=new HistoricalArchiveEventPublisher(mapping,
                mock(com.marketdata.instrument.canonical.CanonicalInstrumentRepository.class),new LiveMarketDataProvider(),
                mock(com.marketdata.historical.archive.HistoricalArchiveOutboxRepository.class),
                mock(com.marketdata.historical.archive.HistoricalArchiveOutboxDispatcher.class));
        when(jobs.claimById(id)).thenReturn(Optional.of(new CandleCorrectionOutboxEntry(id,record,0,new UUID(1,2),null,"KITE")));
        when(publisher.publish(any())).thenReturn(CompletableFuture.completedFuture(
                new PublishReceipt(501,"marketdata.candles.corrected",0,42,1000,Instant.now())));
        newDispatcher(jobs,publisher,archive).dispatchNow(id);
        var calls=mockingDetails(jobs).getInvocations().stream().map(i->i.getMethod().getName()).toList();
        System.out.println("A2 CORRECTION "+String.join(",",calls));
        verify(jobs,never()).markPublished(any());
        verify(jobs).markFailed(eq(id),any(),anyInt());
    }
}
