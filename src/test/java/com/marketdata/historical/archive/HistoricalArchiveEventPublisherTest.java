package com.marketdata.historical.archive;

import com.marketdata.historical.model.HistoricalCandleRecord;
import com.marketdata.historical.model.HistoricalInterval;
import com.marketdata.instrument.canonical.CanonicalInstrument;
import com.marketdata.instrument.canonical.CanonicalInstrumentMappingService;
import com.marketdata.instrument.canonical.CanonicalInstrumentRepository;
import com.marketdata.instrument.canonical.CanonicalInstrumentStatus;
import com.marketdata.instrument.canonical.InstrumentClass;
import com.marketdata.instrument.canonical.LiveMarketDataProvider;
import com.marketdata.instrument.canonical.ProviderName;
import org.junit.jupiter.api.Test;

import java.math.BigDecimal;
import java.time.Instant;
import com.marketdata.instrument.canonical.MappingCoverageResult;
import java.util.Optional;
import java.util.UUID;

import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.argThat;
import static org.mockito.ArgumentMatchers.eq;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.times;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.verifyNoInteractions;
import static org.mockito.Mockito.when;

/**
 * Verifies {@link HistoricalArchiveEventPublisher}'s required behaviors after the Batch 2
 * (R1.10/R1.11/R1.12) rewrite to a DB-backed transactional outbox: publish-on-resolved-mapping
 * durably records archival intent and nudges the dispatcher, skip-without-throwing when the
 * canonical mapping is unknown, never-throw on an outbox-insert failure for the catch-all
 * methods, and exception-propagation for the {@code *OrThrow} atomic-path counterparts.
 */
class HistoricalArchiveEventPublisherTest {

    private final CanonicalInstrumentMappingService mappingService = mock(CanonicalInstrumentMappingService.class);
    private final CanonicalInstrumentRepository canonicalInstrumentRepository = mock(CanonicalInstrumentRepository.class);
    private final HistoricalArchiveOutboxRepository outboxRepository = mock(HistoricalArchiveOutboxRepository.class);
    private final HistoricalArchiveOutboxDispatcher dispatcher = mock(HistoricalArchiveOutboxDispatcher.class);

    private final HistoricalArchiveEventPublisher publisher = new HistoricalArchiveEventPublisher(
            mappingService, canonicalInstrumentRepository, new LiveMarketDataProvider(), outboxRepository, dispatcher);

    @Test
    void publishesArchiveEventWhenCanonicalMappingResolves() {
        UUID canonicalId = UUID.randomUUID();
        UUID jobId = UUID.randomUUID();
        UUID chunkId = UUID.randomUUID();
        HistoricalCandleRecord candle = candle();
        CanonicalInstrument instrument = canonicalInstrument(canonicalId);

        when(mappingService.historicalCoverage(eq(ProviderName.KITE), eq(738561L), any(Instant.class), any(Instant.class)))
                .thenReturn(MappingCoverageResult.fullyResolved(canonicalId));
        when(canonicalInstrumentRepository.findById(canonicalId)).thenReturn(Optional.of(instrument));

        publisher.publishCandle(candle, jobId, chunkId);

        verify(outboxRepository).insertPending(argThat(record ->
                record.canonicalInstrumentId().equals(canonicalId.toString())
                        && record.sourceJobId().equals(jobId)
                        && record.sourceChunkId().equals(chunkId)
                        && record.sourceSystem().equals(HistoricalArchiveRecord.SOURCE_SYSTEM_HISTORICAL_BACKFILL)));
        verify(dispatcher).dispatchNow(any(UUID.class));
    }

    @Test
    void skipsPublishWithoutThrowingWhenCanonicalMappingIsUnresolved() {
        HistoricalCandleRecord candle = candle();

        when(mappingService.historicalCoverage(eq(ProviderName.KITE), eq(738561L), any(Instant.class), any(Instant.class)))
                .thenReturn(MappingCoverageResult.noMapping());

        publisher.publishCandle(candle, UUID.randomUUID(), UUID.randomUUID());

        verifyNoInteractions(outboxRepository, dispatcher);
    }

    @Test
    void skipsPublishWithoutThrowingWhenCanonicalInstrumentRowIsMissing() {
        UUID canonicalId = UUID.randomUUID();
        HistoricalCandleRecord candle = candle();

        when(mappingService.historicalCoverage(eq(ProviderName.KITE), eq(738561L), any(Instant.class), any(Instant.class)))
                .thenReturn(MappingCoverageResult.fullyResolved(canonicalId));
        when(canonicalInstrumentRepository.findById(canonicalId)).thenReturn(Optional.empty());

        publisher.publishCandle(candle, UUID.randomUUID(), UUID.randomUUID());

        verifyNoInteractions(outboxRepository, dispatcher);
    }

    @Test
    void neverThrowsWhenOutboxInsertFailsForTheCatchAllMethod() {
        UUID canonicalId = UUID.randomUUID();
        HistoricalCandleRecord candle = candle();
        CanonicalInstrument instrument = canonicalInstrument(canonicalId);

        when(mappingService.historicalCoverage(eq(ProviderName.KITE), eq(738561L), any(Instant.class), any(Instant.class)))
                .thenReturn(MappingCoverageResult.fullyResolved(canonicalId));
        when(canonicalInstrumentRepository.findById(canonicalId)).thenReturn(Optional.of(instrument));
        org.mockito.Mockito.doThrow(new RuntimeException("db unavailable"))
                .when(outboxRepository).insertPending(any(HistoricalArchiveRecord.class));

        // Must not throw: publishCandle() is the non-throwing, "best effort" entry point.
        publisher.publishCandle(candle, UUID.randomUUID(), UUID.randomUUID());

        verify(dispatcher, never()).dispatchNow(any());
    }

    @Test
    void propagatesOutboxInsertFailureForTheOrThrowAtomicPathCounterpart() {
        // R1.10: the *OrThrow variant must propagate so a caller relying on same-transaction
        // atomicity with its own candle write rolls back consistently.
        UUID canonicalId = UUID.randomUUID();
        UUID jobId = UUID.randomUUID();
        UUID chunkId = UUID.randomUUID();
        HistoricalCandleRecord candle = candle();
        CanonicalInstrument instrument = canonicalInstrument(canonicalId);

        when(mappingService.historicalCoverage(eq(ProviderName.KITE), eq(738561L), any(Instant.class), any(Instant.class)))
                .thenReturn(MappingCoverageResult.fullyResolved(canonicalId));
        when(canonicalInstrumentRepository.findById(canonicalId)).thenReturn(Optional.of(instrument));
        org.mockito.Mockito.doThrow(new RuntimeException("db unavailable"))
                .when(outboxRepository).insertPending(any(HistoricalArchiveRecord.class));

        org.junit.jupiter.api.Assertions.assertThrows(RuntimeException.class,
                () -> publisher.publishCandleOrThrow(candle, jobId, chunkId));
    }

    @Test
    void doesNotInsertOutboxRowWhenCanonicalMappingIsUnresolved() {
        // Deferred-mapping skip is not a publish failure; it must not create an outbox row.
        HistoricalCandleRecord candle = candle();
        when(mappingService.historicalCoverage(eq(ProviderName.KITE), eq(738561L), any(Instant.class), any(Instant.class)))
                .thenReturn(MappingCoverageResult.noMapping());

        publisher.publishCandle(candle, UUID.randomUUID(), UUID.randomUUID());

        verify(outboxRepository, never()).insertPending(any());
    }

    @Test
    void resolvesCanonicalIdUsingTheCandlesOwnBucketStartTimeNotWallClockNow() {
        // R5 fix: historical archive publishing must resolve the canonical mapping as of the
        // candle's own bucket time, not Instant.now() -- otherwise a provider token that has
        // since been remapped would resolve to the WRONG (current) canonical instrument for an
        // old historical candle, or fail to resolve at all.
        UUID canonicalId = UUID.randomUUID();
        HistoricalCandleRecord candle = candle();
        CanonicalInstrument instrument = canonicalInstrument(canonicalId);

        when(mappingService.historicalCoverage(eq(ProviderName.KITE), eq(738561L), eq(candle.bucketStartTime()), eq(candle.bucketEndTime())))
                .thenReturn(MappingCoverageResult.fullyResolved(canonicalId));
        when(canonicalInstrumentRepository.findById(canonicalId)).thenReturn(Optional.of(instrument));

        publisher.publishCandle(candle, UUID.randomUUID(), UUID.randomUUID());

        verify(mappingService).historicalCoverage(ProviderName.KITE, 738561L, candle.bucketStartTime(), candle.bucketEndTime());
        verify(outboxRepository).insertPending(any(HistoricalArchiveRecord.class));
    }

    @Test
    void neverThrowsWhenMappingServiceItselfThrows() {
        HistoricalCandleRecord candle = candle();
        when(mappingService.historicalCoverage(eq(ProviderName.KITE), eq(738561L), any(Instant.class), any(Instant.class)))
                .thenThrow(new RuntimeException("mapping lookup failed"));

        publisher.publishCandle(candle, UUID.randomUUID(), UUID.randomUUID());

        verifyNoInteractions(outboxRepository, dispatcher);
    }

    @Test
    void reusesTheSameDeterministicLogicalEventIdOnRetriedPublish() {
        // R1.11: retrying the same logical observation must preserve its identity -- publishing
        // the identical candle twice must recompute the same logical event id both times.
        UUID canonicalId = UUID.randomUUID();
        UUID jobId = UUID.randomUUID();
        UUID chunkId = UUID.randomUUID();
        HistoricalCandleRecord candle = candle();
        CanonicalInstrument instrument = canonicalInstrument(canonicalId);

        when(mappingService.historicalCoverage(eq(ProviderName.KITE), eq(738561L), any(Instant.class), any(Instant.class)))
                .thenReturn(MappingCoverageResult.fullyResolved(canonicalId));
        when(canonicalInstrumentRepository.findById(canonicalId)).thenReturn(Optional.of(instrument));

        publisher.publishCandle(candle, jobId, chunkId);
        publisher.publishCandle(candle, jobId, chunkId);

        org.mockito.ArgumentCaptor<UUID> captor = org.mockito.ArgumentCaptor.forClass(UUID.class);
        verify(dispatcher, times(2)).dispatchNow(captor.capture());
        UUID firstId = captor.getAllValues().get(0);
        UUID secondId = captor.getAllValues().get(1);
        org.junit.jupiter.api.Assertions.assertEquals(firstId, secondId);
    }

    @Test
    void recordsLiveCorrectionPseudoJobIdAndSourceSystemOnCorrectedCandlePublish() {
        // Live-correction path uses the fixed pseudo job id -- there is no real
        // historical_backfill_jobs row behind it -- but must still be durably recorded.
        UUID canonicalId = UUID.randomUUID();
        CanonicalInstrument instrument = canonicalInstrument(canonicalId);
        com.marketdata.candle.model.CandleBar correctedCandle = correctedCandle();
        com.marketdata.candle.model.CandleCorrectionRecord correctionRecord = correctionRecord();

        when(mappingService.historicalCoverage(any(ProviderName.class), eq(738561L), any(Instant.class), any(Instant.class)))
                .thenReturn(MappingCoverageResult.fullyResolved(canonicalId));
        when(canonicalInstrumentRepository.findById(canonicalId)).thenReturn(Optional.of(instrument));

        publisher.publishCorrectedCandle(correctedCandle, correctionRecord);

        verify(outboxRepository).insertPending(argThat(record ->
                record.sourceJobId().equals(HistoricalArchiveRecord.LIVE_CORRECTION_PSEUDO_JOB_ID)
                        && record.sourceSystem().equals(HistoricalArchiveRecord.SOURCE_SYSTEM_LIVE_CORRECTION)));
    }

    @Test
    void committedReconstructionRecordsPinnedRevisionWithoutDispatchingBeforeCommit() {
        UUID canonicalId = UUID.randomUUID();
        UUID correctionId = UUID.randomUUID();
        var bar = correctedCandle();
        when(mappingService.historicalCoverage(ProviderName.KITE, bar.instrumentToken(),
                bar.bucketStartTime(), bar.bucketEndTime())).thenReturn(MappingCoverageResult.fullyResolved(canonicalId));
        when(canonicalInstrumentRepository.findById(canonicalId))
                .thenReturn(Optional.of(canonicalInstrument(canonicalId)));

        publisher.recordCommittedLiveCandleIntent(bar, canonicalId, "KITE", correctionId, 3);

        verify(outboxRepository).insertPending(argThat(record ->
                record.canonicalInstrumentId().equals(canonicalId.toString())
                        && record.provider().equals("KITE")
                        && record.sourceChunkId().equals(correctionId)
                        && record.archiveSequence() == 3
                        && record.sourceSystem().equals(HistoricalArchiveRecord.SOURCE_SYSTEM_LIVE_CORRECTION)));
        verify(mappingService).historicalCoverage(ProviderName.KITE,bar.instrumentToken(),
                bar.bucketStartTime(),bar.bucketEndTime());
        org.mockito.Mockito.verifyNoMoreInteractions(mappingService);
        verifyNoInteractions(dispatcher);
    }

    private com.marketdata.candle.model.CandleBar correctedCandle() {
        Instant start = Instant.parse("2024-03-01T09:15:00Z");
        return new com.marketdata.candle.model.CandleBar(
                738561L, start, start.plusSeconds(60), com.marketdata.candle.model.TimeFrame.ONE_MINUTE,
                new BigDecimal("2500.00"), new BigDecimal("2550.00"),
                new BigDecimal("2490.00"), new BigDecimal("2510.00"),
                1000L, null, 10, true, false, Instant.now());
    }

    private com.marketdata.candle.model.CandleCorrectionRecord correctionRecord() {
        com.marketdata.candle.model.CandleBar original = correctedCandle();
        com.marketdata.candle.model.CandleBar corrected = correctedCandle();
        return new com.marketdata.candle.model.CandleCorrectionRecord(
                UUID.randomUUID(), 738561L, Instant.parse("2024-03-01T09:15:00Z"),
                com.marketdata.candle.model.TimeFrame.ONE_MINUTE, original, corrected, "late tick",
                Instant.now(), 1);
    }

    private HistoricalCandleRecord candle() {
        Instant start = Instant.parse("2024-03-01T09:15:00Z");
        return new HistoricalCandleRecord(
                738561L, start, start.plusSeconds(60), HistoricalInterval.MINUTE,
                new BigDecimal("2500.00"), new BigDecimal("2550.00"),
                new BigDecimal("2490.00"), new BigDecimal("2510.00"),
                1000L, null, "KITE");
    }

    private CanonicalInstrument canonicalInstrument(UUID canonicalId) {
        Instant now = Instant.now();
        return new CanonicalInstrument(
                canonicalId, InstrumentClass.EQUITY, "RELIANCE", null, null, null,
                "NSE", "EQ", 1, new BigDecimal("0.05"), "RELIANCE",
                CanonicalInstrumentStatus.ACTIVE, null, null, now, now);
    }
}
