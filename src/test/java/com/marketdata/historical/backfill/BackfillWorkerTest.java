package com.marketdata.historical.backfill;

import com.marketdata.calendar.model.MarketSegment;
import com.marketdata.calendar.model.TradingSessionWindow;
import com.marketdata.calendar.resolver.TradingDayCalculator;
import com.marketdata.calendar.service.TradingCalendarService;
import com.marketdata.historical.coverage.CoverageLedgerRepository;
import com.marketdata.historical.coverage.HistoricalCoverageGapDetectionService;
import com.marketdata.historical.client.HistoricalClientException;
import com.marketdata.historical.client.HistoricalMarketDataProvider;
import com.marketdata.historical.model.BackfillJobProgress;
import com.marketdata.historical.model.BackfillJobState;
import com.marketdata.historical.model.HistoricalCandleRecord;
import com.marketdata.historical.model.HistoricalChunkWindow;
import com.marketdata.historical.model.HistoricalInterval;
import com.marketdata.historical.repository.HistoricalBackfillRepository;
import org.junit.jupiter.api.Test;

import java.math.BigDecimal;
import java.time.Instant;
import java.util.List;
import java.util.UUID;

import static org.mockito.ArgumentMatchers.*;
import static org.mockito.Mockito.*;

class BackfillWorkerTest {

    @Test
    void retriesTransientFailuresAndPersistsSuccessfulChunk() {
        HistoricalMarketDataProvider client = mock(HistoricalMarketDataProvider.class);
        HistoricalBackfillRepository repository = mock(HistoricalBackfillRepository.class);
        BackfillJobProgress job = job();
        HistoricalChunkWindow chunk = chunk(0, "2024-01-01T09:15:00Z");
        HistoricalCandleRecord candle = candle(chunk.fromTimestamp());
        when(repository.findSuccessfulChunks(job.jobId())).thenReturn(List.of());
        when(client.fetchCandles(eq(job.instrumentToken()), any(), any(), eq(job.interval()), eq(false), eq(false)))
                .thenThrow(new HistoricalClientException("temporary", null, true))
                .thenReturn(List.of(candle));

        new BackfillWorker(job, List.of(chunk), client, repository, false, 1).run();

        verify(client, times(2)).fetchCandles(eq(job.instrumentToken()), any(), any(), eq(job.interval()), eq(false), eq(false));
        // R1.10: candle persistence and archival-intent recording are now a single atomic
        // repository call instead of batchUpsertHistoricalCandles followed by a separate publish.
        verify(repository).batchUpsertHistoricalCandlesWithArchiveIntent(List.of(candle), job.jobId(), chunk.chunkId());
        verify(repository).recordChunkAudit(eq(chunk.chunkId()), eq(job.jobId()), eq(job.instrumentToken()),
                eq(chunk.fromTimestamp()), eq(chunk.toTimestamp()), eq(1), anyLong(), eq("SUCCESS"), isNull());
        verify(repository).reconcileJobProgress(job.jobId(), BackfillJobState.COMPLETED, null);
    }

    @Test
    void resumesBySkippingPreviouslySuccessfulChunkAndContinuesAfterPartialFailure() {
        HistoricalMarketDataProvider client = mock(HistoricalMarketDataProvider.class);
        HistoricalBackfillRepository repository = mock(HistoricalBackfillRepository.class);
        BackfillJobProgress job = job();
        HistoricalChunkWindow completed = chunk(0, "2024-01-01T09:15:00Z");
        HistoricalChunkWindow failed = chunk(1, "2024-01-01T09:16:00Z");
        when(repository.findSuccessfulChunks(job.jobId())).thenReturn(List.of(completed));
        when(client.fetchCandles(eq(job.instrumentToken()), eq(failed.fromTimestamp()), eq(failed.toTimestamp()),
                eq(job.interval()), eq(false), eq(false)))
                .thenThrow(new HistoricalClientException("invalid instrument token"));

        new BackfillWorker(job, List.of(completed, failed), client, repository, false, 0).run();

        verify(client, times(1)).fetchCandles(eq(job.instrumentToken()), eq(failed.fromTimestamp()), eq(failed.toTimestamp()),
                eq(job.interval()), eq(false), eq(false));
        verify(repository, never()).batchUpsertHistoricalCandlesWithArchiveIntent(anyCollection(), any(), any());
        verify(repository).recordChunkAudit(eq(failed.chunkId()), eq(job.jobId()), eq(job.instrumentToken()),
                eq(failed.fromTimestamp()), eq(failed.toTimestamp()), eq(0), anyLong(), eq("FAILED"), anyString());
        verify(repository, times(2)).reconcileJobProgress(
                eq(job.jobId()), eq(BackfillJobState.PARTIALLY_FAILED), anyString()
        );
    }

    @Test
    void stopsProcessingAndPersistsCancelledStateWhenCancellationIsRequested() {
        HistoricalMarketDataProvider client = mock(HistoricalMarketDataProvider.class);
        HistoricalBackfillRepository repository = mock(HistoricalBackfillRepository.class);
        BackfillJobProgress job = job();
        HistoricalChunkWindow chunk = chunk(0, "2024-01-01T09:15:00Z");
        when(repository.findSuccessfulChunks(job.jobId())).thenReturn(List.of());

        new BackfillWorker(job, List.of(chunk), client, repository, false, 1, () -> true, null, null).run();

        verify(client, never()).fetchCandles(anyLong(), any(), any(), any(), anyBoolean(), anyBoolean());
        verify(repository).reconcileJobProgress(job.jobId(), BackfillJobState.CANCELLED, "Cancelled by operator");
    }

    @Test
    void persistsCandlesWithArchiveIntentAtomicallyUsingCorrectJobAndChunkIds() {
        // R1.10: candle persistence and archival-intent recording are now a single atomic
        // repository call (batchUpsertHistoricalCandlesWithArchiveIntent) rather than
        // batchUpsertHistoricalCandles followed by a separate, non-atomic archive publish --
        // the actual archive-intent/outbox behavior is covered by
        // JdbcHistoricalBackfillRepositoryTest and HistoricalArchiveEventPublisherTest; this
        // test only verifies BackfillWorker's wiring passes through this job's and this
        // chunk's own ids.
        HistoricalMarketDataProvider client = mock(HistoricalMarketDataProvider.class);
        HistoricalBackfillRepository repository = mock(HistoricalBackfillRepository.class);
        BackfillJobProgress job = job();
        HistoricalChunkWindow chunk = chunk(0, "2024-01-01T09:15:00Z");
        HistoricalCandleRecord candle = candle(chunk.fromTimestamp());
        when(repository.findSuccessfulChunks(job.jobId())).thenReturn(List.of());
        when(client.fetchCandles(eq(job.instrumentToken()), any(), any(), eq(job.interval()), eq(false), eq(false)))
                .thenReturn(List.of(candle));

        new BackfillWorker(job, List.of(chunk), client, repository, false, 1, () -> false, null, null).run();

        verify(repository).batchUpsertHistoricalCandlesWithArchiveIntent(List.of(candle), job.jobId(), chunk.chunkId());
    }

    @Test
    void marksChunkFailedWhenAtomicPersistenceWithArchiveIntentFails() {
        HistoricalMarketDataProvider client = mock(HistoricalMarketDataProvider.class);
        HistoricalBackfillRepository repository = mock(HistoricalBackfillRepository.class);
        BackfillJobProgress job = job();
        HistoricalChunkWindow chunk = chunk(0, "2024-01-01T09:15:00Z");
        HistoricalCandleRecord candle = candle(chunk.fromTimestamp());
        when(repository.findSuccessfulChunks(job.jobId())).thenReturn(List.of());
        when(client.fetchCandles(eq(job.instrumentToken()), any(), any(), eq(job.interval()), eq(false), eq(false)))
                .thenReturn(List.of(candle));
        doThrow(new org.springframework.dao.DataIntegrityViolationException("db error"))
                .when(repository).batchUpsertHistoricalCandlesWithArchiveIntent(anyList(), any(), any());

        new BackfillWorker(job, List.of(chunk), client, repository, false, 0, () -> false, null, null).run();

        verify(repository).recordChunkAudit(eq(chunk.chunkId()), eq(job.jobId()), eq(job.instrumentToken()),
                eq(chunk.fromTimestamp()), eq(chunk.toTimestamp()), eq(0), anyLong(), eq("FAILED"), anyString());
    }

    @Test
    void reconcilesCoverageLedgerOnSuccessfulJobCompletion() {
        HistoricalMarketDataProvider client = mock(HistoricalMarketDataProvider.class);
        HistoricalBackfillRepository repository = mock(HistoricalBackfillRepository.class);
        com.marketdata.historical.coverage.HistoricalCoverageGapDetectionService coverageService =
                mock(com.marketdata.historical.coverage.HistoricalCoverageGapDetectionService.class);
        BackfillJobProgress job = job();
        HistoricalChunkWindow chunk = chunk(0, "2024-01-01T09:15:00Z");
        HistoricalCandleRecord candle = candle(chunk.fromTimestamp());
        when(repository.findSuccessfulChunks(job.jobId())).thenReturn(List.of());
        when(client.fetchCandles(eq(job.instrumentToken()), any(), any(), eq(job.interval()), eq(false), eq(false)))
                .thenReturn(List.of(candle));

        new BackfillWorker(job, List.of(chunk), client, repository, false, 1, () -> false, null, null, coverageService).run();

        verify(coverageService).reconcileJobCompletion(
                eq(job.instrumentToken()), eq(job.tradingSymbol()), eq(job.derivative()),
                eq(com.marketdata.candle.model.TimeFrame.ONE_MINUTE),
                eq(job.startTime().atZone(java.time.ZoneId.of("Asia/Kolkata")).toLocalDate()),
                eq(job.endTime().atZone(java.time.ZoneId.of("Asia/Kolkata")).toLocalDate()),
                eq(job.jobId())
        );
    }

    @Test
    void reconcilesCoverageLedgerOnCancelledJob() {
        HistoricalMarketDataProvider client = mock(HistoricalMarketDataProvider.class);
        HistoricalBackfillRepository repository = mock(HistoricalBackfillRepository.class);
        com.marketdata.historical.coverage.HistoricalCoverageGapDetectionService coverageService =
                mock(com.marketdata.historical.coverage.HistoricalCoverageGapDetectionService.class);
        BackfillJobProgress job = job();
        HistoricalChunkWindow chunk = chunk(0, "2024-01-01T09:15:00Z");
        when(repository.findSuccessfulChunks(job.jobId())).thenReturn(List.of());

        new BackfillWorker(job, List.of(chunk), client, repository, false, 1, () -> true, null, null, coverageService).run();

        verify(coverageService).reconcileJobCompletion(
                eq(job.instrumentToken()), eq(job.tradingSymbol()), eq(job.derivative()),
                any(), any(), any(), eq(job.jobId())
        );
    }

    @Test
    void jobCompletionProceedsNormallyWhenCoverageServiceThrows() {
        HistoricalMarketDataProvider client = mock(HistoricalMarketDataProvider.class);
        HistoricalBackfillRepository repository = mock(HistoricalBackfillRepository.class);
        com.marketdata.historical.coverage.HistoricalCoverageGapDetectionService coverageService =
                mock(com.marketdata.historical.coverage.HistoricalCoverageGapDetectionService.class);
        BackfillJobProgress job = job();
        HistoricalChunkWindow chunk = chunk(0, "2024-01-01T09:15:00Z");
        HistoricalCandleRecord candle = candle(chunk.fromTimestamp());
        when(repository.findSuccessfulChunks(job.jobId())).thenReturn(List.of());
        when(client.fetchCandles(eq(job.instrumentToken()), any(), any(), eq(job.interval()), eq(false), eq(false)))
                .thenReturn(List.of(candle));
        doThrow(new RuntimeException("ledger db down"))
                .when(coverageService).reconcileJobCompletion(anyLong(), anyString(), anyBoolean(), any(), any(), any(), any());

        // Must not throw, and the job's own outcome must still be persisted as COMPLETED.
        new BackfillWorker(job, List.of(chunk), client, repository, false, 1, () -> false, null, null, coverageService).run();

        verify(repository).reconcileJobProgress(job.jobId(), BackfillJobState.COMPLETED, null);
    }

    @Test
    void autoPublishesManifestOnSuccessfulJobCompletion() {
        HistoricalMarketDataProvider client = mock(HistoricalMarketDataProvider.class);
        HistoricalBackfillRepository repository = mock(HistoricalBackfillRepository.class);
        com.marketdata.historical.manifest.DatasetManifestService manifestService =
                mock(com.marketdata.historical.manifest.DatasetManifestService.class);
        BackfillJobProgress job = job();
        HistoricalChunkWindow chunk = chunk(0, "2024-01-01T09:15:00Z");
        HistoricalCandleRecord candle = candle(chunk.fromTimestamp());
        when(repository.findSuccessfulChunks(job.jobId())).thenReturn(List.of());
        when(client.fetchCandles(eq(job.instrumentToken()), any(), any(), eq(job.interval()), eq(false), eq(false)))
                .thenReturn(List.of(candle));
        when(manifestService.publishReliably(job.jobId()))
                .thenReturn(com.marketdata.historical.manifest.DatasetManifestPublicationOutcome.PUBLISH_ATTEMPTED);

        new BackfillWorker(job, List.of(chunk), client, repository, false, 1, () -> false, null, null, null,
                manifestService, null).run();

        verify(manifestService).publishReliably(job.jobId());
    }

    @Test
    void autoPublishesManifestOnCancelledJob() {
        HistoricalMarketDataProvider client = mock(HistoricalMarketDataProvider.class);
        HistoricalBackfillRepository repository = mock(HistoricalBackfillRepository.class);
        com.marketdata.historical.manifest.DatasetManifestService manifestService =
                mock(com.marketdata.historical.manifest.DatasetManifestService.class);
        BackfillJobProgress job = job();
        HistoricalChunkWindow chunk = chunk(0, "2024-01-01T09:15:00Z");
        when(repository.findSuccessfulChunks(job.jobId())).thenReturn(List.of());
        when(manifestService.publishReliably(job.jobId()))
                .thenReturn(com.marketdata.historical.manifest.DatasetManifestPublicationOutcome.PUBLISH_ATTEMPTED);

        new BackfillWorker(job, List.of(chunk), client, repository, false, 1, () -> true, null, null, null,
                manifestService, null).run();

        verify(manifestService).publishReliably(job.jobId());
    }

    @Test
    void manifestAutoPublishIsNoOpWhenCollaboratorsNotWired() {
        HistoricalMarketDataProvider client = mock(HistoricalMarketDataProvider.class);
        HistoricalBackfillRepository repository = mock(HistoricalBackfillRepository.class);
        BackfillJobProgress job = job();
        HistoricalChunkWindow chunk = chunk(0, "2024-01-01T09:15:00Z");
        HistoricalCandleRecord candle = candle(chunk.fromTimestamp());
        when(repository.findSuccessfulChunks(job.jobId())).thenReturn(List.of());
        when(client.fetchCandles(eq(job.instrumentToken()), any(), any(), eq(job.interval()), eq(false), eq(false)))
                .thenReturn(List.of(candle));

        // Pre-4.3 constructor: no manifest service/publisher wired at all -- must not throw.
        new BackfillWorker(job, List.of(chunk), client, repository, false, 1).run();

        verify(repository).reconcileJobProgress(job.jobId(), BackfillJobState.COMPLETED, null);
    }

    @Test
    void jobCompletionProceedsNormallyWhenManifestAutoPublishThrows() {
        HistoricalMarketDataProvider client = mock(HistoricalMarketDataProvider.class);
        HistoricalBackfillRepository repository = mock(HistoricalBackfillRepository.class);
        com.marketdata.historical.manifest.DatasetManifestService manifestService =
                mock(com.marketdata.historical.manifest.DatasetManifestService.class);
        BackfillJobProgress job = job();
        HistoricalChunkWindow chunk = chunk(0, "2024-01-01T09:15:00Z");
        HistoricalCandleRecord candle = candle(chunk.fromTimestamp());
        when(repository.findSuccessfulChunks(job.jobId())).thenReturn(List.of());
        when(client.fetchCandles(eq(job.instrumentToken()), any(), any(), eq(job.interval()), eq(false), eq(false)))
                .thenReturn(List.of(candle));
        when(manifestService.publishReliably(job.jobId())).thenThrow(new RuntimeException("manifest publish failed"));

        // Must not throw, and the job's own outcome must still be persisted as COMPLETED.
        new BackfillWorker(job, List.of(chunk), client, repository, false, 1, () -> false, null, null, null,
                manifestService, null).run();

        verify(repository).reconcileJobProgress(job.jobId(), BackfillJobState.COMPLETED, null);
    }

    @Test void upperBoundaryCannotBeAcceptedForThePreviousChunk() {
        var client = mock(HistoricalMarketDataProvider.class);
        var repository = mock(HistoricalBackfillRepository.class);
        var job = job();
        var chunk = chunk(0, "2024-01-01T09:15:00Z");
        when(repository.findSuccessfulChunks(job.jobId())).thenReturn(List.of());
        when(client.fetchCandles(eq(123L), any(), any(), eq(job.interval()), eq(false), eq(false)))
                .thenReturn(List.of(candle(chunk.toTimestamp())));
        new BackfillWorker(job, List.of(chunk), client, repository, false, 0).run();
        verify(repository, never()).batchUpsertHistoricalCandlesWithArchiveIntent(any(), any(), any());
        verify(repository).reconcileJobProgress(eq(job.jobId()), eq(BackfillJobState.FAILED), anyString());
    }

    @Test
    void candleInsideWindowButOffSessionGridIsAuditedBeforeAnyWrite() {
        var client = mock(HistoricalMarketDataProvider.class);
        var repository = mock(HistoricalBackfillRepository.class);
        var calendar = mock(TradingCalendarService.class);
        var days = mock(TradingDayCalculator.class);
        var ledger = mock(CoverageLedgerRepository.class);
        var coverage = new HistoricalCoverageGapDetectionService(days, calendar, ledger, 1);
        var job = job();
        var date = java.time.LocalDate.of(2024, 1, 1);
        var segment = MarketSegment.NSE_EQUITY;
        var open = java.time.LocalTime.of(9, 15);
        var close = java.time.LocalTime.of(15, 30);
        when(days.isTradingDay(date, segment)).thenReturn(true);
        when(calendar.getSessionWindow(date, segment)).thenReturn(
                new TradingSessionWindow(date, segment, com.marketdata.calendar.model.MarketSessionState.CLOSED,
                        open, open, open, close, close, true));
        var start = job.startTime();
        var chunk = new HistoricalChunkWindow(UUID.randomUUID(), 0, start, job.endTime());
        when(repository.findSuccessfulChunks(job.jobId())).thenReturn(List.of());
        when(client.fetchCandles(eq(123L), any(), any(), eq(job.interval()), eq(false), eq(false)))
                .thenReturn(List.of(candle(start), candle(start.plusSeconds(61))))
                .thenReturn(List.of(candle(start), candle(start.plusSeconds(60))));
        new BackfillWorker(job, List.of(chunk), client, repository, false, 0, () -> false, days, null, coverage).run();
        verify(repository, never()).batchUpsertHistoricalCandlesWithArchiveIntent(any(), any(), any());
        verify(repository).recordChunkAudit(eq(chunk.chunkId()), eq(job.jobId()), eq(123L),
                eq(start), eq(job.endTime()), eq(0), anyLong(), eq("FAILED"), contains("MISALIGNED"));
        new BackfillWorker(job, List.of(chunk), client, repository, false, 0, () -> false, days, null, coverage).run();
        verify(repository).batchUpsertHistoricalCandlesWithArchiveIntent(
                List.of(candle(start), candle(start.plusSeconds(60))), job.jobId(), chunk.chunkId());
    }

    private BackfillJobProgress job() {
        Instant start = Instant.parse("2024-01-01T09:15:00Z");
        return new BackfillJobProgress(
                UUID.randomUUID(), 123L, "NIFTY", false, HistoricalInterval.MINUTE,
                start, start.plusSeconds(120), 2, 0, 0L,
                BackfillJobState.SUBMITTED, null, start, start, "KITE"
        );
    }

    private HistoricalChunkWindow chunk(int sequence, String start) {
        Instant from = Instant.parse(start);
        return new HistoricalChunkWindow(UUID.randomUUID(), sequence, from, from.plusSeconds(60));
    }

    private HistoricalCandleRecord candle(Instant start) {
        return new HistoricalCandleRecord(
                123L, start, start.plusSeconds(60), HistoricalInterval.MINUTE,
                BigDecimal.ONE, BigDecimal.valueOf(2), BigDecimal.ONE, BigDecimal.valueOf(2), 10L, null
        );
    }
}
