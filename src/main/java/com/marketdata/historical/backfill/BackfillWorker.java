package com.marketdata.historical.backfill;

import com.marketdata.calendar.model.MarketSegment;
import com.marketdata.calendar.resolver.TradingDayCalculator;
import com.marketdata.candle.model.TimeFrame;
import com.marketdata.historical.archive.HistoricalArchiveEventPublisher;
import com.marketdata.historical.client.HistoricalClientException;
import com.marketdata.historical.client.HistoricalDataProvider;
import com.marketdata.historical.coverage.HistoricalCoverageGapDetectionService;
import com.marketdata.historical.manifest.DatasetManifestService;
import com.marketdata.historical.manifest.KafkaDatasetManifestEventPublisher;
import com.marketdata.historical.model.BackfillJobProgress;
import com.marketdata.historical.model.BackfillJobState;
import com.marketdata.historical.model.HistoricalCandleRecord;
import com.marketdata.historical.model.HistoricalChunkWindow;
import com.marketdata.historical.rateLimit.RateLimitExhaustedException;
import com.marketdata.historical.repository.HistoricalBackfillRepository;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.dao.TransientDataAccessException;

import java.time.Duration;
import java.time.Instant;
import java.time.LocalDate;
import java.time.ZoneId;
import java.util.HashSet;
import java.util.List;
import java.util.Set;
import java.util.function.BooleanSupplier;

public class BackfillWorker implements Runnable {

    private static final Logger log = LoggerFactory.getLogger(BackfillWorker.class);
    private static final Duration MAX_RETRY_DELAY = Duration.ofSeconds(30);
    private static final ZoneId MARKET_ZONE = ZoneId.of("Asia/Kolkata");

    private final BackfillJobProgress job;
    private final List<HistoricalChunkWindow> chunks;
    private final HistoricalDataProvider historicalClient;
    private final HistoricalBackfillRepository repository;
    private final boolean isOptionOrFuture;
    private final int retryAttempts;
    private final BooleanSupplier cancellationRequested;
    private final TradingDayCalculator tradingDayCalculator;
    private final HistoricalArchiveEventPublisher archivePublisher;
    private final HistoricalCoverageGapDetectionService coverageService;
    private final DatasetManifestService datasetManifestService;
    private final KafkaDatasetManifestEventPublisher manifestEventPublisher;

    public BackfillWorker(
            BackfillJobProgress job,
            List<HistoricalChunkWindow> chunks,
            HistoricalDataProvider historicalClient,
            HistoricalBackfillRepository repository,
            boolean isOptionOrFuture,
            int retryAttempts
    ) {
        this(job, chunks, historicalClient, repository, isOptionOrFuture, retryAttempts, () -> false, null, null, null);
    }

    /**
     * Full constructor used in production by {@link BackfillTaskCoordinator}: supports
     * cooperative cancellation (checked between chunks), session-calendar-aware
     * missing-interval detection, Phase 7 data-lake archive publishing, and Batch 4.2
     * synchronous coverage-ledger reconciliation on job completion. The shorter constructor
     * above remains available for callers/tests that do not need any of these capabilities.
     */
    public BackfillWorker(
            BackfillJobProgress job,
            List<HistoricalChunkWindow> chunks,
            HistoricalDataProvider historicalClient,
            HistoricalBackfillRepository repository,
            boolean isOptionOrFuture,
            int retryAttempts,
            BooleanSupplier cancellationRequested,
            TradingDayCalculator tradingDayCalculator,
            HistoricalArchiveEventPublisher archivePublisher
    ) {
        this(job, chunks, historicalClient, repository, isOptionOrFuture, retryAttempts,
                cancellationRequested, tradingDayCalculator, archivePublisher, null);
    }

    /**
     * Overload accepting the Batch 4.2 coverage-ledger reconciliation service. {@code null} is
     * accepted (and used by every pre-existing constructor/call site above) and simply skips
     * synchronous reconciliation, preserving prior behavior exactly.
     */
    public BackfillWorker(
            BackfillJobProgress job,
            List<HistoricalChunkWindow> chunks,
            HistoricalDataProvider historicalClient,
            HistoricalBackfillRepository repository,
            boolean isOptionOrFuture,
            int retryAttempts,
            BooleanSupplier cancellationRequested,
            TradingDayCalculator tradingDayCalculator,
            HistoricalArchiveEventPublisher archivePublisher,
            HistoricalCoverageGapDetectionService coverageService
    ) {
        this(job, chunks, historicalClient, repository, isOptionOrFuture, retryAttempts,
                cancellationRequested, tradingDayCalculator, archivePublisher, coverageService, null, null);
    }

    /**
     * Full constructor additionally accepting the Batch 4.3 dataset-manifest auto-publish
     * collaborators. Both are accepted as {@code null} (used by every pre-4.3 constructor/call
     * site above) and simply skip auto-publish, preserving prior behavior exactly — the manual
     * {@code POST /jobs/{jobId}/manifest/publish} endpoint remains the only publish path when
     * these are absent.
     */
    public BackfillWorker(
            BackfillJobProgress job,
            List<HistoricalChunkWindow> chunks,
            HistoricalDataProvider historicalClient,
            HistoricalBackfillRepository repository,
            boolean isOptionOrFuture,
            int retryAttempts,
            BooleanSupplier cancellationRequested,
            TradingDayCalculator tradingDayCalculator,
            HistoricalArchiveEventPublisher archivePublisher,
            HistoricalCoverageGapDetectionService coverageService,
            DatasetManifestService datasetManifestService,
            KafkaDatasetManifestEventPublisher manifestEventPublisher
    ) {
        this.job = job;
        this.chunks = chunks;
        this.historicalClient = historicalClient;
        this.repository = repository;
        this.isOptionOrFuture = isOptionOrFuture;
        this.retryAttempts = retryAttempts;
        this.cancellationRequested = cancellationRequested == null ? () -> false : cancellationRequested;
        this.tradingDayCalculator = tradingDayCalculator;
        this.archivePublisher = archivePublisher;
        this.coverageService = coverageService;
        this.datasetManifestService = datasetManifestService;
        this.manifestEventPublisher = manifestEventPublisher;
    }

    @Override
    public void run() {
        log.info("Starting backfill worker for job {} with {} windows", job.jobId(), chunks.size());
        repository.reconcileJobProgress(job.jobId(), BackfillJobState.IN_PROGRESS, null);

        Set<String> completedWindows = new HashSet<>();
        for (HistoricalChunkWindow completed : repository.findSuccessfulChunks(job.jobId())) {
            completedWindows.add(windowKey(completed.fromTimestamp(), completed.toTimestamp()));
        }

        int successfulChunks = 0;
        int failedChunks = 0;
        long totalPersisted = 0;

        boolean cancelled = false;
        for (HistoricalChunkWindow chunk : chunks) {
            if (cancellationRequested.getAsBoolean()) {
                cancelled = true;
                break;
            }
            if (completedWindows.contains(windowKey(chunk.fromTimestamp(), chunk.toTimestamp()))) {
                continue;
            }

            long startNanos = System.nanoTime();
            Exception failure = null;
            List<HistoricalCandleRecord> candles = List.of();

            for (int attempt = 0; attempt <= retryAttempts; attempt++) {
                try {
                    candles = historicalClient.fetchCandles(
                            job.instrumentToken(),
                            chunk.fromTimestamp(),
                            chunk.toTimestamp(),
                            job.interval(),
                            false,
                            isOptionOrFuture
                    );
                    validateChunk(candles, chunk);
                    Instant now = Instant.now();
                    List<HistoricalCandleRecord> completeCandles = candles.stream()
                            .filter(candle -> !candle.bucketEndTime().isAfter(now))
                            .toList();
                    // R1.10: candle persistence and archival-intent recording happen in a
                    // single atomic database transaction (see
                    // HistoricalBackfillRepository#batchUpsertHistoricalCandlesWithArchiveIntent)
                    // instead of the previous two-step persist-then-fire-and-forget-publish,
                    // so a failure recording archival intent rolls back the candle write too
                    // and is safely retried by this very loop (both operations are idempotent).
                    repository.batchUpsertHistoricalCandlesWithArchiveIntent(
                            completeCandles, job.jobId(), chunk.chunkId());
                    candles = completeCandles;
                    failure = null;
                    break;
                } catch (Exception e) {
                    failure = e;
                    if (!isRetryable(e) || attempt == retryAttempts) {
                        break;
                    }
                    try {
                        Thread.sleep(retryDelay(attempt).toMillis());
                    } catch (InterruptedException interrupted) {
                        Thread.currentThread().interrupt();
                        failure = interrupted;
                        break;
                    }
                }
            }

            long durationMs = Duration.ofNanos(System.nanoTime() - startNanos).toMillis();
            if (failure == null) {
                repository.recordChunkAudit(
                        chunk.chunkId(), job.jobId(), job.instrumentToken(),
                        chunk.fromTimestamp(), chunk.toTimestamp(), candles.size(), durationMs, "SUCCESS", null
                );
                repository.reconcileJobProgress(job.jobId(), BackfillJobState.IN_PROGRESS, null);
                successfulChunks++;
                totalPersisted += candles.size();
            } else {
                log.error("Backfill failed for job {} window {} [{} - {}]",
                        job.jobId(), chunk.sequenceIndex(), chunk.fromTimestamp(), chunk.toTimestamp(), failure);
                repository.recordChunkAudit(
                        chunk.chunkId(), job.jobId(), job.instrumentToken(),
                        chunk.fromTimestamp(), chunk.toTimestamp(), 0, durationMs, "FAILED", failure.getMessage()
                );
                repository.reconcileJobProgress(job.jobId(), BackfillJobState.PARTIALLY_FAILED, failure.getMessage());
                failedChunks++;
                if (failure instanceof InterruptedException) {
                    break;
                }
            }
        }

        if (cancelled) {
            repository.reconcileJobProgress(job.jobId(), BackfillJobState.CANCELLED, "Cancelled by operator");
            log.info("Backfill job {} cancelled after {} newly persisted candles", job.jobId(), totalPersisted);
            reconcileCoverageLedgerSafely();
            publishManifestSafely();
            return;
        }

        BackfillJobState finalState = failedChunks == 0
                ? BackfillJobState.COMPLETED
                : successfulChunks > 0 || !completedWindows.isEmpty()
                    ? BackfillJobState.PARTIALLY_FAILED
                    : BackfillJobState.FAILED;
        repository.reconcileJobProgress(job.jobId(), finalState,
                failedChunks == 0 ? null : failedChunks + " historical chunk(s) failed; resume the job to retry");
        log.info("Backfill job {} finished with state {} and {} newly persisted candles",
                job.jobId(), finalState, totalPersisted);
        reconcileCoverageLedgerSafely();
        publishManifestSafely();
    }

    /**
     * Batch 4.2: synchronously reconciles the historical coverage ledger for this job's full
     * instrument/timeframe/date range immediately on reaching a terminal state, so operators/S2/S3
     * see job outcomes reflected without waiting for the next scheduled sweep. A no-op when no
     * coverage service is wired (every pre-4.2 constructor/test call site). Never allowed to
     * affect the job's own persisted outcome — any failure here is logged and swallowed.
     */
    private void reconcileCoverageLedgerSafely() {
        if (coverageService == null) {
            return;
        }
        try {
            TimeFrame timeframe = TimeFrame.fromCode(job.interval().getTimeFrameCode());
            LocalDate from = job.startTime().atZone(MARKET_ZONE).toLocalDate();
            LocalDate to = job.endTime().minusNanos(1).atZone(MARKET_ZONE).toLocalDate();
            coverageService.reconcileJobCompletion(
                    job.instrumentToken(), job.tradingSymbol(), job.derivative(), timeframe, from, to, job.jobId()
            );
        } catch (RuntimeException e) {
            log.warn("Coverage ledger reconciliation failed for backfill job {}: {}", job.jobId(), e.getMessage(), e);
        }
    }

    /**
     * Phase 4.3 reliability fix: delegates entirely to {@link DatasetManifestService#publishReliably}
     * so the automatic completion hook and the manual {@code POST /jobs/{jobId}/manifest/publish}
     * endpoint share identical assembly, deduplication and durable-retry logic — no publish logic
     * is duplicated here anymore. {@code manifestEventPublisher} is retained only for
     * source/binary compatibility with existing constructor call sites and is no longer consulted
     * directly: {@link DatasetManifestService} owns its own publisher reference internally.
     * A no-op when no manifest service is wired (every pre-4.3 constructor/test call site),
     * preserving manual-publish-only behavior exactly. Never allowed to affect the job's own
     * persisted outcome: any failure here is logged and swallowed.
     */
    private void publishManifestSafely() {
        if (datasetManifestService == null) {
            return;
        }
        try {
            var outcome = datasetManifestService.publishReliably(job.jobId());
            log.info("Automatic dataset manifest publish for backfill job {} resulted in {}", job.jobId(), outcome);
        } catch (RuntimeException e) {
            log.warn("Automatic dataset manifest publish failed for backfill job {}: {}", job.jobId(), e.getMessage(), e);
        }
    }

    /**
     * Validates that a chunk's candles belong to the expected instrument/interval/window and
     * arrive in strictly increasing, non-duplicated order.
     */
    private void validateChunk(List<HistoricalCandleRecord> candles, HistoricalChunkWindow chunk) {
        Instant previous = null;
        for (HistoricalCandleRecord candle : candles) {
            if (candle.instrumentToken() != job.instrumentToken()
                    || !candle.sourceProvider().equalsIgnoreCase(job.provider())
                    || candle.interval() != job.interval()
                    || candle.bucketStartTime().isBefore(chunk.fromTimestamp())
                    || !candle.bucketStartTime().isBefore(chunk.toTimestamp())) {
                throw new IllegalArgumentException("Historical API returned a candle outside the requested instrument, interval, or time window");
            }
            if (previous != null && !candle.bucketStartTime().isAfter(previous)) {
                throw new IllegalArgumentException("Historical API returned duplicate or out-of-order candle timestamps");
            }
            if (previous != null
                    && previous.atZone(MARKET_ZONE).toLocalDate()
                    .equals(candle.bucketStartTime().atZone(MARKET_ZONE).toLocalDate())
                    && Duration.between(previous, candle.bucketStartTime()).compareTo(job.interval().getIntervalDuration()) > 0
                    && isUnexplainedGap(candle.bucketStartTime())) {
                log.warn("Potential missing historical candles for token {} between {} and {}",
                        job.instrumentToken(), previous, candle.bucketStartTime());
            }
            previous = candle.bucketStartTime();
        }
        if (coverageService != null) {
            coverageService.validateIntradayOrigins(job, candles);
        }
    }

    /**
     * Returns {@code true} when a detected intraday gap is not explainable by the
     * exchange trading calendar (i.e. the candle falls on a genuine trading day), so
     * that weekends/holidays/special sessions don't generate false "missing candle"
     * warnings. When no calendar is wired (e.g. legacy test construction), every gap
     * is reported, preserving prior behavior.
     */
    private boolean isUnexplainedGap(Instant candleTime) {
        if (tradingDayCalculator == null) {
            return true;
        }
        MarketSegment segment = isOptionOrFuture ? MarketSegment.NSE_FNO : MarketSegment.NSE_EQUITY;
        return tradingDayCalculator.isTradingDay(candleTime.atZone(MARKET_ZONE).toLocalDate(), segment);
    }

    private boolean isRetryable(Exception exception) {
        return exception instanceof RateLimitExhaustedException
                || exception instanceof TransientDataAccessException
                || exception instanceof HistoricalClientException historicalException && historicalException.retryable();
    }

    private Duration retryDelay(int attempt) {
        long millis = Math.min(500L << attempt, MAX_RETRY_DELAY.toMillis());
        return Duration.ofMillis(millis);
    }

    private String windowKey(Instant from, Instant to) {
        return from.toEpochMilli() + ":" + to.toEpochMilli();
    }
}
