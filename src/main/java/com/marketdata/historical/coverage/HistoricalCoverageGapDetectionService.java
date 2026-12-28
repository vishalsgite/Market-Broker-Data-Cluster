package com.marketdata.historical.coverage;

import com.marketdata.calendar.model.MarketSegment;
import com.marketdata.calendar.model.TradingSessionWindow;
import com.marketdata.calendar.resolver.TradingDayCalculator;
import com.marketdata.calendar.service.TradingCalendarService;
import com.marketdata.candle.model.TimeFrame;
import com.marketdata.candle.reconstruction.SessionBuckets;
import com.marketdata.historical.model.HistoricalCandleRecord;
import com.marketdata.historical.model.BackfillJobProgress;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.stereotype.Service;

import java.util.LinkedHashSet;
import java.util.HashSet;
import static com.marketdata.common.constants.MarketTimeConstants.IST_ZONE_ID;
import java.time.Instant;
import java.time.LocalDate;
import java.util.ArrayList;
import java.util.List;
import java.util.UUID;

/**
 * Capability E — reconciles expected NSE/BSE trading days (via the existing calendar package)
 * against actually-persisted {@code market_candles_1m} rows, and records the result in the
 * {@code historical_coverage_ledger} table so operators/S2/S3 can query completeness without
 * manual inspection. Purely read/reconcile — never fabricates or backfills missing candles.
 */
@Service
public class HistoricalCoverageGapDetectionService {
    @org.springframework.beans.factory.annotation.Autowired
    private com.marketdata.calendar.service.ContractSessions sessions;

    private static final Logger log = LoggerFactory.getLogger(HistoricalCoverageGapDetectionService.class);

    private final TradingDayCalculator tradingDayCalculator;
    private final TradingCalendarService tradingCalendarService;
    private final CoverageLedgerRepository ledgerRepository;
    private final double completenessThresholdRatio;

    public HistoricalCoverageGapDetectionService(
            TradingDayCalculator tradingDayCalculator,
            TradingCalendarService tradingCalendarService,
            CoverageLedgerRepository ledgerRepository,
            @Value("${marketdata.historical.coverage.completeness-threshold-ratio:0.9}") double completenessThresholdRatio
    ) {
        this.tradingDayCalculator = tradingDayCalculator;
        this.tradingCalendarService = tradingCalendarService;
        this.ledgerRepository = ledgerRepository;
        this.completenessThresholdRatio = completenessThresholdRatio;
    }

    /**
     * Reconciles a single (instrument, timeframe, trading date) cell and persists the result.
     * Returns {@code null} (no ledger row written) when the date is not an expected trading day
     * for the instrument's segment — such a cell is not a "gap", it simply has no applicable data.
     */
    public CoverageLedgerEntry reconcileDay(
            long instrumentToken, String tradingSymbol, boolean isDerivative, TimeFrame timeframe, LocalDate tradingDate
    ) {
        return reconcileDay(instrumentToken, tradingSymbol, isDerivative, timeframe, tradingDate, CoverageSource.SCHEDULED, null);
    }

    /**
     * Same as {@link #reconcileDay(long, String, boolean, TimeFrame, LocalDate)} but tags the
     * written row with an explicit {@link CoverageSource} and originating job id. Used by
     * job-completion-triggered reconciliation (Batch 4.2) so operators/S2/S3 can tell which path
     * produced a given ledger row.
     */
    public CoverageLedgerEntry reconcileDay(
            long instrumentToken, String tradingSymbol, boolean isDerivative, TimeFrame timeframe, LocalDate tradingDate,
            CoverageSource source, UUID sourceJobId
    ) {
        MarketSegment segment = isDerivative ? MarketSegment.NSE_FNO : MarketSegment.NSE_EQUITY;
        if (sessions==null && !tradingDayCalculator.isTradingDay(tradingDate, segment)) {
            return null;
        }

        var scope = scope(instrumentToken, tradingDate, segment);
        TradingSessionWindow session = scope == null ? tradingCalendarService.getSessionWindow(tradingDate, segment) : scope.hours();
        if (!session.isTradingDay()) return null;
        CandleDayCount dayCount = ledgerRepository.countCandlesForDay(instrumentToken, timeframe, tradingDate);

        var grid = compare(session, timeframe, dayCount, Instant.MIN, Instant.MAX, scope);
        int expectedCandleCount = grid.expected();
        CoverageStatus status;
        if (dayCount.candleCount() == 0) {
            // Completeness refers only to scheduled coordinates. No bar or trade is inferred.
            status = expectedCandleCount==0 && grid.enumerated() ? CoverageStatus.COMPLETE : CoverageStatus.MISSING;
        } else if (grid.complete()) {
            status = CoverageStatus.COMPLETE;
        } else {
            status = CoverageStatus.PARTIAL;
        }

        CoverageLedgerEntry entry = new CoverageLedgerEntry(
                instrumentToken, tradingSymbol, timeframe, tradingDate, isDerivative,
                dayCount.candleCount(), expectedCandleCount, status,
                dayCount.firstCandle(), dayCount.lastCandle(), Instant.now(), source, sourceJobId
        );
        ledgerRepository.upsert(entry);
        if (status != CoverageStatus.COMPLETE) {
            log.warn("Historical coverage gap token={} date={} status={} observed={}/{} missing={} duplicates={} " +
                            "offGrid={} belowThreshold={}", instrumentToken, tradingDate, status, dayCount.candleCount(),
                    expectedCandleCount, grid.missing().size(), grid.duplicates().size(), grid.unexpected().size(),
                    expectedCandleCount - grid.missing().size() < expectedCandleCount * completenessThresholdRatio);
        }
        return entry;
    }

    /** Reconciles every expected trading day in [from, to] (inclusive) for one instrument. */
    public List<CoverageLedgerEntry> reconcileRange(
            long instrumentToken, String tradingSymbol, boolean isDerivative, TimeFrame timeframe,
            LocalDate from, LocalDate to
    ) {
        return reconcileRange(instrumentToken, tradingSymbol, isDerivative, timeframe, from, to, CoverageSource.SCHEDULED, null);
    }

    /**
     * Same as {@link #reconcileRange(long, String, boolean, TimeFrame, LocalDate, LocalDate)} but
     * tags every written row with an explicit {@link CoverageSource} and originating job id.
     */
    public List<CoverageLedgerEntry> reconcileRange(
            long instrumentToken, String tradingSymbol, boolean isDerivative, TimeFrame timeframe,
            LocalDate from, LocalDate to, CoverageSource source, UUID sourceJobId
    ) {
        List<CoverageLedgerEntry> results = new ArrayList<>();
        for (LocalDate date = from; !date.isAfter(to); date = date.plusDays(1)) {
            CoverageLedgerEntry entry = reconcileDay(instrumentToken, tradingSymbol, isDerivative, timeframe, date, source, sourceJobId);
            if (entry != null) {
                results.add(entry);
            }
        }
        return results;
    }

    /**
     * Reconciles the full date range covered by a just-finished backfill job, tagging every
     * written ledger row with {@link CoverageSource#JOB_COMPLETION} and the job's id. Intended to
     * be called synchronously by {@code BackfillWorker} once a job reaches a terminal state, so
     * the ledger reflects job outcomes immediately rather than waiting for the next scheduled
     * sweep. Never throws: failures are logged and swallowed so a ledger-reconciliation problem
     * can never affect backfill job outcome bookkeeping.
     */
    public void reconcileJobCompletion(
            long instrumentToken, String tradingSymbol, boolean isDerivative, TimeFrame timeframe,
            LocalDate from, LocalDate to, UUID jobId
    ) {
        try {
            reconcileRange(instrumentToken, tradingSymbol, isDerivative, timeframe, from, to, CoverageSource.JOB_COMPLETION, jobId);
        } catch (RuntimeException e) {
            log.warn("Coverage ledger reconciliation failed for completed backfill job {} (token={}, timeframe={}): {}",
                    jobId, instrumentToken, timeframe, e.getMessage(), e);
        }
    }

    public List<CoverageLedgerEntry> findGaps(long instrumentToken, TimeFrame timeframe, LocalDate from, LocalDate to) {
        return ledgerRepository.findGaps(instrumentToken, timeframe, from, to);
    }

    public List<BackfilledInstrument> instrumentsUnderCoverage() {
        return ledgerRepository.findDistinctBackfilledInstruments();
    }

    record Grid(int expected, List<Instant> missing, List<Instant> duplicates, List<Instant> unexpected,
                boolean enumerated) {
        boolean complete() {
            return enumerated && expected > 0 && missing.isEmpty() && duplicates.isEmpty() && unexpected.isEmpty();
        }
    }

    // The grid describes bucket starts only. It cannot prove trade coverage,
    // original availability, provider authority or a truncated bar's duration.
    static Grid compare(TradingSessionWindow session, TimeFrame timeframe, CandleDayCount observed) {
        return compare(session, timeframe, observed, Instant.MIN, Instant.MAX, null);
    }

    private static Grid compare(TradingSessionWindow session, TimeFrame timeframe, CandleDayCount observed,
                                Instant from, Instant to, com.marketdata.calendar.service.ContractSessions.Schedule scope) {
        var day = session.date();
        var open = day.atTime(session.tradingStart()).atZone(IST_ZONE_ID).toInstant();
        var close = day.atTime(session.tradingEnd()).atZone(IST_ZONE_ID).toInstant();
        if (!open.isBefore(close)) throw new IllegalArgumentException("Invalid trading session");
        var missing = new LinkedHashSet<Instant>();
        if (timeframe == TimeFrame.ONE_DAY) {
            missing.add(day.atStartOfDay(IST_ZONE_ID).toInstant());
        } else {
            for (var t = open; t.isBefore(close); t = t.plus(timeframe.getDuration())) missing.add(t);
        }
        missing.removeIf(t -> t.isBefore(from) || !t.isBefore(to));
        boolean uncertain = false;
        if (scope != null && (scope.uncertainFrom()!=null || !scope.exceptions().isEmpty())) {
            for (var it=missing.iterator(); it.hasNext();) {
                var t=it.next();
                var end=t.plus(timeframe.getDuration());
                if (timeframe==TimeFrame.ONE_DAY) t=open;
                switch (scope.status(t, end.isAfter(close) || timeframe==TimeFrame.ONE_DAY ? close : end)) {
                    case HALTED, CONFIRMED_NO_TRADE -> it.remove();
                    case UNCERTAIN, CLOSED -> {
                        uncertain=true;
                        if (scope.uncertainFrom()!=null && !t.isBefore(scope.uncertainFrom())) it.remove();
                    }
                    default -> { }
                }
            }
        }
        int expected = missing.size();
        var seen = new HashSet<Instant>();
        var duplicates = new ArrayList<Instant>();
        var unexpected = new ArrayList<Instant>();
        for (var t : observed.coordinates()) {
            if (!seen.add(t)) duplicates.add(t);
            else if (!missing.remove(t)) unexpected.add(t);
        }
        return new Grid(expected, List.copyOf(missing), List.copyOf(duplicates), List.copyOf(unexpected),
                !uncertain && observed.coordinates().size() == observed.candleCount());
    }

    /**
     * A transport can supply the correct width at the wrong origin. Check each ordered
     * chunk against the dated open before writing any row. Off-session evidence and
     * daily provider conventions still require separate coverage qualification.
     */
    private com.marketdata.calendar.service.ContractSessions.Schedule scope(long token, LocalDate day, MarketSegment segment) {
        if (sessions == null) return null;
        var s = sessions.at(day,token,null,Instant.now());
        if (s.hours().segment()!=segment) throw new IllegalArgumentException("Contract and segment disagree");
        return s;
    }

    public void validateIntradayOrigins(BackfillJobProgress job, List<HistoricalCandleRecord> candles) {
        var frame = TimeFrame.fromCode(job.interval().getTimeFrameCode());
        if (frame == TimeFrame.ONE_DAY) return;
        var segment = job.derivative() ? MarketSegment.NSE_FNO : MarketSegment.NSE_EQUITY;
        TradingSessionWindow session = null;
        com.marketdata.calendar.service.ContractSessions.Schedule contract = null;
        for (var candle : candles) {
            var start = candle.bucketStartTime();
            var date = start.atZone(IST_ZONE_ID).toLocalDate();
            if (session == null || !session.date().equals(date)) {
                contract = scope(job.instrumentToken(),date,segment);
                session = contract == null ? tradingCalendarService.getSessionWindow(date, segment) : contract.hours();
            }
            if (contract != null && !contract.permits(start, candle.bucketEndTime().isAfter(contract.close())
                    ? contract.close() : candle.bucketEndTime()))
                throw new IllegalArgumentException("Outside authorized session at " + start);
            if (SessionBuckets.check(session, frame, start) == SessionBuckets.Alignment.MISALIGNED) {
                throw new IllegalArgumentException("MISALIGNED historical candle at " + start + " for " + frame);
            }
        }
    }

    /** Reconcile only this job's own archived inputs, independent of later live fills or other jobs. */
    public List<CoverageLedgerEntry> findJobGaps(BackfillJobProgress job) {
        var segment = job.derivative() ? MarketSegment.NSE_FNO : MarketSegment.NSE_EQUITY;
        var timeframe = TimeFrame.fromCode(job.interval().getTimeFrameCode());
        var first = job.startTime().atZone(IST_ZONE_ID).toLocalDate();
        var last = job.endTime().minusNanos(1).atZone(IST_ZONE_ID).toLocalDate();
        var byDay = ledgerRepository.jobCoordinates(job).stream().collect(
                java.util.stream.Collectors.groupingBy(t -> t.atZone(IST_ZONE_ID).toLocalDate()));
        List<CoverageLedgerEntry> gaps = new ArrayList<>();
        for (var day = first; !day.isAfter(last); day = day.plusDays(1)) {
            if (sessions==null && !tradingDayCalculator.isTradingDay(day, segment)) continue;
            var contract = scope(job.instrumentToken(),day,segment);
            var session = contract == null ? tradingCalendarService.getSessionWindow(day, segment) : contract.hours();
            if (!session.isTradingDay()) continue;
            var coordinates = byDay.remove(day);
            var rows = coordinates == null ? CandleDayCount.EMPTY : CandleDayCount.observed(coordinates);
            var grid = compare(session, timeframe, rows, job.startTime(), job.endTime(), contract);
            if (grid.complete() || (grid.enumerated() && grid.expected() == 0 && rows.candleCount() == 0)) continue;
            gaps.add(new CoverageLedgerEntry(job.instrumentToken(), job.tradingSymbol(), timeframe, day,
                    job.derivative(), rows.candleCount(), grid.expected(),
                    rows.candleCount() == 0 ? CoverageStatus.MISSING : CoverageStatus.PARTIAL,
                    rows.firstCandle(), rows.lastCandle(), Instant.now(), CoverageSource.JOB_COMPLETION, job.jobId()));
        }
        if (!byDay.isEmpty()) throw new IllegalStateException("Chart rows outside the job's trading dates");
        return gaps;
    }

}
