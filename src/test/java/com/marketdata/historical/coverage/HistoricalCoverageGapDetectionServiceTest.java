package com.marketdata.historical.coverage;

import com.marketdata.calendar.model.MarketSegment;
import com.marketdata.calendar.model.MarketSessionState;
import com.marketdata.calendar.model.MarketTimingConfig;
import com.marketdata.calendar.model.TradingSessionWindow;
import com.marketdata.calendar.resolver.TradingDayCalculator;
import com.marketdata.calendar.service.TradingCalendarService;
import com.marketdata.candle.model.TimeFrame;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

import java.time.Instant;
import java.time.LocalDate;
import java.util.List;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.mockito.ArgumentMatchers.anyLong;
import static org.mockito.ArgumentMatchers.eq;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

/** Capability E / Task 4.1: expected-trading-day reconciliation and status classification logic. */
class HistoricalCoverageGapDetectionServiceTest {

    private static final long TOKEN = 501;
    private static final String SYMBOL = "NIFTY 50";
    private static final LocalDate TRADING_DAY = LocalDate.of(2026, 1, 5); // a Monday
    private static final double THRESHOLD_RATIO = 0.9;

    private TradingDayCalculator tradingDayCalculator;
    private TradingCalendarService tradingCalendarService;
    private CoverageLedgerRepository ledgerRepository;
    private HistoricalCoverageGapDetectionService service;

    @BeforeEach
    void setUp() {
        tradingDayCalculator = mock(TradingDayCalculator.class);
        tradingCalendarService = mock(TradingCalendarService.class);
        ledgerRepository = mock(CoverageLedgerRepository.class);
        service = new HistoricalCoverageGapDetectionService(
                tradingDayCalculator, tradingCalendarService, ledgerRepository, THRESHOLD_RATIO);

        // Replicates the pre-existing standard-hours expectation (375 one-minute candles) for both
        // segments unless a test explicitly overrides it with a special (e.g. shortened) session window.
        when(tradingCalendarService.getSessionWindow(org.mockito.ArgumentMatchers.any(), eq(MarketSegment.NSE_EQUITY)))
                .thenReturn(standardWindow(MarketSegment.NSE_EQUITY));
        when(tradingCalendarService.getSessionWindow(org.mockito.ArgumentMatchers.any(), eq(MarketSegment.NSE_FNO)))
                .thenReturn(standardWindow(MarketSegment.NSE_FNO));
    }

    static TradingSessionWindow standardWindow(MarketSegment segment) {
        MarketTimingConfig cfg = segment == MarketSegment.NSE_FNO
                ? MarketTimingConfig.defaultNseFno() : MarketTimingConfig.defaultNseEquity();
        return new TradingSessionWindow(TRADING_DAY, segment, MarketSessionState.REGULAR_TRADING,
                cfg.standardPreOpenStart(), cfg.standardPreOpenEnd(), cfg.standardTradingStart(),
                cfg.standardTradingEnd(), cfg.standardPostCloseEnd(), true);
    }

    private static CandleDayCount session(String start, int n) {
        return CandleDayCount.observed(java.util.stream.IntStream.range(0, n)
                .mapToObj(i -> Instant.parse(start).plusSeconds(60L * i)).toList());
    }

    @Test
    void nonTradingDayIsSkippedWithNoLedgerWrite() {
        when(tradingDayCalculator.isTradingDay(TRADING_DAY, MarketSegment.NSE_EQUITY)).thenReturn(false);

        CoverageLedgerEntry entry = service.reconcileDay(TOKEN, SYMBOL, false, TimeFrame.ONE_MINUTE, TRADING_DAY);

        assertNull(entry);
        verify(ledgerRepository, never()).upsert(org.mockito.ArgumentMatchers.any());
    }

    @Test
    void zeroCandlesClassifiedAsMissing() {
        when(tradingDayCalculator.isTradingDay(TRADING_DAY, MarketSegment.NSE_EQUITY)).thenReturn(true);
        when(ledgerRepository.countCandlesForDay(TOKEN, TimeFrame.ONE_MINUTE, TRADING_DAY))
                .thenReturn(CandleDayCount.EMPTY);

        CoverageLedgerEntry entry = service.reconcileDay(TOKEN, SYMBOL, false, TimeFrame.ONE_MINUTE, TRADING_DAY);

        assertEquals(CoverageStatus.MISSING, entry.status());
        verify(ledgerRepository).upsert(entry);
    }

    @Test
    void muhuratSessionUsesActualSessionWindowNotStandardHoursForExpectedCount() {
        // Muhurat window is 18:15-19:15 (60 one-minute candles), not the standard 375.
        when(tradingDayCalculator.isTradingDay(TRADING_DAY, MarketSegment.NSE_EQUITY)).thenReturn(true);
        TradingSessionWindow muhuratWindow = new TradingSessionWindow(
                TRADING_DAY, MarketSegment.NSE_EQUITY, MarketSessionState.SPECIAL_SESSION,
                java.time.LocalTime.of(18, 0), java.time.LocalTime.of(18, 15),
                java.time.LocalTime.of(18, 15), java.time.LocalTime.of(19, 15),
                java.time.LocalTime.of(19, 15), true);
        when(tradingCalendarService.getSessionWindow(TRADING_DAY, MarketSegment.NSE_EQUITY)).thenReturn(muhuratWindow);
        when(ledgerRepository.countCandlesForDay(TOKEN, TimeFrame.ONE_MINUTE, TRADING_DAY))
                .thenReturn(session("2026-01-05T12:45:00Z", 60));

        CoverageLedgerEntry entry = service.reconcileDay(TOKEN, SYMBOL, false, TimeFrame.ONE_MINUTE, TRADING_DAY);

        assertEquals(60, entry.expectedCandleCount());
        assertEquals(CoverageStatus.COMPLETE, entry.status());
    }

    @Test
    void candlesBelowThresholdClassifiedAsPartial() {
        // Expected = 375 one-minute candles (9:15-15:30 NSE_EQUITY session); threshold ratio 0.9 => 337.5
        when(tradingDayCalculator.isTradingDay(TRADING_DAY, MarketSegment.NSE_EQUITY)).thenReturn(true);
        when(ledgerRepository.countCandlesForDay(TOKEN, TimeFrame.ONE_MINUTE, TRADING_DAY))
                .thenReturn(new CandleDayCount(200, Instant.parse("2026-01-05T03:45:00Z"), Instant.parse("2026-01-05T07:00:00Z")));

        CoverageLedgerEntry entry = service.reconcileDay(TOKEN, SYMBOL, false, TimeFrame.ONE_MINUTE, TRADING_DAY);

        assertEquals(CoverageStatus.PARTIAL, entry.status());
        assertEquals(375, entry.expectedCandleCount());
        assertEquals(200, entry.candleCount());
    }

    @Test
    void candlesAtOrAboveThresholdClassifiedAsComplete() {
        when(tradingDayCalculator.isTradingDay(TRADING_DAY, MarketSegment.NSE_EQUITY)).thenReturn(true);
        when(ledgerRepository.countCandlesForDay(TOKEN, TimeFrame.ONE_MINUTE, TRADING_DAY))
                .thenReturn(session("2026-01-05T03:45:00Z", 375));

        CoverageLedgerEntry entry = service.reconcileDay(TOKEN, SYMBOL, false, TimeFrame.ONE_MINUTE, TRADING_DAY);

        assertEquals(CoverageStatus.COMPLETE, entry.status());
    }

    @Test
    void derivativeInstrumentUsesNseFnoSegmentForTradingDayCheck() {
        when(tradingDayCalculator.isTradingDay(TRADING_DAY, MarketSegment.NSE_FNO)).thenReturn(true);
        when(ledgerRepository.countCandlesForDay(anyLong(), eq(TimeFrame.ONE_MINUTE), eq(TRADING_DAY)))
                .thenReturn(CandleDayCount.EMPTY);

        CoverageLedgerEntry entry = service.reconcileDay(256265, "NIFTY-FUT", true, TimeFrame.ONE_MINUTE, TRADING_DAY);

        assertEquals(CoverageStatus.MISSING, entry.status());
        assertEquals(true, entry.isDerivative());
        verify(tradingDayCalculator, never()).isTradingDay(TRADING_DAY, MarketSegment.NSE_EQUITY);
    }

    @Test
    void reconcileRangeSkipsNonTradingDaysAndReturnsOnlyApplicableCells() {
        LocalDate saturday = LocalDate.of(2026, 1, 10);
        LocalDate sunday = LocalDate.of(2026, 1, 11);
        LocalDate monday = LocalDate.of(2026, 1, 12);

        when(tradingDayCalculator.isTradingDay(saturday, MarketSegment.NSE_EQUITY)).thenReturn(false);
        when(tradingDayCalculator.isTradingDay(sunday, MarketSegment.NSE_EQUITY)).thenReturn(false);
        when(tradingDayCalculator.isTradingDay(monday, MarketSegment.NSE_EQUITY)).thenReturn(true);
        var w=standardWindow(MarketSegment.NSE_EQUITY);
        when(tradingCalendarService.getSessionWindow(monday,MarketSegment.NSE_EQUITY)).thenReturn(
                new TradingSessionWindow(monday,w.segment(),w.currentState(),w.preOpenStart(),w.preOpenEnd(),
                        w.tradingStart(),w.tradingEnd(),w.postCloseEnd(),true));
        when(ledgerRepository.countCandlesForDay(TOKEN, TimeFrame.ONE_MINUTE, monday))
                .thenReturn(session("2026-01-12T03:45:00Z", 375));

        List<CoverageLedgerEntry> entries = service.reconcileRange(TOKEN, SYMBOL, false, TimeFrame.ONE_MINUTE, saturday, monday);

        assertEquals(1, entries.size());
        assertEquals(monday, entries.get(0).tradingDate());
        assertEquals(CoverageStatus.COMPLETE, entries.get(0).status());
    }

    @Test
    void findGapsDelegatesToRepository() {
        LocalDate from = LocalDate.of(2026, 1, 1);
        LocalDate to = LocalDate.of(2026, 1, 31);
        List<CoverageLedgerEntry> expected = List.of();
        when(ledgerRepository.findGaps(TOKEN, TimeFrame.ONE_MINUTE, from, to)).thenReturn(expected);

        List<CoverageLedgerEntry> actual = service.findGaps(TOKEN, TimeFrame.ONE_MINUTE, from, to);

        assertEquals(expected, actual);
    }

    @Test
    void reconcileJobCompletionTagsWrittenRowsWithJobLineage() {
        java.util.UUID jobId = java.util.UUID.randomUUID();
        when(tradingDayCalculator.isTradingDay(TRADING_DAY, MarketSegment.NSE_EQUITY)).thenReturn(true);
        when(ledgerRepository.countCandlesForDay(TOKEN, TimeFrame.ONE_MINUTE, TRADING_DAY))
                .thenReturn(session("2026-01-05T03:45:00Z", 375));

        service.reconcileJobCompletion(TOKEN, SYMBOL, false, TimeFrame.ONE_MINUTE, TRADING_DAY, TRADING_DAY, jobId);

        org.mockito.ArgumentCaptor<CoverageLedgerEntry> captor = org.mockito.ArgumentCaptor.forClass(CoverageLedgerEntry.class);
        verify(ledgerRepository).upsert(captor.capture());
        assertEquals(com.marketdata.historical.coverage.CoverageSource.JOB_COMPLETION, captor.getValue().source());
        assertEquals(jobId, captor.getValue().sourceJobId());
    }

    @Test
    void reconcileJobCompletionNeverThrowsEvenWhenRepositoryFails() {
        java.util.UUID jobId = java.util.UUID.randomUUID();
        when(tradingDayCalculator.isTradingDay(TRADING_DAY, MarketSegment.NSE_EQUITY))
                .thenThrow(new RuntimeException("calendar unavailable"));

        // Must not throw -- a ledger reconciliation failure can never affect the backfill job's own outcome.
        service.reconcileJobCompletion(TOKEN, SYMBOL, false, TimeFrame.ONE_MINUTE, TRADING_DAY, TRADING_DAY, jobId);
    }

    @Test
    void scheduledReconcileDayDefaultsToScheduledSourceWithNoJobId() {
        when(tradingDayCalculator.isTradingDay(TRADING_DAY, MarketSegment.NSE_EQUITY)).thenReturn(true);
        when(ledgerRepository.countCandlesForDay(TOKEN, TimeFrame.ONE_MINUTE, TRADING_DAY))
                .thenReturn(CandleDayCount.EMPTY);

        CoverageLedgerEntry entry = service.reconcileDay(TOKEN, SYMBOL, false, TimeFrame.ONE_MINUTE, TRADING_DAY);

        assertEquals(com.marketdata.historical.coverage.CoverageSource.SCHEDULED, entry.source());
        assertNull(entry.sourceJobId());
    }

    @org.junit.jupiter.params.ParameterizedTest
    @org.junit.jupiter.params.provider.ValueSource(strings = {
            "complete", "interior", "concealed", "duplicate", "first", "last", "disjoint",
            "empty", "holiday", "short", "special", "corrected"
    })
    void exactScheduledCoordinateSet(String variant) {
        var segment = MarketSegment.NSE_EQUITY;
        if (variant.equals("holiday")) {
            when(tradingDayCalculator.isTradingDay(TRADING_DAY, segment)).thenReturn(false);
            assertNull(service.reconcileDay(TOKEN, SYMBOL, false, TimeFrame.ONE_MINUTE, TRADING_DAY));
            org.mockito.Mockito.verifyNoInteractions(ledgerRepository);
            return;
        }
        when(tradingDayCalculator.isTradingDay(TRADING_DAY, segment)).thenReturn(true);
        boolean special = variant.equals("special");
        int expected = special ? 60 : variant.equals("short") ? 105 : 375;
        var start = Instant.parse(special ? "2026-01-05T12:45:00Z" : "2026-01-05T03:45:00Z");
        var opening = java.time.LocalTime.parse(special ? "18:15" : "09:15");
        var closing = java.time.LocalTime.parse(special ? "19:15" : expected == 105 ? "11:00" : "15:30");
        var window = new TradingSessionWindow(TRADING_DAY, segment, special ? MarketSessionState.SPECIAL_SESSION
                : MarketSessionState.REGULAR_TRADING, opening.minusMinutes(15), opening, opening, closing, closing, true);
        when(tradingCalendarService.getSessionWindow(TRADING_DAY, segment)).thenReturn(window);

        var scheduled = java.util.stream.IntStream.range(0, expected)
                .mapToObj(i -> start.plusSeconds(i * 60L)).toList();
        var missing = switch (variant) {
            case "interior", "concealed", "corrected" -> List.of(scheduled.get(175));
            case "first" -> List.of(scheduled.getFirst());
            case "last" -> List.of(scheduled.getLast());
            case "disjoint" -> List.of(scheduled.get(3), scheduled.get(25), scheduled.get(367));
            case "empty" -> scheduled;
            default -> List.<Instant>of();
        };
        var repeated = variant.equals("duplicate") || variant.equals("concealed")
                ? List.of(scheduled.getFirst()) : List.<Instant>of();
        var rows = new java.util.ArrayList<>(scheduled);
        rows.removeAll(missing);
        rows.addAll(repeated);
        java.util.Collections.reverse(rows);
        var counts = CandleDayCount.observed(rows);
        var grid = HistoricalCoverageGapDetectionService.compare(window, TimeFrame.ONE_MINUTE, counts);
        assertEquals(missing, grid.missing());
        assertEquals(repeated, grid.duplicates());
        assertEquals(List.of(), grid.unexpected());
        when(ledgerRepository.countCandlesForDay(TOKEN, TimeFrame.ONE_MINUTE, TRADING_DAY))
                .thenReturn(counts, CandleDayCount.observed(scheduled));
        var ledger = service.reconcileDay(TOKEN, SYMBOL, false, TimeFrame.ONE_MINUTE, TRADING_DAY);
        assertEquals(expected, ledger.expectedCandleCount());
        assertEquals(rows.size(), ledger.candleCount());
        assertEquals(rows.isEmpty() ? CoverageStatus.MISSING : missing.isEmpty() && repeated.isEmpty()
                ? CoverageStatus.COMPLETE : CoverageStatus.PARTIAL, ledger.status());
        if (variant.equals("corrected")) {
            var corrected = service.reconcileDay(TOKEN, SYMBOL, false, TimeFrame.ONE_MINUTE, TRADING_DAY);
            assertEquals(CoverageStatus.COMPLETE, corrected.status());
            assertEquals(375, corrected.candleCount());
        }
        System.out.printf("TEN grid=%s expected=%d observed=%d missing=%d duplicates=%d status=%s%n",
                variant, expected, rows.size(), missing.size(), repeated.size(), ledger.status());
    }

}
