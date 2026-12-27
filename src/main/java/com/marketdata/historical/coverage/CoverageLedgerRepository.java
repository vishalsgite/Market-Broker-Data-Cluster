package com.marketdata.historical.coverage;

import com.marketdata.candle.model.TimeFrame;
import com.marketdata.historical.model.BackfillJobProgress;

import java.time.LocalDate;
import java.util.List;

/**
 * Persistence boundary for the historical coverage ledger (Capability E). Additive to the
 * existing {@code historical_backfill_jobs}/{@code historical_chunk_executions} schema — this
 * repository only reads instrument/token identity from {@code historical_backfill_jobs} and
 * writes to the new {@code historical_coverage_ledger} table.
 */
public interface CoverageLedgerRepository {

    /** Insert or update the ledger row for a single (instrument, timeframe, trading date) cell. */
    void upsert(CoverageLedgerEntry entry);

    /** Ledger rows with status other than {@link CoverageStatus#COMPLETE} within the given window. */
    List<CoverageLedgerEntry> findGaps(long instrumentToken, TimeFrame timeframe, LocalDate from, LocalDate to);

    /** Observed closed, non-synthetic bucket coordinates and bounds for one instrument/timeframe/trading-day cell. */
    CandleDayCount countCandlesForDay(long instrumentToken, TimeFrame timeframe, LocalDate tradingDate);

    /**
     * Distinct instruments that have ever had a historical backfill job submitted — the universe
     * the scheduled gap-detection job reconciles. Deliberately scoped to already-backfilled
     * instruments rather than the full instrument master, since coverage is only meaningful for
     * instruments this service has actually attempted to ingest.
     */
    List<BackfilledInstrument> findDistinctBackfilledInstruments();

    /** Physical candles shared across providers and jobs cannot prove the requested job received a bar. */
    List<java.time.Instant> jobCoordinates(BackfillJobProgress job);

}
