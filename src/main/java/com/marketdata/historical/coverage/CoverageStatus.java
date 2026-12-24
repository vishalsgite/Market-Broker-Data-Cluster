package com.marketdata.historical.coverage;

/**
 * Per-day completeness state for a single (instrument, timeframe, trading date) cell in the
 * {@link CoverageLedgerRepository}. Capability E (historical data coverage ledger and gap
 * detection) — see {@code docs/service-1-audit/FUTURE_CAPABILITY_RECOMMENDATIONS.md}.
 */
public enum CoverageStatus {
    /** Each expected closed bucket is present exactly once. No assertion of trade completeness. */
    COMPLETE,
    /** Coordinate evidence is missing or inconsistent. */
    PARTIAL,
    /** No candles persisted at all for a trading day that was expected to have data. */
    MISSING
}
