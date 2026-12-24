package com.marketdata.historical.archive;

import java.math.BigDecimal;
import java.nio.charset.StandardCharsets;
import java.time.Instant;
import java.util.UUID;

/**
 * Versioned JSON event published to the Kafka historical/archive topic (Phase 7).
 *
 * <p>This is a deliberately plain, self-describing JSON schema rather than a shared
 * binary class with the downstream Flink job: the Flink job module is an
 * independently built artifact (see {@code flink-datalake/}) with its own
 * dependency graph, exactly like the Java-Rust canonical event contract established
 * in Phase 3 uses versioned JSON/field compatibility rather than a shared jar.
 * Consumers must tolerate unknown additional fields and must check
 * {@link #schemaVersion()} before assuming field semantics.</p>
 *
 * <p>Every field needed for "no silent data loss" / "every archived record is
 * traceable" (Phase 7 mandate section 6) is included: canonical identity, provider
 * and provider-token traceability, the originating backfill job/chunk, both the
 * candle's own timestamps and the publish-time timestamp, and full OHLCV+OI with
 * {@link BigDecimal} precision (serialized as JSON strings, never floating point,
 * to avoid rounding errors in financial values).</p>
 */
public record HistoricalArchiveRecord(
        int schemaVersion,
        UUID recordId,
        String canonicalInstrumentId,
        String provider,
        long providerInstrumentToken,
        String exchange,
        String segment,
        String tradingSymbol,
        String interval,
        Instant bucketStartTime,
        Instant bucketEndTime,
        BigDecimal open,
        BigDecimal high,
        BigDecimal low,
        BigDecimal close,
        long volume,
        Long openInterest,
        UUID sourceJobId,
        UUID sourceChunkId,
        Instant ingestedAt,
        String sourceSystem,
        int archiveSequence,
        @com.fasterxml.jackson.annotation.JsonInclude(com.fasterxml.jackson.annotation.JsonInclude.Include.NON_NULL)
        Instant knownAt
) {
    /** Older payloads do not convey original availability. Never infer it from a replay clock. */
    public HistoricalArchiveRecord(
        int schemaVersion,
        UUID recordId,
        String canonicalInstrumentId,
        String provider,
        long providerInstrumentToken,
        String exchange,
        String segment,
        String tradingSymbol,
        String interval,
        Instant bucketStartTime,
        Instant bucketEndTime,
        BigDecimal open,
        BigDecimal high,
        BigDecimal low,
        BigDecimal close,
        long volume,
        Long openInterest,
        UUID sourceJobId,
        UUID sourceChunkId,
        Instant ingestedAt,
        String sourceSystem,
        int archiveSequence
    ) {
        this(schemaVersion, recordId, canonicalInstrumentId, provider, providerInstrumentToken, exchange,
                segment, tradingSymbol, interval, bucketStartTime, bucketEndTime, open, high, low, close, volume,
                openInterest, sourceJobId, sourceChunkId, ingestedAt, sourceSystem, archiveSequence, null);
    }

    /**
     * Schema version 2 (Phase 5.2): adds {@code archiveSequence}, an additive, optional
     * field (per {@code D7} schema-evolution policy -- new nullable/defaulted columns, not a
     * breaking change). A consumer that only understands version 1 can safely ignore it.
     * See {@code docs/service-1-phase5/PHASE_5_2_DATA_CONSISTENCY_CORRECTIONS.md} section 3.
     */
    public static final int CURRENT_SCHEMA_VERSION = 2;
    public static final String SOURCE_SYSTEM_HISTORICAL_BACKFILL = "S1-HISTORICAL-BACKFILL";

    /**
     * Pseudo source-job id for records published from the live correction path (no real
     * {@code historical_backfill_jobs} row exists for a live correction). Fixed, well-known
     * UUID so these records remain distinguishable from any real backfill job id without
     * requiring the Iceberg {@code source_job_id} column to become nullable.
     */
    public static final UUID LIVE_CORRECTION_PSEUDO_JOB_ID =
            UUID.fromString("00000000-0000-0000-0000-000000000C07");
    public static final String SOURCE_SYSTEM_LIVE_CORRECTION = "S1-LIVE-CORRECTION";

    /**
     * Pseudo source-job id for records published from the normal (non-corrected) live
     * 1-minute candle-close path (AGENTS.md remediation: completed live candles previously
     * had no archival route at all -- only historical backfill and live corrections did).
     * No real {@code historical_backfill_jobs} row exists for a normal live candle either, so
     * this mirrors {@link #LIVE_CORRECTION_PSEUDO_JOB_ID}'s fixed-sentinel approach with a
     * distinct well-known UUID.
     */
    public static final UUID LIVE_NORMAL_PSEUDO_JOB_ID =
            UUID.fromString("00000000-0000-0000-0000-000000000C08");
    public static final String SOURCE_SYSTEM_LIVE_NORMAL = "S1-LIVE-NORMAL";

    /**
     * R1.11: deterministic logical archival identity, stable across retries, restarts and
     * re-dispatch. Derived from exactly the dimensions the mandate calls out as the logical
     * identity of an archived observation -- canonical instrument, provider, timeframe,
     * bucket, provenance ({@code sourceSystem}) and revision ({@code archiveSequence}) -- and
     * nothing time-of-publish-dependent, so re-publishing (chunk retry, outbox re-dispatch
     * after a crash, replaying a legacy spool file) always recomputes the exact same id for
     * the exact same logical observation, instead of minting a new random one every time.
     *
     * <p>A genuinely new correction always carries a strictly greater {@code revision}
     * (the persisted {@code correction_sequence} ordinal), so it is deliberately a distinct
     * logical id from the observation it supersedes -- never deduplicated against it.</p>
     */
    public static UUID computeLogicalEventId(
            String canonicalInstrumentId, String provider, String timeframe,
            Instant bucketStartTime, String sourceSystem, int revision
    ) {
        String key = String.join("|",
                canonicalInstrumentId, provider, timeframe,
                bucketStartTime.toString(), sourceSystem, Integer.toString(revision));
        return UUID.nameUUIDFromBytes(key.getBytes(StandardCharsets.UTF_8));
    }

    /** Unknown source availability remains archival evidence only. Never substitute ingestion time. */
    public void checkCompletion() {
        if (bucketStartTime == null || bucketEndTime == null || !bucketEndTime.isAfter(bucketStartTime)
                || ingestedAt == null || ingestedAt.isBefore(bucketEndTime)
                || (knownAt != null && (knownAt.isBefore(bucketEndTime) || knownAt.isAfter(ingestedAt)))) {
            throw new IllegalArgumentException("Invalid completed candle chronology");
        }
        if (knownAt != null) {
            for (var frame : com.marketdata.candle.model.TimeFrame.values()) {
                if ((frame.name().equals(interval) || frame.getCode().equals(interval))
                        && !bucketEndTime.equals(bucketStartTime.plus(frame.getDuration())))
                    throw new IllegalArgumentException("Incomplete archive interval");
            }
        }
    }
}
