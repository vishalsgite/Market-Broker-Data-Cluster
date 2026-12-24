package com.marketdata.candle.repository;

import com.marketdata.candle.model.CandleBar;
import com.marketdata.candle.model.CandleCorrectionRecord;
import com.marketdata.candle.identity.CandleIdentityConflict;
import com.marketdata.candle.identity.CandleIdentityConflictRepository;
import com.marketdata.candle.metrics.CandleMetricsRecorder;
import com.marketdata.candle.model.TimeFrame;
import com.marketdata.instrument.canonical.CanonicalInstrumentIdResolver;
import com.marketdata.instrument.canonical.LiveMarketDataProvider;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.jdbc.core.RowMapper;
import org.springframework.jdbc.core.namedparam.MapSqlParameterSource;
import org.springframework.jdbc.core.namedparam.NamedParameterJdbcTemplate;
import org.springframework.stereotype.Repository;
import org.springframework.transaction.annotation.Transactional;

import java.sql.ResultSet;
import java.sql.SQLException;
import java.sql.Timestamp;
import java.sql.Types;
import java.time.Instant;
import java.util.*;

@Repository
public class JdbcCandleRepository implements CandleRepository {

    private static final Logger log = LoggerFactory.getLogger(JdbcCandleRepository.class);

    private final NamedParameterJdbcTemplate jdbcTemplate;
    private final CanonicalInstrumentIdResolver canonicalIdResolver;
    private final LiveMarketDataProvider liveProvider;
    private final CandleMetricsRecorder metrics;
    private final CandleIdentityConflictRepository conflictRepository;
    private final com.marketdata.historical.archive.HistoricalArchiveEventPublisher archivePublisher;

    public JdbcCandleRepository(
            NamedParameterJdbcTemplate jdbcTemplate,
            CanonicalInstrumentIdResolver canonicalIdResolver,
            LiveMarketDataProvider liveProvider,
            CandleMetricsRecorder metrics
    ) {
        this(jdbcTemplate, canonicalIdResolver, liveProvider, metrics, null);
    }

    /**
     * Full constructor additionally accepting the conflict-audit repository used to durably
     * preserve rejected candidate rows (Part 1 remediation follow-up). {@code null} is accepted
     * (every pre-existing constructor/test above) and simply skips the best-effort audit write,
     * leaving the existing WARN log + metric as the sole signal -- unchanged prior behavior.
     */
    public JdbcCandleRepository(
            NamedParameterJdbcTemplate jdbcTemplate,
            CanonicalInstrumentIdResolver canonicalIdResolver,
            LiveMarketDataProvider liveProvider,
            CandleMetricsRecorder metrics,
            CandleIdentityConflictRepository conflictRepository
    ) {
        this(jdbcTemplate, canonicalIdResolver, liveProvider, metrics, conflictRepository, null);
    }

    /**
     * Full constructor additionally accepting the Batch 2 (R1.10) archive-event publisher, used
     * by {@link #upsertWithArchiveIntent} to record durable archival intent in the SAME
     * database transaction as the closed candle's own persistence. {@code null} is accepted
     * (every pre-existing constructor/test above) and makes {@link #upsertWithArchiveIntent}
     * behave exactly like {@link #upsert} -- unchanged prior behavior for any caller not yet
     * migrated to the atomic method.
     */
    @org.springframework.beans.factory.annotation.Autowired
    public JdbcCandleRepository(
            NamedParameterJdbcTemplate jdbcTemplate,
            CanonicalInstrumentIdResolver canonicalIdResolver,
            LiveMarketDataProvider liveProvider,
            CandleMetricsRecorder metrics,
            CandleIdentityConflictRepository conflictRepository,
            com.marketdata.historical.archive.HistoricalArchiveEventPublisher archivePublisher
    ) {
        this.jdbcTemplate = jdbcTemplate;
        this.canonicalIdResolver = canonicalIdResolver;
        this.liveProvider = liveProvider;
        this.metrics = metrics;
        this.conflictRepository = conflictRepository;
        this.archivePublisher = archivePublisher;
    }


    private static final RowMapper<CandleBar> ROW_MAPPER = new RowMapper<>() {
        @Override
        public CandleBar mapRow(ResultSet rs, int rowNum) throws SQLException {
            Instant bucket = rs.getTimestamp("bucket").toInstant();
            String tfCode = rs.getString("timeframe");
            TimeFrame tf = resolveTimeFrame(tfCode);
            boolean isSynthetic = rs.getBoolean("is_synthetic");

            var stored = rs.getTimestamp("source_updated_at");
            return new CandleBar(
                    rs.getLong("instrument_token"),
                    bucket,
                    bucket.plus(tf.getDuration()),
                    tf,
                    rs.getBigDecimal("open_price"),
                    rs.getBigDecimal("high_price"),
                    rs.getBigDecimal("low_price"),
                    rs.getBigDecimal("close_price"),
                    rs.getLong("volume"),
                    rs.getObject("open_interest", Long.class),
                    rs.getInt("tick_count"),
                    rs.getBoolean("is_closed"),
                    isSynthetic,
                    stored == null ? null : stored.toInstant()
            );
        }
    };

    private static TimeFrame resolveTimeFrame(String code) {
        if (code == null || code.isBlank()) {
            return TimeFrame.ONE_MINUTE;
        }
        for (TimeFrame tf : TimeFrame.values()) {
            if (tf.getCode().equalsIgnoreCase(code) || tf.name().equalsIgnoreCase(code)) {
                return tf;
            }
        }
        return TimeFrame.ONE_MINUTE;
    }

    @Override
    @Transactional
    public void upsert(CandleBar candle) {
        upsertBatch(Collections.singletonList(candle));
    }

    /**
     * R1.10: atomic variant of {@link #upsert} for a single closed 1-minute candle that
     * additionally records durable archival intent in the SAME database transaction (default
     * Spring proxy propagation joins the transaction already opened on entry to this method)
     * as the candle's own persistence. A failure recording archival intent (via
     * {@link com.marketdata.historical.archive.HistoricalArchiveEventPublisher#publishNormalLiveCandleOrThrow})
     * rolls back the candle write too, so the live-ingestion caller does not silently lose the
     * in-memory closed candle: it remains available to be retried from the original tick
     * stream / caller logic.
     *
     * <p>No-op fallback: with no archive publisher wired (every pre-R1.10 constructor/test),
     * this behaves exactly like {@link #upsert} -- unchanged prior behavior.</p>
     */
    @Override
    @Transactional
    public void upsertWithArchiveIntent(CandleBar candle) {
        writeBatch(Collections.singletonList(candle), true);
    }

    @Override
    @Transactional
    public void upsertBatch(Collection<CandleBar> candles) {
        writeBatch(candles, false);
    }

    private void writeBatch(Collection<CandleBar> candles, boolean archive) {
        if (candles == null || candles.isEmpty()) return;

        // Part 1 / Task 1.1: `(bucket, instrument_token, timeframe)` is the only uniqueness key
        // on this hypertable -- it carries no provider dimension, so a live Kite instrument
        // token can numerically collide with an unrelated historical Dhan/AngelOne security id
        // in the same minute bucket (independent provider token namespaces). Without the WHERE
        // guard below, this upsert would unconditionally overwrite ANY existing row -- including
        // a HISTORICAL row for a different real-world instrument -- silently corrupting it and
        // mislabeling it as live Kite data.
        //
        // Guard rule (tightened post-review: a reused/expired token, or a corrected canonical
        // mapping, can make an existing LIVE row and an incoming LIVE candidate disagree on
        // canonical identity even though both are nominally "live" -- "data_source = LIVE"
        // alone must never be treated as sufficient proof of same-instrument identity):
        //   (a) existing row is LIVE AND (canonical identity is unresolved on either side, OR
        //       resolved and matching) -- the normal incremental-build case, or a recognized
        //       same-instrument continuation; or
        //   (b) existing row is NOT LIVE but canonical identity is resolved on both sides and
        //       matches -- promoting a historical row to the authoritative live record once
        //       same-instrument identity is proven.
        // Any other case -- including same-provider/same-"LIVE" rows whose resolved canonical
        // ids actively disagree (token reuse across an expired contract, or a canonical mapping
        // correction that was never explicitly reconciled) -- is a genuine identity conflict:
        // the write is dropped (never silently merged or reclassified) and durably recorded via
        // CandleIdentityConflictRepository plus CandleMetricsRecorder
        // #recordCrossProviderIdentityConflict for operator follow-up. See AGENTS.md Critical
        // Invariant: never fabricate, silently default, or silently reclassify market data.
        String sql = """
            INSERT INTO market_candles_1m (
                bucket, instrument_token, timeframe, open_price, high_price, low_price,
                close_price, volume, open_interest, tick_count, is_closed, is_synthetic,
                canonical_instrument_id
            ) VALUES (
                :bucket, :token, :tf, :open, :high, :low,
                :close, :volume, :oi, :ticks, :isClosed, :isSynthetic, :canonicalId
            )
            ON CONFLICT (bucket, instrument_token, timeframe) DO UPDATE SET
                open_price = EXCLUDED.open_price,
                high_price = GREATEST(market_candles_1m.high_price, EXCLUDED.high_price),
                low_price = LEAST(market_candles_1m.low_price, EXCLUDED.low_price),
                close_price = EXCLUDED.close_price,
                volume = EXCLUDED.volume,
                open_interest = EXCLUDED.open_interest,
                tick_count = EXCLUDED.tick_count,
                is_closed = EXCLUDED.is_closed,
                is_synthetic = EXCLUDED.is_synthetic,
                data_source = 'LIVE',
                source_provider = 'LIVE',
                source_updated_at = NOW(),
                canonical_instrument_id = COALESCE(EXCLUDED.canonical_instrument_id, market_candles_1m.canonical_instrument_id)
            WHERE (
                    market_candles_1m.data_source = 'LIVE'
                    AND market_candles_1m.correction_sequence = 0
                    AND (
                         market_candles_1m.canonical_instrument_id IS NULL
                      OR EXCLUDED.canonical_instrument_id IS NULL
                      OR market_candles_1m.canonical_instrument_id = EXCLUDED.canonical_instrument_id
                    )
                  )
               OR (
                    market_candles_1m.canonical_instrument_id IS NOT NULL
                    AND EXCLUDED.canonical_instrument_id IS NOT NULL
                    AND market_candles_1m.canonical_instrument_id = EXCLUDED.canonical_instrument_id
                    AND market_candles_1m.correction_sequence = 0
                  )
        """;

        List<MapSqlParameterSource> paramsList = new ArrayList<>(candles.size());
        List<CandleBar> orderedCandles = new ArrayList<>(candles.size());
        List<UUID> orderedCanonicalIds = new ArrayList<>(candles.size());
        for (CandleBar c : candles) {
            if (c.isClosed() && !c.hasCompletionEvidence())
                throw new IllegalArgumentException("Unproven candle closure");
            TimeFrame tf = c.timeFrame() != null ? c.timeFrame() : TimeFrame.ONE_MINUTE;
            // Phase 3 (R6): resolve canonical identity from the same read-optimized,
            // in-memory cache already used for Kafka partitioning and tick persistence
            // (PersistenceEventListener). Only Kite is live in production today (Phase 2
            // scope), matching the existing assumption made there. A cache miss leaves
            // the column NULL on this write -- COALESCE above means it never regresses a
            // previously-resolved value back to NULL on a subsequent transient miss.
            UUID canonicalId = CanonicalInstrumentIdResolver.interval(canonicalIdResolver, liveProvider.current(), c.instrumentToken(),
                            c.bucketStartTime(), c.bucketEndTime())
                    .map(UUID::fromString)
                    .orElse(null);
            MapSqlParameterSource params = new MapSqlParameterSource()
                    .addValue("bucket", Timestamp.from(c.bucketStartTime()))
                    .addValue("token", c.instrumentToken())
                    .addValue("tf", tf.getCode())
                    .addValue("open", c.open())
                    .addValue("high", c.high())
                    .addValue("low", c.low())
                    .addValue("close", c.close())
                    .addValue("volume", c.volume())
                    .addValue("oi", c.openInterest(), Types.BIGINT)
                    .addValue("ticks", c.tickCount())
                    .addValue("isClosed", c.isClosed())
                    .addValue("isSynthetic", c.isSynthetic())
                    .addValue("canonicalId", canonicalId, Types.OTHER);
            paramsList.add(params);
            orderedCandles.add(c);
            orderedCanonicalIds.add(canonicalId);
        }

        int[] updateCounts = jdbcTemplate.batchUpdate(sql, paramsList.toArray(new MapSqlParameterSource[0]));
        if (updateCounts == null || updateCounts.length != orderedCandles.size()) {
            if (archive) throw new IllegalStateException("Unconfirmed candle write");
            return;
        }
        for (int i = 0; i < updateCounts.length; i++) {
            // A 0-row result here means the row already existed and the WHERE guard above
            // rejected the write (genuine cross-provider/cross-instrument identity conflict),
            // NOT an ordinary successful no-op insert -- PostgreSQL's INSERT ... ON CONFLICT
            // always reports 1 affected row for either branch when the predicate matches.
            if (updateCounts[i] == 0) {
                CandleBar rejected = orderedCandles.get(i);
                if (isAlreadyCorrected(rejected)) {
                    // R1.15: the existing row has already been corrected (correction_sequence > 0)
                    // -- this is a stale/replayed original candle arriving after its correction,
                    // not a cross-provider identity conflict. Dropping it (rather than merging)
                    // prevents a stale replay from silently reverting authoritative corrected
                    // OHLC values while leaving correction_sequence unchanged.
                    log.warn("Rejected live candle upsert for instrument_token={} bucket={} timeframe={}: "
                                    + "existing persisted row has already been corrected (correction_sequence > 0); "
                                    + "this is a stale/replayed original candle. Write dropped, not merged.",
                            rejected.instrumentToken(), rejected.bucketStartTime(), rejected.timeFrame());
                    metrics.recordStaleReplayAfterCorrection("live");
                } else {
                    log.warn("Rejected live candle upsert for instrument_token={} bucket={} timeframe={}: "
                                    + "existing persisted row belongs to a different canonically-resolved "
                                    + "instrument/provider (cross-provider token collision). Write dropped, "
                                    + "not merged.",
                            rejected.instrumentToken(), rejected.bucketStartTime(), rejected.timeFrame());
                    metrics.recordCrossProviderIdentityConflict("live");
                    recordConflict("LIVE", rejected, orderedCanonicalIds.get(i));
                }
                if (archive) throw new IllegalStateException("Refused candle cannot become an archive or stream event");
            } else if (archive && archivePublisher != null) {
                if (updateCounts[i] != 1 && updateCounts[i] != java.sql.Statement.SUCCESS_NO_INFO)
                    throw new IllegalStateException("Unknown candle write outcome");
                UUID persisted = orderedCanonicalIds.get(i);
                if (persisted == null) throw new IllegalStateException("Missing canonical identity on closed minute");
                archivePublisher.publishNormalLiveCandleOrThrow(orderedCandles.get(i), persisted);
            }
        }
    }

    /**
     * R1.15: distinguishes a stale-replay rejection (existing row already corrected) from a
     * genuine cross-provider identity conflict, so the two are never conflated in logs/metrics
     * or in the identity-conflict audit table (a corrected row is not an identity conflict).
     */
    private boolean isAlreadyCorrected(CandleBar rejected) {
        TimeFrame tf = rejected.timeFrame() != null ? rejected.timeFrame() : TimeFrame.ONE_MINUTE;
        String sql = """
            SELECT correction_sequence FROM market_candles_1m
            WHERE instrument_token = :token AND bucket = :bucket AND timeframe = :tf
        """;
        List<Integer> rows = jdbcTemplate.queryForList(sql, new MapSqlParameterSource()
                .addValue("token", rejected.instrumentToken())
                .addValue("bucket", Timestamp.from(rejected.bucketStartTime()))
                .addValue("tf", tf.getCode()), Integer.class);
        return !rows.isEmpty() && rows.get(0) != null && rows.get(0) > 0;
    }

    /**
     * Best-effort durable audit of a rejected identity-conflict write (Part 1 remediation
     * follow-up). Looks up the existing row's own source/canonical-id for the audit record;
     * never throws -- a failure here must not be allowed to fail the caller's upsert.
     */
    private void recordConflict(String path, CandleBar rejected, UUID candidateCanonicalId) {
        if (conflictRepository == null) {
            return;
        }
        try {
            TimeFrame tf = rejected.timeFrame() != null ? rejected.timeFrame() : TimeFrame.ONE_MINUTE;
            String existingSource = null;
            UUID existingCanonicalId = null;
            String existingSql = """
                SELECT data_source, source_provider, canonical_instrument_id FROM market_candles_1m
                WHERE instrument_token = :token AND bucket = :bucket AND timeframe = :tf
            """;
            List<Map<String, Object>> rows = jdbcTemplate.queryForList(existingSql, new MapSqlParameterSource()
                    .addValue("token", rejected.instrumentToken())
                    .addValue("bucket", Timestamp.from(rejected.bucketStartTime()))
                    .addValue("tf", tf.getCode()));
            String existingDataSource = null;
            String existingSourceProvider = null;
            if (!rows.isEmpty()) {
                Map<String, Object> row = rows.get(0);
                existingDataSource = (String) row.get("data_source");
                existingSourceProvider = (String) row.get("source_provider");
                Object canonicalIdObj = row.get("canonical_instrument_id");
                existingCanonicalId = canonicalIdObj instanceof UUID uuid ? uuid : null;
            }
            conflictRepository.record(CandleIdentityConflict.of(
                    path, rejected.instrumentToken(), rejected.bucketStartTime(), tf.getCode(),
                    existingDataSource, existingSourceProvider, existingCanonicalId,
                    "LIVE", candidateCanonicalId,
                    rejected.open(), rejected.high(), rejected.low(), rejected.close(),
                    rejected.volume(), rejected.openInterest()
            ));
        } catch (RuntimeException e) {
            log.error("Failed to look up existing row for candle identity conflict audit (token={} bucket={}): {}",
                    rejected.instrumentToken(), rejected.bucketStartTime(), e.getMessage(), e);
        }
    }

    @Override
    public Optional<CandleBar> findForCorrection(long instrumentToken, Instant bucket, TimeFrame timeFrame) {
        TimeFrame tf = timeFrame != null ? timeFrame : TimeFrame.ONE_MINUTE;
        String sql = """
            SELECT * FROM market_candles_1m
            WHERE instrument_token = :token
              AND bucket = :bucket
              AND timeframe = :tf
            FOR UPDATE
        """;
        MapSqlParameterSource params = new MapSqlParameterSource()
                .addValue("token", instrumentToken)
                .addValue("bucket", Timestamp.from(bucket))
                .addValue("tf", tf.getCode());

        List<CandleBar> results = jdbcTemplate.query(sql, params, ROW_MAPPER);
        return results.isEmpty() ? Optional.empty() : Optional.of(results.getFirst());
    }

    @Override
    public Optional<UUID> liveCorrectionIdentity(CandleBar candle) {
        var params = new MapSqlParameterSource()
                .addValue("token", candle.instrumentToken())
                .addValue("bucket", candle.bucketStartTime().atOffset(java.time.ZoneOffset.UTC))
                .addValue("frame", candle.timeFrame().getCode());
        return jdbcTemplate.query("""
                SELECT canonical_instrument_id FROM market_candles_1m
                WHERE instrument_token = :token AND bucket = :bucket AND timeframe = :frame
                  AND data_source = 'LIVE' AND canonical_instrument_id IS NOT NULL
                """, params, (rs, row) -> rs.getObject(1, UUID.class)).stream().findFirst();
    }

    @Override
    public List<CandleBar> findHistoricalRange(long instrumentToken, Instant from, Instant to, TimeFrame timeFrame) {
        TimeFrame tf = timeFrame != null ? timeFrame : TimeFrame.ONE_MINUTE;
        String sql = """
            SELECT * FROM market_candles_1m
            WHERE instrument_token = :token
              AND timeframe = :tf
              AND bucket >= :from
              AND bucket <= :to
            ORDER BY bucket ASC
        """;
        MapSqlParameterSource params = new MapSqlParameterSource()
                .addValue("token", instrumentToken)
                .addValue("tf", tf.getCode())
                .addValue("from", Timestamp.from(from))
                .addValue("to", Timestamp.from(to));

        return jdbcTemplate.query(sql, params, ROW_MAPPER);
    }

    @Override
    @Transactional
    public int applyCorrection(CandleBar correctedCandle) {
        if (!correctedCandle.hasCompletionEvidence())
            throw new IllegalArgumentException("Cannot correct with an incomplete candle");
        TimeFrame tf = correctedCandle.timeFrame() != null ? correctedCandle.timeFrame() : TimeFrame.ONE_MINUTE;
        String sql = """
            UPDATE market_candles_1m SET
                open_price = :open,
                high_price = :high,
                low_price = :low,
                close_price = :close,
                volume = :volume,
                open_interest = :oi,
                tick_count = :ticks,
                is_closed = :isClosed,
                source_updated_at = :sourceUpdatedAt,
                correction_sequence = market_candles_1m.correction_sequence + 1
            WHERE instrument_token = :token
              AND bucket = :bucket
              AND timeframe = :tf
            RETURNING correction_sequence
        """;
        MapSqlParameterSource params = new MapSqlParameterSource()
                .addValue("open", correctedCandle.open())
                .addValue("high", correctedCandle.high())
                .addValue("low", correctedCandle.low())
                .addValue("close", correctedCandle.close())
                .addValue("volume", correctedCandle.volume())
                .addValue("oi", correctedCandle.openInterest(), Types.BIGINT)
                .addValue("ticks", correctedCandle.tickCount())
                .addValue("isClosed", correctedCandle.isClosed())
                .addValue("sourceUpdatedAt", Timestamp.from(correctedCandle.generatedAt()))
                .addValue("token", correctedCandle.instrumentToken())
                .addValue("bucket", Timestamp.from(correctedCandle.bucketStartTime()))
                .addValue("tf", tf.getCode());

        List<Integer> result = jdbcTemplate.query(sql, params, (rs, rowNum) -> rs.getInt("correction_sequence"));
        if (result.isEmpty()) {
            throw new IllegalStateException("Cannot apply correction: no persisted candle found for token="
                    + correctedCandle.instrumentToken() + " bucket=" + correctedCandle.bucketStartTime()
                    + " timeframe=" + tf.getCode());
        }
        return result.getFirst();
    }

    @Override
    @Transactional
    public void saveCorrection(CandleCorrectionRecord record) {
        String sql = """
            INSERT INTO candle_corrections (
                id, instrument_token, bucket_start, timeframe,
                old_close, new_close, reason, applied_at
            ) VALUES (
                :id, :token, :bucket, :tf,
                :oldClose, :newClose, :reason, :appliedAt
            )
        """;
        MapSqlParameterSource params = new MapSqlParameterSource()
                .addValue("id", record.correctionId())
                .addValue("token", record.instrumentToken())
                .addValue("bucket", Timestamp.from(record.bucketStartTime()))
                .addValue("tf", record.timeFrame().getCode())
                .addValue("oldClose", record.originalCandle().close())
                .addValue("newClose", record.correctedCandle().close())
                .addValue("reason", record.reason())
                .addValue("appliedAt", Timestamp.from(record.appliedAt()));

        jdbcTemplate.update(sql, params);
    }

    @Override
    public Optional<ReplayBinding> replayBinding(CandleBar candle) {
        // Only Kite can originate LIVE rows in this deployment. Unsupported source rows stay in SQL.
        if (liveProvider.current() != com.marketdata.instrument.canonical.ProviderName.KITE) return Optional.empty();
        var p = new MapSqlParameterSource().addValue("bucket", Timestamp.from(candle.bucketStartTime()))
                .addValue("token",candle.instrumentToken()).addValue("frame",candle.timeFrame().getCode())
                .addValue("open",candle.open()).addValue("high",candle.high()).addValue("low",candle.low())
                .addValue("close",candle.close()).addValue("volume",candle.volume()).addValue("oi",candle.openInterest())
                .addValue("ticks",candle.tickCount()).addValue("provider",liveProvider.current().name());
        return jdbcTemplate.query("""
                SELECT canonical_instrument_id, source_updated_at FROM market_candles_1m
                WHERE bucket=:bucket AND instrument_token=:token AND timeframe=:frame
                  AND is_closed AND NOT is_synthetic AND canonical_instrument_id IS NOT NULL
                  AND source_updated_at IS NOT NULL AND (source_provider=:provider
                      OR (data_source='LIVE' AND source_provider IS NULL))
                  AND open_price=:open AND high_price=:high AND low_price=:low AND close_price=:close
                  AND volume=:volume AND open_interest IS NOT DISTINCT FROM :oi AND tick_count=:ticks
                """,p,(rs,n) -> new ReplayBinding(rs.getObject(1,UUID.class),rs.getTimestamp(2).toInstant()))
                .stream().findFirst();
    }
}
