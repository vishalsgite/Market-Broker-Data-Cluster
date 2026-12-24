package com.marketdata.historical.repository;

import com.marketdata.historical.model.BackfillJobProgress;
import com.marketdata.historical.model.BackfillChunkFailure;
import com.marketdata.historical.model.BackfillJobState;
import com.marketdata.historical.model.HistoricalCandleRecord;
import com.marketdata.historical.model.HistoricalChunkWindow;
import com.marketdata.historical.model.HistoricalCoverage;
import com.marketdata.candle.identity.CandleIdentityConflict;
import com.marketdata.candle.identity.CandleIdentityConflictRepository;
import com.marketdata.candle.metrics.CandleMetricsRecorder;
import com.marketdata.candle.model.TimeFrame;
import com.marketdata.historical.model.HistoricalInterval;
import com.marketdata.instrument.canonical.CanonicalInstrumentMappingService;
import com.marketdata.instrument.canonical.ProviderName;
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
public class JdbcHistoricalBackfillRepository implements HistoricalBackfillRepository {

    private static final Logger log = LoggerFactory.getLogger(JdbcHistoricalBackfillRepository.class);

    private final NamedParameterJdbcTemplate jdbcTemplate;
    private final CanonicalInstrumentMappingService canonicalMappingService;
    private final CandleMetricsRecorder metrics;
    private final CandleIdentityConflictRepository conflictRepository;
    private final com.marketdata.historical.archive.HistoricalArchiveEventPublisher archivePublisher;

    public JdbcHistoricalBackfillRepository(
            NamedParameterJdbcTemplate jdbcTemplate,
            CanonicalInstrumentMappingService canonicalMappingService,
            CandleMetricsRecorder metrics
    ) {
        this(jdbcTemplate, canonicalMappingService, metrics, null);
    }

    /**
     * Full constructor additionally accepting the conflict-audit repository used to durably
     * preserve rejected candidate rows (Part 1 remediation follow-up). {@code null} is accepted
     * (every pre-existing constructor/test above) and simply skips the best-effort audit write.
     */
    public JdbcHistoricalBackfillRepository(
            NamedParameterJdbcTemplate jdbcTemplate,
            CanonicalInstrumentMappingService canonicalMappingService,
            CandleMetricsRecorder metrics,
            CandleIdentityConflictRepository conflictRepository
    ) {
        this(jdbcTemplate, canonicalMappingService, metrics, conflictRepository, null);
    }

    /**
     * Full constructor additionally accepting the Batch 2 (R1.10) archive-event publisher, used
     * by {@link #batchUpsertHistoricalCandlesWithArchiveIntent} to record durable archival
     * intent in the SAME database transaction as the candle persistence itself. {@code null} is
     * accepted (every pre-existing constructor/test above) and makes
     * {@link #batchUpsertHistoricalCandlesWithArchiveIntent} behave exactly like
     * {@link #batchUpsertHistoricalCandles} (no archive intent recorded) -- unchanged prior
     * behavior for any caller not yet migrated to the atomic method.
     */
    @org.springframework.beans.factory.annotation.Autowired
    public JdbcHistoricalBackfillRepository(
            NamedParameterJdbcTemplate jdbcTemplate,
            CanonicalInstrumentMappingService canonicalMappingService,
            CandleMetricsRecorder metrics,
            CandleIdentityConflictRepository conflictRepository,
            com.marketdata.historical.archive.HistoricalArchiveEventPublisher archivePublisher
    ) {
        this.jdbcTemplate = jdbcTemplate;
        this.canonicalMappingService = canonicalMappingService;
        this.metrics = metrics;
        this.conflictRepository = conflictRepository;
        this.archivePublisher = archivePublisher;
    }

    private static final RowMapper<BackfillJobProgress> JOB_ROW_MAPPER = new RowMapper<>() {
        @Override
        public BackfillJobProgress mapRow(ResultSet rs, int rowNum) throws SQLException {
            return new BackfillJobProgress(
                    rs.getObject("job_id", UUID.class),
                    rs.getLong("instrument_token"),
                    rs.getString("trading_symbol"),
                    rs.getBoolean("is_derivative"),
                    HistoricalInterval.valueOf(rs.getString("timeframe")),
                    rs.getTimestamp("start_time").toInstant(),
                    rs.getTimestamp("end_time").toInstant(),
                    rs.getInt("total_chunks"),
                    rs.getInt("completed_chunks"),
                    rs.getLong("total_candles_persisted"),
                    BackfillJobState.valueOf(rs.getString("state")),
                    rs.getString("error_message"),
                    rs.getTimestamp("created_at").toInstant(),
                    rs.getTimestamp("updated_at").toInstant(),
                    rs.getString("provider")
            );
        }
    };

    @Override
    @Transactional
    public void createJob(BackfillJobProgress job) {
        String sql = """
            INSERT INTO historical_backfill_jobs (
                job_id, instrument_token, trading_symbol, is_derivative, timeframe,
                start_time, end_time, total_chunks, completed_chunks,
                total_candles_persisted, state, error_message, created_at, updated_at,
                provider
            ) VALUES (
                :jobId, :token, :symbol, :derivative, :tf,
                :startTime, :endTime, :totalChunks, :completedChunks,
                :candlesPersisted, :state, :errorMessage, :createdAt, :updatedAt,
                :provider
            )
        """;

        MapSqlParameterSource params = new MapSqlParameterSource()
                .addValue("jobId", job.jobId())
                .addValue("token", job.instrumentToken())
                .addValue("symbol", job.tradingSymbol())
                .addValue("derivative", job.derivative())
                .addValue("tf", job.interval().name())
                .addValue("startTime", Timestamp.from(job.startTime()))
                .addValue("endTime", Timestamp.from(job.endTime()))
                .addValue("totalChunks", job.totalChunks())
                .addValue("completedChunks", job.completedChunks())
                .addValue("candlesPersisted", job.totalCandlesPersisted())
                .addValue("state", job.state().name())
                .addValue("errorMessage", job.errorMessage())
                .addValue("createdAt", Timestamp.from(job.createdAt()))
                .addValue("updatedAt", Timestamp.from(job.updatedAt()))
                .addValue("provider", job.provider());

        jdbcTemplate.update(sql, params);
    }

    @Override
    @Transactional
    public void updateJobProgress(
            UUID jobId,
            int completedChunksIncrement,
            long candlesPersistedIncrement,
            BackfillJobState state,
            String errorMessage
    ) {
        String sql = """
            UPDATE historical_backfill_jobs
            SET completed_chunks = completed_chunks + :chunkInc,
                total_candles_persisted = total_candles_persisted + :candleInc,
                state = :state,
                error_message = :err,
                updated_at = :now
            WHERE job_id = :jobId
        """;

        MapSqlParameterSource params = new MapSqlParameterSource()
                .addValue("chunkInc", completedChunksIncrement)
                .addValue("candleInc", candlesPersistedIncrement)
                .addValue("state", state.name())
                .addValue("err", errorMessage)
                .addValue("now", Timestamp.from(Instant.now()))
                .addValue("jobId", jobId);

        jdbcTemplate.update(sql, params);
    }

    @Override
    @Transactional
    public void reconcileJobProgress(UUID jobId, BackfillJobState state, String errorMessage) {
        String sql = """
            UPDATE historical_backfill_jobs j
            SET completed_chunks = (
                    SELECT COUNT(*) FROM historical_chunk_executions c
                    WHERE c.job_id = j.job_id AND c.status = 'SUCCESS'
                ),
                total_candles_persisted = COALESCE((
                    SELECT SUM(candles_received) FROM historical_chunk_executions c
                    WHERE c.job_id = j.job_id AND c.status = 'SUCCESS'
                ), 0),
                state = :state,
                error_message = :error,
                updated_at = :now
            WHERE j.job_id = :jobId
            """;
        MapSqlParameterSource params = new MapSqlParameterSource()
                .addValue("jobId", jobId)
                .addValue("state", state.name())
                .addValue("error", errorMessage)
                .addValue("now", Timestamp.from(Instant.now()));
        jdbcTemplate.update(sql, params);
    }

    @Override
    public Optional<BackfillJobProgress> findJobById(UUID jobId) {
        String sql = "SELECT * FROM historical_backfill_jobs WHERE job_id = :jobId";
        List<BackfillJobProgress> list = jdbcTemplate.query(
                sql,
                new MapSqlParameterSource("jobId", jobId),
                JOB_ROW_MAPPER
        );
        return list.isEmpty() ? Optional.empty() : Optional.of(list.getFirst());
    }

    @Override
    public List<BackfillJobProgress> findResumableJobs() {
        String sql = """
            SELECT * FROM historical_backfill_jobs
            WHERE state IN ('SUBMITTED', 'IN_PROGRESS', 'PARTIALLY_FAILED')
            ORDER BY created_at
        """;
        return jdbcTemplate.query(sql, JOB_ROW_MAPPER);
    }

    @Override
    public List<HistoricalChunkWindow> findSuccessfulChunks(UUID jobId) {
        String sql = """
            SELECT chunk_id, chunk_start_time, chunk_end_time
            FROM historical_chunk_executions
            WHERE job_id = :jobId AND status = 'SUCCESS'
        """;
        return jdbcTemplate.query(sql, new MapSqlParameterSource("jobId", jobId), (rs, rowNum) ->
                new HistoricalChunkWindow(
                        rs.getObject("chunk_id", UUID.class),
                        rowNum,
                        rs.getTimestamp("chunk_start_time").toInstant(),
                        rs.getTimestamp("chunk_end_time").toInstant()
                ));
    }

    @Override
    public HistoricalCoverage findCoverage(long instrumentToken, Instant from, Instant to, TimeFrame timeFrame) {
        String sql = """
            SELECT COUNT(*) AS candle_count,
                   COUNT(*) FILTER (WHERE data_source = 'HISTORICAL') AS historical_count,
                   COUNT(*) FILTER (WHERE data_source = 'LIVE') AS live_count,
                   MIN(bucket) AS first_candle,
                   MAX(bucket) AS last_candle
            FROM market_candles_1m
            WHERE instrument_token = :token
              AND timeframe = :timeframe
              AND bucket >= :from
              AND bucket <= :to
            """;
        MapSqlParameterSource params = new MapSqlParameterSource()
                .addValue("token", instrumentToken)
                .addValue("timeframe", timeFrame.getCode())
                .addValue("from", Timestamp.from(from))
                .addValue("to", Timestamp.from(to));
        return jdbcTemplate.queryForObject(sql, params, (rs, rowNum) -> new HistoricalCoverage(
                instrumentToken,
                rs.getLong("candle_count"),
                rs.getLong("historical_count"),
                rs.getLong("live_count"),
                rs.getTimestamp("first_candle") == null ? null : rs.getTimestamp("first_candle").toInstant(),
                rs.getTimestamp("last_candle") == null ? null : rs.getTimestamp("last_candle").toInstant()
        ));
    }

    @Override
    public List<BackfillChunkFailure> findFailedChunks(UUID jobId) {
        String sql = """
            SELECT job_id, instrument_token, chunk_start_time, chunk_end_time, failure_reason, executed_at
            FROM historical_chunk_executions
            WHERE job_id = :jobId AND status = 'FAILED'
            ORDER BY chunk_start_time
            """;
        return jdbcTemplate.query(sql, new MapSqlParameterSource("jobId", jobId), (rs, rowNum) ->
                new BackfillChunkFailure(
                        rs.getObject("job_id", UUID.class),
                        rs.getLong("instrument_token"),
                        rs.getTimestamp("chunk_start_time").toInstant(),
                        rs.getTimestamp("chunk_end_time").toInstant(),
                        rs.getString("failure_reason"),
                        rs.getTimestamp("executed_at").toInstant()
                ));
    }

    @Override
    @Transactional
    public void recordChunkAudit(
            UUID chunkId,
            UUID jobId,
            long token,
            Instant from,
            Instant to,
            int count,
            long durationMs,
            String status,
            String failureReason
    ) {
        String sql = """
            INSERT INTO historical_chunk_executions (
                chunk_id, job_id, instrument_token, chunk_start_time, chunk_end_time,
                candles_received, execution_duration_ms, status, failure_reason, executed_at
            ) VALUES (
                :chunkId, :jobId, :token, :start, :end,
                :count, :duration, :status, :reason, :now
            )
            ON CONFLICT (job_id, chunk_start_time, chunk_end_time) DO UPDATE SET
                chunk_id = EXCLUDED.chunk_id,
                candles_received = EXCLUDED.candles_received,
                execution_duration_ms = EXCLUDED.execution_duration_ms,
                status = EXCLUDED.status,
                failure_reason = EXCLUDED.failure_reason,
                executed_at = EXCLUDED.executed_at
        """;

        MapSqlParameterSource params = new MapSqlParameterSource()
                .addValue("chunkId", chunkId)
                .addValue("jobId", jobId)
                .addValue("token", token)
                .addValue("start", Timestamp.from(from))
                .addValue("end", Timestamp.from(to))
                .addValue("count", count)
                .addValue("duration", durationMs)
                .addValue("status", status)
                .addValue("reason", failureReason)
                .addValue("now", Timestamp.from(Instant.now()));

        jdbcTemplate.update(sql, params);
    }

    @Override
    @Transactional
    public void batchUpsertHistoricalCandles(Collection<HistoricalCandleRecord> candles) {
        writeCandles(candles,false,null,null);
    }

    private void writeCandles(Collection<HistoricalCandleRecord> candles, boolean archive, UUID jobId, UUID chunkId) {
        if (candles == null || candles.isEmpty()) return;

        // Upsert into TimescaleDB Hypertable.
        //
        // Part 1 / Task 1.1/1.2 (tightened post-review): the `data_source <> 'LIVE' OR
        // is_synthetic` guard protects an existing LIVE row from historical-backfill overwrite.
        // The canonical-identity clause below additionally blocks two different HISTORICAL
        // writes from silently merging when their canonical identity is resolved and disagrees
        // -- including same-provider token reuse across an expired/remapped contract, which the
        // previous `source_provider = EXCLUDED.source_provider` bypass incorrectly treated as
        // automatically safe. "Same provider" is not proof of "same instrument": provider
        // instrument identifiers can be reassigned to a different real-world security after a
        // contract expires. It intentionally remains permissive when canonical identity is not
        // yet resolved on either side, to avoid regressing legitimate backfill reruns for
        // instruments whose mapping has not been resolved yet.
        String sql = """
            INSERT INTO market_candles_1m (
                bucket, instrument_token, timeframe, open_price, high_price, low_price,
                close_price, volume, open_interest, tick_count, is_closed, is_synthetic,
                data_source, source_provider, source_updated_at, canonical_instrument_id
            ) VALUES (
                :bucket, :token, :tf, :open, :high, :low,
                :close, :volume, :oi, 1, TRUE, FALSE, 'HISTORICAL', :provider, NOW(), :canonicalId
            )
            ON CONFLICT (bucket, instrument_token, timeframe) DO UPDATE SET
                open_price = EXCLUDED.open_price,
                high_price = EXCLUDED.high_price,
                low_price = EXCLUDED.low_price,
                close_price = EXCLUDED.close_price,
                volume = EXCLUDED.volume,
                open_interest = EXCLUDED.open_interest,
                is_closed = TRUE,
                is_synthetic = FALSE,
                data_source = 'HISTORICAL',
                source_provider = EXCLUDED.source_provider,
                source_updated_at = NOW(),
                canonical_instrument_id = COALESCE(EXCLUDED.canonical_instrument_id, market_candles_1m.canonical_instrument_id)
            WHERE (market_candles_1m.data_source <> 'LIVE' OR market_candles_1m.is_synthetic = TRUE)
              AND (
                    market_candles_1m.canonical_instrument_id IS NULL
                 OR EXCLUDED.canonical_instrument_id IS NULL
                 OR market_candles_1m.canonical_instrument_id = EXCLUDED.canonical_instrument_id
                  )
        """;

        List<MapSqlParameterSource> batch = new ArrayList<>(candles.size());
        List<HistoricalCandleRecord> orderedCandles = new ArrayList<>(candles.size());
        List<UUID> orderedCanonicalIds = new ArrayList<>(candles.size());
        for (HistoricalCandleRecord c : candles) {
            c.requireCompletedAt(Instant.now());
            // Phase 3 (R6): resolve canonical identity point-in-time (asOf the candle's own
            // bucket, not "now") using the same R5-fixed resolveCanonicalId(asOf) path used by
            // HistoricalArchiveEventPublisher -- this is the historically-correct resolution,
            // honoring mapping validity windows for expired/remapped contracts rather than the
            // current-only in-memory cache used on the live-publish path. A cache/mapping miss,
            // or an unrecognized sourceProvider value, leaves the column NULL rather than
            // fabricating identity.
            UUID canonicalId = resolveHistoricalCanonicalId(c);
            MapSqlParameterSource params = new MapSqlParameterSource()
                    .addValue("bucket", Timestamp.from(c.bucketStartTime()))
                    .addValue("token", c.instrumentToken())
                    .addValue("tf", c.interval().getTimeFrameCode())
                    .addValue("open", c.open())
                    .addValue("high", c.high())
                    .addValue("low", c.low())
                    .addValue("close", c.close())
                    .addValue("volume", c.volume())
                    .addValue("oi", c.openInterest(), Types.BIGINT)
                    .addValue("provider", c.sourceProvider())
                    .addValue("canonicalId", canonicalId, Types.OTHER);
            batch.add(params);
            orderedCandles.add(c);
            orderedCanonicalIds.add(canonicalId);
        }

        int[] updateCounts = jdbcTemplate.batchUpdate(sql, batch.toArray(new MapSqlParameterSource[0]));
        if (updateCounts == null || updateCounts.length != orderedCandles.size()) {
            if (archive) throw new IllegalStateException("Unconfirmed backfill batch");
            return;
        }
        for (int i = 0; i < updateCounts.length; i++) {
            if (updateCounts[i] == 0) {
                HistoricalCandleRecord rejected = orderedCandles.get(i);
                log.warn("Rejected historical candle upsert for instrument_token={} bucket={} "
                                + "timeframe={} provider={}: existing persisted row belongs to a different "
                                + "canonically-resolved instrument/provider (cross-provider token collision) "
                                + "or an active LIVE row. Write dropped, not merged.",
                        rejected.instrumentToken(), rejected.bucketStartTime(),
                        rejected.interval(), rejected.sourceProvider());
                metrics.recordCrossProviderIdentityConflict("historical");
                recordConflict(rejected, orderedCanonicalIds.get(i));
            }
            // An existing live row can win the projection. Keep the historical source evidence
            // separately, with the exact identity from qualification of this batch element.
            if (archive) {
                UUID identity = orderedCanonicalIds.get(i);
                if (identity == null || updateCounts[i] == java.sql.Statement.EXECUTE_FAILED)
                    throw new IllegalStateException("Missing backfill identity or failed batch element");
                archivePublisher.publishCandleOrThrow(orderedCandles.get(i),jobId,chunkId,identity);
            }
        }
    }

    /**
     * R1.10: atomic variant of {@link #batchUpsertHistoricalCandles} that additionally records
     * durable archival intent for every candle, in the SAME database transaction as the candle
     * persistence itself (default Spring proxy propagation -- both statements commit or roll
     * back together). A failure recording archival intent (via
     * {@link com.marketdata.historical.archive.HistoricalArchiveEventPublisher#publishCandleOrThrow})
     * propagates out of this method, rolling back the whole batch; the caller's existing
     * chunk-level retry loop then safely re-attempts the entire chunk (both the candle upsert
     * and the archive-outbox insert are idempotent, so a retry is always safe).
     *
     * <p>No-op fallback: with no archive publisher wired (every pre-R1.10 constructor/test),
     * this behaves exactly like {@link #batchUpsertHistoricalCandles} -- unchanged prior
     * behavior.</p>
     */
    @Override
    @Transactional
    public void batchUpsertHistoricalCandlesWithArchiveIntent(
            Collection<HistoricalCandleRecord> candles, UUID sourceJobId, UUID sourceChunkId) {
        writeCandles(candles, archivePublisher != null, sourceJobId, sourceChunkId);
    }

    /**
     * Best-effort durable audit of a rejected historical identity-conflict write (Part 1
     * remediation follow-up). Never throws -- a failure here must not fail the caller's batch.
     */
    private void recordConflict(HistoricalCandleRecord rejected, UUID candidateCanonicalId) {
        if (conflictRepository == null) {
            return;
        }
        try {
            String tf = rejected.interval().getTimeFrameCode();
            String existingSql = """
                SELECT data_source, source_provider, canonical_instrument_id FROM market_candles_1m
                WHERE instrument_token = :token AND bucket = :bucket AND timeframe = :tf
            """;
            List<Map<String, Object>> rows = jdbcTemplate.queryForList(existingSql, new MapSqlParameterSource()
                    .addValue("token", rejected.instrumentToken())
                    .addValue("bucket", Timestamp.from(rejected.bucketStartTime()))
                    .addValue("tf", tf));
            String existingDataSource = null;
            String existingSourceProvider = null;
            UUID existingCanonicalId = null;
            if (!rows.isEmpty()) {
                Map<String, Object> row = rows.get(0);
                existingDataSource = (String) row.get("data_source");
                existingSourceProvider = (String) row.get("source_provider");
                Object canonicalIdObj = row.get("canonical_instrument_id");
                existingCanonicalId = canonicalIdObj instanceof UUID uuid ? uuid : null;
            }
            conflictRepository.record(CandleIdentityConflict.of(
                    "historical", rejected.instrumentToken(), rejected.bucketStartTime(), tf,
                    existingDataSource, existingSourceProvider, existingCanonicalId,
                    rejected.sourceProvider(), candidateCanonicalId,
                    rejected.open(), rejected.high(), rejected.low(), rejected.close(),
                    rejected.volume(), rejected.openInterest()
            ));
        } catch (RuntimeException e) {
            log.error("Failed to look up existing row for historical candle identity conflict audit "
                            + "(token={} bucket={}): {}",
                    rejected.instrumentToken(), rejected.bucketStartTime(), e.getMessage(), e);
        }
    }

    /**
     * Resolves canonical instrument identity for a historical candle as-of its own bucket
     * time, never fabricating an identity for an unmapped or ambiguous (provider, token).
     * {@code sourceProvider} values come from {@link HistoricalCandleRecord#sourceProvider()}
     * (e.g. "KITE", "DHAN"); any value that is not a recognized {@link ProviderName} is treated
     * as unresolved rather than throwing, so a malformed/unexpected provider tag never aborts
     * an entire backfill batch.
     */
    private UUID resolveHistoricalCanonicalId(HistoricalCandleRecord c) {
        ProviderName provider;
        try {
            provider = ProviderName.valueOf(c.sourceProvider());
        } catch (IllegalArgumentException | NullPointerException e) {
            log.warn("Unrecognized sourceProvider '{}' for historical candle token {} -- "
                    + "leaving canonical_instrument_id unresolved", c.sourceProvider(), c.instrumentToken());
            return null;
        }
        var covered = canonicalMappingService.historicalCoverage(provider, c.instrumentToken(),
                c.bucketStartTime(), c.bucketEndTime());
        return covered != null && covered.isFullyResolved() ? covered.canonicalInstrumentId() : null;
    }

    @Override
    @Transactional
    public boolean cancelJob(UUID jobId) {
        String sql = """
            UPDATE historical_backfill_jobs
            SET state = 'CANCELLED',
                error_message = 'Cancelled by operator',
                updated_at = :now
            WHERE job_id = :jobId
              AND state NOT IN ('COMPLETED', 'CANCELLED')
        """;
        MapSqlParameterSource params = new MapSqlParameterSource()
                .addValue("jobId", jobId)
                .addValue("now", Timestamp.from(Instant.now()));
        return jdbcTemplate.update(sql, params) > 0;
    }

    @Override
    @Transactional
    public void incrementArchivePublishAttempted(UUID jobId) {
        incrementArchiveCounter("archive_publish_attempted", jobId);
    }

    @Override
    @Transactional
    public void incrementArchivePublishConfirmed(UUID jobId) {
        incrementArchiveCounter("archive_publish_confirmed", jobId);
    }

    @Override
    @Transactional
    public void incrementArchivePublishUnconfirmed(UUID jobId) {
        incrementArchiveCounter("archive_publish_unconfirmed", jobId);
    }

    private void incrementArchiveCounter(String column, UUID jobId) {
        // Column name is one of a fixed, internally-controlled set (never user input) -- safe
        // to interpolate directly; the value itself is always bound as a parameter.
        String sql = "UPDATE historical_backfill_jobs SET " + column + " = " + column + " + 1 WHERE job_id = :jobId";
        jdbcTemplate.update(sql, new MapSqlParameterSource().addValue("jobId", jobId));
    }

    @Override
    public Optional<ArchivePublicationCounts> findArchivePublicationCounts(UUID jobId) {
        String sql = """
            SELECT archive_publish_attempted, archive_publish_confirmed, archive_publish_unconfirmed
            FROM historical_backfill_jobs
            WHERE job_id = :jobId
        """;
        List<ArchivePublicationCounts> rows = jdbcTemplate.query(sql,
                new MapSqlParameterSource().addValue("jobId", jobId),
                (rs, rowNum) -> new ArchivePublicationCounts(
                        rs.getLong("archive_publish_attempted"),
                        rs.getLong("archive_publish_confirmed"),
                        rs.getLong("archive_publish_unconfirmed")));
        return rows.stream().findFirst();
    }
}