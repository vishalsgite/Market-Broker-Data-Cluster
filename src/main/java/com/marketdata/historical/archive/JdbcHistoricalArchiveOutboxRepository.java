package com.marketdata.historical.archive;

import com.fasterxml.jackson.databind.ObjectMapper;
import com.marketdata.historical.repository.ArchivePublicationCounts;
import org.springframework.jdbc.core.RowMapper;
import org.springframework.jdbc.core.namedparam.MapSqlParameterSource;
import org.springframework.jdbc.core.namedparam.NamedParameterJdbcTemplate;
import org.springframework.stereotype.Repository;
import org.springframework.transaction.annotation.Transactional;

import java.sql.ResultSet;
import java.sql.SQLException;
import java.sql.Timestamp;
import java.util.List;
import java.util.Optional;
import java.util.UUID;

@Repository
public class JdbcHistoricalArchiveOutboxRepository implements HistoricalArchiveOutboxRepository {

    /**
     * R1.13: same stale-claim-reclaim lease as {@code JdbcCandleCorrectionOutboxRepository} --
     * a row left in {@code DISPATCHING} by a crashed/abandoned worker becomes claimable again
     * once {@code last_attempt_at} (set at claim time) is older than this lease.
     */
    private static final String STALE_LEASE_INTERVAL = "2 minutes";

    private final NamedParameterJdbcTemplate jdbcTemplate;
    private final ObjectMapper objectMapper;
    private final RowMapper<HistoricalArchiveOutboxEntry> rowMapper;

    public JdbcHistoricalArchiveOutboxRepository(
            NamedParameterJdbcTemplate jdbcTemplate,
            ObjectMapper objectMapper
    ) {
        this.jdbcTemplate = jdbcTemplate;
        this.objectMapper = objectMapper;
        this.rowMapper = (ResultSet rs, int rowNum) -> {
            try {
                HistoricalArchiveRecord payload = objectMapper.readValue(rs.getString("payload"), HistoricalArchiveRecord.class);
                return new HistoricalArchiveOutboxEntry(
                        UUID.fromString(rs.getString("logical_event_id")),
                        payload,
                        rs.getInt("attempt_count"),
                        rs.getLong("claim_generation")
                );
            } catch (Exception e) {
                throw new SQLException("Failed to deserialize historical_archive_outbox payload for logical_event_id="
                        + rs.getString("logical_event_id"), e);
            }
        };
    }

    @Override
    @Transactional
    public void insertPending(HistoricalArchiveRecord record) {
        record.checkCompletion();
        UUID logicalEventId = HistoricalArchiveRecord.computeLogicalEventId(
                record.canonicalInstrumentId(), record.provider(), record.interval(),
                record.bucketStartTime(), record.sourceSystem(), record.archiveSequence());

        String payloadJson;
        try {
            payloadJson = objectMapper.writeValueAsString(record);
        } catch (Exception e) {
            throw new IllegalStateException(
                    "Failed to serialize HistoricalArchiveRecord for canonical instrument "
                            + record.canonicalInstrumentId() + " bucket=" + record.bucketStartTime(), e);
        }

        String sql = """
            INSERT INTO historical_archive_outbox (
                logical_event_id, canonical_instrument_id, provider, instrument_token, timeframe,
                bucket_start_time, source_system, revision, source_job_id, source_chunk_id, payload, status
            ) VALUES (
                :logicalEventId, CAST(:canonicalId AS uuid), :provider, :token, :tf,
                :bucket, :sourceSystem, :revision, :sourceJobId, :sourceChunkId, CAST(:payload AS jsonb), 'PENDING'
            )
            ON CONFLICT (logical_event_id) DO NOTHING
        """;
        MapSqlParameterSource params = new MapSqlParameterSource()
                .addValue("logicalEventId", logicalEventId)
                .addValue("canonicalId", record.canonicalInstrumentId())
                .addValue("provider", record.provider())
                .addValue("token", record.providerInstrumentToken())
                .addValue("tf", record.interval())
                .addValue("bucket", Timestamp.from(record.bucketStartTime()))
                .addValue("sourceSystem", record.sourceSystem())
                .addValue("revision", record.archiveSequence())
                .addValue("sourceJobId", record.sourceJobId())
                .addValue("sourceChunkId", record.sourceChunkId())
                .addValue("payload", payloadJson);

        // A conflicting insert waits for its incumbent. A separate statement then
        // observes the winning commit under READ COMMITTED, including concurrent retries.
        if (jdbcTemplate.update(sql, params) == 0) {
            var incumbent = jdbcTemplate.queryForObject("""
                    SELECT payload::text FROM historical_archive_outbox
                    WHERE logical_event_id = :logicalEventId FOR SHARE
                    """, params, String.class);
            params.addValue("original", incumbent);
            if (!equivalent(incumbent, record)) {
                quarantine(params);
                throw new IllegalStateException("Archive financial or identity conflict " + logicalEventId);
            }
            if (HistoricalArchiveRecord.SOURCE_SYSTEM_HISTORICAL_BACKFILL.equals(record.sourceSystem())) {
                params.addValue("recordId", record.recordId());
                jdbcTemplate.update("""
                        INSERT INTO historical_archive_origin(logical_event_id,source_job_id,source_chunk_id,record_id)
                        VALUES(:logicalEventId,:sourceJobId,:sourceChunkId,:recordId)
                        ON CONFLICT DO NOTHING
                        """,params);
            }
        }
    }

    private boolean equivalent(String stored, HistoricalArchiveRecord next) {
        try {
            HistoricalArchiveRecord prior = objectMapper.readValue(stored, HistoricalArchiveRecord.class);
            return prior.schemaVersion() == next.schemaVersion()
                    && prior.canonicalInstrumentId().equals(next.canonicalInstrumentId())
                    && prior.provider().equals(next.provider())
                    && prior.providerInstrumentToken() == next.providerInstrumentToken()
                    && prior.exchange().equals(next.exchange()) && prior.segment().equals(next.segment())
                    && prior.tradingSymbol().equals(next.tradingSymbol()) && prior.interval().equals(next.interval())
                    && prior.bucketStartTime().equals(next.bucketStartTime())
                    && prior.bucketEndTime().equals(next.bucketEndTime())
                    && prior.open().compareTo(next.open()) == 0 && prior.high().compareTo(next.high()) == 0
                    && prior.low().compareTo(next.low()) == 0 && prior.close().compareTo(next.close()) == 0
                    && prior.volume() == next.volume() && java.util.Objects.equals(prior.openInterest(),next.openInterest())
                    && java.util.Objects.equals(prior.knownAt(),next.knownAt())
                    && prior.sourceSystem().equals(next.sourceSystem())
                    && prior.archiveSequence() == next.archiveSequence()
                    && (!HistoricalArchiveRecord.SOURCE_SYSTEM_LIVE_CORRECTION.equals(prior.sourceSystem())
                        || java.util.Objects.equals(prior.sourceChunkId(),next.sourceChunkId()));
        } catch (com.fasterxml.jackson.core.JsonProcessingException malformed) {
            throw new IllegalStateException("Unusable committed archive evidence",malformed);
        }
    }

    private void quarantine(MapSqlParameterSource params) {
        var source = jdbcTemplate.getJdbcTemplate().getDataSource();
        var audit = new org.springframework.transaction.support.TransactionTemplate(
                new org.springframework.jdbc.datasource.DataSourceTransactionManager(source));
        audit.setPropagationBehavior(org.springframework.transaction.TransactionDefinition.PROPAGATION_REQUIRES_NEW);
        audit.executeWithoutResult(status -> jdbcTemplate.update("""
                INSERT INTO historical_archive_conflict(logical_event_id,original,rejected)
                VALUES(:logicalEventId,CAST(:original AS jsonb),CAST(:payload AS jsonb))
                """,params));
    }

    @Override
    @Transactional
    public List<HistoricalArchiveOutboxEntry> claimBatch(int limit) {
        String sql = """
            UPDATE historical_archive_outbox
            SET status = 'DISPATCHING', last_attempt_at = clock_timestamp(),
                claim_generation = claim_generation + 1
            WHERE logical_event_id IN (
                SELECT logical_event_id FROM historical_archive_outbox
                WHERE status = 'PENDING'
                   OR (status = 'DISPATCHING' AND (last_attempt_at IS NULL OR last_attempt_at <= clock_timestamp() - INTERVAL '%s'))
                ORDER BY created_at ASC
                LIMIT :limit
                FOR UPDATE SKIP LOCKED
            )
            RETURNING logical_event_id, payload, attempt_count, claim_generation
        """.formatted(STALE_LEASE_INTERVAL);
        MapSqlParameterSource params = new MapSqlParameterSource().addValue("limit", limit);
        return jdbcTemplate.query(sql, params, rowMapper);
    }

    @Override
    @Transactional
    public Optional<HistoricalArchiveOutboxEntry> claimByLogicalEventId(UUID logicalEventId) {
        String sql = """
            UPDATE historical_archive_outbox
            SET status = 'DISPATCHING', last_attempt_at = clock_timestamp(),
                claim_generation = claim_generation + 1
            WHERE logical_event_id = :id
              AND (status = 'PENDING' OR (status = 'DISPATCHING' AND (last_attempt_at IS NULL OR last_attempt_at <= clock_timestamp() - INTERVAL '%s')))
            RETURNING logical_event_id, payload, attempt_count, claim_generation
        """.formatted(STALE_LEASE_INTERVAL);
        MapSqlParameterSource params = new MapSqlParameterSource().addValue("id", logicalEventId);
        List<HistoricalArchiveOutboxEntry> result = jdbcTemplate.query(sql, params, rowMapper);
        return result.isEmpty() ? Optional.empty() : Optional.of(result.getFirst());
    }

    // Use database wall time even inside long transactions. An expired lease cannot be revived.
    private static final String OWNED = """
            WHERE logical_event_id = :id AND status = 'DISPATCHING'
              AND claim_generation = :generation AND claim_generation > 0
              AND last_attempt_at > clock_timestamp() - INTERVAL '%s'
            """.formatted(STALE_LEASE_INTERVAL);

    private static MapSqlParameterSource owner(HistoricalArchiveOutboxEntry claim) {
        return new MapSqlParameterSource("id", claim.logicalEventId())
                .addValue("generation", claim.claimGeneration());
    }

    @Override
    @Transactional
    public boolean renew(HistoricalArchiveOutboxEntry claim) {
        return jdbcTemplate.update("""
                UPDATE historical_archive_outbox SET last_attempt_at = clock_timestamp()
                """ + OWNED, owner(claim)) == 1;
    }

    @Override
    @Transactional
    public boolean markPublished(HistoricalArchiveOutboxEntry claim) {
        return jdbcTemplate.update("""
                UPDATE historical_archive_outbox SET status = 'PUBLISHED', published_at = clock_timestamp()
                """ + OWNED, owner(claim)) == 1;
    }

    @Override
    @Transactional
    public boolean markFailed(HistoricalArchiveOutboxEntry claim, String error, int maxAttempts) {
        String truncated = error == null ? null : error.substring(0, Math.min(error.length(), 2000));
        return jdbcTemplate.update("""
                UPDATE historical_archive_outbox
                   SET attempt_count = attempt_count + 1, last_error = :error,
                       status = CASE WHEN attempt_count + 1 >= :maxAttempts THEN 'FAILED' ELSE 'PENDING' END
                """ + OWNED, owner(claim).addValue("error", truncated).addValue("maxAttempts", maxAttempts)) == 1;
    }

    @Override
    public Optional<ArchivePublicationCounts> countsForJob(UUID sourceJobId) {
        String sql = """
            SELECT
                COUNT(*) AS attempted,
                COUNT(*) FILTER (WHERE status = 'PUBLISHED') AS confirmed,
                COUNT(*) FILTER (WHERE status = 'FAILED') AS unconfirmed
            FROM historical_archive_outbox
            WHERE (source_job_id = :jobId OR EXISTS (
                      SELECT FROM historical_archive_origin origin
                      WHERE origin.source_job_id=:jobId
                        AND origin.logical_event_id=historical_archive_outbox.logical_event_id))
              AND source_system = :sourceSystem
        """;
        MapSqlParameterSource params = new MapSqlParameterSource()
                .addValue("jobId", sourceJobId)
                .addValue("sourceSystem", HistoricalArchiveRecord.SOURCE_SYSTEM_HISTORICAL_BACKFILL);
        List<ArchivePublicationCounts> result = jdbcTemplate.query(sql, params, (rs, rowNum) -> new ArchivePublicationCounts(
                rs.getLong("attempted"), rs.getLong("confirmed"), rs.getLong("unconfirmed")
        ));
        if (result.isEmpty() || result.getFirst().attempted() == 0) {
            // Zero rows means either the job predates this outbox table (pre-migration legacy
            // job) or no archive publish was ever attempted for it -- either way, fabricating
            // a confident zero here would be indistinguishable from "nothing pending", so the
            // caller (HistoricalArchivePublicationTracker) falls back to the legacy
            // attempt-counter columns instead.
            return Optional.empty();
        }
        return Optional.of(result.getFirst());
    }
}
