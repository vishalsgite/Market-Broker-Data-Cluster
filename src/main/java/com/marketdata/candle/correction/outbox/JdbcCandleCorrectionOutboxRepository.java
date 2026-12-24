package com.marketdata.candle.correction.outbox;

import com.fasterxml.jackson.databind.ObjectMapper;
import com.marketdata.candle.model.CandleBar;
import com.marketdata.candle.model.CandleCorrectionRecord;
import com.fasterxml.jackson.databind.node.ObjectNode;
import java.time.Instant;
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
public class JdbcCandleCorrectionOutboxRepository implements CandleCorrectionOutboxRepository {

    /**
     * R1.13 fix: a row claimed into {@code DISPATCHING} by a worker that then crashed (or was
     * abandoned) before calling {@link #markPublished}/{@link #markFailed} previously stayed
     * stuck there forever -- {@code claimBatch}/{@code claimById} only ever matched
     * {@code status = 'PENDING'}. {@code last_attempt_at} is already set to {@code now()} at
     * claim time, so it is reused here as the lease clock: a {@code DISPATCHING} row whose
     * last claim is older than this lease is treated as abandoned and becomes claimable again,
     * without any schema change. A genuinely in-flight dispatch (synchronous Kafka
     * {@code .get(timeout)} followed immediately by {@code markPublished}/{@code markFailed})
     * always completes in a few seconds, so this lease is set generously above any realistic
     * in-flight duration to avoid double-dispatching a merely-slow attempt.
     */
    private static final String STALE_LEASE_INTERVAL = "2 minutes";

    private final NamedParameterJdbcTemplate jdbcTemplate;
    private final ObjectMapper objectMapper;
    private final RowMapper<CandleCorrectionOutboxEntry> rowMapper;

    public JdbcCandleCorrectionOutboxRepository(
            NamedParameterJdbcTemplate jdbcTemplate,
            ObjectMapper objectMapper
    ) {
        this.jdbcTemplate = jdbcTemplate;
        this.objectMapper = objectMapper;
        this.rowMapper = (ResultSet rs, int rowNum) -> {
            try {
                var payload = objectMapper.readTree(rs.getString("payload"));
                UUID id = rs.getObject("correction_id", UUID.class);
                var canonical = payload.path("recoveryCanonicalId").asText(null);
                var provider = payload.path("recoveryProvider").asText(null);
                UUID canonicalId = canonical == null ? null : UUID.fromString(canonical);
                if (payload.has("finalizedCandle")) {
                    return new CandleCorrectionOutboxEntry(id, null, rs.getInt("attempt_count"), canonicalId,
                            objectMapper.treeToValue(payload.get("finalizedCandle"), CandleBar.class), provider);
                }
                var correction = objectMapper.readerFor(CandleCorrectionRecord.class)
                        .without(com.fasterxml.jackson.databind.DeserializationFeature.FAIL_ON_UNKNOWN_PROPERTIES)
                        .readValue(payload.traverse(objectMapper));
                return new CandleCorrectionOutboxEntry(id, (CandleCorrectionRecord) correction,
                        rs.getInt("attempt_count"), canonicalId, null, provider);
            } catch (Exception e) {
                throw new SQLException("Failed to deserialize candle_correction_outbox payload for correction_id="
                        + rs.getString("correction_id"), e);
            }
        };
    }

    @Override
    @Transactional
    public void insertPending(CandleCorrectionRecord record) {
        insertPending(record, null);
    }

    @Override
    @Transactional
    public void insertPending(CandleCorrectionRecord record, UUID canonicalId) {
        insertPending(record, canonicalId, new com.marketdata.instrument.canonical.LiveMarketDataProvider().current().name());
    }

    @Override
    @Transactional
    public void insertPending(CandleCorrectionRecord record, UUID canonicalId, String provider) {
        ObjectNode payload = objectMapper.valueToTree(record);
        attachEvidence(payload, canonicalId, provider);
        insert(record.correctionId(), record.instrumentToken(), record.bucketStartTime(), record.timeFrame().getCode(), payload);
    }

    @Override
    @Transactional
    public void insertFinalized(UUID eventId, CandleBar bar, UUID canonicalId, String provider) {
        ObjectNode payload = objectMapper.createObjectNode();
        payload.set("finalizedCandle", objectMapper.valueToTree(bar));
        attachEvidence(payload, canonicalId, provider);
        insert(eventId, bar.instrumentToken(), bar.bucketStartTime(), bar.timeFrame().getCode(), payload);
    }

    private static void attachEvidence(ObjectNode payload, UUID canonicalId, String provider) {
        if (canonicalId != null) {
            payload.put("recoveryCanonicalId", canonicalId.toString());
            payload.put("recoveryProvider", provider);
        }
    }

    private void insert(UUID eventId, long token, Instant bucket, String frame, ObjectNode payload) {
        String sql = """
            INSERT INTO candle_correction_outbox (
                correction_id, instrument_token, bucket_start_time, timeframe, payload, status
            ) VALUES (
                :correctionId, :token, :bucket, :tf, CAST(:payload AS jsonb), 'PENDING'
            )
            ON CONFLICT (correction_id) DO NOTHING
        """;
        MapSqlParameterSource params = new MapSqlParameterSource()
                .addValue("correctionId", eventId)
                .addValue("token", token)
                .addValue("bucket", Timestamp.from(bucket))
                .addValue("tf", frame)
                .addValue("payload", payload.toString());

        jdbcTemplate.update(sql, params);
    }

    @Override
    @Transactional
    public List<CandleCorrectionOutboxEntry> claimBatch(int limit) {
        String sql = """
            UPDATE candle_correction_outbox
            SET status = 'DISPATCHING', last_attempt_at = now()
            WHERE correction_id IN (
                SELECT correction_id FROM candle_correction_outbox
                WHERE status = 'PENDING'
                   OR (status = 'DISPATCHING' AND last_attempt_at < now() - INTERVAL '%s')
                ORDER BY created_at ASC
                LIMIT :limit
                FOR UPDATE SKIP LOCKED
            )
            RETURNING correction_id, payload, attempt_count
        """.formatted(STALE_LEASE_INTERVAL);
        MapSqlParameterSource params = new MapSqlParameterSource().addValue("limit", limit);
        return jdbcTemplate.query(sql, params, rowMapper);
    }

    @Override
    @Transactional
    public Optional<CandleCorrectionOutboxEntry> claimById(UUID correctionId) {
        String sql = """
            UPDATE candle_correction_outbox
            SET status = 'DISPATCHING', last_attempt_at = now()
            WHERE correction_id = :id
              AND (status = 'PENDING' OR (status = 'DISPATCHING' AND last_attempt_at < now() - INTERVAL '%s'))
            RETURNING correction_id, payload, attempt_count
        """.formatted(STALE_LEASE_INTERVAL);
        MapSqlParameterSource params = new MapSqlParameterSource().addValue("id", correctionId);
        List<CandleCorrectionOutboxEntry> result = jdbcTemplate.query(sql, params, rowMapper);
        return result.isEmpty() ? Optional.empty() : Optional.of(result.getFirst());
    }

    @Override
    @Transactional
    public void markPublished(UUID correctionId) {
        String sql = """
            UPDATE candle_correction_outbox
            SET status = 'PUBLISHED', published_at = now()
            WHERE correction_id = :id
        """;
        jdbcTemplate.update(sql, new MapSqlParameterSource().addValue("id", correctionId));
    }

    @Override
    @Transactional
    public void markFailed(UUID correctionId, String error, int maxAttempts) {
        String truncatedError = error == null ? null : error.substring(0, Math.min(error.length(), 2000));
        String sql = """
            UPDATE candle_correction_outbox
            SET attempt_count = attempt_count + 1,
                last_error = :error,
                status = CASE WHEN attempt_count + 1 >= :maxAttempts THEN 'FAILED' ELSE 'PENDING' END
            WHERE correction_id = :id
        """;
        MapSqlParameterSource params = new MapSqlParameterSource()
                .addValue("id", correctionId)
                .addValue("error", truncatedError)
                .addValue("maxAttempts", maxAttempts);
        jdbcTemplate.update(sql, params);
    }
}
