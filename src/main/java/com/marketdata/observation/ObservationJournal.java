package com.marketdata.observation;

import com.fasterxml.jackson.core.JsonProcessingException;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.marketdata.observation.MarketObservation.Scope;
import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.jdbc.core.RowCallbackHandler;
import org.springframework.stereotype.Repository;
import org.springframework.transaction.annotation.Transactional;

import java.time.Instant;
import java.util.Map;

/**
 * Internal adapter boundary for typed inputs only. Never mirror committed tick projections here.
 * Callers must supply an immutable, independently established availability cut.
 */
@Repository
public class ObservationJournal {
    private final JdbcTemplate jdbc;
    private final ObjectMapper mapper;

    public ObservationJournal(JdbcTemplate jdbc, ObjectMapper mapper) {
        this.jdbc = jdbc;
        this.mapper = mapper;
    }

    private String encode(Object value) {
        try {
            return mapper.writeValueAsString(value);
        } catch (JsonProcessingException failure) {
            throw new IllegalArgumentException("Cannot encode observation", failure);
        }
    }

    /** False only for an exact redelivery. Serialize writers even for a previously empty scope. */
    @Transactional
    public boolean append(MarketObservation event) {
        return write(event, null) != 0;
    }

    @Transactional
    public long admit(MarketObservation event, long expectedAdmission) {
        return write(event, expectedAdmission);
    }

    private long write(MarketObservation event, Long expectedAdmission) {
        var manager = new org.springframework.jdbc.datasource.DataSourceTransactionManager(jdbc.getDataSource());
        return new org.springframework.transaction.support.TransactionTemplate(manager).execute(status -> {
            String key = event.delivery().key();
            String scope = encode(event.scope());
            String payload = encode(event);
            Instant known = event.clocks().knownAt();
            // The lock is a contention key only. All equality checks use the exact scope or delivery.
            jdbc.queryForObject("SELECT pg_advisory_xact_lock(hashtextextended(?::jsonb::text, 0))",
                    (rs,n) -> true, scope);
            var head = jdbc.query("""
                    SELECT admission, known_seconds, known_nanos FROM typed_market_observations
                    WHERE scope=?::jsonb ORDER BY known_seconds DESC,known_nanos DESC,admission DESC LIMIT 1
                    """, (rs,n) -> new Head(rs.getLong(1),Instant.ofEpochSecond(rs.getLong(2),rs.getInt(3))),scope);
            long current = head.isEmpty() ? 0 : head.getFirst().admission();
            if (expectedAdmission != null && current != expectedAdmission)
                throw new IllegalStateException("Stale journal projection. Restore the latest durable cut");
            boolean backwards = !head.isEmpty() && known.isBefore(head.getFirst().knownAt());
            if (!backwards) {
                var inserted = jdbc.query("""
                        INSERT INTO typed_market_observations(delivery_id,scope,known_seconds,known_nanos,evidence)
                        VALUES (?,?::jsonb,?,?,?::jsonb) ON CONFLICT (delivery_id) DO NOTHING RETURNING admission
                        """, (rs,n) -> rs.getLong(1),key,scope,known.getEpochSecond(),known.getNano(),payload);
                if (!inserted.isEmpty()) return inserted.getFirst();
            }
            if (!Boolean.TRUE.equals(jdbc.queryForObject("""
                    SELECT EXISTS(SELECT FROM typed_market_observations WHERE delivery_id=? AND scope=?::jsonb
                      AND known_seconds=? AND known_nanos=? AND evidence=?::jsonb)
                    """, Boolean.class, key, scope, known.getEpochSecond(), known.getNano(), payload)))
                throw new IllegalStateException("Conflicting, missing or regressed known-at delivery " + key);
            return 0L;
        });
    }

    private record Head(long admission, Instant knownAt) {}
    public record Snapshot(Map<MarketObservation.Field, TemporalMarketState.Cell> cells, long admission) {}

    @Transactional(readOnly = true)
    public Map<MarketObservation.Field, TemporalMarketState.Cell> asOf(Scope scope, Instant cutoff) {
        return snapshot(scope, cutoff).cells();
    }

    @Transactional(readOnly = true)
    public Snapshot snapshot(Scope scope, Instant cutoff) {
        long[] cursor = {0};
        // Isolated replay of a single explicitly requested scope cannot mutate live state.
        var projection = new TemporalMarketState(1);
        projection.assign(scope);
        jdbc.query(connection -> {
            var statement = connection.prepareStatement("""
                    SELECT delivery_id, evidence, admission, known_seconds, known_nanos FROM typed_market_observations
                    WHERE scope=?::jsonb AND (known_seconds,known_nanos) <= (?,?)
                    ORDER BY known_seconds,known_nanos, admission
                    """);
            statement.setString(1, encode(scope));
            statement.setLong(2, cutoff.getEpochSecond());
            statement.setInt(3, cutoff.getNano());
            statement.setFetchSize(512);
            return statement;
        }, (RowCallbackHandler) rs -> {
            try {
                var event = mapper.readValue(rs.getString("evidence"), MarketObservation.class);
                if (!event.delivery().key().equals(rs.getString("delivery_id"))
                        || event.clocks().knownAt().isAfter(cutoff))
                    throw new IllegalStateException("Inconsistent journal coordinates");
                if (!event.scope().equals(scope) || !event.clocks().knownAt().equals(
                        Instant.ofEpochSecond(rs.getLong("known_seconds"), rs.getInt("known_nanos"))))
                    throw new IllegalStateException("Scope or availability mismatch");
                cursor[0] = rs.getLong("admission");
                projection.apply(event);
            } catch (JsonProcessingException ex) {
                throw new IllegalStateException("Invalid typed evidence", ex);
            }
        });
        return new Snapshot(projection.latest(scope), cursor[0]);
    }
}
