package com.marketdata.candle.reconstruction;

import com.fasterxml.jackson.core.JsonProcessingException;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.marketdata.observation.Delivery;
import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.stereotype.Repository;
import org.springframework.transaction.annotation.Transactional;

import java.math.BigDecimal;
import java.sql.Timestamp;
import java.time.Instant;
import java.util.List;
import java.util.Objects;
import java.util.Set;
import java.util.UUID;

/** No HTTP writer. An independent acquisition audit supplies the closed inventory,
 * never a SELECT of the surviving rows, a count, an OHLCV bar or a gateway heartbeat. */
@Repository
public class CandleCoverageLedger {
    public enum Reason {
        ADMISSION_REFUSED, TRANSPORT_INTERRUPTED, APPLICATION_INTERRUPTED, MAPPING_MISSING,
        OBSERVATION_MISSING, QUARANTINED, PARTIAL_RECOVERY, REDUCED_RESOLUTION, LOCAL_INVENTORY
    }

    public record Scope(String provider, UUID canonical, Long token, Instant start, Instant end, UUID owner) {
        public Scope {
            if ((start == null) != (end == null) || start == null && owner == null
                    || start != null && (!start.isBefore(end) || start.getNano() % 1000 != 0
                    || end.getNano() % 1000 != 0)) throw new IllegalArgumentException("Unrepresentable scope");
        }
    }

    public record Input(Delivery delivery, BigDecimal price, Long cumulative, Long oi, Instant receipt,
                        Instant exchange) {
        public Input {
            Objects.requireNonNull(delivery);
            Objects.requireNonNull(receipt);
            Objects.requireNonNull(exchange);
            price = price.stripTrailingZeros();
        }
    }

    public record Inventory(UUID recordId, int revision, UUID master, Long previousVolume,
                            List<Input> expected, Set<UUID> reconciled) {
        public Inventory {
            Objects.requireNonNull(recordId);
            Objects.requireNonNull(master);
            expected = List.copyOf(expected);
            reconciled = Set.copyOf(reconciled);
            if (previousVolume != null && previousVolume < 0 || revision < 0 || expected.isEmpty() || expected.stream().map(Input::delivery).distinct().count()
                    != expected.size() || expected.stream().map(i -> i.delivery().generation()).distinct().count() != 1)
                throw new IllegalArgumentException("Inventory requires distinct deliveries from one source generation");
        }
    }

    record Entry(UUID id, Reason reason, UUID owner, Instant recorded, String missing, Inventory inventory) {}

    private final JdbcTemplate db;
    private final ObjectMapper json;

    public CandleCoverageLedger(JdbcTemplate db, ObjectMapper mapper) {
        this.db = db;
        // The audit representation must not round payload decimals or instants through doubles.
        this.json = mapper.copy().disable(com.fasterxml.jackson.databind.SerializationFeature.WRITE_DATES_AS_TIMESTAMPS)
                .enable(com.fasterxml.jackson.core.JsonGenerator.Feature.WRITE_BIGDECIMAL_AS_PLAIN);
    }

    @Transactional
    public void gap(UUID evidence, Scope scope, Reason reason, Delivery missing) {
        if (reason == Reason.LOCAL_INVENTORY) throw new IllegalArgumentException("Separate inventory required");
        append(evidence, scope, reason, missing == null ? null : missing.key(), null);
    }

    @Transactional
    public void attest(UUID evidence, Scope scope, Inventory inventory) {
        Objects.requireNonNull(inventory);
        if (scope.start() == null || scope.owner() == null || scope.token() == null || scope.canonical() == null
                || inventory.expected().stream().anyMatch(i -> !i.delivery().provider().equals(scope.provider())
                || i.exchange().isBefore(scope.start()) || !i.exchange().isBefore(scope.end())))
            throw new IllegalArgumentException("Inventory outside its captured scope");
        // A pre-issued inventory must never become retroactively effective just
        // because missing ticks or an owner disposition appear after its timestamp.
        boolean sealed = Boolean.TRUE.equals(db.queryForObject("""
                SELECT EXISTS(SELECT FROM gateway_execution
                    WHERE owner_id=? AND generation>0 AND fenced_at IS NOT NULL AND disposition_receipt IS NOT NULL)
                AND EXISTS(SELECT FROM historical_archive_outbox
                    WHERE canonical_instrument_id=? AND provider=? AND instrument_token=?
                      AND bucket_start_time=? AND timeframe='ONE_MINUTE' AND revision=?
                      AND payload->>'recordId'=? AND source_system IN ('S1-LIVE-NORMAL','S1-LIVE-CORRECTION'))
                """, Boolean.class, scope.owner(), scope.canonical(), scope.provider(), scope.token(),
                time(scope.start()), inventory.revision(), inventory.recordId().toString()));
        if (!sealed) throw new IllegalStateException("Require fenced disposition and committed archive revision");
        var observed = db.queryForList("""
                SELECT delivery_id FROM market_tick_observations
                WHERE candle_provider=? AND canonical_instrument_id=? AND instrument_token=? AND time>=? AND time<?
                ORDER BY
                """ + com.marketdata.observation.ObservationOrder.sql(false) + " LIMIT ?", String.class,
                scope.provider(), scope.canonical(), scope.token(), time(scope.start()), time(scope.end()),
                Math.addExact(inventory.expected().size(), 1));
        if (!observed.equals(inventory.expected().stream().map(i -> i.delivery().key()).toList()))
            throw new IllegalStateException("Expected and committed deliveries differ");
        try {
            append(evidence, scope, Reason.LOCAL_INVENTORY, null, json.writeValueAsString(inventory));
        } catch (JsonProcessingException invalid) {
            throw new IllegalArgumentException("Invalid inventory", invalid);
        }
    }

    private void append(UUID evidence, Scope s, Reason reason, String missing, String payload) {
        // Synchronous evidence must commit with its caller. Never silently replace a conflicting retry.
        db.execute("SET LOCAL synchronous_commit=on");
        Object[] values = {evidence, reason.name(), s.provider(), s.canonical(), s.token(),
                time(s.start()), time(s.end()), s.owner(), missing, payload};
        if (db.update("""
                INSERT INTO candle_coverage_evidence(evidence_id,reason,provider,canonical_id,instrument_token,
                    starts_at,ends_at,gateway_owner,missing_delivery,inventory)
                VALUES (?,?,?,?,?,?,?,?,?,?::jsonb) ON CONFLICT(evidence_id) DO NOTHING
                """, values) == 1) return;
        if (!Boolean.TRUE.equals(db.queryForObject("""
                SELECT EXISTS (SELECT FROM candle_coverage_evidence WHERE evidence_id=? AND reason=?
                  AND (provider,canonical_id,instrument_token,starts_at,ends_at,gateway_owner,missing_delivery,inventory)
                  IS NOT DISTINCT FROM (?,?::uuid,?::bigint,?::timestamptz,?::timestamptz,?::uuid,?,?::jsonb))
                """, Boolean.class, values))) throw new IllegalStateException("Conflicting coverage evidence");
    }

    List<Entry> entries(String provider, UUID canonical, long token, Instant start, Instant end, UUID record) {
        return db.query("""
                SELECT evidence_id, reason, gateway_owner, recorded_at, missing_delivery, inventory::text
                FROM candle_coverage_evidence
                WHERE (provider IS NULL OR provider=?) AND (canonical_id IS NULL OR canonical_id=?)
                  AND (instrument_token IS NULL OR instrument_token=?)
                  AND ((starts_at < ? AND ends_at > ?) OR (starts_at IS NULL AND EXISTS (
                      SELECT FROM gateway_execution g WHERE g.owner_id=gateway_owner
                      AND g.acquired_at < ? AND (g.fenced_at IS NULL OR g.fenced_at > ?))))
                  AND (inventory IS NULL OR inventory->>'recordId'=?)
                ORDER BY recorded_at, evidence_id
                """, (r,n) -> {
            try {
                return new Entry(r.getObject(1, UUID.class), Reason.valueOf(r.getString(2)),
                        r.getObject(3, UUID.class), r.getTimestamp(4).toInstant(), r.getString(5),
                        r.getString(6) == null ? null : json.readValue(r.getString(6), Inventory.class));
            } catch (JsonProcessingException invalid) {
                throw new IllegalStateException("Unreadable coverage evidence", invalid);
            }
        }, provider, canonical, token, time(end), time(start), time(end), time(start), record.toString());
    }

    private static Timestamp time(Instant instant) {
        return instant == null ? null : Timestamp.from(instant);
    }
}
