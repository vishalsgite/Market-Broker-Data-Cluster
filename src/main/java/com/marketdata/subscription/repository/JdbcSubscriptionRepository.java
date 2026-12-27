package com.marketdata.subscription.repository;

import com.marketdata.subscription.model.SubscriptionMode;
import com.marketdata.subscription.model.SubscriptionPriority;
import com.marketdata.subscription.model.SubscriptionRecord;
import com.marketdata.subscription.model.SubscriptionStatus;
import com.marketdata.subscription.selection.SubscriptionTier;
import org.springframework.jdbc.core.RowMapper;
import org.springframework.jdbc.core.namedparam.MapSqlParameterSource;
import org.springframework.jdbc.core.namedparam.NamedParameterJdbcTemplate;
import org.springframework.stereotype.Repository;
import org.springframework.transaction.annotation.Transactional;

import java.sql.ResultSet;
import java.sql.SQLException;
import java.sql.Timestamp;
import java.sql.Date;
import java.time.Instant;
import java.util.*;

@Repository
public class JdbcSubscriptionRepository implements SubscriptionRepository {

    private final NamedParameterJdbcTemplate jdbcTemplate;

    public JdbcSubscriptionRepository(NamedParameterJdbcTemplate jdbcTemplate) {
        this.jdbcTemplate = jdbcTemplate;
    }

    private static final RowMapper<SubscriptionRecord> ROW_MAPPER = new RowMapper<>() {
        @Override
        public SubscriptionRecord mapRow(ResultSet rs, int rowNum) throws SQLException {
            return new SubscriptionRecord(
                    rs.getObject("id", UUID.class),
                    rs.getLong("instrument_token"),
                    rs.getString("trading_symbol"),
                    rs.getString("exchange"),
                    rs.getString("current_mode") == null ? null : SubscriptionMode.valueOf(rs.getString("current_mode")),
                    SubscriptionStatus.valueOf(rs.getString("status")),
                    getPriorityByWeight(rs.getInt("priority")),
                    rs.getString("allocated_connection_id"),
                    rs.getString("source_tag"),
                    rs.getTimestamp("subscribed_at").toInstant(),
                    rs.getTimestamp("last_updated_at").toInstant(),
                    rs.getString("failure_reason"),
                    rs.getString("contract_identity"),
                    rs.getObject("instrument_master_version", UUID.class),
                    rs.getString("underlying"),
                    rs.getDate("expiry") == null ? null : rs.getDate("expiry").toLocalDate(),
                    rs.getBigDecimal("strike"),
                    rs.getString("instrument_type"),
                    rs.getString("segment"),
                    rs.getInt("lot_size"),
                    rs.getBigDecimal("tick_size"),
                    rs.getString("tier") == null ? null : SubscriptionTier.valueOf(rs.getString("tier")),
                    rs.getTimestamp("last_data_observed_at") == null ? null : rs.getTimestamp("last_data_observed_at").toInstant(),
                    rs.getTimestamp("last_exchange_timestamp") == null ? null : rs.getTimestamp("last_exchange_timestamp").toInstant(),
                    rs.getString("desired_mode") == null ? null : SubscriptionMode.valueOf(rs.getString("desired_mode"))
            );
        }

        private SubscriptionPriority getPriorityByWeight(int weight) {
            for (SubscriptionPriority p : SubscriptionPriority.values()) {
                if (p.getWeight() == weight) return p;
            }
            return SubscriptionPriority.MANUAL_AD_HOC;
        }
    };

    @Override
    @Transactional
    public void upsert(SubscriptionRecord record) {
        upsertBatch(Collections.singletonList(record));
    }

    @Override
    @Transactional
    public void upsertBatch(Collection<SubscriptionRecord> records) {
        if (records == null || records.isEmpty()) return;

        String sql = """
            INSERT INTO active_subscriptions (
                id, instrument_token, trading_symbol, exchange, current_mode,
                status, priority, allocated_connection_id, source_tag,
                subscribed_at, last_updated_at, failure_reason, desired_mode, contract_identity,
                instrument_master_version, underlying, expiry, strike, instrument_type,
                segment, lot_size, tick_size, tier, last_data_observed_at, last_exchange_timestamp
            ) VALUES (
                :id, :instrumentToken, :tradingSymbol, :exchange, :currentMode,
                :status, :priority, :allocatedConnectionId, :sourceTag,
                :subscribedAt, :lastUpdatedAt, :failureReason, :desiredMode, :contractIdentity,
                :instrumentMasterVersion, :underlying, :expiry, :strike, :instrumentType,
                :segment, :lotSize, :tickSize, :tier, :lastDataObservedAt, :lastExchangeTimestamp
            )
            ON CONFLICT (instrument_token) DO UPDATE SET
                id = EXCLUDED.id,
                subscribed_at = EXCLUDED.subscribed_at,
                last_data_observed_at = EXCLUDED.last_data_observed_at,
                last_exchange_timestamp = EXCLUDED.last_exchange_timestamp,
                trading_symbol = EXCLUDED.trading_symbol,
                exchange = EXCLUDED.exchange,
                current_mode = EXCLUDED.current_mode,
                status = EXCLUDED.status,
                priority = EXCLUDED.priority,
                allocated_connection_id = EXCLUDED.allocated_connection_id,
                source_tag = EXCLUDED.source_tag,
                last_updated_at = EXCLUDED.last_updated_at,
                failure_reason = EXCLUDED.failure_reason,
                desired_mode = EXCLUDED.desired_mode,
                contract_identity = EXCLUDED.contract_identity,
                instrument_master_version = EXCLUDED.instrument_master_version,
                underlying = EXCLUDED.underlying,
                expiry = EXCLUDED.expiry,
                strike = EXCLUDED.strike,
                instrument_type = EXCLUDED.instrument_type,
                segment = EXCLUDED.segment,
                lot_size = EXCLUDED.lot_size,
                tick_size = EXCLUDED.tick_size,
                tier = EXCLUDED.tier
            -- Initial allocations have a fresh ID. Retrying the same allocation must not
            -- rewind its mode, status or the observation clocks advanced since dispatch.
            WHERE active_subscriptions.id <> EXCLUDED.id
        """;

        List<MapSqlParameterSource> batchParams = new ArrayList<>(records.size());
        for (SubscriptionRecord r : records) {
            MapSqlParameterSource params = new MapSqlParameterSource()
                    .addValue("id", r.id())
                    .addValue("instrumentToken", r.instrumentToken())
                    .addValue("tradingSymbol", r.tradingSymbol())
                    .addValue("exchange", r.exchange())
                    .addValue("currentMode", r.currentMode() == null ? null : r.currentMode().name())
                    .addValue("status", r.status().name())
                    .addValue("priority", r.priority().getWeight())
                    .addValue("allocatedConnectionId", r.allocatedConnectionId())
                    .addValue("sourceTag", r.sourceTag())
                    .addValue("subscribedAt", Timestamp.from(r.subscribedAt()))
                    .addValue("lastUpdatedAt", Timestamp.from(r.lastUpdatedAt()))
                    .addValue("failureReason", r.failureReason())
                    .addValue("desiredMode", r.desiredMode() == null ? null : r.desiredMode().name())
                    .addValue("contractIdentity", r.contractIdentity())
                    .addValue("instrumentMasterVersion", r.instrumentMasterVersion())
                    .addValue("underlying", r.underlying())
                    .addValue("expiry", r.expiry() == null ? null : Date.valueOf(r.expiry()))
                    .addValue("strike", r.strike())
                    .addValue("instrumentType", r.instrumentType())
                    .addValue("segment", r.segment())
                    .addValue("lotSize", r.lotSize())
                    .addValue("tickSize", r.tickSize())
                    .addValue("tier", r.tier() == null ? null : r.tier().name())
                    .addValue("lastDataObservedAt", r.lastDataObservedAt() == null ? null : Timestamp.from(r.lastDataObservedAt()))
                    .addValue("lastExchangeTimestamp", r.lastExchangeTimestamp() == null ? null : Timestamp.from(r.lastExchangeTimestamp()));
            batchParams.add(params);
        }

        jdbcTemplate.batchUpdate(sql, batchParams.toArray(new MapSqlParameterSource[0]));
    }

    @Override
    public Optional<SubscriptionRecord> findByToken(long instrumentToken) {
        String sql = "SELECT * FROM active_subscriptions WHERE instrument_token = :token";
        List<SubscriptionRecord> list = jdbcTemplate.query(
                sql,
                new MapSqlParameterSource("token", instrumentToken),
                ROW_MAPPER
        );
        return list.isEmpty() ? Optional.empty() : Optional.of(list.getFirst());
    }

    @Override
    public List<SubscriptionRecord> findAllForReconciliation() {
        String sql = "SELECT * FROM active_subscriptions WHERE status <> 'REMOVED'";
        return jdbcTemplate.query(sql, ROW_MAPPER);
    }

    @Override
    public List<SubscriptionRecord> findAllActive() {
        String sql = "SELECT * FROM active_subscriptions WHERE status IN ('ACTIVE', 'DISPATCHED') ORDER BY priority DESC";
        return jdbcTemplate.query(sql, ROW_MAPPER);
    }

    @Override
    public List<SubscriptionRecord> findByStatus(SubscriptionStatus status) {
        String sql = "SELECT * FROM active_subscriptions WHERE status = :status";
        return jdbcTemplate.query(sql, new MapSqlParameterSource("status", status.name()), ROW_MAPPER);
    }

    @Override
    @Transactional
    public void updateStatusBatch(Set<Long> instrumentTokens, SubscriptionStatus status, String failureReason) {
        if (instrumentTokens == null || instrumentTokens.isEmpty()) return;

        String sql = """
            UPDATE active_subscriptions
            SET status = :status,
                failure_reason = :failureReason,
                last_updated_at = :lastUpdatedAt
            WHERE instrument_token IN (:tokens)
        """;

        MapSqlParameterSource params = new MapSqlParameterSource()
                .addValue("status", status.name())
                .addValue("failureReason", failureReason)
                .addValue("lastUpdatedAt", Timestamp.from(Instant.now()))
                .addValue("tokens", instrumentTokens);

        jdbcTemplate.update(sql, params);
    }

    @Override
    @Transactional
    public void resetForReconnect(String allocatedConnectionId) {
        jdbcTemplate.update("""
                UPDATE active_subscriptions
                   SET status = 'PENDING_ADD', current_mode = NULL,
                       last_data_observed_at = NULL, last_exchange_timestamp = NULL,
                       failure_reason = NULL, last_updated_at = :now
                 WHERE allocated_connection_id = :connection
                   AND status IN ('ACTIVE', 'DISPATCHED', 'PENDING_ADD')
                """, new MapSqlParameterSource()
                .addValue("connection", allocatedConnectionId).addValue("now", Timestamp.from(Instant.now())));
    }

    @Override
    @Transactional
    public void updateModeBatch(Set<Long> instrumentTokens, SubscriptionMode mode) {
        if (instrumentTokens == null || instrumentTokens.isEmpty()) return;

        String sql = """
            UPDATE active_subscriptions
            SET current_mode = :mode,
                desired_mode = :mode,
                last_updated_at = :lastUpdatedAt
            WHERE instrument_token IN (:tokens)
        """;

        MapSqlParameterSource params = new MapSqlParameterSource()
                .addValue("mode", mode.name())
                .addValue("lastUpdatedAt", Timestamp.from(Instant.now()))
                .addValue("tokens", instrumentTokens);

        jdbcTemplate.update(sql, params);
    }

    @Override
    @Transactional
    public void recordObservation(long instrumentToken, Instant observedAt, Instant exchangeTimestamp) {
        String sql = """
            UPDATE active_subscriptions
            SET last_data_observed_at = :observedAt,
                last_exchange_timestamp = :exchangeTimestamp,
                last_updated_at = :observedAt
            WHERE instrument_token = :token
              AND status IN ('ACTIVE', 'DISPATCHED')
              AND last_updated_at <= :observedAt
            """;
        jdbcTemplate.update(sql, new MapSqlParameterSource()
                .addValue("token", instrumentToken)
                .addValue("observedAt", Timestamp.from(observedAt))
                .addValue("exchangeTimestamp", exchangeTimestamp == null ? null : Timestamp.from(exchangeTimestamp)));
    }

    @Override
    @Transactional
    public void deleteByTokens(Set<Long> instrumentTokens) {
        if (instrumentTokens == null || instrumentTokens.isEmpty()) return;
        String sql = "DELETE FROM active_subscriptions WHERE instrument_token IN (:tokens)";
        jdbcTemplate.update(sql, new MapSqlParameterSource("tokens", instrumentTokens));
    }

    @Override
    public int countActiveSubscriptions() {
        String sql = "SELECT COUNT(*) FROM active_subscriptions WHERE status IN ('ACTIVE', 'DISPATCHED', 'PENDING_ADD')";
        Integer count = jdbcTemplate.queryForObject(sql, new MapSqlParameterSource(), Integer.class);
        return count != null ? count : 0;
    }
}