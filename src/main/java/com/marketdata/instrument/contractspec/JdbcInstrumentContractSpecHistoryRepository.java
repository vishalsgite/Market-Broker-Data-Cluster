package com.marketdata.instrument.contractspec;

import com.marketdata.instrument.canonical.ProviderName;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.jdbc.core.RowMapper;
import org.springframework.jdbc.core.namedparam.MapSqlParameterSource;
import org.springframework.jdbc.core.namedparam.NamedParameterJdbcTemplate;
import org.springframework.stereotype.Repository;
import org.springframework.transaction.annotation.Transactional;

import java.math.BigDecimal;
import java.sql.ResultSet;
import java.sql.SQLException;
import java.sql.Timestamp;
import java.time.Instant;
import java.util.List;
import java.util.Objects;
import java.util.Optional;
import java.util.UUID;

@Repository
public class JdbcInstrumentContractSpecHistoryRepository implements InstrumentContractSpecHistoryRepository {

    private static final Logger log = LoggerFactory.getLogger(JdbcInstrumentContractSpecHistoryRepository.class);

    private final NamedParameterJdbcTemplate jdbcTemplate;

    public JdbcInstrumentContractSpecHistoryRepository(NamedParameterJdbcTemplate jdbcTemplate) {
        this.jdbcTemplate = jdbcTemplate;
    }

    // JDBC rounds fractional microseconds to nearest. That can move a cutoff
    // into the next contract. Keep a conservative SQL clock plus its residual.
    private static int delta(Instant value) {
        int nanos = value.getNano() % 1000;
        return nanos == 0 ? 0 : nanos - 1000;
    }

    private static Timestamp ceiling(Instant value) {
        return Timestamp.from(value.minusNanos(delta(value)));
    }

    private static final String AT_CUTOFF = """
            AND (effective_from, start_delta_ns) <= (:asOf, :delta)
            AND (source_observed_at, start_delta_ns) <= (:asOf, :delta)
            AND (effective_to IS NULL OR (effective_to, end_delta_ns) > (:asOf, :delta))
            """;

    private static final RowMapper<InstrumentContractSpecVersion> ROW_MAPPER = (ResultSet rs, int rowNum) -> {
        try {
            Timestamp effTo = rs.getTimestamp("effective_to");
            Timestamp pubAt = rs.getTimestamp("source_publication_at");
            return new InstrumentContractSpecVersion(
                    rs.getObject("canonical_instrument_id", UUID.class),
                    ProviderName.valueOf(rs.getString("provider")),
                    rs.getString("provider_instrument_id"),
                    (Integer) rs.getObject("lot_size"),
                    rs.getBigDecimal("tick_size"),
                    rs.getBigDecimal("contract_multiplier"),
                    ContractTradingStatus.valueOf(rs.getString("trading_status")),
                    rs.getDate("listing_date") == null ? null : rs.getDate("listing_date").toLocalDate(),
                    rs.getDate("delisting_date") == null ? null : rs.getDate("delisting_date").toLocalDate(),
                    rs.getString("currency"),
                    rs.getTimestamp("effective_from").toInstant().plusNanos(rs.getInt("start_delta_ns")),
                    effTo == null ? null : effTo.toInstant().plusNanos(rs.getInt("end_delta_ns")),
                    rs.getTimestamp("source_observed_at").toInstant().plusNanos(rs.getInt("start_delta_ns")),
                    pubAt == null ? null : pubAt.toInstant(),
                    rs.getString("source_lineage"),
                    rs.getInt("record_version"));
        } catch (RuntimeException e) {
            throw new SQLException("Failed to map instrument_contract_spec_versions row", e);
        }
    };

    @Override
    @Transactional
    public void appendIfChanged(
            UUID canonicalInstrumentId, ProviderName provider, String providerInstrumentId,
            Integer lotSize, BigDecimal tickSize, ContractTradingStatus tradingStatus,
            String currency, Instant observedAt, String sourceLineage
    ) {
        String lockSql = """
            SELECT * FROM instrument_contract_spec_versions
            WHERE canonical_instrument_id = :id AND provider = :provider
            ORDER BY effective_from DESC LIMIT 1 FOR UPDATE
        """;
        List<InstrumentContractSpecVersion> existingRows = jdbcTemplate.query(lockSql, new MapSqlParameterSource()
                .addValue("id", canonicalInstrumentId).addValue("provider", provider.name()), ROW_MAPPER);

        if (!existingRows.isEmpty()) {
            InstrumentContractSpecVersion current = existingRows.getFirst();
            if (!current.isCurrent()) {
                // Shouldn't happen (we always close the previous open row below), but guard
                // against ever appending on top of an already-closed row as "current".
                log.warn("Contract spec history for {}/{} has no open version; skipping append",
                        canonicalInstrumentId, provider);
                return;
            }
            if (observedAt.isBefore(current.effectiveFrom())) {
                // Stale/out-of-order observation (e.g. a replayed older sync run): never
                // corrupts already-recorded history.
                log.debug("Ignoring stale contract spec observation for {}/{} at {} (current effectiveFrom={})",
                        canonicalInstrumentId, provider, observedAt, current.effectiveFrom());
                return;
            }
            boolean unchanged = current.providerInstrumentId().equals(providerInstrumentId)
                    && Objects.equals(current.lotSize(), lotSize)
                    && numericEquals(current.tickSize(), tickSize)
                    && current.tradingStatus() == tradingStatus
                    && Objects.equals(current.currency(), currency);
            if (unchanged) {
                return;
            }
            if (ceiling(observedAt).equals(ceiling(current.effectiveFrom())))
                throw new IllegalStateException("Conflicting contract specifications in one SQL microsecond");
            int closed = jdbcTemplate.update("""
                UPDATE instrument_contract_spec_versions SET effective_to = :effTo, end_delta_ns = :delta
                WHERE canonical_instrument_id = :id AND provider = :provider AND effective_from = :curFrom
                  AND effective_to IS NULL
            """, new MapSqlParameterSource()
                    .addValue("effTo", ceiling(observedAt)).addValue("delta", delta(observedAt))
                    .addValue("id", canonicalInstrumentId)
                    .addValue("provider", provider.name())
                    .addValue("curFrom", ceiling(current.effectiveFrom())));
            if (closed != 1) throw new IllegalStateException("Contract specification changed concurrently");
            insert(canonicalInstrumentId, provider, providerInstrumentId, lotSize, tickSize, tradingStatus,
                    currency, observedAt, sourceLineage, current.recordVersion() + 1);
            return;
        }

        insert(canonicalInstrumentId, provider, providerInstrumentId, lotSize, tickSize, tradingStatus,
                currency, observedAt, sourceLineage, 1);
    }

    private void insert(
            UUID canonicalInstrumentId, ProviderName provider, String providerInstrumentId,
            Integer lotSize, BigDecimal tickSize, ContractTradingStatus tradingStatus,
            String currency, Instant observedAt, String sourceLineage, int recordVersion
    ) {
        String sql = """
            INSERT INTO instrument_contract_spec_versions (
                canonical_instrument_id, provider, provider_instrument_id, lot_size, tick_size,
                trading_status, currency, effective_from, source_observed_at, start_delta_ns, source_lineage, record_version
            ) VALUES (
                :id, :provider, :providerInstrumentId, :lotSize, :tickSize,
                :tradingStatus, :currency, :effFrom, :observedAt, :delta, :lineage, :recordVersion
            )
        """;
        jdbcTemplate.update(sql, new MapSqlParameterSource()
                .addValue("id", canonicalInstrumentId)
                .addValue("provider", provider.name())
                .addValue("providerInstrumentId", providerInstrumentId)
                .addValue("lotSize", lotSize)
                .addValue("tickSize", tickSize)
                .addValue("tradingStatus", tradingStatus.name())
                .addValue("currency", currency)
                .addValue("effFrom", ceiling(observedAt))
                .addValue("observedAt", ceiling(observedAt))
                .addValue("delta", delta(observedAt))
                .addValue("lineage", sourceLineage)
                .addValue("recordVersion", recordVersion));
    }

    private static boolean numericEquals(BigDecimal a, BigDecimal b) {
        if (a == null || b == null) return a == b;
        return a.compareTo(b) == 0;
    }

    @Override
    public Optional<InstrumentContractSpecVersion> resolveAsOf(UUID canonicalInstrumentId, ProviderName provider, Instant asOf) {
        String sql = """
            SELECT * FROM instrument_contract_spec_versions
            WHERE canonical_instrument_id = :id AND provider = :provider
            """ + AT_CUTOFF + """
            ORDER BY effective_from DESC LIMIT 1
        """;
        List<InstrumentContractSpecVersion> result = jdbcTemplate.query(sql, new MapSqlParameterSource()
                .addValue("id", canonicalInstrumentId).addValue("provider", provider.name())
                .addValue("asOf", ceiling(asOf)).addValue("delta", delta(asOf)), ROW_MAPPER);
        return result.isEmpty() ? Optional.empty() : Optional.of(result.getFirst());
    }

    @Override
    public List<InstrumentContractSpecVersion> resolveObservedBatch(List<UUID> canonicalIds, ProviderName provider, Instant asOf) {
        if (canonicalIds.isEmpty() || canonicalIds.size() > 128) throw new IllegalArgumentException("Batch size");
        return jdbcTemplate.query("""
                SELECT DISTINCT ON (canonical_instrument_id) * FROM instrument_contract_spec_versions
                WHERE canonical_instrument_id IN (:ids) AND provider = :provider
                """ + AT_CUTOFF + """
                ORDER BY canonical_instrument_id, effective_from DESC
                """, new MapSqlParameterSource().addValue("ids", canonicalIds)
                .addValue("provider", provider.name()).addValue("asOf", ceiling(asOf)).addValue("delta", delta(asOf)), ROW_MAPPER);
    }

    @Override
    public List<InstrumentContractSpecVersion> history(UUID canonicalInstrumentId, ProviderName provider) {
        String sql = """
            SELECT * FROM instrument_contract_spec_versions
            WHERE canonical_instrument_id = :id AND provider = :provider
            ORDER BY effective_from DESC
        """;
        return jdbcTemplate.query(sql, new MapSqlParameterSource()
                .addValue("id", canonicalInstrumentId).addValue("provider", provider.name()), ROW_MAPPER);
    }
}
