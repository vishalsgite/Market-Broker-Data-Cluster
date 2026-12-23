package com.marketdata.instrument.snapshot;

import java.math.BigDecimal;
import java.sql.Date;
import java.sql.Timestamp;
import java.time.LocalDate;
import java.util.ArrayList;
import java.util.List;
import java.util.Optional;
import java.util.UUID;

import org.springframework.jdbc.core.RowMapper;
import org.springframework.jdbc.core.namedparam.MapSqlParameterSource;
import org.springframework.jdbc.core.namedparam.NamedParameterJdbcTemplate;
import org.springframework.stereotype.Repository;
import org.springframework.transaction.annotation.Transactional;

import com.marketdata.instrument.canonical.CanonicalInstrumentAttributes;
import com.marketdata.instrument.canonical.InstrumentClass;
import com.marketdata.instrument.canonical.ProviderName;
import com.marketdata.instrument.model.OptionType;

@Repository
public class JdbcInstrumentMasterSnapshotRepository implements InstrumentMasterSnapshotRepository {

    private final NamedParameterJdbcTemplate jdbcTemplate;

    public JdbcInstrumentMasterSnapshotRepository(NamedParameterJdbcTemplate jdbcTemplate) {
        this.jdbcTemplate = jdbcTemplate;
    }

    private static final RowMapper<InstrumentMasterSnapshotRun> RUN_MAPPER = (rs, rowNum) -> new InstrumentMasterSnapshotRun(
            rs.getObject("run_id", UUID.class),
            ProviderName.valueOf(rs.getString("provider")),
            rs.getDate("snapshot_date").toLocalDate(),
            rs.getTimestamp("started_at").toInstant(),
            rs.getTimestamp("completed_at") != null ? rs.getTimestamp("completed_at").toInstant() : null,
            SnapshotRunStatus.valueOf(rs.getString("run_status")),
            (Integer) rs.getObject("total_parsed"),
            (Integer) rs.getObject("total_persisted"),
            rs.getString("failure_reason"),
            rs.getTimestamp("created_at").toInstant()
    );

    private static final RowMapper<InstrumentMasterSnapshotEntry> ENTRY_MAPPER = (rs, rowNum) -> new InstrumentMasterSnapshotEntry(
            rs.getLong("id"),
            rs.getObject("run_id", UUID.class),
            ProviderName.valueOf(rs.getString("provider")),
            rs.getDate("snapshot_date").toLocalDate(),
            rs.getString("provider_instrument_id"),
            new CanonicalInstrumentAttributes(
                    InstrumentClass.valueOf(rs.getString("instrument_class")),
                    rs.getString("underlying"),
                    rs.getDate("expiry_date") != null ? rs.getDate("expiry_date").toLocalDate() : null,
                    rs.getBigDecimal("strike_price"),
                    rs.getString("option_type") != null ? OptionType.valueOf(rs.getString("option_type")) : null,
                    rs.getString("exchange"),
                    rs.getString("segment"),
                    rs.getObject("lot_size") != null ? rs.getInt("lot_size") : 0,
                    rs.getBigDecimal("tick_size"),
                    rs.getString("trading_symbol"),
                    null,
                    null
            ),
            rs.getTimestamp("recorded_at").toInstant()
    );

    @Override
    @Transactional
    public UUID startRun(ProviderName provider, LocalDate snapshotDate) {
        UUID runId = UUID.randomUUID();
        String sql = """
            INSERT INTO instrument_master_snapshot_runs (run_id, provider, snapshot_date, run_status)
            VALUES (:runId, :provider, :snapshotDate, :status)
        """;
        MapSqlParameterSource params = new MapSqlParameterSource()
                .addValue("runId", runId)
                .addValue("provider", provider.name())
                .addValue("snapshotDate", Date.valueOf(snapshotDate))
                .addValue("status", SnapshotRunStatus.IN_PROGRESS.name());
        jdbcTemplate.update(sql, params);
        return runId;
    }

    @Override
    @Transactional
    public int appendEntries(UUID runId, ProviderName provider, LocalDate snapshotDate, List<PendingEntry> entries) {
        if (entries == null || entries.isEmpty()) return 0;

        String sql = """
            INSERT INTO provider_instrument_master_snapshots (
                run_id, provider, snapshot_date, provider_instrument_id, instrument_class,
                underlying, expiry_date, strike_price, option_type, exchange, segment,
                lot_size, tick_size, trading_symbol
            ) VALUES (
                :runId, :provider, :snapshotDate, :providerInstrumentId, :instrumentClass,
                :underlying, :expiryDate, :strikePrice, :optionType, :exchange, :segment,
                :lotSize, :tickSize, :tradingSymbol
            )
            ON CONFLICT (run_id, provider_instrument_id) DO NOTHING
        """;

        List<MapSqlParameterSource> batch = new ArrayList<>(entries.size());
        for (PendingEntry entry : entries) {
            CanonicalInstrumentAttributes a = entry.attributes();
            MapSqlParameterSource p = new MapSqlParameterSource()
                    .addValue("runId", runId)
                    .addValue("provider", provider.name())
                    .addValue("snapshotDate", Date.valueOf(snapshotDate))
                    .addValue("providerInstrumentId", entry.providerInstrumentId())
                    .addValue("instrumentClass", a.instrumentClass().name())
                    .addValue("underlying", a.underlying())
                    .addValue("expiryDate", a.expiryDate() != null ? Date.valueOf(a.expiryDate()) : null)
                    .addValue("strikePrice", a.strikePrice())
                    .addValue("optionType", a.optionType() != null ? a.optionType().name() : null)
                    .addValue("exchange", a.exchange())
                    .addValue("segment", a.segment())
                    .addValue("lotSize", a.lotSize())
                    .addValue("tickSize", a.tickSize())
                    .addValue("tradingSymbol", a.tradingSymbol());
            batch.add(p);
        }

        // Rewritten PostgreSQL batches can report SUCCESS_NO_INFO even with
        // ON CONFLICT. Serialize appenders per run and measure real membership.
        var parameters=new MapSqlParameterSource("run",runId);
        jdbcTemplate.queryForObject("SELECT run_id FROM instrument_master_snapshot_runs WHERE run_id=:run FOR UPDATE",
                parameters,UUID.class);
        String count="SELECT count(*) FROM provider_instrument_master_snapshots WHERE run_id=:run";
        int before=jdbcTemplate.queryForObject(count,parameters,Integer.class);
        jdbcTemplate.batchUpdate(sql,batch.toArray(new MapSqlParameterSource[0]));
        return jdbcTemplate.queryForObject(count,parameters,Integer.class)-before;
    }

    @Override
    @Transactional
    public void completeRun(UUID runId, int totalParsed, int totalPersisted) {
        SnapshotRunStatus status = totalPersisted == totalParsed
                ? SnapshotRunStatus.COMPLETED
                : SnapshotRunStatus.PARTIAL;
        String sql = """
            UPDATE instrument_master_snapshot_runs
            SET run_status = :status, total_parsed = :totalParsed, total_persisted = :totalPersisted,
                completed_at = :completedAt
            WHERE run_id = :runId
        """;
        MapSqlParameterSource params = new MapSqlParameterSource()
                .addValue("status", status.name())
                .addValue("totalParsed", totalParsed)
                .addValue("totalPersisted", totalPersisted)
                .addValue("completedAt", Timestamp.from(java.time.Instant.now()))
                .addValue("runId", runId);
        jdbcTemplate.update(sql, params);
    }

    @Override
    @Transactional
    public void failRun(UUID runId, String failureReason) {
        String sql = """
            UPDATE instrument_master_snapshot_runs
            SET run_status = :status, failure_reason = :failureReason, completed_at = :completedAt
            WHERE run_id = :runId
        """;
        MapSqlParameterSource params = new MapSqlParameterSource()
                .addValue("status", SnapshotRunStatus.FAILED.name())
                .addValue("failureReason", failureReason)
                .addValue("completedAt", Timestamp.from(java.time.Instant.now()))
                .addValue("runId", runId);
        jdbcTemplate.update(sql, params);
    }

    @Override
    public Optional<InstrumentMasterSnapshotRun> findRun(UUID runId) {
        String sql = "SELECT * FROM instrument_master_snapshot_runs WHERE run_id = :runId";
        List<InstrumentMasterSnapshotRun> rows = jdbcTemplate.query(sql, new MapSqlParameterSource("runId", runId), RUN_MAPPER);
        return rows.isEmpty() ? Optional.empty() : Optional.of(rows.get(0));
    }

    @Override
    public Optional<InstrumentMasterSnapshotRun> findLatestUsableRun(ProviderName provider, LocalDate asOfDate) {
        String sql = """
            SELECT * FROM instrument_master_snapshot_runs
            WHERE provider = :provider
              AND snapshot_date <= :asOfDate
              AND run_status IN ('COMPLETED', 'PARTIAL')
            ORDER BY snapshot_date DESC, started_at DESC
            LIMIT 1
        """;
        MapSqlParameterSource params = new MapSqlParameterSource()
                .addValue("provider", provider.name())
                .addValue("asOfDate", Date.valueOf(asOfDate));
        List<InstrumentMasterSnapshotRun> rows = jdbcTemplate.query(sql, params, RUN_MAPPER);
        return rows.isEmpty() ? Optional.empty() : Optional.of(rows.get(0));
    }

    @Override
    public List<InstrumentMasterSnapshotEntry> findEntriesForRun(UUID runId) {
        String sql = "SELECT * FROM provider_instrument_master_snapshots WHERE run_id = :runId";
        return jdbcTemplate.query(sql, new MapSqlParameterSource("runId", runId), ENTRY_MAPPER);
    }
}
