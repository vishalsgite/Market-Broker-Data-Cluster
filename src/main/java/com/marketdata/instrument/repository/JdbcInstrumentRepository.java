package com.marketdata.instrument.repository;

import com.marketdata.instrument.model.*;
import org.springframework.jdbc.core.RowMapper;
import org.springframework.jdbc.core.namedparam.MapSqlParameterSource;
import org.springframework.jdbc.core.namedparam.NamedParameterJdbcTemplate;
import org.springframework.stereotype.Repository;
import org.springframework.transaction.annotation.Transactional;

import java.sql.Date;
import java.sql.ResultSet;
import java.sql.SQLException;
import java.sql.Timestamp;
import java.time.LocalDate;
import java.math.BigDecimal;
import java.util.*;

@Repository
public class JdbcInstrumentRepository implements InstrumentRepository {

    private final NamedParameterJdbcTemplate jdbcTemplate;

    public JdbcInstrumentRepository(NamedParameterJdbcTemplate jdbcTemplate) {
        this.jdbcTemplate = jdbcTemplate;
    }

    private static final RowMapper<MasterVersionRecord> VERSION_ROW_MAPPER = (rs, rowNum) -> new MasterVersionRecord(
            rs.getObject("version_id", UUID.class),
            rs.getLong("version_number"),
            rs.getString("source_url"),
            rs.getInt("total_records"),
            rs.getInt("equity_count"),
            rs.getInt("derivative_count"),
            rs.getString("checksum_sha256"),
            MasterSyncStatus.valueOf(rs.getString("status")),
            rs.getLong("download_duration_ms"),
            rs.getLong("parse_duration_ms"),
            rs.getTimestamp("activated_at") != null ? rs.getTimestamp("activated_at").toInstant() : null,
            rs.getTimestamp("created_at").toInstant()
    );

    private static final RowMapper<Instrument> INSTRUMENT_ROW_MAPPER = (rs, rowNum) -> new Instrument(
            rs.getLong("instrument_token"),
            rs.getObject("version_id", UUID.class),
            rs.getLong("exchange_token"),
            rs.getString("trading_symbol"),
            rs.getString("name"),
            rs.getBigDecimal("last_price"),
            rs.getBigDecimal("tick_size"),
            rs.getInt("lot_size"),
            InstrumentType.valueOf(rs.getString("instrument_type")),
            rs.getString("segment"),
            rs.getString("exchange"),
            rs.getBoolean("is_active")
    );

    private static final RowMapper<DerivativeContract> DERIVATIVE_ROW_MAPPER = (rs, rowNum) -> new DerivativeContract(
            rs.getLong("instrument_token"),
            rs.getObject("version_id", UUID.class),
            rs.getString("underlying"),
            rs.getDate("expiry_date").toLocalDate(),
            rs.getBigDecimal("strike_price"),
            rs.getString("option_type") != null ? OptionType.valueOf(rs.getString("option_type")) : null,
            rs.getInt("lot_size"),
            rs.getBigDecimal("tick_size"),
            rs.getString("contract_type"),
            rs.getString("trading_symbol"),
            rs.getString("exchange")
    );

    @Override
    @Transactional
    public void createMasterVersion(MasterVersionRecord version) {
        String sql = """
            INSERT INTO instrument_master_versions (
                version_id, source_url, total_records, equity_count, derivative_count,
                checksum_sha256, status, download_duration_ms, parse_duration_ms, created_at
            ) VALUES (
                :versionId, :url, :total, :eq, :deriv,
                :checksum, :status, :downloadMs, :parseMs, :createdAt
            )
        """;
        MapSqlParameterSource params = new MapSqlParameterSource()
                .addValue("versionId", version.versionId())
                .addValue("url", version.sourceUrl())
                .addValue("total", version.totalRecords())
                .addValue("eq", version.equityCount())
                .addValue("deriv", version.derivativeCount())
                .addValue("checksum", version.checksumSha256())
                .addValue("status", version.status().name())
                .addValue("downloadMs", version.downloadDurationMs())
                .addValue("parseMs", version.parseDurationMs())
                .addValue("createdAt", Timestamp.from(version.createdAt()));

        jdbcTemplate.update(sql, params);
    }

    @Override
    @Transactional
    public void updateMasterVersionStatus(
            UUID versionId,
            MasterSyncStatus status,
            int total,
            int equities,
            int derivatives
    ) {
        if (status == MasterSyncStatus.ACTIVE || status == MasterSyncStatus.SUPERSEDED) {
            throw new IllegalArgumentException("Use transactional activation");
        }
        String sql = """
            UPDATE instrument_master_versions
            SET status = :status,
                total_records = :total,
                equity_count = :eq,
                derivative_count = :deriv
            WHERE version_id = :versionId AND status = 'PENDING'
        """;
        MapSqlParameterSource params = new MapSqlParameterSource()
                .addValue("status", status.name())
                .addValue("total", total)
                .addValue("eq", equities)
                .addValue("deriv", derivatives)
                .addValue("versionId", versionId);

        if (jdbcTemplate.update(sql, params) != 1) {
            throw new IllegalStateException("Expected a pending master");
        }
    }

    @Override
    public Optional<MasterVersionRecord> getActiveMasterVersion() {
        String sql = """
            SELECT * FROM instrument_master_versions
            WHERE status = 'ACTIVE'
            ORDER BY version_number DESC
            LIMIT 2
        """;
        List<MasterVersionRecord> res = jdbcTemplate.query(sql, VERSION_ROW_MAPPER);
        if (res.size() > 1) throw new IllegalStateException("Conflicting active master versions");
        return res.stream().findFirst();
    }

    @Override
    @Transactional
    public MasterVersionRecord persistAndActivate(UUID versionId, List<Instrument> instruments,
                                                  List<DerivativeContract> derivatives) {
        saveInstrumentsBatch(instruments);
        saveDerivativesBatch(derivatives);
        lockVersions();
        getActiveMasterVersion(); // Refuse conflicting incumbents before supersession.
        int equities = (int) instruments.stream().filter(i -> i.instrumentType() == InstrumentType.EQ).count();
        updateMasterVersionStatus(versionId, MasterSyncStatus.VALIDATING,
                instruments.size(), equities, derivatives.size());
        switchActive(versionId, MasterSyncStatus.VALIDATING);
        return getActiveMasterVersion().orElseThrow();
    }

    @Override
    @Transactional
    public void activateMasterVersion(UUID versionId) {
        lockVersions();
        if (getActiveMasterVersion().filter(v -> v.versionId().equals(versionId)).isPresent()) return;
        switchActive(versionId, MasterSyncStatus.SUPERSEDED);
    }

    // Both writers serialize the short status transition. Readers retain the old committed view.
    private void lockVersions() {
        jdbcTemplate.getJdbcTemplate().execute(
                "LOCK TABLE instrument_master_versions IN SHARE ROW EXCLUSIVE MODE");
    }

    private void switchActive(UUID versionId, MasterSyncStatus expected) {
        jdbcTemplate.update("UPDATE instrument_master_versions SET status = 'SUPERSEDED' WHERE status = 'ACTIVE'",
                new MapSqlParameterSource());
        int changed = jdbcTemplate.update("""
                UPDATE instrument_master_versions v SET status = 'ACTIVE', activated_at = COALESCE(activated_at, clock_timestamp())
                WHERE version_id = :id AND status = :expected AND total_records > 0
                  AND total_records = (SELECT count(*) FROM exchange_instruments WHERE version_id = v.version_id)
                  AND derivative_count = (SELECT count(*) FROM derivative_contracts WHERE version_id = v.version_id)
                """, new MapSqlParameterSource("id", versionId).addValue("expected", expected.name()));
        if (changed != 1) throw new IllegalStateException("Master unavailable or persisted counts differ");
    }

    @Override
    @Transactional
    public void saveInstrumentsBatch(Collection<Instrument> instruments) {
        if (instruments == null || instruments.isEmpty()) return;

        String sql = """
            INSERT INTO exchange_instruments (
                instrument_token, version_id, exchange_token, trading_symbol,
                name, last_price, tick_size, lot_size, instrument_type,
                segment, exchange, is_active
            ) VALUES (
                :token, :versionId, :exToken, :symbol,
                :name, :price, :tick, :lot, :type,
                :segment, :exchange, :active
            )
        """;

        List<MapSqlParameterSource> batch = new ArrayList<>(instruments.size());
        for (Instrument i : instruments) {
            MapSqlParameterSource p = new MapSqlParameterSource()
                    .addValue("token", i.instrumentToken())
                    .addValue("versionId", i.versionId())
                    .addValue("exToken", i.exchangeToken())
                    .addValue("symbol", i.tradingSymbol())
                    .addValue("name", i.name())
                    .addValue("price", i.lastPrice())
                    .addValue("tick", i.tickSize())
                    .addValue("lot", i.lotSize())
                    .addValue("type", i.instrumentType().name())
                    .addValue("segment", i.segment())
                    .addValue("exchange", i.exchange())
                    .addValue("active", i.isActive());
            batch.add(p);
        }

        jdbcTemplate.batchUpdate(sql, batch.toArray(new MapSqlParameterSource[0]));
    }

    @Override
    @Transactional
    public void saveDerivativesBatch(Collection<DerivativeContract> derivatives) {
        if (derivatives == null || derivatives.isEmpty()) return;

        String sql = """
            INSERT INTO derivative_contracts (
                instrument_token, version_id, underlying, expiry_date,
                strike_price, option_type, lot_size, tick_size,
                contract_type, trading_symbol, exchange
            ) VALUES (
                :token, :versionId, :underlying, :expiry,
                :strike, :optType, :lot, :tick,
                :contractType, :symbol, :exchange
            )
        """;

        List<MapSqlParameterSource> batch = new ArrayList<>(derivatives.size());
        for (DerivativeContract d : derivatives) {
            MapSqlParameterSource p = new MapSqlParameterSource()
                    .addValue("token", d.instrumentToken())
                    .addValue("versionId", d.versionId())
                    .addValue("underlying", d.underlying())
                    .addValue("expiry", Date.valueOf(d.expiryDate()))
                    .addValue("strike", d.strikePrice())
                    .addValue("optType", d.optionType() != null ? d.optionType().name() : null)
                    .addValue("lot", d.lotSize())
                    .addValue("tick", d.tickSize())
                    .addValue("contractType", d.contractType())
                    .addValue("symbol", d.tradingSymbol())
                    .addValue("exchange", d.exchange());
            batch.add(p);
        }

        jdbcTemplate.batchUpdate(sql, batch.toArray(new MapSqlParameterSource[0]));
    }

    @Override
    public List<Instrument> loadInstrumentsByVersion(UUID versionId) {
        String sql = "SELECT * FROM exchange_instruments WHERE version_id = :versionId";
        return jdbcTemplate.query(sql, new MapSqlParameterSource("versionId", versionId), INSTRUMENT_ROW_MAPPER);
    }

    @Override
    public List<DerivativeContract> loadDerivativesByVersion(UUID versionId) {
        String sql = "SELECT * FROM derivative_contracts WHERE version_id = :versionId";
        return jdbcTemplate.query(sql, new MapSqlParameterSource("versionId", versionId), DERIVATIVE_ROW_MAPPER);
    }

    @Override
    public Optional<Instrument> findActiveByToken(long instrumentToken) {
        String sql = """
            SELECT i.* FROM exchange_instruments i
            JOIN instrument_master_versions v ON i.version_id = v.version_id
            WHERE i.instrument_token = :token AND v.status = 'ACTIVE'
        """;
        List<Instrument> res = jdbcTemplate.query(sql, new MapSqlParameterSource("token", instrumentToken), INSTRUMENT_ROW_MAPPER);
        return res.isEmpty() ? Optional.empty() : Optional.of(res.getFirst());
    }

    @Override
    public Optional<Instrument> findKnownByToken(long instrumentToken) {
        String sql = """
            SELECT DISTINCT ON (i.instrument_token) i.*
            FROM exchange_instruments i
            JOIN instrument_master_versions v ON i.version_id = v.version_id
            WHERE i.instrument_token = :token
              AND v.status IN ('ACTIVE', 'SUPERSEDED')
            ORDER BY i.instrument_token, v.version_number DESC
        """;
        List<Instrument> res = jdbcTemplate.query(sql, new MapSqlParameterSource("token", instrumentToken), INSTRUMENT_ROW_MAPPER);
        return res.isEmpty() ? Optional.empty() : Optional.of(res.getFirst());
    }

    @Override
    public Optional<Instrument> findByTokenAndVersion(long instrumentToken, UUID versionId) {
        List<Instrument> rows = jdbcTemplate.query("""
                SELECT * FROM exchange_instruments
                WHERE instrument_token = :token AND version_id = :versionId
                """, new MapSqlParameterSource().addValue("token", instrumentToken).addValue("versionId", versionId),
                INSTRUMENT_ROW_MAPPER);
        return rows.stream().findFirst();
    }

    @Override
    public Optional<DerivativeContract> findDerivativeByTokenAndVersion(long instrumentToken, UUID versionId) {
        List<DerivativeContract> rows = jdbcTemplate.query("""
                SELECT * FROM derivative_contracts
                WHERE instrument_token = :token AND version_id = :versionId
                """, new MapSqlParameterSource().addValue("token", instrumentToken).addValue("versionId", versionId),
                DERIVATIVE_ROW_MAPPER);
        return rows.stream().findFirst();
    }

    // C collation is exact for printable ASCII. Include control/non-ASCII candidates for
    // Java trim and ROOT folding (including expansions). Apply ambiguity/recency only afterwards.
    // Both identifiers are internal SQL constants, never provider or request values.
    private static String candidates(String column, String parameter) {
        return "(upper(btrim(" + column + ") COLLATE \"C\") IN (:" + parameter + ") OR "
                + column + " COLLATE \"C\" ~ '[^ -~]')";
    }

    private static Set<String> keys(Collection<String> values) {
        Set<String> keys = new HashSet<>();
        for (var value : values) {
            String key = MasterIdentity.text(value);
            if (!key.isEmpty()) keys.add(key);
        }
        return keys;
    }

    @Override
    public Optional<Instrument> findActiveBySymbol(String tradingSymbol) {
        String symbol = MasterIdentity.text(tradingSymbol);
        if (symbol.isEmpty()) return Optional.empty();
        String sql = """
            SELECT i.* FROM exchange_instruments i
            JOIN instrument_master_versions v ON i.version_id = v.version_id
            WHERE v.status = 'ACTIVE' AND %s
            """.formatted(candidates("i.trading_symbol", "symbol"));
        var rows = jdbcTemplate.query(sql, new MapSqlParameterSource("symbol", symbol), INSTRUMENT_ROW_MAPPER);
        var matches = rows.stream().filter(i -> symbol.equals(MasterIdentity.text(i.tradingSymbol())))
                .limit(2).toList();
        return matches.size() == 1 ? Optional.of(matches.getFirst()) : Optional.empty();
    }

    @Override
    public List<DerivativeContract> findActiveOptionChain(String underlying, LocalDate expiryDate) {
        String key = MasterIdentity.text(underlying);
        if (key.isEmpty() || expiryDate == null) return List.of();
        String sql = """
            SELECT d.* FROM derivative_contracts d
            JOIN instrument_master_versions v ON d.version_id = v.version_id
            WHERE %s AND d.expiry_date = :expiry AND d.option_type IS NOT NULL
              AND v.status = 'ACTIVE'
            ORDER BY d.strike_price ASC, d.option_type ASC, d.instrument_token
        """.formatted(candidates("d.underlying", "underlying"));
        MapSqlParameterSource params = new MapSqlParameterSource()
                .addValue("underlying", key)
                .addValue("expiry", Date.valueOf(expiryDate));
        return jdbcTemplate.query(sql, params, DERIVATIVE_ROW_MAPPER).stream()
                .filter(d -> key.equals(MasterIdentity.text(d.underlying()))).toList();
    }

    @Override
    public List<Instrument> findKnownIndices(Collection<String> symbols) {
        if (symbols == null || symbols.isEmpty()) return List.of();
        var wanted = keys(symbols);
        if (wanted.isEmpty()) return List.of();
        String sql = """
            SELECT i.* FROM exchange_instruments i
            JOIN instrument_master_versions v ON i.version_id = v.version_id
            WHERE i.instrument_type = 'INDEX'
              AND v.status IN ('ACTIVE', 'SUPERSEDED')
              AND (%s OR %s)
            ORDER BY i.instrument_token, v.version_number DESC
        """.formatted(candidates("i.trading_symbol", "symbols"), candidates("i.name", "symbols"));
        Map<Long, Instrument> latest = new LinkedHashMap<>();
        jdbcTemplate.query(sql, new MapSqlParameterSource("symbols", wanted), (ResultSet rs) -> {
            long token = rs.getLong("instrument_token");
            if (!latest.containsKey(token) && (wanted.contains(MasterIdentity.text(rs.getString("trading_symbol")))
                    || wanted.contains(MasterIdentity.text(rs.getString("name"))))) {
                latest.put(token, INSTRUMENT_ROW_MAPPER.mapRow(rs, 0));
            }
        });
        return List.copyOf(latest.values());
    }

    @Override
    public List<DerivativeContract> findKnownDerivatives(
            Collection<String> underlyings,
            boolean includeOptions,
            boolean includeFutures,
            Collection<LocalDate> expiries,
            Collection<BigDecimal> strikes
    ) {
        if (underlyings == null || underlyings.isEmpty() || (!includeOptions && !includeFutures)) {
            return List.of();
        }
        var wanted = keys(underlyings);
        if (wanted.isEmpty()) return List.of();
        StringBuilder sql = new StringBuilder("""
            SELECT d.*
            FROM derivative_contracts d
            JOIN instrument_master_versions v ON d.version_id = v.version_id
            WHERE %s
              AND v.status IN ('ACTIVE', 'SUPERSEDED')
              AND ((:includeOptions AND d.option_type IS NOT NULL AND d.strike_price IS NOT NULL)
                OR (:includeFutures AND d.option_type IS NULL))
            """.formatted(candidates("d.underlying", "underlyings")));
        MapSqlParameterSource params = new MapSqlParameterSource()
                .addValue("underlyings", wanted)
                .addValue("includeOptions", includeOptions)
                .addValue("includeFutures", includeFutures);
        if (expiries != null && !expiries.isEmpty()) {
            sql.append(" AND d.expiry_date IN (:expiries)");
            params.addValue("expiries", expiries.stream().map(Date::valueOf).toList());
        }
        if (strikes != null && !strikes.isEmpty()) {
            sql.append(" AND (d.option_type IS NULL OR d.strike_price IN (:strikes))");
            params.addValue("strikes", strikes);
        }
        sql.append(" ORDER BY d.instrument_token, v.version_number DESC");
        Map<Long, DerivativeContract> latest = new LinkedHashMap<>();
        jdbcTemplate.query(sql.toString(), params, (ResultSet rs) -> {
            long token = rs.getLong("instrument_token");
            if (!latest.containsKey(token) && wanted.contains(MasterIdentity.text(rs.getString("underlying")))) {
                latest.put(token, DERIVATIVE_ROW_MAPPER.mapRow(rs, 0));
            }
        });
        return List.copyOf(latest.values());
    }
}