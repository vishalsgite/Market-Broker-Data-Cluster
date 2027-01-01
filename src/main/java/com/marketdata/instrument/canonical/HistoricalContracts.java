package com.marketdata.instrument.canonical;

import com.marketdata.instrument.model.InstrumentType;
import com.marketdata.instrument.model.OptionType;
import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.stereotype.Repository;

import java.sql.ResultSet;
import java.sql.SQLException;
import java.sql.Timestamp;
import java.time.Instant;
import java.time.LocalDate;
import java.time.temporal.ChronoUnit;
import java.util.*;

/** A chart key is local. A provider key, its approval and the terms are vintage-specific. */
@Repository
public class HistoricalContracts {
    public record Binding(long activation, UUID version, UUID kiteRun, long mappingVersion,
                          Instant snapshotStarted, Instant snapshotCompleted, Instant available, Instant start, Instant end,
                          UUID dhanRun, String securityId, String segment, String family, String evidence) {}

    public record Selection(CanonicalInstrument instrument, InstrumentType type, List<Binding> bindings) {
        public MappingCoverageResult coverage() {
            var id = instrument.canonicalInstrumentId();
            return new MappingCoverageResult(MappingCoverageStatus.FULLY_RESOLVED, id, List.of(id), this);
        }
    }

    private final JdbcTemplate db;

    public HistoricalContracts(JdbcTemplate db) { this.db = db; }

    private static Timestamp floor(Instant value) {
        return Timestamp.from(value.truncatedTo(ChronoUnit.MICROS));
    }

    public Optional<Selection> resolve(ProviderName provider, long token, Instant from, Instant to) {
        return at(provider, token, from, to, Instant.now());
    }

    /** No tolerance for uncovered time, multiple bindings at one instant or changed terms.
     * V62 combines expiry (known at listing) with later activation/mapping
     * retirement. Only the first is visible before that retirement. Explicit
     * Dhan approval ends remain visible from their own approval time.
     * Compare the original Java bounds after using conservative microsecond SQL predicates. */
    public Optional<Selection> at(ProviderName provider, long token, Instant from, Instant to, Instant cutoff) {
        if (provider != ProviderName.KITE && provider != ProviderName.DHAN
                || from == null || to == null || cutoff == null || !from.isBefore(to)) return Optional.empty();
        var rows = db.query("""
                WITH vintage AS (
                    SELECT v.*,
                        CASE WHEN v.valid_to<=least(?,statement_timestamp()) THEN v.valid_to
                             ELSE (v.expiry_date+1)::timestamp AT TIME ZONE 'Asia/Kolkata'
                        END AS visible_end
                    FROM kite_contract_vintage v
                )
                SELECT k.*, h.dhan_run,h.security_id,h.exchange_segment,h.dhan_instrument,h.evidence_ref,
                       greatest(k.valid_from,h.valid_from) first_at, least(k.visible_end,h.valid_to) last_at,
                       greatest(k.available_at,h.approved_at) known, r.started_at dhan_started, r.completed_at dhan_completed
                  FROM vintage k
                  LEFT JOIN dhan_chart_approval h ON ? AND h.activation=k.activation
                       AND h.instrument_token=k.instrument_token
                  LEFT JOIN instrument_master_snapshot_runs r ON r.run_id=h.dhan_run
                 WHERE k.instrument_token=? AND (? OR h.dhan_run IS NOT NULL)
                   AND greatest(k.valid_from,h.valid_from)<=?
                   AND coalesce(least(k.visible_end,h.valid_to),'infinity')>?
                   AND greatest(k.available_at,h.approved_at)<=least(?,statement_timestamp())
                 ORDER BY first_at, k.activation
                """, (rs,n) -> read(rs), floor(cutoff), provider==ProviderName.DHAN, token, provider==ProviderName.KITE,
                floor(to), floor(from), floor(cutoff));
        Instant cursor = from;
        Row first = null;
        var bindings = new ArrayList<Binding>();
        for (var row : rows) {
            var b = row.binding;
            if (!b.start.isBefore(to) || !b.end.isAfter(from)) continue;
            if (b.start.isAfter(cursor) || !b.start.isBefore(b.end)) return Optional.empty();
            if (first == null) first = row;
            else if (!b.start.equals(cursor) || !first.sameContract(row)) return Optional.empty();
            bindings.add(b);
            cursor = b.end;
        }
        if (first == null || cursor.isBefore(to)) return Optional.empty();
        return Optional.of(new Selection(first.instrument, first.type, List.copyOf(bindings)));
    }

    /** A replay uses the approved vintage. A fresh provider request additionally
     * needs corroboration that the chart key still names that instrument. */
    public boolean currentDhanKey(Binding key) {
        long token = new com.marketdata.connectivity.dhan.DhanInstrumentKey(
                com.marketdata.connectivity.dhan.DhanExchangeSegment.valueOf(key.segment),
                Long.parseLong(key.securityId)).compositeToken();
        return Boolean.TRUE.equals(db.queryForObject("""
                WITH latest AS (
                    SELECT * FROM instrument_master_snapshot_runs
                     WHERE provider='DHAN' AND snapshot_date=(statement_timestamp() AT TIME ZONE 'Asia/Kolkata')::date
                     ORDER BY started_at DESC FETCH FIRST 1 ROW WITH TIES
                )
                SELECT (SELECT count(*) FROM latest)=1 AND EXISTS (
                    SELECT FROM latest l
                    JOIN provider_instrument_master_snapshots d ON d.run_id=l.run_id
                    JOIN provider_instrument_master_snapshots old ON old.run_id=?
                      AND old.provider_instrument_id=d.provider_instrument_id
                    WHERE l.run_status='COMPLETED' AND l.total_parsed=l.total_persisted
                      AND l.completed_at<=statement_timestamp() AND d.snapshot_date=l.snapshot_date
                      AND d.provider_instrument_id=? AND d.provider='DHAN'
                      AND (d.exchange,d.segment,d.trading_symbol,d.instrument_class,d.underlying,
                           d.expiry_date,d.strike_price,d.option_type) IS NOT DISTINCT FROM
                          (old.exchange,old.segment,old.trading_symbol,old.instrument_class,old.underlying,
                           old.expiry_date,old.strike_price,old.option_type))
                """,Boolean.class,key.dhanRun,Long.toString(token)));
    }

    private record Row(CanonicalInstrument instrument, InstrumentType type, Binding binding) {
        boolean sameContract(Row other) {
            return type==other.type && instrument.equals(other.instrument)
                    && Objects.equals(binding.securityId,other.binding.securityId)
                    && Objects.equals(binding.segment,other.binding.segment)
                    && Objects.equals(binding.family,other.binding.family);
        }
    }

    private static Row read(ResultSet r) throws SQLException {
        var expiry = r.getObject("expiry_date", LocalDate.class);
        var side = r.getString("option_type");
        // ACTIVE describes the applied roster at the evidence time only.
        var instrument = new CanonicalInstrument(r.getObject("canonical_instrument_id",UUID.class),
                InstrumentClass.valueOf(r.getString("instrument_class")), r.getString("underlying"),
                expiry, r.getBigDecimal("strike_price"), side==null ? null : OptionType.valueOf(side),
                r.getString("exchange"), r.getString("segment"), r.getInt("lot_size"),
                r.getBigDecimal("tick_size"), r.getString("trading_symbol"), CanonicalInstrumentStatus.ACTIVE,
                null,expiry,null,null);
        var end = r.getTimestamp("last_at");
        UUID source = r.getObject("dhan_run",UUID.class);
        var binding = new Binding(r.getLong("activation"), r.getObject("version_id",UUID.class),
                r.getObject("run_id",UUID.class),r.getLong("mapping_version"),
                r.getTimestamp(source==null ? "started_at" : "dhan_started").toInstant(),
                r.getTimestamp(source==null ? "completed_at" : "dhan_completed").toInstant(),
                r.getTimestamp("known").toInstant(),r.getTimestamp("first_at").toInstant(),
                end==null?Instant.MAX:end.toInstant(),source,r.getString("security_id"),
                r.getString("exchange_segment"),r.getString("dhan_instrument"),r.getString("evidence_ref"));
        return new Row(instrument, InstrumentType.valueOf(r.getString("instrument_type")), binding);
    }
}
