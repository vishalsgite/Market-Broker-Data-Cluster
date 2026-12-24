package com.marketdata.persistence.writer;

import com.marketdata.common.models.QuoteSnapshot;
import com.marketdata.connectivity.ownership.QuoteOrder.Capability;
import com.marketdata.connectivity.ownership.QuoteOrder.Outcome;
import com.marketdata.instrument.kite.KiteMappingAuthority;
import com.marketdata.observation.Delivery;
import org.springframework.jdbc.core.JdbcTemplate;

import java.math.BigDecimal;
import java.time.Instant;
import java.util.UUID;

/** Durable lower bounds for a failed projection. The independent tick stores own the observations. */
final class QuoteRecovery {
    private QuoteRecovery() {}

    static BigDecimal nanos(Instant time) {
        return time==null?null:BigDecimal.valueOf(time.getEpochSecond()).movePointRight(9)
                .add(BigDecimal.valueOf(time.getNano()));
    }

    record Qualification(KiteMappingAuthority.Binding binding, Outcome refusal) {
        Qualification(Outcome reason) { this(null,reason); }
    }

    // A query error aborts the PostgreSQL transaction. Preserve the cause across
    // rollback rather than masking it behind the final authority check.
    static final class MappingFailure extends RuntimeException {
        MappingFailure(org.springframework.dao.DataAccessException cause) { super(cause); }
    }

    static Qualification qualify(KiteMappingAuthority mapping, QuoteSnapshot q) {
        var e=q.evidence();
        if (e==null || e.delivery()==null || e.masterVersion()==null || e.venue()==null || e.segment()==null
                || !"KITE".equals(e.delivery().provider())) return new Qualification(Outcome.IDENTITY_CONFLICT);
        try {
            var live=mapping.live(q.instrumentToken(),true).orElse(null);
            if (live==null) return new Qualification(mapping.current().filter(a->!a.ready()).isPresent()
                    ? Outcome.MAPPING_PENDING : Outcome.MAPPING_ABSENT);
            var captured=mapping.recorded(q.instrumentToken(),e.masterVersion(),q.lastUpdated())
                    .orElse(null);
            if (captured==null) return new Qualification(Outcome.MAPPING_ABSENT);
            if (!live.equals(captured)) return new Qualification(Outcome.STALE);
            if (q.canonicalInstrumentId()==null) return new Qualification(Outcome.MAPPING_ABSENT);
            if (!live.canonical().toString().equals(q.canonicalInstrumentId())
                    || !live.venue().equals(e.venue()) || !live.segment().equals(e.segment()))
                return new Qualification(Outcome.IDENTITY_CONFLICT);
            return new Qualification(live,null);
        } catch (org.springframework.dao.DataAccessException unavailable) {
            throw new MappingFailure(unavailable);
        }
    }

    static Capability capability(JdbcTemplate db,UUID canonical) {
        String family=db.queryForObject("SELECT instrument_class FROM canonical_instruments WHERE canonical_instrument_id=?",
                String.class,canonical);
        return switch (family) {
            case "INDEX" -> Capability.INDEX;
            case "EQUITY" -> Capability.EQUITY;
            case "FUTURE", "OPTION" -> Capability.DERIVATIVE;
            default -> Capability.UNKNOWN;
        };
    }

    static boolean invalid(QuoteSnapshot q,Capability shape) {
        var open=q.openPrice();
        int fields=(open==null?0:1)+(q.highPrice()==null?0:1)+(q.lowPrice()==null?0:1)+(q.closePrice()==null?0:1);
        return !q.available() || q.prior()!=null || q.lastPrice()==null || fields>0 && fields<4
                || q.openInterest()!=null && q.openInterest()<0 || q.volume()!=null && q.volume()<0
                || shape==Capability.INDEX && (q.volume()!=null || q.openInterest()!=null)
                || shape!=Capability.INDEX && fields==4 && q.volume()==null
                || fields==0 && (q.volume()!=null || q.openInterest()!=null)
                || shape==Capability.DERIVATIVE && fields==4 && q.evidence().exchangeTime()!=null && q.openInterest()==null;
    }

    record Bound(BigDecimal receipt, BigDecimal floor, Delivery delivery, long version) {
        boolean allows(QuoteSnapshot q) {
            var next=q.evidence().delivery();
            if (receipt.compareTo(nanos(q.lastUpdated()))>0) return false;
            if (delivery.generation().equals(next.generation())) {
                if (next.comparePosition(delivery)<=0) return false;
            } else if (!Delivery.generationInProcess().equals(next.generation())
                    || receipt.compareTo(nanos(q.lastUpdated()))==0) return false;
            return floor==null || q.evidence().exchangeTime()!=null
                    && floor.compareTo(nanos(q.evidence().exchangeTime()))<=0;
        }
    }

    static Bound pending(JdbcTemplate db,UUID id) {
        return db.query("""
                SELECT receipt_ns,exchange_floor_ns,source_generation,frame,packet,component,incidents
                FROM kite_quote_recovery WHERE canonical_instrument_id=? AND repaired_at IS NULL FOR UPDATE
                """,r-> r.next()?new Bound(r.getBigDecimal(1),r.getBigDecimal(2),
                        new Delivery("KITE",r.getObject(3,UUID.class),r.getLong(4),r.getInt(5),r.getInt(6)),r.getLong(7)):null,id);
    }

    static void repaired(JdbcTemplate db,UUID id,long revision,Bound expected) {
        if (db.update("""
                UPDATE kite_quote_recovery SET repaired_at=clock_timestamp(), repaired_revision=?
                WHERE canonical_instrument_id=? AND repaired_at IS NULL AND incidents=?
                """,revision,id,expected.version())!=1) throw new IllegalStateException("Changed quote recovery obligation");
    }

    static boolean record(JdbcTemplate db, KiteMappingAuthority mapping, QuoteSnapshot q,long owner,Outcome reason) {
        var e=q.evidence();
        if (e==null || e.delivery()==null || !"KITE".equals(e.delivery().provider())) return false;
        var binding=mapping.recorded(q.instrumentToken(),e.masterVersion(),q.lastUpdated()).orElse(null);
        if (binding==null) return false;
        db.execute("SET LOCAL synchronous_commit=on");
        var d=e.delivery();
        // withQuotePin owns this transaction. A rejected conflict still locks the row
        // through the independent bound update below. Never claim a no-op was recorded.
        if (db.update("""
                INSERT INTO kite_quote_recovery AS old(canonical_instrument_id,failed_token,failed_activation,
                    gateway_generation,source_generation,frame,packet,component,receipt_ns,exchange_floor_ns,reason)
                VALUES(?,?,?,?,?,?,?,?,?,?,?)
                ON CONFLICT(canonical_instrument_id) DO UPDATE SET
                    failed_token=excluded.failed_token, failed_activation=excluded.failed_activation,
                    gateway_generation=excluded.gateway_generation, source_generation=excluded.source_generation,
                    frame=excluded.frame,packet=excluded.packet,component=excluded.component,
                    last_seen=clock_timestamp(), incidents=old.incidents+1, reason=excluded.reason,
                    receipt_ns=greatest(old.receipt_ns,excluded.receipt_ns),
                    exchange_floor_ns=greatest(old.exchange_floor_ns,excluded.exchange_floor_ns),
                    repaired_at=NULL,repaired_revision=NULL
                WHERE old.gateway_generation<=excluded.gateway_generation AND
                    ((old.source_generation=excluded.source_generation AND
                      (old.frame,old.packet,old.component)<(excluded.frame,excluded.packet,excluded.component))
                     OR (old.source_generation<>excluded.source_generation AND old.receipt_ns<excluded.receipt_ns))
                """,binding.canonical(),q.instrumentToken(),binding.activation(),owner,d.generation(),d.frame(),
                d.packet(),d.component(),nanos(q.lastUpdated()),nanos(e.exchangeFloor()),reason.name())==1) return true;

        // Older positions can carry stronger clocks. Join these without replacing the
        // identity that must be passed. Incidents counts changes, never missing ticks.
        var receipt=nanos(q.lastUpdated());
        var floor=nanos(e.exchangeFloor());
        return db.update("""
                UPDATE kite_quote_recovery SET
                    receipt_ns=greatest(receipt_ns,?),
                    exchange_floor_ns=greatest(exchange_floor_ns,?),
                    last_seen=clock_timestamp(), incidents=incidents+1,
                    repaired_at=NULL,repaired_revision=NULL
                WHERE canonical_instrument_id=? AND gateway_generation<=?
                    AND (receipt_ns<? OR coalesce(exchange_floor_ns,-1)<?)
                """,receipt,floor,binding.canonical(),owner,receipt,floor)==1;
    }

    static boolean exact(QuoteSnapshot q,QuoteSnapshot old) {
        var a=q.evidence();
        var b=old.evidence();
        if (a==null || b==null) return old.equals(q);
        // Prior and the inherited floor are derived. Compare all captured fields.
        var raw=new QuoteSnapshot.Evidence(b.masterVersion(),b.exchangeTime(),b.source(),b.delivery(),
                b.indexChangeRaw(),null,b.unavailable(),b.venue(),b.segment());
        return q.equals(new QuoteSnapshot(old.instrumentToken(),old.lastPrice(),old.changePercent(),old.volume(),
                old.openInterest(),old.highPrice(),old.lowPrice(),old.openPrice(),old.closePrice(),old.lastUpdated(),
                old.canonicalInstrumentId(),raw,null));
    }
}
