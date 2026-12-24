package com.marketdata.instrument.kite;

import com.marketdata.instrument.canonical.*;
import com.marketdata.instrument.model.*;
import com.marketdata.instrument.repository.InstrumentRepository;
import org.springframework.boot.actuate.health.Health;
import org.springframework.boot.actuate.health.HealthIndicator;
import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.stereotype.Component;
import org.springframework.transaction.PlatformTransactionManager;
import org.springframework.transaction.support.TransactionTemplate;

import java.sql.Timestamp;
import java.time.Instant;
import java.util.*;

/** Master notifications only wake reconciliation. The database orders activations, including ABA. */
@Component
public class KiteMappingAuthority implements HealthIndicator {
    public record Activation(long id, UUID master, int entries, boolean mapped, boolean ready, int failures) {}
    public record Binding(long activation, UUID master, UUID canonical, long mappingVersion, String venue, String segment) {}
    private static final ThreadLocal<Boolean> INSTALLING = new ThreadLocal<>();
    private final JdbcTemplate db;
    private final TransactionTemplate tx;
    private final InstrumentRepository masters;

    public KiteMappingAuthority(JdbcTemplate db, PlatformTransactionManager transactions, InstrumentRepository masters) {
        this.db = db;
        this.masters = masters;
        this.tx = new TransactionTemplate(transactions);
        tx.setPropagationBehavior(org.springframework.transaction.TransactionDefinition.PROPAGATION_REQUIRES_NEW);
    }

    public static boolean installing() { return Boolean.TRUE.equals(INSTALLING.get()); }

    public Optional<Activation> current() {
        var found=db.query("""
                SELECT a.activation,a.version_id,v.total_records,a.mapped_at,a.applied_at,a.failures
                FROM kite_master_activation a JOIN instrument_master_versions v USING(version_id)
                WHERE a.retired_at IS NULL AND v.status='ACTIVE'
                """, (r,n)->new Activation(r.getLong(1),r.getObject(2,UUID.class),r.getInt(3),
                r.getTimestamp(4)!=null,r.getTimestamp(5)!=null,r.getInt(6)));
        return found.stream().findFirst();
    }

    public boolean ready(UUID master) {
        return current().filter(a->a.ready && a.master.equals(master)).isPresent();
    }

    // PostgreSQL timestamps have microsecond resolution. Rounding a cut up to
    // the next microsecond could cross an activation or knowledge boundary.
    private static Timestamp cut(Instant time) {
        return Timestamp.from(time.truncatedTo(java.time.temporal.ChronoUnit.MICROS));
    }

    /** Resolve a queued packet before price scaling. A gap never borrows today's contract. */
    public Optional<Instrument> atReceipt(long token, Instant received) {
        if (received==null) return Optional.empty();
        try {
            var decisions=db.query("""
                    SELECT version_id FROM kite_master_activation
                    WHERE requested_at<=? AND (retired_at IS NULL OR retired_at>?)
                    """,(r,n)->r.getObject(1,UUID.class),cut(received),cut(received));
            return decisions.size()==1 ? masters.findByTokenAndVersion(token,decisions.getFirst()) : Optional.empty();
        } catch (org.springframework.dao.DataAccessException unavailable) {
            // Route to the existing identity-unavailable quarantine.
            return Optional.empty();
        }
    }

    public Optional<Binding> live(long token, boolean pin) {
        // When publishing a cache receipt, hold this row through the Redis operation.
        // The activation trigger must retire the same row before switching masters.
        String sql="""
                SELECT a.activation,a.version_id,b.canonical_instrument_id,b.mapping_version,m.exchange,m.segment
                FROM kite_master_activation a JOIN kite_activation_binding b USING(activation)
                JOIN provider_instrument_mappings m ON m.provider='KITE' AND m.provider_instrument_id=b.instrument_token::text
                    AND m.canonical_instrument_id=b.canonical_instrument_id AND m.mapping_version=b.mapping_version
                    AND m.mapping_status='ACTIVE' AND m.effective_to IS NULL AND m.validation_status='VALID'
                WHERE a.retired_at IS NULL AND a.applied_at IS NOT NULL AND b.instrument_token=?
                """;
        if (pin && !org.springframework.transaction.support.TransactionSynchronizationManager.isActualTransactionActive())
            throw new IllegalStateException("Mapping pin requires transaction");
        return db.query(sql+(pin?" FOR SHARE OF a,m":""), (r,n)->new Binding(r.getLong(1),r.getObject(2,UUID.class),
                r.getObject(3,UUID.class),r.getLong(4),r.getString(5),r.getString(6)),token).stream().findFirst();
    }

    /** Use the same authority clock as applied_at. Never infer a cut before capture. */
    public Optional<Binding> recorded(long token, UUID master, Instant captured) {
        var now=db.queryForObject("SELECT clock_timestamp()",Timestamp.class);
        return historical(token,master,captured,now.toInstant());
    }

    /** A capture date and knowledge cut qualify a specific activation. No current-token fallback. */
    public Optional<Binding> historical(long token, UUID master, Instant captured, Instant known) {
        if (master==null || captured==null || known==null || known.isBefore(captured)) return Optional.empty();
        var bindings=db.query("""
                SELECT a.activation,a.version_id,b.canonical_instrument_id,b.mapping_version,x.exchange,x.segment
                FROM kite_master_activation a JOIN kite_activation_binding b USING(activation)
                JOIN exchange_instruments x ON x.version_id=a.version_id AND x.instrument_token=b.instrument_token
                JOIN provider_instrument_mappings m ON m.provider='KITE'
                  AND m.provider_instrument_id=b.instrument_token::text AND m.mapping_version=b.mapping_version
                  AND m.canonical_instrument_id=b.canonical_instrument_id AND m.mapping_status<>'REVOKED'
                  AND m.validation_status='VALID'
                WHERE a.version_id=? AND b.instrument_token=? AND a.applied_at<=?
                  AND a.requested_at<=? AND (a.retired_at IS NULL OR a.retired_at>?)
                """, (r,n)->new Binding(r.getLong(1),r.getObject(2,UUID.class),r.getObject(3,UUID.class),
                r.getLong(4),r.getString(5),r.getString(6)),master,token,cut(known),
                cut(captured),cut(captured));
        return bindings.size()==1 ? Optional.of(bindings.getFirst()) : Optional.empty();
    }

    // A bucket without its own master is qualified only inside one activation.
    public Optional<String> interval(long token, Instant start, Instant end) {
        if (start==null || end==null || !start.isBefore(end)) return Optional.empty();
        var ids=db.query("""
                SELECT b.canonical_instrument_id FROM kite_master_activation a
                JOIN kite_activation_binding b USING(activation)
                JOIN provider_instrument_mappings m ON m.provider='KITE'
                  AND m.provider_instrument_id=b.instrument_token::text AND m.mapping_version=b.mapping_version
                  AND m.canonical_instrument_id=b.canonical_instrument_id AND m.mapping_status<>'REVOKED'
                  AND m.validation_status='VALID'
                WHERE b.instrument_token=? AND a.applied_at<=? AND (a.retired_at IS NULL OR a.retired_at>=?)
                """, (r,n)->r.getString(1),token,cut(start),end.equals(cut(end).toInstant())
                ? cut(end) : Timestamp.from(cut(end).toInstant().plusNanos(1_000)));
        return ids.size()==1?Optional.of(ids.getFirst()):Optional.empty();
    }

    public boolean matches(Activation activation,Map<String,String> identities) {
        if (identities.keySet().stream().filter(key->key.startsWith("kite:")).count()!=activation.entries()) return false;
        return Boolean.TRUE.equals(db.query("""
                SELECT instrument_token, canonical_instrument_id FROM kite_activation_binding WHERE activation=?
                """,rs->{
                    int seen=0;
                    while (rs.next()) {
                        if (!rs.getString(2).equals(identities.get("kite:"+rs.getLong(1)))) return false;
                        seen++;
                    }
                    return seen==activation.entries();
                },activation.id()));
    }

    public long syncVersion() {
        return db.queryForObject("SELECT coalesce(max(sync_version),0) FROM mapping_sync_log",Long.class);
    }

    KiteInstrumentMappingSyncService.SyncSummary reconcile(KiteInstrumentMappingSyncService listener) {
        var target=current().orElseThrow();
        if (target.ready) return null;
        try {
            var summary=tx.execute(status->{
                db.execute("SET LOCAL synchronous_commit=on");
                // All canonical writers use this same table lock order. There is no
                // master lock during registration, so a new activation can win.
                db.execute("LOCK TABLE provider_instrument_mappings IN SHARE ROW EXCLUSIVE MODE");
                var latest=current().orElseThrow();
                if (latest.id!=target.id || latest.mapped) return null;
                INSTALLING.set(true);
                try { return install(target,listener); }
                finally { INSTALLING.remove(); }
            });
            // Knowledge is recorded only after the mapping transaction committed.
            // An interruption in this window leaves the activation pending on restart.
            tx.executeWithoutResult(status->{
                db.execute("SET LOCAL synchronous_commit=on");
                db.update("""
                        UPDATE kite_master_activation SET applied_at=clock_timestamp(),last_failure=NULL
                        WHERE activation=? AND mapped_at IS NOT NULL AND applied_at IS NULL AND retired_at IS NULL
                        """,target.id);
            });
            return summary;
        } catch (RuntimeException failure) {
            db.update("""
                    UPDATE kite_master_activation SET failures=failures+1,last_failure=?
                    WHERE activation=? AND retired_at IS NULL AND applied_at IS NULL
                    """,failure.getClass().getSimpleName(),target.id);
            throw failure;
        }
    }

    private KiteInstrumentMappingSyncService.SyncSummary install(Activation target, KiteInstrumentMappingSyncService listener) {
        var instruments=masters.loadInstrumentsByVersion(target.master);
        var derivatives=masters.loadDerivativesByVersion(target.master);
        if (target.entries<=0 || instruments.size()!=target.entries ||
                masters.getActiveMasterVersion().filter(m->m.versionId().equals(target.master)
                        && m.derivativeCount()==derivatives.size()).isEmpty())
            throw new IllegalStateException("Incomplete master");
        // A different authority cannot silently be superseded by a roster import.
        if (db.queryForObject("""
                SELECT EXISTS(SELECT FROM provider_instrument_mappings m JOIN exchange_instruments x
                ON x.instrument_token::text=m.provider_instrument_id WHERE x.version_id=? AND m.provider='KITE'
                AND m.effective_to IS NULL AND m.mapping_source<>'INSTRUMENT_MASTER_SYNC')
                """,Boolean.class,target.master)) throw new IllegalStateException("Conflicting mapping source");
        var batch=listener.registerRoster(instruments,derivatives);
        var summary=batch.summary();
        if (batch.run()==null || summary.failed()!=0 || summary.invalid()!=0 || summary.registered()!=target.entries)
            throw new IllegalStateException("Incomplete mapping registration");
        // The snapshot, canonical row, live membership and effective contract spec
        // must agree for each individual token, including absent derivative fields.
        int count=db.update("""
                INSERT INTO kite_activation_binding(activation,instrument_token,canonical_instrument_id,mapping_version)
                SELECT ?, x.instrument_token,m.canonical_instrument_id,m.mapping_version
                FROM exchange_instruments x LEFT JOIN derivative_contracts d
                  ON d.version_id=x.version_id AND d.instrument_token=x.instrument_token
                JOIN provider_instrument_mappings m
                  ON m.provider='KITE' AND m.provider_instrument_id=x.instrument_token::text
                  AND m.effective_to IS NULL AND m.validation_status='VALID' AND m.mapping_status='ACTIVE'
                  AND m.exchange=x.exchange AND m.segment=x.segment
                JOIN canonical_instruments c ON c.canonical_instrument_id=m.canonical_instrument_id
                  AND c.trading_symbol=x.trading_symbol AND c.lot_size=x.lot_size AND c.tick_size=x.tick_size
                JOIN instrument_contract_spec_versions s ON s.provider=m.provider AND s.canonical_instrument_id=m.canonical_instrument_id
                  AND s.provider_instrument_id=m.provider_instrument_id AND s.effective_to IS NULL
                  AND s.lot_size=x.lot_size AND s.tick_size=x.tick_size AND s.trading_status='ACTIVE'
                JOIN provider_instrument_master_snapshots p ON p.run_id=? AND p.provider=m.provider
                  AND p.provider_instrument_id=m.provider_instrument_id AND p.instrument_class=c.instrument_class
                  AND p.underlying=c.underlying AND p.trading_symbol=c.trading_symbol
                  AND p.expiry_date IS NOT DISTINCT FROM c.expiry_date
                  AND p.strike_price IS NOT DISTINCT FROM c.strike_price
                  AND p.option_type IS NOT DISTINCT FROM c.option_type
                  AND p.exchange=x.exchange AND p.segment=x.segment AND p.tick_size=x.tick_size AND p.lot_size=x.lot_size
                WHERE x.version_id=? AND x.is_active AND c.exchange=x.exchange AND c.segment=x.segment
                  AND c.expiry_date IS NOT DISTINCT FROM d.expiry_date
                  AND c.strike_price IS NOT DISTINCT FROM d.strike_price
                  AND c.option_type IS NOT DISTINCT FROM d.option_type
                  AND (d.instrument_token IS NULL OR (c.underlying=d.underlying AND d.exchange=x.exchange
                       AND d.trading_symbol=x.trading_symbol AND d.tick_size=x.tick_size AND d.lot_size=x.lot_size))
                """,target.id,batch.run(),target.master);
        if (count!=target.entries) throw new IllegalStateException("Snapshot, mapping or spec disagreement: "+count);
        db.update("""
                WITH removed AS (
                    UPDATE provider_instrument_mappings m SET effective_to=clock_timestamp(),mapping_status='EXPIRED'
                    WHERE m.provider='KITE' AND m.effective_to IS NULL AND m.mapping_source='INSTRUMENT_MASTER_SYNC'
                    AND NOT EXISTS (SELECT FROM kite_activation_binding b WHERE b.activation=?
                                    AND b.instrument_token::text=m.provider_instrument_id)
                    RETURNING provider,provider_instrument_id)
                INSERT INTO mapping_sync_log(provider,provider_instrument_id,entry_status)
                SELECT provider,provider_instrument_id,'REVOKED' FROM removed
                """,target.id);
        if (db.update("""
                UPDATE kite_master_activation SET entries=?,run_id=?,mapped_at=clock_timestamp()
                WHERE activation=? AND retired_at IS NULL AND mapped_at IS NULL
                  AND EXISTS (SELECT FROM instrument_master_snapshot_runs WHERE run_id=? AND run_status='COMPLETED'
                              AND total_persisted=? AND total_parsed=?)
                """,count,batch.run(),target.id,batch.run(),count,count)!=1)
            throw new IllegalStateException("Superseded or incomplete roster");
        return summary;
    }

    @Override public Health health() {
        try {
            var a=current().orElseThrow();
            return (a.ready?Health.up():Health.down()).withDetail("activation",a.id)
                    .withDetail("entries",a.entries).withDetail("applied",a.ready).withDetail("failures",a.failures).build();
        } catch (RuntimeException unavailable) { return Health.down().withDetail("authority","UNKNOWN").build(); }
    }
}
