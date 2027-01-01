package com.marketdata.connectivity.ownership;

import com.marketdata.observability.metrics.PathTiming;
import com.marketdata.candle.reconstruction.CandleCoverageLedger.Reason;
import static com.marketdata.observability.metrics.PathTiming.Step.*;
import com.marketdata.config.application.ApplicationProperties;
import com.marketdata.subscription.selection.RestrictedLiveUniverse;
import org.springframework.beans.factory.annotation.Autowired;
import jakarta.annotation.PostConstruct;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.boot.sql.init.dependency.DependsOnDatabaseInitialization;
import org.springframework.context.event.ContextClosedEvent;
import org.springframework.context.event.EventListener;
import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.stereotype.Component;

import java.util.UUID;
import org.springframework.boot.actuate.health.Health;
import org.springframework.boot.actuate.health.HealthIndicator;
import org.springframework.jdbc.datasource.DataSourceTransactionManager;
import org.springframework.scheduling.annotation.Scheduled;
import org.springframework.transaction.TransactionDefinition;
import org.springframework.transaction.support.TransactionSynchronizationManager;
import org.springframework.transaction.support.TransactionTemplate;

/** Process admission for the one live gateway sharing this database. */
@Component
@DependsOnDatabaseInitialization
public class LiveGatewayOwnership implements HealthIndicator {

    public enum Role { GATEWAY, HISTORICAL, STANDBY }

    private static final Logger log = LoggerFactory.getLogger(LiveGatewayOwnership.class);
    private final JdbcTemplate jdbc;
    private QuoteOrder quoteOrder = new QuoteOrder(4096);

    @Autowired
    void configureQuoteOrder(@Value("${marketdata.quote.max-outstanding:4096}") int capacity) {
        quoteOrder = new QuoteOrder(capacity);
    }

    public QuoteOrder quoteOrder() { return quoteOrder; }
    private final Role role;
    private final boolean otherLiveIngressEnabled;
    private final boolean restrictedLive;
    private final boolean incompatibleWithCompanion;
    @Autowired(required=false)
    private com.marketdata.dhan.RestrictedDhanGrant companion;
    public com.marketdata.dhan.RestrictedDhanGrant companion() { return companion; }
    private final UUID ownerId = UUID.randomUUID();

    LiveGatewayOwnership(JdbcTemplate jdbc, Role role, ApplicationProperties properties, boolean sidecarEnabled) {
        this(jdbc, role, properties, sidecarEnabled, null);
    }

    @Autowired
    public LiveGatewayOwnership(JdbcTemplate jdbc, @Value("${marketdata.live.role:GATEWAY}") Role role,
                                ApplicationProperties properties,
                                @Value("${marketdata.rust-sidecar.enabled:false}") boolean sidecarEnabled,
                                RestrictedLiveUniverse restrictedUniverse) {
        this.jdbc = jdbc;
        this.role = role;
        restrictedLive = restrictedUniverse != null && restrictedUniverse.enabled();
        var provider = properties.provider();
        incompatibleWithCompanion=sidecarEnabled
                || provider.angelOne()!=null && provider.angelOne().liveFeedEnabled();
        otherLiveIngressEnabled = sidecarEnabled
                || provider.dhan() != null && provider.dhan().liveFeedEnabled()
                || provider.angelOne() != null && provider.angelOne().liveFeedEnabled();
    }

    public enum State { INITIALIZING, HISTORICAL, STANDBY, ACTIVE, UNCERTAIN, FENCED, BLOCKED, STOPPED }

    @Value("${marketdata.live.authority-budget-ms:30000}")
    private long budgetMillis = 30000;
    @Value("${marketdata.live.authority-check-ms:5000}")
    private long checkMillis = 5000;
    @Value("${marketdata.live.coordination-timeout-seconds:3}")
    private int timeoutSeconds = 3;

    private volatile State state = State.INITIALIZING;
    private volatile boolean fenced;
    private volatile long generation;
    private volatile long checkedAt;
    private volatile long lastConfirmedMillis;
    private volatile long predecessorObligations;
    // Sticky for this execution. Admission and connection liveness cannot certify coverage.
    private volatile boolean localGap;
    private volatile boolean dhanTransportGap;
    // Low cardinality. Persist once per cause and execution at the existing SQL barrier.
    private final java.util.Set<Reason> interruptions = java.util.concurrent.ConcurrentHashMap.newKeySet();
    public void coverageLost() { coverageLost(Reason.APPLICATION_INTERRUPTED); }

    public void coverageLost(Reason reason) {
        if (reason == Reason.LOCAL_INVENTORY) throw new IllegalArgumentException("Not a gap");
        localGap = true;
        interruptions.add(reason);
    }

    /** Preserve the coarse execution-level gap even on pre-V60 deployments.
     * Scope only the additional evidence of a known Dhan transport interruption.
     * SQL failures, unknown ownership and other shared failures remain unscoped. */
    public void dhanTransportInterrupted() {
        localGap = true;
        dhanTransportGap = true;
    }

    private void persistInterruptions() {
        if (interruptions.isEmpty() && !dhanTransportGap) return;
        // V54 remains the coarse witness during upgrade or a failed write.
        if (!Boolean.TRUE.equals(jdbc.queryForObject(
                "SELECT to_regclass('candle_coverage_evidence') IS NOT NULL", Boolean.class))) return;
        if (dhanTransportGap) {
            var id = UUID.nameUUIDFromBytes((ownerId + "/DHAN/TRANSPORT_INTERRUPTED")
                    .getBytes(java.nio.charset.StandardCharsets.UTF_8));
            jdbc.update("""
                    INSERT INTO candle_coverage_evidence(evidence_id,reason,gateway_owner,provider)
                    VALUES (?, 'TRANSPORT_INTERRUPTED', ?, 'DHAN') ON CONFLICT(evidence_id) DO NOTHING
                    """, id, ownerId);
        }
        for (Reason reason : interruptions) {
            var id = UUID.nameUUIDFromBytes((ownerId + "/" + reason).getBytes(java.nio.charset.StandardCharsets.UTF_8));
            jdbc.update("""
                    INSERT INTO candle_coverage_evidence(evidence_id,reason,gateway_owner)
                    VALUES (?,?,?) ON CONFLICT(evidence_id) DO NOTHING
                    """, id, reason.name(), ownerId);
        }
    }
    private final java.util.concurrent.atomic.LongAdder failures = new java.util.concurrent.atomic.LongAdder();
    private final java.util.concurrent.atomic.LongAdder rejections = new java.util.concurrent.atomic.LongAdder();

    public record Custody(int pending, int unconfirmed, int quarantined, boolean gap) {}
    private volatile java.util.function.Supplier<Custody> local;

    public void observeCustody(java.util.function.Supplier<Custody> source) {
        local = java.util.Objects.requireNonNull(source);
    }

    private TransactionTemplate transaction() {
        var tx = new TransactionTemplate(new DataSourceTransactionManager(
                java.util.Objects.requireNonNull(jdbc.getDataSource())));
        tx.setPropagationBehavior(TransactionDefinition.PROPAGATION_REQUIRES_NEW);
        tx.setIsolationLevel(TransactionDefinition.ISOLATION_READ_COMMITTED);
        tx.setTimeout(timeoutSeconds);
        return tx;
    }

    @PostConstruct
    public synchronized void initialize() {
        if (state != State.INITIALIZING) throw new IllegalStateException("Gateway already initialized");
        if (restrictedLive && otherLiveIngressEnabled
                && (incompatibleWithCompanion || companion==null || !companion.approved())) {
            throw new IllegalStateException("Restricted live scope cannot admit independently configured feeds");
        }
        if (role != Role.GATEWAY) {
            if (otherLiveIngressEnabled) {
                throw new IllegalStateException("Non-gateway role requires live provider and sidecar inputs to be disabled");
            }
            state = role == Role.HISTORICAL ? State.HISTORICAL : State.STANDBY;
            return;
        }
        state = State.BLOCKED;
        if (checkMillis <= 0 || timeoutSeconds <= 0 || budgetMillis > Long.MAX_VALUE / 1_000_000
                || budgetMillis - timeoutSeconds * 1000L <= checkMillis || budgetMillis <= 0) {
            throw new IllegalStateException("Invalid gateway coordination budget");
        }
        long start = System.nanoTime();
        generation = transaction().execute(status -> {
            jdbc.execute("SET LOCAL synchronous_commit = on");
            Long high = jdbc.queryForObject(
                    "SELECT high_water FROM gateway_generation WHERE singleton FOR UPDATE", Long.class);
            if (Boolean.TRUE.equals(jdbc.queryForObject("""
                    SELECT EXISTS(SELECT FROM gateway_execution WHERE fenced_at IS NULL)
                        OR EXISTS(SELECT FROM live_gateway_ownership)
                    """, Boolean.class))) {
                throw new IllegalStateException("A live gateway claim already exists. Follow the fenced replacement runbook.");
            }
            long next = Math.incrementExact(high);
            if (jdbc.update("""
                    UPDATE gateway_generation SET high_water = ? WHERE singleton AND high_water =
                    (SELECT coalesce(max(generation),0) FROM gateway_execution)
                    """, next) != 1) throw new IllegalStateException("Gateway generation history mismatch");
            jdbc.update("INSERT INTO gateway_execution(generation, owner_id) VALUES (?,?)", next, ownerId);
            jdbc.update("INSERT INTO live_gateway_ownership(singleton, owner_id, generation) VALUES (true,?,?)",
                    ownerId, next);
            predecessorObligations = unresolved(next);
            return next;
        });
        checkedAt = start;
        lastConfirmedMillis = System.currentTimeMillis();
        state = State.ACTIVE;
        requireLiveWork();
        log.info("Live gateway claimed generation {}", generation);
    }

    private long unresolved(long current) {
        return jdbc.queryForObject("""
                SELECT count(*) FROM gateway_execution WHERE generation < ? AND disposition_receipt IS NULL
                """, Long.class, current);
    }

    public UUID executionId() { return ownerId; }

    public long generation() { return generation; }

    private long remainingNanos() {
        return budgetMillis * 1_000_000L - (System.nanoTime() - checkedAt);
    }

    public boolean acceptsLiveWork() {
        return state == State.ACTIVE && !fenced && remainingNanos() > 0;
    }

    public void requireLiveWork() {
        if (!acceptsLiveWork()) {
            rejections.increment();
            throw new IllegalStateException("This process does not own the live gateway");
        }
    }

    private boolean lockRegistration() {
        try (var interval = PathTiming.start(REGISTRATION, generation)) {
            return Boolean.TRUE.equals(jdbc.query("""
                    SELECT 1 FROM live_gateway_ownership c
                    JOIN gateway_execution e USING (generation, owner_id)
                    JOIN gateway_generation g ON g.high_water = c.generation
                    WHERE c.singleton AND c.owner_id = ? AND c.generation = ? AND e.fenced_at IS NULL
                    FOR SHARE OF c, g
                    """, rs -> { return rs.next(); }, ownerId, generation));
        }
    }

    /** Use the very same datasource and transaction as the authoritative write. */
    public void lockCurrentOwner() {
        requireLiveWork();
        if (!TransactionSynchronizationManager.isActualTransactionActive()
                || !TransactionSynchronizationManager.hasResource(jdbc.getDataSource())) {
            throw new IllegalStateException("Gateway mutation requires an enclosing JDBC transaction");
        }
        if (!lockRegistration()) {
            fenced = true;
            state = State.FENCED;
            rejections.increment();
            throw new IllegalStateException("Gateway generation fenced");
        }
        requireLiveWork();
    }

    /** The live batch and its pin must commit or roll back together. */
    public int persist(java.util.function.IntSupplier batch) {
        return transaction().execute(status -> {
            try (var interval = PathTiming.start(TICK_PIN, generation)) {
                lockCurrentOwner();
            }
            return batch.getAsInt();
        });
    }

    /**
     * A quote becomes eligible only on commit of its matching receipt. Keep the
     * registration shared lock across submission. The destination also compares
     * revisions because a disconnected SQL session cannot cancel an issued command.
     */
    public <T> T withQuotePin(java.util.function.Function<JdbcTemplate,T> action) {
        requireLiveWork();
        T value=transaction().execute(status -> {
            lockCurrentOwner();
            T result=action.apply(jdbc);
            lockCurrentOwner();
            return result;
        });
        requireLiveWork();
        return value;
    }

    /** Applies a batch barrier to IPC. Remote completion still requires external fencing at handover. */
    public void checkBatch() {
        try (var interval = PathTiming.start(BATCH_CHECK, generation)) {
            transaction().executeWithoutResult(status -> lockCurrentOwner());
        } catch (org.springframework.dao.DataAccessException | org.springframework.transaction.TransactionException unavailable) {
            failures.increment();
            synchronized (this) {
                if (state == State.ACTIVE) state = State.UNCERTAIN;
            }
            throw unavailable;
        }
    }

    @Scheduled(fixedDelayString = "${marketdata.live.authority-check-ms:5000}")
    public synchronized void checkRegistration() {
        if (state != State.ACTIVE && state != State.UNCERTAIN) return;
        long start = System.nanoTime();
        try (var interval = PathTiming.start(CONFIRM, generation)) {
            boolean current = Boolean.TRUE.equals(transaction().execute(status -> {
                if (!lockRegistration()) return false;
                var source = local;
                var sample = source == null ? null : source.get();
                if (sample != null && sample.gap()) coverageLost();
                if (sample != null && sample.quarantined() > 0) coverageLost(Reason.QUARANTINED);
                Boolean coverage=localGap ? Boolean.TRUE : sample==null ? null : Boolean.FALSE;
                if (jdbc.update("""
                        UPDATE gateway_execution SET last_observed_at=clock_timestamp(),
                            local_pending=?, unconfirmed=?, quarantined=?, local_gap=CASE WHEN local_gap THEN true ELSE ? END
                        WHERE owner_id=? AND generation=? AND fenced_at IS NULL
                        """, sample == null ? null : sample.pending(), sample == null ? null : sample.unconfirmed(),
                        sample == null ? null : sample.quarantined(), coverage,
                        ownerId, generation) != 1) return false;
                persistInterruptions();
                predecessorObligations = unresolved(generation);
                return true;
            }));
            if (!current || fenced) {
                fenced = true;
                state = State.FENCED;
                return;
            }
            checkedAt = start;
            lastConfirmedMillis = System.currentTimeMillis();
            state = remainingNanos() > 0 ? State.ACTIVE : State.UNCERTAIN;
        } catch (RuntimeException unavailable) {
            failures.increment();
            state = State.UNCERTAIN;
        }
    }

    @Override public Health health() {
        boolean valid = acceptsLiveWork();
        var status = valid || state == State.HISTORICAL || state == State.STANDBY ? Health.up() : Health.down();
        return status.withDetail("quoteOutcomes", quoteOrder.outcomes())
                .withDetail("quotePending", quoteOrder.outstanding())
                .withDetail("quoteUncertain", quoteOrder.uncertain())
                .withDetail("quoteFailures", quoteOrder.failures()).withDetail("quoteStopped", quoteOrder.stopped())
                .withDetail("role", role).withDetail("generation", generation)
                .withDetail("state", !valid && state == State.ACTIVE ? State.UNCERTAIN : state)
                .withDetail("localAdmission", valid).withDetail("automaticTakeover", false)
                .withDetail("authorityRemainingMs", valid ? Math.max(0, remainingNanos() / 1_000_000) : 0)
                .withDetail("coordinationErrors", failures.sum()).withDetail("rejected", rejections.sum())
                .withDetail("unresolvedPredecessors", predecessorObligations)
                .withDetail("marketCoverage", localGap || predecessorObligations>0 ? "UNRESOLVED" : "UNKNOWN")
                .withDetail("unrecordedQuoteFailures", quoteOrder.outcomes().getOrDefault(QuoteOrder.Outcome.UNRECORDED,0L))
                .withDetail("lastConfirmedMillis", lastConfirmedMillis == 0 ? "UNKNOWN" : lastConfirmedMillis)
                .withDetail("bssSession", "UNKNOWN").withDetail("acquisitionPermission", valid ? "REQUIRES_PROVIDER_AUTHORITY" : "DENIED")
                .withDetail("brokerClosure", "UNKNOWN").withDetail("marketFreshness", "UNKNOWN").build();
    }

    @EventListener(ContextClosedEvent.class)
    synchronized void stopAdmitting() {
        state = State.STOPPED;
        quoteOrder.close();
        // A context close cannot certify socket, producer or sidecar termination.
    }
}
