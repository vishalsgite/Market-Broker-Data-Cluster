package com.marketdata.rustsidecar.lifecycle;

import com.fasterxml.jackson.databind.ObjectMapper;
import com.marketdata.rustsidecar.client.RustSidecarClient;
import com.marketdata.rustsidecar.config.RustSidecarProperties;
import com.marketdata.rustsidecar.protocol.ControlMessage;
import com.marketdata.rustsidecar.protocol.SidecarMessage;
import jakarta.annotation.PostConstruct;
import jakarta.annotation.PreDestroy;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.boot.context.properties.EnableConfigurationProperties;
import org.springframework.context.ApplicationEventPublisher;
import org.springframework.context.annotation.Conditional;
import org.springframework.stereotype.Component;

import java.io.IOException;
import java.time.Duration;
import java.time.Instant;
import java.util.List;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicReference;

/**
 * Manages the full lifecycle of the Rust data-plane sidecar process: startup,
 * version handshake, crash detection, bounded-retry restart, and graceful shutdown.
 *
 * <p>Implements mandate Section 7.3/4.4: "Rust process failure must not silently
 * stop all Service 1 functionality" — this manager never throws out of its
 * monitoring thread; a crashed or unreachable sidecar simply means
 * {@link #currentState()} reports {@link State#DEGRADED} while the rest of the JVM
 * (ingestion, WebSocket, persistence, Kafka from Java) keeps running unaffected.</p>
 *
 * <p>Disabled by default via {@code marketdata.rust-sidecar.enabled=false}; when
 * disabled this component does nothing (no process is spawned, no port is bound).</p>
 */
@Component
@Conditional(RustSidecarEnabledCondition.class)
@org.springframework.context.annotation.DependsOn("liveGatewayOwnership")
@EnableConfigurationProperties(RustSidecarProperties.class)
public class RustSidecarLifecycleManager {

    private static final Logger log = LoggerFactory.getLogger(RustSidecarLifecycleManager.class);

    public enum State { STOPPED, STARTING, HEALTHY, DEGRADED, SHUTTING_DOWN }

    private final RustSidecarProperties properties;
    private final ObjectMapper mapper = new ObjectMapper();
    private final AtomicReference<State> state = new AtomicReference<>(State.STOPPED);
    private final AtomicReference<Process> process = new AtomicReference<>();
    private final AtomicReference<RustSidecarClient> client = new AtomicReference<>();
    private final AtomicInteger restartAttempts = new AtomicInteger(0);
    private volatile Thread supervisorThread;
    private volatile boolean shuttingDown = false;
    private final AtomicReference<SidecarMessage.Heartbeat> lastHeartbeat = new AtomicReference<>();
    private volatile Instant lastHeartbeatAt;
    private final Object heartbeatMonitorLock = new Object();
    private final ApplicationEventPublisher eventPublisher;
    /**
     * C3 (mapping-sync-after-restart mandate): the process can be reported
     * {@link State#HEALTHY} (transport/handshake OK) while the Rust-side in-memory
     * instrument mapping table is still empty/stale from a prior restart. This flag
     * is cleared on every transition away from HEALTHY and is only set back to
     * {@code true} once {@code RustMappingSyncService} confirms a full mapping
     * snapshot has been pushed and acknowledged for the new process instance. Raw
     * frame forwarding must not be considered "ready for production frames" until
     * both are true (mandate: "Do not declare the sidecar ready for production
     * events until required mapping synchronization succeeds").
     */
    private final AtomicBoolean mappingSynced = new AtomicBoolean(false);
    private final Object mappingLock = new Object();
    private volatile long incarnation;
    private volatile long appliedVersion;
    private volatile long appliedActivation;
    @org.springframework.beans.factory.annotation.Autowired
    private com.marketdata.instrument.kite.KiteMappingAuthority authority;

    public long incarnation() { return incarnation; }

    public void invalidateMapping() { mappingSynced.set(false); }

    public com.marketdata.rustsidecar.nativefeed.NativeSettings pinnedRoster() { return shadow; }

    public boolean confirmMapping(long process,long activation,long version) {
        synchronized (mappingLock) {
            if (process!=incarnation || state.get()!=State.HEALTHY || client.get()==null) return false;
            appliedVersion=version;
            appliedActivation=activation;
            mappingSynced.set(true);
            return true;
        }
    }

    public RustSidecarLifecycleManager(RustSidecarProperties properties, ApplicationEventPublisher eventPublisher) {
        this.properties = properties;
        this.eventPublisher = eventPublisher;
    }

    @PostConstruct
    public void start() {
        logDownstreamConsumerGapWarning();
        state.set(State.STARTING);
        supervisorThread = new Thread(this::supervisorLoop, "rust-sidecar-supervisor");
        supervisorThread.setDaemon(true);
        supervisorThread.start();
    }

    private com.marketdata.rustsidecar.nativefeed.NativeSettings shadow;

    @org.springframework.beans.factory.annotation.Autowired(required=false)
    public void configureShadow(com.marketdata.rustsidecar.nativefeed.NativeSettings settings) {
        if (settings!=null) {
            mapper.writerFor(ControlMessage.ObserveGroup.class);
            mapper.writerFor(ControlMessage.Observe.class);
            mapper.writerFor(com.marketdata.rustsidecar.nativefeed.NativeWire.Frame.class);
            mapper.readerFor(SidecarMessage.ObservedGroup.class);
            mapper.readerFor(SidecarMessage.Observed.class);
        }
        this.shadow = settings;
    }

    private void logDownstreamConsumerGapWarning() {
        log.warn("Native shadow enabled={} Separate evidence only. No native live authority.", shadow != null);
    }

    public List<SidecarMessage.Observed> observeGroup(
            List<com.marketdata.rustsidecar.nativefeed.NativeWire.Frame> frames)
            throws IOException, InterruptedException {
        if (frames.size()==1) return List.of(observe(frames.getFirst()));
        if (frames.isEmpty() || frames.size()>64) throw new IOException("Invalid group size");
        var c=client.get();
        if (c==null || !isReadyForProductionFrames()) throw new IOException("Sidecar not synchronized");
        String id=RustSidecarClient.newRequestId();
        var reply=c.sendAndAwait(id,new ControlMessage.ObserveGroup(id,frames),properties.connectTimeout());
        if (reply instanceof SidecarMessage.ObservedGroup group && id.equals(group.requestId())
                && group.frames().size()==frames.size())
            return group.frames().stream().map(items -> new SidecarMessage.Observed(id,items,
                    group.nativeMicros(),group.completedMicros())).toList();
        // The native group limit is checked before any submission. Single Observe
        // uses the same bound evidence contract and retains all packet checks.
        if (reply instanceof SidecarMessage.Error error && "GROUP_LIMIT".equals(error.message())) {
            var results=new java.util.ArrayList<SidecarMessage.Observed>();
            for (var frame:frames) results.add(observe(frame));
            return results;
        }
        throw new IOException("Native group unconfirmed");
    }

    public SidecarMessage.Observed observe(com.marketdata.rustsidecar.nativefeed.NativeWire.Frame frame)
            throws IOException, InterruptedException {
        RustSidecarClient c = client.get();
        if (c == null || !isReadyForProductionFrames()) throw new IOException("Sidecar not synchronized");
        String id = RustSidecarClient.newRequestId();
        var response = c.sendAndAwait(id, new ControlMessage.Observe(id,frame.capture(),frame.payload()),
                properties.connectTimeout());
        if (response instanceof SidecarMessage.Observed observed) return observed;
        if (response instanceof SidecarMessage.Error error &&
                java.util.Set.of("COUNT","TRUNCATED_HEADER","LENGTH","EMPTY","CAPACITY").contains(error.message()))
            throw new com.marketdata.rustsidecar.nativefeed.NativeSpool.MalformedFrame();
        throw new IOException("Sidecar refused native capture");
    }

    @PreDestroy
    public void stop() {
        shuttingDown = true;
        state.set(State.SHUTTING_DOWN);
        mappingSynced.set(false);
        RustSidecarClient c = client.get();
        if (c != null && c.isConnected()) {
            try {
                c.send(new ControlMessage.Shutdown());
            } catch (IOException e) {
                log.warn("rust-sidecar: failed to send graceful Shutdown, forcing process termination: {}", e.getClass().getSimpleName());
            }
        }
        Process p = process.get();
        if (p != null) {
            try {
                if (!p.onExit().toCompletableFuture().isDone()) {
                    p.onExit().toCompletableFuture().get(5, TimeUnit.SECONDS);
                }
            } catch (Exception timeoutOrError) {
                log.warn("rust-sidecar: process did not exit gracefully in time, destroying forcibly");
                p.destroyForcibly();
            }
        }
        if (c != null) {
            c.close();
        }
        if (supervisorThread != null) {
            supervisorThread.interrupt();
        }
        state.set(State.STOPPED);
    }

    public State currentState() {
        return state.get();
    }

    /**
     * @return {@code true} only when the sidecar process is {@link State#HEALTHY}
     * AND the Rust-side instrument mapping table has been confirmed synchronized
     * for this process instance (C3 mandate). Callers that would route live raw
     * frames to the sidecar (e.g. {@code RustFrameForwardingBridge}) must use this
     * instead of a raw {@code currentState() == HEALTHY} check, otherwise frames
     * decoded immediately after a sidecar restart could be mapped against an empty
     * or stale in-memory mapping table.
     */
    public boolean isReadyForProductionFrames() {
        long process=incarnation;
        if (state.get()!=State.HEALTHY || !mappingSynced.get()) return false;
        try {
            if (authority!=null && (authority.syncVersion()!=appliedVersion
                    || authority.current().filter(a->a.ready() && a.id()==appliedActivation).isEmpty())) return false;
            return process==incarnation && mappingSynced.get() && state.get()==State.HEALTHY;
        } catch (org.springframework.dao.DataAccessException unavailable) {
            return false;
        }
    }

    /**
     * Invoked by {@code RustMappingSyncService} once a full mapping snapshot has
     * been pushed to and acknowledged by the current sidecar process instance.
     */
    public void markMappingSynced() {
        if (authority!=null) throw new IllegalStateException("Managed sidecar requires verified acknowledgement");
        mappingSynced.set(true);
    }

    /** Public for test visibility only (crash-recovery integration test); not part of the production API surface. */
    public Process currentProcessForTesting() {
        return process.get();
    }

    public SidecarMessage.Heartbeat lastHeartbeat() {
        return lastHeartbeat.get();
    }

    public Instant lastHeartbeatAt() {
        return lastHeartbeatAt;
    }

    /**
     * TEST/BENCHMARK ONLY: sends a GenerateSyntheticLoad command and waits for the
     * result. Must never be invoked from production ingestion code — see
     * {@code ControlMessage.GenerateSyntheticLoad}'s javadoc. Returns empty/degraded
     * result (never throws to the caller as a fatal error) if the sidecar is not
     * currently connected - callers must check {@link #currentState()} first for the
     * authoritative health signal.
     */
    public SidecarMessage.BatchResult requestSyntheticLoad(int count) throws IOException, InterruptedException {
        RustSidecarClient c = client.get();
        if (c == null || !c.isConnected()) {
            throw new IOException("rust sidecar not connected (state=" + state.get() + ")");
        }
        String requestId = RustSidecarClient.newRequestId();
        SidecarMessage response = c.sendAndAwait(requestId,
                new ControlMessage.GenerateSyntheticLoad(requestId, count, properties.kafkaBrokers(), properties.defaultTopic()),
                properties.connectTimeout());
        return requireBatchResult(response);
    }

    /**
     * Production data path (mandate Section 9.2): forwards raw, provider-originated
     * frame bytes — captured verbatim by the Java provider adapter that owns the
     * live WebSocket connection — to the Rust sidecar for decode/validate/dedup/
     * publish. Rust never originates market data; Java is the sole owner of the
     * live provider connection and control-plane responsibilities (mandate Section
     * 9.3). Wired into the live Kite WebSocket receive path via
     * {@code com.marketdata.connectivity.rust.RustFrameForwardingBridge} (Phase 2);
     * see {@code docs/S1_PHASE_2_KITE_LIVE_PIPELINE.md}.
     *
     * <p>Each call is independently correlated by a fresh {@code requestId}
     * (mandate Section 3), so overlapping calls from multiple ingestion threads are
     * safe to issue concurrently without risk of one call's response being consumed
     * by another's waiter or by the ambient heartbeat stream.</p>
     */
    /**
     * @param provider wire-level provider id for every frame in {@code rawFrames}
     *                 (e.g. {@code "kite"}, {@code "dhan"}) — Phase 5 mandate: the
     *                 Rust sidecar dispatches to the matching decoder crate and tags
     *                 every resulting {@code CanonicalEvent} with this id. Callers
     *                 must group frames by provider before invoking this method; one
     *                 call always carries exactly one provider's frames.
     */
    public SidecarMessage.BatchResult forwardRawFrames(List<byte[]> rawFrames, String provider) throws IOException, InterruptedException {
        RustSidecarClient c = client.get();
        if (c == null || !c.isConnected()) {
            throw new IOException("rust sidecar not connected (state=" + state.get() + ")");
        }
        List<String> encoded = rawFrames.stream()
                .map(java.util.Base64.getEncoder()::encodeToString)
                .toList();
        String requestId = RustSidecarClient.newRequestId();
        SidecarMessage response = c.sendAndAwait(requestId,
                new ControlMessage.ProcessRawFrames(requestId, provider, encoded, properties.kafkaBrokers(), properties.defaultTopic()),
                properties.connectTimeout());
        return requireBatchResult(response);
    }

    private SidecarMessage.BatchResult requireBatchResult(SidecarMessage response) throws IOException {
        if (response instanceof SidecarMessage.BatchResult batchResult) {
            return batchResult;
        }
        if (response instanceof SidecarMessage.Overloaded overloaded) {
            throw new IOException("rust sidecar rejected request as overloaded: " + overloaded.reason());
        }
        throw new IOException("rust sidecar sent unexpected response: " + response.getClass().getSimpleName());
    }

    /**
     * Pushes a full mapping-table replacement (mandate Section 4: "Initial full
     * mapping snapshot", "Atomic snapshot replacement") and waits for the
     * sidecar's acknowledgement. This is always safe to apply regardless of the
     * sidecar's current version — it is the initial-load and recovery path, and
     * the fallback a caller should use after a {@code pushMappingDelta} is
     * rejected for a version mismatch.
     */
    public SidecarMessage.MappingSnapshotAck pushMappingSnapshot(long snapshotVersion, List<ControlMessage.MappingEntry> entries) throws IOException, InterruptedException {
        RustSidecarClient c = client.get();
        if (c == null || !c.isConnected()) {
            throw new IOException("rust sidecar not connected (state=" + state.get() + ")");
        }
        String requestId = RustSidecarClient.newRequestId();
        SidecarMessage response = c.sendAndAwait(requestId,
                new ControlMessage.MappingSnapshot(requestId, snapshotVersion, entries),
                properties.connectTimeout());
        if (response instanceof SidecarMessage.MappingSnapshotAck ack) {
            return ack;
        }
        throw new IOException("rust sidecar sent unexpected response to MappingSnapshot: " + response.getClass().getSimpleName());
    }

    /**
     * Pushes an incremental mapping update (mandate Section 4: "Incremental
     * mapping updates") that only applies if the sidecar's mapper is currently at
     * exactly {@code baseVersion}. Returns either a {@code MappingDeltaAck} (applied)
     * or a {@code MappingDeltaRejected} (version mismatch — the sidecar's mapper
     * did not move) — callers must check which was returned and, on rejection,
     * fall back to {@link #pushMappingSnapshot} built from the rejected
     * response's {@code currentVersion} onward (mandate Section 4: "Failed
     * synchronization retry").
     */
    public SidecarMessage pushMappingDelta(long baseVersion, long newVersion, List<ControlMessage.MappingEntry> entries) throws IOException, InterruptedException {
        RustSidecarClient c = client.get();
        if (c == null || !c.isConnected()) {
            throw new IOException("rust sidecar not connected (state=" + state.get() + ")");
        }
        String requestId = RustSidecarClient.newRequestId();
        return c.sendAndAwait(requestId,
                new ControlMessage.MappingDelta(requestId, baseVersion, newVersion, entries),
                properties.connectTimeout());
    }

    private void supervisorLoop() {
        while (!shuttingDown) {
            try {
                runOneSidecarLifecycle();
            } catch (InterruptedException ie) {
                Thread.currentThread().interrupt();
                return;
            } catch (Exception e) {
                log.warn("rust-sidecar: lifecycle attempt failed: {}", e.getClass().getSimpleName());
            }
            if (shuttingDown) {
                return;
            }
            state.set(State.DEGRADED);
            mappingSynced.set(false);
            int attempt = restartAttempts.incrementAndGet();
            if (properties.maxRestartAttempts() > 0 && attempt > properties.maxRestartAttempts()) {
                log.error("rust-sidecar: exceeded max restart attempts ({}), giving up - Service 1 continues in degraded mode without the Rust data plane", properties.maxRestartAttempts());
                return;
            }
            long backoffMs = Math.min(
                    properties.restartBackoffInitial().toMillis() * (1L << Math.min(10, attempt - 1)),
                    properties.restartBackoffMax().toMillis());
            log.info("rust-sidecar: restarting in {} ms (attempt {})", backoffMs, attempt);
            try {
                Thread.sleep(backoffMs);
            } catch (InterruptedException ie) {
                Thread.currentThread().interrupt();
                return;
            }
        }
    }

    /**
     * Resolves the configured binary path, transparently trying a {@code .exe} suffix
     * on Windows when the extensionless path does not exist — the same configuration
     * value works unchanged for the Linux container image (no extension) and local
     * Windows development (`cargo build` produces `rust-sidecar.exe`).
     */
    private String resolveBinaryPath() {
        java.io.File asConfigured = new java.io.File(properties.binaryPath());
        if (asConfigured.isFile()) {
            return properties.binaryPath();
        }
        java.io.File withExeSuffix = new java.io.File(properties.binaryPath() + ".exe");
        if (withExeSuffix.isFile()) {
            return withExeSuffix.getPath();
        }
        return properties.binaryPath();
    }

    private void runOneSidecarLifecycle() throws IOException, InterruptedException {
        String bindAddr = properties.bindHost() + ":" + properties.bindPort();
        String binaryPath = resolveBinaryPath();
        log.info("Launching local Rust sidecar");
        ProcessBuilder pb = new ProcessBuilder(binaryPath, bindAddr);
        // Only the launching process chooses a Kafka destination for v3.
        pb.environment().keySet().removeIf(k -> k.startsWith("MBDC_SHADOW_"));
        if (shadow != null) {
            pb.environment().put("MBDC_SHADOW_BROKERS", properties.kafkaBrokers());
            pb.environment().put("MBDC_SHADOW_TOPIC", shadow.topic());
            pb.environment().put("MBDC_SHADOW_ACK_MS", Integer.toString(shadow.ackMillis()));
        }
        pb.redirectErrorStream(true);
        java.io.File logDir = new java.io.File("target/rust-sidecar-logs");
        logDir.mkdirs();
        java.io.File logFile = new java.io.File(logDir, "rust-sidecar-" + System.currentTimeMillis() + ".log");
        pb.redirectOutput(ProcessBuilder.Redirect.appendTo(logFile));
        Process p = pb.start();
        process.set(p);

        // Give the process a moment to bind its listener before connecting.
        CountDownLatch startupGrace = new CountDownLatch(1);
        startupGrace.await(500, TimeUnit.MILLISECONDS);

        if (!p.isAlive()) {
            throw new IOException("rust sidecar process exited immediately (exit code " + p.exitValue() + ")");
        }

        try (RustSidecarClient c = RustSidecarClient.connect(
                properties.bindHost(), properties.bindPort(), properties.connectTimeout(), mapper,
                this::onMessage, this::onAmbientHeartbeat)) {
            synchronized (mappingLock) {
                incarnation++;
                mappingSynced.set(false);
                client.set(c);
            }
            SidecarMessage ack = c.sendHandshakeAndAwait(
                    new ControlMessage.Handshake(ControlMessage.PROTOCOL_VERSION, "market-data-service-java-control-plane"),
                    properties.connectTimeout());
            if (ack instanceof SidecarMessage.HandshakeRejected rejected) {
                throw new IOException("rust sidecar rejected handshake: " + "incompatible");
            }
            if (!(ack instanceof SidecarMessage.HandshakeAck handshakeAck)) {
                throw new IOException("rust sidecar sent unexpected first message: " + ack);
            }
            if (handshakeAck.protocolVersion() != ControlMessage.PROTOCOL_VERSION)
                throw new IOException("Incompatible IPC version");
            log.info("rust-sidecar: handshake OK, pid={}, protocol_version={}", handshakeAck.pid(), handshakeAck.protocolVersion());
            restartAttempts.set(0);
            mappingSynced.set(false);
            state.set(State.HEALTHY);
            lastHeartbeatAt = Instant.now();
            // C3 mandate: a newly (re)started sidecar process has an empty/stale
            // in-memory mapping table until RustMappingSyncService pushes a full
            // snapshot. Notify it here so that happens on every transition to
            // HEALTHY, not only on the MappingChangedEvent path (which does not
            // fire for an unchanged database on a plain process restart).
            eventPublisher.publishEvent(new RustSidecarHealthyEvent(this));

            // Monitor loop: block until an ambient heartbeat arrives via the dedicated
            // health-monitoring callback (never the request/response dispatcher - see
            // RustSidecarClient's class javadoc), or the process dies, or the heartbeat
            // channel goes silent beyond the configured timeout, in which case we fall
            // through and let the supervisor restart it. This no longer competes with
            // any concurrently outstanding forwardRawFrames/pushMappingSnapshot/etc.
            // call for messages on a shared inbox (the Phase 1/2 confirmed defect).
            while (!shuttingDown && p.isAlive()) {
                Instant deadline = (lastHeartbeatAt == null ? Instant.now() : lastHeartbeatAt).plus(properties.heartbeatTimeout());
                long waitMs = Duration.between(Instant.now(), deadline).toMillis();
                if (waitMs > 0) {
                    synchronized (heartbeatMonitorLock) {
                        heartbeatMonitorLock.wait(Math.min(waitMs, 200));
                    }
                    continue;
                }
                if (shuttingDown) {
                    return;
                }
                throw new IOException("rust sidecar heartbeat timed out after " + properties.heartbeatTimeout());
            }
        } finally {
            synchronized (mappingLock) {
                mappingSynced.set(false);
                client.set(null);
            }
            if (p.isAlive() && !shuttingDown) {
                p.destroyForcibly();
            }
        }
    }

    private void onMessage(SidecarMessage msg) {
        if (msg instanceof SidecarMessage.Error err) {
            log.warn("rust-sidecar reported protocol error");
        }
    }

    /**
     * Dedicated health-monitoring callback for AMBIENT (non-reply) heartbeats only
     * — {@link RustSidecarClient} guarantees this is never invoked for a
     * {@code Heartbeat} sent in direct reply to an explicit {@code Ping} request
     * (that one completes the request's own future instead). Wakes the monitor
     * loop in {@link #runOneSidecarLifecycle()} immediately rather than letting it
     * poll on a fixed slice, so a restart after real heartbeat silence is still
     * detected within {@code heartbeatTimeout} of the last heartbeat, not up to an
     * extra polling slice later.
     */
    private void onAmbientHeartbeat(SidecarMessage.Heartbeat hb) {
        lastHeartbeat.set(hb);
        lastHeartbeatAt = Instant.now();
        synchronized (heartbeatMonitorLock) {
            heartbeatMonitorLock.notifyAll();
        }
    }
}
