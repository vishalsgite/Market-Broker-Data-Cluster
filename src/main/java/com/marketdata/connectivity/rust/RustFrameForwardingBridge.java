package com.marketdata.connectivity.rust;

import com.marketdata.ingestion.service.MarketDataIngestionService;
import com.marketdata.ingestion.service.ReceivedFrameSink;
import com.marketdata.rustsidecar.lifecycle.RustSidecarHealthyEvent;
import com.marketdata.rustsidecar.lifecycle.RustSidecarLifecycleManager;
import com.marketdata.rustsidecar.protocol.SidecarMessage;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.context.event.EventListener;
import org.springframework.stereotype.Component;

import java.util.ArrayList;
import java.util.List;
import java.util.Optional;
import java.util.concurrent.ArrayBlockingQueue;
import java.util.concurrent.BlockingQueue;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicLong;

/**
 * Bridges the live Kite WebSocket binary-frame receive path ({@code WebSocketFrameListener})
 * to the Rust sidecar's production data path ({@code RustSidecarLifecycleManager#forwardRawFrames}),
 * per Phase 2 mandate Section 1/9.2.
 *
 * <p><b>No double-decoding rule (mandate Section 2):</b> on the common/healthy path a raw
 * frame is handed off to Rust and is <em>not</em> also pushed into the existing Java
 * {@code MarketDataIngestionService} ring buffer/decoder. Java only decodes a given frame
 * itself when the Rust sidecar is unavailable at hand-off time, or when a batch it already
 * accepted subsequently fails in flight (sidecar crash/timeout mid-call) — never both for
 * the same frame under normal operation, and never a silent drop in either failure case.</p>
 *
 * <p><b>Off the WebSocket network thread:</b> {@code WebSocket.Listener#onBinary} must
 * never block on the network thread. Accepted frames are hadded to a bounded queue drained
 * by one dedicated background thread, which batches frames per {@code forwardRawFrames}
 * call (reducing per-request IPC overhead versus one round trip per tick) and is itself the
 * only thread allowed to block on the sidecar's correlation-ID request/response exchange
 * (mandate Section 3: "Multiple outstanding requests", "Bounded message queues").</p>
 *
 * <p><b>Explicit overflow handling (mandate Section 3):</b> if the bounded forwarding queue
 * is full, the frame is NOT silently discarded — {@link #tryForward} returns {@code false}
 * so the caller falls back to the synchronous Java decode path for that one frame, and the
 * overflow event is logged/counted.</p>
 */
@Component
public class RustFrameForwardingBridge implements AutoCloseable {

    private static final Logger log = LoggerFactory.getLogger(RustFrameForwardingBridge.class);

    /** Bounded forwarding queue capacity — protects JVM heap against unbounded growth if the sidecar stalls. */
    static final int QUEUE_CAPACITY = 2048;
    /** Max frames batched into a single ProcessRawFrames IPC round trip. */
    static final int MAX_BATCH_SIZE = 64;
    /** Max time to wait accumulating a batch before forwarding whatever has arrived so far. */
    static final long BATCH_LINGER_MILLIS = 5;
    /** A2: bounded time close() waits for the forwarder thread to drain the queue before forcing shutdown. */
    static final long SHUTDOWN_DRAIN_TIMEOUT_MILLIS = 5_000;

    private final Optional<RustSidecarLifecycleManager> lifecycleManager;
    private final MarketDataIngestionService javaFallbackIngestionService;
    private final RawFrameDiskSpooler rawFrameSpooler;
    private final BlockingQueue<FrameTask> queue = new ArrayBlockingQueue<>(QUEUE_CAPACITY);
    private final Thread forwarderThread;
    private final AtomicBoolean running = new AtomicBoolean(true);
    /** A2: flipped false at the start of close() so no new frame is admitted into the queue once shutdown begins. */
    private final AtomicBoolean acceptingFrames = new AtomicBoolean(true);
    private final AtomicLong framesForwarded = new AtomicLong();
    private final AtomicLong framesFallenBackSync = new AtomicLong();
    private final AtomicLong framesFallenBackAsync = new AtomicLong();
    private final AtomicLong queueOverflowCount = new AtomicLong();
    /** A1: non-Kite (no Java decoder) frames durably spooled instead of dropped, across both tryForward() and forwardGroup() failure paths. */
    private final AtomicLong framesSpooledForRecovery = new AtomicLong();
    /** A1: a frame could not be queued/forwarded AND the durable spool write itself failed -- genuinely unrecoverable. */
    private final AtomicLong framesIrrecoverablyLost = new AtomicLong();
    /** B3: granular counters from the actual SidecarMessage.BatchResult of a successful IPC call, instead of just counting submitted frames. */
    private final AtomicLong eventsPublished = new AtomicLong();
    private final AtomicLong eventsDuplicate = new AtomicLong();
    private final AtomicLong eventsRejected = new AtomicLong();
    private final AtomicLong eventsPublishErrors = new AtomicLong();
    private final AtomicLong batchesWithKafkaConnectError = new AtomicLong();
    /** A2: tracks whether the final drain-on-close completed within its bounded timeout. */
    private final AtomicBoolean shutdownDrainedCleanly = new AtomicBoolean(true);

    private com.marketdata.rustsidecar.nativefeed.NativeRelay shadow;
    private boolean versioned;

    @org.springframework.beans.factory.annotation.Autowired
    public RustFrameForwardingBridge(Optional<RustSidecarLifecycleManager> lifecycleManager,
                                     MarketDataIngestionService service, RawFrameDiskSpooler legacy,
                                     Optional<com.marketdata.rustsidecar.nativefeed.NativeRelay> relay) {
        this(lifecycleManager, service, legacy);
        this.shadow = relay.orElse(null);
        this.versioned = true;
    }

    /** Empty selects the existing synchronous path. A present future is not a receipt. */
    public Optional<java.util.concurrent.CompletionStage<Boolean>> pendingDhan(byte[] bytes,String connection) {
        if (!acceptingFrames.get() || shadow==null || !shadow.deferredSocket()) return Optional.empty();
        return Optional.of(shadow.deferDhan(bytes,connection));
    }

    public boolean pauseDhanDemand() {
        return shadow!=null && shadow.backpressured();
    }

    public void resumeDhanDemand(String connection,Runnable request) {
        if (shadow!=null && acceptingFrames.get()) shadow.resumeDemand(connection,()->{
            if (acceptingFrames.get()) request.run();
        });
    }

    public void dhanContinuityLost(String connection,String reason) {
        if (shadow!=null) shadow.transportGap(connection,reason);
    }

    public void captureDisconnect(byte[] bytes, String connection) {
        if (shadow != null) tryForward(bytes, connection, "dhan");
    }

    public RustFrameForwardingBridge(Optional<RustSidecarLifecycleManager> lifecycleManager,
                                      MarketDataIngestionService javaFallbackIngestionService,
                                      RawFrameDiskSpooler rawFrameSpooler) {
        this.lifecycleManager = lifecycleManager;
        this.javaFallbackIngestionService = javaFallbackIngestionService;
        this.rawFrameSpooler = rawFrameSpooler;
        this.forwarderThread = new Thread(this::forwardLoop, "rust-frame-forwarder");
        this.forwarderThread.setDaemon(true);
        if (lifecycleManager.isPresent()) {
            this.forwarderThread.start();
        }
    }

    /**
     * @return {@code true} if the sidecar is configured and currently reports itself
     * ready for production frames (healthy AND mapping-synchronized, C3 mandate) —
     * i.e. forwarding should be attempted for new frames instead of decoding them in
     * Java.
     */
    public boolean isSidecarHealthy() {
        return lifecycleManager.isPresent()
                && lifecycleManager.get().isReadyForProductionFrames();
    }

    private static boolean hasJavaDecoder(String provider) {
        return "kite".equals(provider);
    }

    /**
     * Attempts to hand off {@code rawFrame} to the Rust sidecar asynchronously.
     *
     * @return {@code true} if the frame was accepted for processing — either queued
     *         for live forwarding, or (for providers with no Java-side decoder, e.g.
     *         Dhan/Angel One) durably spooled for later replay — in which case the
     *         caller must NOT decode it in Java nor count it as dropped; {@code false}
     *         only when the frame is genuinely unrecoverable: a Kite frame when the
     *         sidecar/queue is unavailable (caller MUST fall back to the existing Java
     *         decode path), or a non-Kite frame whose durable spool write itself also
     *         failed (mandate: never silently discard a valid accepted raw frame, but
     *         also never claim success when persistence failed).
     */
    public boolean tryForward(byte[] rawFrame, String connectionId, String provider) {
        // Protocol 3 has no authority over live Java effects. A lost IPC reply can only replay shadow custody.
        if (versioned && ("kite".equals(provider) || "dhan".equals(provider))) {
            if (shadow == null || !acceptingFrames.get()) return false;
            var receipt = java.time.Instant.now();
            long monotonic = System.nanoTime();
            var id = com.marketdata.observation.Delivery.accept();
            boolean admitted = shadow.admit(rawFrame, connectionId, provider, id, receipt, monotonic);
            if (!hasJavaDecoder(provider)) return admitted;
            if (javaFallbackIngestionService instanceof ReceivedFrameSink sink) {
                sink.handleCapturedFrame(rawFrame, connectionId, monotonic, receipt, id);
                return true;
            }
            throw new IllegalStateException("Kite requires shared Java receipt capture");
        }
        if (!acceptingFrames.get()) {
            // A2: shutdown already started -- never admit a new frame into a queue that
            // is being drained and torn down; route it straight to the same durable
            // recovery path as any other unforwardable frame.
            return spoolOrReject(rawFrame, connectionId, provider, "bridge-shutting-down");
        }
        if (!isSidecarHealthy()) {
            return spoolOrReject(rawFrame, connectionId, provider, "sidecar-unavailable");
        }
        boolean offered = queue.offer(new FrameTask(rawFrame.clone(), connectionId, provider,
                System.nanoTime(), java.time.Instant.now()));
        if (!offered) {
            long overflow = queueOverflowCount.incrementAndGet();
            if (overflow % 500 == 1) {
                log.warn("rust-frame-forwarder: bounded forwarding queue full (capacity={}); falling back to Java decode " +
                        "for this frame. Total overflow rejections so far: {}", QUEUE_CAPACITY, overflow);
            }
            return spoolOrReject(rawFrame, connectionId, provider, "forwarding-queue-full");
        }
        return true;
    }

    /**
     * A1: the recovery path for a frame that could not be handed to the live
     * forwarding queue. Kite frames keep the pre-existing behavior (the caller has
     * its own Java decoder and must use it — returning {@code false} here is correct,
     * not a loss). Non-Kite frames have no Java decoder, so instead of letting the
     * caller count them as dropped, durably spool them for replay once the sidecar
     * recovers ({@link #replaySpooledFrames()}, triggered by {@link RustSidecarHealthyEvent}).
     */
    private boolean spoolOrReject(byte[] rawFrame, String connectionId, String provider, String reason) {
        if (hasJavaDecoder(provider)) {
            return false;
        }
        try {
            rawFrameSpooler.spoolFrame(provider, connectionId, rawFrame, reason);
            framesSpooledForRecovery.incrementAndGet();
            return true;
        } catch (Exception spoolFailure) {
            framesIrrecoverablyLost.incrementAndGet();
            log.error("CRITICAL: raw {} frame on connection [{}] could not be forwarded ({}) AND durable spool also "
                            + "failed -- frame is genuinely lost. Total irrecoverable losses so far: {}",
                    provider, connectionId, reason, framesIrrecoverablyLost.get());
            return false;
        }
    }

    public long framesForwarded() {
        return framesForwarded.get();
    }

    /** Frames the caller itself fell back to decoding synchronously because the queue was full / sidecar unhealthy. */
    public long framesFallenBackSync() {
        return framesFallenBackSync.get();
    }

    /** Frames that were already accepted into the async queue but had to be decoded in Java after a batch IPC failure. */
    public long framesFallenBackAsync() {
        return framesFallenBackAsync.get();
    }

    public long queueOverflowCount() {
        return queueOverflowCount.get();
    }

    /** A1: non-Kite frames durably spooled instead of dropped, across both tryForward() and forwardGroup() failure paths. */
    public long framesSpooledForRecovery() {
        return framesSpooledForRecovery.get();
    }

    /** A1: frames that could not be forwarded AND whose durable spool write also failed -- genuinely, unavoidably lost. */
    public long framesIrrecoverablyLost() {
        return framesIrrecoverablyLost.get();
    }

    /** B3: events the sidecar actually reported as published to Kafka (not merely "frames submitted"). */
    public long eventsPublished() {
        return eventsPublished.get();
    }

    public long eventsDuplicate() {
        return eventsDuplicate.get();
    }

    public long eventsRejected() {
        return eventsRejected.get();
    }

    public long eventsPublishErrors() {
        return eventsPublishErrors.get();
    }

    public long batchesWithKafkaConnectError() {
        return batchesWithKafkaConnectError.get();
    }

    /** A2: {@code false} if graceful shutdown's bounded drain did not finish before its timeout. */
    public boolean shutdownDrainedCleanly() {
        return shutdownDrainedCleanly.get();
    }

    /**
     * C3/A1: triggered once the sidecar transitions back to HEALTHY — attempts to
     * replay every durably-spooled non-Kite raw frame back through the live
     * forwarding path. Frames that still fail to forward (sidecar not yet ready,
     * e.g. mapping resync still in progress) remain spooled for the next attempt.
     */
    @EventListener
    public void onSidecarHealthy(RustSidecarHealthyEvent event) {
        replaySpooledFrames();
    }

    /** Package-private for direct test invocation without waiting for a real event. */
    int replaySpooledFrames() {
        return rawFrameSpooler.replayPending((provider, connectionId, rawFrame) -> {
            // Pre-v3 files have no stable capture or roster. Never retire them on a queue offer.
            if (versioned && ("kite".equals(provider) || "dhan".equals(provider))) return false;
            if (!isSidecarHealthy()) {
                return false; // still not ready -- leave spooled for the next attempt.
            }
            return queue.offer(new FrameTask(rawFrame, connectionId, provider, 0L, null));
        });
    }

    private void forwardLoop() {
        RustSidecarLifecycleManager manager = lifecycleManager.orElseThrow();
        List<FrameTask> batch = new ArrayList<>(MAX_BATCH_SIZE);
        // A2: once running is flipped false by close(), keep looping until the queue is
        // actually empty rather than exiting immediately -- every task reaching
        // forwardGroup() is handled definitively (forwarded, Java-decoded, or durably
        // spooled), so this terminates in bounded time and genuinely drains the queue
        // instead of merely stopping admission.
        while (running.get() || !queue.isEmpty()) {
            try {
                FrameTask first = queue.poll(200, TimeUnit.MILLISECONDS);
                if (first == null) {
                    continue;
                }
                batch.clear();
                batch.add(first);
                long lingerDeadline = System.nanoTime() + (BATCH_LINGER_MILLIS * 1_000_000L);
                while (batch.size() < MAX_BATCH_SIZE) {
                    long remainingNanos = lingerDeadline - System.nanoTime();
                    if (remainingNanos <= 0) {
                        break;
                    }
                    FrameTask next = queue.poll(remainingNanos, TimeUnit.NANOSECONDS);
                    if (next == null) {
                        break;
                    }
                    batch.add(next);
                }
                forwardBatch(manager, batch);
            } catch (InterruptedException ie) {
                Thread.currentThread().interrupt();
                return;
            }
        }
    }

    private void forwardBatch(RustSidecarLifecycleManager manager, List<FrameTask> batch) {
        // Phase 5: the shared queue can interleave frames from multiple concurrently
        // connected providers (Kite, Dhan, ...). ProcessRawFrames carries exactly one
        // provider id per message, so group by provider here rather than widening the
        // wire protocol to a per-frame provider tag - this keeps the common
        // single-provider case (the overwhelming majority of batches) a single IPC
        // round trip, and only splits into multiple calls when providers are actually
        // mixed within one batching window.
        java.util.Map<String, List<FrameTask>> byProvider = new java.util.LinkedHashMap<>();
        for (FrameTask task : batch) {
            byProvider.computeIfAbsent(task.provider(), k -> new ArrayList<>()).add(task);
        }
        for (var entry : byProvider.entrySet()) {
            forwardGroup(manager, entry.getKey(), entry.getValue());
        }
    }

    private void forwardGroup(RustSidecarLifecycleManager manager, String provider, List<FrameTask> group) {
        List<byte[]> frames = group.stream().map(FrameTask::rawFrame).toList();
        try {
            SidecarMessage.BatchResult result = manager.forwardRawFrames(frames, provider);
            // B3: a successful IPC round trip only proves the sidecar ACCEPTED the
            // batch, not that every frame was decoded/validated/published. Record the
            // sidecar's own granular counters instead of assuming "submitted == forwarded".
            framesForwarded.addAndGet(group.size());
            eventsPublished.addAndGet(result.published());
            eventsDuplicate.addAndGet(result.duplicates());
            eventsRejected.addAndGet(result.rejected());
            eventsPublishErrors.addAndGet(result.publishErrors());
            if (result.kafkaConnectError() != null) {
                // The sidecar accepted/decoded the batch but its Kafka publisher could
                // not reach the broker -- events may not have been durably published
                // anywhere. This is the Rust-side durability gap tracked separately
                // (mandate finding D2: Rust spool replay); here we only ensure the
                // failure is visible, not silently masked as "forwarded == published".
                batchesWithKafkaConnectError.incrementAndGet();
                log.error("rust-frame-forwarder: batch of {} frame(s) (provider={}) was accepted by the sidecar but its "
                                + "Kafka publisher reported a connect error: {} -- requested={}, published={}, duplicates={}, "
                                + "rejected={}, publishErrors={}",
                        group.size(), provider, "unavailable", result.requested(), result.published(),
                        result.duplicates(), result.rejected(), result.publishErrors());
            } else if (result.rejected() > 0 || result.publishErrors() > 0) {
                log.warn("rust-frame-forwarder: batch of {} frame(s) (provider={}) had partial failures -- "
                                + "requested={}, published={}, duplicates={}, rejected={}, publishErrors={}",
                        group.size(), provider, result.requested(), result.published(), result.duplicates(),
                        result.rejected(), result.publishErrors());
            }
        } catch (Exception e) {
            // The sidecar rejected/timed out on this already-accepted batch: decode every
            // Kite frame in it via the existing Java path instead, and durably spool
            // every non-Kite frame (no Java decoder exists for them), so the data is
            // still processed exactly once overall and never silently dropped (mandate:
            // no data loss, explicit overflow/error handling).
            log.warn("rust-frame-forwarder: forwardRawFrames failed for a batch of {} frame(s) (provider={}), " +
                    "recovering every frame in it individually: {}", group.size(), provider, e.getClass().getSimpleName());
            for (FrameTask task : group) {
                framesFallenBackAsync.incrementAndGet();
                if (!hasJavaDecoder(provider)) {
                    // There is no Java-side decoder for non-Kite providers (mandate:
                    // never mis-decode bytes meant for a different provider's wire
                    // format). Durably spool instead of an unconditional drop (A1).
                    try {
                        rawFrameSpooler.spoolFrame(provider, task.connectionId(), task.rawFrame(), "batch-ipc-failure");
                        framesSpooledForRecovery.incrementAndGet();
                    } catch (Exception spoolFailure) {
                        framesIrrecoverablyLost.incrementAndGet();
                        log.error("CRITICAL: raw {} frame on connection [{}] failed mid-batch AND durable spool also "
                                        + "failed -- frame is genuinely lost. Total irrecoverable losses so far: {}",
                                provider, task.connectionId(), framesIrrecoverablyLost.get());
                    }
                    continue;
                }
                try {
                    if (javaFallbackIngestionService instanceof ReceivedFrameSink sink && task.receivedAt() != null) {
                        sink.handleReceivedFrame(task.rawFrame(), task.connectionId(), task.ingressNanos(), task.receivedAt());
                    } else {
                        javaFallbackIngestionService.handleIncomingBinaryFrame(task.rawFrame(), task.connectionId());
                    }
                } catch (Exception fallbackError) {
                    log.error("rust-frame-forwarder: Java fallback decode also failed for connection [{}]",
                            task.connectionId(), fallbackError);
                }
            }
        }
    }

    /** Records a frame that the caller decoded synchronously in Java because forwarding was not attempted. */
    void recordSyncFallback() {
        framesFallenBackSync.incrementAndGet();
    }

    /**
     * A2 graceful shutdown: (1) stop admitting new frames, (2) let the forwarder
     * thread drain whatever is already queued, completing any outstanding sidecar
     * IPC calls, within a bounded timeout, (3) if the drain does not finish in time,
     * durably spool whatever remains rather than discarding it, then (4) interrupt
     * the thread and report the unfinished-work condition explicitly via
     * {@link #shutdownDrainedCleanly()} rather than blocking shutdown forever.
     */
    @Override
    public void close() {
        acceptingFrames.set(false);
        running.set(false);
        if (!forwarderThread.isAlive()) {
            return; // never started (sidecar not configured) -- nothing to drain.
        }
        try {
            forwarderThread.join(SHUTDOWN_DRAIN_TIMEOUT_MILLIS);
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
        }
        if (forwarderThread.isAlive()) {
            shutdownDrainedCleanly.set(false);
            List<FrameTask> stranded = new ArrayList<>();
            queue.drainTo(stranded);
            for (FrameTask task : stranded) {
                try {
                    rawFrameSpooler.spoolFrame(task.provider(), task.connectionId(), task.rawFrame(), "shutdown-timeout");
                    framesSpooledForRecovery.incrementAndGet();
                } catch (Exception spoolFailure) {
                    framesIrrecoverablyLost.incrementAndGet();
                    log.error("CRITICAL: raw frame stranded during bridge shutdown on connection [{}] AND durable spool "
                            + "also failed -- frame is genuinely lost. Total irrecoverable losses so far: {}",
                            task.connectionId(), framesIrrecoverablyLost.get());
                }
            }
            log.error("rust-frame-forwarder: shutdown drain did not complete within {} ms (an outstanding sidecar IPC "
                            + "call is likely stuck); {} frame(s) still queued were durably spooled for replay on next "
                            + "startup, interrupting forwarder thread now",
                    SHUTDOWN_DRAIN_TIMEOUT_MILLIS, stranded.size());
            forwarderThread.interrupt();
        } else {
            log.info("rust-frame-forwarder: graceful shutdown drained the forwarding queue cleanly");
        }
    }

    private record FrameTask(byte[] rawFrame, String connectionId, String provider,
                             long ingressNanos, java.time.Instant receivedAt) {
    }
}
