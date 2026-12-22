package com.marketdata.rustsidecar.nativefeed;


import com.marketdata.connectivity.ownership.LiveGatewayOwnership;
import com.marketdata.observation.Delivery;
import com.marketdata.rustsidecar.lifecycle.RustSidecarLifecycleManager;
import io.micrometer.core.instrument.MeterRegistry;
import org.springframework.boot.actuate.health.Health;
import org.springframework.boot.actuate.health.HealthIndicator;

import java.io.IOException;
import java.time.Instant;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CompletionStage;
import java.util.concurrent.atomic.AtomicInteger;

/** A single replayer, with no separate queue or second native spool owner. */
public final class NativeRelay implements AutoCloseable, HealthIndicator {
    private final NativeSettings settings;
    private final NativeSpool spool;
    private final RustSidecarLifecycleManager manager;
    private final LiveGatewayOwnership ownership;
    private final MeterRegistry metrics;
    private final Thread worker;
    private final AtomicInteger unconfirmed = new AtomicInteger();
    private volatile boolean closed;
    private volatile boolean refused;
    private volatile boolean stalled;
    private volatile boolean inFlight;

    public NativeRelay(NativeSettings settings, NativeSpool spool, RustSidecarLifecycleManager manager,
                       LiveGatewayOwnership ownership, MeterRegistry metrics) {
        this.settings = settings;
        this.spool = spool;
        this.manager = manager;
        this.ownership = ownership;
        this.metrics = metrics;
        metrics.gauge("native.shadow.replay.inflight",this,relay->relay.inFlight?1:0);
        metrics.gauge("native.shadow.pending", spool, NativeSpool::pending);
        metrics.gauge("native.shadow.bytes", spool, NativeSpool::bytes);
        metrics.gauge("native.shadow.oldest.ms", spool, NativeSpool::ageMillis);
        metrics.gauge("native.shadow.quarantine", spool, NativeSpool::quarantineCount);
        metrics.gauge("native.shadow.writer.queued",spool,NativeSpool::queued);
        metrics.gauge("native.shadow.flush.count",spool,NativeSpool::flushes);
        metrics.gauge("native.shadow.flush.nanos",spool,NativeSpool::flushNanos);
        metrics.gauge("native.shadow.selection.nanos",spool,NativeSpool::selectionNanos);
        metrics.gauge("native.shadow.validation.nanos",spool,NativeSpool::validationNanos);
        metrics.gauge("native.shadow.retirement.nanos",spool,NativeSpool::retirementNanos);
        metrics.gauge("native.shadow.memory.unconfirmed",unconfirmed);
        worker = Thread.ofPlatform().daemon().name("native-shadow-replay").start(this::recover);
    }

    public boolean deferredSocket() { return settings.flush().deferSocket(); }

    // Called while the socket attempt still owns dispatch. No socket or current
    // binding is consulted later to reinterpret this immutable submission.
    public CompletionStage<Boolean> deferDhan(byte[] bytes,String connection) {
        long started=System.nanoTime();
        metrics.counter("native.shadow.frames").increment();
        unconfirmed.incrementAndGet();
        try {
            if (closed || !ownership.acceptsLiveWork()) throw new IOException("No custody authority");
            var frame=NativeWire.Frame.of(settings,"dhan",connection,bytes,Delivery.accept(),Instant.now(),started);
            return spool.defer(frame).handle((added,error)->{
                try {
                    if (error!=null) return refuse();
                    confirm(added,started);
                    return true;
                } finally { unconfirmed.decrementAndGet(); }
            });
        } catch (IOException | RuntimeException failure) {
            unconfirmed.decrementAndGet();
            return CompletableFuture.completedFuture(refuse());
        }
    }

    private boolean refuse() {
        refused=true;
        metrics.counter("native.shadow.spool","result","refused").increment();
        return false;
    }

    private void confirm(boolean added,long started) {
        if (added) java.util.concurrent.locks.LockSupport.unpark(worker);
        metrics.timer("native.shadow.admission").record(System.nanoTime()-started,java.util.concurrent.TimeUnit.NANOSECONDS);
        metrics.counter("native.shadow.spool","result",added?"admitted":"duplicate").increment();
    }

    public boolean admit(byte[] bytes, String connection, String provider, Delivery.Capture id,
                         Instant receipt, long monotonic) {
        metrics.counter("native.shadow.frames").increment();
        try {
            if (closed || !ownership.acceptsLiveWork()) throw new IOException("No custody authority");
            long started=System.nanoTime();
            boolean added = spool.admit(NativeWire.Frame.of(settings, provider, connection, bytes, id, receipt, monotonic));
            confirm(added,started);
            return true;
        } catch (IOException | RuntimeException failure) {
            return refuse();
        }
    }

    private void recover() {
        long delay = settings.retryMillis();
        while (!closed) {
            try {
                if (spool.pending() == 0 || !ownership.acceptsLiveWork()) {
                    java.util.concurrent.locks.LockSupport.parkNanos(settings.retryMillis()*1_000_000L);
                    if (Thread.interrupted()) throw new InterruptedException();
                    continue;
                }
                for (int i=0; !closed && i<settings.batch() && ownership.acceptsLiveWork();) {
                    long started=System.nanoTime();
                    int count=spool.stepGroup(frames -> {
                        inFlight=true;
                        try {
                            long sent=System.nanoTime();
                            var replies=manager.observeGroup(frames);
                            metrics.timer("native.shadow.ipc").record(System.nanoTime()-sent,
                                    java.util.concurrent.TimeUnit.NANOSECONDS);
                            if (!replies.isEmpty()) {
                                var reply=replies.getFirst();
                                long micros=reply.completedMicros()-reply.nativeMicros();
                                if (micros>=0) metrics.timer("native.shadow.native.request")
                                        .record(micros,java.util.concurrent.TimeUnit.MICROSECONDS);
                            }
                            recordOutcomes(replies);
                            return replies;
                        } finally {
                            inFlight=false;
                        }
                    });
                    if (count==0) break;
                    i+=count;
                    stalled=false;
                    delay=settings.retryMillis();
                    long elapsed=System.nanoTime()-started;
                    metrics.summary("native.shadow.group").record(count);
                    metrics.timer("native.shadow.reconciliation").record(elapsed,java.util.concurrent.TimeUnit.NANOSECONDS);
                    long wait=count*1_000_000_000L/settings.replayPerSecond()-elapsed;
                    if (wait>0) Thread.sleep(java.time.Duration.ofNanos(wait));
                }
            } catch (InterruptedException stop) {
                Thread.currentThread().interrupt();
                return;
            } catch (IOException | RuntimeException failed) {
                stalled = true;
                metrics.counter("native.shadow.retry").increment();
                try { Thread.sleep(delay); }
                catch (InterruptedException stop) { Thread.currentThread().interrupt(); return; }
                delay = Math.min(settings.maxRetryMillis(), delay * 2);
            }
        }
    }

    private void recordOutcomes(java.util.List<com.marketdata.rustsidecar.protocol.SidecarMessage.Observed> replies) {
        for (var reply:replies) for (var packet:reply.results()) {
            String outcome="ACKNOWLEDGED".equals(packet.status()) ? "ack" : "unconfirmed";
            metrics.counter("native.shadow.publication","result",outcome).increment();
        }
    }

    @Override public Health health() {
        long oldest=spool.ageMillis();
        boolean ready = manager.isReadyForProductionFrames() && ownership.acceptsLiveWork() && worker.isAlive()
                && !closed && !refused && !stalled && spool.quarantineCount() == 0
                && oldest <= (long)settings.ackMillis()+settings.maxRetryMillis();
        return (ready ? Health.up() : Health.down()).withDetail("pending", spool.pending()).withDetail("oldestMs",oldest)
                .withDetail("refused", refused).withDetail("quarantine", spool.quarantineCount()).build();
    }

    @Override public void close() throws InterruptedException {
        closed = true;
        worker.interrupt();
        worker.join(settings.drainMillis());
        metrics.counter("native.shadow.shutdown", "result",
                worker.isAlive() || spool.pending() > 0 || unconfirmed.get()>0 ? "pending" : "drained").increment();
    }
}
