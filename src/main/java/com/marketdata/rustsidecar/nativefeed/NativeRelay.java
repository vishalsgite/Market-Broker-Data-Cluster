package com.marketdata.rustsidecar.nativefeed;


import com.marketdata.observability.metrics.PathTiming;
import static com.marketdata.observability.metrics.PathTiming.Step.*;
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
    // WebSocket.request may synchronously invoke the next data callback.
    // Only demand tokens cross this boundary, never frames or ownership pins.
    private final java.util.concurrent.ExecutorService demand;
    private final AtomicInteger unconfirmed = new AtomicInteger();
    private volatile boolean closed;
    private volatile long lastAck;
    private volatile long lastProgress=System.nanoTime();
    private volatile long lastConfirmation=System.nanoTime();
    private final Object completions=new Object();
    private volatile boolean refused;
    private volatile boolean stalled;
    private volatile boolean inFlight;

    public NativeRelay(NativeSettings settings, NativeSpool spool, RustSidecarLifecycleManager manager,
                       LiveGatewayOwnership ownership, MeterRegistry metrics) {
        this.settings = settings;
        this.spool = spool;
        this.manager = manager;
        this.ownership = ownership;
        ownership.observeCustody(() -> new LiveGatewayOwnership.Custody(
                spool.pending(), unconfirmed.get(), spool.quarantineCount(), spool.coverageGap()));
        this.metrics = metrics;
        metrics.gauge("native.shadow.replay.inflight",this,relay->relay.inFlight?1:0);
        metrics.gauge("native.shadow.pending", spool, NativeSpool::pending);
        metrics.gauge("native.shadow.bytes", spool, NativeSpool::bytes);
        metrics.gauge("native.shadow.oldest.ms", spool, NativeSpool::ageMillis);
        metrics.gauge("native.shadow.quarantine", spool, NativeSpool::quarantineCount);
        metrics.gauge("native.shadow.writer.waiting",spool,NativeSpool::waiting);
        metrics.gauge("native.shadow.writer.waits",spool,NativeSpool::admissionWaits);
        metrics.gauge("native.shadow.coverage.detail.failed",spool,s->s.coverageDetailFailed()?1:0);
        metrics.gauge("native.shadow.writer.queued",spool,NativeSpool::queued);
        metrics.gauge("native.shadow.flush.count",spool,NativeSpool::flushes);
        metrics.gauge("native.shadow.flush.nanos",spool,NativeSpool::flushNanos);
        metrics.gauge("native.shadow.selection.nanos",spool,NativeSpool::selectionNanos);
        metrics.gauge("native.shadow.validation.nanos",spool,NativeSpool::validationNanos);
        metrics.gauge("native.shadow.retirement.nanos",spool,NativeSpool::retirementNanos);
        metrics.gauge("native.shadow.memory.unconfirmed",unconfirmed);
        metrics.gauge("native.shadow.writer.available",spool,s->s.writerAvailable()?1:0);
        metrics.gauge("native.shadow.coverage.uncertain",spool,s->s.coverageGap()?1:0);
        metrics.gauge("native.shadow.withheld.files",spool,NativeSpool::unavailableFiles);
        metrics.gauge("native.shadow.owner.local",spool,s->s.holdsLease()?1:0);
        metrics.gauge("native.shadow.receipts.verified",spool,NativeSpool::verifiedReceipts);
        metrics.gauge("native.shadow.retired.frames",spool,NativeSpool::retiredFrames);
        metrics.gauge("native.shadow.retired.files",spool,NativeSpool::retiredFiles);
        metrics.gauge("native.shadow.retired.packets",spool,NativeSpool::acknowledgements);
        metrics.gauge("native.shadow.retirement.unresolved",spool,NativeSpool::unresolvedRetirement);
        // Register only fixed labels used on the first socket and replay paths.
        for (String name:java.util.List.of("admission","ipc","native.request","reconciliation"))
            metrics.timer("native.shadow."+name);
        for (String name:java.util.List.of("frames","submitted"))
            metrics.counter("native.shadow."+name);
        metrics.counter("native.shadow.spool","result","admitted");
        metrics.counter("native.shadow.publication","result","ack");
        metrics.summary("native.shadow.group");
        demand=new java.util.concurrent.ThreadPoolExecutor(1,1,0L,java.util.concurrent.TimeUnit.MILLISECONDS,
                new java.util.concurrent.ArrayBlockingQueue<>(settings.flush().queue()),
                Thread.ofPlatform().daemon().name("native-demand").factory());
        worker = Thread.ofPlatform().daemon().name("native-shadow-replay").start(this::recover);
    }

    public void transportGap(String connection,String reason) {
        spool.transportGap(connection,reason);
    }
    public void resumeDemand(String connection,Runnable request) {
        try {
            demand.execute(()->{
                if (closed) return;
                if (!ownership.acceptsLiveWork()) {
                    transportGap(connection,"DEMAND_AUTHORITY");
                    return;
                }
                try { request.run(); }
                catch (RuntimeException unavailable) { transportGap(connection,"DEMAND_FAILED"); }
            });
        } catch (java.util.concurrent.RejectedExecutionException full) {
            if (!closed) transportGap(connection,"DEMAND_CAPACITY");
        }
    }
    public boolean backpressured() { return spool.saturated(); }
    public boolean deferredSocket() { return settings.flush().deferSocket(); }

    // Called while the socket attempt still owns dispatch. No socket or current
    // binding is consulted later to reinterpret this immutable submission.
    public CompletionStage<Boolean> deferDhan(byte[] bytes,String connection) {
        long started=System.nanoTime();
        metrics.counter("native.shadow.frames").increment();
        if (unconfirmed.incrementAndGet()==1) lastConfirmation=System.nanoTime();
        try {
            var frame=NativeWire.Frame.of(settings,"dhan",connection,bytes,Delivery.accept(),Instant.now(),started);
            if (closed || !ownership.acceptsLiveWork()) {
                spool.lost(frame,"NO_AUTHORITY");
                throw new IOException("No custody authority");
            }
            var submission=spool.defer(frame);
            metrics.counter("native.shadow.submitted").increment();
            return submission.handle((added,error)->{
                try {
                    if (error!=null) return refuse();
                    confirm(added,started);
                    return true;
                } finally { finished(); }
            });
        } catch (IOException | RuntimeException failure) {
            finished();
            return CompletableFuture.completedFuture(refuse());
        }
    }

    private boolean refuse() {
        refused=true;
        spool.uncertain();
        metrics.counter("native.shadow.spool","result","refused").increment();
        return false;
    }

    private void confirm(boolean added,long started) {
        lastConfirmation=System.nanoTime();
        if (added) java.util.concurrent.locks.LockSupport.unpark(worker);
        metrics.timer("native.shadow.admission").record(System.nanoTime()-started,java.util.concurrent.TimeUnit.NANOSECONDS);
        metrics.counter("native.shadow.spool","result",added?"admitted":"duplicate").increment();
    }

    public boolean admit(byte[] bytes, String connection, String provider, Delivery.Capture id,
                         Instant receipt, long monotonic) {
        metrics.counter("native.shadow.frames").increment();
        if (unconfirmed.incrementAndGet()==1) lastConfirmation=System.nanoTime();
        try {
            long started=System.nanoTime();
            var frame=NativeWire.Frame.of(settings, provider, connection, bytes, id, receipt, monotonic);
            if (closed || !ownership.acceptsLiveWork()) {
                spool.lost(frame,"NO_AUTHORITY");
                throw new IOException("No custody authority");
            }
            boolean added = spool.admit(frame);
            confirm(added,started);
            return true;
        } catch (IOException | RuntimeException failure) {
            return refuse();
        } finally { finished(); }
    }
    private void finished() {
        if (unconfirmed.decrementAndGet()==0 && closed)
            synchronized (completions) { completions.notifyAll(); }
    }

    private void recover() {
        long delay = settings.retryMillis();
        while (!closed) {
            try {
                if (spool.pending()==0) lastProgress=System.nanoTime();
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
                            try (var interval = PathTiming.start(REPLAY_CHECK, frames.getFirst().capture().frame())) {
                                ownership.checkBatch();
                            }
                            long sent=System.nanoTime();
                            java.util.List<com.marketdata.rustsidecar.protocol.SidecarMessage.Observed> replies;
                            try (var interval = PathTiming.start(IPC_TOTAL, frames.getFirst().capture().frame())) {
                                replies=manager.observeGroup(frames);
                            }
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
                    lastProgress=System.nanoTime();
                    lastAck=System.currentTimeMillis();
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
        int memory=unconfirmed.get();
        boolean synced=manager.isReadyForProductionFrames();
        boolean owner=ownership.acceptsLiveWork();
        boolean writer=spool.writerAvailable() && spool.queued()<settings.flush().queue();
        long ack=lastAck;
        long since=ack==0?-1:Math.max(0,System.currentTimeMillis()-ack);
        boolean recent=since>=0 && since<=(long)settings.ackMillis()+settings.maxRetryMillis();
        boolean caughtUp=memory==0 && spool.pending()==0 && !inFlight;
        long now=System.nanoTime();
        long budget=java.util.concurrent.TimeUnit.MILLISECONDS.toNanos((long)settings.ackMillis()+settings.maxRetryMillis());
        long receipt=spool.lastReceiptNanos();
        boolean brokerObserved=receipt!=0 && now-receipt<=budget;
        boolean memoryStall=memory>0 && now-lastConfirmation>budget;
        boolean replayStall=stalled || (spool.pending()>0 && now-lastProgress>budget);
        boolean ready = synced && owner && worker.isAlive() && writer && spool.holdsLease()
                && !closed && !refused && !memoryStall && !replayStall && !spool.retirementFault()
                && !spool.coverageGap() && spool.quarantineCount()==0 && spool.unavailableFiles()==0;
        return (ready ? Health.up() : Health.down()).withDetail("pending", spool.pending())
                .withDetail("localOwner",spool.holdsLease()).withDetail("workerAlive",worker.isAlive())
                .withDetail("configuration","VALIDATED").withDetail("storage",writer?"WRITER_AVAILABLE":"UNAVAILABLE")
                .withDetail("waitingProducers",spool.waiting())
                .withDetail("coverageDetailFailed",spool.coverageDetailFailed())
                .withDetail("memoryStalled",memoryStall).withDetail("replayStalled",replayStall)
                .withDetail("broker",brokerObserved && !replayStall?"RECENT_RECEIPT":"UNKNOWN")
                .withDetail("unresolvedRetirement",spool.unresolvedRetirement())
                .withDetail("marketFreshness","UNKNOWN").withDetail("economicEligibility","SHADOW_ONLY")
                .withDetail("providerAvailability","UNKNOWN")
                .withDetail("oldestMs",oldest).withDetail("writerAvailable",writer)
                .withDetail("unconfirmed",memory).withDetail("owner",owner).withDetail("synchronized",synced)
                .withDetail("localPath",ready?"AVAILABLE":"NOT_READY")
                .withDetail("recoveryPending",spool.pending()>0)
                .withDetail("lastRetirementEpochMillis",ack==0?"UNKNOWN":ack)
                .withDetail("lastReconciliationAgeMs",since).withDetail("reconciled",caughtUp)
                .withDetail("recentReconciliation",recent)
                .withDetail("coverageUncertain",spool.coverageGap()).withDetail("withheld",spool.unavailableFiles())
                .withDetail("refused",refused).withDetail("quarantine",spool.quarantineCount()).build();
    }
    @Override public void close() throws InterruptedException {
        closed=true;
        demand.shutdown();
        spool.fence();
        long until=System.nanoTime()+java.util.concurrent.TimeUnit.MILLISECONDS.toNanos(settings.drainMillis());
        java.util.concurrent.locks.LockSupport.unpark(worker);
        worker.join(settings.drainMillis());
        synchronized (completions) {
            long remaining;
            while (unconfirmed.get()!=0 && (remaining=until-System.nanoTime())>0)
                java.util.concurrent.TimeUnit.NANOSECONDS.timedWait(completions,remaining);
        }
        if (unconfirmed.get()!=0) spool.uncertain();
        metrics.counter("native.shadow.shutdown","result",
                worker.isAlive() || spool.pending()>0 || unconfirmed.get()>0 ? "pending" : "drained").increment();
    }
}
