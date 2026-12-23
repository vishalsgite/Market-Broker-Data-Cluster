package com.marketdata.rustsidecar.nativefeed;

import com.marketdata.observability.metrics.PathTiming;
import static com.marketdata.observability.metrics.PathTiming.Step.*;
import java.io.IOException;
import java.util.ArrayList;
import java.util.concurrent.*;
import static com.marketdata.rustsidecar.nativefeed.NativeWire.Frame;

/** Only the writer acknowledges waiters, after their complete sealed group is durable. */
final class NativeGroupWriter {
    private record Request(Frame frame, CompletableFuture<Boolean> result,long queuedAt) {}
    private volatile long firstQueueNanos;
    private volatile long collectionNanos;
    String profile(){ return firstQueueNanos+" "+collectionNanos; }
    private final NativeSettings.Flush limits;
    private final ArrayBlockingQueue<Request> queue;
    private final NativeSpool spool;
    // A bounded number of existing producers may hold one outstanding callback each.
    // Only the head waits for a vacancy. The writer never takes the producer turn.
    private final java.util.concurrent.locks.ReentrantLock turn =
            new java.util.concurrent.locks.ReentrantLock(true);
    private final Semaphore producers;
    private final long waitNanos;
    private final java.util.concurrent.atomic.LongAdder waits = new java.util.concurrent.atomic.LongAdder();
    long waits() { return waits.sum(); }
    int waiting() { return limits.queue() - producers.availablePermits(); }
    private final Thread thread;
    private volatile boolean closing;

    NativeGroupWriter(NativeSpool spool, NativeSettings.Flush limits) {
        this.spool=spool;
        this.limits=limits;
        queue=new ArrayBlockingQueue<>(limits.queue());
        producers=new Semaphore(limits.queue());
        waitNanos=TimeUnit.MILLISECONDS.toNanos(spool.admissionWaitMillis());
        thread=Thread.ofPlatform().daemon().name("native-group-writer").start(this::run);
    }

    int queued() { return queue.size(); }

    CompletableFuture<Boolean> submit(Frame frame) throws IOException {
        if (!available() || isWriter() || !producers.tryAcquire())
            throw new IOException("Native writer unavailable or producer bound reached");
        long started=System.nanoTime();
        try {
            // Waiting while holding the seal monitor would prevent our own progress.
            boolean canWait=!Thread.holdsLock(spool);
            if (!turn.tryLock(canWait ? waitNanos : 0, TimeUnit.NANOSECONDS))
                throw new IOException("Native admission turn unavailable");
            try {
                synchronized (this) {
                    boolean counted=false;
                    while (available()) {
                        if (queue.remainingCapacity()!=0) {
                            var r=new Request(frame,new CompletableFuture<>(),System.nanoTime());
                            queue.add(r);
                            return r.result;
                        }
                        long left=waitNanos-(System.nanoTime()-started);
                        if (!canWait || left<=0) throw new IOException("Native admission exhausted");
                        if (!counted) { waits.increment(); counted=true; }
                        TimeUnit.NANOSECONDS.timedWait(this,left);
                    }
                    throw new IOException("Native writer stopped");
                }
            } finally { turn.unlock(); }
        } catch (InterruptedException interrupted) {
            Thread.currentThread().interrupt();
            throw new IOException("Native admission interrupted",interrupted);
        } finally { producers.release(); }
    }

    boolean admit(Frame frame) throws IOException {
        CompletableFuture<Boolean> submission;
        try { submission=submit(frame); }
        catch (IOException rejected) {
            spool.lost(frame,"ADMISSION_REJECTED");
            throw rejected;
        }
        try { return submission.join(); }
        catch (CompletionException failure) {
            if (failure.getCause() instanceof IllegalStateException conflict) throw conflict;
            throw new IOException("Unconfirmed native flush");
        }
    }

    boolean isWriter() { return Thread.currentThread()==thread; }
    boolean available() { return !closing && thread.isAlive(); }
    void awaitStop() throws InterruptedException { thread.join(); }
    synchronized void stop() {
        if (closing) return;
        closing=true;
        notifyAll();
        // Do not interrupt force or close the channel of an in-flight writer.
        queue.offer(new Request(null,new CompletableFuture<>(),0));
    }

    private void refuseQueued() {
        Request waiting;
        while ((waiting=queue.poll())!=null) {
            if (waiting.frame!=null) spool.lost(waiting.frame,"WRITER_STOPPED");
            waiting.result.completeExceptionally(new IOException("Writer stopped"));
        }
    }

    private void run() {
        var group=new ArrayList<Request>(limits.records());
        try {
            while (true) {
                if (closing && queue.isEmpty()) return;
                var first=queue.take();
                synchronized (this) { notifyAll(); }
                if (first.frame==null) return;
                long collecting=System.nanoTime();
                var collectingGroup = PathTiming.collection(first.frame.capture().frame(), first.queuedAt());
                firstQueueNanos+=collecting-first.queuedAt();
                group.add(first);
                long until=System.nanoTime()+limits.waitMicros()*1000L;
                boolean end=false;
                while(group.size()<limits.records() && !(closing && queue.isEmpty())) {
                    var next=queue.poll(Math.max(0,until-System.nanoTime()),TimeUnit.NANOSECONDS);
                    if(next==null) break;
                    synchronized (this) { notifyAll(); }
                    if(next.frame==null) { end=true; break; }
                    group.add(next);
                }
                try {
                    collectingGroup.close();
                    collectionNanos+=System.nanoTime()-collecting;
                    var admitted=spool.seal(group.stream().map(Request::frame).toList());
                    for(int i=0;i<group.size();i++) group.get(i).result.complete(admitted[i]);
                } catch (IOException | RuntimeException failed) {
                    for(var r:group) {
                        spool.lost(r.frame,"SEAL_UNCONFIRMED");
                        r.result.completeExceptionally(failed);
                    }
                }
                group.clear();
                if(end) return;
            }
        } catch (InterruptedException interrupted) {
            Thread.currentThread().interrupt();
        } finally {
            for(var r:group) {
                spool.lost(r.frame,"FLUSH_INTERRUPTED");
                r.result.completeExceptionally(new IOException("Flush unresolved"));
            }
            synchronized (this) { closing=true; notifyAll(); }
            refuseQueued();
        }
    }
}
