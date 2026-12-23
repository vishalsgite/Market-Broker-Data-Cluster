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
    private final Thread thread;
    private volatile boolean closing;

    NativeGroupWriter(NativeSpool spool, NativeSettings.Flush limits) {
        this.spool=spool;
        this.limits=limits;
        queue=new ArrayBlockingQueue<>(limits.queue());
        thread=Thread.ofPlatform().daemon().name("native-group-writer").start(this::run);
    }

    int queued() { return queue.size(); }

    CompletableFuture<Boolean> submit(Frame frame) throws IOException {
        var r=new Request(frame,new CompletableFuture<>(),System.nanoTime());
        synchronized (this) {
            if (closing || !thread.isAlive() || !queue.offer(r))
                throw new IOException("Native writer unavailable or saturated");
        }
        return r.result;
    }

    boolean admit(Frame frame) throws IOException {
        try { return submit(frame).join(); }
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
        // Do not interrupt force or close the channel of an in-flight writer.
        queue.offer(new Request(null,new CompletableFuture<>(),0));
    }

    private void refuseQueued() {
        Request waiting;
        while ((waiting=queue.poll())!=null)
            waiting.result.completeExceptionally(new IOException("Writer stopped"));
    }

    private void run() {
        var group=new ArrayList<Request>(limits.records());
        try {
            while (true) {
                if (closing && queue.isEmpty()) return;
                var first=queue.take();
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
                    if(next.frame==null) { end=true; break; }
                    group.add(next);
                }
                try {
                    collectingGroup.close();
                    collectionNanos+=System.nanoTime()-collecting;
                    var admitted=spool.seal(group.stream().map(Request::frame).toList());
                    for(int i=0;i<group.size();i++) group.get(i).result.complete(admitted[i]);
                } catch (IOException | RuntimeException failed) {
                    for(var r:group) r.result.completeExceptionally(failed);
                }
                group.clear();
                if(end) return;
            }
        } catch (InterruptedException interrupted) {
            Thread.currentThread().interrupt();
        } finally {
            for(var r:group) r.result.completeExceptionally(new IOException("Flush unresolved"));
            synchronized (this) { closing=true; refuseQueued(); }
        }
    }
}
