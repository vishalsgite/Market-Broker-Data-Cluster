package com.marketdata.ingestion.routing;

import com.marketdata.ingestion.adapter.MarketDataAdapter;
import com.marketdata.ingestion.metrics.IngestionMetricsRecorder;
import com.marketdata.ingestion.model.RawQuotePacket;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.util.concurrent.BlockingQueue;
import java.util.concurrent.LinkedBlockingQueue;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicLong;
import java.util.ArrayDeque;
import java.util.List;

/**
 * A single-consumer, bounded, strictly-FIFO processing lane for one shard of the
 * instrument key space.
 *
 * <p>Every {@link RawQuotePacket} for a given instrument token is always routed to
 * exactly one lane (see {@link InstrumentPartitionRouter}), and this lane drains its
 * queue on a single dedicated thread. This guarantees that packets for the same
 * instrument are delivered to {@link MarketDataAdapter#routeRawPacket(RawQuotePacket)}
 * in the same order they were decoded, even though many lanes run concurrently for
 * different instruments.</p>
 */
public final class InstrumentLane implements Runnable {

    private static final Logger log = LoggerFactory.getLogger(InstrumentLane.class);

    private final int laneIndex;
    private record Waiting(RawQuotePacket packet, long offeredAt) {}
    public record Refusal(String delivery, long token, String reason, long waitNanos) {}
    public record State(int lane, long offered, long admitted, long routed, long rejected, long exceptions,
                        int waiting, int highWater, long oldestNanos, long maxWaitNanos, List<Refusal> recent) {}
    private final BlockingQueue<Waiting> queue;
    private final ArrayDeque<Refusal> refusals = new ArrayDeque<>();
    private final int capacity;
    private final AtomicLong admitted = new AtomicLong(), rejected = new AtomicLong();
    private final AtomicLong routed = new AtomicLong(), exceptions = new AtomicLong();
    private volatile int highWater;
    private volatile long maxWait;
    private volatile Waiting active;
    private final MarketDataAdapter adapter;
    private final IngestionMetricsRecorder metrics;
    private final long submitTimeoutMillis;
    private final AtomicBoolean running = new AtomicBoolean(true);

    public InstrumentLane(
            int laneIndex,
            int queueCapacity,
            long submitTimeoutMillis,
            MarketDataAdapter adapter,
            IngestionMetricsRecorder metrics
    ) {
        this.laneIndex = laneIndex;
        this.capacity = queueCapacity;
        this.queue = new LinkedBlockingQueue<>(queueCapacity);
        this.submitTimeoutMillis = submitTimeoutMillis;
        this.adapter = adapter;
        this.metrics = metrics;
    }

    /**
     * Attempts to submit a decoded packet to this lane, waiting up to the configured
     * submit timeout if the lane is temporarily saturated. Never blocks indefinitely.
     *
     * @return {@code true} if accepted, {@code false} if the lane was saturated even
     *         after waiting the submit timeout (caller must treat this as an explicit,
     *         observable overload - never a silent drop).
     */
    public synchronized boolean submit(RawQuotePacket packet) {
        long start = System.nanoTime();
        try {
            if (running.get() && queue.offer(new Waiting(packet,start), submitTimeoutMillis, TimeUnit.MILLISECONDS)) {
                admitted.incrementAndGet();
                highWater = Math.max(highWater, Math.max(1, queue.size()));
                return true;
            }
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
        }
        rejected.incrementAndGet();
        record(packet, !running.get() ? "STOPPED" : Thread.currentThread().isInterrupted()
                ? "INTERRUPTED" : "SATURATED", System.nanoTime() - start);
        return false;
    }

    static String identity(RawQuotePacket packet) {
        var origin = packet.origin();
        return origin == null || origin.delivery() == null ? "UNAVAILABLE" : origin.delivery().key();
    }

    private void record(RawQuotePacket packet, String reason, long elapsed) {
        synchronized (refusals) {
            if (refusals.size() == capacity) refusals.removeFirst();
            refusals.addLast(new Refusal(identity(packet),packet.instrumentToken(),reason,elapsed));
        }
    }

    State snapshot() {
        var head = active;
        if (head == null) head = queue.peek();
        long age = head == null ? 0 : System.nanoTime() - head.offeredAt();
        long count = admitted.get(), refused = rejected.get();
        synchronized (refusals) {
            return new State(laneIndex,count+refused,count,routed.get(),refused,exceptions.get(),queue.size(),
                    highWater,age,maxWait,List.copyOf(refusals));
        }
    }

    public int pendingCount() {
        return queue.size();
    }

    public int laneIndex() {
        return laneIndex;
    }

    @Override
    public void run() {
        log.info("Instrument lane {} started on thread {}", laneIndex, Thread.currentThread().getName());
        while (running.get() || !queue.isEmpty()) {
            try {
                var job = queue.poll(200, TimeUnit.MILLISECONDS);
                if (job == null) continue;
                active = job;
                long wait = System.nanoTime() - job.offeredAt();
                maxWait = Math.max(maxWait,wait);
                var packet = job.packet();
                try {
                    metrics.recordPacketIngested(packet.tickType());
                    adapter.routeRawPacket(packet);
                    routed.incrementAndGet();
                } catch (Exception e) {
                    // One bad packet in a lane must not stop the lane from processing
                    // the remaining, independent packets behind it.
                    exceptions.incrementAndGet();
                    record(packet,e.getClass().getSimpleName(),wait);
                    log.error("Lane {} routing exception token={} delivery={} type={}",
                            laneIndex,packet.instrumentToken(),identity(packet),e.getClass().getSimpleName());
                    metrics.recordEnvelopeProcessingFailure("lane_route_failure");
                } finally {
                    active = null;
                }
            } catch (InterruptedException e) {
                Thread.currentThread().interrupt();
                log.warn("Instrument lane {} interrupted", laneIndex);
                break;
            }
        }
        log.info("Instrument lane {} drained and exited ({} packets remaining at exit)", laneIndex, queue.size());
    }

    /** Signals the lane to stop accepting new work once drained; does not discard pending packets. */
    public synchronized void stop() {
        running.set(false);
    }
}
