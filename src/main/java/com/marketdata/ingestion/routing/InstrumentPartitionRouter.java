package com.marketdata.ingestion.routing;

import com.marketdata.ingestion.adapter.MarketDataAdapter;
import com.marketdata.ingestion.metrics.IngestionMetricsRecorder;
import com.marketdata.ingestion.model.RawQuotePacket;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.util.ArrayList;
import java.util.List;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.TimeUnit;

/**
 * Deterministic per-instrument partition router implementing the architecture
 * mandated for same-instrument ordering guarantees:
 *
 * <pre>
 * Packet Decode (single FIFO dispatcher)
 *       |
 *       v
 * Canonical Instrument Identity (instrumentToken)
 *       |
 *       v
 * Deterministic Partition Router (this class)
 *       |
 *  +----+----+----+
 *  |    |    |    |
 * Lane0 Lane1 ... LaneN  (single-consumer, bounded, FIFO)
 * </pre>
 *
 * <p>Fold all token bytes before taking the lane modulus. A provider segment
 * can occupy the entire low byte. The mapping and lane count are immutable
 * within a gateway lifetime. Redistribution requires normal fenced replacement.
 * A hot key still runs sequentially and can pressure the FIFO dispatcher.</p>
 *
 * <p>Note: the provider instrument token is used here purely as a stable routing
 * key for the lifetime of a connection/session, not as the permanent canonical
 * instrument identity used for persistence or downstream contracts (see mandate
 * Section 4.1 / 7.1 - canonical identity resolution happens further downstream).</p>
 */
public final class InstrumentPartitionRouter {

    private static final Logger log = LoggerFactory.getLogger(InstrumentPartitionRouter.class);

    private final List<InstrumentLane> lanes;
    private final java.util.concurrent.atomic.AtomicBoolean started = new java.util.concurrent.atomic.AtomicBoolean();
    private final ExecutorService laneExecutor;
    private final IngestionMetricsRecorder metrics;

    public InstrumentPartitionRouter(
            int laneCount,
            int laneQueueCapacity,
            long laneSubmitTimeoutMillis,
            MarketDataAdapter adapter,
            IngestionMetricsRecorder metrics
    ) {
        if (laneCount < 1) {
            throw new IllegalArgumentException("laneCount must be >= 1");
        }
        this.metrics = metrics;
        this.lanes = new ArrayList<>(laneCount);
        for (int i = 0; i < laneCount; i++) {
            lanes.add(new InstrumentLane(i, laneQueueCapacity, laneSubmitTimeoutMillis, adapter, metrics));
        }
        this.laneExecutor = Executors.newFixedThreadPool(laneCount, r -> {
            Thread t = new Thread(r, "IngestionPipeline-Lane");
            t.setPriority(Thread.MAX_PRIORITY);
            return t;
        });
    }

    public void start() {
        if (!started.compareAndSet(false,true)) throw new IllegalStateException("Ordering lanes already started");
        for (InstrumentLane lane : lanes) {
            laneExecutor.submit(lane);
        }
        log.info("Started {} instrument ordering lanes", lanes.size());
    }

    /**
     * Routes a decoded packet to its deterministic lane. Returns {@code true} if
     * accepted. Never blocks indefinitely and never silently drops: a {@code false}
     * return means the lane was saturated even after the configured submit timeout,
     * and the caller must record this as an explicit, observable overload (see
     * {@link IngestionMetricsRecorder#recordLaneSaturationRejection(long)}).
     */
    public boolean route(RawQuotePacket packet) {
        int laneIndex = laneIndexFor(packet.instrumentToken());
        boolean accepted = lanes.get(laneIndex).submit(packet);
        if (!accepted) {
            metrics.recordLaneSaturationRejection(packet.instrumentToken());
            log.error("Lane {} refusal token={} delivery={}",laneIndex,packet.instrumentToken(),InstrumentLane.identity(packet));
        }
        return accepted;
    }

    public int laneIndexFor(long instrumentToken) {
        int mixed = Long.hashCode(instrumentToken);
        mixed ^= mixed >>> 16;
        mixed ^= mixed >>> 8;
        return Math.floorMod(mixed,lanes.size());
    }

    /** Per-lane pressure and bounded refusal detail. A routed packet is not a durable receipt. */
    public List<InstrumentLane.State> snapshot() {
        return lanes.stream().map(InstrumentLane::snapshot).toList();
    }

    public int laneCount() {
        return lanes.size();
    }

    /** Stops accepting new lane threads and drains pending work within the given deadline. */
    public void stop(long drainTimeoutMillis) {
        for (InstrumentLane lane : lanes) {
            lane.stop();
        }
        laneExecutor.shutdown();
        try {
            if (!laneExecutor.awaitTermination(drainTimeoutMillis, TimeUnit.MILLISECONDS)) {
                log.warn("Instrument lanes did not drain within {}ms; forcing shutdown. Pending counts: {}",
                        drainTimeoutMillis, pendingCountsForLogging());
                metrics.recordEnvelopeProcessingFailure("lane_drain_timeout");
                laneExecutor.shutdownNow();
            }
        } catch (InterruptedException e) {
            metrics.recordEnvelopeProcessingFailure("lane_drain_interrupted");
            Thread.currentThread().interrupt();
            laneExecutor.shutdownNow();
        }
    }

    private String pendingCountsForLogging() {
        StringBuilder sb = new StringBuilder();
        for (InstrumentLane lane : lanes) {
            sb.append("lane").append(lane.laneIndex()).append('=').append(lane.pendingCount()).append(' ');
        }
        return sb.toString();
    }
}
