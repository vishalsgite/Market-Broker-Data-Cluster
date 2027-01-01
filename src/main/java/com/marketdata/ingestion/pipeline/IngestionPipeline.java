package com.marketdata.ingestion.pipeline;

import com.marketdata.config.application.ApplicationProperties;
import com.marketdata.ingestion.adapter.MarketDataAdapter;
import com.marketdata.ingestion.buffer.IngestionRingBuffer;
import com.marketdata.ingestion.metrics.IngestionMetricsRecorder;
import com.marketdata.ingestion.parser.PacketDecoder;
import com.marketdata.ingestion.routing.InstrumentPartitionRouter;
import jakarta.annotation.PostConstruct;
import jakarta.annotation.PreDestroy;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.boot.autoconfigure.condition.ConditionalOnProperty;
import org.springframework.stereotype.Component;

import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.TimeUnit;

/**
 * Wires together the single FIFO decode dispatcher and the deterministic
 * per-instrument partition router (N ordering lanes).
 *
 * <p>Architecture change from the previous implementation: previously N worker
 * threads all drained and decoded directly from the shared ring buffer, which could
 * let two events for the same instrument complete out of order downstream (see
 * mandate Section 4). Decode is now single-threaded (one dispatcher), and the
 * {@code workerThreads} configuration property now sizes the number of downstream
 * per-instrument ordering lanes rather than decode-stage threads. This is a
 * deliberate, documented change: decode has never been the measured bottleneck in
 * this pipeline, so trading decode parallelism for a correctness guarantee costs
 * negligible throughput.</p>
 */
@Component
@ConditionalOnProperty(prefix = "marketdata.live", name = "role", havingValue = "GATEWAY", matchIfMissing = true)
public class IngestionPipeline {

    private static final Logger log = LoggerFactory.getLogger(IngestionPipeline.class);

    private static final long SHUTDOWN_DRAIN_TIMEOUT_MILLIS = 10_000;

    private final IngestionRingBuffer ringBuffer;
    private final PacketDecoder decoder;
    private final IngestionMetricsRecorder metrics;
    private final int laneCount;
    private final int laneQueueCapacity;
    private final long laneSubmitTimeoutMillis;
    private final MarketDataAdapter adapter;

    private ExecutorService dispatcherExecutor;
    private IngestionWorker dispatcher;
    private InstrumentPartitionRouter router;

    public IngestionPipeline(
            IngestionRingBuffer ringBuffer,
            PacketDecoder decoder,
            MarketDataAdapter adapter,
            IngestionMetricsRecorder metrics,
            ApplicationProperties properties
    ) {
        this.ringBuffer = ringBuffer;
        this.decoder = decoder;
        this.adapter = adapter;
        this.metrics = metrics;
        this.laneCount = properties.ingestion().workerThreads();
        this.laneQueueCapacity = properties.ingestion().laneQueueCapacity();
        this.laneSubmitTimeoutMillis = properties.ingestion().laneSubmitTimeout().toMillis();
    }

    @PostConstruct
    public synchronized void start() {
        if (router != null) throw new IllegalStateException("Ingestion already initialized");
        log.info("Starting Ingestion Pipeline: 1 FIFO dispatcher + {} per-instrument ordering lanes", laneCount);

        router = new InstrumentPartitionRouter(laneCount, laneQueueCapacity, laneSubmitTimeoutMillis, adapter, metrics);
        router.start();

        dispatcherExecutor = Executors.newSingleThreadExecutor(r -> {
            Thread t = new Thread(r, "IngestionPipeline-Dispatcher");
            t.setPriority(Thread.MAX_PRIORITY); // High OS priority for market data processing
            return t;
        });

        dispatcher = new IngestionWorker(ringBuffer, decoder, router, metrics);
        dispatcherExecutor.submit(dispatcher);
    }

    @PreDestroy
    public synchronized void stop() {
        log.info("Stopping Ingestion Pipeline...");
        if (dispatcher != null) {
            dispatcher.stop();
        }
        if (dispatcherExecutor != null) {
            dispatcherExecutor.shutdown();
            try {
                if (!dispatcherExecutor.awaitTermination(SHUTDOWN_DRAIN_TIMEOUT_MILLIS, TimeUnit.MILLISECONDS)) {
                    log.warn("Ingestion dispatcher did not fully drain within shutdown deadline; forcing shutdown");
                    metrics.recordEnvelopeProcessingFailure("dispatcher_drain_timeout");
                    dispatcherExecutor.shutdownNow();
                }
            } catch (InterruptedException e) {
                metrics.recordEnvelopeProcessingFailure("dispatcher_drain_interrupted");
                Thread.currentThread().interrupt();
                dispatcherExecutor.shutdownNow();
            }
        }
        if (router != null) {
            router.stop(SHUTDOWN_DRAIN_TIMEOUT_MILLIS);
        }
        log.info("Ingestion Pipeline stopped (dispatcher and all lanes drained or forcibly terminated)");
    }

    public java.util.List<com.marketdata.ingestion.routing.InstrumentLane.State> laneStatus() {
        return router == null ? java.util.List.of() : router.snapshot();
    }

    // Visible for tests that need to inspect routing behavior directly.
    InstrumentPartitionRouter routerForTesting() {
        return router;
    }
}
