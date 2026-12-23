package com.marketdata.persistence.writer;

import com.fasterxml.jackson.databind.ObjectMapper;
import com.marketdata.observability.metrics.MarketDataMetricsFacade;
import com.marketdata.persistence.batch.TickBatchBuffer;
import com.marketdata.persistence.entity.TickEntity;
import com.marketdata.persistence.repository.TimescaleTickRepository;
import com.marketdata.recovery.checkpoint.CheckpointManager;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.beans.factory.annotation.Qualifier;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.scheduling.annotation.Scheduled;
import org.springframework.stereotype.Service;

import jakarta.annotation.PreDestroy;
import java.io.BufferedWriter;
import java.io.FileOutputStream;
import java.io.OutputStreamWriter;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.Paths;
import java.nio.file.StandardCopyOption;
import java.time.Instant;
import java.util.Collections;
import java.util.List;
import java.util.UUID;
import java.util.concurrent.Executor;
import java.util.concurrent.atomic.AtomicBoolean;

@Service
public class AsyncTimescaleBatchWriter implements MarketDataPersistenceWriter {

    private static final Logger log = LoggerFactory.getLogger(AsyncTimescaleBatchWriter.class);
    private static final String STAGE_DB_BATCH_WRITE = "persistence_batch_write";
    private static final String DEFAULT_EMERGENCY_SPOOL_DIR = "./var/spool/ticks-emergency";

    // Required in the Spring application. Standalone repository fixtures have no live context.
    @org.springframework.beans.factory.annotation.Autowired
    private com.marketdata.connectivity.ownership.LiveGatewayOwnership gateway;

    private final TickBatchBuffer tickBatchBuffer;
    private final TimescaleTickRepository tickRepository;
    private final MarketDataMetricsFacade metricsFacade;
    private final CheckpointManager checkpointManager;
    private final Executor virtualThreadExecutor;
    private final AtomicBoolean flushInProgress = new AtomicBoolean(false);
    private final ObjectMapper objectMapper;
    private final Path spoolDir;
    private final Path emergencySpoolDir;

    @Autowired
    public AsyncTimescaleBatchWriter(
            TickBatchBuffer tickBatchBuffer,
            TimescaleTickRepository tickRepository,
            MarketDataMetricsFacade metricsFacade,
            CheckpointManager checkpointManager,
            @Qualifier("virtualThreadExecutor") Executor virtualThreadExecutor,
            ObjectMapper objectMapper,
            @Value("${marketdata.persistence.fallback-spool-dir:./var/spool/ticks}") String spoolDirPath,
            @Value("${marketdata.persistence.emergency-spool-dir:./var/spool/ticks-emergency}") String emergencySpoolDirPath
    ) {
        this.tickBatchBuffer = tickBatchBuffer;
        this.tickRepository = tickRepository;
        this.metricsFacade = metricsFacade;
        this.checkpointManager = checkpointManager;
        this.virtualThreadExecutor = virtualThreadExecutor;
        this.objectMapper = objectMapper;
        this.spoolDir = Paths.get(spoolDirPath);
        this.emergencySpoolDir = Paths.get(emergencySpoolDirPath);
        initializeSpoolDirectory();
    }

    public AsyncTimescaleBatchWriter(
            TickBatchBuffer tickBatchBuffer,
            TimescaleTickRepository tickRepository,
            MarketDataMetricsFacade metricsFacade,
            CheckpointManager checkpointManager,
            Executor virtualThreadExecutor,
            ObjectMapper objectMapper,
            String spoolDirPath
    ) {
        this(
                tickBatchBuffer,
                tickRepository,
                metricsFacade,
                checkpointManager,
                virtualThreadExecutor,
                objectMapper,
                spoolDirPath,
                DEFAULT_EMERGENCY_SPOOL_DIR
        );
    }

    private void initializeSpoolDirectory() {
        try {
            Files.createDirectories(this.spoolDir);
            Files.createDirectories(this.emergencySpoolDir);
        } catch (Exception e) {
            log.error("Failed to create tick spool directories: primary={}, emergency={}",
                    this.spoolDir, this.emergencySpoolDir, e);
        }
    }

    @Override
    public void bufferTickForPersistence(TickEntity tickEntity) {
        if (tickBatchBuffer.isFailStopActive()) {
            // Attempt immediate recovery flush of emergency records before rejecting/spooling
            List<TickEntity> emergencyBatch = tickBatchBuffer.drainBatch();
            if (!emergencyBatch.isEmpty()) {
                persistBatchSafely(emergencyBatch);
            }
        }

        boolean accepted = tickBatchBuffer.enqueue(tickEntity);
        if (!accepted) {
            List<TickEntity> emergencyBatch = tickBatchBuffer.drainBatch();
            if (!emergencyBatch.isEmpty()) {
                persistBatchSafely(emergencyBatch);
            }

            if (!tickBatchBuffer.enqueue(tickEntity)) {
                log.error("Queue full or fail-stop active after drain; spooling single tick for token {} directly to persistent disk",
                        tickEntity.instrumentToken());
                List<TickEntity> singleTickBatch = Collections.singletonList(tickEntity);
                boolean spooled = spoolBatchToDisk(singleTickBatch);
                if (!spooled) {
                    int preserved = tickBatchBuffer.requeueBatch(singleTickBatch);
                    tickBatchBuffer.setFailStopActive(true);
                    throw new IllegalStateException(
                            "FAIL-STOP: Queue full and both persistent disk spools failed for token "
                                    + tickEntity.instrumentToken() + " (preservedInFiniteEmergencyBuffer=" + preserved + "/1)"
                    );
                }
                // Tick is durably on disk and will be replayed by SpoolReplayEngine; safe to advance checkpoint.
                checkpointManager.recordTicksProgress(singleTickBatch);
            }
        }

        if (tickBatchBuffer.isReadyForSizeFlush()) {
            triggerAsyncFlush();
        }
    }

    @Override
    public void flushPendingBatches() {
        if (tickBatchBuffer.getBufferedCount() > 0) {
            triggerAsyncFlush();
        }
    }

    @Override
    public void drainAllRemaining() {
        List<TickEntity> batch;
        while (!(batch = tickBatchBuffer.drainBatch()).isEmpty()) {
            persistBatchSafely(batch);
        }
    }

    /**
     * Phase 4: graceful-shutdown hook. Previously nothing called {@link #drainAllRemaining()}
     * on JVM shutdown, so in-flight buffered ticks (not yet batch-flushed by size/interval)
     * were silently lost on a clean `SIGTERM`/container stop. {@code drainAllRemaining()} is
     * synchronous and does not depend on the virtual-thread executor, so it is safe to run
     * directly on the Spring shutdown thread before the datasource/connection pool closes.
     */
    @PreDestroy
    public void onShutdown() {
        log.info("AsyncTimescaleBatchWriter shutting down: draining all remaining buffered ticks before exit "
                + "(bufferedCount={})", tickBatchBuffer.getBufferedCount());
        try {
            drainAllRemaining();
            log.info("AsyncTimescaleBatchWriter shutdown drain complete.");
        } catch (Exception e) {
            // Even on failure, persistBatchSafely() already spooled the batch to durable disk
            // or preserved it in the finite emergency buffer before throwing -- nothing here
            // silently discards ticks. Log loudly so an operator notices at shutdown time.
            log.error("AsyncTimescaleBatchWriter shutdown drain encountered a failure; any undrained "
                    + "ticks should already be durably spooled to disk (see preceding FAIL-STOP logs) "
                    + "and will be replayed by SpoolReplayEngine on next startup.", e);
        }
    }

    @Scheduled(fixedRateString = "${marketdata.buffer.flush-interval:1000}")
    public void scheduledFlush() {
        if (tickBatchBuffer.getBufferedCount() > 0) {
            triggerAsyncFlush();
        }
    }

    private void triggerAsyncFlush() {
        if (flushInProgress.compareAndSet(false, true)) {
            virtualThreadExecutor.execute(() -> {
                try {
                    List<TickEntity> batch;
                    while (!(batch = tickBatchBuffer.drainBatch()).isEmpty()) {
                        persistBatchSafely(batch);
                        if (!tickBatchBuffer.isReadyForSizeFlush()) {
                            break;
                        }
                    }
                } finally {
                    flushInProgress.set(false);
                }
            });
        }
    }

    private void persistBatchSafely(List<TickEntity> batch) {
        if (batch == null || batch.isEmpty()) {
            return;
        }
        long startNanos = System.nanoTime();
        try {
            int inserted = gateway == null ? tickRepository.batchInsertTicks(batch)
                    : gateway.persist(() -> tickRepository.batchInsertTicks(batch));
            long elapsedNanos = System.nanoTime() - startNanos;
            if (metricsFacade != null) {
                metricsFacade.recordStageLatency(STAGE_DB_BATCH_WRITE, elapsedNanos);
                // E1: running total of actually-committed rows, compared by the reconciliation
                // job against the persistence-listener's per-event count.
                metricsFacade.addDbInsertedTicks(inserted);
            }
            log.debug("Successfully persisted {} ticks to TimescaleDB in {}us", inserted, elapsedNanos / 1_000);
            // Checkpoint may only advance past ticks that are confirmed durable; the DB insert above
            // just committed, so it is now safe to record progress for this batch.
            checkpointManager.recordTicksProgress(batch);
        } catch (Exception e) {
            log.error("CRITICAL: Database batch write failed for {} ticks. Spooling to durable disk fallback...", batch.size(), e);
            boolean spooled = spoolBatchToDisk(batch);
            if (!spooled) {
                int preserved = tickBatchBuffer.requeueBatch(batch);
                tickBatchBuffer.setFailStopActive(true);
                if (preserved < batch.size()) {
                    log.error("FATAL FAIL-STOP: DB and both persistent disk spools failed, and finite emergency memory buffer exhausted ({}/{} records preserved)!",
                            preserved, batch.size());
                } else {
                    log.error("FAIL-STOP: DB and both persistent disk spools failed. Preserved {}/{} records in finite emergency buffer; ingestion halted until storage recovers.",
                            preserved, batch.size());
                }
                throw new IllegalStateException(
                        "FAIL-STOP: TimescaleDB batch write and both persistent disk spools failed (preserved "
                                + preserved + "/" + batch.size() + " records in finite emergency buffer)", e
                );
            }
            // DB insert failed, but the batch is now durably spooled to disk and will be replayed by
            // SpoolReplayEngine; it is safe to advance the checkpoint past these ticks.
            checkpointManager.recordTicksProgress(batch);
        }
    }

    public boolean spoolBatchToDisk(List<TickEntity> batch) {
        if (batch == null || batch.isEmpty()) {
            return true;
        }
        if (writeBatchToDirectory(batch, spoolDir)) {
            return true;
        }
        log.warn("Primary spool directory [{}] failed! Attempting secondary persistent emergency spool directory [{}]...",
                spoolDir, emergencySpoolDir);
        return writeBatchToDirectory(batch, emergencySpoolDir);
    }

    private boolean writeBatchToDirectory(List<TickEntity> batch, Path targetDirectory) {
        String baseName = "spool_" + Instant.now().toEpochMilli() + "_" + UUID.randomUUID();
        Path tempPath = targetDirectory.resolve(baseName + ".spool.tmp");
        Path finalPath = targetDirectory.resolve(baseName + ".spool");

        try {
            Files.createDirectories(targetDirectory);
            try (FileOutputStream fos = new FileOutputStream(tempPath.toFile());
                 BufferedWriter writer = new BufferedWriter(new OutputStreamWriter(fos, StandardCharsets.UTF_8))) {
                for (TickEntity entity : batch) {
                    writer.write(objectMapper.writeValueAsString(entity));
                    writer.newLine();
                }
                writer.flush();
                fos.getFD().sync();
            }
            Files.move(tempPath, finalPath, StandardCopyOption.ATOMIC_MOVE, StandardCopyOption.REPLACE_EXISTING);
            log.warn("Successfully spooled {} failed ticks to durable disk file: {}", batch.size(), finalPath);
            return true;
        } catch (Exception ex) {
            log.error("Failed to spool tick batch ({} records) to directory: {}", batch.size(), targetDirectory, ex);
            try {
                Files.deleteIfExists(tempPath);
            } catch (Exception ignored) {
            }
            return false;
        }
    }
}