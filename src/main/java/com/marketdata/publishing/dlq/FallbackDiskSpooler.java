package com.marketdata.publishing.dlq;

import com.fasterxml.jackson.databind.ObjectMapper;
import com.marketdata.publishing.model.MarketEventEnvelope;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.stereotype.Component;

import java.io.FileOutputStream;
import java.io.IOException;
import java.io.SyncFailedException;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.Paths;
import java.time.Instant;
import java.time.LocalDate;
import java.time.format.DateTimeFormatter;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicLong;
import java.util.concurrent.atomic.AtomicReference;

/**
 * Last-resort, durable-on-disk fallback for market events that could not be published
 * to Kafka. A write failure here means an event has nowhere left to go, so (per the
 * Phase 0-7 remediation D3 finding) a failure is never merely logged: it is
 * propagated to the caller as a {@link SpoolWriteException} and surfaced as a
 * critical, queryable health condition via {@link #lastWriteFailed()} /
 * {@link #lastFailureDetail()} so an operator or health indicator can alert on it
 * rather than silently losing the event.
 *
 * <p>Each append uses an explicit {@code fsync} ({@link java.io.FileDescriptor#sync()})
 * before returning so a successful call is a genuine durability guarantee (mirroring
 * the Rust sidecar's {@code DiskSpool::append}, which calls {@code file.sync_all()}
 * after every write), not merely a buffered OS write that could be lost on a crash.
 */
@Component
public class FallbackDiskSpooler {

    private static final Logger log = LoggerFactory.getLogger(FallbackDiskSpooler.class);

    private final Path spoolDirectory;
    private final ObjectMapper objectMapper;

    private final AtomicBoolean lastWriteFailed = new AtomicBoolean(false);
    private final AtomicReference<String> lastFailureDetail = new AtomicReference<>(null);
    private final AtomicLong consecutiveFailures = new AtomicLong(0);
    private final AtomicLong totalFailures = new AtomicLong(0);
    private final AtomicLong totalSuccesses = new AtomicLong(0);

    public FallbackDiskSpooler(
            @Value("${marketdata.publishing.fallback-spool-dir:/tmp/marketdata-spool}") String spoolDir,
            ObjectMapper objectMapper
    ) throws IOException {
        this.spoolDirectory = Paths.get(spoolDir);
        this.objectMapper = objectMapper;
        Files.createDirectories(this.spoolDirectory);
    }

    /**
     * Durably appends {@code envelope} to today's fallback spool file.
     *
     * @throws SpoolWriteException if the event could not be durably persisted (I/O
     *                              error, permission denied, disk full, etc.). This is
     *                              deliberately unchecked and propagated: a caller that
     *                              reached this last-resort path and still fails here
     *                              must treat the event as at risk of loss, not assume
     *                              it was recovered.
     */
    public synchronized <T> void spoolToFile(MarketEventEnvelope<T> envelope) {
        String dateSuffix = LocalDate.now().format(DateTimeFormatter.BASIC_ISO_DATE);
        Path targetFile = spoolDirectory.resolve("fallback-events-" + dateSuffix + ".spool");

        String json;
        try {
            json = objectMapper.writeValueAsString(envelope) + System.lineSeparator();
        } catch (Exception e) {
            // Serialization failure is as fatal as an I/O failure here: the event cannot
            // be recovered from this spool attempt either way.
            recordFailure("serialization", e);
            throw new SpoolWriteException("Failed to serialize event for emergency fallback disk spool", e);
        }

        // Identified ticks use immutable files. A reader can never remove an append
        // racing its own acknowledgement, nor see a partially written envelope.
        boolean identified = envelope.payload() instanceof com.marketdata.common.models.NormalizedTick tick
                && tick.wireObservation() != null && tick.wireObservation().delivery() != null;
        try {
            if (identified) {
                Path pending = Files.createTempFile(spoolDirectory, "tick-", ".pending");
                write(pending, json, false);
                Files.move(pending, pending.resolveSibling(pending.getFileName() + ".spool"),
                        java.nio.file.StandardCopyOption.ATOMIC_MOVE);
            } else {
                write(targetFile, json, true);
            }
        } catch (IOException e) {
            recordFailure("write", e);
            throw new SpoolWriteException("Failed to store emergency fallback event", e);
        }
        lastWriteFailed.set(false);
        consecutiveFailures.set(0);
        totalSuccesses.incrementAndGet();
    }

    private void write(Path targetFile, String json, boolean append) throws IOException {
        try (FileOutputStream fos = new FileOutputStream(targetFile.toFile(), append)) {
            fos.write(json.getBytes(StandardCharsets.UTF_8));
            fos.flush();
            try {
                fos.getFD().sync();
            } catch (SyncFailedException syncFailure) {
                // Data was written to the OS write buffer but durability to physical
                // storage could not be confirmed -- treat as a failure rather than
                // silently claiming a durable write occurred.
                recordFailure("fsync", syncFailure);
                throw new SpoolWriteException(
                        "Failed to fsync emergency fallback disk spool file " + targetFile, syncFailure);
            }
        }
    }

    private void recordFailure(String phase, Throwable cause) {
        lastWriteFailed.set(true);
        consecutiveFailures.incrementAndGet();
        totalFailures.incrementAndGet();
        lastFailureDetail.set(Instant.now() + " phase=" + phase + " cause=" + cause);
        log.error("FATAL: Failed to append event to emergency fallback disk spool! phase={}, consecutiveFailures={}",
                phase, consecutiveFailures.get(), cause);
    }

    /** True if the most recent {@link #spoolToFile} call failed (critical, alertable condition). */
    public boolean lastWriteFailed() {
        return lastWriteFailed.get();
    }

    public String lastFailureDetail() {
        return lastFailureDetail.get();
    }

    public long consecutiveFailures() {
        return consecutiveFailures.get();
    }

    public long totalFailures() {
        return totalFailures.get();
    }

    public long totalSuccesses() {
        return totalSuccesses.get();
    }
}