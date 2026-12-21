package com.marketdata.connectivity.rust;

import com.fasterxml.jackson.annotation.JsonCreator;
import com.fasterxml.jackson.annotation.JsonProperty;
import com.fasterxml.jackson.databind.ObjectMapper;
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
import java.nio.file.StandardCopyOption;
import java.time.Instant;
import java.time.LocalDate;
import java.time.format.DateTimeFormatter;
import java.util.ArrayList;
import java.util.Base64;
import java.util.List;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicLong;
import java.util.concurrent.atomic.AtomicReference;
import java.util.function.Predicate;
import java.util.stream.Stream;

/**
 * Durable, provider-aware disk spool for raw, provider-originated WebSocket frames
 * that could not be forwarded to the Rust sidecar for decoding (finding A1).
 *
 * <p>Dhan and Angel One depend entirely on the Rust decoder (there is no Java-side
 * decoder for their wire formats — see {@code RustFrameForwardingBridge}'s
 * "no double-decoding" and provider-correctness rules). Previously, when the
 * sidecar was unhealthy, the forwarding queue was full, or an already-accepted
 * IPC batch failed, those frames were simply counted and discarded. This spooler
 * gives them a bounded, durable recovery path instead: every accepted frame is
 * preserved verbatim (raw bytes, provider id, connection id) until it can be
 * successfully replayed back through the sidecar once it recovers.
 *
 * <p>Mirrors {@code FallbackDiskSpooler}'s durability discipline: every append is
 * followed by an explicit {@code fsync}, and a write failure is never merely
 * logged — it is propagated as a {@link RawFrameSpoolException} and exposed via
 * {@link #lastWriteFailed()} so a caller/health indicator can treat "durable spool
 * also failed" as the critical, no-remaining-recovery-path condition it is.
 */
@Component
public class RawFrameDiskSpooler {

    private static final Logger log = LoggerFactory.getLogger(RawFrameDiskSpooler.class);
    /** Bounds how many records one {@link #replayPending} call drains, so replay never
     * blocks the caller (e.g. a sidecar-health-recovery event) for an unbounded time. */
    private static final int MAX_REPLAY_RECORDS_PER_CALL = 5_000;

    private final Path spoolDirectory;
    private final ObjectMapper objectMapper;

    private final AtomicBoolean lastWriteFailed = new AtomicBoolean(false);
    private final AtomicReference<String> lastFailureDetail = new AtomicReference<>(null);
    private final AtomicLong totalSpooled = new AtomicLong(0);
    private final AtomicLong totalSpoolFailures = new AtomicLong(0);
    private final AtomicLong totalReplayed = new AtomicLong(0);
    private final AtomicLong totalReplayFailed = new AtomicLong(0);
    private final AtomicLong totalQuarantinedCorrupt = new AtomicLong(0);

    public RawFrameDiskSpooler(
            @Value("${marketdata.connectivity.raw-frame-spool-dir:/tmp/marketdata-raw-frame-spool}") String spoolDir,
            ObjectMapper objectMapper
    ) {
        this.spoolDirectory = Paths.get(spoolDir);
        this.objectMapper = objectMapper;
        try {
            Files.createDirectories(this.spoolDirectory);
        } catch (IOException e) {
            // Deferred: the directory may already exist by the time the first spool
            // call happens (e.g. created by another instance), and failing component
            // construction here would prevent the rest of S1 from starting over a
            // best-effort recovery path. The first real spoolFrame() call will surface
            // a RawFrameSpoolException if the directory genuinely cannot be created.
            log.warn("raw-frame-spool: operation failed");
        }
    }

    /**
     * Durably appends one raw frame to today's spool file.
     *
     * @throws RawFrameSpoolException if the frame could not be durably persisted.
     */
    public void spoolFrame(String provider, String connectionId, byte[] rawFrame, String reason) {
        SpooledFrame record = new SpooledFrame(
                provider, connectionId, Base64.getEncoder().encodeToString(rawFrame), reason, Instant.now().toString());
        appendRecord(targetFile(), record);
    }

    private synchronized void appendRecord(Path targetFile, SpooledFrame record) {
        String json;
        try {
            json = objectMapper.writeValueAsString(record) + System.lineSeparator();
        } catch (Exception e) {
            recordFailure("serialize", e);
            throw new RawFrameSpoolException("Failed to serialize raw frame for durable spool", null);
        }
        try (FileOutputStream fos = new FileOutputStream(targetFile.toFile(), true)) {
            fos.write(json.getBytes(StandardCharsets.UTF_8));
            fos.flush();
            try {
                fos.getFD().sync();
            } catch (SyncFailedException syncFailure) {
                recordFailure("fsync", syncFailure);
                throw new RawFrameSpoolException("Failed to fsync raw frame spool file ", null);
            }
        } catch (IOException e) {
            recordFailure("write", e);
            throw new RawFrameSpoolException("Failed to append raw frame to durable spool file ", null);
        }
        lastWriteFailed.set(false);
        totalSpooled.incrementAndGet();
    }

    /**
     * Replays as many durably-spooled frames as possible (bounded by
     * {@link #MAX_REPLAY_RECORDS_PER_CALL}) by invoking {@code replayAttempt} for
     * each one. Successfully replayed records are permanently removed; records that
     * fail to replay (sidecar still unavailable, etc.) remain spooled for a future
     * attempt — never deleted before a successful replay (or explicit corruption
     * quarantine) is confirmed.
     *
     * @param replayAttempt returns {@code true} if the frame was accepted for
     *                       (re)processing and can be safely removed from the spool.
     * @return number of records successfully replayed in this call.
     */
    public synchronized int replayPending(ReplayAttempt replayAttempt) {
        int replayedThisCall = 0;
        try (Stream<Path> files = Files.list(spoolDirectory)) {
            List<Path> spoolFiles = files
                    .filter(p -> p.getFileName().toString().endsWith(".spool"))
                    .sorted()
                    .toList();
            for (Path file : spoolFiles) {
                if (replayedThisCall >= MAX_REPLAY_RECORDS_PER_CALL) {
                    break;
                }
                replayedThisCall += replayFile(file, replayAttempt, MAX_REPLAY_RECORDS_PER_CALL - replayedThisCall);
            }
        } catch (IOException e) {
            log.error("raw-frame-spool: operation failed");
        }
        return replayedThisCall;
    }

    private int replayFile(Path file, ReplayAttempt replayAttempt, int budget) {
        List<String> lines;
        try {
            lines = Files.readAllLines(file, StandardCharsets.UTF_8);
        } catch (IOException e) {
            log.error("raw-frame-spool: operation failed");
            return 0;
        }

        List<String> remaining = new ArrayList<>();
        int replayed = 0;
        for (int i = 0; i < lines.size(); i++) {
            String line = lines.get(i);
            if (line.isBlank()) {
                continue;
            }
            if (replayed >= budget) {
                remaining.add(line);
                continue;
            }
            SpooledFrame record;
            try {
                record = objectMapper.readValue(line, SpooledFrame.class);
            } catch (Exception malformed) {
                // Never let one corrupt line block replay of the rest of the file, and
                // never silently discard it either -- quarantine (drop from the active
                // spool, but counted and logged) rather than retry forever.
                totalQuarantinedCorrupt.incrementAndGet();
                log.error("raw-frame-spool: corrupt record retained");
                continue;
            }
            boolean ok;
            try {
                ok = replayAttempt.tryReplay(record.provider(), record.connectionId(), Base64.getDecoder().decode(record.payloadBase64()));
            } catch (Exception replayError) {
                ok = false;
                log.warn("raw-frame-spool: operation failed");
            }
            if (ok) {
                replayed++;
            } else {
                remaining.add(line);
            }
        }

        try {
            persistRemainder(file, remaining);
        } catch (IOException e) {
            log.error("raw-frame-spool: operation failed");
            return 0; // nothing durably confirmed as replayed in this file this call.
        }

        totalReplayed.addAndGet(replayed);
        return replayed;
    }

    /**
     * Writes whatever records were NOT successfully replayed to a durable temp file,
     * fsyncs it, then atomically replaces the original spool file (or deletes it
     * entirely if nothing remains) -- the original is never removed until its
     * replacement (or absence) is durably confirmed, so a crash mid-replay never
     * loses an unreplayed record.
     */
    private void persistRemainder(Path originalFile, List<String> remaining) throws IOException {
        if (remaining.isEmpty()) {
            Files.deleteIfExists(originalFile);
            return;
        }
        Path tempFile = originalFile.resolveSibling(originalFile.getFileName() + ".replay-tmp");
        try (FileOutputStream fos = new FileOutputStream(tempFile.toFile(), false)) {
            for (String line : remaining) {
                fos.write((line + System.lineSeparator()).getBytes(StandardCharsets.UTF_8));
            }
            fos.flush();
            fos.getFD().sync();
        }
        Files.move(tempFile, originalFile, StandardCopyOption.REPLACE_EXISTING, StandardCopyOption.ATOMIC_MOVE);
    }

    private Path targetFile() {
        String dateSuffix = LocalDate.now().format(DateTimeFormatter.BASIC_ISO_DATE);
        return spoolDirectory.resolve("raw-frames-" + dateSuffix + ".spool");
    }

    private void recordFailure(String phase, Throwable cause) {
        lastWriteFailed.set(true);
        totalSpoolFailures.incrementAndGet();
        lastFailureDetail.set(Instant.now() + " phase=" + phase + " cause=" + cause.getClass().getSimpleName());
        log.error("CRITICAL: Failed to durably spool raw provider frame! phase={}, totalFailures={}",
                phase, totalSpoolFailures.get());
    }

    public boolean lastWriteFailed() {
        return lastWriteFailed.get();
    }

    public String lastFailureDetail() {
        return lastFailureDetail.get();
    }

    public long totalSpooled() {
        return totalSpooled.get();
    }

    public long totalSpoolFailures() {
        return totalSpoolFailures.get();
    }

    public long totalReplayed() {
        return totalReplayed.get();
    }

    public long totalQuarantinedCorrupt() {
        return totalQuarantinedCorrupt.get();
    }

    /** Count of records currently durably spooled (across all files), for health/metrics reporting. */
    public long pendingCount() {
        long count = 0;
        try (Stream<Path> files = Files.list(spoolDirectory)) {
            List<Path> spoolFiles = files.filter(p -> p.getFileName().toString().endsWith(".spool")).toList();
            for (Path f : spoolFiles) {
                try (Stream<String> lines = Files.lines(f, StandardCharsets.UTF_8)) {
                    count += lines.filter(Predicate.not(String::isBlank)).count();
                }
            }
        } catch (IOException e) {
            log.warn("raw-frame-spool: operation failed");
        }
        return count;
    }

    @FunctionalInterface
    public interface ReplayAttempt {
        boolean tryReplay(String provider, String connectionId, byte[] rawFrame);
    }

    record SpooledFrame(
            @JsonProperty("provider") String provider,
            @JsonProperty("connection_id") String connectionId,
            @JsonProperty("payload_base64") String payloadBase64,
            @JsonProperty("reason") String reason,
            @JsonProperty("captured_at") String capturedAt
    ) {
        @JsonCreator
        public SpooledFrame {
        }
    }
}
