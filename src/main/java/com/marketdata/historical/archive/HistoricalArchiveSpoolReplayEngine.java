package com.marketdata.historical.archive;

import com.fasterxml.jackson.databind.ObjectMapper;
import org.apache.kafka.clients.producer.ProducerRecord;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.beans.factory.annotation.Qualifier;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.scheduling.annotation.Scheduled;
import org.springframework.stereotype.Component;

import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.StandardCopyOption;
import java.util.ArrayList;
import java.util.List;
import java.util.stream.Stream;

/**
 * Periodically retries {@link HistoricalArchiveRecord} events that
 * {@link HistoricalArchiveEventPublisher} could not publish to Kafka and durably
 * spooled via {@link HistoricalArchiveSpooler} (finding G1).
 *
 * <p>Modeled directly on {@code SpoolReplayEngine}'s Kafka-directory replay: read each
 * spooled line, attempt to re-publish and wait for the broker ack, and only remove a
 * line from disk after that ack succeeds. A line that fails to replay is rewritten back
 * to the same file (atomic temp-then-move, exactly like {@code SpoolReplayEngine}) so it
 * is retried on the next scheduled run rather than lost -- per the mandate's explicit
 * instruction, a spooled record is never deleted before a successful Kafka
 * acknowledgement.</p>
 */
@Component
public class HistoricalArchiveSpoolReplayEngine {

    private static final Logger log = LoggerFactory.getLogger(HistoricalArchiveSpoolReplayEngine.class);

    private final HistoricalArchiveSpooler spooler;
    private final ObjectMapper objectMapper;
    private final KafkaTemplate<String, Object> durableKafkaTemplate;
    private final String archiveTopic;
    @org.springframework.beans.factory.annotation.Value("${marketdata.historical.archive.outbox.publish-ack-timeout-seconds:10}")
    private long timeoutSeconds=10;

    @Autowired
    public HistoricalArchiveSpoolReplayEngine(
            HistoricalArchiveSpooler spooler,
            ObjectMapper objectMapper,
            @Qualifier("durableKafkaTemplate") KafkaTemplate<String, Object> durableKafkaTemplate,
            com.marketdata.config.kafka.KafkaTopicProperties topicProperties
    ) {
        this.spooler = spooler;
        this.objectMapper = objectMapper;
        this.durableKafkaTemplate = durableKafkaTemplate;
        this.archiveTopic = topicProperties.historicalArchive();
    }

    @Scheduled(fixedDelayString = "${marketdata.historical.archive.spool-replay-interval-ms:60000}")
    public void replayOnSchedule() {
        replayAll();
    }

    /**
     * Replays every spooled historical-archive record. Public and synchronous (unlike
     * the fire-and-forget publish path) because this method is NOT on the backfill hot
     * path -- it only runs on its own schedule / from a test.
     */
    public HistoricalArchiveSpoolReplayResult replayAll() {
        // The legacy append/ack writer holds this same monitor. Never replace a
        // file with a stale read while another caller is extending its tail.
        synchronized (spooler) {
            return replayLocked();
        }
    }

    private HistoricalArchiveSpoolReplayResult replayLocked() {
        int filesProcessed = 0;
        long replayed = 0;
        long failed = 0;

        Path directory = spooler.spoolDirectory();
        if (!Files.exists(directory)) {
            return new HistoricalArchiveSpoolReplayResult(0, 0, 0);
        }

        try (Stream<Path> paths = Files.list(directory)) {
            List<Path> spoolFiles = paths
                    .filter(p -> p.toString().endsWith(".spool"))
                    .sorted()
                    .toList();

            for (Path file : spoolFiles) {
                filesProcessed++;
                List<String> remainingLines = new ArrayList<>();
                long replayedInFile = 0;
                long failedInFile = 0;

                List<String> lines;
                try {
                    lines = Files.readAllLines(file, StandardCharsets.UTF_8);
                } catch (Exception e) {
                    log.error("Failed to read historical archive spool file {}; leaving it untouched for the next attempt", file, e);
                    continue;
                }

                for (String line : lines) {
                    if (line.isBlank()) continue;
                    try {
                        replayLine(line);
                        replayedInFile++;
                    } catch (Exception e) {
                        failedInFile++;
                        remainingLines.add(line);
                        log.warn("Failed to replay spooled historical archive record from {}: {}", file.getFileName(), e.toString());
                    }
                }

                replayed += replayedInFile;
                failed += failedInFile;

                if (remainingLines.isEmpty()) {
                    try {
                        Files.deleteIfExists(file);
                        log.info("Successfully replayed and deleted historical archive spool file {} ({} record(s))",
                                file.getFileName(), replayedInFile);
                    } catch (Exception e) {
                        log.error("Replayed all records in {} but failed to delete the spool file afterwards", file, e);
                    }
                } else {
                    rewriteRemainingLinesAtomically(file, remainingLines);
                    log.warn("Retained {} un-replayed historical archive record(s) in spool file {}",
                            remainingLines.size(), file.getFileName());
                }
            }
        } catch (Exception e) {
            log.error("Error scanning historical archive spool directory: {}", directory, e);
        }

        return new HistoricalArchiveSpoolReplayResult(filesProcessed, replayed, failed);
    }

    private void replayLine(String line) throws Exception {
        var node=objectMapper.readTree(line);
        if (!node.path("volume").isIntegralNumber() || !node.path("volume").canConvertToLong())
            throw new IllegalArgumentException("Missing legacy volume");
        HistoricalArchiveRecord record = objectMapper.readValue(line, HistoricalArchiveRecord.class);
        record.checkCompletion();
        if (record.canonicalInstrumentId()==null || record.canonicalInstrumentId().isBlank()
                || record.provider()==null || record.provider().isBlank() || record.ingestedAt()==null
                || record.schemaVersion()<1 || record.schemaVersion()>HistoricalArchiveRecord.CURRENT_SCHEMA_VERSION)
            throw new IllegalArgumentException("Unqualified legacy archive identity");
        ProducerRecord<String, Object> producerRecord =
                new ProducerRecord<>(archiveTopic, record.canonicalInstrumentId(), record);
        // Synchronous .get(): only a confirmed broker ack justifies removing this line
        // from disk (mandate: never delete a spooled record before a successful Kafka
        // acknowledgement).
        producerRecord.headers().add("mbdc-candle-scope", "UNVERIFIED_V1".getBytes(java.nio.charset.StandardCharsets.US_ASCII));
        durableKafkaTemplate.send(producerRecord).get(timeoutSeconds,java.util.concurrent.TimeUnit.SECONDS);
    }

    private void rewriteRemainingLinesAtomically(Path targetFile, List<String> remainingLines) {
        try {
            Path tempFile = targetFile.resolveSibling(targetFile.getFileName().toString() + ".tmp");
            Files.write(tempFile, remainingLines, StandardCharsets.UTF_8);
            Files.move(tempFile, targetFile, StandardCopyOption.ATOMIC_MOVE, StandardCopyOption.REPLACE_EXISTING);
        } catch (Exception e) {
            log.error("Failed updating remaining lines for historical archive spool file {}", targetFile, e);
        }
    }

    public record HistoricalArchiveSpoolReplayResult(int filesProcessed, long eventsReplayed, long failedEvents) {
    }
}
