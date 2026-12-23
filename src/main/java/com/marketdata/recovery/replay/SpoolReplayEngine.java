package com.marketdata.recovery.replay;

import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.marketdata.config.kafka.KafkaTopicProperties;
import com.marketdata.observability.tracing.KafkaTraceHeaders;
import com.marketdata.persistence.entity.TickEntity;
import com.marketdata.persistence.repository.TimescaleTickRepository;
import com.marketdata.publishing.circuitbreaker.PublisherCircuitBreaker;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.beans.factory.annotation.Qualifier;
import org.springframework.beans.factory.annotation.Value;
import org.apache.kafka.clients.producer.ProducerRecord;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.stereotype.Component;

import java.io.BufferedReader;
import java.io.FileReader;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.Paths;
import java.nio.file.StandardCopyOption;
import java.time.Instant;
import java.util.ArrayList;
import java.util.List;
import java.util.stream.Stream;

@Component
public class SpoolReplayEngine {

    private static final Logger log = LoggerFactory.getLogger(SpoolReplayEngine.class);
    private static final String DEFAULT_EMERGENCY_SPOOL_DIR = "./var/spool/ticks-emergency";

    // Required in the Spring application. Standalone repository fixtures have no live context.
    @org.springframework.beans.factory.annotation.Autowired
    private com.marketdata.connectivity.ownership.LiveGatewayOwnership gateway;

    private final Path kafkaSpoolDirectory;
    private final Path dbSpoolDirectory;
    private final Path emergencyDbSpoolDirectory;
    private final ObjectMapper objectMapper;
    private final KafkaTemplate<String, Object> durableKafkaTemplate;
    private final PublisherCircuitBreaker circuitBreaker;
    private final KafkaTopicProperties topicProperties;
    private final TimescaleTickRepository tickRepository;

    @Autowired
    public SpoolReplayEngine(
            @Value("${marketdata.publishing.fallback-spool-dir:/tmp/marketdata-spool}") String kafkaSpoolDir,
            @Value("${marketdata.persistence.fallback-spool-dir:./var/spool/ticks}") String dbSpoolDir,
            @Value("${marketdata.persistence.emergency-spool-dir:./var/spool/ticks-emergency}") String emergencyDbSpoolDir,
            ObjectMapper objectMapper,
            @Qualifier("durableKafkaTemplate") KafkaTemplate<String, Object> durableKafkaTemplate,
            PublisherCircuitBreaker circuitBreaker,
            KafkaTopicProperties topicProperties,
            TimescaleTickRepository tickRepository
    ) {
        this.kafkaSpoolDirectory = Paths.get(kafkaSpoolDir);
        this.dbSpoolDirectory = Paths.get(dbSpoolDir);
        this.emergencyDbSpoolDirectory = Paths.get(emergencyDbSpoolDir);
        this.objectMapper = objectMapper;
        this.durableKafkaTemplate = durableKafkaTemplate;
        this.circuitBreaker = circuitBreaker;
        this.topicProperties = topicProperties;
        this.tickRepository = tickRepository;
    }

    public SpoolReplayEngine(
            String kafkaSpoolDir,
            String dbSpoolDir,
            ObjectMapper objectMapper,
            KafkaTemplate<String, Object> durableKafkaTemplate,
            PublisherCircuitBreaker circuitBreaker,
            KafkaTopicProperties topicProperties,
            TimescaleTickRepository tickRepository
    ) {
        this(
                kafkaSpoolDir,
                dbSpoolDir,
                DEFAULT_EMERGENCY_SPOOL_DIR,
                objectMapper,
                durableKafkaTemplate,
                circuitBreaker,
                topicProperties,
                tickRepository
        );
    }

    public synchronized SpoolReplayResult replayAllSpooledFiles(boolean deleteAfterReplay) {
        if (gateway != null) gateway.checkBatch();
        long totalReplayed = 0;
        long totalFailed = 0;
        int totalFiles = 0;

        // 1. Replay Kafka Publisher Spool -> Route to Kafka
        if (circuitBreaker.allowExecution() && Files.exists(kafkaSpoolDirectory)) {
            SpoolReplayResult kafkaResult = replayKafkaDirectory(kafkaSpoolDirectory, deleteAfterReplay);
            totalReplayed += kafkaResult.eventsReplayed();
            totalFailed += kafkaResult.failedEvents();
            totalFiles += kafkaResult.filesProcessed();
        } else if (!circuitBreaker.allowExecution()) {
            log.warn("Skipping Kafka spool replay: PublisherCircuitBreaker is OPEN.");
        }

        // 2. Replay Primary Database Writer Spool -> Route to TimescaleDB
        if (Files.exists(dbSpoolDirectory)) {
            SpoolReplayResult dbResult = replayDatabaseDirectory(dbSpoolDirectory, deleteAfterReplay);
            totalReplayed += dbResult.eventsReplayed();
            totalFailed += dbResult.failedEvents();
            totalFiles += dbResult.filesProcessed();
        }

        // 3. Replay Secondary Persistent Emergency Database Spool -> Route to TimescaleDB
        if (Files.exists(emergencyDbSpoolDirectory) && !emergencyDbSpoolDirectory.equals(dbSpoolDirectory)) {
            SpoolReplayResult emergencyResult = replayDatabaseDirectory(emergencyDbSpoolDirectory, deleteAfterReplay);
            totalReplayed += emergencyResult.eventsReplayed();
            totalFailed += emergencyResult.failedEvents();
            totalFiles += emergencyResult.filesProcessed();
        }

        return new SpoolReplayResult(totalFiles, totalReplayed, totalFailed, Instant.now());
    }

    private SpoolReplayResult replayKafkaDirectory(Path directory, boolean deleteAfterReplay) {
        int filesCount = 0;
        long replayed = 0;
        long failed = 0;

        try (Stream<Path> paths = Files.list(directory)) {
            List<Path> spoolFiles = paths
                    .filter(p -> p.toString().endsWith(".spool"))
                    .sorted()
                    .toList();

            for (Path file : spoolFiles) {
                filesCount++;
                List<String> failedLines = new ArrayList<>();

                try (BufferedReader reader = new BufferedReader(new FileReader(file.toFile(), StandardCharsets.UTF_8))) {
                    String line;
                    while ((line = reader.readLine()) != null) {
                        if (line.isBlank()) continue;
                        try {
                            processKafkaLine(line);
                            replayed++;
                        } catch (Exception e) {
                            failed++;
                            failedLines.add(line);
                            log.error("Failed to replay Kafka spooled line from {}", file.getFileName(), e);
                        }
                    }
                }

                if (failedLines.isEmpty() && deleteAfterReplay) {
                    if (gateway != null) gateway.checkBatch();
                    Files.deleteIfExists(file);
                    log.info("Successfully replayed and deleted Kafka spool file: {}", file.getFileName());
                } else if (!failedLines.isEmpty() && !file.getFileName().toString().endsWith(".pending.spool")) {
                    rewriteRemainingLinesAtomically(file, failedLines);
                    log.warn("Retained {} un-replayed lines in Kafka spool file: {}", failedLines.size(), file.getFileName());
                }
            }
        } catch (Exception e) {
            log.error("Error scanning Kafka spool directory: {}", directory, e);
        }

        return new SpoolReplayResult(filesCount, replayed, failed, Instant.now());
    }

    private void insertOwned(List<TickEntity> rows) {
        if (gateway == null) tickRepository.batchInsertTicks(rows);
        else gateway.persist(() -> tickRepository.batchInsertTicks(rows));
    }

    private SpoolReplayResult replayDatabaseDirectory(Path directory, boolean deleteAfterReplay) {
        int filesCount = 0;
        long replayed = 0;
        long failed = 0;

        try (Stream<Path> paths = Files.list(directory)) {
            List<Path> spoolFiles = paths
                    .filter(p -> p.toString().endsWith(".spool"))
                    .sorted()
                    .toList();

            for (Path file : spoolFiles) {
                filesCount++;
                List<String> allLines = Files.readAllLines(file, StandardCharsets.UTF_8);
                List<String> remainingLines = new ArrayList<>();
                List<TickEntity> currentBatch = new ArrayList<>(1000);
                List<String> currentBatchRawLines = new ArrayList<>(1000);
                boolean dbAborted = false;

                for (String line : allLines) {
                    if (line.isBlank()) continue;
                    if (dbAborted) {
                        remainingLines.add(line);
                        continue;
                    }
                    try {
                        TickEntity tick = objectMapper.readValue(line, TickEntity.class);
                        currentBatch.add(tick);
                        currentBatchRawLines.add(line);

                        if (currentBatch.size() >= 1000) {
                            insertOwned(currentBatch);
                            replayed += currentBatch.size();
                            currentBatch.clear();
                            currentBatchRawLines.clear();
                        }
                    } catch (Exception e) {
                        log.error("Failed to replay DB batch from {}", file.getFileName(), e);
                        failed += currentBatchRawLines.size() + 1;
                        remainingLines.addAll(currentBatchRawLines);
                        if (!currentBatchRawLines.contains(line)) {
                            remainingLines.add(line);
                        }
                        currentBatch.clear();
                        currentBatchRawLines.clear();
                        dbAborted = true;
                    }
                }

                if (!dbAborted && !currentBatch.isEmpty()) {
                    try {
                        insertOwned(currentBatch);
                        replayed += currentBatch.size();
                        currentBatch.clear();
                        currentBatchRawLines.clear();
                    } catch (Exception e) {
                        failed += currentBatchRawLines.size();
                        remainingLines.addAll(currentBatchRawLines);
                        log.error("Failed to flush final DB batch from spool file {}", file.getFileName(), e);
                    }
                }

                if (remainingLines.isEmpty() && deleteAfterReplay) {
                    if (gateway != null) gateway.checkBatch();
                    Files.deleteIfExists(file);
                    log.info("Successfully replayed and deleted DB spool file: {}", file.getFileName());
                } else if (!remainingLines.isEmpty()) {
                    rewriteRemainingLinesAtomically(file, remainingLines);
                    log.warn("Retained {} un-committed lines in DB spool file: {}", remainingLines.size(), file.getFileName());
                }
            }
        } catch (Exception e) {
            log.error("Error scanning DB spool directory: {}", directory, e);
        }

        return new SpoolReplayResult(filesCount, replayed, failed, Instant.now());
    }

    private void rewriteRemainingLinesAtomically(Path targetFile, List<String> remainingLines) {
        try {
            Path tempFile = targetFile.resolveSibling(targetFile.getFileName().toString() + ".tmp");
            Files.write(tempFile, remainingLines, StandardCharsets.UTF_8);
            if (gateway != null) gateway.checkBatch();
            Files.move(tempFile, targetFile, StandardCopyOption.ATOMIC_MOVE, StandardCopyOption.REPLACE_EXISTING);
        } catch (Exception e) {
            log.error("Failed updating remaining lines for spool file {}", targetFile, e);
        }
    }

    private void processKafkaLine(String line) throws Exception {
        JsonNode root = objectMapper.reader()
                .without(com.fasterxml.jackson.databind.cfg.JsonNodeFeature.STRIP_TRAILING_BIGDECIMAL_ZEROES)
                .with(com.fasterxml.jackson.databind.DeserializationFeature.USE_BIG_DECIMAL_FOR_FLOATS).readTree(line);
        JsonNode metadata = root.path("metadata");
        String tokenKey = metadata.isMissingNode()
                ? root.path("instrumentToken").asText("UNKNOWN")
                : metadata.path("instrumentToken").asText("UNKNOWN");
        String eventType = metadata.isMissingNode()
                ? "CANDLE_ONE_MINUTE"
                : metadata.path("eventType").asText("CANDLE_ONE_MINUTE");
        // Phase 3: replay must use the same canonical-id partition key the live publisher
        // would have used, falling back to the raw token only when no canonical id was
        // recorded at spool time (mirrors PartitionKeyResolver's live-path fallback).
        String canonicalId = metadata.path("canonicalInstrumentId").asText(null);
        String partitionKey = (canonicalId != null && !canonicalId.isBlank()) ? canonicalId : tokenKey;

        JsonNode delivery = root.at("/payload/wireObservation/delivery");
        boolean identified = "TICK_NORMALIZED".equals(eventType) && delivery.isObject();
        if (identified && (canonicalId == null || canonicalId.isBlank())) {
            String provider = delivery.path("provider").asText("");
            if (!provider.matches("[A-Z][A-Z0-9_]{0,31}") || "UNKNOWN".equals(tokenKey))
                throw new IllegalStateException("Missing tick partition identity");
            partitionKey = provider.toLowerCase(java.util.Locale.ROOT) + ":" + tokenKey;
        }
        String targetTopic = resolveTopic(eventType);
        // The quarantine DLQ's normal (non-spooled) publish path sends the raw
        // QuarantineEnvelope itself, not a metadata-wrapped envelope -- replay must
        // preserve that exact wire shape rather than the wrapper used only to carry
        // routing metadata through the spool file.
        Object replayValue = "QUALITY_QUARANTINE".equals(eventType) && !root.path("payload").isMissingNode()
                ? root.path("payload")
                : root;
        ProducerRecord<String, Object> record = new ProducerRecord<>(targetTopic, partitionKey, replayValue);
        KafkaTraceHeaders.add(record.headers(), metadata.path("traceId").asText(null));
        if (gateway != null) gateway.checkBatch();
        var acknowledgement = durableKafkaTemplate.send(record).get();
        if (identified && (acknowledgement == null || acknowledgement.getRecordMetadata() == null
                || acknowledgement.getRecordMetadata().offset() < 0))
            throw new IllegalStateException("Unconfirmed spool replay");
    }

    private String resolveTopic(String eventType) {
        return switch (eventType) {
            case "TICK_NORMALIZED" -> topicProperties.normalizedTicks();
            case "CANDLE_FIVE_MINUTE" -> topicProperties.candles5m();
            case "CANDLE_FIFTEEN_MINUTE" -> topicProperties.candles15m();
            case "SYSTEM_MARKET_STATE" -> topicProperties.systemEvents();
            case "QUALITY_QUARANTINE" -> topicProperties.qualityDlq();
            default -> topicProperties.candles1m();
        };
    }
}