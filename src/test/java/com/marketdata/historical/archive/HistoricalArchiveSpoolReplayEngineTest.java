package com.marketdata.historical.archive;

import com.fasterxml.jackson.databind.ObjectMapper;
import com.marketdata.config.kafka.KafkaTopicProperties;
import org.apache.kafka.clients.producer.ProducerRecord;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.kafka.support.SendResult;

import java.math.BigDecimal;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.time.Instant;
import java.util.List;
import java.util.UUID;
import java.util.concurrent.CompletableFuture;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

/**
 * Regression tests for finding G1: {@link HistoricalArchiveSpoolReplayEngine} must
 * re-publish spooled historical archive records and must never delete a spooled record
 * before a successful Kafka acknowledgement (mandate instruction #7, applied here by
 * direct analogy to the Rust spool replay requirement).
 */
@SuppressWarnings("unchecked")
class HistoricalArchiveSpoolReplayEngineTest {

    @TempDir
    Path tempDir;

    private final ObjectMapper objectMapper = new ObjectMapper().findAndRegisterModules();
    private final KafkaTopicProperties topicProperties =
            new KafkaTopicProperties("ticks", "1m", "dlq", "events");

    @Test
    void replaysSpooledRecordAndDeletesFileOnlyAfterSuccessfulAck() throws Exception {
        Path spoolDir = tempDir.resolve("archive-spool");
        HistoricalArchiveSpooler spooler = new HistoricalArchiveSpooler(spoolDir.toString(), objectMapper);
        HistoricalArchiveRecord record = record();
        assertTrue(spooler.spool(record));
        Path spoolFile;
        try (var files = Files.list(spoolDir)) {
            spoolFile = files.filter(p -> p.toString().endsWith(".spool")).findFirst().orElseThrow();
        }

        KafkaTemplate<String, Object> kafkaTemplate = mock(KafkaTemplate.class);
        SendResult<String, Object> sendResult = mock(SendResult.class);
        when(kafkaTemplate.send(any(ProducerRecord.class)))
                .thenReturn(CompletableFuture.completedFuture(sendResult));

        HistoricalArchiveSpoolReplayEngine replayEngine = new HistoricalArchiveSpoolReplayEngine(
                spooler, objectMapper, kafkaTemplate, topicProperties);

        var result = replayEngine.replayAll();

        assertEquals(1, result.eventsReplayed());
        assertEquals(0, result.failedEvents());
        assertFalse(Files.exists(spoolFile), "spool file must be deleted only after a successful Kafka ack");
        verify(kafkaTemplate).send(any(ProducerRecord.class));
    }

    @Test
    void retainsSpooledRecordOnDiskWhenReplayFailsAndNeverDeletesBeforeAck() throws Exception {
        Path spoolDir = tempDir.resolve("archive-spool-fail");
        HistoricalArchiveSpooler spooler = new HistoricalArchiveSpooler(spoolDir.toString(), objectMapper);
        assertTrue(spooler.spool(record()));
        Path spoolFile;
        try (var files = Files.list(spoolDir)) {
            spoolFile = files.filter(p -> p.toString().endsWith(".spool")).findFirst().orElseThrow();
        }
        String originalContent = Files.readString(spoolFile, StandardCharsets.UTF_8);

        KafkaTemplate<String, Object> kafkaTemplate = mock(KafkaTemplate.class);
        CompletableFuture<SendResult<String, Object>> failed = new CompletableFuture<>();
        failed.completeExceptionally(new RuntimeException("kafka still unavailable"));
        when(kafkaTemplate.send(any(ProducerRecord.class))).thenReturn(failed);

        HistoricalArchiveSpoolReplayEngine replayEngine = new HistoricalArchiveSpoolReplayEngine(
                spooler, objectMapper, kafkaTemplate, topicProperties);

        var result = replayEngine.replayAll();

        assertEquals(0, result.eventsReplayed());
        assertEquals(1, result.failedEvents());
        assertTrue(Files.exists(spoolFile), "a record must never be deleted before a successful Kafka ack");
        assertEquals(originalContent.strip(), Files.readString(spoolFile, StandardCharsets.UTF_8).strip());
    }

    @Test
    void replayingMultipleLinesRetainsOnlyTheFailedOnes() throws Exception {
        Path spoolDir = tempDir.resolve("archive-spool-mixed");
        HistoricalArchiveSpooler spooler = new HistoricalArchiveSpooler(spoolDir.toString(), objectMapper);
        HistoricalArchiveRecord ok = record();
        HistoricalArchiveRecord bad = record();
        assertTrue(spooler.spool(ok));
        assertTrue(spooler.spool(bad));
        Path spoolFile;
        try (var files = Files.list(spoolDir)) {
            spoolFile = files.filter(p -> p.toString().endsWith(".spool")).findFirst().orElseThrow();
        }

        KafkaTemplate<String, Object> kafkaTemplate = mock(KafkaTemplate.class);
        SendResult<String, Object> sendResult = mock(SendResult.class);
        CompletableFuture<SendResult<String, Object>> failedFuture = new CompletableFuture<>();
        failedFuture.completeExceptionally(new RuntimeException("still down"));
        when(kafkaTemplate.send(any(ProducerRecord.class)))
                .thenAnswer(invocation -> {
                    ProducerRecord<String, Object> pr = invocation.getArgument(0);
                    HistoricalArchiveRecord value = (HistoricalArchiveRecord) pr.value();
                    return value.recordId().equals(ok.recordId())
                            ? CompletableFuture.completedFuture(sendResult)
                            : failedFuture;
                });

        HistoricalArchiveSpoolReplayEngine replayEngine = new HistoricalArchiveSpoolReplayEngine(
                spooler, objectMapper, kafkaTemplate, topicProperties);

        var result = replayEngine.replayAll();

        assertEquals(1, result.eventsReplayed());
        assertEquals(1, result.failedEvents());
        assertTrue(Files.exists(spoolFile));
        List<String> remaining = Files.readAllLines(spoolFile, StandardCharsets.UTF_8);
        assertEquals(1, remaining.size());
        assertTrue(remaining.get(0).contains(bad.recordId().toString()));
    }

    private HistoricalArchiveRecord record() {
        Instant now = Instant.now();
        return new HistoricalArchiveRecord(
                HistoricalArchiveRecord.CURRENT_SCHEMA_VERSION,
                UUID.randomUUID(),
                UUID.randomUUID().toString(),
                "KITE",
                738561L,
                "NSE",
                "EQ",
                "RELIANCE",
                "MINUTE",
                now.minusSeconds(60),
                now,
                new BigDecimal("2500.00"),
                new BigDecimal("2550.00"),
                new BigDecimal("2490.00"),
                new BigDecimal("2510.00"),
                1000L,
                null,
                UUID.randomUUID(),
                UUID.randomUUID(),
                now,
                HistoricalArchiveRecord.SOURCE_SYSTEM_HISTORICAL_BACKFILL,
                0
        );
    }

    @Test
    void damagedEntryDoesNotEraseNeighboursOrDisappearOnRetry() throws Exception {
        var spool = new HistoricalArchiveSpooler(tempDir.toString(),objectMapper);
        var original = record();
        assertTrue(spool.spool(original));
        Path file;
        try (var files = Files.list(tempDir)) {
            file = files.filter(p -> p.toString().endsWith(".spool")).findFirst().orElseThrow();
        }
        Files.writeString(file,"{truncated\n",java.nio.file.StandardOpenOption.APPEND);
        assertTrue(spool.spool(record()));
        KafkaTemplate<String,Object> kafka = mock(KafkaTemplate.class);
        when(kafka.send(any(ProducerRecord.class))).thenReturn(CompletableFuture.completedFuture(mock(SendResult.class)));
        var engine = new HistoricalArchiveSpoolReplayEngine(spool,objectMapper,kafka,topicProperties);
        var result = engine.replayAll();
        assertEquals(2,result.eventsReplayed());
        assertEquals(1,result.failedEvents());
        assertEquals(1,engine.replayAll().failedEvents());
        assertEquals(java.util.List.of("{truncated"),Files.readAllLines(file));
        verify(kafka,org.mockito.Mockito.times(2)).send(any(ProducerRecord.class));
        System.out.println("A2 SPOOL 2,1,1,0");
    }
}
