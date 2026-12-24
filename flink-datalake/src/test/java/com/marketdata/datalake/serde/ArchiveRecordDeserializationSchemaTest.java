package com.marketdata.datalake.serde;

import com.marketdata.datalake.model.ArchiveCandleRecord;
import org.apache.flink.util.Collector;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.junit.jupiter.api.Test;

import java.math.BigDecimal;
import java.nio.charset.StandardCharsets;
import java.time.Instant;
import java.util.ArrayList;
import java.util.List;
import java.util.UUID;

import static org.assertj.core.api.Assertions.assertThat;

class ArchiveRecordDeserializationSchemaTest {

    private final ArchiveRecordDeserializationSchema schema = new ArchiveRecordDeserializationSchema();

    @Test
    void deserializesValidJsonIntoRecord() throws Exception {
        ArchiveCandleRecord original = sampleRecord();
        byte[] json = ArchiveJsonMapper.get().writeValueAsBytes(original);
        ConsumerRecord<byte[], byte[]> consumerRecord =
                new ConsumerRecord<>("marketdata.historical.archive", 0, 10L, null, json);

        List<ParsedEnvelope> collected = collect(consumerRecord);

        assertThat(collected).hasSize(1);
        assertThat(collected.get(0).isValid()).isTrue();
        assertThat(collected.get(0).record().getCanonicalInstrumentId())
                .isEqualTo(original.getCanonicalInstrumentId());
    }

    @Test
    void routesMalformedJsonToDlq() throws Exception {
        byte[] garbage = "{not-valid-json".getBytes(StandardCharsets.UTF_8);
        ConsumerRecord<byte[], byte[]> consumerRecord =
                new ConsumerRecord<>("marketdata.historical.archive", 2, 7L, null, garbage);

        List<ParsedEnvelope> collected = collect(consumerRecord);

        assertThat(collected).hasSize(1);
        assertThat(collected.get(0).isValid()).isFalse();
        assertThat(collected.get(0).dlqEvent().getSourcePartition()).isEqualTo(2);
        assertThat(collected.get(0).dlqEvent().getSourceOffset()).isEqualTo(7L);
        assertThat(collected.get(0).dlqEvent().getRawPayload()).isEqualTo("{not-valid-json");
    }

    @Test
    void routesSemanticallyInvalidRecordToDlq() throws Exception {
        ArchiveCandleRecord invalid = sampleRecord();
        invalid.setVolume(-10L); // fails ArchiveRecordValidator
        byte[] json = ArchiveJsonMapper.get().writeValueAsBytes(invalid);
        ConsumerRecord<byte[], byte[]> consumerRecord =
                new ConsumerRecord<>("marketdata.historical.archive", 0, 1L, null, json);

        List<ParsedEnvelope> collected = collect(consumerRecord);

        assertThat(collected).hasSize(1);
        assertThat(collected.get(0).isValid()).isFalse();
        assertThat(collected.get(0).dlqEvent().getFailureReason()).contains("volume");
    }

    private List<ParsedEnvelope> collect(ConsumerRecord<byte[], byte[]> consumerRecord) {
        List<ParsedEnvelope> collected = new ArrayList<>();
        schema.deserialize(consumerRecord, new Collector<ParsedEnvelope>() {
            @Override
            public void collect(ParsedEnvelope record) {
                collected.add(record);
            }

            @Override
            public void close() {
                // no-op
            }
        });
        return collected;
    }

    private ArchiveCandleRecord sampleRecord() {
        ArchiveCandleRecord record = new ArchiveCandleRecord();
        record.setSchemaVersion(1);
        record.setRecordId(UUID.randomUUID().toString());
        record.setCanonicalInstrumentId(UUID.randomUUID().toString());
        record.setProvider("DHAN");
        record.setProviderInstrumentToken(987654L);
        record.setExchange("NSE");
        record.setSegment("EQ");
        record.setTradingSymbol("TCS");
        record.setInterval("DAY");
        Instant start = Instant.parse("2024-02-01T09:15:00Z");
        record.setBucketStartTime(start);
        record.setBucketEndTime(start.plusSeconds(86400));
        record.setOpen(new BigDecimal("3500.00"));
        record.setHigh(new BigDecimal("3550.00"));
        record.setLow(new BigDecimal("3490.00"));
        record.setClose(new BigDecimal("3510.00"));
        record.setVolume(500_000L);
        record.setOpenInterest(null);
        record.setSourceJobId(UUID.randomUUID().toString());
        record.setSourceChunkId(UUID.randomUUID().toString());
        record.setIngestedAt(Instant.now());
        record.setSourceSystem("s1-historical-backfill");
        return record;
    }

    @Test void missingQuantityAndLossyDecimalAreNotLegitimateZero() throws Exception {
        var json=ArchiveJsonMapper.get();
        var original=sampleRecord();
        var node=json.valueToTree(original);
        ((com.fasterxml.jackson.databind.node.ObjectNode)node).remove("volume");
        var absent=collect(new ConsumerRecord<>("archive",0,5L,null,json.writeValueAsBytes(node)));
        assertThat(absent.get(0).isValid()).isFalse();
        original.setVolume(0L);
        original.setOpenInterest(null);
        original.setKnownAt(Instant.parse("2026-02-01T04:30:01.123456789Z"));
        var valid=collect(new ConsumerRecord<>("archive",0,6L,null,json.writeValueAsBytes(original)));
        assertThat(valid.get(0).isValid()).isTrue();
        assertThat(valid.get(0).record().getKnownAt()).isEqualTo(original.getKnownAt());
        assertThat(valid.get(0).record().getOpenInterest()).isNull();
        original.setHigh(new BigDecimal("1000000.00001"));
        assertThat(collect(new ConsumerRecord<>("archive",0,7L,null,json.writeValueAsBytes(original)))
                .get(0).isValid()).isFalse();
    }

    @Test
    void prematureFinalBarMustNotEnterArchive() {
        var r = sampleRecord();
        r.setBucketEndTime(r.getBucketStartTime().plusSeconds(60));
        r.setInterval("ONE_MINUTE");
        r.setSourceSystem("S1-LIVE-NORMAL");
        r.setKnownAt(r.getBucketStartTime().plusSeconds(1));
        var result = com.marketdata.datalake.model.ArchiveRecordValidator.validate(r);
        System.out.println("C1 VALIDATE " + result);
        assertThat(result).isPresent();
    }

    @Test
    void exactCloseUnknownLegacyAndMalformedClock() throws Exception {
        var json = ArchiveJsonMapper.get();
        for (long duration : List.of(60L,180L,300L,600L,900L,1800L,3600L,86400L)) {
            var candle = sampleRecord();
            candle.setInterval(duration==86400 ? "DAY" : duration==3600 ? "1h" : (duration/60)+"m");
            var end = candle.getBucketStartTime().plusSeconds(duration);
            candle.setBucketEndTime(end);
            for (int shift : new int[]{-1,0,1}) {
                candle.setKnownAt(end.plusNanos(shift));
                var result = collect(new ConsumerRecord<>("archive",0,0,null,json.writeValueAsBytes(candle))).get(0);
                assertThat(result.isValid()).isEqualTo(shift>=0);
            }
            var raw = json.valueToTree(candle);
            var node = (com.fasterxml.jackson.databind.node.ObjectNode)raw;
            node.put("knownAt","not-a-clock");
            assertThat(collect(new ConsumerRecord<>("archive",0,0,null,json.writeValueAsBytes(node))).get(0).isValid()).isFalse();
            node.remove("knownAt");
            var old = collect(new ConsumerRecord<>("archive",0,0,null,json.writeValueAsBytes(node))).get(0);
            assertThat(old.isValid()).isTrue();
            assertThat(old.record().getKnownAt()).isNull();
        }
    }

    @Test
    void oneSecondDoesNotRepresentAnySupportedCandle() throws Exception {
        var accepted = new java.util.ArrayList<String>();
        for (String name : List.of("ONE_MINUTE", "MINUTE", "THREE_MINUTE", "FIVE_MINUTE",
                "TEN_MINUTE", "FIFTEEN_MINUTE", "THIRTY_MINUTE", "SIXTY_MINUTE", "DAY", "UNKNOWN")) {
            for (boolean known : List.of(true, false)) {
                var candle = sampleRecord();
                candle.setInterval(name);
                candle.setBucketEndTime(candle.getBucketStartTime().plusSeconds(1));
                candle.setKnownAt(known ? candle.getBucketStartTime().plusSeconds(2) : null);
                boolean valid = com.marketdata.datalake.model.ArchiveRecordValidator.validate(candle).isEmpty();
                var bytes = ArchiveJsonMapper.get().writeValueAsBytes(candle);
                boolean decoded = collect(new ConsumerRecord<>("archive", 0, 0L, null, bytes)).get(0).isValid();
                System.out.printf("D1 FLINK %s known=%s model=%s decoded=%s%n", name, known, valid, decoded);
                if (valid || decoded) accepted.add(name + "/" + known);
            }
        }
        assertThat(accepted).isEmpty();
    }

    @org.junit.jupiter.api.Test
    void intervalV1Compatibility() {
        var start = java.time.Instant.parse("2026-12-14T18:30:00Z");
        int count = 0;
        for (var line : java.util.List.of(
                "60 ONE_MINUTE MINUTE minute 1m", "180 THREE_MINUTE 3minute 3m",
                "300 FIVE_MINUTE 5minute 5m", "600 TEN_MINUTE 10minute 10m",
                "900 FIFTEEN_MINUTE 15minute 15m", "1800 THIRTY_MINUTE 30minute 30m",
                "3600 ONE_HOUR SIXTY_MINUTE 60minute 1h", "86400 ONE_DAY DAY day 1d")) {
            var vector = line.split(" ");
            var end = start.plusSeconds(Long.parseLong(vector[0]));
            for (int i = 1; i < vector.length; i++) {
                var frame = com.marketdata.datalake.derive.TimeFrame.declared(vector[i], "KITE");
                org.junit.jupiter.api.Assertions.assertTrue(frame.spans(start, end));
                org.junit.jupiter.api.Assertions.assertFalse(frame.spans(start, end.minusNanos(1)));
                org.junit.jupiter.api.Assertions.assertFalse(frame.spans(start, end.plusNanos(1)));
                count++;
            }
        }
        for (int m : new int[]{1, 5, 15, 60}) {
            var frame = com.marketdata.datalake.derive.TimeFrame.declared(String.valueOf(m), "DHAN");
            org.junit.jupiter.api.Assertions.assertTrue(frame.spans(start, start.plusSeconds(m * 60L)));
            org.junit.jupiter.api.Assertions.assertThrows(IllegalArgumentException.class,
                    () -> com.marketdata.datalake.derive.TimeFrame.declared(String.valueOf(m), "KITE"));
        }
        for (String invalid : new String[]{null, "", " ", "1M", "3", "3600", "UNKNOWN", "minute "}) {
            org.junit.jupiter.api.Assertions.assertThrows(IllegalArgumentException.class,
                    () -> com.marketdata.datalake.derive.TimeFrame.declared(invalid, "DHAN"));
        }
        var day = com.marketdata.datalake.derive.TimeFrame.ONE_DAY;
        var open = java.time.Instant.parse("2026-12-15T03:45:00Z");
        var midnight = java.time.Instant.parse("2026-12-15T18:30:00Z");
        org.junit.jupiter.api.Assertions.assertTrue(day.spans(open, midnight, "DHAN"));
        org.junit.jupiter.api.Assertions.assertFalse(day.spans(open, midnight, "KITE"));
        org.junit.jupiter.api.Assertions.assertFalse(day.spans(midnight.minusSeconds(1), midnight, "DHAN"));
        System.out.println("D1 VECTORS aliases=" + count + " dhan=4 invalid=8");
    }
}
