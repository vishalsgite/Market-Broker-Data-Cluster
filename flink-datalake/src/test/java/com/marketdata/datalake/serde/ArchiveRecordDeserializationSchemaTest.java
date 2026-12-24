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
}
