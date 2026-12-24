package com.marketdata.datalake.derive;

import com.marketdata.datalake.model.ArchiveCandleRecord;
import org.apache.iceberg.Schema;
import org.apache.iceberg.data.GenericRecord;
import org.apache.iceberg.data.Record;

import java.time.Instant;
import java.time.OffsetDateTime;
import java.time.ZoneOffset;
import java.util.UUID;

/**
 * Converts between the Iceberg generic data-model {@link Record} (the type {@code
 * IcebergGenerics.read}/{@code IcebergRowDeltaWriter} operate on) and the plain-Java
 * {@link ArchiveCandleRecord} / {@link DerivedCandle} types the derivation engine
 * operates on. Centralizes the {@link OffsetDateTime} (Iceberg's wire representation
 * for {@code timestamptz}) &lt;-&gt; {@link Instant} (this module's business-logic
 * representation) conversion in exactly one place.
 */
public final class IcebergArchiveRecordConverter {

    private IcebergArchiveRecordConverter() {
    }

    public static ArchiveCandleRecord toArchiveCandleRecord(Record row) {
        ArchiveCandleRecord r = new ArchiveCandleRecord();
        r.setSchemaVersion(asInt(row.getField("schema_version"), 1));
        r.setRecordId((String) row.getField("record_id"));
        r.setCanonicalInstrumentId((String) row.getField("canonical_instrument_id"));
        r.setProvider((String) row.getField("provider"));
        r.setProviderInstrumentToken(asLong(row.getField("provider_instrument_token")));
        r.setExchange((String) row.getField("exchange"));
        r.setSegment((String) row.getField("segment"));
        r.setTradingSymbol((String) row.getField("trading_symbol"));
        r.setInterval((String) row.getField("candle_interval"));
        r.setBucketStartTime(toInstant(row.getField("bucket_start_time")));
        r.setBucketEndTime(toInstant(row.getField("bucket_end_time")));
        r.setOpen((java.math.BigDecimal) row.getField("open"));
        r.setHigh((java.math.BigDecimal) row.getField("high"));
        r.setLow((java.math.BigDecimal) row.getField("low"));
        r.setClose((java.math.BigDecimal) row.getField("close"));
        r.setVolume(asLong(row.getField("volume")));
        Object oi = row.getField("open_interest");
        r.setOpenInterest(oi == null ? null : asLong(oi));
        r.setSourceJobId((String) row.getField("source_job_id"));
        r.setSourceChunkId((String) row.getField("source_chunk_id"));
        var exact = (String) row.getField("ingested_at_iso");
        r.setIngestedAt(exact == null ? toInstant(row.getField("ingested_at")) : Instant.parse(exact));
        r.setSourceSystem((String) row.getField("source_system"));
        var known = (String) row.getField("known_at_iso");
        if (known != null) r.setKnownAt(Instant.parse(known));
        Object seq = row.getField("archive_sequence");
        r.setArchiveSequence(seq == null ? null : (Integer) seq);
        return r;
    }

    public static Record toIcebergRecord(Schema schema, DerivedCandle candle, String sourceJobId, String sourceChunkId) {
        Record record = GenericRecord.create(schema);
        record.setField("record_id", candle.recordId());
        record.setField("canonical_instrument_id", candle.canonicalInstrumentId());
        record.setField("provider", candle.provider());
        record.setField("provider_instrument_token", candle.providerInstrumentToken());
        record.setField("exchange", candle.exchange());
        record.setField("segment", candle.segment());
        record.setField("trading_symbol", candle.tradingSymbol());
        record.setField("candle_interval", candle.timeFrame().getCode());
        record.setField("bucket_start_time", toOffsetDateTime(candle.bucketStartTime()));
        record.setField("bucket_end_time", toOffsetDateTime(candle.bucketEndTime()));
        record.setField("open", candle.open());
        record.setField("high", candle.high());
        record.setField("low", candle.low());
        record.setField("close", candle.close());
        record.setField("volume", candle.volume());
        record.setField("open_interest", candle.openInterest());
        record.setField("source_job_id", sourceJobId);
        record.setField("source_chunk_id", sourceChunkId);
        record.setField("ingested_at", OffsetDateTime.now(ZoneOffset.UTC));
        record.setField("schema_version", 2);
        // Partial includes missing constituents even when the nominal width is full.
        if (candle.partial()) record.setField("source_system", "S1-DERIVED-PARTIAL-V1");
        // Derived (non-live-corrected) candles start at sequence 0 ("never corrected since
        // creation", same convention as a fresh backfill row); re-running the same derivation
        // task is still idempotent regardless of this value because IcebergRowDeltaWriter#replace
        // keys its equality-delete on (canonical_instrument_id, candle_interval,
        // bucket_start_time), not on archive_sequence.
        record.setField("archive_sequence", 0);
        return record;
    }

    private static Instant toInstant(Object field) {
        if (field == null) {
            return null;
        }
        if (field instanceof OffsetDateTime odt) {
            return odt.toInstant();
        }
        if (field instanceof Instant instant) {
            return instant;
        }
        throw new IllegalArgumentException("Unsupported timestamp field type: " + field.getClass());
    }

    private static OffsetDateTime toOffsetDateTime(Instant instant) {
        return instant.atOffset(ZoneOffset.UTC);
    }

    private static long asLong(Object field) {
        if (field instanceof Long l) {
            return l;
        }
        if (field instanceof Integer i) {
            return i;
        }
        throw new IllegalArgumentException("Expected numeric field, got: " + field);
    }

    private static int asInt(Object field, int defaultValue) {
        if (field == null) {
            return defaultValue;
        }
        return (Integer) field;
    }

    /** Deterministic chunk id for provenance, derived from the task's identity, not random. */
    public static String deterministicChunkId(String canonicalInstrumentId, String tradingDate, String timeFrameCode) {
        String key = canonicalInstrumentId + '|' + tradingDate + '|' + timeFrameCode;
        return UUID.nameUUIDFromBytes(key.getBytes(java.nio.charset.StandardCharsets.UTF_8)).toString();
    }
}
