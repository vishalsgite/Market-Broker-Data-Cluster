package com.marketdata.datalake.iceberg;

import org.apache.iceberg.Schema;
import org.apache.iceberg.types.Types;

/**
 * Canonical Iceberg table schema for the historical candle data lake
 * ({@code historical.candles}). Field order and types here must stay consistent
 * with {@link com.marketdata.datalake.sink.ArchiveRecordRowConverter}, which
 * converts each {@code ArchiveCandleRecord} into a Flink {@code Row} in this exact
 * column order for {@code FlinkSink.forRow(...)}.
 *
 * <p>Prices use {@code decimal(18,4)}: BigDecimal end-to-end, never floating point,
 * per the platform-wide "no floating point for financial prices" rule (same
 * precision convention used by the canonical instrument/pricing models elsewhere
 * in S1). Timestamps use microsecond precision (6) to match {@code java.time.Instant}
 * truncated to micros, which is what the upstream JSON producer emits.</p>
 */
public final class HistoricalCandleIcebergSchema {

    public static final String NAMESPACE = "historical";
    public static final String TABLE_NAME = "candles";

    public static final Schema SCHEMA = new Schema(
            Types.NestedField.required(1, "record_id", Types.StringType.get()),
            Types.NestedField.required(2, "canonical_instrument_id", Types.StringType.get()),
            Types.NestedField.required(3, "provider", Types.StringType.get()),
            Types.NestedField.required(4, "provider_instrument_token", Types.LongType.get()),
            Types.NestedField.required(5, "exchange", Types.StringType.get()),
            Types.NestedField.required(6, "segment", Types.StringType.get()),
            Types.NestedField.required(7, "trading_symbol", Types.StringType.get()),
            Types.NestedField.required(8, "candle_interval", Types.StringType.get()),
            Types.NestedField.required(9, "bucket_start_time", Types.TimestampType.withZone()),
            Types.NestedField.required(10, "bucket_end_time", Types.TimestampType.withZone()),
            Types.NestedField.required(11, "open", Types.DecimalType.of(18, 4)),
            Types.NestedField.required(12, "high", Types.DecimalType.of(18, 4)),
            Types.NestedField.required(13, "low", Types.DecimalType.of(18, 4)),
            Types.NestedField.required(14, "close", Types.DecimalType.of(18, 4)),
            Types.NestedField.required(15, "volume", Types.LongType.get()),
            Types.NestedField.optional(16, "open_interest", Types.LongType.get()),
            Types.NestedField.required(17, "source_job_id", Types.StringType.get()),
            Types.NestedField.required(18, "source_chunk_id", Types.StringType.get()),
            Types.NestedField.required(19, "ingested_at", Types.TimestampType.withZone()),
            Types.NestedField.required(20, "schema_version", Types.IntegerType.get()),
            Types.NestedField.optional(21, "archive_sequence", Types.IntegerType.get()),
            Types.NestedField.optional(22, "source_system", Types.StringType.get()),
            Types.NestedField.optional(23, "known_at_iso", Types.StringType.get()),
            Types.NestedField.optional(24, "ingested_at_iso", Types.StringType.get())
    );

    private HistoricalCandleIcebergSchema() {
    }
}
