package com.marketdata.datalake.sink;

import com.marketdata.datalake.iceberg.HistoricalCandleIcebergSchema;
import com.marketdata.datalake.model.ArchiveCandleRecord;
import org.apache.flink.api.common.functions.MapFunction;
import org.apache.flink.api.common.typeinfo.TypeInformation;
import org.apache.flink.api.common.typeinfo.Types;
import org.apache.flink.api.java.typeutils.RowTypeInfo;
import org.apache.flink.table.api.DataTypes;
import org.apache.flink.table.api.TableSchema;
import org.apache.flink.types.Row;
import org.apache.iceberg.Schema;
import org.apache.iceberg.flink.FlinkSchemaUtil;

import java.util.Arrays;

/**
 * Flink {@link TableSchema} mirroring {@link
 * com.marketdata.datalake.iceberg.HistoricalCandleIcebergSchema#SCHEMA} field-for-field
 * and in the same order as {@link ArchiveRecordRowConverter#toRow}, required by
 * Iceberg's {@code FlinkSink.forRow(DataStream, TableSchema)} API.
 */
public final class ArchiveRowTableSchema {

    /**
     * {@link TypeInformation} for the {@code DataStream<Row>} feeding the Iceberg sink.
     *
     * <p>This is built directly from {@link Types} rather than derived from {@link #SCHEMA} via
     * {@code TableSchema.toRowType()}: Flink's legacy type-information converter cannot represent
     * {@code TIMESTAMP_WITH_LOCAL_TIME_ZONE} (its only reverse conversion target is {@link
     * java.time.Instant}, which the legacy converter does not support). {@link Types#INSTANT}
     * covers this directly and keeps the runtime row type fully explicit.
     */
    public static final TypeInformation<Row> ROW_TYPE_INFO = new RowTypeInfo(
            new TypeInformation[] {
                Types.STRING, Types.STRING, Types.STRING, Types.LONG, Types.STRING, Types.STRING,
                Types.STRING, Types.STRING, Types.INSTANT, Types.INSTANT, Types.BIG_DEC,
                Types.BIG_DEC, Types.BIG_DEC, Types.BIG_DEC, Types.LONG, Types.LONG, Types.STRING,
                Types.STRING, Types.INSTANT, Types.INT, Types.INT, Types.STRING, Types.STRING, Types.STRING
            },
            new String[] {
                "record_id", "canonical_instrument_id", "provider", "provider_instrument_token",
                "exchange", "segment", "trading_symbol", "candle_interval", "bucket_start_time",
                "bucket_end_time", "open", "high", "low", "close", "volume", "open_interest",
                "source_job_id", "source_chunk_id", "ingested_at", "schema_version", "archive_sequence",
                    "source_system", "known_at_iso", "ingested_at_iso"
            });

    public static final TableSchema SCHEMA = TableSchema.builder()
            .field("record_id", DataTypes.STRING().notNull())
            .field("canonical_instrument_id", DataTypes.STRING().notNull())
            .field("provider", DataTypes.STRING().notNull())
            .field("provider_instrument_token", DataTypes.BIGINT().notNull())
            .field("exchange", DataTypes.STRING().notNull())
            .field("segment", DataTypes.STRING().notNull())
            .field("trading_symbol", DataTypes.STRING().notNull())
            .field("candle_interval", DataTypes.STRING().notNull())
            .field("bucket_start_time", DataTypes.TIMESTAMP_WITH_LOCAL_TIME_ZONE(6).notNull())
            .field("bucket_end_time", DataTypes.TIMESTAMP_WITH_LOCAL_TIME_ZONE(6).notNull())
            .field("open", DataTypes.DECIMAL(18, 4).notNull())
            .field("high", DataTypes.DECIMAL(18, 4).notNull())
            .field("low", DataTypes.DECIMAL(18, 4).notNull())
            .field("close", DataTypes.DECIMAL(18, 4).notNull())
            .field("volume", DataTypes.BIGINT().notNull())
            .field("open_interest", DataTypes.BIGINT())
            .field("source_job_id", DataTypes.STRING().notNull())
            .field("source_chunk_id", DataTypes.STRING().notNull())
            .field("ingested_at", DataTypes.TIMESTAMP_WITH_LOCAL_TIME_ZONE(6).notNull())
            .field("schema_version", DataTypes.INT().notNull())
            .field("archive_sequence", DataTypes.INT())
            .field("source_system", DataTypes.STRING())
            .field("known_at_iso", DataTypes.STRING())
            .field("ingested_at_iso", DataTypes.STRING())
            .build();

    public record Projection(TableSchema schema, TypeInformation<Row> rowType,
                             MapFunction<ArchiveCandleRecord, Row> converter) {
    }

    /**
     * Match the writer to the Iceberg schema seen at job submission. Older archive
     * events have no value for additive optional columns, so write explicit nulls.
     */
    public static Projection projectTo(Schema tableSchema) {
        if (tableSchema.sameSchema(HistoricalCandleIcebergSchema.SCHEMA)) {
            return new Projection(SCHEMA, ROW_TYPE_INFO, ArchiveRecordRowConverter::toRow);
        }

        var expectedFields = HistoricalCandleIcebergSchema.SCHEMA.columns();
        var names = Arrays.asList(SCHEMA.getFieldNames());
        var evolved = FlinkSchemaUtil.toSchema(tableSchema);
        var builder = TableSchema.builder();
        var fields = tableSchema.columns();
        var types = new TypeInformation<?>[fields.size()];
        int[] sourcePositions = new int[fields.size()];

        for (var expected : expectedFields) {
            var actual = expected.fieldId() <= 21 ? tableSchema.findField(expected.fieldId())
                    : tableSchema.findField(expected.name());
            if (actual == null || !actual.name().equals(expected.name())
                    || !actual.type().equals(expected.type()) || actual.isRequired() && expected.isOptional()) {
                throw new IllegalArgumentException("Incompatible archive column: " + expected.name());
            }
        }
        for (int i = 0; i < fields.size(); i++) {
            var field = fields.get(i);
            int source = names.indexOf(field.name());
            sourcePositions[i] = source;
            if (source < 0) {
                if (field.isRequired()) {
                    throw new IllegalArgumentException("Archive events cannot supply required column: " + field.name());
                }
                builder.field(field.name(), evolved.getFieldDataType(i).orElseThrow());
                types[i] = Types.VOID;
            } else {
                builder.field(field.name(), SCHEMA.getFieldDataType(source).orElseThrow());
                types[i] = ((RowTypeInfo) ROW_TYPE_INFO).getTypeAt(source);
            }
        }
        return new Projection(builder.build(), new RowTypeInfo(types, evolved.getFieldNames()), record -> {
            var original = ArchiveRecordRowConverter.toRow(record);
            var row = new Row(sourcePositions.length);
            for (int i = 0; i < sourcePositions.length; i++) {
                if (sourcePositions[i] >= 0) {
                    row.setField(i, original.getField(sourcePositions[i]));
                }
            }
            return row;
        });
    }

    private ArchiveRowTableSchema() {
    }
}
