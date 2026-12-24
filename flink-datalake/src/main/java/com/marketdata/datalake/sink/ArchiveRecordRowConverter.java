package com.marketdata.datalake.sink;

import com.marketdata.datalake.model.ArchiveCandleRecord;
import org.apache.flink.types.Row;

/**
 * Converts an {@link ArchiveCandleRecord} into a Flink {@link Row} in the exact
 * column order of {@link com.marketdata.datalake.iceberg.HistoricalCandleIcebergSchema#SCHEMA},
 * for use with Iceberg's {@code FlinkSink.forRow(...)}.
 */
public final class ArchiveRecordRowConverter {

    private ArchiveRecordRowConverter() {
    }

    public static Row toRow(ArchiveCandleRecord record) {
        com.marketdata.datalake.model.ArchiveRecordValidator.validate(record)
                .ifPresent(reason -> { throw new IllegalArgumentException(reason); });
        Row row = new Row(24);
        row.setField(0, record.getRecordId());
        row.setField(1, record.getCanonicalInstrumentId());
        row.setField(2, record.getProvider());
        row.setField(3, record.getProviderInstrumentToken());
        row.setField(4, record.getExchange());
        row.setField(5, record.getSegment());
        row.setField(6, record.getTradingSymbol());
        row.setField(7, record.getInterval());
        row.setField(8, record.getBucketStartTime());
        row.setField(9, record.getBucketEndTime());
        row.setField(10, record.getOpen());
        row.setField(11, record.getHigh());
        row.setField(12, record.getLow());
        row.setField(13, record.getClose());
        row.setField(14, record.getVolume());
        row.setField(15, record.getOpenInterest());
        row.setField(16, record.getSourceJobId());
        row.setField(17, record.getSourceChunkId());
        row.setField(18, record.getIngestedAt());
        row.setField(19, record.getSchemaVersion());
        row.setField(20, record.getArchiveSequence());
        row.setField(21, record.getSourceSystem());
        row.setField(22, record.getKnownAt() == null ? null : record.getKnownAt().toString());
        row.setField(23, record.getIngestedAt().toString());
        return row;
    }
}
