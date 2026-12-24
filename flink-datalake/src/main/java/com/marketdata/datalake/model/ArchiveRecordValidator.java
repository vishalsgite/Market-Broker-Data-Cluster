package com.marketdata.datalake.model;

import java.util.Optional;

/**
 * Independent Flink-side re-validation of each archive record before it is written
 * to Parquet/Iceberg (Phase 7 mandate section 2: "Data validation and
 * transformation"). This deliberately does not trust the upstream Java producer:
 * even though {@code HistoricalCandleRecord}'s canonical constructor already
 * enforces OHLC/volume invariants at the S1 side, a record could still arrive here
 * corrupted in transit, with an unexpected/future schema version, or with a field
 * dropped by an intermediate hop - any of those must route to the dead-letter
 * topic, never silently into the data lake with bad values.
 */
public final class ArchiveRecordValidator {

    private ArchiveRecordValidator() {
    }

    /**
     * @return empty if {@code record} is valid and safe to write to Iceberg, or a
     *         human-readable rejection reason otherwise.
     */
    public static Optional<String> validate(ArchiveCandleRecord record) {
        if (record.getSchemaVersion() <= 0) {
            return Optional.of("missing or non-positive schemaVersion");
        }
        if (record.getSchemaVersion() > 2) {
            return Optional.of("unsupported schemaVersion " + record.getSchemaVersion() + " (this job only understands versions 1-2)");
        }
        if (isBlank(record.getCanonicalInstrumentId())) {
            return Optional.of("missing canonicalInstrumentId (never archiving unmapped instruments)");
        }
        if (isBlank(record.getProvider())) {
            return Optional.of("missing provider");
        }
        if (record.getProviderInstrumentToken() <= 0) {
            return Optional.of("providerInstrumentToken must be positive");
        }
        if (isBlank(record.getExchange()) || isBlank(record.getSegment()) || isBlank(record.getTradingSymbol())) {
            return Optional.of("missing exchange/segment/tradingSymbol");
        }
        if (isBlank(record.getInterval())) {
            return Optional.of("missing interval");
        }
        if (record.getBucketStartTime() == null || record.getBucketEndTime() == null) {
            return Optional.of("missing bucketStartTime/bucketEndTime");
        }
        if (!record.getBucketEndTime().isAfter(record.getBucketStartTime())) {
            return Optional.of("bucketEndTime must be after bucketStartTime");
        }
        if (record.getOpen() == null || record.getHigh() == null || record.getLow() == null || record.getClose() == null) {
            return Optional.of("missing OHLC field(s)");
        }
        if (record.getOpen().signum() < 0 || record.getHigh().signum() < 0
                || record.getLow().signum() < 0 || record.getClose().signum() < 0) {
            return Optional.of("negative OHLC price");
        }
        if (record.getHigh().compareTo(record.getOpen()) < 0 || record.getHigh().compareTo(record.getClose()) < 0
                || record.getHigh().compareTo(record.getLow()) < 0
                || record.getLow().compareTo(record.getOpen()) > 0 || record.getLow().compareTo(record.getClose()) > 0) {
            return Optional.of("invalid OHLC relationship (high must be >= open/low/close; low must be <= open/close)");
        }
        if (record.getIngestedAt() == null) return Optional.of("missing archive ingestion time");
        if (record.getIngestedAt().isBefore(record.getBucketEndTime())
                || record.getKnownAt() != null && (record.getKnownAt().isBefore(record.getBucketEndTime())
                    || record.getKnownAt().isAfter(record.getIngestedAt()))) {
            return Optional.of("invalid completed candle chronology");
        }
        if (record.getKnownAt() != null) {
            long seconds = switch (record.getInterval()) {
                case "ONE_MINUTE", "MINUTE", "1m" -> 60;
                case "THREE_MINUTE", "3m" -> 180;
                case "FIVE_MINUTE", "5m" -> 300;
                case "TEN_MINUTE", "10m" -> 600;
                case "FIFTEEN_MINUTE", "15m" -> 900;
                case "THIRTY_MINUTE", "30m" -> 1800;
                case "ONE_HOUR", "SIXTY_MINUTE", "1h" -> 3600;
                case "ONE_DAY", "DAY", "1d" -> 86400;
                default -> -1;
            };
            if (seconds <= 0 || !record.getBucketStartTime().plusSeconds(seconds).equals(record.getBucketEndTime()))
                return Optional.of("unverified completed interval");
        }
        if (record.getBucketStartTime().getNano()%1000 != 0 || record.getBucketEndTime().getNano()%1000 != 0)
            return Optional.of("bucket exceeds Iceberg timestamp precision");
        for (var price : java.util.List.of(record.getOpen(),record.getHigh(),record.getLow(),record.getClose())) {
            var exact = price.stripTrailingZeros();
            if (exact.scale()>4 || exact.precision()-exact.scale()>14)
                return Optional.of("price exceeds archive decimal precision");
        }
        if (record.getVolume() < 0) {
            return Optional.of("negative volume");
        }
        if (record.getOpenInterest() != null && record.getOpenInterest() < 0) {
            return Optional.of("negative openInterest");
        }
        if (isBlank(record.getSourceJobId()) || isBlank(record.getSourceChunkId())) {
            return Optional.of("missing sourceJobId/sourceChunkId (every archived record must be traceable to its backfill job and chunk)");
        }
        if (record.getArchiveSequence() != null && record.getArchiveSequence() < 0) {
            return Optional.of("negative archiveSequence");
        }
        if (isBlank(record.getRecordId())) {
            return Optional.of("missing recordId");
        }
        return Optional.empty();
    }

    private static boolean isBlank(String value) {
        return value == null || value.isBlank();
    }
}
