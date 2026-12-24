package com.marketdata.datalake.model;

import java.io.Serializable;
import java.math.BigDecimal;
import java.time.Instant;

/**
 * Flink/Iceberg-side mirror of {@code com.marketdata.historical.archive.HistoricalArchiveRecord}
 * (S1 main project). Deliberately duplicated rather than shared via a common jar -
 * this module is an independently built artifact (see {@code flink-datalake/pom.xml}
 * header comment). A plain mutable POJO (public no-arg constructor + getters/setters)
 * is used, not a Java record, so Flink's POJO type extraction/serializer applies
 * (Flink's POJO serializer is faster and does not fall back to Kryo, unlike most
 * Java records as of this Flink version).
 *
 * <p>Must stay field-compatible with the producer's schema version 1. Any consumer
 * must check {@link #getSchemaVersion()} before assuming field semantics, per the
 * same versioned-JSON-contract approach used for the Java-Rust canonical event in
 * Phase 3.</p>
 */
public class ArchiveCandleRecord implements Serializable {

    private static final long serialVersionUID = 1L;

    private int schemaVersion;
    private String recordId;
    private String canonicalInstrumentId;
    private String provider;
    private long providerInstrumentToken;
    private String exchange;
    private String segment;
    private String tradingSymbol;
    private String interval;
    private Instant bucketStartTime;
    private Instant bucketEndTime;
    private BigDecimal open;
    private BigDecimal high;
    private BigDecimal low;
    private BigDecimal close;
    private long volume;
    private Long openInterest;
    private String sourceJobId;
    private String sourceChunkId;
    private Instant ingestedAt;
    private Instant knownAt;

    public Instant getKnownAt() { return knownAt; }
    public void setKnownAt(Instant knownAt) { this.knownAt = knownAt; }
    private String sourceSystem;
    private Integer archiveSequence;

    public ArchiveCandleRecord() {
        // Required no-arg constructor for Flink's POJO serializer and Jackson.
    }

    public int getSchemaVersion() {
        return schemaVersion;
    }

    public void setSchemaVersion(int schemaVersion) {
        this.schemaVersion = schemaVersion;
    }

    public String getRecordId() {
        return recordId;
    }

    public void setRecordId(String recordId) {
        this.recordId = recordId;
    }

    public String getCanonicalInstrumentId() {
        return canonicalInstrumentId;
    }

    public void setCanonicalInstrumentId(String canonicalInstrumentId) {
        this.canonicalInstrumentId = canonicalInstrumentId;
    }

    public String getProvider() {
        return provider;
    }

    public void setProvider(String provider) {
        this.provider = provider;
    }

    public long getProviderInstrumentToken() {
        return providerInstrumentToken;
    }

    public void setProviderInstrumentToken(long providerInstrumentToken) {
        this.providerInstrumentToken = providerInstrumentToken;
    }

    public String getExchange() {
        return exchange;
    }

    public void setExchange(String exchange) {
        this.exchange = exchange;
    }

    public String getSegment() {
        return segment;
    }

    public void setSegment(String segment) {
        this.segment = segment;
    }

    public String getTradingSymbol() {
        return tradingSymbol;
    }

    public void setTradingSymbol(String tradingSymbol) {
        this.tradingSymbol = tradingSymbol;
    }

    public String getInterval() {
        return interval;
    }

    public void setInterval(String interval) {
        this.interval = interval;
    }

    public Instant getBucketStartTime() {
        return bucketStartTime;
    }

    public void setBucketStartTime(Instant bucketStartTime) {
        this.bucketStartTime = bucketStartTime;
    }

    public Instant getBucketEndTime() {
        return bucketEndTime;
    }

    public void setBucketEndTime(Instant bucketEndTime) {
        this.bucketEndTime = bucketEndTime;
    }

    public BigDecimal getOpen() {
        return open;
    }

    public void setOpen(BigDecimal open) {
        this.open = open;
    }

    public BigDecimal getHigh() {
        return high;
    }

    public void setHigh(BigDecimal high) {
        this.high = high;
    }

    public BigDecimal getLow() {
        return low;
    }

    public void setLow(BigDecimal low) {
        this.low = low;
    }

    public BigDecimal getClose() {
        return close;
    }

    public void setClose(BigDecimal close) {
        this.close = close;
    }

    public long getVolume() {
        return volume;
    }

    public void setVolume(long volume) {
        this.volume = volume;
    }

    public Long getOpenInterest() {
        return openInterest;
    }

    public void setOpenInterest(Long openInterest) {
        this.openInterest = openInterest;
    }

    public String getSourceJobId() {
        return sourceJobId;
    }

    public void setSourceJobId(String sourceJobId) {
        this.sourceJobId = sourceJobId;
    }

    public String getSourceChunkId() {
        return sourceChunkId;
    }

    public void setSourceChunkId(String sourceChunkId) {
        this.sourceChunkId = sourceChunkId;
    }

    public Instant getIngestedAt() {
        return ingestedAt;
    }

    public void setIngestedAt(Instant ingestedAt) {
        this.ingestedAt = ingestedAt;
    }

    public String getSourceSystem() {
        return sourceSystem;
    }

    public void setSourceSystem(String sourceSystem) {
        this.sourceSystem = sourceSystem;
    }

    /**
     * Schema version 2 field (Phase 5.2): the deterministic tie-break ordinal used by the
     * bounded derivation job to select the authoritative version of a candle when more than
     * one archived row exists for the same (canonicalInstrumentId, interval, bucketStartTime)
     * -- e.g. a backfill row (sequence 0) superseded by one or more live corrections (sequence
     * 1, 2, ...). {@code null} for schema version 1 records (legacy, genuinely ambiguous;
     * never fabricated).
     */
    public Integer getArchiveSequence() {
        return archiveSequence;
    }

    public void setArchiveSequence(Integer archiveSequence) {
        this.archiveSequence = archiveSequence;
    }

    @Override
    public String toString() {
        return "ArchiveCandleRecord{canonicalInstrumentId=" + canonicalInstrumentId
                + ", provider=" + provider
                + ", interval=" + interval
                + ", bucketStartTime=" + bucketStartTime
                + ", sourceJobId=" + sourceJobId
                + ", sourceChunkId=" + sourceChunkId
                + '}';
    }
}
