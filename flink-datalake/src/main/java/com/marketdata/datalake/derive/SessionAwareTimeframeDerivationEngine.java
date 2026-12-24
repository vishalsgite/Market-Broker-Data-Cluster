package com.marketdata.datalake.derive;

import com.marketdata.datalake.model.ArchiveCandleRecord;

import java.math.BigDecimal;
import java.nio.charset.StandardCharsets;
import java.time.Instant;
import java.util.ArrayList;
import java.util.Comparator;
import java.util.List;
import java.util.Map;
import java.util.TreeMap;
import java.util.UUID;

/**
 * Phase 5.2 bounded derivation engine: deterministically aggregates authoritative
 * 1-minute candles for a single {@code (canonicalInstrumentId, provider, tradingDate)}
 * into one of the higher timeframes (3m/5m/10m/15m/30m/1h/1d), session-aware.
 *
 * <p><b>Preconditions (caller contract):</b> {@code authoritative1mCandles} must already
 * be authoritative and de-duplicated -- i.e. at most one record per distinct {@code
 * bucketStartTime} (this is exactly what {@code
 * com.marketdata.datalake.iceberg.IcebergRowDeltaWriter#selectAuthoritative} produces
 * for the rem-4.3 live-correction path; the bounded derivation job is expected to apply
 * the equivalent selection over the pinned Iceberg snapshot's 1-minute rows before
 * calling this engine). A duplicate {@code bucketStartTime} is treated as a caller
 * defect and rejected loudly (see {@link #derive}) rather than silently resolved here,
 * per the mandate's "strong financial-data correctness" requirement -- this engine is
 * not the authoritative-selection seam.</p>
 *
 * <p><b>Session-aware bucketing:</b> bucket boundaries are anchored at {@code
 * sessionStart} (not epoch/UTC-midnight), so a 1-hour or 1-day bucket for a 09:15 IST
 * session starts at 09:15, not at the UTC hour/day boundary. This matters for every
 * timeframe except those that evenly divide into 60 (5m/15m happen to align with epoch
 * anyway; 1h and 1d do not). The final bucket of the session is capped at {@code
 * sessionEnd} even if the timeframe does not evenly divide the session length (e.g. a
 * 6h15m NSE F&amp;O session produces six full 1h buckets plus one 15-minute partial
 * bucket for the 1h timeframe) -- this capped bucket is always classified {@code
 * partial}.</p>
 *
 * <p><b>Missing buckets are never fabricated</b>: an in-session bucket with zero
 * constituent 1-minute candles is simply omitted from the output (see {@link
 * DerivationResult#missingBucketCount()}), consistent with the existing live {@code
 * MultiTimeFrameAggregator} convention of only ever aggregating real constituent bars.</p>
 *
 * <p><b>Deterministic output:</b> {@code recordId} is a name-based UUID (RFC 4122 v3,
 * via {@link UUID#nameUUIDFromBytes}) derived purely from {@code
 * (canonicalInstrumentId, provider, timeFrame, bucketStartTime)} -- re-running the exact
 * same derivation twice (e.g. after a job retry) produces byte-identical output records,
 * which is what makes idempotent re-publication into Iceberg (via {@code
 * IcebergRowDeltaWriter#replace(Table, List, String)}'s operation-id dedup) safe.</p>
 */
public final class SessionAwareTimeframeDerivationEngine {

    public DerivationResult derive(
            List<ArchiveCandleRecord> authoritative1mCandles,
            TimeFrame targetTimeFrame,
            Instant sessionStart,
            Instant sessionEnd
    ) {
        if (targetTimeFrame == TimeFrame.ONE_MINUTE) {
            throw new IllegalArgumentException("Derivation engine only produces higher timeframes, not 1m");
        }
        if (!sessionStart.isBefore(sessionEnd)) {
            throw new IllegalArgumentException("sessionStart must be before sessionEnd");
        }
        if (authoritative1mCandles.isEmpty()) {
            return DerivationResult.empty();
        }

        String canonicalInstrumentId = null;
        String provider = null;
        long providerInstrumentToken = 0L;
        String exchange = null;
        String segment = null;
        String tradingSymbol = null;

        // bucketIndex -> the one 1m candle occupying that bucket's minute slot nearest the
        // bucket's position; TreeMap of (bucketIndex -> TreeMap(minuteIndex -> record)) keeps
        // everything in deterministic chronological order regardless of input ordering.
        Map<Long, TreeMap<Instant, ArchiveCandleRecord>> byBucket = new TreeMap<>();
        int outOfSessionDropped = 0;
        long targetSeconds = targetTimeFrame.getSeconds();

        for (ArchiveCandleRecord candle : authoritative1mCandles) {
            Instant start = candle.getBucketStartTime();
            if (start.isBefore(sessionStart) || !start.isBefore(sessionEnd)) {
                outOfSessionDropped++;
                continue;
            }
            if (TimeFrame.declared(candle.getInterval(), candle.getProvider()) != TimeFrame.ONE_MINUTE
                    || !TimeFrame.ONE_MINUTE.spans(start, candle.getBucketEndTime())
                    || candle.getBucketEndTime().isAfter(sessionEnd)
                    || !java.time.Duration.between(sessionStart, start).equals(
                        java.time.Duration.ofMinutes(java.time.Duration.between(sessionStart, start).toMinutes()))) {
                throw new IllegalArgumentException("Invalid constituent minute");
            }
            if (canonicalInstrumentId == null) {
                canonicalInstrumentId = candle.getCanonicalInstrumentId();
                provider = candle.getProvider();
                providerInstrumentToken = candle.getProviderInstrumentToken();
                exchange = candle.getExchange();
                segment = candle.getSegment();
                tradingSymbol = candle.getTradingSymbol();
            } else if (!canonicalInstrumentId.equals(candle.getCanonicalInstrumentId())
                    || !java.util.Objects.equals(provider, candle.getProvider())
                    || providerInstrumentToken != candle.getProviderInstrumentToken()
                    || !java.util.Objects.equals(exchange, candle.getExchange())
                    || !java.util.Objects.equals(segment, candle.getSegment())
                    || !java.util.Objects.equals(tradingSymbol, candle.getTradingSymbol())) {
                throw new IllegalArgumentException(
                        "Derivation engine requires a single (canonicalInstrumentId, provider) per call; found "
                                + canonicalInstrumentId + "/" + provider + " and "
                                + candle.getCanonicalInstrumentId() + "/" + candle.getProvider());
            }

            long secondsSinceSessionStart = start.getEpochSecond() - sessionStart.getEpochSecond();
            long bucketIndex = Math.floorDiv(secondsSinceSessionStart, targetSeconds);

            TreeMap<Instant, ArchiveCandleRecord> bucket =
                    byBucket.computeIfAbsent(bucketIndex, k -> new TreeMap<>());
            ArchiveCandleRecord previous = bucket.putIfAbsent(start, candle);
            if (previous != null) {
                throw new IllegalStateException(
                        "Duplicate 1-minute bucketStartTime " + start + " in authoritative1mCandles input for "
                                + canonicalInstrumentId + " -- caller must pass already-deduplicated authoritative"
                                + " rows (see class javadoc contract)");
            }
        }

        List<DerivedCandle> output = new ArrayList<>();
        int partialCount = 0;
        int missingBucketCount = 0;

        if (!byBucket.isEmpty()) {
            long minBucketIndex = byBucket.keySet().stream().min(Comparator.naturalOrder()).orElseThrow();
            long maxBucketIndex = byBucket.keySet().stream().max(Comparator.naturalOrder()).orElseThrow();

            for (long bucketIndex = minBucketIndex; bucketIndex <= maxBucketIndex; bucketIndex++) {
                Instant bucketStart = sessionStart.plusSeconds(bucketIndex * targetSeconds);
                Instant naturalBucketEnd = bucketStart.plusSeconds(targetSeconds);
                Instant bucketEnd = naturalBucketEnd.isAfter(sessionEnd) ? sessionEnd : naturalBucketEnd;
                boolean sessionCapped = bucketEnd.isBefore(naturalBucketEnd);

                TreeMap<Instant, ArchiveCandleRecord> constituents = byBucket.get(bucketIndex);
                if (constituents == null || constituents.isEmpty()) {
                    missingBucketCount++;
                    continue;
                }

                long expectedMinutes = Math.max(1L,
                        java.time.Duration.between(bucketStart, bucketEnd).toMinutes());
                boolean partial = sessionCapped || constituents.size() < expectedMinutes;
                if (partial) {
                    partialCount++;
                }

                List<ArchiveCandleRecord> ordered = new ArrayList<>(constituents.values());
                ArchiveCandleRecord first = ordered.get(0);
                ArchiveCandleRecord last = ordered.get(ordered.size() - 1);

                BigDecimal open = first.getOpen();
                BigDecimal close = last.getClose();
                BigDecimal high = null;
                BigDecimal low = null;
                long volume = 0L;
                Long openInterest = null;
                for (ArchiveCandleRecord c : ordered) {
                    high = (high == null || c.getHigh().compareTo(high) > 0) ? c.getHigh() : high;
                    low = (low == null || c.getLow().compareTo(low) < 0) ? c.getLow() : low;
                    volume += c.getVolume();
                    if (c.getOpenInterest() != null) {
                        openInterest = c.getOpenInterest();
                    }
                }

                String recordId = deterministicRecordId(canonicalInstrumentId, provider, targetTimeFrame, bucketStart);

                output.add(new DerivedCandle(
                        recordId,
                        canonicalInstrumentId,
                        provider,
                        providerInstrumentToken,
                        exchange,
                        segment,
                        tradingSymbol,
                        targetTimeFrame,
                        bucketStart,
                        bucketEnd,
                        open,
                        high,
                        low,
                        close,
                        volume,
                        openInterest,
                        partial,
                        ordered.size(),
                        (int) expectedMinutes
                ));
            }
        }

        return new DerivationResult(output, partialCount, missingBucketCount, outOfSessionDropped);
    }

    private static String deterministicRecordId(
            String canonicalInstrumentId, String provider, TimeFrame timeFrame, Instant bucketStart) {
        String key = canonicalInstrumentId + '|' + provider + '|' + timeFrame.getCode() + '|' + bucketStart;
        return UUID.nameUUIDFromBytes(key.getBytes(StandardCharsets.UTF_8)).toString();
    }
}
