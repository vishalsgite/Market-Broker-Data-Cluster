package com.marketdata.common.models;

import com.marketdata.observation.Delivery;

import java.math.BigDecimal;
import java.time.Instant;

public record QuoteSnapshot(
        long instrumentToken,
        BigDecimal lastPrice,
        BigDecimal changePercent,
        Long volume,
        Long openInterest,
        BigDecimal highPrice,
        BigDecimal lowPrice,
        BigDecimal openPrice,
        BigDecimal closePrice,
        Instant lastUpdated,
        // Phase 4: canonical instrument identity (Phase 1 mapping), nullable on a resolver
        // cache miss -- never a hard failure. See CanonicalInstrumentIdResolver.
        String canonicalInstrumentId,
        Evidence evidence, Prior prior
) {
    public QuoteSnapshot(
        long instrumentToken,
        BigDecimal lastPrice,
        BigDecimal changePercent,
        Long volume,
        Long openInterest,
        BigDecimal highPrice,
        BigDecimal lowPrice,
        BigDecimal openPrice,
        BigDecimal closePrice,
        Instant lastUpdated,
        String canonicalInstrumentId
    ) {
        this(instrumentToken, lastPrice, changePercent, volume,
                openInterest, highPrice, lowPrice, openPrice,
                closePrice, lastUpdated, canonicalInstrumentId, null, null);
    }


    /** Backward-compatible constructor for callers predating Phase 4 canonical-id enrichment. */
    public QuoteSnapshot(
            long instrumentToken,
            BigDecimal lastPrice,
            BigDecimal changePercent,
            Long volume,
            Long openInterest,
            BigDecimal highPrice,
            BigDecimal lowPrice,
            BigDecimal openPrice,
            BigDecimal closePrice,
            Instant lastUpdated
    ) {
        this(instrumentToken, lastPrice, changePercent, volume, openInterest, highPrice, lowPrice,
                openPrice, closePrice, lastUpdated, null);
    }

    public record Evidence(java.util.UUID masterVersion, Instant exchangeTime,
                           com.marketdata.normalization.model.TimestampSource source,
                           Delivery delivery, Integer indexChangeRaw, Instant exchangeFloor,
                           boolean unavailable, String venue, String segment) {
        public Evidence {
            if (exchangeTime != null && source == com.marketdata.normalization.model.TimestampSource.EXCHANGE_WIRE)
                exchangeFloor = exchangeTime;
        }

        public Evidence(java.util.UUID masterVersion, Instant exchangeTime,
                        com.marketdata.normalization.model.TimestampSource source, Delivery delivery, Integer indexChangeRaw) {
            this(masterVersion, exchangeTime, source, delivery, indexChangeRaw, null, false, null, null);
        }

        public Evidence(java.util.UUID masterVersion, Instant exchangeTime,
                        com.marketdata.normalization.model.TimestampSource source) {
            this(masterVersion, exchangeTime, source, null, null);
        }
    }

    /** One bounded prior snapshot. Never project older values into current fields. */
    public record Prior(Instant receipt, Evidence evidence, BigDecimal high, BigDecimal low,
                        BigDecimal open, BigDecimal close, Long volume,
                        Long oi, Instant oiReceipt, Evidence oiEvidence) {}

    // Called after matching the delivery owner, master and token. A mapping change
    // may retain the ordering floor, never a price, book or quantity from the old key.
    public QuoteSnapshot advance(QuoteSnapshot previous) {
        if (evidence == null || evidence.delivery == null || previous.evidence == null
                || previous.evidence.delivery == null) return withPrior(previous);
        String old = previous.canonicalInstrumentId;
        boolean blocked = old != null && !old.equals(canonicalInstrumentId)
                || previous.evidence.venue != null && (!previous.evidence.venue.equals(evidence.venue)
                || !java.util.Objects.equals(previous.evidence.segment, evidence.segment));
        var next = new Evidence(evidence.masterVersion, evidence.exchangeTime, evidence.source, evidence.delivery,
                evidence.indexChangeRaw, previous.evidence.exchangeFloor, blocked, blocked ? previous.evidence.venue : evidence.venue,
                blocked ? previous.evidence.segment : evidence.segment);
        if (blocked) return new QuoteSnapshot(instrumentToken, null, null, null, null, null,
                null, null, null, lastUpdated, old, next, null);
        return new QuoteSnapshot(instrumentToken, lastPrice, changePercent, volume, openInterest, highPrice,
                lowPrice, openPrice, closePrice, lastUpdated, canonicalInstrumentId, next, null)
                .withPrior(previous);
    }

    public boolean available() { return evidence == null || !evidence.unavailable; }

    public QuoteSnapshot withPrior(QuoteSnapshot previous) {
        var zone = com.marketdata.common.constants.MarketTimeConstants.IST_ZONE_ID;
        if (!available() || !previous.available() || lastUpdated == null || previous.lastUpdated == null
                || !lastUpdated.atZone(zone).toLocalDate().equals(previous.lastUpdated.atZone(zone).toLocalDate()))
            return this;
        if (instrumentToken != previous.instrumentToken || evidence == null || previous.evidence == null
                || evidence.delivery == null || previous.evidence.delivery == null
                || !evidence.delivery.provider().equals(previous.evidence.delivery.provider())
                || !evidence.delivery.generation().equals(previous.evidence.delivery.generation())
                || !java.util.Objects.equals(canonicalInstrumentId, previous.canonicalInstrumentId)
                || !java.util.Objects.equals(evidence.venue(), previous.evidence.venue())
                || !java.util.Objects.equals(evidence.segment(), previous.evidence.segment())
                || !java.util.Objects.equals(evidence.masterVersion(), previous.evidence.masterVersion())) {
            return this;
        }
        Prior older = previous.prior;
        if (openPrice != null && openInterest != null) return this;
        if (previous.openPrice != null) {
            boolean retainOi = previous.openInterest == null && older != null && older.oi != null;
            older = new Prior(previous.lastUpdated, previous.evidence, previous.highPrice, previous.lowPrice,
                    previous.openPrice, previous.closePrice, previous.volume,
                    retainOi ? older.oi : previous.openInterest,
                    retainOi ? older.oiReceipt : previous.openInterest == null ? null : previous.lastUpdated,
                    retainOi ? older.oiEvidence : previous.openInterest == null ? null : previous.evidence);
        }
        if (older == null || (openPrice != null && (older.oi == null || openInterest != null))) return this;
        return new QuoteSnapshot(instrumentToken, lastPrice, changePercent, volume, openInterest,
                highPrice, lowPrice, openPrice, closePrice, lastUpdated, canonicalInstrumentId, evidence, older);
    }

    public QuoteSnapshot withCanonicalInstrumentId(String canonicalInstrumentId) {
        return new QuoteSnapshot(instrumentToken, lastPrice, changePercent, volume, openInterest,
                highPrice, lowPrice, openPrice, closePrice, lastUpdated, canonicalInstrumentId, evidence, prior);
    }
}