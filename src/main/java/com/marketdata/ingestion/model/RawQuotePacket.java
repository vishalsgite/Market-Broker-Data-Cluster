package com.marketdata.ingestion.model;

import java.time.Instant;

public record RawQuotePacket(
        long instrumentToken,
        RawTickType tickType,
        long lastPricePaise,
        int lastTradedQuantity,
        long averageTradedPricePaise,
        long volumeTraded,
        int totalBuyQuantity,
        int totalSellQuantity,
        long openPricePaise,
        long highPricePaise,
        long lowPricePaise,
        long closePricePaise,
        long openInterest,
        long openInterestDayHigh,
        long openInterestDayLow,
        Instant exchangeTimestamp,
        // Task 2.17: the wire-supplied last-traded timestamp, preserved distinctly from
        // exchangeTimestamp. Only FULL-mode packets carry this field; null for LTP/QUOTE/INDEX
        // modes and whenever the provider sends a zero/absent value. Never backfilled from
        // exchangeTimestamp or vice versa -- see KiteBinaryPacketDecoder#parseFullPacket.
        Instant lastTradedTimestamp,
        RawMarketDepth depth,
        long ingressNanos,
        KitePacketOrigin origin
) {
    public RawQuotePacket(
        long instrumentToken,
        RawTickType tickType,
        long lastPricePaise,
        int lastTradedQuantity,
        long averageTradedPricePaise,
        long volumeTraded,
        int totalBuyQuantity,
        int totalSellQuantity,
        long openPricePaise,
        long highPricePaise,
        long lowPricePaise,
        long closePricePaise,
        long openInterest,
        long openInterestDayHigh,
        long openInterestDayLow,
        Instant exchangeTimestamp,
        Instant lastTradedTimestamp,
        RawMarketDepth depth,
        long ingressNanos
    ) {
        this(instrumentToken, tickType, lastPricePaise, lastTradedQuantity,
                averageTradedPricePaise, volumeTraded, totalBuyQuantity, totalSellQuantity,
                openPricePaise, highPricePaise, lowPricePaise, closePricePaise,
                openInterest, openInterestDayHigh, openInterestDayLow, exchangeTimestamp,
                lastTradedTimestamp, depth, ingressNanos, null);
    }
}