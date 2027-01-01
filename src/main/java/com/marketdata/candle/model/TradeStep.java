package com.marketdata.candle.model;

import java.math.BigDecimal;
import java.time.Instant;

/** A changing book is not a trade. Same-second, same-price trades remain
 * distinguishable by a positive independent cumulative increment. */
public enum TradeStep {
    TRADE, QUOTE, UNKNOWN_COUNTER_BASELINE, UNRESOLVED_COUNTER,
    CONFLICTING_TRADE_EVIDENCE, UNRESOLVED_TRADE_EVIDENCE;

    public static TradeStep classify(Instant minute, Instant exchange, Instant trade,
                                     BigDecimal price, Long volume, Integer quantity,
                                     Instant previousTrade, BigDecimal previousPrice, Long previous) {
        if (previous == null) return UNKNOWN_COUNTER_BASELINE;
        if (volume == null || volume < previous) return UNRESOLVED_COUNTER;
        if (volume.equals(previous)) {
            if (previousTrade!=null && (previousPrice.compareTo(price)!=0
                    || trade!=null && !trade.equals(previousTrade))) return CONFLICTING_TRADE_EVIDENCE;
            return QUOTE;
        }
        if (trade==null || exchange==null || trade.isBefore(minute) || trade.isAfter(exchange)
                || !exchange.isBefore(minute.plusSeconds(60)) || previousTrade!=null && trade.isBefore(previousTrade)
                || quantity==null || quantity<=0 || quantity>volume-previous) return UNRESOLVED_TRADE_EVIDENCE;
        return TRADE;
    }
}
