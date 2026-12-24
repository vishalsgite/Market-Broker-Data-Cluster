package com.marketdata.candle.reconstruction;

import com.marketdata.calendar.model.TradingSessionWindow;
import com.marketdata.candle.model.TimeFrame;
import com.marketdata.common.constants.MarketTimeConstants;

import java.time.Duration;
import java.time.Instant;

/** Session qualification is independent of the width of a transport record. */
public final class SessionBuckets {
    private SessionBuckets() {}

    public enum Alignment { FULL, CLOSED, OUTSIDE, MISALIGNED, PARTIAL, UNVERIFIED }

    public static Alignment check(TradingSessionWindow window, TimeFrame frame, Instant start) {
        if (window == null || !window.date().equals(start.atZone(MarketTimeConstants.IST_ZONE_ID).toLocalDate()))
            return Alignment.UNVERIFIED;
        if (!window.isTradingDay()) return Alignment.CLOSED;
        var open = window.date().atTime(window.tradingStart()).atZone(MarketTimeConstants.IST_ZONE_ID).toInstant();
        var close = window.date().atTime(window.tradingEnd()).atZone(MarketTimeConstants.IST_ZONE_ID).toInstant();
        if (!close.isAfter(open) || frame == TimeFrame.ONE_DAY) return Alignment.UNVERIFIED;
        if (start.isBefore(open) || !start.isBefore(close)) return Alignment.OUTSIDE;
        var delta = Duration.between(open, start);
        if (delta.getNano() != 0 || delta.getSeconds() % frame.getSeconds() != 0) return Alignment.MISALIGNED;
        return start.plus(frame.getDuration()).isAfter(close) ? Alignment.PARTIAL : Alignment.FULL;
    }
}
