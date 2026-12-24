package com.marketdata.historical.model;

import com.marketdata.candle.model.TimeFrame;

import java.time.Duration;

public enum HistoricalInterval {
    MINUTE("minute", Duration.ofMinutes(1)),
    THREE_MINUTE("3minute", Duration.ofMinutes(3)),
    FIVE_MINUTE("5minute", Duration.ofMinutes(5)),
    TEN_MINUTE("10minute", Duration.ofMinutes(10)),
    FIFTEEN_MINUTE("15minute", Duration.ofMinutes(15)),
    THIRTY_MINUTE("30minute", Duration.ofMinutes(30)),
    SIXTY_MINUTE("60minute", Duration.ofHours(1)),
    DAY("day", Duration.ofDays(1));

    private final String kiteValue;
    private final Duration intervalDuration;

    HistoricalInterval(String kiteValue, Duration intervalDuration) {
        this.kiteValue = kiteValue;
        this.intervalDuration = intervalDuration;
    }

    public String getKiteValue() {
        return kiteValue;
    }

    public String getTimeFrameCode() {
        return switch (this) {
            case MINUTE -> "1m";
            case THREE_MINUTE -> "3m";
            case FIVE_MINUTE -> "5m";
            case TEN_MINUTE -> "10m";
            case FIFTEEN_MINUTE -> "15m";
            case THIRTY_MINUTE -> "30m";
            case SIXTY_MINUTE -> "1h";
            case DAY -> "1d";
        };
    }

    public Duration getIntervalDuration() {
        return intervalDuration;
    }

    public static HistoricalInterval fromTimeFrame(TimeFrame timeFrame) {
        return switch (timeFrame) {
            case ONE_MINUTE -> MINUTE;
            case THREE_MINUTE -> THREE_MINUTE;
            case FIVE_MINUTE -> FIVE_MINUTE;
            case TEN_MINUTE -> TEN_MINUTE;
            case FIFTEEN_MINUTE -> FIFTEEN_MINUTE;
            case THIRTY_MINUTE -> THIRTY_MINUTE;
            case ONE_HOUR -> SIXTY_MINUTE;
            case ONE_DAY -> DAY;
        };
    }

    public static HistoricalInterval resolve(TimeFrame timeFrame, String defaultInterval) {
        if (timeFrame != null) {
            return fromTimeFrame(timeFrame);
        }
        if (defaultInterval == null || defaultInterval.isBlank()) {
            throw new IllegalArgumentException("A historical interval is required");
        }
        return fromTimeFrame(TimeFrame.declared(defaultInterval.trim(), null));
    }
}