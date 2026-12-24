package com.marketdata.candle.model;

import java.time.Duration;

public enum TimeFrame {
    ONE_MINUTE("1m", Duration.ofMinutes(1), 60),
    THREE_MINUTE("3m", Duration.ofMinutes(3), 180),
    FIVE_MINUTE("5m", Duration.ofMinutes(5), 300),
    TEN_MINUTE("10m", Duration.ofMinutes(10), 600),
    FIFTEEN_MINUTE("15m", Duration.ofMinutes(15), 900),
    THIRTY_MINUTE("30m", Duration.ofMinutes(30), 1800),
    ONE_HOUR("1h", Duration.ofHours(1), 3600),
    ONE_DAY("1d", Duration.ofDays(1), 86400);

    private final String code;
    private final Duration duration;
    private final int seconds;

    TimeFrame(String code, Duration duration, int seconds) {
        this.code = code;
        this.duration = duration;
        this.seconds = seconds;
    }

    public String getCode() {
        return code;
    }

    public Duration getDuration() {
        return duration;
    }

    public int getSeconds() {
        return seconds;
    }

    /** Resolves the enum constant whose {@link #getCode()} matches, e.g. {@code "5m"} -&gt; {@link #FIVE_MINUTE}. */
    public static TimeFrame fromCode(String code) {
        for (TimeFrame candidate : values()) {
            if (candidate.code.equals(code)) {
                return candidate;
            }
        }
        throw new IllegalArgumentException("Unknown timeframe code: " + code);
    }

    /**
     * Candle interval contract v1. Same vectors in the standalone lake module.
     * Resolve for validation without rewriting the original provider key.
     */
    public static TimeFrame declared(String name, String provider) {
        if (name == null || name.isBlank()) throw new IllegalArgumentException("Missing interval");
        for (TimeFrame f : values()) {
            if (name.equals(f.getCode()) || name.equalsIgnoreCase(f.name())) return f;
            if (f == ONE_MINUTE && "minute".equalsIgnoreCase(name)) return f;
            if (f == ONE_HOUR && "sixty_minute".equalsIgnoreCase(name)) return f;
            if (f == ONE_DAY && "day".equalsIgnoreCase(name)) return f;
            long minutes = f.getDuration().toMinutes();
            if (f != ONE_DAY && f != ONE_MINUTE && name.equalsIgnoreCase(minutes + "minute")) return f;
            if ("DHAN".equalsIgnoreCase(provider) && name.equals(Long.toString(minutes))
                    && (minutes == 1 || minutes == 5 || minutes == 15 || minutes == 60)) return f;
        }
        throw new IllegalArgumentException("Unsupported candle interval");
    }

    /** Transport width only. A session or its actual close needs calendar evidence. */
    public boolean spans(java.time.Instant start, java.time.Instant end) {
        return spans(start, end, null);
    }

    public boolean spans(java.time.Instant start, java.time.Instant end, String provider) {
        if (start == null || end == null || !start.isBefore(end)) return false;
        if (this == ONE_DAY) {
            var local = start.atZone(java.time.ZoneId.of("Asia/Kolkata"));
            if (local.plusDays(1).toInstant().equals(end)) return true;
            // Legacy adapter convention, separate from exchange calendar qualification.
            return "DHAN".equalsIgnoreCase(provider)
                    && local.toLocalTime().equals(java.time.LocalTime.of(9, 15))
                    && local.toLocalDate().plusDays(1).atStartOfDay(local.getZone()).toInstant().equals(end);
        }
        return Duration.between(start, end).equals(getDuration());
    }
}
