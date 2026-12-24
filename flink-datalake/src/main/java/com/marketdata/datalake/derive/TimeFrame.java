package com.marketdata.datalake.derive;

import java.time.Duration;

/**
 * flink-datalake-local mirror of {@code com.marketdata.candle.model.TimeFrame} (S1 main
 * project). Duplicated rather than shared for the same reason {@link
 * com.marketdata.datalake.model.ArchiveCandleRecord} duplicates {@code
 * HistoricalArchiveRecord}: this module is an independently built artifact with no
 * compile-time dependency on the main Spring Boot application (see {@code
 * flink-datalake/pom.xml} header comment) -- the module cannot import {@code
 * com.marketdata.candle.model.TimeFrame} directly.
 *
 * <p>Codes and durations must stay identical to the main-project enum.</p>
 */
public enum TimeFrame {
    ONE_MINUTE("1m", Duration.ofMinutes(1)),
    THREE_MINUTE("3m", Duration.ofMinutes(3)),
    FIVE_MINUTE("5m", Duration.ofMinutes(5)),
    TEN_MINUTE("10m", Duration.ofMinutes(10)),
    FIFTEEN_MINUTE("15m", Duration.ofMinutes(15)),
    THIRTY_MINUTE("30m", Duration.ofMinutes(30)),
    ONE_HOUR("1h", Duration.ofHours(1)),
    ONE_DAY("1d", Duration.ofDays(1));

    private final String code;
    private final Duration duration;

    TimeFrame(String code, Duration duration) {
        this.code = code;
        this.duration = duration;
    }

    public String getCode() {
        return code;
    }

    public Duration getDuration() {
        return duration;
    }

    public long getSeconds() {
        return duration.getSeconds();
    }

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
