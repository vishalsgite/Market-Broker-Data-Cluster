package com.marketdata.historical.coverage;

import java.time.Instant;
import java.util.List;

/** Observed closed buckets, including repetitions. Aggregates alone cannot prove coverage. */
public record CandleDayCount(int candleCount, Instant firstCandle, Instant lastCandle, List<Instant> coordinates) {
    public static final CandleDayCount EMPTY = new CandleDayCount(0, null, null);

    public CandleDayCount(int count, Instant first, Instant last) {
        this(count, first, last, List.of());
    }

    public CandleDayCount {
        coordinates = List.copyOf(coordinates);
    }

    static CandleDayCount observed(List<Instant> rows) {
        if (rows.isEmpty()) return EMPTY;
        var sorted = rows.stream().sorted().toList();
        return new CandleDayCount(sorted.size(), sorted.getFirst(), sorted.getLast(), sorted);
    }
}
