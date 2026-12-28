package com.marketdata.calendar.service;

import com.marketdata.calendar.model.MarketSegment;
import com.marketdata.calendar.model.MarketTimingConfig;
import java.io.*;
import java.nio.charset.StandardCharsets;
import java.time.*;
import java.util.*;

/** Dated exchange rules. The segment window is the widest transport window only. */
public record NseSchedule(LocalDate effective, String version, LocalTime indexEnd, LocalTime expiryEnd,
                          LocalTime cashEnd, LocalTime auctionEnd, LocalTime confirmationEnd,
                          LocalTime settlementStart, LocalTime eligibleCashEnd) {
    private static final NavigableMap<LocalDate,NseSchedule> RULES = load();

    private static NavigableMap<LocalDate,NseSchedule> load() {
        var rules = new TreeMap<LocalDate,NseSchedule>();
        try (var r = new BufferedReader(new InputStreamReader(Objects.requireNonNull(
                NseSchedule.class.getResourceAsStream("/nse-session-rules.csv")), StandardCharsets.UTF_8))) {
            for (String line : r.lines().toList()) {
                if (line.isBlank() || line.startsWith("#")) continue;
                var f = line.split(",", -1);
                var row = new NseSchedule(LocalDate.parse(f[0]), f[1], LocalTime.parse(f[2]),
                        LocalTime.parse(f[3]), LocalTime.parse(f[4]), LocalTime.parse(f[5]),
                        LocalTime.parse(f[6]), LocalTime.parse(f[7]), LocalTime.parse(f[8]));
                if (f.length != 9 || row.eligibleCashEnd.isAfter(row.cashEnd) || row.version.isBlank() || row.expiryEnd.isAfter(row.indexEnd)
                        || !row.settlementStart.isBefore(row.cashEnd) || row.cashEnd.isAfter(row.auctionEnd)
                        || row.auctionEnd.isAfter(row.confirmationEnd) || rules.put(row.effective,row) != null)
                    throw new IllegalStateException("Invalid NSE trading rule");
            }
        } catch (IOException e) { throw new UncheckedIOException(e); }
        if (rules.isEmpty()) throw new IllegalStateException("Missing NSE trading rules");
        return Collections.unmodifiableNavigableMap(rules);
    }

    public static NseSchedule forDay(LocalDate date) {
        var row = RULES.floorEntry(date);
        return row == null ? null : row.getValue();
    }

    public static MarketTimingConfig hours(LocalDate date, MarketSegment segment) {
        var base = segment == MarketSegment.NSE_FNO
                ? MarketTimingConfig.defaultNseFno() : MarketTimingConfig.defaultNseEquity();
        var rule = forDay(date);
        if (rule == null || segment != MarketSegment.NSE_FNO && segment != MarketSegment.NSE_EQUITY) return base;
        return new MarketTimingConfig(segment, base.standardPreOpenStart(), base.standardPreOpenEnd(),
                base.standardTradingStart(), segment == MarketSegment.NSE_FNO ? rule.indexEnd : rule.cashEnd,
                base.standardPostCloseEnd());
    }
}
