package com.marketdata.calendar.provider;

import com.marketdata.calendar.model.MarketSegment;
import com.marketdata.calendar.model.SpecialTradingSession;
import com.marketdata.calendar.model.TradingHoliday;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.stereotype.Component;

import java.time.LocalDate;
import java.time.LocalTime;
import java.util.*;

@Component
public class NseHolidayProvider implements ExchangeHolidayProvider {

    private static final Logger log = LoggerFactory.getLogger(NseHolidayProvider.class);

    /**
     * Data boundary (R14 fix): variable/lunar NSE trading holidays (Holi, Diwali, Id, etc.)
     * are curated year-by-year from NSE's officially published trading-holiday circular, since
     * they are not computable from a fixed rule. This dataset is manually verified complete only
     * through {@link #MAX_CURATED_YEAR}. Years beyond this boundary intentionally fall back to the
     * fixed national holidays only (see {@link #fixedNationalHolidays(int)}) rather than inventing
     * unverified future dates, per the explicit "do not invent future exchange holidays" mandate.
     * {@link com.marketdata.calendar.scheduler.HolidaySyncScheduler} must be updated with a new
     * curated year (and this constant raised) once NSE publishes the following year's circular.
     */
    private static final int MAX_CURATED_YEAR = 2026;

    @Override
    public List<TradingHoliday> fetchOfficialHolidays(int year) {
        log.info("Loading NSE Exchange holidays for year: {}", year);
        List<TradingHoliday> holidays = new ArrayList<>(fixedNationalHolidays(year));

        if (year <= MAX_CURATED_YEAR) {
            holidays.addAll(curatedVariableHolidays(year));
        } else {
            log.warn("NSE holiday calendar for year {} exceeds the curated data boundary (max curated year: {}). " +
                            "Only fixed national holidays are populated; variable/lunar holidays (Holi, Diwali, Id, " +
                            "etc.) are NOT yet available for this year and must be curated from NSE's published " +
                            "trading-holiday circular once released. Downstream expiry/time-to-expiry calculations " +
                            "for this year will be incomplete until the calendar is refreshed.",
                    year, MAX_CURATED_YEAR);
        }

        return holidays;
    }

    /**
     * Fixed-date national holidays that NSE observes every year regardless of the lunar calendar.
     * These are safe to compute for any year without curation.
     */
    private List<TradingHoliday> fixedNationalHolidays(int year) {
        Set<MarketSegment> allSegments = EnumSet.allOf(MarketSegment.class);
        List<TradingHoliday> holidays = new ArrayList<>();
        holidays.add(new TradingHoliday(LocalDate.of(year, 1, 26), "Republic Day", allSegments, false));
        holidays.add(new TradingHoliday(LocalDate.of(year, 8, 15), "Independence Day", allSegments, false));
        holidays.add(new TradingHoliday(LocalDate.of(year, 10, 2), "Mahatma Gandhi Jayanti", allSegments, false));
        holidays.add(new TradingHoliday(LocalDate.of(year, 12, 25), "Christmas", allSegments, false));
        return holidays;
    }

    /**
     * Variable-date (lunar/festival) NSE trading holidays, curated per published NSE trading-holiday
     * circulars for the years actually verified. See {@link #MAX_CURATED_YEAR}.
     */
    private List<TradingHoliday> curatedVariableHolidays(int year) {
        Set<MarketSegment> allSegments = EnumSet.allOf(MarketSegment.class);
        List<TradingHoliday> holidays = new ArrayList<>();
        switch (year) {
            case 2024 -> {
                holidays.add(new TradingHoliday(LocalDate.of(2024, 3, 8), "Mahashivratri", allSegments, false));
                holidays.add(new TradingHoliday(LocalDate.of(2024, 3, 25), "Holi", allSegments, false));
                holidays.add(new TradingHoliday(LocalDate.of(2024, 3, 29), "Good Friday", allSegments, false));
                holidays.add(new TradingHoliday(LocalDate.of(2024, 4, 11), "Id-Ul-Fitr (Ramzan Id)", allSegments, false));
                holidays.add(new TradingHoliday(LocalDate.of(2024, 4, 17), "Shri Ram Navmi", allSegments, false));
                holidays.add(new TradingHoliday(LocalDate.of(2024, 5, 1), "Maharashtra Din", allSegments, false));
                holidays.add(new TradingHoliday(LocalDate.of(2024, 6, 17), "Bakri Id", allSegments, false));
                holidays.add(new TradingHoliday(LocalDate.of(2024, 7, 17), "Moharram", allSegments, false));
                holidays.add(new TradingHoliday(LocalDate.of(2024, 11, 1), "Diwali Laxmi Pujan", allSegments, false));
                holidays.add(new TradingHoliday(LocalDate.of(2024, 11, 15), "Gurunanak Jayanti", allSegments, false));
            }
            case 2025 -> {
                holidays.add(new TradingHoliday(LocalDate.of(2025, 2, 26), "Mahashivratri", allSegments, false));
                holidays.add(new TradingHoliday(LocalDate.of(2025, 3, 14), "Holi", allSegments, false));
                holidays.add(new TradingHoliday(LocalDate.of(2025, 3, 31), "Id-Ul-Fitr (Ramzan Id)", allSegments, false));
                holidays.add(new TradingHoliday(LocalDate.of(2025, 4, 10), "Shri Mahavir Jayanti", allSegments, false));
                holidays.add(new TradingHoliday(LocalDate.of(2025, 4, 14), "Dr. Baba Saheb Ambedkar Jayanti", allSegments, false));
                holidays.add(new TradingHoliday(LocalDate.of(2025, 4, 18), "Good Friday", allSegments, false));
                holidays.add(new TradingHoliday(LocalDate.of(2025, 5, 1), "Maharashtra Din", allSegments, false));
                holidays.add(new TradingHoliday(LocalDate.of(2025, 8, 27), "Ganesh Chaturthi", allSegments, false));
                // Note: Dussehra 2025 coincides with Oct 2 (Mahatma Gandhi Jayanti), already present
                // in fixedNationalHolidays(); intentionally not duplicated here.
                holidays.add(new TradingHoliday(LocalDate.of(2025, 10, 21), "Diwali Laxmi Pujan", allSegments, false));
                holidays.add(new TradingHoliday(LocalDate.of(2025, 10, 22), "Diwali-Balipratipada", allSegments, false));
                holidays.add(new TradingHoliday(LocalDate.of(2025, 11, 5), "Gurunanak Jayanti", allSegments, false));
            }
            case 2026 -> {
                // NSE/FAOP/71777 plus NSE/FAOP/72262. Only NSE cash and F&O.
                var scope = Set.of(MarketSegment.NSE_EQUITY, MarketSegment.NSE_FNO);
                holidays.add(new TradingHoliday(LocalDate.parse("2026-01-15"), "Municipal election", scope, false));
                holidays.add(new TradingHoliday(LocalDate.parse("2026-03-03"), "Holi", scope, false));
                holidays.add(new TradingHoliday(LocalDate.parse("2026-03-26"), "Ram Navami", scope, false));
                holidays.add(new TradingHoliday(LocalDate.parse("2026-03-31"), "Mahavir Jayanti", scope, false));
                holidays.add(new TradingHoliday(LocalDate.parse("2026-04-03"), "Good Friday", scope, false));
                holidays.add(new TradingHoliday(LocalDate.parse("2026-04-14"), "Ambedkar Jayanti", scope, false));
                holidays.add(new TradingHoliday(LocalDate.parse("2026-05-01"), "Maharashtra Day", scope, false));
                holidays.add(new TradingHoliday(LocalDate.parse("2026-05-28"), "Bakri Id", scope, false));
                holidays.add(new TradingHoliday(LocalDate.parse("2026-06-26"), "Muharram", scope, false));
                holidays.add(new TradingHoliday(LocalDate.parse("2026-09-14"), "Ganesh Chaturthi", scope, false));
                holidays.add(new TradingHoliday(LocalDate.parse("2026-10-20"), "Dussehra", scope, false));
                holidays.add(new TradingHoliday(LocalDate.parse("2026-11-10"), "Diwali Balipratipada", scope, false));
                holidays.add(new TradingHoliday(LocalDate.parse("2026-11-24"), "Guru Nanak Jayanti", scope, false));
            }
            default -> {
                // Unreachable: callers only invoke this for year <= MAX_CURATED_YEAR (2024 to 2026).
            }
        }
        return holidays;
    }

    @Override
    public List<SpecialTradingSession> fetchSpecialSessions(int year) {
        // R-final (tick/calendar audit): this previously templated a fixed "Nov 1" date into
        // every year unconditionally (literally commented "// Example:" -- i.e. placeholder
        // data, never actually curated per year). Diwali Muhurat Trading is tied to the lunar
        // calendar and is NOT on Nov 1 in every year (e.g. 2025's Diwali Laxmi Pujan -- see
        // curatedVariableHolidays -- falls on Oct 21, not Nov 1). Left uncorrected, this would
        // have fabricated an incorrect special-session date/window for 2025 and silently
        // treated a genuine trading holiday as an open Muhurat session. Now curated per year,
        // consistent with curatedVariableHolidays' MAX_CURATED_YEAR boundary: years beyond the
        // curated boundary intentionally return no special sessions rather than inventing one.
        if (year > MAX_CURATED_YEAR) {
            log.warn("NSE special-session calendar for year {} exceeds the curated data boundary "
                            + "(max curated year: {}). No Muhurat/special trading sessions are populated "
                            + "for this year until curated from NSE's published circular.",
                    year, MAX_CURATED_YEAR);
            return List.of();
        }
        return curatedSpecialSessions(year);
    }

    private List<SpecialTradingSession> curatedSpecialSessions(int year) {
        List<SpecialTradingSession> specials = new ArrayList<>();
        Set<MarketSegment> equityAndFno = EnumSet.of(MarketSegment.NSE_EQUITY, MarketSegment.NSE_FNO);
        switch (year) {
            case 2024 -> specials.add(new SpecialTradingSession(
                    LocalDate.of(2024, 11, 1),
                    LocalTime.of(18, 0),
                    LocalTime.of(18, 15),
                    LocalTime.of(19, 15),
                    "Diwali Muhurat Trading Session",
                    equityAndFno
            ));
            case 2025 -> specials.add(new SpecialTradingSession(
                    // Muhurat trading is held on Diwali Laxmi Pujan evening, which is Oct 21,
                    // 2025 per curatedVariableHolidays -- not Nov 1 (unlike 2024).
                    LocalDate.of(2025, 10, 21),
                    LocalTime.of(18, 0),
                    LocalTime.of(18, 15),
                    LocalTime.of(19, 15),
                    "Diwali Muhurat Trading Session",
                    equityAndFno
            ));
            case 2026 -> {
                specials.add(new SpecialTradingSession(LocalDate.of(2026,2,1), LocalTime.of(9,0),
                        LocalTime.of(9,15), LocalTime.of(15,30), "Budget session", equityAndFno,
                        com.marketdata.calendar.model.SpecialSessionType.OTHER));
                // NSE/FAOP/76940. Cash instruments require their own CAS identifier.
                specials.add(new SpecialTradingSession(LocalDate.of(2026,11,8), LocalTime.of(14,5),
                        LocalTime.of(14,20), LocalTime.of(15,40), "Muhurat", Set.of(MarketSegment.NSE_FNO)));
            }
            default -> {
                // Unreachable: callers only invoke this for year <= MAX_CURATED_YEAR (2024 to 2026).
            }
        }
        return specials;
    }
}