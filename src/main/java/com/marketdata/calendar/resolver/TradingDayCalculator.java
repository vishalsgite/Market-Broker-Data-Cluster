package com.marketdata.calendar.resolver;

import com.marketdata.calendar.model.MarketSegment;
import com.marketdata.calendar.model.SpecialTradingSession;
import com.marketdata.calendar.model.TradingHoliday;
import com.marketdata.calendar.repository.TradingCalendarRepository;
import org.springframework.stereotype.Component;

import java.time.DayOfWeek;
import java.time.LocalDate;
import java.util.Optional;

@Component
public class TradingDayCalculator {

    private final TradingCalendarRepository repository;

    public TradingDayCalculator(TradingCalendarRepository repository) {
        this.repository = repository;
    }

    public boolean isTradingDay(LocalDate date, MarketSegment segment) {
        if ((segment == MarketSegment.NSE_EQUITY || segment == MarketSegment.NSE_FNO)
                && repository.attestedVersion(date.getYear(), segment, java.time.Instant.now()).isEmpty())
            throw new com.marketdata.calendar.service.ContractSessions.MissingTerms();
        // 1. Check for explicit Special Trading Session (e.g. Saturday DR drill or Muhurat trading)
        Optional<SpecialTradingSession> specialOpt = repository.findSpecialSession(date);
        if (specialOpt.isPresent() && specialOpt.get().segments().contains(segment)) {
            return true;
        }

        // 2. Standard Weekends Check
        DayOfWeek dow = date.getDayOfWeek();
        if (dow == DayOfWeek.SATURDAY || dow == DayOfWeek.SUNDAY) {
            return false;
        }

        // 3. Official Exchange Holiday Check
        Optional<TradingHoliday> holidayOpt = repository.findHoliday(date);
        return holidayOpt.isEmpty() || !holidayOpt.get().appliesTo(segment);
    }

    public LocalDate getPreviousTradingDay(LocalDate fromDate, MarketSegment segment) {
        LocalDate candidate = fromDate.minusDays(1);
        while (!isTradingDay(candidate, segment)) {
            candidate = candidate.minusDays(1);
        }
        return candidate;
    }

    public LocalDate getNextTradingDay(LocalDate fromDate, MarketSegment segment) {
        LocalDate candidate = fromDate.plusDays(1);
        while (!isTradingDay(candidate, segment)) {
            candidate = candidate.plusDays(1);
        }
        return candidate;
    }
}