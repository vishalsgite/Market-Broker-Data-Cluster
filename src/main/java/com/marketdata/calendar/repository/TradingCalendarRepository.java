package com.marketdata.calendar.repository;

import com.marketdata.calendar.model.SpecialTradingSession;
import com.marketdata.calendar.model.TradingHoliday;

import java.time.LocalDate;
import java.time.Instant;
import com.marketdata.calendar.model.MarketSegment;
import java.util.Collection;
import java.util.List;
import java.util.Optional;

public interface TradingCalendarRepository {
    /** Proof for a complete annual manifest matching the current exception rows. */
    Optional<String> attestedVersion(int year, MarketSegment segment, Instant asOf);
    void saveHolidays(Collection<TradingHoliday> holidays);
    List<TradingHoliday> getHolidaysForYear(int year);
    Optional<TradingHoliday> findHoliday(LocalDate date);
    void saveSpecialSessions(Collection<SpecialTradingSession> sessions);
    Optional<SpecialTradingSession> findSpecialSession(LocalDate date);
    List<SpecialTradingSession> getSpecialSessionsForYear(int year);
}