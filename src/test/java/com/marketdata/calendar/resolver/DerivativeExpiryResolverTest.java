package com.marketdata.calendar.resolver;

import com.marketdata.calendar.model.MarketSegment;
import com.marketdata.calendar.model.SpecialTradingSession;
import com.marketdata.calendar.model.TradingHoliday;
import com.marketdata.calendar.repository.TradingCalendarRepository;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

import java.time.LocalDate;
import java.util.EnumSet;
import java.util.HashMap;
import java.util.Map;
import java.util.Optional;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.when;

class DerivativeExpiryResolverTest {

    private final Map<LocalDate, TradingHoliday> holidays = new HashMap<>();
    private TradingCalendarRepository repository;
    private DerivativeExpiryResolver resolver;

    @BeforeEach
    void setUp() {
        holidays.clear();
        repository = mock(TradingCalendarRepository.class);
        when(repository.attestedVersion(org.mockito.Mockito.anyInt(),org.mockito.Mockito.any(),
                org.mockito.Mockito.any())).thenReturn(Optional.of("fixture-version"));
        when(repository.findSpecialSession(org.mockito.ArgumentMatchers.any())).thenReturn(Optional.empty());
        when(repository.findHoliday(org.mockito.ArgumentMatchers.any())).thenAnswer(invocation -> {
            LocalDate date = invocation.getArgument(0);
            return Optional.ofNullable(holidays.get(date));
        });
        TradingDayCalculator calculator = new TradingDayCalculator(repository);
        resolver = new DerivativeExpiryResolver(calculator);
    }

    private void markHoliday(LocalDate date) {
        holidays.put(date, new TradingHoliday(date, "test-holiday", EnumSet.allOf(MarketSegment.class), false));
    }

    @Test
    void preJune2025NseMonthlyExpiryUsesLastThursday() {
        // March 2025 is before the June 25 2025 Tuesday-expiry circular takes effect.
        LocalDate resolved = resolver.resolveMonthlyExpiry(2025, 3, MarketSegment.NSE_FNO);

        assertEquals(LocalDate.of(2025, 3, 27), resolved); // last Thursday of March 2025
    }

    @Test
    void postJune2025NseMonthlyExpiryUsesLastTuesday() {
        // August 2025 is fully after the circular's June 25 2025 effective date.
        LocalDate resolved = resolver.resolveMonthlyExpiry(2025, 8, MarketSegment.NSE_FNO);

        assertEquals(LocalDate.of(2025, 8, 26), resolved); // last Tuesday of August 2025
    }

    @Test
    void bseSegmentMonthlyExpiryRemainsThursdayRegardlessOfNseCircular() {
        LocalDate resolved = resolver.resolveMonthlyExpiry(2025, 8, MarketSegment.BSE_FNO);

        assertEquals(LocalDate.of(2025, 8, 28), resolved); // last Thursday of August 2025, unaffected by NSE circular
    }

    @Test
    void monthlyExpiryRollsBackWhenTheResolvedWeekdayIsAHoliday() {
        LocalDate lastTuesdayOfAugust2025 = LocalDate.of(2025, 8, 26);
        markHoliday(lastTuesdayOfAugust2025);

        LocalDate resolved = resolver.resolveMonthlyExpiry(2025, 8, MarketSegment.NSE_FNO);

        assertEquals(LocalDate.of(2025, 8, 25), resolved); // previous trading day (Monday)
    }

    @Test
    void weeklyExpiryResolvesToTuesdayOfTheGivenWeekPostJune2025() {
        LocalDate anyDayInWeek = LocalDate.of(2025, 9, 10); // a Wednesday
        LocalDate resolved = resolver.resolveWeeklyExpiry(anyDayInWeek, MarketSegment.NSE_FNO);

        assertEquals(LocalDate.of(2025, 9, 9), resolved); // Tuesday of that ISO week
    }

    @Test
    void weeklyExpiryResolvesToThursdayOfTheGivenWeekPreJune2025() {
        LocalDate anyDayInWeek = LocalDate.of(2025, 1, 15); // a Wednesday
        LocalDate resolved = resolver.resolveWeeklyExpiry(anyDayInWeek, MarketSegment.NSE_FNO);

        assertEquals(LocalDate.of(2025, 1, 16), resolved); // Thursday of that ISO week
    }

    @Test
    void yearBoundaryMonthlyExpiryResolvesCorrectlyAcrossDecemberToJanuary() {
        LocalDate decemberExpiry = resolver.resolveMonthlyExpiry(2025, 12, MarketSegment.NSE_FNO);
        LocalDate januaryExpiry = resolver.resolveMonthlyExpiry(2026, 1, MarketSegment.NSE_FNO);

        assertEquals(LocalDate.of(2025, 12, 30), decemberExpiry); // last Tuesday of Dec 2025
        assertEquals(LocalDate.of(2026, 1, 27), januaryExpiry); // last Tuesday of Jan 2026
    }

    @Test
    void leapYearFebruaryMonthlyExpiryResolvesCorrectly() {
        LocalDate resolved = resolver.resolveMonthlyExpiry(2024, 2, MarketSegment.NSE_FNO);

        assertEquals(LocalDate.of(2024, 2, 29), resolved); // last Thursday of Feb 2024 (leap year, pre-circular)
    }

    @Test
    void theoreticalExpiryThatIsAlreadyATradingDayIsReturnedUnchanged() {
        LocalDate tradingDay = LocalDate.of(2025, 8, 26); // Tuesday, no holiday marked
        LocalDate resolved = resolver.resolveActualExpiryDate(tradingDay, MarketSegment.NSE_FNO);

        assertEquals(tradingDay, resolved);
    }
}
