package com.marketdata.calendar.resolver;

import com.marketdata.calendar.model.*;
import com.marketdata.calendar.repository.TradingCalendarRepository;
import org.springframework.stereotype.Component;

import java.time.LocalDate;
import java.time.LocalTime;
import java.time.ZoneId;
import java.time.ZonedDateTime;
import java.util.Optional;

@Component
public class MarketSessionResolver {

    public static final ZoneId IST_ZONE = ZoneId.of("Asia/Kolkata");
    private final TradingDayCalculator tradingDayCalculator;
    private final TradingCalendarRepository repository;

    public MarketSessionResolver(
            TradingDayCalculator tradingDayCalculator,
            TradingCalendarRepository repository
    ) {
        this.tradingDayCalculator = tradingDayCalculator;
        this.repository = repository;
    }

    public MarketSessionState resolveCurrentState(ZonedDateTime zonedDateTime, MarketSegment segment) {
        ZonedDateTime ist = zonedDateTime.withZoneSameInstant(IST_ZONE);
        LocalDate date = ist.toLocalDate();
        LocalTime time = ist.toLocalTime();

        try {
            if (!tradingDayCalculator.isTradingDay(date, segment)) return MarketSessionState.CLOSED;
        } catch (com.marketdata.calendar.service.ContractSessions.MissingTerms unavailable) {
            return MarketSessionState.UNVERIFIED;
        }

        // Special Session Overrides
        Optional<SpecialTradingSession> specialOpt = repository.findSpecialSession(date);
        if (specialOpt.isPresent() && specialOpt.get().segments().contains(segment)) {
            SpecialTradingSession spec = specialOpt.get();
            LocalTime effectivePreOpenStart = spec.preOpenStart() != null ? spec.preOpenStart() : spec.regularTradingStart();
            if (time.isBefore(effectivePreOpenStart)) return MarketSessionState.CLOSED;
            if (time.isBefore(spec.regularTradingStart())) return MarketSessionState.PRE_OPEN;
            if (time.isBefore(spec.regularTradingEnd())) {
                // An EARLY_CLOSURE session is still a standard daytime trading session, merely
                // shortened -- it must report REGULAR_TRADING (KI-17), not the SPECIAL_SESSION
                // state reserved for genuinely non-standard sessions such as Muhurat trading.
                return spec.sessionType() == SpecialSessionType.EARLY_CLOSURE
                        ? MarketSessionState.REGULAR_TRADING
                        : MarketSessionState.SPECIAL_SESSION;
            }
            return MarketSessionState.CLOSED;
        }

        // Standard Schedule Execution
        MarketTimingConfig config = com.marketdata.calendar.service.NseSchedule.hours(date, segment);

        if (time.isBefore(config.standardPreOpenStart())) {
            return MarketSessionState.CLOSED;
        }
        if (time.isBefore(config.standardPreOpenEnd())) {
            return MarketSessionState.PRE_OPEN;
        }
        if (time.isBefore(config.standardTradingStart())) {
            return MarketSessionState.PRE_OPEN_BUFFER;
        }
        if (time.isBefore(config.standardTradingEnd())) {
            return MarketSessionState.REGULAR_TRADING;
        }
        if (!time.isAfter(config.standardPostCloseEnd())) {
            return MarketSessionState.POST_CLOSE;
        }

        return MarketSessionState.CLOSED;
    }
}