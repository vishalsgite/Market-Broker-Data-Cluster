package com.marketdata.calendar.service;

import com.marketdata.calendar.event.MarketStateEventPublisher;
import com.marketdata.calendar.event.MarketStateTransitionEvent;
import com.marketdata.calendar.model.*;
import com.marketdata.calendar.provider.ExchangeHolidayProvider;
import com.marketdata.calendar.repository.TradingCalendarRepository;
import com.marketdata.calendar.resolver.DerivativeExpiryResolver;
import com.marketdata.calendar.resolver.MarketSessionResolver;
import com.marketdata.calendar.resolver.TradingDayCalculator;
import jakarta.annotation.PostConstruct;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.stereotype.Service;

import java.time.Clock;
import java.time.Instant;
import java.time.LocalDate;
import java.time.LocalTime;
import java.time.ZonedDateTime;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.concurrent.ConcurrentHashMap;

@Service
public class TradingCalendarServiceImpl implements TradingCalendarService {

    private static final Logger log = LoggerFactory.getLogger(TradingCalendarServiceImpl.class);

    private final TradingCalendarRepository repository;
    private final ExchangeHolidayProvider holidayProvider;
    private final TradingDayCalculator tradingDayCalculator;
    private final DerivativeExpiryResolver expiryResolver;
    private final MarketSessionResolver sessionResolver;
    private final MarketStateEventPublisher eventPublisher;
    private final Clock clock;

    // Fast-lookup in-memory cache for state comparison
    private final Map<MarketSegment, MarketSessionState> lastKnownStates = new ConcurrentHashMap<>();

    public TradingCalendarServiceImpl(
            TradingCalendarRepository repository,
            ExchangeHolidayProvider holidayProvider,
            TradingDayCalculator tradingDayCalculator,
            DerivativeExpiryResolver expiryResolver,
            MarketSessionResolver sessionResolver,
            MarketStateEventPublisher eventPublisher,
            Clock clock
    ) {
        this.repository = repository;
        this.holidayProvider = holidayProvider;
        this.tradingDayCalculator = tradingDayCalculator;
        this.expiryResolver = expiryResolver;
        this.sessionResolver = sessionResolver;
        this.eventPublisher = eventPublisher;
        this.clock = clock;
    }

    @PostConstruct
    public void init() {
        ZonedDateTime now = ZonedDateTime.now(clock).withZoneSameInstant(MarketSessionResolver.IST_ZONE);
        syncAnnualHolidays(now.getYear());

        // Initialize state cache
        for (MarketSegment segment : MarketSegment.values()) {
            MarketSessionState state = sessionResolver.resolveCurrentState(now, segment);
            lastKnownStates.put(segment, state);
            log.info("Initialized Market State: Segment={}, State={}", segment, state);
        }
    }

    @Override
    public MarketSessionState getCurrentSessionState(MarketSegment segment) {
        ZonedDateTime now = ZonedDateTime.now(clock).withZoneSameInstant(MarketSessionResolver.IST_ZONE);
        MarketSessionState currentState = sessionResolver.resolveCurrentState(now, segment);
        MarketSessionState previousState = lastKnownStates.put(segment, currentState);

        // Detect State Boundary Transition
        if (previousState != null && previousState != currentState) {
            MarketStateTransitionEvent event = new MarketStateTransitionEvent(
                    segment,
                    previousState,
                    currentState,
                    now.toLocalDate(),
                    Instant.now(),
                    "SESSION_RESOLUTION_MONITOR"
            );
            eventPublisher.broadcastStateTransition(event);
        }

        return currentState;
    }

    @Override
    public boolean isCurrentTimeTradingWindow(MarketSegment segment) {
        return getCurrentSessionState(segment).isLiveFeedAllowed();
    }

    @Override
    public TradingSessionWindow getSessionWindow(LocalDate date, MarketSegment segment) {
        if (!tradingDayCalculator.isTradingDay(date, segment)) {
            return TradingSessionWindow.closed(date, segment);
        }

        MarketSessionState currentState = sessionResolver.resolveCurrentState(
                date.atStartOfDay(MarketSessionResolver.IST_ZONE), segment
        );

        MarketTimingConfig cfg = com.marketdata.calendar.service.NseSchedule.hours(date, segment);

        // Historical/live derivation (see DerivationSessionBoundaryResolver) consumes this window
        // directly as the session bounds for candle aggregation; it must reflect the actual special
        // session schedule rather than the standard daytime schedule whenever one applies (Task 2.9).
        Optional<SpecialTradingSession> specialOpt = repository.findSpecialSession(date);
        if (specialOpt.isPresent() && specialOpt.get().segments().contains(segment)) {
            SpecialTradingSession spec = specialOpt.get();
            boolean isEarlyClosure = spec.sessionType() == SpecialSessionType.EARLY_CLOSURE;

            // EARLY_CLOSURE keeps the standard morning open (only the close is shortened); any other
            // special-session type (e.g. MUHURAT) is an isolated window defined entirely by the
            // curated special-session record, since it does not share the standard daytime schedule.
            LocalTime preOpenStart = isEarlyClosure ? cfg.standardPreOpenStart()
                    : (spec.preOpenStart() != null ? spec.preOpenStart() : spec.regularTradingStart());
            LocalTime preOpenEnd = isEarlyClosure ? cfg.standardPreOpenEnd() : spec.regularTradingStart();
            LocalTime tradingStart = isEarlyClosure ? cfg.standardTradingStart() : spec.regularTradingStart();
            LocalTime tradingEnd = spec.regularTradingEnd();
            // No distinct post-close buffer is curated for special sessions; the session is treated
            // as fully closed immediately once regularTradingEnd passes rather than inventing one.
            LocalTime postCloseEnd = tradingEnd;

            return new TradingSessionWindow(
                    date, segment, currentState, preOpenStart, preOpenEnd, tradingStart, tradingEnd, postCloseEnd, true
            );
        }

        return new TradingSessionWindow(
                date,
                segment,
                currentState,
                cfg.standardPreOpenStart(),
                cfg.standardPreOpenEnd(),
                cfg.standardTradingStart(),
                cfg.standardTradingEnd(),
                cfg.standardPostCloseEnd(),
                true
        );
    }

    @Override
    public LocalDate getPreviousTradingDay(LocalDate date, MarketSegment segment) {
        return tradingDayCalculator.getPreviousTradingDay(date, segment);
    }

    @Override
    public LocalDate getNextTradingDay(LocalDate date, MarketSegment segment) {
        return tradingDayCalculator.getNextTradingDay(date, segment);
    }

    @Override
    public LocalDate resolveExpiryDate(LocalDate theoreticalDate, MarketSegment segment) {
        return expiryResolver.resolveActualExpiryDate(theoreticalDate, segment);
    }

    @Override
    public void syncAnnualHolidays(int year) {
        List<TradingHoliday> holidays = holidayProvider.fetchOfficialHolidays(year);
        repository.saveHolidays(holidays);

        List<SpecialTradingSession> specials = holidayProvider.fetchSpecialSessions(year);
        repository.saveSpecialSessions(specials);

        log.info("Synchronized {} holidays and {} special sessions for year {}", holidays.size(), specials.size(), year);
    }

    @Override
    public List<TradingHoliday> getHolidays(int year) {
        return repository.getHolidaysForYear(year);
    }
}