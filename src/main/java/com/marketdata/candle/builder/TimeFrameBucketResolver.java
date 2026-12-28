package com.marketdata.candle.builder;

import com.marketdata.candle.model.TimeFrame;
import org.springframework.stereotype.Component;

import com.marketdata.calendar.model.MarketSegment;
import com.marketdata.calendar.model.MarketTimingConfig;
import com.marketdata.historical.derivation.DerivationSessionBoundaryResolver;
import com.marketdata.historical.derivation.DerivationSessionBoundaryResolver.SessionBoundary;
import org.springframework.beans.factory.annotation.Autowired;

import java.time.Instant;
import java.util.Optional;

import static com.marketdata.common.constants.MarketTimeConstants.IST_ZONE_ID;

@Component
public class TimeFrameBucketResolver {
    private final DerivationSessionBoundaryResolver sessions;

    @Autowired
    public TimeFrameBucketResolver(DerivationSessionBoundaryResolver sessions) {
        this.sessions = java.util.Objects.requireNonNull(sessions);
    }

    /** Standalone standard-session fixtures. Spring always supplies the dated calendar. */
    public TimeFrameBucketResolver() {
        this.sessions = null;
    }

    /** Only full intraday windows. The one-minute event carries no segment.
     * When the two in-scope segment schedules disagree we cannot safely guess. */
    public Optional<Instant> rollupStart(Instant minute, TimeFrame frame) {
        var day = minute.atZone(IST_ZONE_ID).toLocalDate();
        SessionBoundary window;
        if (sessions != null) {
            var equity = sessions.resolve(day, MarketSegment.NSE_EQUITY);
            if (equity.isEmpty() || !equity.equals(sessions.resolve(day, MarketSegment.NSE_FNO))) {
                return Optional.empty();
            }
            window = equity.get();
        } else {
            var regular = MarketTimingConfig.defaultNseEquity();
            window = new SessionBoundary(day.atTime(regular.standardTradingStart()).atZone(IST_ZONE_ID).toInstant(),
                    day.atTime(regular.standardTradingEnd()).atZone(IST_ZONE_ID).toInstant());
        }
        return rollupStart(minute,frame,window);
    }

    public static Optional<Instant> rollupStart(Instant minute, TimeFrame frame, SessionBoundary window) {
        if (minute.isBefore(window.sessionStart()) || !minute.isBefore(window.sessionEnd())) return Optional.empty();
        var elapsed = java.time.Duration.between(window.sessionStart(), minute);
        if (elapsed.getNano() != 0 || elapsed.getSeconds() % 60 != 0) return Optional.empty();
        var start = window.sessionStart().plusSeconds(elapsed.getSeconds() / frame.getSeconds() * frame.getSeconds());
        return start.plus(frame.getDuration()).isAfter(window.sessionEnd()) ? Optional.empty() : Optional.of(start);
    }


    /**
     * Snaps an arbitrary exchange timestamp to the standard floor boundary of a given TimeFrame.
     * Example: 09:15:34.250 on 1m -> 09:15:00.000 UTC
     */
    public Instant resolveFloorBucket(Instant timestamp, TimeFrame timeFrame) {
        long epochSeconds = timestamp.getEpochSecond();
        long frameSeconds = timeFrame.getSeconds();
        long floorSeconds = (epochSeconds / frameSeconds) * frameSeconds;
        return Instant.ofEpochSecond(floorSeconds);
    }

    public Instant resolveCeilingBucket(Instant timestamp, TimeFrame timeFrame) {
        Instant floor = resolveFloorBucket(timestamp, timeFrame);
        return floor.plus(timeFrame.getDuration());
    }

    public boolean isSameBucket(Instant t1, Instant t2, TimeFrame timeFrame) {
        return resolveFloorBucket(t1, timeFrame).equals(resolveFloorBucket(t2, timeFrame));
    }
}