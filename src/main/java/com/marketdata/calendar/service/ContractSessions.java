package com.marketdata.calendar.service;

import com.marketdata.calendar.model.*;
import com.marketdata.calendar.repository.TradingCalendarRepository;
import com.marketdata.instrument.canonical.InstrumentClass;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.stereotype.Service;

import java.sql.Timestamp;
import java.time.*;
import java.util.*;

import static com.marketdata.common.constants.MarketTimeConstants.IST_ZONE_ID;

/** Grid authority is never a grant of mapping, trade, settlement or valuation authority. */
@Service
public final class ContractSessions {
    public enum Auction { NOT_APPLICABLE, UNCONFIRMED, SCHEDULED, EXCLUDED }
    public enum Status { SCHEDULED, HALTED, CONFIRMED_NO_TRADE, UNCERTAIN, CLOSED }
    public record Interval(UUID event, String action, Instant start, Instant end, Instant knownAt) {}
    public record Schedule(UUID canonical, long token, LocalDate expiryDate, InstrumentClass product,
                           String version, TradingSessionWindow hours, Instant open, Instant close,
                           Instant settlementReferenceStart, Instant settlementReferenceEnd,
                           Auction auction, Instant auctionEnd, Instant confirmationEnd,
                           Instant uncertainFrom, List<Interval> exceptions,
                           @com.fasterxml.jackson.annotation.JsonIgnore java.math.BigDecimal tickSize) {
        public boolean validPrice(java.math.BigDecimal price) {
            return product == InstrumentClass.INDEX ? price != null && price.signum() > 0
                    : com.marketdata.instrument.canonical.TradedPrice.onGrid(price,tickSize);
        }
        public boolean tradeRequired() { return product != InstrumentClass.INDEX; }

        public Status status(Instant from, Instant until) {
            if (!hours.isTradingDay() || !from.isBefore(until) || from.isBefore(open) || until.isAfter(close))
                return Status.CLOSED;
            if (uncertainFrom!=null && until.isAfter(uncertainFrom)) return Status.UNCERTAIN;
            Status result = Status.SCHEDULED;
            for (var e : exceptions) {
                if (!e.start.isBefore(until) || e.end != null && !e.end.isAfter(from)) continue;
                if (e.start.isAfter(from) || e.end != null && e.end.isBefore(until)) return Status.UNCERTAIN;
                Status next = switch (e.action) {
                    case "HALT","RESUME","CORRECT" -> Status.HALTED;
                    case "NO_TRADE" -> Status.CONFIRMED_NO_TRADE;
                    default -> Status.UNCERTAIN;
                };
                if (result != Status.SCHEDULED && next != result) return Status.UNCERTAIN;
                result = next;
            }
            return result;
        }
        /** Start of the current uninterrupted span. Call only after status has allowed the bucket. */
        public Instant continuousFrom(Instant at) {
            var start=open;
            for (var interval:exceptions)
                if (interval.end()!=null && !interval.end().isAfter(at) && interval.end().isAfter(start))
                    start=interval.end();
            return start;
        }
        public boolean permits(Instant from, Instant until) { return status(from,until)==Status.SCHEDULED; }
    }

    private final TradingCalendarService calendar;
    private final TradingCalendarRepository repository;
    private final JdbcTemplate db;
    private final Set<String> indexNames;

    public ContractSessions(TradingCalendarService calendar, TradingCalendarRepository repository, JdbcTemplate db,
                            @Value("${marketdata.calendar.index-underlyings:NIFTY}") Set<String> indexNames) {
        this.calendar=calendar;
        this.repository=repository;
        this.db=db;
        this.indexNames=Set.copyOf(indexNames);
    }

    /** A still-listed expiry is removed at its own continuous close. Keep transport
     * availability independent for later contracts and reference products. */
    public LocalDate firstLiveExpiry(LocalDate day, Instant now) {
        if (!day.equals(now.atZone(IST_ZONE_ID).toLocalDate())) return day;
        TradingSessionWindow base;
        try {
            base=calendar.getSessionWindow(day,MarketSegment.NSE_FNO);
        } catch (MissingTerms unavailable) {
            // Never certify the expiring series while the actual close is unknown.
            return day.plusDays(1);
        }
        var rule=NseSchedule.forDay(day);
        var close=rule!=null && repository.findSpecialSession(day)
                .filter(x->x.segments().contains(MarketSegment.NSE_FNO)).isEmpty()
                ? rule.expiryEnd() : base.tradingEnd();
        return !base.isTradingDay() || !now.isBefore(at(day,close)) ? day.plusDays(1) : day;
    }

    private record Terms(UUID id,long token,InstrumentClass product,String underlying,LocalDate expiry,String exchange,java.math.BigDecimal tickSize) {}

    public Schedule at(LocalDate date, Long token, UUID id, Instant cutoff) {
        if (id==null && token==null) throw new IllegalArgumentException("Missing instrument");
        var rows=db.query("""
                SELECT DISTINCT canonical_instrument_id,instrument_token,instrument_class,underlying,expiry_date,exchange,
                       lot_size,tick_size,strike_price,option_type
                  FROM kite_contract_vintage
                 WHERE instrument_token=coalesce(?::bigint,instrument_token)
                   AND canonical_instrument_id=coalesce(?::uuid,canonical_instrument_id)
                   AND available_at<=least(?,statement_timestamp())
                   AND valid_from<? AND coalesce(valid_to,'infinity')>?
                """,(rs,i)->new Terms(rs.getObject(1,UUID.class),rs.getLong(2),
                        InstrumentClass.valueOf(rs.getString(3)),rs.getString(4),rs.getObject(5,LocalDate.class),
                        rs.getString(6),rs.getBigDecimal("tick_size")),token,id,Timestamp.from(cutoff.truncatedTo(java.time.temporal.ChronoUnit.MICROS)),Timestamp.from(at(date.plusDays(1),LocalTime.MIN)),
                Timestamp.from(at(date,LocalTime.MIN)));
        if (rows.size()!=1) throw new MissingTerms();
        var k=rows.getFirst();
        boolean fo=k.product==InstrumentClass.FUTURE || k.product==InstrumentClass.OPTION;
        if (fo && (!"NFO".equals(k.exchange) || k.expiry==null || date.isAfter(k.expiry)
                || !indexNames.contains(k.underlying)) || !fo && !"NSE".equals(k.exchange)) throw new MissingTerms();
        var segment=fo ? MarketSegment.NSE_FNO : MarketSegment.NSE_EQUITY;
        String approval=repository.attestedVersion(date.getYear(),segment,cutoff).orElseThrow(MissingTerms::new);
        var window=calendar.getSessionWindow(date,segment);
        var rule=NseSchedule.forDay(date);
        boolean special=repository.findSpecialSession(date).filter(s->s.segments().contains(segment)).isPresent();
        boolean normal=window.isTradingDay() && !special && rule!=null;
        boolean expiring=normal && fo && date.equals(k.expiry);
        if (expiring) window=new TradingSessionWindow(date,segment,window.currentState(),window.preOpenStart(),
                window.preOpenEnd(),window.tradingStart(),rule.expiryEnd(),rule.expiryEnd(),true);
        record Revision(UUID id,String state,LocalTime open,LocalTime close,LocalTime auction,LocalTime confirmation) {}
        var revision=db.query("""
                SELECT id,state,opens,closes,auction_end,confirmation_end FROM market_day_revision
                WHERE day=? AND canonical=? AND known_at<=least(?,statement_timestamp())
                ORDER BY known_at DESC LIMIT 1
                """,(rs,i)->new Revision(rs.getObject(1,UUID.class),rs.getString(2),rs.getObject(3,LocalTime.class),
                rs.getObject(4,LocalTime.class),rs.getObject(5,LocalTime.class),
                rs.getObject(6,LocalTime.class)),date,k.id,Timestamp.from(cutoff.truncatedTo(java.time.temporal.ChronoUnit.MICROS))).stream().findFirst();
        // The cash CAS identifier is independent of FO series, benchmark and index membership.
        boolean cash=k.product==InstrumentClass.EQUITY;
        var auction=normal && cash ? Auction.UNCONFIRMED : Auction.NOT_APPLICABLE;
        Instant auctionEnd=normal && cash ? at(date,rule.auctionEnd()) : null;
        Instant confirmation=normal && cash ? at(date,rule.confirmationEnd()) : null;
        Instant uncertain=normal && cash && rule.eligibleCashEnd().isBefore(rule.cashEnd())
                ? at(date,rule.eligibleCashEnd()) : null;
        if (revision.isPresent()) {
            var rev=revision.get();
            if ("UNRESOLVED".equals(rev.state)) throw new MissingTerms();
            window="CLOSED".equals(rev.state) ? TradingSessionWindow.closed(date,segment)
                    : new TradingSessionWindow(date,segment,MarketSessionState.SPECIAL_SESSION,rev.open,rev.open,
                    rev.open,rev.close,rev.close,true);
            if (rev.auction!=null && !cash) throw new MissingTerms();
            auction=!cash || !window.isTradingDay() ? Auction.NOT_APPLICABLE :
                    rev.auction==null ? Auction.EXCLUDED : Auction.SCHEDULED;
            auctionEnd=rev.auction==null ? null : at(date,rev.auction);
            confirmation=rev.confirmation==null ? null : at(date,rev.confirmation);
            uncertain=null;
            expiring=false;
        }
        var open=at(date,window.tradingStart());
        var close=at(date,window.tradingEnd());
        if (window.isTradingDay() && !close.isAfter(open)) throw new MissingTerms();
        var exceptions=db.query("""
                WITH latest AS (
                    SELECT DISTINCT ON(incident) * FROM market_status
                     WHERE segment=? AND (canonical IS NULL OR canonical=?) AND known_at<=least(?,statement_timestamp())
                     ORDER BY incident,known_at DESC)
                SELECT event_id,action,starts_at,ends_at,known_at FROM latest
                 WHERE starts_at<? AND (ends_at IS NULL OR ends_at>?) ORDER BY event_id
                """,(rs,i)->new Interval(rs.getObject(1,UUID.class),rs.getString(2),rs.getTimestamp(3).toInstant(),
                rs.getTimestamp(4)==null ? null : rs.getTimestamp(4).toInstant(),rs.getTimestamp(5).toInstant()),
                segment.name(),k.id,Timestamp.from(cutoff.truncatedTo(java.time.temporal.ChronoUnit.MICROS)),Timestamp.from(close),Timestamp.from(open));
        String version=approval+"/"+revision.map(x->x.id().toString()).orElse(rule==null ? "BASE" : rule.version())+"/"+date+"/"+open+"/"+close;
        return new Schedule(k.id,k.token,k.expiry,k.product,version,window,open,close,
                expiring ? at(date,rule.settlementStart()) : null,expiring ? at(date,rule.cashEnd()) : null,
                auction,auctionEnd,confirmation,uncertain,
                List.copyOf(exceptions),k.tickSize);
    }

    /** A session start requires an independently attested counter. No seed carries
     * across source generations, master versions, halts or calendar revisions. */
    public Long openingCounter(Schedule plan, String provider, UUID generation, UUID master, Instant cutoff) {
        if (generation==null || master==null || !plan.tradeRequired()) return null;
        return db.query("""
                SELECT c.counter FROM market_open_counter c
                JOIN market_reviewer r ON r.actor=c.actor AND r.source=c.provider AND r.purpose='HISTORY'
                WHERE c.canonical=? AND c.token=? AND c.session_open=? AND c.provider=?
                  AND c.generation=? AND c.master=? AND c.known_at<=least(?,statement_timestamp())
                """, (rs,i)->rs.getLong(1),plan.canonical(),plan.token(),Timestamp.from(plan.open()),
                provider,generation,master,Timestamp.from(cutoff.truncatedTo(java.time.temporal.ChronoUnit.MICROS)))
                .stream().findFirst().orElse(null);
    }

    public static final class MissingTerms extends IllegalStateException {
        public MissingTerms() { super("Missing or ambiguous applicable NSE contract or calendar evidence"); }
    }
    private static Instant at(LocalDate date, LocalTime time) {
        return date.atTime(time).atZone(IST_ZONE_ID).toInstant();
    }
}
