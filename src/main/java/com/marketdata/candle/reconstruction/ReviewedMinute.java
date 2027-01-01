package com.marketdata.candle.reconstruction;

import com.marketdata.calendar.service.ContractSessions;
import com.marketdata.candle.model.CandleBar;
import com.marketdata.common.models.NormalizedTick;
import com.marketdata.observation.ObservationOrder;
import org.springframework.jdbc.core.JdbcTemplate;

import java.math.BigDecimal;
import java.sql.Timestamp;
import java.time.Instant;
import java.util.ArrayList;

/** Separate, reviewed minute. Never writes to the live tick table, quote cache or counters. */
final class ReviewedMinute {
    private ReviewedMinute() {}
    private record Input(Instant time, String generation, String master, BigDecimal price, Long volume, Long oi,
                         Instant traded, Integer quantity) {}
    private static final String ROWS = """
            SELECT time, observation_provenance #>> '{wire,delivery,generation}',
                observation_provenance #>> '{wire,masterVersion}',last_price,volume_traded,open_interest,
                CASE WHEN observation_provenance->>'exactLastTrade' IS NULL THEN last_traded_timestamp END,
                last_traded_quantity
            FROM market_tick_observations
            WHERE candle_provider='KITE' AND canonical_instrument_id=? AND instrument_token=?
              AND time>=? AND time<?
            """;

    static CandleBar build(JdbcTemplate db,ReviewStore.Proposal p,ContractSessions.Schedule plan,
                           NormalizedTick tick,Instant known) {
        var original=tick.wireObservation();
        var generation=original.delivery().generation().toString();
        var master=original.masterVersion().toString();
        org.springframework.jdbc.core.RowMapper<Input> read=(rs,i)->new Input(rs.getTimestamp(1).toInstant(),
                rs.getString(2),rs.getString(3),rs.getBigDecimal(4),rs.getObject(5,Long.class),rs.getObject(6,Long.class),
                rs.getTimestamp(7)==null ? null : rs.getTimestamp(7).toInstant(),rs.getObject(8,Integer.class));
        var prior=db.query(ROWS+" AND volume_traded IS NOT NULL ORDER BY "+ObservationOrder.sql(true)+" LIMIT 1",
                read,p.canonical(),p.token(),Timestamp.from(plan.open()),Timestamp.from(p.bucket()));
        if (prior.size()!=1 || !generation.equals(prior.getFirst().generation) || !master.equals(prior.getFirst().master)
                || !plan.validPrice(prior.getFirst().price) || prior.getFirst().time.isBefore(p.bucket().minusSeconds(60))
                || !plan.permits(prior.getFirst().time,p.bucket()))
            throw new IllegalStateException("No comparable counter baseline");
        var rows=db.query(ROWS+" ORDER BY "+ObservationOrder.sql(false),read,p.canonical(),p.token(),
                Timestamp.from(p.bucket()),Timestamp.from(p.bucket().plusSeconds(60)));
        var values=new ArrayList<CommittedCandleStore.Observation>();
        var corrected=new CommittedCandleStore.Observation(p.price(),p.cumulative(),p.oi(),null,
                original.delivery().generation(),original.masterVersion(),tick.exchangeTimestamp(),
                tick.lastTradedTimestamp(),tick.lastTradedQuantity());
        boolean inserted=false;
        for (var row:rows) {
            if (!generation.equals(row.generation) || !master.equals(row.master) || !plan.validPrice(row.price)
                    || row.time.equals(tick.exchangeTimestamp()))
                throw new IllegalStateException("Ambiguous correction order or authority");
            if (!inserted && row.time.isAfter(tick.exchangeTimestamp())) {
                values.add(corrected);
                inserted=true;
            }
            values.add(new CommittedCandleStore.Observation(row.price,row.volume,row.oi,null,
                    original.delivery().generation(),original.masterVersion(),row.time,row.traded,row.quantity));
        }
        if (!inserted) values.add(corrected);
        // Review replaces the disputed fields only. It cannot confer a new trade
        // clock or convert an old, unchanged last trade into a contribution.
        var base=prior.getFirst().volume;
        if (!CommittedCandleReconstruction.validCounters(values,base))
            throw new IllegalArgumentException("Invalid reviewed counters");
        var selected=TradeEvidence.select(plan,p.bucket(),values,base);
        if (selected.unavailable()!=null || selected.trades().stream().noneMatch(
                row -> tick.exchangeTimestamp().equals(row.exchange())))
            throw new IllegalStateException("Unverified reviewed trade");
        return CommittedCandleReconstruction.computeMinute(p.token(),p.bucket(),selected.trades(),base,known);
    }
}
