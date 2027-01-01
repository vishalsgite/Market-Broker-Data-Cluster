package com.marketdata.candle.reconstruction;

import com.marketdata.calendar.service.ContractSessions.Schedule;
import com.marketdata.candle.reconstruction.CommittedCandleStore.Observation;
import com.marketdata.candle.model.TradeStep;
import java.time.Instant;
import java.util.ArrayList;
import java.util.List;

/** Raw delivery count and trade contribution count are distinct. A counter
 * increase corroborates a trade even when price and whole-second LTT tie. */
final class TradeEvidence {
    private TradeEvidence() {}

    record Selection(List<Observation> trades, String unavailable) {}

    static Selection select(Schedule plan, Instant minute, List<Observation> rows, Long previous) {
        var trades = new ArrayList<Observation>();
        Instant lastTrade = null;
        Long latestOi = null;
        for (var row : rows) {
            if (!plan.validPrice(row.price())) return new Selection(List.of(), "PRICE_OFF_TICK_GRID");
            if (!plan.tradeRequired()) continue;
            if (row.oi()!=null) latestOi = row.oi();
            var step=TradeStep.classify(minute,row.exchange(),row.trade(),row.price(),row.volume(),row.quantity(),
                    lastTrade,trades.isEmpty() ? null : trades.getLast().price(),previous);
            if (step==TradeStep.QUOTE) continue;
            if (step!=TradeStep.TRADE) return new Selection(List.of(),step.name());
            lastTrade = row.trade();
            previous = row.volume();
            trades.add(row);
        }
        if (!plan.tradeRequired()) return new Selection(rows, null);
        if (!trades.isEmpty() && latestOi!=null) {
            // Keep the independent OI close, including a later quote-only update.
            var last = trades.getLast();
            trades.set(trades.size()-1,new Observation(last.price(),last.volume(),latestOi,last.authority(),
                    last.generation(),last.master(),last.exchange(),last.trade(),last.quantity()));
        }
        return new Selection(List.copyOf(trades), null);
    }
}
