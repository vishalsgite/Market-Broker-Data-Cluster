package com.marketdata.observation;

import com.marketdata.common.models.NormalizedTick;
import com.marketdata.observation.MarketObservation.*;

import java.math.BigDecimal;
import java.time.Instant;
import java.util.EnumMap;
import java.util.List;
import java.util.Objects;

import static com.marketdata.observation.MarketObservation.Field.*;

/** Project normalized Java deliveries without copying effective or fallback time into source clocks. */
public final class TickObservationAdapter {
    private TickObservationAdapter() {}

    public static MarketObservation project(NormalizedTick tick, Scope scope, Instant knownAt) {
        var wire = Objects.requireNonNull(tick.wireObservation(), "Legacy delivery has no shape");
        if (!scope.master().equals(wire.masterVersion()) || scope.securityId() != tick.instrumentToken())
            throw new IllegalArgumentException("Unverified instrument mapping");
        var raw = wire.fields();
        var kind = switch (raw.packetLength()) {
            case 8 -> Kind.LAST_PRICE;
            case 28, 32 -> Kind.INDEX;
            case 44 -> Kind.QUOTE;
            case 68, 184, 188 -> Kind.FULL;
            default -> throw new IllegalArgumentException("Unsupported quote shape");
        };
        var fields = new EnumMap<Field, Value>(Field.class);
        add(fields, PRICE, tick.lastPrice());
        add(fields, VOLUME, tick.totalVolume());
        add(fields, OI, tick.openInterest());
        add(fields, OI_HIGH, tick.oiDayHigh());
        add(fields, OI_LOW, tick.oiDayLow());
        add(fields, LAST_QUANTITY, tick.lastTradedQuantity());
        add(fields, AVERAGE, tick.averagePrice());
        add(fields, BUY_TOTAL, tick.totalBuyQuantity());
        add(fields, SELL_TOTAL, tick.totalSellQuantity());
        add(fields, OPEN, raw.dayOpen());
        add(fields, HIGH, raw.dayHigh());
        add(fields, LOW, raw.dayLow());
        add(fields, PRIOR_CLOSE, raw.close());
        add(fields, INDEX_CHANGE, raw.indexChangeRaw());
        if (tick.marketDepth() != null) {
            fields.put(BIDS, new Side(List.of(tick.marketDepth().bids())));
            fields.put(ASKS, new Side(List.of(tick.marketDepth().asks())));
        }
        var clocks = new Clocks(tick.systemIngressTimestamp(), knownAt,
                tick.timestampSource() == com.marketdata.normalization.model.TimestampSource.EXCHANGE_WIRE
                        ? seconds(raw.exchangeSeconds()) : null,
                null, seconds(raw.lastTradeSeconds()));
        return new MarketObservation(scope, wire.delivery(), kind, wire.protocol() + "/" + raw.packetLength(),
                clocks, fields, null);
    }

    private static Instant seconds(Long n) {
        return n == null || n == 0 ? null : Instant.ofEpochSecond(n);
    }

    private static void add(EnumMap<Field, Value> values, Field name, Number n) {
        if (n != null) values.put(name, new Scalar(n instanceof BigDecimal d ? d : BigDecimal.valueOf(n.longValue())));
    }
}
