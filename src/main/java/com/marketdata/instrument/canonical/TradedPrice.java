package com.marketdata.instrument.canonical;

import java.math.BigDecimal;

/** Exchange trade prices use a zero-origin decimal grid. Averages and index levels do not. */
public final class TradedPrice {
    private TradedPrice() {}

    public static boolean onGrid(BigDecimal price, BigDecimal increment) {
        return price != null && price.signum() > 0 && increment != null && increment.signum() > 0
                && price.remainder(increment).signum() == 0;
    }

    public static boolean validBar(CanonicalInstrument dated, BigDecimal... prices) {
        if (dated.instrumentClass() == InstrumentClass.INDEX) return true;
        for (var price : prices) if (!onGrid(price, dated.tickSize())) return false;
        return true;
    }
}
