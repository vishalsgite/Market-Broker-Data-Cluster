package com.marketdata.instrument.model;

import java.math.BigDecimal;

/** Exact shared storage domain of V1 exchange_instruments and V3 derivative_contracts. */
final class MasterPrecision {
    private MasterPrecision() {}

    static void tick(BigDecimal value, boolean index) {
        requireFits(value, 8, 4, index, "tick_size");
    }

    static void strike(BigDecimal value) {
        requireFits(value, 18, 6, false, "strike");
    }

    static void lastPrice(BigDecimal value) {
        requireFits(value, 12, 4, true, "last_price");
    }

    private static void requireFits(BigDecimal value, int precision, int scale, boolean allowZero, String field) {
        if (value == null || value.signum() < 0 || (!allowZero && value.signum() == 0)
                || (long) value.precision() - value.scale() > precision - scale
                || value.stripTrailingZeros().scale() > scale) {
            throw new IllegalArgumentException(field);
        }
    }
}
