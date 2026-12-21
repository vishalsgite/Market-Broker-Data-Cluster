package com.marketdata.instrument.canonical;

import java.math.BigDecimal;
import java.time.LocalDate;
import java.util.Objects;

import com.marketdata.instrument.model.OptionType;
import com.marketdata.instrument.model.MasterIdentity;

/**
 * The defining attributes of an instrument, as supplied by a caller registering a
 * provider mapping. This is the input to {@link CanonicalInstrumentIdGenerator}
 * and to structural validation; it deliberately excludes
 * {@code canonicalInstrumentId}/status/timestamps since those are either derived
 * or managed by the service, not supplied by the caller.
 */
public record CanonicalInstrumentAttributes(
        InstrumentClass instrumentClass,
        String underlying,
        LocalDate expiryDate,
        BigDecimal strikePrice,
        OptionType optionType,
        String exchange,
        String segment,
        int lotSize,
        BigDecimal tickSize,
        String tradingSymbol,
        LocalDate contractValidFrom,
        LocalDate contractValidTo
) {
    public CanonicalInstrumentAttributes {
        Objects.requireNonNull(instrumentClass, "instrumentClass cannot be null");
    }

    /**
     * The identity key used to derive a deterministic canonical id: two
     * registrations describing the same logical instrument (same exchange,
     * segment, class, underlying, expiry, strike, option type and trading-symbol
     * root) must always produce the same key, and therefore the same canonical id.
     */
    String identityKey() {
        return String.join(
                "|",
                nullToEmpty(exchange),
                nullToEmpty(segment),
                instrumentClass.name(),
                nullToEmpty(underlying),
                expiryDate == null ? "" : expiryDate.toString(),
                strikePrice == null ? "" : strikePrice.stripTrailingZeros().toPlainString(),
                optionType == null ? "" : optionType.name(),
                nullToEmpty(tradingSymbol)
        );
    }

    private static String nullToEmpty(String s) {
        return MasterIdentity.text(s);
    }
}
