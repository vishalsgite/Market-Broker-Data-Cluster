package com.marketdata.instrument.model;

import java.math.BigDecimal;
import java.time.LocalDate;
import java.util.Locale;

/** Comparison keys only. Keep the original spelling in provider records and persistence. */
public final class MasterIdentity {
    private MasterIdentity() {}

    public static String text(String value) {
        return value == null ? "" : value.trim().toUpperCase(Locale.ROOT);
    }

    public record Listing(String exchange, String symbol) {
        public Listing(Instrument instrument) {
            this(text(instrument.exchange()), text(instrument.tradingSymbol()));
        }
    }

    /** A null side and strike identify a future. Venue-free lookup requires a unique match. */
    public record Contract(String underlying, LocalDate expiry, BigDecimal strike, OptionType side) {
        public Contract {
            underlying = text(underlying);
            strike = strike == null ? null : strike.stripTrailingZeros();
        }

        public Contract(DerivativeContract contract) {
            this(contract.underlying(), contract.expiryDate(), contract.strikePrice(), contract.optionType());
        }
    }

    public record VenueContract(String exchange, Contract key) {
        public VenueContract(DerivativeContract contract) {
            this(text(contract.exchange()), new Contract(contract));
        }
    }
}
