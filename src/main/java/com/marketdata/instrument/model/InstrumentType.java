package com.marketdata.instrument.model;

public enum InstrumentType {
    EQ("Equity Share"),
    PREF("Preference Share"),
    FUT("Futures Contract"),
    CE("Call Option"),
    PE("Put Option"),
    INDEX("Spot Index"),
    COMMODITY("Commodity Contract");

    private final String description;

    InstrumentType(String description) {
        this.description = description;
    }

    public String getDescription() {
        return description;
    }

    public static InstrumentType fromKiteType(String raw) {
        if (raw == null || raw.isBlank()) throw new IllegalArgumentException("instrument_type");
        String normalized = raw.trim().toUpperCase(java.util.Locale.ROOT);
        return switch (normalized) {
            case "EQ" -> EQ;
            case "FUT" -> FUT;
            case "CE" -> CE;
            case "PE" -> PE;
            case "INDEX" -> INDEX;
            case "PREF" -> PREF;
            case "COMMODITY" -> COMMODITY;
            default -> throw new IllegalArgumentException("instrument_type");
        };
    }
}