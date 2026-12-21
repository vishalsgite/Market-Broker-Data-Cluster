package com.marketdata.instrument.model;

public enum OptionType {
    CE,
    PE;

    public static OptionType fromString(String raw) {
        if (raw == null || raw.isBlank()) return null;
        String val = MasterIdentity.text(raw);
        if ("CE".equals(val)) return CE;
        if ("PE".equals(val)) return PE;
        return null;
    }
}