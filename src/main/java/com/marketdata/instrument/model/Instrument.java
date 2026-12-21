package com.marketdata.instrument.model;

import java.math.BigDecimal;
import java.util.Objects;
import java.util.UUID;

public record Instrument(
        long instrumentToken,
        UUID versionId,
        long exchangeToken,
        String tradingSymbol,
        String name,
        BigDecimal lastPrice,
        BigDecimal tickSize,
        int lotSize,
        InstrumentType instrumentType,
        String segment,
        String exchange,
        boolean isActive
) {
    public Instrument {
        Objects.requireNonNull(tradingSymbol, "tradingSymbol cannot be null");
        Objects.requireNonNull(exchange, "exchange cannot be null");
        Objects.requireNonNull(tickSize, "tickSize cannot be null");
        Objects.requireNonNull(instrumentType, "instrumentType cannot be null");
        Objects.requireNonNull(versionId, "versionId");
        if (exchangeToken <= 0) throw new IllegalArgumentException("exchange_token");
        if (tradingSymbol.isBlank() || tradingSymbol.length() > 64) throw new IllegalArgumentException("tradingsymbol");
        if (exchange.isBlank() || exchange.length() > 16) throw new IllegalArgumentException("exchange");
        if (segment == null || segment.isBlank() || segment.length() > 16) throw new IllegalArgumentException("segment");
        if (name != null && name.length() > 128) throw new IllegalArgumentException("name");
        MasterPrecision.tick(tickSize, instrumentType == InstrumentType.INDEX);
        MasterPrecision.lastPrice(lastPrice);
        if (instrumentToken <= 0) {
            throw new IllegalArgumentException("instrumentToken must be strictly positive");
        }
        if (lotSize < 0 || (lotSize == 0 && instrumentType != InstrumentType.INDEX)) {
            throw new IllegalArgumentException("lotSize must be positive for tradable instruments and non-negative for indices");
        }
    }

    public boolean requiresContract() {
        return instrumentType == InstrumentType.FUT || instrumentType == InstrumentType.CE
                || instrumentType == InstrumentType.PE;
    }

    public void validateMasterSegment() {
        String venue = MasterIdentity.text(exchange);
        String section = MasterIdentity.text(segment);
        boolean valid = switch (instrumentType) {
            case FUT -> section.equals(venue + "-FUT");
            case CE, PE -> section.equals(venue + "-OPT");
            case INDEX -> section.equals("INDICES");
            default -> section.equals(venue);
        };
        if (!valid) throw new IllegalArgumentException("instrument_type / segment / exchange");
    }
}
