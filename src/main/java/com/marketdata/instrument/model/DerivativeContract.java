package com.marketdata.instrument.model;

import java.math.BigDecimal;
import java.time.LocalDate;
import java.util.Objects;
import java.util.UUID;

public record DerivativeContract(
        long instrumentToken,
        UUID versionId,
        String underlying,
        LocalDate expiryDate,
        BigDecimal strikePrice,
        OptionType optionType,
        int lotSize,
        BigDecimal tickSize,
        String contractType,
        String tradingSymbol,
        String exchange
) {
    public DerivativeContract {
        Objects.requireNonNull(underlying, "underlying cannot be null");
        Objects.requireNonNull(expiryDate, "expiryDate cannot be null");
        Objects.requireNonNull(tradingSymbol, "tradingSymbol cannot be null");
        Objects.requireNonNull(exchange, "exchange cannot be null");
        Objects.requireNonNull(versionId, "versionId");
        if (underlying.isBlank() || underlying.length() > 64 || exchange.isBlank() || tradingSymbol.isBlank()) {
            throw new IllegalArgumentException("derivative identity");
        }
        if (lotSize <= 0) throw new IllegalArgumentException("lot_size");
        MasterPrecision.tick(tickSize, false);
        if ("FUTURES".equals(contractType) || "FUTURE".equals(contractType)) {
            if (optionType != null || (strikePrice != null && strikePrice.signum() != 0)) {
                throw new IllegalArgumentException("future side or strike");
            }
            strikePrice = null;
        } else if ("OPTIONS".equals(contractType) || "OPTION".equals(contractType)) {
            if (optionType == null) throw new IllegalArgumentException("option side");
            MasterPrecision.strike(strikePrice);
        } else {
            throw new IllegalArgumentException("contract_type");
        }
        if (instrumentToken <= 0) {
            throw new IllegalArgumentException("instrumentToken must be strictly positive");
        }
    }

    public boolean isOption() {
        return optionType != null && strikePrice != null;
    }

    public boolean isFuture() {
        return optionType == null && strikePrice == null;
    }
}