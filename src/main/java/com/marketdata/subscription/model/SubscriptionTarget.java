package com.marketdata.subscription.model;

import com.marketdata.instrument.model.DerivativeContract;
import com.marketdata.instrument.model.Instrument;
import com.marketdata.instrument.model.InstrumentType;
import com.marketdata.instrument.model.MasterIdentity;
import com.marketdata.subscription.selection.SubscriptionTier;

import java.math.BigDecimal;
import java.time.LocalDate;
import java.util.Objects;
import java.util.UUID;

public record SubscriptionTarget(
        long instrumentToken,
        String tradingSymbol,
        String exchange,
        SubscriptionMode requestedMode,
        SubscriptionPriority priority,
        String sourceTag,
        String contractIdentity,
        UUID instrumentMasterVersion,
        String underlying,
        LocalDate expiry,
        BigDecimal strike,
        String instrumentType,
        String segment,
        int lotSize,
        BigDecimal tickSize,
        SubscriptionTier tier
) {
    public SubscriptionTarget {
        Objects.requireNonNull(tradingSymbol, "tradingSymbol cannot be null");
        Objects.requireNonNull(requestedMode, "requestedMode cannot be null");
        Objects.requireNonNull(priority, "priority cannot be null");
        if (contractIdentity == null || contractIdentity.isBlank()) {
            contractIdentity = stableIdentity(exchange, tradingSymbol, underlying, expiry, strike, instrumentType, segment);
        }
    }

    public SubscriptionTarget(
            long instrumentToken,
            String tradingSymbol,
            String exchange,
            SubscriptionMode requestedMode,
            SubscriptionPriority priority,
            String sourceTag
    ) {
        this(instrumentToken, tradingSymbol, exchange, requestedMode, priority, sourceTag,
                null, null, null, null, null, null, null, 0, null, null);
    }

    public static SubscriptionTarget fromDerivative(
            DerivativeContract contract,
            SubscriptionMode mode,
            SubscriptionPriority priority,
            String source,
            SubscriptionTier tier
    ) {
        String type = contract.isOption()
                ? contract.optionType().name()
                : InstrumentType.FUT.name();
        String segment = contractSegment(contract);
        return new SubscriptionTarget(
                contract.instrumentToken(), contract.tradingSymbol(), contract.exchange(), mode, priority, source,
                stableIdentity(contract.exchange(), contract.tradingSymbol(), contract.underlying(),
                        contract.expiryDate(), contract.strikePrice(), type, segment),
                contract.versionId(), contract.underlying(), contract.expiryDate(), contract.strikePrice(),
                type, segment,
                contract.lotSize(), contract.tickSize(), tier
        );
    }

    public static SubscriptionTarget fromInstrument(
            Instrument instrument,
            SubscriptionMode mode,
            SubscriptionPriority priority,
            String source,
            SubscriptionTier tier
    ) {
        return new SubscriptionTarget(
                instrument.instrumentToken(), instrument.tradingSymbol(), instrument.exchange(), mode, priority, source,
                null, instrument.versionId(), null, null, null, instrument.instrumentType().name(),
                instrument.segment(), instrument.lotSize(), instrument.tickSize(), tier
        );
    }

    public static String stableIdentity(
            String exchange,
            String symbol,
            String underlying,
            LocalDate expiry,
            BigDecimal strike,
            String type,
            String segment
    ) {
        return String.join("|",
                normalize(exchange), normalize(symbol), normalize(underlying),
                expiry == null ? "" : expiry.toString(),
                strike == null ? "" : strike.stripTrailingZeros().toPlainString(),
                normalize(type), normalize(segment));
    }

    public static String contractSegment(DerivativeContract contract) {
        String suffix = contract.isOption() ? "OPT" : "FUT";
        String exchange = MasterIdentity.text(contract.exchange());
        if (contract.contractType() != null && !contract.contractType().isBlank()
                && !contract.contractType().equalsIgnoreCase("OPTIONS")
                && !contract.contractType().equalsIgnoreCase("FUTURES")) {
            return MasterIdentity.text(contract.contractType());
        }
        return exchange + "-" + suffix;
    }

    private static String normalize(String value) {
        return MasterIdentity.text(value);
    }

    @Override
    public boolean equals(Object o) {
        if (this == o) return true;
        if (o == null || getClass() != o.getClass()) return false;
        SubscriptionTarget that = (SubscriptionTarget) o;
        return instrumentToken == that.instrumentToken;
    }

    @Override
    public int hashCode() {
        return Long.hashCode(instrumentToken);
    }
}