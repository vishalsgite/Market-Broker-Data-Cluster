package com.marketdata.subscription.selection;

import com.marketdata.instrument.model.DerivativeContract;
import com.marketdata.instrument.model.OptionType;
import org.springframework.stereotype.Component;

import java.math.BigDecimal;
import java.util.*;

@Component
public class CoverageConstraintEvaluator {

    private final SelectionProperties properties;

    public CoverageConstraintEvaluator(SelectionProperties properties) {
        this.properties = properties;
    }

    public Set<String> requiredCoverageIdentities(
            List<DerivativeContract> contracts,
            Collection<BigDecimal> selectedStrikes,
            BigDecimal atmStrike
    ) {
        if (contracts.isEmpty() || atmStrike == null) return Set.of();
        List<BigDecimal> allStrikes = DynamicStrikeRangeCalculator.listedStrikes(
                contracts.stream().map(DerivativeContract::strikePrice));
        int atmIndex = Collections.binarySearch(allStrikes, atmStrike);
        if (atmIndex < 0) return Set.of();
        int wings = properties.getStrike().getCoverageWings();
        Set<BigDecimal> coreStrikes = new TreeSet<>();
        for (BigDecimal strike : selectedStrikes) {
            int idx = Collections.binarySearch(allStrikes, strike);
            if (idx >= 0 && Math.abs(idx - atmIndex) <= wings) coreStrikes.add(strike);
        }

        Set<String> required = new LinkedHashSet<>();
        for (DerivativeContract contract : contracts) {
            if (coreStrikes.contains(contract.strikePrice())
                    && (contract.optionType() == OptionType.CE || contract.optionType() == OptionType.PE)) {
                required.add(identity(contract));
            }
        }
        return Collections.unmodifiableSet(required);
    }

    private String identity(DerivativeContract contract) {
        String type = contract.isOption() ? contract.optionType().name() : "FUT";
        return com.marketdata.subscription.model.SubscriptionTarget.stableIdentity(
                contract.exchange(), contract.tradingSymbol(), contract.underlying(),
                contract.expiryDate(), contract.strikePrice(), type,
                com.marketdata.subscription.model.SubscriptionTarget.contractSegment(contract));
    }
}
