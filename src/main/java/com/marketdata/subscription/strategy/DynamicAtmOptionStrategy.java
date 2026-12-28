package com.marketdata.subscription.strategy;

import com.marketdata.common.constants.MarketTimeConstants;
import com.marketdata.common.models.NormalizedTick;
import com.marketdata.instrument.model.DerivativeContract;
import com.marketdata.instrument.model.OptionType;
import com.marketdata.instrument.model.Instrument;
import com.marketdata.instrument.model.InstrumentType;
import com.marketdata.instrument.resolver.InstrumentResolver;
import com.marketdata.subscription.model.SubscriptionMode;
import com.marketdata.subscription.model.SubscriptionPriority;
import com.marketdata.subscription.model.SubscriptionTarget;
import com.marketdata.subscription.selection.SelectionMode;
import com.marketdata.subscription.selection.SelectionProperties;
import com.marketdata.subscription.selection.SubscriptionTier;
import org.springframework.stereotype.Component;
import org.springframework.beans.factory.annotation.Value;

import java.math.BigDecimal;
import java.time.LocalDate;
import com.marketdata.subscription.selection.DynamicStrikeRangeCalculator;
import java.util.*;
import java.util.concurrent.ConcurrentHashMap;

@Component
public class DynamicAtmOptionStrategy implements SubscriptionStrategy {
    @org.springframework.beans.factory.annotation.Autowired
    private com.marketdata.calendar.service.ContractSessions sessions;

    private final Map<String, BigDecimal> latestUnderlyingPrices = new ConcurrentHashMap<>();
    private final InstrumentResolver instrumentResolver;
    private final SelectionProperties properties;
    @Value("${marketdata.subscription.options.atm-wing-count:10}")
    private int atmWingCount;

    public DynamicAtmOptionStrategy(InstrumentResolver instrumentResolver, SelectionProperties properties) {
        this.instrumentResolver = instrumentResolver;
        this.properties = properties;
    }

    @Override
    public String getStrategyName() {
        return "DYNAMIC_ATM_OPTION_STRATEGY";
    }

    @Override
    public boolean isEnabled() {
        return properties.getMode() != SelectionMode.ADAPTIVE;
    }

    public void updateSpotPrice(String symbol, BigDecimal spotPrice) {
        if (symbol != null && spotPrice != null && spotPrice.signum() > 0) {
            latestUnderlyingPrices.put(symbol.trim().toUpperCase(Locale.ROOT), spotPrice);
        }
    }

    public void updateSpotPriceFromTick(NormalizedTick tick, Instrument instrument) {
        if (tick == null || instrument == null || instrument.instrumentType() != InstrumentType.INDEX
                || !"NSE".equalsIgnoreCase(instrument.exchange())) return;
        String symbol = instrument.tradingSymbol();
        if (properties.getUniverse().getSpotSymbols().values().stream().anyMatch(symbol::equalsIgnoreCase)) {
            updateSpotPrice(symbol, tick.lastPrice());
        }
    }

    @Override
    public Set<SubscriptionTarget> resolveTargets() {
        Set<SubscriptionTarget> targets = new LinkedHashSet<>();
        for (String underlying : properties.getUniverse().getUnderlyings()) {
            addUnderlyingTargets(targets, underlying, properties.getUniverse().spotSymbol(underlying));
        }
        return targets;
    }

    private void addUnderlyingTargets(Set<SubscriptionTarget> targets, String underlying, String spotKey) {
        BigDecimal spot = spotKey == null ? null : latestUnderlyingPrices.get(spotKey.toUpperCase(Locale.ROOT));
        if (spot == null) return;

        var now=java.time.Instant.now();
        var day=now.atZone(MarketTimeConstants.IST_ZONE_ID).toLocalDate();
        LocalDate today = sessions==null ? day : sessions.firstLiveExpiry(day,now);
        Optional<LocalDate> expiry = instrumentResolver.getAvailableExpiries(underlying).stream()
                .filter(date -> !date.isBefore(today))
                .min(Comparator.naturalOrder());
        if (expiry.isEmpty()) return;

        List<DerivativeContract> chain = instrumentResolver.getActiveOptionChain(underlying, expiry.get()).stream()
                .filter(DerivativeContract::isOption)
                .sorted(Comparator.comparing(DerivativeContract::strikePrice)
                        .thenComparing(contract -> contract.optionType().name())
                        .thenComparing(DerivativeContract::tradingSymbol))
                .toList();
        List<BigDecimal> strikes = DynamicStrikeRangeCalculator.listedStrikes(
                chain.stream().map(DerivativeContract::strikePrice));
        if (strikes.isEmpty()) return;
        int atmIndex = nearestIndex(strikes, spot);
        int wingCount = atmWingCount;
        int start = Math.max(0, atmIndex - wingCount);
        int end = Math.min(strikes.size() - 1, atmIndex + wingCount);
        Set<BigDecimal> selectedStrikes = new TreeSet<>(strikes.subList(start, end + 1));

        for (DerivativeContract contract : chain) {
            if (!selectedStrikes.contains(contract.strikePrice())
                    || (contract.optionType() != OptionType.CE && contract.optionType() != OptionType.PE)) {
                continue;
            }
            int distance = Math.abs(Collections.binarySearch(strikes, contract.strikePrice()) - atmIndex);
            SubscriptionPriority priority = distance <= 2
                    ? SubscriptionPriority.ATM_OPTIONS
                    : SubscriptionPriority.NEAR_OTM_OPTIONS;
            targets.add(SubscriptionTarget.fromDerivative(
                    contract,
                    SubscriptionMode.FULL,
                    priority,
                    getStrategyName(),
                    distance <= properties.getStrike().getCoverageWings()
                            ? SubscriptionTier.T1_CORE_OPTIONS
                            : SubscriptionTier.T2_EXTENDED
            ));
        }
    }

    private int nearestIndex(List<BigDecimal> strikes, BigDecimal spot) {
        int best = 0;
        BigDecimal distance = strikes.getFirst().subtract(spot).abs();
        for (int i = 1; i < strikes.size(); i++) {
            BigDecimal candidateDistance = strikes.get(i).subtract(spot).abs();
            if (candidateDistance.compareTo(distance) < 0) {
                best = i;
                distance = candidateDistance;
            }
        }
        return best;
    }
}
