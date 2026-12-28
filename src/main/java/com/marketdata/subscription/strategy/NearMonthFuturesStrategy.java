package com.marketdata.subscription.strategy;

import com.marketdata.common.constants.MarketTimeConstants;
import com.marketdata.instrument.model.DerivativeContract;
import com.marketdata.instrument.resolver.InstrumentResolver;
import com.marketdata.subscription.model.SubscriptionPriority;
import com.marketdata.subscription.model.SubscriptionTarget;
import com.marketdata.subscription.selection.SelectionProperties;
import com.marketdata.subscription.selection.SubscriptionTier;
import com.marketdata.subscription.selection.SelectionMode;
import org.springframework.stereotype.Component;

import java.time.LocalDate;
import java.time.YearMonth;
import java.util.*;

@Component
public class NearMonthFuturesStrategy implements SubscriptionStrategy {
    @org.springframework.beans.factory.annotation.Autowired
    private com.marketdata.calendar.service.ContractSessions sessions;

    private final InstrumentResolver instrumentResolver;
    private final SelectionProperties properties;

    public NearMonthFuturesStrategy(InstrumentResolver instrumentResolver, SelectionProperties properties) {
        this.instrumentResolver = instrumentResolver;
        this.properties = properties;
    }

    @Override
    public String getStrategyName() {
        return "NEAR_MONTH_FUTURES_STRATEGY";
    }

    @Override
    public boolean isEnabled() {
        return properties.getMode() == SelectionMode.ADAPTIVE
                && properties.getUniverse().isIncludeFutures();
    }

    @Override
    public Set<SubscriptionTarget> resolveTargets() {
        var now=java.time.Instant.now();
        var day=now.atZone(MarketTimeConstants.IST_ZONE_ID).toLocalDate();
        LocalDate today = sessions==null ? day : sessions.firstLiveExpiry(day,now);
        Set<SubscriptionTarget> targets = new LinkedHashSet<>();
        for (String underlying : properties.getUniverse().getUnderlyings()) {
            List<DerivativeContract> futures = instrumentResolver.getActiveFutures(underlying).stream()
                    .filter(contract -> !contract.expiryDate().isBefore(today))
                    .sorted(Comparator.comparing(DerivativeContract::expiryDate)
                            .thenComparing(DerivativeContract::tradingSymbol))
                    .toList();
            for (LocalDate expiry : chooseExpiries(futures, today)) {
                futures.stream()
                        .filter(contract -> contract.expiryDate().equals(expiry))
                        .findFirst()
                        .ifPresent(contract -> targets.add(SubscriptionTarget.fromDerivative(
                                contract,
                                properties.getModes().getFutures(),
                                SubscriptionPriority.ACTIVE_FUTURES,
                                getStrategyName(),
                                SubscriptionTier.T4_FUTURES
                        )));
            }
        }
        return targets;
    }

    private List<LocalDate> chooseExpiries(List<DerivativeContract> contracts, LocalDate today) {
        List<LocalDate> all = contracts.stream()
                .map(DerivativeContract::expiryDate)
                .distinct()
                .sorted()
                .toList();
        if (all.isEmpty()) return List.of();
        LinkedHashSet<LocalDate> selected = new LinkedHashSet<>();

        if (properties.getExpiry().isIncludeNearest()) selected.add(all.getFirst());
        if (properties.getExpiry().isIncludeNext() && all.size() > 1) selected.add(all.get(1));
        if (properties.getExpiry().isIncludeMonthly()) {
            YearMonth currentMonth = YearMonth.from(today);
            all.stream()
                    .filter(date -> YearMonth.from(date).compareTo(currentMonth) >= 0)
                    .max(Comparator.naturalOrder())
                    .ifPresent(selected::add);
        }
        return selected.stream()
                .sorted()
                .limit(properties.getExpiry().getMaxFutureExpiries())
                .toList();
    }
}
