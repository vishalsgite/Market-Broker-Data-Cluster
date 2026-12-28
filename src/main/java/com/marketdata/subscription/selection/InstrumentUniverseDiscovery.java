package com.marketdata.subscription.selection;

import com.marketdata.instrument.model.DerivativeContract;
import com.marketdata.instrument.model.Instrument;
import com.marketdata.instrument.resolver.InstrumentResolver;
import com.marketdata.subscription.model.SubscriptionTarget;
import org.springframework.stereotype.Component;

import java.time.LocalDate;
import java.util.*;

@Component
public class InstrumentUniverseDiscovery {
    @org.springframework.beans.factory.annotation.Autowired
    private com.marketdata.calendar.service.ContractSessions sessions;

    private final InstrumentResolver resolver;

    public InstrumentUniverseDiscovery(InstrumentResolver resolver) {
        this.resolver = resolver;
    }

    public List<DerivativeContract> discoverOptions(String underlying, LocalDate asOfDate) {
        return discoverOptionsDetailed(underlying, asOfDate).contracts();
    }

    public ContractDiscoveryResult discoverOptionsDetailed(String underlying, LocalDate asOfDate) {
        LocalDate first = sessions==null ? asOfDate : sessions.firstLiveExpiry(asOfDate,java.time.Instant.now());
        List<DerivativeContract> found = resolver.getAvailableExpiries(underlying).stream()
                .filter(expiry -> !expiry.isBefore(first))
                .flatMap(expiry -> resolver.getActiveOptionChain(underlying, expiry).stream())
                .filter(DerivativeContract::isOption)
                .sorted(Comparator.comparingLong(DerivativeContract::instrumentToken))
                .toList();
        return uniqueContracts(found);
    }

    public List<DerivativeContract> discoverFutures(String underlying, LocalDate asOfDate) {
        return discoverFuturesDetailed(underlying, asOfDate).contracts();
    }

    public ContractDiscoveryResult discoverFuturesDetailed(String underlying, LocalDate asOfDate) {
        LocalDate first = sessions==null ? asOfDate : sessions.firstLiveExpiry(asOfDate,java.time.Instant.now());
        List<DerivativeContract> found = resolver.getActiveFutures(underlying).stream()
                .filter(DerivativeContract::isFuture)
                .filter(contract -> !contract.expiryDate().isBefore(first))
                .sorted(Comparator.comparingLong(DerivativeContract::instrumentToken))
                .toList();
        return uniqueContracts(found);
    }

    public List<Instrument> discoverBenchmarks(Collection<String> symbols) {
        List<Instrument> targets = new ArrayList<>();
        for (String symbol : symbols) {
            resolver.resolveBySymbol(symbol)
                    .filter(instrument -> "NSE".equalsIgnoreCase(instrument.exchange()))
                    .ifPresent(targets::add);
        }
        return List.copyOf(targets);
    }

    public UUID activeMasterVersion() {
        return resolver.getActiveMasterVersion();
    }

    private String identity(DerivativeContract contract) {
        String type = contract.isOption() ? contract.optionType().name() : "FUT";
        return SubscriptionTarget.stableIdentity(contract.exchange(), contract.tradingSymbol(),
                contract.underlying(), contract.expiryDate(), contract.strikePrice(), type,
                SubscriptionTarget.contractSegment(contract));
    }

    private ContractDiscoveryResult uniqueContracts(List<DerivativeContract> candidates) {
        List<DerivativeContract> ordered = candidates.stream()
                .sorted(Comparator.comparing(this::identity)
                        .thenComparingLong(DerivativeContract::instrumentToken))
                .toList();
        Map<String, DerivativeContract> byIdentity = new TreeMap<>();
        Map<Long, String> identityByToken = new HashMap<>();
        List<ContractDiscoveryResult.RejectedContract> rejected = new ArrayList<>();
        for (DerivativeContract candidate : ordered) {
            String identity = identity(candidate);
            DerivativeContract identityMatch = byIdentity.get(identity);
            if (identityMatch != null) {
                if (identityMatch.instrumentToken() != candidate.instrumentToken()) {
                    rejected.add(new ContractDiscoveryResult.RejectedContract(candidate,
                            "DUPLICATE_CONTRACT_IDENTITY"));
                }
                continue;
            }
            String tokenMatch = identityByToken.get(candidate.instrumentToken());
            if (tokenMatch != null && !tokenMatch.equals(identity)) {
                rejected.add(new ContractDiscoveryResult.RejectedContract(candidate,
                        "DUPLICATE_INSTRUMENT_TOKEN_IN_MASTER"));
                continue;
            }
            byIdentity.put(identity, candidate);
            identityByToken.put(candidate.instrumentToken(), identity);
        }
        return new ContractDiscoveryResult(List.copyOf(byIdentity.values()), List.copyOf(rejected));
    }
}
