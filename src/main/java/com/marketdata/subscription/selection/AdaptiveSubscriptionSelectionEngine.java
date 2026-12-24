package com.marketdata.subscription.selection;

import com.marketdata.common.constants.MarketTimeConstants;
import com.marketdata.instrument.model.DerivativeContract;
import com.marketdata.instrument.model.Instrument;
import com.marketdata.instrument.model.OptionType;
import com.marketdata.instrument.resolver.InstrumentResolver;
import com.marketdata.subscription.model.SubscriptionTarget;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.stereotype.Component;

import java.math.BigDecimal;
import java.time.Clock;
import java.time.Instant;
import java.time.LocalDate;
import java.util.*;
import java.util.stream.Collectors;

@Component
public class AdaptiveSubscriptionSelectionEngine {

    @org.springframework.beans.factory.annotation.Autowired
    private com.marketdata.instrument.kite.KiteMappingAuthority authority;
    private final InstrumentResolver resolver;
    private final InstrumentUniverseDiscovery discovery;
    private final CandidateInstrumentProvider candidates;
    private final MarketContextProvider contextProvider;
    private final ExpirySelectionPolicy expiryPolicy;
    private final DynamicStrikeRangeCalculator strikeCalculator;
    private final CoverageConstraintEvaluator coverageEvaluator;
    private final SubscriptionTierAssignmentEngine tierAssignment;
    private final LiquidityRankingEngine rankingEngine;
    private final SubscriptionBudgetManager budgetManager;
    private final MarketObservationProvider observations;
    private final SelectionProperties properties;
    private final Clock clock;
    private final RestrictedLiveUniverse restricted;
    @org.springframework.beans.factory.annotation.Autowired(required=false)
    private com.marketdata.dhan.HybridConstituents hybridConstituents;

    @Autowired
    public AdaptiveSubscriptionSelectionEngine(
            InstrumentResolver resolver,
            InstrumentUniverseDiscovery discovery,
            CandidateInstrumentProvider candidates,
            MarketContextProvider contextProvider,
            ExpirySelectionPolicy expiryPolicy,
            DynamicStrikeRangeCalculator strikeCalculator,
            CoverageConstraintEvaluator coverageEvaluator,
            SubscriptionTierAssignmentEngine tierAssignment,
            LiquidityRankingEngine rankingEngine,
            SubscriptionBudgetManager budgetManager,
            MarketObservationProvider observations,
            SelectionProperties properties, RestrictedLiveUniverse restricted
    ) {
        this(resolver, discovery, candidates, contextProvider, expiryPolicy, strikeCalculator,
                coverageEvaluator, tierAssignment, rankingEngine, budgetManager, observations,
                properties, Clock.system(MarketTimeConstants.IST_ZONE_ID), restricted);
    }

    AdaptiveSubscriptionSelectionEngine(
            InstrumentResolver resolver,
            InstrumentUniverseDiscovery discovery,
            CandidateInstrumentProvider candidates,
            MarketContextProvider contextProvider,
            ExpirySelectionPolicy expiryPolicy,
            DynamicStrikeRangeCalculator strikeCalculator,
            CoverageConstraintEvaluator coverageEvaluator,
            SubscriptionTierAssignmentEngine tierAssignment,
            LiquidityRankingEngine rankingEngine,
            SubscriptionBudgetManager budgetManager,
            MarketObservationProvider observations,
            SelectionProperties properties,
            Clock clock
    ) {
        this(resolver, discovery, candidates, contextProvider, expiryPolicy, strikeCalculator,
                coverageEvaluator, tierAssignment, rankingEngine, budgetManager, observations, properties, clock, null);
    }

    AdaptiveSubscriptionSelectionEngine(
            InstrumentResolver resolver, InstrumentUniverseDiscovery discovery, CandidateInstrumentProvider candidates,
            MarketContextProvider contextProvider, ExpirySelectionPolicy expiryPolicy,
            DynamicStrikeRangeCalculator strikeCalculator, CoverageConstraintEvaluator coverageEvaluator,
            SubscriptionTierAssignmentEngine tierAssignment, LiquidityRankingEngine rankingEngine,
            SubscriptionBudgetManager budgetManager, MarketObservationProvider observations,
            SelectionProperties properties, Clock clock, RestrictedLiveUniverse restricted) {
        this.resolver = resolver;
        this.discovery = discovery;
        this.candidates = candidates;
        this.contextProvider = contextProvider;
        this.expiryPolicy = expiryPolicy;
        this.strikeCalculator = strikeCalculator;
        this.coverageEvaluator = coverageEvaluator;
        this.tierAssignment = tierAssignment;
        this.rankingEngine = rankingEngine;
        this.budgetManager = budgetManager;
        this.observations = observations;
        this.properties = properties;
        this.clock = clock;
        this.restricted = restricted;
    }

    public SelectionRunResult evaluate() {
        Instant now = clock.instant();
        LocalDate today = LocalDate.now(clock);
        UUID runId = UUID.randomUUID();
        MarketContext context = contextProvider.snapshot();
        UUID masterVersion = resolver.getActiveMasterVersion();
        if (authority!=null && !authority.ready(masterVersion))
            throw new IllegalStateException("Subscription selection requires a qualified master");
        Map<String, SubscriptionTarget> allCandidates = new TreeMap<>();
        Map<String, SubscriptionTarget> rejectedCandidates = new TreeMap<>();
        Map<String, String> candidateReasons = new HashMap<>();
        Set<String> requiredCoverage = new HashSet<>();

        discoverBenchmarks(allCandidates, candidateReasons);
        if (hybridConstituents!=null && (restricted==null || !restricted.enabled())) {
            for (var equity:hybridConstituents.resolveTargets())
                allCandidates.put(equity.contractIdentity(),equity);
        }
        if (restricted != null && restricted.singleUnderlying()) {
            return selectPinned(now, runId, context, masterVersion, allCandidates, candidateReasons);
        }
        for (String underlying : properties.getUniverse().getUnderlyings()) {
            BigDecimal spot = context.spotFor(underlying);
            ContractDiscoveryResult discoveryResult = candidates.optionDiscovery(underlying, today);
            List<DerivativeContract> contracts = withoutExpiredContracts(discoveryResult.contracts(), now);
            for (ContractDiscoveryResult.RejectedContract duplicate : discoveryResult.rejected()) {
                String auditIdentity = identity(duplicate.contract()) + "|REJECTED_DUPLICATE|"
                        + duplicate.contract().instrumentToken();
                rejectedCandidates.put(auditIdentity, monitoringTarget(duplicate.contract()));
                candidateReasons.put(auditIdentity, duplicate.reason());
            }
            List<LocalDate> selectedExpiries = expiryPolicy.select(
                    contracts.stream().map(DerivativeContract::expiryDate).toList(), today, false);
            Set<LocalDate> selectedExpirySet = new HashSet<>(selectedExpiries);
            for (DerivativeContract contract : contracts) {
                if (!selectedExpirySet.contains(contract.expiryDate())) {
                    String id = identity(contract);
                    rejectedCandidates.put(id, monitoringTarget(contract));
                    candidateReasons.put(id, "EXPIRY_NOT_SELECTED");
                }
            }
            for (LocalDate expiry : selectedExpiries) {
                List<DerivativeContract> chain = contracts.stream()
                        .filter(contract -> contract.expiryDate().equals(expiry))
                        .sorted(Comparator.comparing(DerivativeContract::strikePrice)
                                .thenComparing(contract -> contract.optionType().name())
                                .thenComparing(DerivativeContract::tradingSymbol))
                        .toList();
                if (spot == null) {
                    chain.forEach(contract -> {
                        String id = identity(contract);
                        rejectedCandidates.put(id, monitoringTarget(contract));
                        candidateReasons.put(id, "SPOT_UNAVAILABLE");
                    });
                    continue;
                }
                DynamicStrikeRangeCalculator.StrikeSelection range = strikeCalculator.select(
                        chain.stream().map(DerivativeContract::strikePrice).toList(),
                        spot,
                        context.expectedMoveFor(underlying),
                        context.regime()
                );
                Set<BigDecimal> selectedStrikes = new HashSet<>(range.strikes());
                Set<String> required = coverageEvaluator.requiredCoverageIdentities(
                        chain, selectedStrikes, range.atmStrike());
                requiredCoverage.addAll(required);
                recordMissingCoverageSides(chain, underlying, expiry, range, selectedStrikes, candidateReasons);

                for (DerivativeContract contract : chain) {
                    String id = identity(contract);
                    if (!selectedStrikes.contains(contract.strikePrice())) {
                        SubscriptionTarget monitoring = monitoringTarget(contract);
                        if (restricted == null || !restricted.enabled()) allCandidates.put(id, monitoring);
                        else rejectedCandidates.put(id, monitoring);
                        candidateReasons.put(id, "OUTSIDE_" + range.reason() + "_LOW_COST_MONITORING");
                        continue;
                    }
                    boolean core = required.contains(id);
                    allCandidates.put(id, tierAssignment.option(contract, core,
                            "ADAPTIVE_OPTIONS_" + range.reason()));
                    candidateReasons.put(id, core ? "REQUIRED_COVERAGE" : "IN_RANGE_EXTENSION");
                }
            }
        }

        if (properties.getUniverse().isIncludeFutures()) {
            discoverFutures(today, now, allCandidates, candidateReasons, rejectedCandidates);
        }

        List<SubscriptionTarget> targets = List.copyOf(allCandidates.values());
        List<RankedCandidate> ranked = rankingEngine.rank(targets, requiredCoverage, now).stream()
                .map(candidate -> candidate.target().tier() == SubscriptionTier.T3_MONITORING
                        && candidate.score() >= properties.getAntiChurn().getPromotionScoreThreshold()
                        ? new RankedCandidate(tierAssignment.promoteMonitoring(candidate.target()),
                                candidate.coverageGroup(), candidate.requiredCoverage(), candidate.score(),
                                candidate.rankingReason(), candidate.observation())
                        : candidate)
                .toList();
        BudgetSelection budget = budgetManager.select(ranked);
        Set<String> selectedIdentities = budget.selected().stream()
                .map(candidate -> candidate.target().contractIdentity())
                .collect(Collectors.toSet());
        budget.rejected().forEach(candidateReasons::put);
        rejectedCandidates.putAll(allCandidates);

        List<SelectionDecision> decisions = createDecisions(
                runId, now, properties.getMode().name(), masterVersion, context,
                ranked, candidateReasons, selectedIdentities, rejectedCandidates
        );
        Set<SubscriptionTarget> selectedTargets = budget.selected().stream()
                .map(RankedCandidate::target)
                .collect(Collectors.toCollection(LinkedHashSet::new));
        if (restricted != null && restricted.enabled()) {
            var authorized = restricted.authorized(selectedTargets, now);
            var authorizedIdentities = authorized.stream().map(SubscriptionTarget::contractIdentity).collect(Collectors.toSet());
            decisions = decisions.stream().map(decision -> decision.selected() && !authorizedIdentities.contains(decision.contractIdentity())
                    ? decision.withTarget(false, "REJECTED", "OUTSIDE_PINNED_LIVE_SCOPE", null) : decision).toList();
            selectedTargets = authorized;
        }
        return new SelectionRunResult(runId, now, properties.getMode().name(), context,
                Collections.unmodifiableSet(selectedTargets), decisions, decisions.size(),
                selectedTargets.size(), decisions.size() - selectedTargets.size());
    }

    private SelectionRunResult selectPinned(Instant now, UUID runId, MarketContext context, UUID masterVersion,
            Map<String, SubscriptionTarget> candidates, Map<String, String> reasons) {
        String underlying = properties.getUniverse().getUnderlyings().getFirst();
        if (context.spotFor(underlying) != null) {
            for (LocalDate expiry : restricted.pinnedOptionDates(now)) {
                for (var contract : resolver.getActiveOptionChain(underlying, expiry)) {
                    if (!contract.isOption() || !restricted.containsToken(contract.instrumentToken())) continue;
                    var target = tierAssignment.option(contract, true, "PINNED_LIVE_COHORT");
                    candidates.put(target.contractIdentity(), target);
                }
            }
        }
        if (properties.getUniverse().isIncludeFutures()) {
            for (var contract : resolver.getActiveFutures(underlying)) {
                if (!contract.isFuture() || !restricted.containsToken(contract.instrumentToken())) continue;
                var target = tierAssignment.future(contract, "PINNED_LIVE_COHORT");
                candidates.put(target.contractIdentity(), target);
            }
        }
        var selected = restricted.authorized(candidates.values(), now);
        var selectedIds = selected.stream().map(SubscriptionTarget::contractIdentity).collect(Collectors.toSet());
        var audited = candidates.values().stream().map(target -> new RankedCandidate(target, null, true, 0,
                "PINNED_LIVE_COHORT", null)).toList();
        candidates.keySet().stream().filter(identity -> !selectedIds.contains(identity))
                .forEach(identity -> reasons.put(identity, "OUTSIDE_PINNED_LIVE_SCOPE"));
        var decisions = createDecisions(runId, now, properties.getMode().name(), masterVersion, context,
                audited, reasons, selectedIds, candidates);
        return new SelectionRunResult(runId, now, properties.getMode().name(), context,
                Collections.unmodifiableSet(selected), decisions, decisions.size(), selectedIds.size(),
                decisions.size() - selectedIds.size());
    }

    private List<DerivativeContract> withoutExpiredContracts(List<DerivativeContract> contracts, Instant now) {
        return restricted == null ? contracts : restricted.withoutExpiredContracts(contracts, now);
    }

    private void discoverBenchmarks(
            Map<String, SubscriptionTarget> allCandidates,
            Map<String, String> candidateReasons
    ) {
        List<String> symbols = properties.getUniverse().effectiveBenchmarkSymbols();
        Set<String> discoveredSymbols = new HashSet<>();
        for (Instrument instrument : discovery.discoverBenchmarks(symbols)) {
            if (instrument.instrumentType() != com.marketdata.instrument.model.InstrumentType.INDEX) continue;
            SubscriptionTarget base = SubscriptionTarget.fromInstrument(
                    instrument, properties.getModes().getCore(),
                    com.marketdata.subscription.model.SubscriptionPriority.CRITICAL_SPOT,
                    "ADAPTIVE_CORE_BENCHMARK", SubscriptionTier.T0_CORE);
            SubscriptionTarget target = tierAssignment.benchmark(base);
            allCandidates.put(target.contractIdentity(), target);
            discoveredSymbols.add(instrument.tradingSymbol().toUpperCase(Locale.ROOT));
        }
        for (String symbol : symbols) {
            if (discoveredSymbols.contains(symbol.toUpperCase(Locale.ROOT))) continue;
            String identity = SubscriptionTarget.stableIdentity(
                    "NSE", symbol, null, null, null, "INDEX", "INDICES");
            candidateReasons.put(identity, "BENCHMARK_NOT_AVAILABLE_IN_ACTIVE_MASTER");
        }
    }

    private void discoverFutures(
            LocalDate today, Instant now,
            Map<String, SubscriptionTarget> allCandidates,
            Map<String, String> candidateReasons,
            Map<String, SubscriptionTarget> rejectedCandidates
    ) {
        for (String underlying : properties.getUniverse().getUnderlyings()) {
            ContractDiscoveryResult discoveryResult = candidates.futureDiscovery(underlying, today);
            List<DerivativeContract> futures = withoutExpiredContracts(discoveryResult.contracts(), now);
            for (ContractDiscoveryResult.RejectedContract duplicate : discoveryResult.rejected()) {
                String auditIdentity = identity(duplicate.contract()) + "|REJECTED_DUPLICATE|"
                        + duplicate.contract().instrumentToken();
                rejectedCandidates.put(auditIdentity, monitoringTarget(duplicate.contract()));
                candidateReasons.put(auditIdentity, duplicate.reason());
            }
            List<LocalDate> expiries = expiryPolicy.select(
                    futures.stream().map(DerivativeContract::expiryDate).toList(), today, true);
            for (LocalDate expiry : expiries) {
                futures.stream()
                        .filter(contract -> contract.expiryDate().equals(expiry))
                        .min(Comparator.comparing(DerivativeContract::tradingSymbol))
                        .ifPresent(contract -> {
                            SubscriptionTarget target = tierAssignment.future(contract, "ADAPTIVE_FUTURES");
                            allCandidates.put(target.contractIdentity(), target);
                            candidateReasons.put(target.contractIdentity(), "SELECTED_FUTURE_EXPIRY");
                        });
            }
            for (DerivativeContract contract : futures) {
                String id = identity(contract);
                candidateReasons.putIfAbsent(id, "FUTURE_EXPIRY_NOT_SELECTED");
                rejectedCandidates.putIfAbsent(id, monitoringTarget(contract));
            }
        }
    }

    private List<SelectionDecision> createDecisions(
            UUID runId,
            Instant now,
            String mode,
            UUID masterVersion,
            MarketContext context,
            List<RankedCandidate> ranked,
            Map<String, String> reasons,
            Set<String> selected,
            Map<String, SubscriptionTarget> rejectedCandidates
    ) {
        List<SelectionDecision> decisions = new ArrayList<>();
        Set<String> included = new HashSet<>();
        for (RankedCandidate candidate : ranked) {
            SubscriptionTarget target = candidate.target();
            String identity = target.contractIdentity();
            included.add(identity);
            boolean isSelected = selected.contains(identity);
            LiquidityObservation observation = candidate.observation();
            Map<String, Object> metrics = new LinkedHashMap<>();
            metrics.put("vix", context.indiaVix());
            metrics.put("expectedMoveSource", context.expectedMoveSource());
            metrics.put("volume", observation == null ? null : observation.volume());
            metrics.put("openInterest", observation == null ? null : observation.openInterest());
            metrics.put("oiDayHigh", observation == null ? null : observation.oiDayHigh());
            metrics.put("oiDayLow", observation == null ? null : observation.oiDayLow());
            metrics.put("bid", observation == null ? null : observation.bestBid());
            metrics.put("ask", observation == null ? null : observation.bestAsk());
            metrics.put("spread", observation == null ? null : observation.spread());
            metrics.put("bidQuantity", observation == null ? null : observation.bestBidQuantity());
            metrics.put("askQuantity", observation == null ? null : observation.bestAskQuantity());
            metrics.put("observationTimestamp", observation == null ? null : observation.observedAt());
            metrics.put("exchangeTimestamp", observation == null ? null : observation.exchangeTimestamp());
            metrics.put("observationSource", observation == null ? null : observation.source());
            metrics.put("fullDepthAvailable", observation != null && observation.fullDepth());
            String reason = reasons.getOrDefault(identity, candidate.rankingReason());
            decisions.add(new SelectionDecision(
                    runId, now, mode, identity, target.instrumentToken(), target.tradingSymbol(),
                    target.exchange(), target.instrumentMasterVersion() == null ? masterVersion : target.instrumentMasterVersion(),
                    target.underlying(), target.expiry(), target.strike(), target.instrumentType(),
                    target.instrumentType(), target.segment(), true, isSelected,
                    isSelected ? reason : "REJECTED",
                    isSelected ? null : reason,
                    context.regime(), candidate.coverageGroup(), candidate.score(), target.tier(),
                    target.requestedMode(), target.priority(), null, Collections.unmodifiableMap(metrics)
            ));
        }
        for (Map.Entry<String, String> rejected : reasons.entrySet()) {
            if (included.contains(rejected.getKey()) || selected.contains(rejected.getKey())) continue;
            SubscriptionTarget target = rejectedCandidates.get(rejected.getKey());
            LiquidityObservation observation = target == null
                    ? null
                    : observations.latest(target.instrumentToken()).orElse(null);
            decisions.add(new SelectionDecision(
                    runId, now, mode, rejected.getKey(),
                    target == null ? null : target.instrumentToken(),
                    target == null ? null : target.tradingSymbol(),
                    target == null ? null : target.exchange(),
                    target == null || target.instrumentMasterVersion() == null
                            ? masterVersion : target.instrumentMasterVersion(),
                    target == null ? null : target.underlying(),
                    target == null ? null : target.expiry(),
                    target == null ? null : target.strike(),
                    target == null ? null : target.instrumentType(),
                    target == null ? null : target.instrumentType(),
                    target == null ? null : target.segment(), false, false,
                    "REJECTED", rejected.getValue(), context.regime(), null,
                    null, target == null ? null : target.tier(),
                    target == null ? null : target.requestedMode(),
                    target == null ? null : target.priority(), null,
                    observationMetrics(observation)
            ));
        }
        decisions.sort(Comparator.comparing(SelectionDecision::contractIdentity));
        return List.copyOf(decisions);
    }

    private String identity(DerivativeContract contract) {
        String type = contract.isOption() ? contract.optionType().name() : "FUT";
        return SubscriptionTarget.stableIdentity(contract.exchange(), contract.tradingSymbol(),
                contract.underlying(), contract.expiryDate(), contract.strikePrice(), type,
                SubscriptionTarget.contractSegment(contract));
    }

    private SubscriptionTarget monitoringTarget(DerivativeContract contract) {
        return SubscriptionTarget.fromDerivative(
                contract, properties.getModes().getMonitoring(),
                com.marketdata.subscription.model.SubscriptionPriority.LOW_COST_MONITORING,
                "ADAPTIVE_CANDIDATE", SubscriptionTier.T3_MONITORING
        );
    }

    private void recordMissingCoverageSides(
            List<DerivativeContract> chain,
            String underlying,
            LocalDate expiry,
            DynamicStrikeRangeCalculator.StrikeSelection range,
            Set<BigDecimal> selectedStrikes,
            Map<String, String> reasons
    ) {
        List<BigDecimal> availableStrikes = chain.stream()
                .map(DerivativeContract::strikePrice)
                .filter(Objects::nonNull)
                .distinct()
                .sorted()
                .toList();
        int atmIndex = availableStrikes.indexOf(range.atmStrike());
        if (atmIndex < 0 || chain.isEmpty()) return;
        int wings = properties.getStrike().getCoverageWings();
        String exchange = chain.getFirst().exchange();
        for (BigDecimal strike : selectedStrikes) {
            if (Math.abs(availableStrikes.indexOf(strike) - atmIndex) > wings) continue;
            for (OptionType optionType : OptionType.values()) {
                boolean exists = chain.stream().anyMatch(contract ->
                        strike.equals(contract.strikePrice()) && contract.optionType() == optionType);
                if (!exists) {
                    String symbol = "MISSING_" + underlying + "_" + expiry + "_" + strike + "_" + optionType;
                    String identity = SubscriptionTarget.stableIdentity(exchange, symbol, underlying, expiry,
                            strike, optionType.name(), SubscriptionTarget.contractSegment(chain.getFirst()));
                    reasons.put(identity, "MISSING_CONTRACT_REQUIRED_COVERAGE_" + optionType);
                }
            }
        }
    }

    private Map<String, Object> observationMetrics(LiquidityObservation observation) {
        if (observation == null) return Map.of();
        Map<String, Object> metrics = new LinkedHashMap<>();
        metrics.put("volume", observation.volume());
        metrics.put("openInterest", observation.openInterest());
        metrics.put("oiDayHigh", observation.oiDayHigh());
        metrics.put("oiDayLow", observation.oiDayLow());
        metrics.put("bid", observation.bestBid());
        metrics.put("ask", observation.bestAsk());
        metrics.put("spread", observation.spread());
        metrics.put("bidQuantity", observation.bestBidQuantity());
        metrics.put("askQuantity", observation.bestAskQuantity());
        metrics.put("observationTimestamp", observation.observedAt());
        metrics.put("exchangeTimestamp", observation.exchangeTimestamp());
        metrics.put("observationSource", observation.source());
        metrics.put("fullDepthAvailable", observation.fullDepth());
        return Collections.unmodifiableMap(metrics);
    }
}
