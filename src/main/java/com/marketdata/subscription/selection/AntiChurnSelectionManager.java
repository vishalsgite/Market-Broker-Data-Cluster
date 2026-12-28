package com.marketdata.subscription.selection;

import com.marketdata.subscription.model.SubscriptionMode;
import com.marketdata.subscription.model.SubscriptionPriority;
import com.marketdata.subscription.model.SubscriptionRecord;
import com.marketdata.subscription.model.SubscriptionStatus;
import com.marketdata.subscription.model.SubscriptionTarget;
import org.springframework.stereotype.Component;

import java.time.Instant;
import java.time.LocalDate;
import java.util.*;
import java.util.concurrent.ConcurrentHashMap;

@Component
public class AntiChurnSelectionManager {
    @org.springframework.beans.factory.annotation.Autowired
    private com.marketdata.calendar.service.ContractSessions sessions;

    private final SelectionProperties properties;
    private final Map<String, ObservationState> additions = new ConcurrentHashMap<>();
    private final Map<String, ObservationState> omissions = new ConcurrentHashMap<>();
    private volatile Set<String> lastPortfolioState = Set.of();
    private volatile Instant lastPortfolioChange = Instant.MIN;

    public AntiChurnSelectionManager(SelectionProperties properties) {
        this.properties = properties;
    }

    public synchronized AntiChurnResult apply(
            Set<SubscriptionTarget> proposed,
            List<SubscriptionRecord> current,
            Instant now,
            LocalDate today
    ) {
        return apply(proposed, current, now, today, Map.of());
    }

    public synchronized AntiChurnResult apply(
            Set<SubscriptionTarget> proposed,
            List<SubscriptionRecord> current,
            Instant now,
            LocalDate today,
            Map<String, Double> rankingScores
    ) {
        Map<Long, SubscriptionRecord> currentByToken = new HashMap<>();
        for (SubscriptionRecord record : current) currentByToken.put(record.instrumentToken(), record);
        Map<String, SubscriptionTarget> output = new TreeMap<>();
        Map<String, String> reasons = new HashMap<>();
        Set<String> proposedIdentities = new HashSet<>();

        for (SubscriptionTarget target : proposed) {
            String identity = target.contractIdentity();
            proposedIdentities.add(identity);
            SubscriptionRecord existing = currentByToken.get(target.instrumentToken());
            boolean alreadySubscribed = existing != null
                    && identity.equals(existing.contractIdentity())
                    && existing.status() != SubscriptionStatus.REMOVED;
            if (existing != null && !identity.equals(existing.contractIdentity())) {
                output.put(identity, target);
                additions.remove(identity);
                reasons.put(identity, "IMMEDIATE_RESELECTION_INSTRUMENT_IDENTITY_CHANGED");
                continue;
            }
            boolean mandatoryCore = target.tier() == SubscriptionTier.T0_CORE
                    || target.tier() == SubscriptionTier.T1_CORE_OPTIONS;
            if (alreadySubscribed && existing.tier() == SubscriptionTier.T2_EXTENDED
                    && target.tier() == SubscriptionTier.T3_MONITORING) {
                double score = rankingScores.getOrDefault(identity, 0.0);
                boolean minimumDwell = existing.subscribedAt() != null
                        && now.isBefore(existing.subscribedAt().plus(properties.getAntiChurn().getMinimumDwell()));
                if (score >= properties.getAntiChurn().getDemotionScoreThreshold()) {
                    output.put(identity, fromRecord(existing));
                    reasons.put(identity, "RETAINED_LIQUIDITY_DEMOTION_HYSTERESIS");
                    omissions.remove(identity);
                } else {
                    ObservationState state = omissions.compute(identity, (key, previous) ->
                            previous == null ? new ObservationState(now, 1) : previous.increment());
                    if (minimumDwell || state.count() < properties.getAntiChurn().getRepeatedObservations()
                            || isCoolingDown(now)) {
                        output.put(identity, fromRecord(existing));
                        reasons.put(identity, minimumDwell ? "RETAINED_MINIMUM_DWELL"
                                : "WAITING_FOR_DEMOTION_CONFIRMATION");
                    } else {
                        output.put(identity, target);
                        omissions.remove(identity);
                    }
                }
                continue;
            }
            if (alreadySubscribed && existing.tier() == SubscriptionTier.T3_MONITORING
                    && target.tier() == SubscriptionTier.T2_EXTENDED) {
                ObservationState state = additions.compute(identity, (key, previous) ->
                        previous == null ? new ObservationState(now, 1) : previous.increment());
                if (state.count() < properties.getAntiChurn().getRepeatedObservations()
                        || isCoolingDown(now)) {
                    output.put(identity, fromRecord(existing));
                    reasons.put(identity, "WAITING_FOR_PROMOTION_CONFIRMATION");
                } else {
                    output.put(identity, target);
                    additions.remove(identity);
                }
                continue;
            }
            if (alreadySubscribed || mandatoryCore) {
                output.put(identity, target);
                additions.remove(identity);
                omissions.remove(identity);
                continue;
            }

            ObservationState state = additions.compute(identity, (key, previous) ->
                    previous == null ? new ObservationState(now, 1) : previous.increment());
            if (state.count() < properties.getAntiChurn().getRepeatedObservations()) {
                reasons.put(identity, "WAITING_FOR_REPEATED_SELECTION_OBSERVATION");
                continue;
            }
            if (isCoolingDown(now)) {
                reasons.put(identity, "WAITING_FOR_SUBSCRIPTION_COOLDOWN");
                continue;
            }
            output.put(identity, target);
            additions.remove(identity);
        }

        for (SubscriptionRecord record : current) {
            if (record.status() == SubscriptionStatus.REMOVED
                    || record.status() == SubscriptionStatus.PENDING_REMOVE
                    || record.contractIdentity() == null) {
                continue;
            }
            if (proposedIdentities.contains(record.contractIdentity())) continue;
            if (record.expiry() != null && record.expiry().isBefore(sessions==null ? today : sessions.firstLiveExpiry(today,now))) continue;
            SubscriptionTarget sameTokenProposal = proposed.stream()
                    .filter(target -> target.instrumentToken() == record.instrumentToken())
                    .findFirst().orElse(null);
            if (sameTokenProposal != null && !sameTokenProposal.contractIdentity().equals(record.contractIdentity())) {
                continue;
            }

            ObservationState state = omissions.compute(record.contractIdentity(), (key, previous) ->
                    previous == null ? new ObservationState(now, 1) : previous.increment());
            boolean minimumDwell = record.subscribedAt() != null
                    && now.isBefore(record.subscribedAt().plus(properties.getAntiChurn().getMinimumDwell()));
            if (minimumDwell
                    || state.count() < properties.getAntiChurn().getRepeatedObservations()
                    || isCoolingDown(now)) {
                SubscriptionTarget retained = fromRecord(record);
                output.put(retained.contractIdentity(), retained);
                reasons.put(retained.contractIdentity(), minimumDwell
                        ? "RETAINED_MINIMUM_DWELL"
                        : "RETAINED_SELECTION_HYSTERESIS");
            } else {
                omissions.remove(record.contractIdentity());
            }
        }

        Set<String> portfolioState = output.values().stream()
                .map(target -> target.contractIdentity() + "|" + target.tier() + "|" + target.requestedMode())
                .collect(java.util.stream.Collectors.toCollection(TreeSet::new));
        if (!portfolioState.equals(lastPortfolioState)) {
            lastPortfolioChange = now;
            lastPortfolioState = Collections.unmodifiableSet(portfolioState);
        }
        return new AntiChurnResult(
                Collections.unmodifiableSet(new LinkedHashSet<>(output.values())),
                Collections.unmodifiableMap(reasons)
        );
    }

    private boolean isCoolingDown(Instant now) {
        return !lastPortfolioChange.equals(Instant.MIN)
                && now.isBefore(lastPortfolioChange.plus(properties.getAntiChurn().getCooldown()));
    }

    private SubscriptionTarget fromRecord(SubscriptionRecord record) {
        SubscriptionMode mode = record.desiredMode() != null ? record.desiredMode()
                : record.currentMode() != null ? record.currentMode() : SubscriptionMode.LTP;
        return new SubscriptionTarget(
                record.instrumentToken(), record.tradingSymbol(), record.exchange(), mode,
                record.priority() == null ? SubscriptionPriority.EXTENDED_COVERAGE : record.priority(),
                "ANTI_CHURN_RETAINED", record.contractIdentity(), record.instrumentMasterVersion(),
                record.underlying(), record.expiry(), record.strike(), record.instrumentType(), record.segment(),
                record.lotSize(), record.tickSize(),
                record.tier() == null ? SubscriptionTier.T2_EXTENDED : record.tier()
        );
    }

    private record ObservationState(Instant firstObservedAt, int count) {
        private ObservationState increment() {
            return new ObservationState(firstObservedAt, count + 1);
        }
    }
}
