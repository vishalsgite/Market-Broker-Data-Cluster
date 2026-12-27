package com.marketdata.subscription.selection;

import org.springframework.stereotype.Component;

import java.math.BigDecimal;
import java.util.*;

@Component
public class DynamicStrikeRangeCalculator {

    private final SelectionProperties properties;

    public DynamicStrikeRangeCalculator(SelectionProperties properties) {
        this.properties = properties;
    }

    // Compare strike values numerically while keeping the first native representation.
    public static List<BigDecimal> listedStrikes(java.util.stream.Stream<BigDecimal> source) {
        return List.copyOf(source.filter(Objects::nonNull)
                .collect(java.util.stream.Collectors.toCollection(TreeSet::new)));
    }

    public StrikeSelection select(
            Collection<BigDecimal> availableStrikes,
            BigDecimal spot,
            BigDecimal expectedMove,
            MarketRegime regime
    ) {
        List<BigDecimal> strikes = listedStrikes(availableStrikes.stream());
        if (strikes.isEmpty() || spot == null || spot.signum() <= 0) {
            return new StrikeSelection(List.of(), null, -1, "SPOT_OR_CONTRACTS_UNAVAILABLE");
        }

        int atmIndex = nearestIndex(strikes, spot);
        BigDecimal atm = strikes.get(atmIndex);
        StrikePolicy policy = properties.getStrike().getPolicy();
        int baseline = adjustedBaselineWings(regime);
        String selectionReason = policy.name();
        List<BigDecimal> selected = strikes.stream()
                .filter(strike -> withinPolicy(strikes, atmIndex, strike, spot, expectedMove, policy, baseline))
                .toList();

        if (selected.isEmpty()) selected = List.of(atm);
        if ((policy == StrikePolicy.EXPECTED_MOVE || policy == StrikePolicy.HYBRID) && expectedMove == null) {
            selectionReason += "_FALLBACK_FIXED_WINGS";
        }
        return new StrikeSelection(selected, atm, atmIndex, selectionReason);
    }

    public StrikeSelection select(Collection<BigDecimal> availableStrikes, BigDecimal spot, BigDecimal expectedMove) {
        return select(availableStrikes, spot, expectedMove, MarketRegime.UNAVAILABLE_OR_UNKNOWN);
    }

    private int adjustedBaselineWings(MarketRegime regime) {
        double multiplier = switch (regime == null ? MarketRegime.UNAVAILABLE_OR_UNKNOWN : regime) {
            case LOW_VOLATILITY -> properties.getRegime().getLowVolatilityWingMultiplier();
            case HIGH_VOLATILITY -> properties.getRegime().getHighVolatilityWingMultiplier();
            case NORMAL_VOLATILITY, UNAVAILABLE_OR_UNKNOWN -> properties.getRegime().getNormalVolatilityWingMultiplier();
        };
        return Math.max(0, (int) Math.round(properties.getStrike().getBaselineWings() * multiplier));
    }

    private boolean withinPolicy(
            List<BigDecimal> strikes,
            int atmIndex,
            BigDecimal strike,
            BigDecimal spot,
            BigDecimal expectedMove,
            StrikePolicy policy,
            int baselineWings
    ) {
        int index = strikes.indexOf(strike);
        int wingDistance = Math.abs(index - atmIndex);
        boolean fixed = wingDistance <= baselineWings;
        boolean spotRelative = strike.subtract(spot).abs()
                .compareTo(spot.multiply(BigDecimal.valueOf(properties.getStrike().getSpotRelativeFraction()))) <= 0;
        BigDecimal allowedMove = expectedMove == null ? null : expectedMove;
        boolean expected = allowedMove != null
                && strike.subtract(spot).abs().compareTo(allowedMove) <= 0;
        return switch (policy) {
            case FIXED_WINGS -> fixed;
            case SPOT_RELATIVE -> spotRelative;
            case EXPECTED_MOVE -> expectedMove == null ? fixed : expected;
            case HYBRID -> expectedMove == null ? fixed : fixed || expected;
        };
    }

    public int strikeDistance(List<BigDecimal> strikes, BigDecimal strike, BigDecimal atm) {
        var listed = listedStrikes(strikes.stream());
        return Math.abs(Collections.binarySearch(listed, strike) - Collections.binarySearch(listed, atm));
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

    public record StrikeSelection(List<BigDecimal> strikes, BigDecimal atmStrike, int atmIndex, String reason) {}
}
