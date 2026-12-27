package com.marketdata.subscription.selection;

import org.junit.jupiter.api.Test;

import java.math.BigDecimal;
import java.time.LocalDate;
import java.util.List;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;

class AdaptiveSelectionPolicyTest {

    @Test
    void expectedMovePolicyFallsBackToConfiguredAvailableStrikeWings() {
        SelectionProperties properties = new SelectionProperties();
        properties.getStrike().setPolicy(StrikePolicy.EXPECTED_MOVE);
        properties.getStrike().setBaselineWings(1);
        properties.getRegime().setNormalVolatilityWingMultiplier(1.0);
        DynamicStrikeRangeCalculator calculator = new DynamicStrikeRangeCalculator(properties);

        DynamicStrikeRangeCalculator.StrikeSelection selection = calculator.select(
                List.of(decimal("90"), decimal("100"), decimal("110"), decimal("120")),
                decimal("105"), null, MarketRegime.UNAVAILABLE_OR_UNKNOWN);

        assertEquals(decimal("100"), selection.atmStrike());
        assertEquals(List.of(decimal("90"), decimal("100"), decimal("110")), selection.strikes());
        assertTrue(selection.reason().contains("FALLBACK_FIXED_WINGS"));
    }

    @Test
    void expiryPolicyExcludesExpiredAndDuplicateContractsWithoutAssumingExpiryWeekday() {
        SelectionProperties properties = new SelectionProperties();
        properties.getExpiry().setIncludeMonthly(false);
        properties.getExpiry().setMaxOptionExpiries(2);
        ExpirySelectionPolicy policy = new ExpirySelectionPolicy(properties);
        LocalDate asOf = LocalDate.of(2026, 2, 1);
        LocalDate nearest = LocalDate.of(2026, 2, 4);
        LocalDate next = LocalDate.of(2026, 2, 19);

        assertEquals(List.of(nearest, next), policy.select(
                List.of(next, nearest, nearest, asOf.minusDays(1)), asOf, false));
    }

    @Test
    void equivalentStrikesDoNotConsumeMultipleWingSlots() {
        SelectionProperties properties = new SelectionProperties();
        properties.getStrike().setPolicy(StrikePolicy.FIXED_WINGS);
        properties.getStrike().setBaselineWings(1);
        var calc = new DynamicStrikeRangeCalculator(properties);
        var quotes=List.of(decimal("24900"),decimal("25000"),decimal("25000.00"),decimal("25200"));
        var selected=calc.select(quotes,decimal("25100"),null);
        assertEquals(List.of(decimal("24900"),decimal("25000"),decimal("25200")),selected.strikes());
        assertEquals(1,calc.strikeDistance(quotes, decimal("25200.0"), decimal("25000")));
    }

    private static BigDecimal decimal(String value) {
        return new BigDecimal(value);
    }
}
