package com.marketdata.subscription.strategy;

import com.marketdata.common.constants.MarketTimeConstants;
import com.marketdata.common.models.NormalizedTick;
import com.marketdata.instrument.model.DerivativeContract;
import com.marketdata.instrument.model.OptionType;
import com.marketdata.instrument.model.Instrument;
import com.marketdata.instrument.model.InstrumentType;
import com.marketdata.instrument.resolver.InstrumentResolver;
import com.marketdata.normalization.model.TimestampSource;
import com.marketdata.subscription.model.SubscriptionTarget;
import com.marketdata.subscription.selection.SelectionProperties;
import org.junit.jupiter.api.Test;

import java.math.BigDecimal;
import java.time.LocalDate;
import java.util.List;
import java.util.Set;
import java.util.UUID;
import java.util.stream.Collectors;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.when;

class DynamicAtmOptionStrategyTest {

    @Test
    void validatedIndexTicksDriveAtmCallsAndPutsAndIgnoreExpiredContracts() {
        InstrumentResolver resolver = mock(InstrumentResolver.class);
        DynamicAtmOptionStrategy strategy = new DynamicAtmOptionStrategy(resolver, new SelectionProperties());
        LocalDate today = LocalDate.now(MarketTimeConstants.IST_ZONE_ID);
        LocalDate expired = today.minusDays(1);
        LocalDate expiry = today.plusDays(3);

        List<DerivativeContract> niftyChain = chain("NIFTY", expiry, 22000, 22100, 22200, 1000);
        List<DerivativeContract> bankChain = chain("BANKNIFTY", expiry, 48000, 48100, 48200, 2000);
        when(resolver.getAvailableExpiries("NIFTY")).thenReturn(List.of(expired, expiry));
        when(resolver.getAvailableExpiries("BANKNIFTY")).thenReturn(List.of(expired, expiry));
        when(resolver.getActiveOptionChain("NIFTY", expiry)).thenReturn(niftyChain);
        when(resolver.getActiveOptionChain("BANKNIFTY", expiry)).thenReturn(bankChain);

        Instrument nifty = index(101L, "NIFTY 50");
        Instrument bank = index(102L, "NIFTY BANK");
        strategy.updateSpotPriceFromTick(indexTick(101L, "22035"), nifty);
        strategy.updateSpotPriceFromTick(indexTick(102L, "48035"), bank);

        Set<SubscriptionTarget> initialTargets = strategy.resolveTargets();
        assertEquals(Set.of(1000L, 1001L, 2000L, 2001L), tokens(initialTargets));
        assertEquals(Set.of(expiry), initialTargets.stream().map(SubscriptionTarget::expiry).collect(Collectors.toSet()));

        strategy.updateSpotPriceFromTick(indexTick(101L, "22130"), nifty);

        Set<SubscriptionTarget> rolledTargets = strategy.resolveTargets();
        assertEquals(Set.of(1002L, 1003L, 2000L, 2001L), tokens(rolledTargets));
    }

    @Test
    void configuredUnderlyingUsesResolvedSpotSymbolAndUnchangedStrikeSemantics() {
        InstrumentResolver resolver = mock(InstrumentResolver.class);
        SelectionProperties properties = new SelectionProperties();
        properties.getUniverse().setUnderlyings(List.of("CUSTOM"));
        properties.getUniverse().setSpotSymbols(java.util.Map.of("custom", "CUSTOM INDEX"));
        DynamicAtmOptionStrategy strategy = new DynamicAtmOptionStrategy(resolver, properties);
        LocalDate expiry = LocalDate.now(MarketTimeConstants.IST_ZONE_ID).plusDays(1);
        when(resolver.getAvailableExpiries("CUSTOM")).thenReturn(List.of(expiry));
        when(resolver.getActiveOptionChain("CUSTOM", expiry))
                .thenReturn(chain("CUSTOM", expiry, 100, 110, 120, 1_000L));

        strategy.updateSpotPriceFromTick(indexTick(101L, "109"), index(101L, "NIFTY 50"));
        assertEquals(Set.of(), tokens(strategy.resolveTargets()));
        strategy.updateSpotPriceFromTick(indexTick(999L, "109"), index(999L, "CUSTOM INDEX"));
        assertEquals(Set.of(1_002L, 1_003L), tokens(strategy.resolveTargets()));
    }

    private static Instrument index(long token, String symbol) {
        return new Instrument(token, UUID.randomUUID(), token, symbol, symbol, BigDecimal.ZERO,
                new BigDecimal("0.05"), 0, InstrumentType.INDEX, "INDICES", "NSE", true);
    }

    private static NormalizedTick indexTick(long token, String price) {
        return NormalizedTick.withoutDepth(
                token, java.time.Instant.now(), new BigDecimal(price), null, null, null,
                null, null, null, null, TimestampSource.INGRESS_FALLBACK
        );
    }

    private static List<DerivativeContract> chain(
            String underlying,
            LocalDate expiry,
            long firstStrike,
            long secondStrike,
            long thirdStrike,
            long firstToken
    ) {
        long[] strikes = {firstStrike, secondStrike, thirdStrike};
        java.util.ArrayList<DerivativeContract> contracts = new java.util.ArrayList<>();
        for (int i = 0; i < strikes.length; i++) {
            for (OptionType type : List.of(OptionType.CE, OptionType.PE)) {
                long token = firstToken + i * 2 + (type == OptionType.PE ? 1 : 0);
                contracts.add(new DerivativeContract(
                        token, UUID.randomUUID(), underlying, expiry, BigDecimal.valueOf(strikes[i]),
                        type, 25, new BigDecimal("0.05"), "OPTIONS",
                        underlying + expiry.toString() + strikes[i] + type.name(), "NFO"
                ));
            }
        }
        return List.copyOf(contracts);
    }

    @Test
    void unequalDecimalScalesCannotDropAnAtmLegOrAListedWing() {
        var resolver = mock(InstrumentResolver.class);
        var properties = new SelectionProperties();
        var strategy = new DynamicAtmOptionStrategy(resolver, properties);
        var expiry = LocalDate.now(MarketTimeConstants.IST_ZONE_ID).plusDays(1);
        var ladder = new java.util.ArrayList<>(chain("NIFTY", expiry, 24900, 25000, 25200, 10));
        var put = ladder.get(3);
        ladder.set(3,new DerivativeContract(put.instrumentToken(),put.versionId(),"NIFTY",expiry,
                new BigDecimal("25000.00"),OptionType.PE,25,put.tickSize(),"OPTIONS",put.tradingSymbol(),"NFO"));
        when(resolver.getAvailableExpiries("NIFTY")).thenReturn(List.of(expiry,expiry));
        when(resolver.getActiveOptionChain("NIFTY",expiry)).thenReturn(ladder);
        assertEquals(Set.of(), tokens(strategy.resolveTargets()));
        for (int spot : new int[]{25000,25100,25230,24900,25000}) {
            strategy.updateSpotPrice("NIFTY 50",BigDecimal.valueOf(spot));
            long id = spot==25230 ? 14 : spot==24900 ? 10 : 12;
            assertEquals(Set.of(id,id+1),tokens(strategy.resolveTargets()),"spot "+spot);
        }
    }

    @Test
    void coverageUsesBothSidesAtOneEconomicStrike() {
        var expiry=LocalDate.now(MarketTimeConstants.IST_ZONE_ID).plusDays(3);
        var ladder=chain("NIFTY",expiry,24900,25000,25200,10);
        var evaluator=new com.marketdata.subscription.selection.CoverageConstraintEvaluator(new SelectionProperties());
        assertEquals(2,evaluator.requiredCoverageIdentities(ladder,List.of(new BigDecimal("25000.0")),
                new BigDecimal("25000.00")).size());
    }

    private static Set<Long> tokens(Set<SubscriptionTarget> targets) {
        return targets.stream().map(SubscriptionTarget::instrumentToken).collect(Collectors.toSet());
    }
}
