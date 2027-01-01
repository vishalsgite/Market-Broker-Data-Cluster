package com.marketdata.subscription.selection;

import com.fasterxml.jackson.databind.ObjectMapper;
import com.fasterxml.jackson.databind.node.ArrayNode;
import com.marketdata.config.application.ApplicationProperties;
import com.marketdata.instrument.canonical.CanonicalInstrumentMappingService;
import com.marketdata.instrument.canonical.ProviderName;
import com.marketdata.instrument.model.DerivativeContract;
import com.marketdata.instrument.model.Instrument;
import com.marketdata.instrument.model.InstrumentType;
import com.marketdata.instrument.model.OptionType;
import com.marketdata.instrument.resolver.InstrumentResolver;
import com.marketdata.connectivity.ownership.LiveGatewayOwnership;
import com.marketdata.connectivity.websocket.KiteWebSocketClient;
import com.marketdata.subscription.model.SubscriptionTarget;
import com.marketdata.subscription.service.SubscriptionServiceImpl;
import java.math.BigDecimal;
import java.nio.file.Files;
import java.nio.file.Path;
import java.time.Clock;
import java.time.Instant;
import java.time.LocalDate;
import java.time.ZoneOffset;
import java.util.List;
import java.util.Optional;
import java.util.UUID;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.mockito.Mockito.RETURNS_DEEP_STUBS;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.when;

class RestrictedLiveUniverseTest {
    private static final Instant CLOSE = Instant.parse("2027-01-05T10:00:00Z");
    private static final Instant NEXT_CLOSE = CLOSE.plusSeconds(7 * 86400);
    private static final Instant BEFORE = CLOSE.minusNanos(1);
    private static final BigDecimal TICK = new BigDecimal("0.05");
    private static final UUID VERSION = new UUID(7, 1);
    @TempDir Path folder;

    @Test
    void selectionMovesAtmAndRollsAtPinnedExpiryWithoutAdmittingUnpinnedStrikes() throws Exception {
        var properties = configuration();
        var mappings = mock(CanonicalInstrumentMappingService.class);
        var file = manifest();
        var guard = new RestrictedLiveUniverse(properties, mapper(), mappings, application(), file.toString());
        var selector = mock(InstrumentResolver.class);
        var context = mock(MarketContextProvider.class);
        var date = LocalDate.of(2027, 1, 5);
        when(selector.resolveBySymbol("NIFTY 50")).thenReturn(Optional.of(spot(1, "NIFTY 50")));
        when(selector.resolveBySymbol("INDIA VIX")).thenReturn(Optional.of(spot(2, "INDIA VIX")));
        when(selector.getActiveMasterVersion()).thenReturn(VERSION);
        when(selector.getAvailableExpiries("NIFTY")).thenReturn(List.of(date, date.plusDays(7)));
        when(selector.getActiveOptionChain("NIFTY", date)).thenReturn(List.of(
                derivative(101, date, 100), derivative(102, date, 110), derivative(199, date, 120)));
        when(selector.getActiveOptionChain("NIFTY", date.plusDays(7))).thenReturn(List.of(derivative(103, date.plusDays(7), 110)));
        when(selector.getActiveFutures("NIFTY")).thenReturn(List.of(derivative(104, date.plusDays(7), null)));
        for (Instant at : List.of(BEFORE, CLOSE)) {
            for (long token : List.of(1L, 2L, 101L, 102L, 103L, 104L, 199L)) {
                when(mappings.resolveCanonicalId(ProviderName.KITE, Long.toString(token), at)).thenReturn(Optional.of(id(token)));
            }
        }
        var before = engine(properties, guard, selector, context, BEFORE);
        when(context.snapshot()).thenReturn(context(100));
        assertThat(tokens(before.evaluate())).containsExactlyInAnyOrder(1L, 2L, 101L, 104L);
        when(context.snapshot()).thenReturn(context(110));
        assertThat(tokens(before.evaluate())).containsExactlyInAnyOrder(1L, 2L, 102L, 104L);
        when(context.snapshot()).thenReturn(context(120));
        assertThat(tokens(before.evaluate())).containsExactlyInAnyOrder(1L, 2L, 104L);
        var atClose = engine(properties, guard, selector, context, CLOSE);
        when(context.snapshot()).thenReturn(context(110));
        assertThat(tokens(atClose.evaluate())).containsExactlyInAnyOrder(1L, 2L, 103L, 104L);

        when(mappings.resolveCanonicalId(ProviderName.KITE, "103", CLOSE)).thenReturn(Optional.of(id(9_999)));
        assertThat(tokens(atClose.evaluate())).containsExactlyInAnyOrder(1L, 2L, 104L);
    }

    @Test
    void manifestPinRejectsGatewayProfileMismatch() throws Exception {
        var config = configuration();
        var file = manifest();
        var guard = new RestrictedLiveUniverse(config, mapper(), mock(CanonicalInstrumentMappingService.class), application(), file.toString());
        assertThat(guard.manifestSha256()).matches("[a-f0-9]{64}");
        Files.writeString(file, "\n", java.nio.file.StandardOpenOption.APPEND);
        assertThat(new RestrictedLiveUniverse(config, mapper(), mock(CanonicalInstrumentMappingService.class), application(), file.toString())
                .manifestSha256()).isNotEqualTo(guard.manifestSha256());
        config.getUniverse().setUnderlyings(List.of("NIFTY", "BANKNIFTY"));
        assertThatThrownBy(() -> new RestrictedLiveUniverse(config, mapper(),
                mock(CanonicalInstrumentMappingService.class), application(), file.toString()))
                .isInstanceOf(IllegalArgumentException.class).hasMessageContaining("differs");
    }

    @Test
    void packagedProfileBindsSingleUnderlyingAndAllRequiredFullModes() {
        var env = new org.springframework.core.env.StandardEnvironment();
        env.setActiveProfiles("nifty-first");
        org.springframework.boot.context.config.ConfigDataEnvironmentPostProcessor.applyTo(env);
        var props = org.springframework.boot.context.properties.bind.Binder.get(env)
                .bind("marketdata.subscription.selection", SelectionProperties.class).get();
        assertThat(props.getUniverse().getUnderlyings()).containsExactly("NIFTY");
        assertThat(props.getUniverse().effectiveBenchmarkSymbols()).containsExactly("NIFTY 50", "INDIA VIX");
        assertThat(props.getUniverse().getDeploymentPolicy())
                .isEqualTo(SelectionProperties.DeploymentPolicy.SINGLE_UNDERLYING);
        assertThat(props.isPolicyConfigurationValid()).isTrue();
    }

    @org.junit.jupiter.params.ParameterizedTest
    @org.junit.jupiter.params.provider.CsvSource({"NIFTY, NIFTY 50", "BANKNIFTY, NIFTY BANK"})
    void pinnedCohortUsesExternalPrimaryAndRetainsEligibleStrikesThroughAtmMoves(
            String underlying, String spotSymbol) throws Exception {
        var props = configuration();
        props.getUniverse().setUnderlyings(List.of(underlying));
        props.getUniverse().setBenchmarkSymbols(List.of(spotSymbol, "INDIA VIX"));
        props.getUniverse().setDeploymentPolicy(SelectionProperties.DeploymentPolicy.SINGLE_UNDERLYING);
        props.getModes().setCore(com.marketdata.subscription.model.SubscriptionMode.FULL);
        props.getModes().setExtended(com.marketdata.subscription.model.SubscriptionMode.FULL);
        var file = manifest();
        var root = (com.fasterxml.jackson.databind.node.ObjectNode) mapper().readTree(file.toFile());
        var scope = (com.fasterxml.jackson.databind.node.ObjectNode) root.get("liveScope");
        scope.put("deploymentPolicy", "SINGLE_UNDERLYING");
        scope.putObject("underlyings").put(spotSymbol, id(1).toString());
        var spotBinding = (com.fasterxml.jackson.databind.node.ObjectNode) root.at("/references/entries/0/binding");
        spotBinding.put("symbol", spotSymbol);
        mapper().writeValue(file.toFile(), root);

        var mappings = mock(CanonicalInstrumentMappingService.class);
        var guard = new RestrictedLiveUniverse(props, mapper(), mappings, application(), file.toString());
        var resolver = mock(InstrumentResolver.class);
        var context = mock(MarketContextProvider.class);
        var date = LocalDate.of(2027, 1, 5);
        when(resolver.resolveBySymbol(spotSymbol)).thenReturn(Optional.of(spot(1, spotSymbol)));
        when(resolver.resolveBySymbol("INDIA VIX")).thenReturn(Optional.of(spot(2, "INDIA VIX")));
        when(resolver.getActiveOptionChain(underlying, date)).thenReturn(List.of(
                derivative(101, date, 100, underlying), derivative(102, date, 110, underlying),
                derivative(199, date, 120, underlying)));
        when(resolver.getActiveOptionChain(underlying, date.plusDays(7))).thenReturn(
                List.of(derivative(103, date.plusDays(7), 110, underlying)));
        when(resolver.getActiveFutures(underlying)).thenReturn(List.of(derivative(104, date.plusDays(7), null, underlying)));
        for (Instant at : List.of(BEFORE, CLOSE)) {
            for (long token : List.of(1L, 2L, 101L, 102L, 103L, 104L)) {
                when(mappings.resolveCanonicalId(ProviderName.KITE, Long.toString(token), at)).thenReturn(Optional.of(id(token)));
            }
        }
        var before = engine(props, guard, resolver, context, BEFORE);
        when(context.snapshot()).thenReturn(context(underlying, null));
        assertThat(tokens(before.evaluate())).containsExactlyInAnyOrder(1L, 2L, 104L);
        for (int mid : List.of(100, 110, 120, 110, 100)) {
            when(context.snapshot()).thenReturn(context(underlying, mid));
            var selection = before.evaluate();
            assertThat(tokens(selection)).containsExactlyInAnyOrder(1L, 2L, 101L, 102L, 103L, 104L);
            assertThat(selection.targets()).allMatch(target -> target.requestedMode()
                    == com.marketdata.subscription.model.SubscriptionMode.FULL);
        }
        // An inactive underlying may be known to the resolver. Neither a new token
        // nor a reused selected token authorizes a manual override of the pinned cohort.
        if (underlying.equals("NIFTY")) {
            when(resolver.resolveBySymbol("NIFTY BANK")).thenReturn(Optional.of(spot(300, "NIFTY BANK")));
            when(resolver.getActiveOptionChain("BANKNIFTY", date))
                    .thenReturn(List.of(derivative(301, date, 48000, "BANKNIFTY")));
            var socket = mock(KiteWebSocketClient.class);
            var service = new SubscriptionServiceImpl(null, List.of(), null, null, null, socket,
                    props, before, null, null, mock(LiveGatewayOwnership.class));
            var allowed = before.evaluate().targets().stream()
                    .filter(t -> t.instrumentToken() == 102L).findFirst().orElseThrow();
            for (long token : List.of(301L, 101L)) {
                var inactive = new SubscriptionTarget(token, "BANKNIFTY48000CE", allowed.exchange(),
                        allowed.requestedMode(), allowed.priority(), "manual");
                assertThatThrownBy(() -> service.subscribeManual(java.util.Set.of(allowed, inactive)))
                        .isInstanceOf(org.springframework.web.server.ResponseStatusException.class)
                        .hasMessageContaining("current verified live selection");
            }
            org.mockito.Mockito.verifyNoInteractions(socket);
            assertThat(tokens(before.evaluate())).containsExactlyInAnyOrder(1L, 2L, 101L, 102L, 103L, 104L);
        }
        var after = engine(props, guard, resolver, context, CLOSE);
        assertThat(tokens(after.evaluate())).containsExactlyInAnyOrder(1L, 2L, 103L, 104L);
        when(mappings.resolveCanonicalId(ProviderName.KITE, "103", CLOSE)).thenReturn(Optional.empty());
        assertThat(tokens(after.evaluate())).containsExactlyInAnyOrder(1L, 2L, 104L);

        props.getCoverage().setMaxTotalSelected(4);
        assertThatThrownBy(() -> new RestrictedLiveUniverse(props, mapper(), mappings, application(), file.toString()))
                .hasMessageContaining("exceeds");
        props.getCoverage().setMaxTotalSelected(48);
        props.getModes().setExtended(com.marketdata.subscription.model.SubscriptionMode.QUOTE);
        assertThatThrownBy(() -> new RestrictedLiveUniverse(props, mapper(), mappings, application(), file.toString()))
                .hasMessageContaining("FULL modes");
        props.getModes().setExtended(com.marketdata.subscription.model.SubscriptionMode.FULL);
        scope.putObject("context").put("OTHER INDEX", id(2).toString());
        mapper().writeValue(file.toFile(), root);
        assertThatThrownBy(() -> new RestrictedLiveUniverse(props, mapper(), mappings, application(), file.toString()))
                .hasMessageContaining("INDIA VIX");
    }

    private static MarketContext context(String underlying, Integer value) {
        var spots = value == null ? java.util.Map.<String, BigDecimal>of()
                : java.util.Map.of(underlying, BigDecimal.valueOf(value));
        return new MarketContext(MarketRegime.NORMAL_VOLATILITY, spots.get("NIFTY"), spots.get("BANKNIFTY"),
                BigDecimal.valueOf(15), null, null, BEFORE, "fixture", spots, java.util.Map.of());
    }

    private AdaptiveSubscriptionSelectionEngine engine(SelectionProperties properties, RestrictedLiveUniverse guard,
            InstrumentResolver resolver, MarketContextProvider context, Instant at) {
        var discovery = new InstrumentUniverseDiscovery(resolver);
        var observations = mock(MarketObservationProvider.class);
        var application = application();
        return new AdaptiveSubscriptionSelectionEngine(resolver, discovery, new CandidateInstrumentProvider(discovery), context,
                new ExpirySelectionPolicy(properties), new DynamicStrikeRangeCalculator(properties),
                new CoverageConstraintEvaluator(properties), new SubscriptionTierAssignmentEngine(properties),
                new LiquidityRankingEngine(observations, new InstrumentDataQualityEvaluator(), properties),
                new SubscriptionBudgetManager(properties, application, new SubscriptionPriorityManager()),
                observations, properties, Clock.fixed(at, ZoneOffset.UTC), guard);
    }

    private static ApplicationProperties application() {
        var application = mock(ApplicationProperties.class, RETURNS_DEEP_STUBS);
        when(application.provider().kite().maxTokensPerConnection()).thenReturn(100);
        when(application.provider().kite().maxWebsocketConnections()).thenReturn(1);
        return application;
    }

    private static SelectionProperties configuration() {
        var properties = new SelectionProperties();
        properties.setMode(SelectionMode.ADAPTIVE);
        properties.getUniverse().setRestrictLive(true);
        properties.getUniverse().setUnderlyings(List.of("NIFTY"));
        properties.getUniverse().setBenchmarkSymbols(List.of("NIFTY 50", "INDIA VIX"));
        properties.getExpiry().setIncludeNext(false);
        properties.getExpiry().setIncludeMonthly(false);
        properties.getStrike().setPolicy(StrikePolicy.FIXED_WINGS);
        properties.getStrike().setBaselineWings(0);
        return properties;
    }

    private Path manifest() throws Exception {
        var root = mapper().createObjectNode();
        var scope = root.putObject("liveScope");
        scope.put("futures", true);
        scope.putObject("underlyings").put("NIFTY 50", id(1).toString());
        scope.putObject("context").put("INDIA VIX", id(2).toString());
        var entries = root.putObject("references").putArray("entries");
        put(entries, 1, 1, "NIFTY 50", "SPOT", null, null);
        put(entries, 2, 2, "INDIA VIX", "SPOT", null, null);
        put(entries, 101, 1, "N-101", "OPTION", CLOSE, 100);
        put(entries, 102, 1, "N-102", "OPTION", CLOSE, 110);
        put(entries, 103, 1, "N-103", "OPTION", NEXT_CLOSE, 110);
        put(entries, 104, 1, "N-104", "FUTURE", NEXT_CLOSE, null);
        var file = folder.resolve("manifest.json");
        mapper().writeValue(file.toFile(), root);
        return file;
    }

    private void put(ArrayNode entries, long token, long parent, String symbol, String product, Instant expiry, Integer strike) {
        var entry = entries.addObject().put("effectiveFrom", "2027-01-01T00:00:00Z").put("knownAt", "2027-01-01T01:00:00Z");
        var binding = entry.putObject("binding").put("canonicalId", id(token).toString())
                .put("underlyingId", id(parent).toString()).put("provider", "kite").put("providerToken", token)
                .put("symbol", symbol).put("product", product)
                .put("exchange", expiry == null ? "NSE" : "NFO")
                .put("segment", expiry == null ? "INDICES" : strike == null ? "NFO-FUT" : "NFO-OPT");
        if (expiry != null) {
            entry.put("expiresAt", expiry.toString());
            binding.put("expiry", expiry.atOffset(ZoneOffset.UTC).toLocalDate().toString());
        }
        if (strike != null) binding.put("strike", strike).put("side", "CE");
    }

    private static MarketContext context(int spot) {
        return new MarketContext(MarketRegime.NORMAL_VOLATILITY, BigDecimal.valueOf(spot), null,
                BigDecimal.valueOf(15), null, null, BEFORE, "fixture");
    }

    private static Instrument spot(long token, String name) {
        return new Instrument(token, VERSION, token, name, name, BigDecimal.ONE, TICK, 0,
                InstrumentType.INDEX, "INDICES", "NSE", true);
    }

    private static DerivativeContract derivative(long token, LocalDate date, Integer strike) {
        return derivative(token, date, strike, "NIFTY");
    }

    private static DerivativeContract derivative(long token, LocalDate date, Integer strike, String underlying) {
        return new DerivativeContract(token, VERSION, underlying, date, strike == null ? null : BigDecimal.valueOf(strike),
                strike == null ? null : OptionType.CE, 50, TICK, strike == null ? "FUTURES" : "OPTIONS",
                "N-" + token, "NFO");
    }

    private static List<Long> tokens(SelectionRunResult run) {
        return run.targets().stream().map(SubscriptionTarget::instrumentToken).toList();
    }

    private static UUID id(long token) { return new UUID(19, token); }
    private static ObjectMapper mapper() { return new ObjectMapper().findAndRegisterModules(); }
}
