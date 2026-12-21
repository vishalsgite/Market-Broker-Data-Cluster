package com.marketdata.instrument.parser;

import com.marketdata.instrument.canonical.CanonicalInstrumentAttributes;
import com.marketdata.instrument.canonical.CanonicalInstrumentIdGenerator;
import com.marketdata.instrument.canonical.InstrumentClass;
import com.marketdata.instrument.controller.exception.MasterValidationException;
import com.marketdata.instrument.model.DerivativeContract;
import com.marketdata.instrument.model.OptionType;
import com.marketdata.instrument.resolver.InMemoryInstrumentResolver;
import com.marketdata.instrument.validator.DefaultInstrumentValidator;
import com.marketdata.subscription.model.SubscriptionTarget;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.parallel.ResourceLock;
import org.junit.jupiter.api.parallel.Resources;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;

import java.math.BigDecimal;
import java.time.LocalDate;
import java.util.ArrayList;
import java.util.List;
import java.util.Locale;
import java.util.concurrent.CyclicBarrier;
import java.util.concurrent.Executors;
import java.util.concurrent.TimeUnit;

import static com.marketdata.instrument.parser.MasterIntegrityTest.*;
import static org.junit.jupiter.api.Assertions.*;

class MasterIdentitySnapshotTest {
    static final String FIRST = "30001,30001,DEMO100CE,DEMO,0,2026-12-29,100,0.05,65,CE,NFO-OPT,NFO";
    static final String SECOND = "30002,30002,demo100ce,demo,0,2026-12-29,100.000,0.05,65,CE,NFO-OPT,NFO";
    static final LocalDate EXPIRY = LocalDate.of(2026, 12, 29);
    private static final String PUT = FIRST.replace("30001", "30003").replace("CE", "PE");
    private static final String FUTURE = "30004,30004,DEMOFUT,DEMO,0,2026-12-29,0,0.05,65,FUT,NFO-FUT,NFO";
    private final InMemoryInstrumentResolver resolver = new InMemoryInstrumentResolver();

    private static InstrumentParser.ParsedMasterResult validated(String rows) {
        var result = parse(BASE + rows);
        new DefaultInstrumentValidator().validateMasterOrThrow(result);
        return result;
    }

    private void load(InstrumentParser.ParsedMasterResult p) {
        resolver.reloadCache(p.instruments(), p.derivatives());
    }

    @Test
    void rejectsExactReviewerPair() {
        assertThrows(MasterValidationException.class, () -> validated(FIRST + "\n" + SECOND));
    }

    @Test
    void rejectsEquivalentUnderlyingDespiteDistinctSymbols() {
        assertThrows(MasterValidationException.class, () ->
                validated(FIRST + "\n" + SECOND.replace("demo100ce", "OTHER")));
    }

    @Test
    void rejectsEquivalentListingDespiteDistinctStrikes() {
        assertThrows(MasterValidationException.class, () ->
                validated(FIRST + "\n" + SECOND.replace(",demo,", ",DEMO,").replace("100.000", "101")));
    }

    @Test
    void equivalentDecimalControlRemainsRejected() {
        assertThrows(MasterValidationException.class, () ->
                validated(FIRST + "\n" + SECOND.replace("demo100ce,demo", "OTHER,DEMO")));
    }

    @Test
    void venueAndPaddingCannotHideDuplicateKeys() {
        assertThrows(MasterValidationException.class, () -> validated(FIRST + "\n"
                + FIRST.replace("30001", "30002").replace("NFO", "nfo")));
        assertThrows(MasterValidationException.class, () -> validated(FIRST + "\n"
                + SECOND.replace("demo100ce,demo", " other ,  demo  ")));
    }

    @Test
    void venuesRemainDistinctAndUnqualifiedQueriesAbstain() {
        load(validated(FIRST + "\n" + SECOND.replace("NFO", "BFO")));
        assertTrue(resolver.resolveBySymbol(" DEMO100CE ").isEmpty());
        assertTrue(resolver.resolveOptionContract("demo", EXPIRY, BigDecimal.valueOf(100), OptionType.CE).isEmpty());
        assertEquals(2, resolver.getActiveOptionChain("DEMO", EXPIRY).size());
        assertEquals("demo100ce", resolver.resolveByToken(30002).orElseThrow().tradingSymbol());
        assertEquals("NFO", resolver.resolveByToken(30001).orElseThrow().exchange());
    }

    @Test
    @ResourceLock(Resources.LOCALE)
    void comparisonDoesNotDependOnDefaultLocaleOrChangeNativeText() {
        Locale previous = Locale.getDefault();
        try {
            var a = new CanonicalInstrumentAttributes(InstrumentClass.OPTION, "mini", EXPIRY,
                    new BigDecimal("100.00"), OptionType.CE, "NFO", "NFO-OPT", 65,
                    new BigDecimal("0.05"), "mini100ce", null, EXPIRY);
            Locale.setDefault(Locale.ROOT);
            var expected = CanonicalInstrumentIdGenerator.generate(a);
            String identity = SubscriptionTarget.stableIdentity("NFO", "mini100ce", "mini", EXPIRY,
                    new BigDecimal("100.0"), "CE", "NFO-OPT");
            Locale.setDefault(Locale.forLanguageTag("tr-TR"));
            load(validated(SECOND.replace("demo", "mini")));
            assertEquals("mini100ce", resolver.resolveBySymbol(" MINI100CE ").orElseThrow().tradingSymbol());
            assertEquals("mini", resolver.resolveOptionContract(" MINI ", EXPIRY, BigDecimal.valueOf(100),
                    OptionType.CE).orElseThrow().underlying());
            assertEquals(expected, CanonicalInstrumentIdGenerator.generate(a));
            assertEquals(identity, SubscriptionTarget.stableIdentity("NFO", "mini100ce", "mini",
                    EXPIRY, BigDecimal.valueOf(100), "CE", "NFO-OPT"));
        } finally {
            Locale.setDefault(previous);
        }
    }

    @Test
    void clearCannotCorruptExpiryDiscovery() {
        load(validated(FIRST));
        var version = resolver.getActiveMasterVersion();
        assertThrows(UnsupportedOperationException.class, () -> resolver.getAvailableExpiries("DEMO").clear());
        assertEquals(List.of(EXPIRY), resolver.getAvailableExpiries("DEMO"));
        assertEquals(1, resolver.getActiveOptionChain("DEMO", EXPIRY).size());
        assertEquals(version, resolver.getActiveMasterVersion());
    }

    @ParameterizedTest
    @ValueSource(strings = {"dates", "chain", "futures"})
    void returnedCollectionsAndNestedViewsAreImmutable(String kind) {
        load(parse(HEADER + FIRST + "\n" + FUTURE));
        switch (kind) {
            case "dates" -> immutable(resolver.getAvailableExpiries("demo"));
            case "chain" -> immutable(resolver.getActiveOptionChain("demo", EXPIRY));
            case "futures" -> immutable(resolver.getActiveFutures("demo"));
            default -> fail();
        }
    }

    private static <T> void immutable(List<T> values) {
        T first = values.getFirst();
        assertThrows(UnsupportedOperationException.class, values::clear);
        assertThrows(UnsupportedOperationException.class, () -> values.add(first));
        assertThrows(UnsupportedOperationException.class, () -> values.remove(0));
        assertThrows(UnsupportedOperationException.class, () -> values.set(0, first));
        var iterator = values.listIterator();
        iterator.next();
        assertThrows(UnsupportedOperationException.class, iterator::remove);
        assertThrows(UnsupportedOperationException.class, () -> iterator.set(first));
        assertThrows(UnsupportedOperationException.class, () -> values.subList(0, 1).clear());
        assertThrows(UnsupportedOperationException.class, () -> values.reversed().removeFirst());
        assertEquals(List.of(first), values);
    }

    @Test
    void preparedSnapshotOwnsListsAndOldReferencesStayStable() {
        var p = parse(HEADER + FIRST + "\n" + PUT + "\n" + FUTURE + "\n"
                + FIRST.replace("30001", "30005").replace("DEMO100CE", "EARLIER").replace("12-29", "11-24"));
        var instruments = new ArrayList<>(p.instruments());
        var contracts = new ArrayList<>(p.derivatives());
        var install = resolver.prepareReload(instruments, contracts);
        instruments.clear();
        contracts.clear();
        install.run();
        var dates = resolver.getAvailableExpiries(" demo ");
        var options = resolver.getActiveOptionChain("demo", EXPIRY);
        var futures = resolver.getActiveFutures("demo");
        assertEquals(List.of(LocalDate.of(2026, 11, 24), EXPIRY), dates);
        assertEquals(4, resolver.totalLoadedInstruments());
        assertEquals(2, options.size());
        for (var side : OptionType.values()) {
            assertEquals(side, resolver.resolveOptionContract("DEMO", EXPIRY, new BigDecimal("100.00"), side)
                    .orElseThrow().optionType());
        }
        assertEquals(1, futures.size());
        assertTrue(futures.getFirst().isFuture());
        load(parse(HEADER + FIRST.replace("DEMO", "OTHER")));
        assertTrue(resolver.getAvailableExpiries("demo").isEmpty());
        assertEquals(2, dates.size());
        assertEquals(2, options.size());
        assertEquals(1, futures.size());
        assertThrows(UnsupportedOperationException.class, dates::clear);
    }

    @Test
    void retainedInstallationCannotReplaceLaterGeneration() {
        var p = parse(HEADER + FIRST);
        var install = resolver.prepareReload(p.instruments(), p.derivatives());
        load(parse(HEADER + PUT));
        var current = resolver.getActiveMasterVersion();
        assertThrows(IllegalStateException.class, install::run);
        assertEquals(current, resolver.getActiveMasterVersion());
        assertEquals("DEMO100PE", resolver.resolveByToken(30003).orElseThrow().tradingSymbol());
    }

    @Test
    void failedPreparationDoesNotChangeInstalledSnapshot() {
        var good = parse(HEADER + FIRST);
        load(good);
        var broken = parse(HEADER + FIRST + "\n" + FIRST);
        assertThrows(IllegalArgumentException.class, () ->
                resolver.prepareReload(broken.instruments(), broken.derivatives()));
        assertEquals(good.instruments().getFirst().versionId(), resolver.getActiveMasterVersion());
        assertEquals(List.of(EXPIRY), resolver.getAvailableExpiries("demo"));
    }

    @Test
    void coordinatedReadersSeeOneCompleteVersionInProtectedQueries() throws Exception {
        var a = parse(HEADER + FIRST);
        var b = parse(HEADER + FIRST.replace("12-29", "11-24").replace("DEMO100CE", "OTHERCE"));
        load(a);
        var barrier = new CyclicBarrier(4);
        try (var executor = Executors.newFixedThreadPool(4)) {
            var tasks = new ArrayList<java.util.concurrent.Future<?>>();
            for (int worker = 0; worker < 4; worker++) {
                boolean writer = worker == 0;
                tasks.add(executor.submit(() -> {
                    for (int i = 0; i < 64; i++) {
                        barrier.await(10, TimeUnit.SECONDS);
                        if (writer) load(i % 2 == 0 ? b : a);
                        else resolver.withCurrentInstrument(30001, current -> {
                            var token = current.orElseThrow();
                            var dates = resolver.getAvailableExpiries("demo");
                            assertEquals(1, dates.size());
                            var chain = resolver.getActiveOptionChain("DEMO", dates.getFirst());
                            assertEquals(1, chain.size());
                            DerivativeContract option = chain.getFirst();
                            assertEquals(token.versionId(), resolver.getActiveMasterVersion());
                            assertEquals(token.versionId(), option.versionId());
                            assertEquals(token.tradingSymbol(), option.tradingSymbol());
                            assertEquals(option, resolver.resolveOptionContract("demo", dates.getFirst(),
                                    BigDecimal.valueOf(100), OptionType.CE).orElseThrow());
                            return null;
                        });
                        barrier.await(10, TimeUnit.SECONDS);
                    }
                    return null;
                }));
            }
            for (var task : tasks) task.get(40, TimeUnit.SECONDS);
        }
        assertEquals(a.instruments().getFirst().versionId(), resolver.getActiveMasterVersion());
    }
}
