package com.marketdata.instrument.resolver;

import com.marketdata.instrument.model.DerivativeContract;
import com.marketdata.instrument.model.Instrument;
import com.marketdata.instrument.model.OptionType;
import com.marketdata.instrument.model.MasterIdentity;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.stereotype.Component;

import java.math.BigDecimal;
import java.time.LocalDate;
import java.util.*;
import java.util.concurrent.atomic.AtomicReference;
import java.util.concurrent.locks.ReentrantReadWriteLock;
import java.util.function.Function;

@Component
public class InMemoryInstrumentResolver implements InstrumentResolver {

    private static final Logger log = LoggerFactory.getLogger(InMemoryInstrumentResolver.class);

    private record Chain(String underlying, LocalDate expiry) {}

    private record ResolverLookupState(
            UUID version,
            Map<Long, Instrument> tokenMap,
            Map<String, Instrument> symbolMap,
            Map<MasterIdentity.Contract, DerivativeContract> exactOptionMap,
            Map<Chain, List<DerivativeContract>> optionChains,
            Map<String, List<DerivativeContract>> futures,
            Map<String, List<LocalDate>> expiriesMap
    ) {}

    private final AtomicReference<ResolverLookupState> activeState = new AtomicReference<>(
            new ResolverLookupState(null, Map.of(), Map.of(), Map.of(), Map.of(), Map.of(), Map.of())
    );
    private final ReentrantReadWriteLock snapshotLock = new ReentrantReadWriteLock(true);

    @Override
    public Optional<Instrument> resolveByToken(long instrumentToken) {
        return Optional.ofNullable(activeState.get().tokenMap().get(instrumentToken));
    }

    @Override
    public <T> T withCurrentInstrument(long instrumentToken, Function<Optional<Instrument>, T> action) {
        snapshotLock.readLock().lock();
        try {
            return action.apply(resolveByToken(instrumentToken));
        } finally {
            snapshotLock.readLock().unlock();
        }
    }

    @Override
    public Optional<Instrument> resolveBySymbol(String tradingSymbol) {
        if (tradingSymbol == null) return Optional.empty();
        return Optional.ofNullable(activeState.get().symbolMap().get(MasterIdentity.text(tradingSymbol)));
    }

    @Override
    public Optional<DerivativeContract> resolveOptionContract(
            String underlying,
            LocalDate expiry,
            BigDecimal strike,
            OptionType optionType
    ) {
        if (underlying == null || expiry == null || strike == null || optionType == null) {
            return Optional.empty();
        }
        var key = new MasterIdentity.Contract(underlying, expiry, strike, optionType);
        return Optional.ofNullable(activeState.get().exactOptionMap().get(key));
    }

    @Override
    public Optional<DerivativeContract> resolveNearestFuture(String underlying, LocalDate targetExpiry) {
        if (targetExpiry == null) return Optional.empty();
        List<DerivativeContract> list = getActiveFutures(underlying);
        var nearest = list.stream()
                .filter(c -> !c.expiryDate().isBefore(targetExpiry))
                .min(Comparator.comparing(DerivativeContract::expiryDate));
        return nearest.filter(match -> list.stream().noneMatch(other ->
                other.instrumentToken() != match.instrumentToken() && other.expiryDate().equals(match.expiryDate())));
    }

    @Override
    public List<DerivativeContract> getActiveOptionChain(String underlying, LocalDate expiry) {
        var key = new Chain(MasterIdentity.text(underlying), expiry);
        return activeState.get().optionChains().getOrDefault(key, List.of());
    }

    @Override
    public List<DerivativeContract> getActiveFutures(String underlying) {
        return activeState.get().futures().getOrDefault(MasterIdentity.text(underlying), List.of());
    }

    @Override
    public List<LocalDate> getAvailableExpiries(String underlying) {
        return activeState.get().expiriesMap().getOrDefault(MasterIdentity.text(underlying), List.of());
    }

    @Override
    public UUID getActiveMasterVersion() {
        return activeState.get().version();
    }

    @Override
    public synchronized void reloadCache(List<Instrument> instruments, List<DerivativeContract> derivatives) {
        prepareReload(instruments, derivatives).run();
    }

    @Override
    public Runnable prepareReload(List<Instrument> instruments, List<DerivativeContract> derivatives) {
        log.info("Hot-reloading in-memory Instrument Resolver cache (Instruments: {}, Derivatives: {})...",
                instruments.size(), derivatives.size());

        var expected = activeState.get();
        UUID version = !instruments.isEmpty() ? instruments.getFirst().versionId()
                : derivatives.isEmpty() ? null : derivatives.getFirst().versionId();
        var tokens = HashMap.<Long, Instrument>newHashMap(instruments.size());
        var symbols = HashMap.<String, Instrument>newHashMap(instruments.size());
        var options = HashMap.<MasterIdentity.Contract, DerivativeContract>newHashMap(derivatives.size());
        Map<Chain, List<DerivativeContract>> chains = new HashMap<>();
        Map<String, List<DerivativeContract>> futures = new HashMap<>();
        Map<String, Set<LocalDate>> dates = new HashMap<>();
        var listings = new HashSet<MasterIdentity.Listing>();
        var contracts = new HashSet<MasterIdentity.VenueContract>();
        var contractTokens = new HashSet<Long>();
        var ambiguousSymbols = new HashSet<String>();
        var ambiguousOptions = new HashSet<MasterIdentity.Contract>();

        for (Instrument inst : instruments) {
            var listing = new MasterIdentity.Listing(inst);
            if (!inst.versionId().equals(version) || !listings.add(listing)
                    || tokens.putIfAbsent(inst.instrumentToken(), inst) != null) {
                throw new IllegalArgumentException("Duplicate or foreign instrument in resolver snapshot");
            }
            if (symbols.putIfAbsent(listing.symbol(), inst) != null) ambiguousSymbols.add(listing.symbol());
        }

        for (DerivativeContract deriv : derivatives) {
            var venueContract = new MasterIdentity.VenueContract(deriv);
            if (!deriv.versionId().equals(version) || !contracts.add(venueContract)
                    || !contractTokens.add(deriv.instrumentToken())) {
                throw new IllegalArgumentException("Duplicate or foreign contract in resolver snapshot");
            }
            var key = venueContract.key();
            String underlying = key.underlying();
            dates.computeIfAbsent(underlying, k -> new TreeSet<>()).add(key.expiry());
            if (deriv.isOption()) {
                if (options.putIfAbsent(key, deriv) != null) ambiguousOptions.add(key);
                chains.computeIfAbsent(new Chain(underlying, key.expiry()), k -> new ArrayList<>()).add(deriv);
            } else {
                futures.computeIfAbsent(underlying, k -> new ArrayList<>()).add(deriv);
            }
        }

        // Retain every venue in lists and token lookups. Unqualified scalar lookups must abstain.
        ambiguousSymbols.forEach(symbols::remove);
        ambiguousOptions.forEach(options::remove);
        Map<String, List<LocalDate>> expiries = new HashMap<>();
        dates.forEach((k, v) -> expiries.put(k, List.copyOf(v)));
        chains.replaceAll((k, v) -> List.copyOf(v));
        futures.replaceAll((k, v) -> List.copyOf(v));

        // All builders are method-local. No mutable collection escapes the prepared snapshot.
        var prepared = new ResolverLookupState(version, Collections.unmodifiableMap(tokens),
                Collections.unmodifiableMap(symbols), Collections.unmodifiableMap(options),
                Collections.unmodifiableMap(chains), Collections.unmodifiableMap(futures),
                Collections.unmodifiableMap(expiries));
        return () -> {
            snapshotLock.writeLock().lock();
            try {
                if (!activeState.compareAndSet(expected, prepared)) {
                    throw new IllegalStateException("Stale or already installed resolver snapshot");
                }
            } finally {
                snapshotLock.writeLock().unlock();
            }
        };
    }

    @Override
    public int totalLoadedInstruments() {
        return activeState.get().tokenMap().size();
    }
}
