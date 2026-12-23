package com.marketdata.instrument.canonical;

import jakarta.annotation.PostConstruct;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.stereotype.Component;
import org.springframework.transaction.event.TransactionPhase;
import org.springframework.transaction.event.TransactionalEventListener;

import java.time.Instant;
import java.util.Locale;
import java.util.Optional;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.atomic.AtomicLong;

/**
 * Managed Kite lookups consult durable activation evidence. The legacy event
 * cache remains applicable to other providers. An unresolved identity keeps
 * raw custody and cannot qualify a canonical observation.
 */
@Component
public class CanonicalInstrumentIdResolver {

    private static final Logger log = LoggerFactory.getLogger(CanonicalInstrumentIdResolver.class);

    @org.springframework.beans.factory.annotation.Autowired
    private com.marketdata.instrument.kite.KiteMappingAuthority authority;
    private final CanonicalInstrumentMappingService mappingService;

    public static Optional<String> captured(CanonicalInstrumentIdResolver resolver, ProviderName provider,
                                            com.marketdata.common.models.NormalizedTick tick) {
        if (resolver.authority==null || provider!=ProviderName.KITE)
            return resolver.resolve(provider,tick.instrumentToken());
        var wire=tick.wireObservation();
        if (wire==null || wire.delivery()==null || !provider.name().equals(wire.delivery().provider()))
            return Optional.empty();
        return qualified(()->resolver.authority.historical(tick.instrumentToken(),wire.masterVersion(),
                tick.systemIngressTimestamp(),Instant.now()).map(b->b.canonical().toString()));
    }

    public static Optional<String> interval(CanonicalInstrumentIdResolver resolver, ProviderName provider,
                                            long token,Instant start,Instant end) {
        if (resolver.authority==null || provider!=ProviderName.KITE) return resolver.resolve(provider,token);
        return qualified(()->resolver.authority.interval(token,start,end));
    }

    private static Optional<String> qualified(java.util.function.Supplier<Optional<String>> lookup) {
        try {
            return lookup.get();
        } catch (org.springframework.dao.DataAccessException offline) {
            log.warn("Kite canonical identity unavailable ({})",offline.getClass().getSimpleName());
            return Optional.empty();
        }
    }
    private final ConcurrentHashMap<String, String> cache = new ConcurrentHashMap<>();
    private final AtomicLong loadedSnapshotVersion = new AtomicLong(-1);

    public CanonicalInstrumentIdResolver(CanonicalInstrumentMappingService mappingService) {
        this.mappingService = mappingService;
    }

    @PostConstruct
    void loadInitialSnapshot() {
        try {
            MappingSnapshot snapshot = mappingService.buildFullSnapshot();
            for (MappingSnapshotEntry entry : snapshot.entries()) {
                applyEntry(entry.provider(), entry.providerInstrumentId(), entry.canonicalInstrumentId(), entry.status());
            }
            loadedSnapshotVersion.set(snapshot.version());
            log.info("canonical-id-resolver: loaded initial snapshot version={} with {} resolvable entries",
                    snapshot.version(), cache.size());
        } catch (Exception e) {
            // Never fail service startup because the mapping store is unreachable -- the
            // resolver simply stays empty (every lookup misses, publishers fall back to
            // token-based partitioning + a logged/metered warning) until a later
            // MappingChangedEvent or restart succeeds.
            log.error("canonical-id-resolver: failed to load initial mapping snapshot -- "
                    + "resolver will serve no mappings until a MappingChangedEvent arrives or the service restarts", e);
        }
    }

    /**
     * C1/C2 fix: {@code registerMapping()} is now wrapped in a single database
     * transaction (see {@code CanonicalInstrumentMappingServiceImpl}). Reacting to
     * {@link MappingChangedEvent} before that transaction commits would let this
     * cache (and the Rust sidecar sync, via the sibling listener in
     * {@code RustMappingSyncService}) observe a mapping that a subsequent step in
     * the same transaction could still roll back. {@code AFTER_COMMIT} defers the
     * cache update until the mutation is durable; {@code fallbackExecution = true}
     * preserves the previous synchronous behavior for any caller with no active
     * Spring transaction (e.g. direct unit-test invocation).
     */
    @TransactionalEventListener(phase = TransactionPhase.AFTER_COMMIT, fallbackExecution = true)
    public void onMappingChanged(MappingChangedEvent event) {
        ProviderInstrumentMapping mapping = event.result().mapping();
        MappingEntryStatus status = mapping.isResolvableAt(Instant.now())
                ? MappingEntryStatus.ACTIVE
                : MappingEntryStatus.REVOKED;
        String canonicalId = mapping.canonicalInstrumentId() == null ? null : mapping.canonicalInstrumentId().toString();
        applyEntry(mapping.provider(), mapping.providerInstrumentId(), canonicalId, status);
    }

    /** Resolves the canonical instrument id for a numeric provider token, or empty on a cache miss. */
    public Optional<String> resolve(ProviderName provider, long providerInstrumentToken) {
        return resolve(provider, String.valueOf(providerInstrumentToken));
    }

    public Optional<String> resolve(ProviderName provider, String providerInstrumentId) {
        if (authority!=null && provider==ProviderName.KITE) {
            try {
                long token=Long.parseLong(providerInstrumentId);
                if (!Long.toString(token).equals(providerInstrumentId)) return Optional.empty();
                return qualified(()->authority.live(token,false).map(b->b.canonical().toString()));
            } catch (NumberFormatException invalid) {
                return Optional.empty();
            }
        }
        return Optional.ofNullable(cache.get(key(provider, providerInstrumentId)));
    }

    /** Number of currently-resolvable entries held in the cache (test/diagnostic use). */
    public int size() {
        return cache.size() + (authority==null ? 0 : authority.current().filter(a->a.ready()).map(a->a.entries()).orElse(0));
    }

    private void applyEntry(ProviderName provider, String providerInstrumentId, String canonicalInstrumentId, MappingEntryStatus status) {
        if (authority!=null && provider==ProviderName.KITE) return;
        String k = key(provider, providerInstrumentId);
        if (status == MappingEntryStatus.ACTIVE && canonicalInstrumentId != null) {
            cache.put(k, canonicalInstrumentId);
        } else {
            cache.remove(k);
        }
    }

    private static String key(ProviderName provider, String providerInstrumentId) {
        return provider.name().toLowerCase(Locale.ROOT) + ':' + providerInstrumentId;
    }
}
