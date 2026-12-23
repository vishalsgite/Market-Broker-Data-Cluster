package com.marketdata.instrument.kite;

import com.marketdata.instrument.canonical.CanonicalInstrumentAttributes;
import com.marketdata.instrument.canonical.CanonicalInstrumentMappingService;
import com.marketdata.instrument.canonical.InstrumentClass;
import com.marketdata.instrument.canonical.MappingRegistrationRequest;
import com.marketdata.instrument.canonical.MappingRegistrationResult;
import com.marketdata.instrument.canonical.MappingSource;
import com.marketdata.instrument.canonical.ProviderName;
import com.marketdata.instrument.canonical.ValidationStatus;
import com.marketdata.instrument.contractspec.ContractTradingStatus;
import com.marketdata.instrument.contractspec.InstrumentContractSpecHistoryRecorder;
import com.marketdata.instrument.contractspec.NoOpInstrumentContractSpecHistoryRecorder;
import com.marketdata.referencedata.indexcatalog.NoOpReferenceIndexCatalogSeeder;
import com.marketdata.referencedata.indexcatalog.ReferenceIndexCatalogSeeder;
import com.marketdata.instrument.model.DerivativeContract;
import com.marketdata.instrument.model.Instrument;
import com.marketdata.instrument.model.InstrumentType;
import com.marketdata.instrument.service.InstrumentMasterSyncedEvent;
import com.marketdata.instrument.snapshot.InstrumentMasterSnapshotRecorder;
import com.marketdata.instrument.snapshot.NoOpInstrumentMasterSnapshotRecorder;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.context.event.EventListener;
import org.springframework.stereotype.Component;

import java.time.Instant;
import java.util.HashSet;
import java.util.List;
import java.util.Set;
import java.util.concurrent.atomic.AtomicInteger;

/**
 * R7 remediation: registers every Kite-provided instrument and derivative contract
 * with the canonical mapping service as {@code (ProviderName.KITE, instrumentToken)},
 * mirroring {@code DhanInstrumentMappingSyncService} and
 * {@code AngelOneInstrumentMappingSyncService} -- both of which already existed, but had
 * no Kite equivalent (Pre-Phase-3 audit finding R7: "Canonical cross-broker instrument
 * mapping is incompletely wired for Kite, the platform's primary provider").
 *
 * <p>Triggered by {@link InstrumentMasterSyncedEvent}, published by
 * {@code InstrumentMasterServiceImpl} on cold-startup cache load, every successful daily
 * master sync, and explicit rollback -- i.e. exactly the occasions the legacy Kite
 * instrument-master module itself considers its active instrument set to have changed.
 *
 * <p>No instrument identity is fabricated here: all canonical ids are derived by
 * {@link CanonicalInstrumentMappingService#registerMapping}.
 * The installed authority selects the database activation on each wakeup.
 * Any invalid or failed registration makes the entire install ineligible.
 * The direct list adapter exists for standalone contexts without a master database.
 *
 * <p>A token present in both the {@code instruments} and {@code derivatives} lists (every
 * {@link DerivativeContract} row's underlying {@link Instrument} row is also carried in
 * {@code instruments} by {@code StreamingCsvInstrumentParser}) is registered exactly once,
 * using the richer derivative attributes -- registering it twice would needlessly create a
 * second mapping version superseding the first on every sync.
 */
@Component
public class KiteInstrumentMappingSyncService {

    private static final Logger log = LoggerFactory.getLogger(KiteInstrumentMappingSyncService.class);

    public record SyncSummary(int instruments, int derivatives, int registered, int invalid, int failed) {
    }

    private final CanonicalInstrumentMappingService mappingService;
    private final InstrumentMasterSnapshotRecorder snapshotRecorder;
    private final InstrumentContractSpecHistoryRecorder contractSpecRecorder;
    private final ReferenceIndexCatalogSeeder referenceIndexCatalogSeeder;

    public KiteInstrumentMappingSyncService(CanonicalInstrumentMappingService mappingService) {
        this(mappingService, NoOpInstrumentMasterSnapshotRecorder.INSTANCE);
    }

    /**
     * Phase 4 Batch 4.1: overload adding provider instrument-master snapshot archival,
     * independent of canonical-mapping registration outcomes. The single-arg constructor
     * above is preserved unchanged (delegating to a no-op recorder) so existing callers and
     * tests are unaffected.
     */
    public KiteInstrumentMappingSyncService(CanonicalInstrumentMappingService mappingService,
                                             InstrumentMasterSnapshotRecorder snapshotRecorder) {
        this(mappingService, snapshotRecorder, new NoOpInstrumentContractSpecHistoryRecorder());
    }

    /**
     * Batch 5 Task 2.8: overload adding effective-dated contract specification history
     * recording, hooked directly into {@link #registerOne} (not a separate event listener)
     * so it always runs after the canonical instrument id for this observation is already
     * known -- avoiding any race with the async virtual-thread sync this service itself
     * triggers from {@link #onInstrumentMasterSynced}. Both existing constructors above are
     * preserved unchanged (delegating to a no-op recorder) so no existing caller or test is
     * affected.
     */
    public KiteInstrumentMappingSyncService(CanonicalInstrumentMappingService mappingService,
                                             InstrumentMasterSnapshotRecorder snapshotRecorder,
                                             InstrumentContractSpecHistoryRecorder contractSpecRecorder) {
        this(mappingService, snapshotRecorder, contractSpecRecorder, NoOpReferenceIndexCatalogSeeder.INSTANCE);
    }

    /**
     * Batch 5 Task 2.6: overload adding reference-index catalog seeding for already-wired
     * benchmark/volatility index instruments (e.g. India VIX, NIFTY 50), hooked at the same
     * point as the contract-spec recorder above for the same race-avoidance reason. All
     * three existing constructors above are preserved unchanged (delegating to a no-op
     * seeder) so no existing caller or test is affected.
     */
    @org.springframework.beans.factory.annotation.Autowired
    public KiteInstrumentMappingSyncService(CanonicalInstrumentMappingService mappingService,
                                             InstrumentMasterSnapshotRecorder snapshotRecorder,
                                             InstrumentContractSpecHistoryRecorder contractSpecRecorder,
                                             ReferenceIndexCatalogSeeder referenceIndexCatalogSeeder) {
        this.mappingService = mappingService;
        this.snapshotRecorder = snapshotRecorder;
        this.contractSpecRecorder = contractSpecRecorder;
        this.referenceIndexCatalogSeeder = referenceIndexCatalogSeeder;
    }

    @org.springframework.beans.factory.annotation.Autowired(required=false)
    private KiteMappingAuthority authority;
    @org.springframework.beans.factory.annotation.Value("${marketdata.mapping.max-attempts:3}")
    private int maxAttempts=3;
    private boolean running;
    private InstrumentMasterSyncedEvent pending;

    @jakarta.annotation.PostConstruct
    void validate() {
        if (maxAttempts<1) throw new IllegalArgumentException("Positive mapping attempt budget required");
    }

    @EventListener
    public synchronized void onInstrumentMasterSynced(InstrumentMasterSyncedEvent event) {
        // The managed worker uses only the latest durable activation, never the
        // callback's order or UUID. Keep one wake-up, including during shutdown races.
        pending=event;
        if (running) return;
        running=true;
        try {
            Thread.ofVirtual().name("kite-instrument-mapping-sync").start(this::drain);
        } catch (RuntimeException | Error failure) {
            running=false;
            throw failure;
        }
    }

    public synchronized boolean busy() { return running; }

    private void drain() {
        for (;;) {
            InstrumentMasterSyncedEvent request;
            synchronized (this) {
                request=pending;
                if (request==null) {
                    running=false;
                    return;
                }
                pending=null;
            }
            try {
                sync(request.instruments(),request.derivatives());
            } catch (RuntimeException failure) {
                log.warn("Kite roster installation withheld ({})", failure.getClass().getSimpleName());
            }
        }
    }

    @org.springframework.scheduling.annotation.Scheduled(fixedDelayString="${marketdata.mapping.reconcile-ms:30000}")
    public void reconcilePending() {
        if (authority==null || busy()) return;
        authority.current().filter(a->!a.ready() && a.failures()<maxAttempts).ifPresent(a->
                onInstrumentMasterSynced(new InstrumentMasterSyncedEvent(a.master(),List.of(),List.of())));
    }

    public SyncSummary sync(List<Instrument> instruments, List<DerivativeContract> derivatives) {
        if (authority!=null) return authority.reconcile(this);
        return syncFrom(instruments,derivatives);
    }

    SyncSummary syncFrom(List<Instrument> instruments, List<DerivativeContract> derivatives) {
        return registerRoster(instruments,derivatives).summary();
    }

    record Batch(SyncSummary summary, java.util.UUID run) {}
    Batch registerRoster(List<Instrument> instruments, List<DerivativeContract> derivatives) {
        AtomicInteger registered = new AtomicInteger();
        AtomicInteger invalid = new AtomicInteger();
        AtomicInteger failed = new AtomicInteger();
        AtomicInteger snapshotted = new AtomicInteger();

        // Snapshot archival is strictly best-effort and secondary to canonical-mapping
        // registration: nothing in this block is allowed to influence the registration
        // outcome or abort the loop below, even if the recorder implementation misbehaves.
        InstrumentMasterSnapshotRecorder.SnapshotRecordingSession snapshotSession =
                beginSnapshotSafely(ProviderName.KITE);

        // One observation instant for the whole sync run: every contract-spec-history row
        // produced by this run shares the same effective_from, so a run is attributable as a
        // single logical observation rather than many micro-versions with distinct timestamps.
        Instant observedAt = Instant.now();

        Set<Long> derivativeTokens = new HashSet<>();
        for (DerivativeContract contract : derivatives) {
            derivativeTokens.add(contract.instrumentToken());
            String providerInstrumentId = String.valueOf(contract.instrumentToken());
            CanonicalInstrumentAttributes attributes = toAttributes(contract);
            registerOne(providerInstrumentId, attributes, registered, invalid, failed, observedAt);
            recordSnapshotEntrySafely(snapshotSession, providerInstrumentId, attributes);
            snapshotted.incrementAndGet();
        }
        for (Instrument instrument : instruments) {
            if (derivativeTokens.contains(instrument.instrumentToken())) {
                continue;
            }
            String providerInstrumentId = String.valueOf(instrument.instrumentToken());
            CanonicalInstrumentAttributes attributes = toAttributes(instrument);
            registerOne(providerInstrumentId, attributes, registered, invalid, failed, observedAt);
            recordSnapshotEntrySafely(snapshotSession, providerInstrumentId, attributes);
            snapshotted.incrementAndGet();
        }
        completeSnapshotSafely(snapshotSession, snapshotted.get());

        SyncSummary summary = new SyncSummary(instruments.size(), derivatives.size(), registered.get(), invalid.get(), failed.get());
        log.info("Kite instrument mapping sync complete: {}", summary);
        return new Batch(summary,snapshotSession.runId());
    }

    private InstrumentMasterSnapshotRecorder.SnapshotRecordingSession beginSnapshotSafely(ProviderName provider) {
        try {
            return snapshotRecorder.beginSnapshot(provider);
        } catch (RuntimeException e) {
            log.warn("Instrument master snapshot recorder failed to start a run for {}; continuing without snapshot archival", provider, e);
            return NoOpInstrumentMasterSnapshotRecorder.INSTANCE.beginSnapshot(provider);
        }
    }

    private void recordSnapshotEntrySafely(InstrumentMasterSnapshotRecorder.SnapshotRecordingSession session,
                                            String providerInstrumentId, CanonicalInstrumentAttributes attributes) {
        try {
            session.record(providerInstrumentId, attributes);
        } catch (RuntimeException e) {
            log.warn("Instrument master snapshot recorder failed to record entry {}", providerInstrumentId, e);
        }
    }

    private void completeSnapshotSafely(InstrumentMasterSnapshotRecorder.SnapshotRecordingSession session, int totalParsed) {
        try {
            session.complete(totalParsed);
        } catch (RuntimeException e) {
            log.warn("Instrument master snapshot recorder failed to finalize run", e);
        }
    }

    private void registerOne(String providerInstrumentId, CanonicalInstrumentAttributes attributes,
                              AtomicInteger registered, AtomicInteger invalid, AtomicInteger failed, Instant observedAt) {
        try {
            MappingRegistrationResult result = mappingService.registerMapping(new MappingRegistrationRequest(
                    ProviderName.KITE, providerInstrumentId, attributes, MappingSource.INSTRUMENT_MASTER_SYNC));
            if (result.mapping().validationStatus() == ValidationStatus.VALID) {
                registered.incrementAndGet();
                if (result.canonicalInstrument() != null) {
                    // Defensive guard: a real registerMapping() call always returns a
                    // non-null canonicalInstrument alongside a VALID mapping, but this keeps
                    // a successful registration from ever being miscounted as "failed" if
                    // that contract is ever violated (e.g. by a future caller/mocked result).
                    recordContractSpecSafely(result, providerInstrumentId, attributes, observedAt);
                    seedReferenceIndexSafely(result, attributes);
                }
            } else {
                invalid.incrementAndGet();
            }
        } catch (RuntimeException e) {
            if (failed.incrementAndGet() <= 10) {
                log.warn("Failed registering Kite mapping for token {}: {}", providerInstrumentId, e.getMessage());
            }
        }
    }

    /**
     * Contract-spec history is recorded only for validly-registered mappings, since an
     * invalid/quarantined mapping has no resolvable canonical instrument id to key history
     * against. Recording itself is delegated to {@link #contractSpecRecorder}, which is
     * responsible for never propagating a recording failure back into this hot sync loop.
     */
    private void recordContractSpecSafely(MappingRegistrationResult result, String providerInstrumentId,
                                           CanonicalInstrumentAttributes attributes, Instant observedAt) {
        contractSpecRecorder.recordObservation(
                result.canonicalInstrument().canonicalInstrumentId(),
                ProviderName.KITE,
                providerInstrumentId,
                attributes.lotSize(),
                attributes.tickSize(),
                ContractTradingStatus.ACTIVE,
                "INR",
                observedAt,
                "KITE_INSTRUMENT_MASTER_SYNC");
    }

    /**
     * Only an INDEX-class instrument can ever be a reference index; the seeder itself
     * further filters against the configured benchmark universe, so a non-benchmark index
     * (if one is ever registered) is correctly left untagged.
     */
    private void seedReferenceIndexSafely(MappingRegistrationResult result, CanonicalInstrumentAttributes attributes) {
        if (attributes.instrumentClass() != InstrumentClass.INDEX) {
            return;
        }
        referenceIndexCatalogSeeder.seedIfBenchmark(
                result.canonicalInstrument().canonicalInstrumentId(), attributes.tradingSymbol());
    }

    private static CanonicalInstrumentAttributes toAttributes(Instrument instrument) {
        InstrumentClass instrumentClass = instrument.instrumentType() == InstrumentType.INDEX
                ? InstrumentClass.INDEX
                : InstrumentClass.EQUITY;
        String underlying = instrument.name().isBlank() ? instrument.tradingSymbol() : instrument.name();
        return new CanonicalInstrumentAttributes(
                instrumentClass,
                underlying,
                null,
                null,
                null,
                instrument.exchange(),
                instrument.segment(),
                instrument.lotSize(),
                instrument.tickSize(),
                instrument.tradingSymbol(),
                null,
                null
        );
    }

    private static CanonicalInstrumentAttributes toAttributes(DerivativeContract contract) {
        InstrumentClass instrumentClass = contract.isOption() ? InstrumentClass.OPTION : InstrumentClass.FUTURE;
        String segment = deriveSegment(contract.exchange(), contract.isOption());
        return new CanonicalInstrumentAttributes(
                instrumentClass,
                contract.underlying(),
                contract.expiryDate(),
                contract.strikePrice(),
                contract.optionType(),
                contract.exchange(),
                segment,
                contract.lotSize(),
                contract.tickSize(),
                contract.tradingSymbol(),
                null,
                contract.expiryDate()
        );
    }

    /**
     * {@link DerivativeContract} does not retain the original CSV segment column (e.g.
     * {@code NFO-OPT}/{@code NFO-FUT}), only {@code exchange} and {@code contractType} --
     * so the exchange-prefixed segment is reconstructed the same way
     * {@link Instrument#validateMasterSegment()} recognizes it on the way in.
     */
    private static String deriveSegment(String exchange, boolean isOption) {
        String suffix = isOption ? "-OPT" : "-FUT";
        if (exchange == null || exchange.isBlank()) {
            return "UNKNOWN" + suffix;
        }
        return exchange.trim().toUpperCase(java.util.Locale.ROOT) + suffix;
    }
}
