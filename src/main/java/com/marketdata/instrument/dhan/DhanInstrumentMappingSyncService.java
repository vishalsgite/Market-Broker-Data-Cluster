package com.marketdata.instrument.dhan;

import com.marketdata.config.application.ApplicationProperties;
import com.marketdata.instrument.canonical.CanonicalInstrumentMappingService;
import com.marketdata.instrument.canonical.MappingRegistrationRequest;
import com.marketdata.instrument.canonical.MappingRegistrationResult;
import com.marketdata.instrument.canonical.MappingSource;
import com.marketdata.instrument.canonical.ProviderName;
import com.marketdata.instrument.canonical.ValidationStatus;
import com.marketdata.instrument.provider.DhanInstrumentProvider;
import com.marketdata.instrument.provider.InstrumentProvider;
import com.marketdata.instrument.snapshot.InstrumentMasterSnapshotRecorder;
import com.marketdata.instrument.snapshot.NoOpInstrumentMasterSnapshotRecorder;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.beans.factory.annotation.Qualifier;
import org.springframework.boot.context.event.ApplicationReadyEvent;
import org.springframework.context.event.EventListener;
import org.springframework.stereotype.Component;

import java.io.IOException;
import java.io.InputStream;
import java.io.UncheckedIOException;
import java.net.http.HttpClient;
import java.util.concurrent.atomic.AtomicInteger;

/**
 * Registers every live-feed-addressable instrument in Dhan's scrip master with the canonical
 * mapping service as {@code (ProviderName.DHAN, compositeToken)}, where the composite token is
 * {@code (ExchangeSegment code << 32) | SecurityId} - identical to the instrument token emitted
 * by the Rust {@code dhan-decoder} crate, so decoded ticks resolve through the same mapping.
 *
 * <p>No instrument identity is fabricated here: all canonical ids are derived by
 * {@link CanonicalInstrumentMappingService#registerMapping}. Structurally invalid rows are
 * persisted by that service as {@code INVALID} for audit and never resolve.</p>
 */
@Component
public class DhanInstrumentMappingSyncService {

    private static final Logger log = LoggerFactory.getLogger(DhanInstrumentMappingSyncService.class);

    public record SyncSummary(int rows, int registered, int invalid, int failed,
                              int skippedUnsupported, int skippedMalformed) {
    }

    private final CanonicalInstrumentMappingService mappingService;
    private final ApplicationProperties properties;
    private final InstrumentProvider instrumentProvider;
    private final InstrumentMasterSnapshotRecorder snapshotRecorder;

    // Same startup-crash fix as DhanWebSocketConnectionManager: two constructors with
    // neither annotated causes Spring to fall back to no-arg instantiation. Mirrors the
    // sibling AngelOneInstrumentMappingSyncService, which already has this annotation.
    @org.springframework.beans.factory.annotation.Autowired
    public DhanInstrumentMappingSyncService(CanonicalInstrumentMappingService mappingService,
                                            ApplicationProperties properties,
                                            @Qualifier("wsHttpClient") HttpClient httpClient,
                                            InstrumentMasterSnapshotRecorder snapshotRecorder) {
        this(mappingService, properties,
                new DhanInstrumentProvider(properties.provider().dhan().instrumentsUrl(), httpClient),
                snapshotRecorder);
    }

    DhanInstrumentMappingSyncService(CanonicalInstrumentMappingService mappingService,
                                     ApplicationProperties properties,
                                     InstrumentProvider instrumentProvider) {
        this(mappingService, properties, instrumentProvider, NoOpInstrumentMasterSnapshotRecorder.INSTANCE);
    }

    /**
     * Phase 4 Batch 4.1: overload adding provider instrument-master snapshot archival,
     * independent of canonical-mapping registration outcomes. The package-private 3-arg
     * constructor above is preserved unchanged (delegating to a no-op recorder) so existing
     * tests that call it directly are unaffected.
     */
    DhanInstrumentMappingSyncService(CanonicalInstrumentMappingService mappingService,
                                     ApplicationProperties properties,
                                     InstrumentProvider instrumentProvider,
                                     InstrumentMasterSnapshotRecorder snapshotRecorder) {
        this.mappingService = mappingService;
        this.properties = properties;
        this.instrumentProvider = instrumentProvider;
        this.snapshotRecorder = snapshotRecorder;
    }

    /** Syncs asynchronously after startup, only when the Dhan live feed is enabled. */
    @org.springframework.beans.factory.annotation.Value("${marketdata.provider.live-selection:KITE}")
    private String live = "KITE";
    @org.springframework.beans.factory.annotation.Value("${marketdata.hybrid.enabled:false}")
    private boolean hybrid;

    // The operational gateway installs exactly the master used to plan subscriptions.
    @org.springframework.beans.factory.annotation.Value("${marketdata.provider.historical-selection:kite}")
    private String historical = "kite";

    /** Opt-in snapshot capture for a historical-only role. No live mapping or subscription. */
    @org.springframework.scheduling.annotation.Scheduled(
            cron="${marketdata.provider.dhan.historical-master-cron:-}", zone="Asia/Kolkata")
    void archiveForCharts() {
        if (hybrid || !"DHAN".equalsIgnoreCase(historical) || "DHAN".equalsIgnoreCase(live)
                || !properties.historical().enabled() || !properties.provider().dhan().enabled()) return;
        downloadRoster();
    }

    public synchronized java.util.List<DhanScripMasterParser.Entry> downloadRoster() {
        return download().rows();
    }

    public record Download(java.util.UUID run, java.util.List<DhanScripMasterParser.Entry> rows) {}

    public synchronized Download download() {
        var rows = new java.util.ArrayList<DhanScripMasterParser.Entry>();
        var archive = beginSnapshotSafely(ProviderName.DHAN);
        try {
            var stats = DhanScripMasterParser.parse(instrumentProvider.downloadInstrumentsStream(), entry -> {
                rows.add(entry);
                recordSnapshotEntrySafely(archive,Long.toString(entry.key().compositeToken()),entry.attributes());
            });
            if (stats.skippedMalformed() != 0 || rows.isEmpty())
                throw new IllegalArgumentException("Invalid Dhan master entries");
            completeSnapshotSafely(archive,rows.size());
        } catch (RuntimeException failure) {
            try { archive.fail("Dhan acquisition incomplete"); }
            catch (RuntimeException ignored) { log.warn("Dhan snapshot unavailable"); }
            throw failure;
        }
        return new Download(archive.runId(), rows);
    }

    @EventListener(ApplicationReadyEvent.class)
    public void onApplicationReady() {
        if (hybrid || live.equalsIgnoreCase("DHAN") || !properties.provider().dhan().liveFeedEnabled()) {
            log.debug("Dhan live feed disabled; skipping Dhan scrip master mapping sync");
            return;
        }
        Thread.ofVirtual().name("dhan-scrip-master-sync").start(() -> {
            try {
                sync();
            } catch (RuntimeException e) {
                log.error("Dhan scrip master mapping sync failed", e);
            }
        });
    }

    /** Each enabled refresh obtains fresh input after the preceding local download finishes. */
    public synchronized SyncSummary sync() {
        try (InputStream in = instrumentProvider.downloadInstrumentsStream()) {
            return syncFrom(in);
        } catch (IOException e) {
            throw new UncheckedIOException("Failed closing Dhan scrip master stream", e);

        }
    }

    public synchronized SyncSummary syncFrom(InputStream scripMaster) {
        AtomicInteger registered = new AtomicInteger();
        AtomicInteger invalid = new AtomicInteger();
        AtomicInteger failed = new AtomicInteger();
        AtomicInteger snapshotted = new AtomicInteger();
        // Snapshot archival is strictly best-effort and secondary to canonical-mapping
        // registration: nothing here is allowed to influence the registration outcome or
        // abort parsing, even if the recorder implementation misbehaves.
        InstrumentMasterSnapshotRecorder.SnapshotRecordingSession snapshotSession =
                beginSnapshotSafely(ProviderName.DHAN);
        DhanScripMasterParser.Stats stats = DhanScripMasterParser.parse(scripMaster, entry -> {
            String providerInstrumentId = String.valueOf(entry.key().compositeToken());
            try {
                MappingRegistrationResult result = mappingService.registerMapping(new MappingRegistrationRequest(
                        ProviderName.DHAN,
                        providerInstrumentId,
                        entry.attributes(),
                        MappingSource.INSTRUMENT_MASTER_SYNC));
                if (result.mapping().validationStatus() == ValidationStatus.VALID) {
                    registered.incrementAndGet();
                } else {
                    invalid.incrementAndGet();
                }
            } catch (RuntimeException e) {
                if (failed.incrementAndGet() <= 10) {
                    log.warn("Failed registering Dhan mapping for {}: {}", entry.key(), e.getMessage());
                }
            }
            recordSnapshotEntrySafely(snapshotSession, providerInstrumentId, entry.attributes());
            snapshotted.incrementAndGet();
        });
        completeSnapshotSafely(snapshotSession, snapshotted.get()+stats.skippedMalformed());
        SyncSummary summary = new SyncSummary(stats.rows(), registered.get(), invalid.get(), failed.get(),
                stats.skippedUnsupported(), stats.skippedMalformed());
        log.info("Dhan scrip master mapping sync from {} complete: {}", instrumentProvider.getSourceUrl(), summary);
        return summary;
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
                                            String providerInstrumentId, com.marketdata.instrument.canonical.CanonicalInstrumentAttributes attributes) {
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
}
