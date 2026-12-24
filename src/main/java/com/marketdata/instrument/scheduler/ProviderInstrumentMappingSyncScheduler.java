package com.marketdata.instrument.scheduler;

import com.marketdata.config.application.ApplicationProperties;
import com.marketdata.instrument.angelone.AngelOneInstrumentMappingSyncService;
import com.marketdata.instrument.dhan.DhanInstrumentMappingSyncService;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.scheduling.annotation.Scheduled;
import org.springframework.stereotype.Component;

/**
 * Capability B/C (forward-looking instrument master archival) daily re-sync for Dhan and Angel
 * One. {@link DhanInstrumentMappingSyncService} and {@link AngelOneInstrumentMappingSyncService}
 * previously only ran once per process lifetime, on {@code ApplicationReadyEvent} -- unlike Kite,
 * which already has a daily cron re-sync via {@link InstrumentMasterScheduler}. Since the
 * canonical mapping layer (V11) never deletes a {@code provider_instrument_mappings}/
 * {@code canonical_instruments} row once registered (only supersedes on remap -- see
 * {@code CanonicalInstrumentMappingServiceImpl.registerMapping}), every contract observed by a
 * sync run is permanently retained even after it later drops out of a provider's scrip master
 * (e.g. on expiry). A startup-only sync therefore misses any contract that first appears (e.g. a
 * newly-listed weekly option) after the process has already started and expires again before the
 * next restart -- it would never be captured at all. This closes that forward-looking capture gap
 * without introducing new provider functionality: it simply re-invokes each provider's existing,
 * already-tested {@code sync()} method on the same daily cadence as Kite's.
 */
@Component
public class ProviderInstrumentMappingSyncScheduler {

    private static final Logger log = LoggerFactory.getLogger(ProviderInstrumentMappingSyncScheduler.class);

    @org.springframework.beans.factory.annotation.Value("${marketdata.provider.live-selection:KITE}")
    private String live = "KITE";
    @org.springframework.beans.factory.annotation.Value("${marketdata.hybrid.enabled:false}")
    private boolean hybrid;
    private final ApplicationProperties properties;
    private final DhanInstrumentMappingSyncService dhanSyncService;
    private final AngelOneInstrumentMappingSyncService angelOneSyncService;

    public ProviderInstrumentMappingSyncScheduler(
            ApplicationProperties properties,
            DhanInstrumentMappingSyncService dhanSyncService,
            AngelOneInstrumentMappingSyncService angelOneSyncService
    ) {
        this.properties = properties;
        this.dhanSyncService = dhanSyncService;
        this.angelOneSyncService = angelOneSyncService;
    }

    /** Staggered 5 minutes after Kite's 08:00 IST sync to avoid contending for the same downstream DB/network resources. */
    @Scheduled(cron = "0 5 8 * * MON-FRI", zone = "Asia/Kolkata")
    public void scheduleDailyDhanMappingSync() {
        if (hybrid || live.equalsIgnoreCase("DHAN") || !properties.provider().dhan().liveFeedEnabled()) {
            log.debug("Dhan live feed disabled; skipping daily Dhan instrument mapping re-sync");
            return;
        }
        Thread.ofVirtual().name("dhan-scrip-master-daily-resync").start(() -> {
            try {
                dhanSyncService.sync();
            } catch (RuntimeException e) {
                log.error("Daily Dhan scrip master mapping re-sync failed", e);
            }
        });
    }

    @Scheduled(cron = "0 10 8 * * MON-FRI", zone = "Asia/Kolkata")
    public void scheduleDailyAngelOneMappingSync() {
        if (!properties.provider().angelOne().liveFeedEnabled()) {
            log.debug("Angel One live feed disabled; skipping daily Angel One instrument mapping re-sync");
            return;
        }
        Thread.ofVirtual().name("angel-one-scrip-master-daily-resync").start(() -> {
            try {
                angelOneSyncService.sync();
            } catch (RuntimeException e) {
                log.error("Daily Angel One instrument mapping re-sync failed", e);
            }
        });
    }
}
