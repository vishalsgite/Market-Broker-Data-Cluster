package com.marketdata.persistence.archive;

import com.marketdata.calendar.model.MarketSegment;
import com.marketdata.calendar.model.TradingSessionWindow;
import com.marketdata.calendar.service.TradingCalendarService;
import com.marketdata.common.constants.MarketTimeConstants;
import com.marketdata.persistence.entity.ArchiveManifestEntity;
import com.marketdata.persistence.entity.ArchiveStatus;
import com.marketdata.persistence.repository.ArchiveManifestRepository;
import com.marketdata.persistence.repository.HypertableMaintenanceRepository;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.scheduling.annotation.Scheduled;
import org.springframework.stereotype.Component;

import java.time.Instant;
import java.time.LocalDate;
import java.time.LocalTime;
import java.util.List;
import java.util.Optional;

@Component
public class HypertableLifecycleScheduler {

    private static final Logger log = LoggerFactory.getLogger(HypertableLifecycleScheduler.class);
    private static final String TARGET_TABLE = "market_ticks";
    private static final int MAX_PROMOTION_ATTEMPTS = 5;
    private static final int STALE_IN_PROGRESS_MINUTES = 10;
    private static final int FAILED_PROMOTION_BACKOFF_MINUTES = 30;

    private final ColdStorageArchiver coldStorageArchiver;
    private final HypertableMaintenanceRepository maintenanceRepository;
    private final ArchiveManifestRepository manifestRepository;
    private final Optional<RemoteArchivePromoter> remoteArchivePromoter;
    private final TradingCalendarService tradingCalendarService;
    private final boolean remoteRetentionDropEnabled;

    public HypertableLifecycleScheduler(
            ColdStorageArchiver coldStorageArchiver,
            HypertableMaintenanceRepository maintenanceRepository,
            ArchiveManifestRepository manifestRepository,
            Optional<RemoteArchivePromoter> remoteArchivePromoter,
            TradingCalendarService tradingCalendarService,
            @Value("${marketdata.archive.enable-chunk-drop:false}") boolean remoteRetentionDropEnabled
    ) {
        this.coldStorageArchiver = coldStorageArchiver;
        this.maintenanceRepository = maintenanceRepository;
        this.manifestRepository = manifestRepository;
        this.remoteArchivePromoter = remoteArchivePromoter;
        this.tradingCalendarService = tradingCalendarService;
        this.remoteRetentionDropEnabled = remoteRetentionDropEnabled;
    }

    /**
     * Runs daily at 17:00:00 IST (Monday to Friday) after EOD reconciliation completes.
     */
    @Scheduled(cron = "0 0 17 * * MON-FRI", zone = "Asia/Kolkata")
    public void runEodStorageLifecycle() {
        LocalDate today = LocalDate.now(MarketTimeConstants.IST_ZONE_ID);

        // Part 5 / B4 fix: the fixed MON-FRI cron alone cannot distinguish a genuine trading day
        // from an exchange holiday that happens to fall on a weekday, nor can it know whether an
        // extended/early-closure special session has actually finished. Consulting the real
        // trading calendar here prevents fabricating an "EOD" archive for a non-trading day and
        // prevents archiving before the actual session close boundary for that specific day.
        TradingSessionWindow sessionWindow = tradingCalendarService.getSessionWindow(today, MarketSegment.NSE_FNO);
        if (!sessionWindow.isTradingDay()) {
            log.info("Skipping EOD Storage Lifecycle Maintenance for {}: not a trading day per the trading calendar.",
                    today);
            return;
        }
        LocalTime nowIst = LocalTime.now(MarketTimeConstants.IST_ZONE_ID);
        if (nowIst.isBefore(sessionWindow.postCloseEnd())) {
            log.info("Skipping EOD Storage Lifecycle Maintenance for {}: current time {} is before the session's "
                            + "post-close boundary {} -- will retry on the next scheduled run.",
                    today, nowIst, sessionWindow.postCloseEnd());
            return;
        }

        log.info("Starting EOD Storage Lifecycle Maintenance for trading day: {}", today);

        try {
            // 1. Stage today's raw ticks to local archive with SHA-256 manifest
            ArchiveManifestEntity manifest = coldStorageArchiver.archiveTradingDayTicks(today);

            // 2. Compress TimescaleDB chunks older than thresholds (non-destructive storage optimization)
            maintenanceRepository.compressOlderChunks("market_ticks", "2 days");
            maintenanceRepository.compressOlderChunks("market_candles_1m", "14 days");

            // 2a. Batch 7: promote any locally-staged (or crash-interrupted) manifests to a
            // verified remote copy. This is the step that makes the retention gate below ever
            // able to succeed -- without it, no manifest can reach VERIFIED and chunk drop is
            // (correctly) permanently refused. A no-op when remote promotion isn't configured.
            promotePendingRemoteArchives();

            // 3. STRICT RETENTION SAFETY GATE:
            // Never drop database chunks when archive status is only LOCAL_STAGED or when remote drop is disabled.
            if (!remoteRetentionDropEnabled) {
                log.info("Skipping TimescaleDB chunk drop for '{}': remote retention deletion is disabled (latest archive status={}).",
                        TARGET_TABLE, manifest != null ? manifest.status() : "NONE");
                return;
            }

            LocalDate retentionCutoffDate = today.minusDays(30);
            runRetentionGate(retentionCutoffDate);

        } catch (Exception e) {
            log.error("EOD Storage Lifecycle Maintenance encountered an error", e);
        }
    }

    /**
     * Part 5 / B1 fix: the previous gate only proved that a single manifest existed for the
     * EXACT cutoff date, then dropped ALL chunks older than 30 days -- any other eligible
     * trading date with a missing/unverified archive (a gap, a late-arriving correction, a
     * promotion that failed silently) was dropped anyway with no coverage proof at all. This
     * now enumerates every distinct trading date that still has data older than the cutoff and
     * refuses to drop unless EVERY one of them has a verified remote archive.
     */
    private void runRetentionGate(LocalDate retentionCutoffDate) {
        Instant cutoffInstant = retentionCutoffDate.atStartOfDay(MarketTimeConstants.IST_ZONE_ID).toInstant();
        List<LocalDate> datesWithExpiredData = maintenanceRepository.findDistinctTradingDatesWithDataOlderThan(
                TARGET_TABLE, cutoffInstant, MarketTimeConstants.IST_ZONE_ID);

        if (datesWithExpiredData.isEmpty()) {
            log.info("No '{}' chunks older than cutoff date {} exist; nothing to drop.", TARGET_TABLE, retentionCutoffDate);
            return;
        }

        var proofs = new java.util.LinkedHashMap<LocalDate,ArchiveManifestEntity>();
        for (LocalDate date : datesWithExpiredData) {
            var manifest = manifestRepository.findVerifiedManifest(date, TARGET_TABLE)
                    .filter(entity -> isRemoteVerifiedArchive(date, entity));
            if (manifest.isEmpty()) {
                log.warn("RETENTION HALTED: Missing verified remote archive for {}", date);
                return;
            }
            proofs.put(date, manifest.get());
        }
        maintenanceRepository.dropExpiredChunks(TARGET_TABLE, cutoffInstant, java.util.Map.copyOf(proofs),
                coldStorageArchiver::matchesVerifiedTicks);
    }

    /**
     * Promotes every manifest still awaiting a verified remote copy (status
     * {@code LOCAL_STAGED}, a stale {@code IN_PROGRESS}, or a {@code FAILED} manifest within its
     * retry budget, oldest first). Each promotion is independent and isolated: a failure for one
     * trading day's manifest is logged and does not prevent attempting the remaining ones, and
     * never throws out of this method (so it never interrupts the rest of the scheduled EOD
     * lifecycle run).
     */
    private void promotePendingRemoteArchives() {
        if (remoteArchivePromoter.isEmpty()) {
            log.debug("Remote archive promotion is not configured (marketdata.archive.remote.enabled=false); " +
                    "'{}' archives remain LOCAL_STAGED only.", TARGET_TABLE);
            return;
        }

        List<ArchiveManifestEntity> pending = manifestRepository.claimPendingRemotePromotions(
                TARGET_TABLE, MAX_PROMOTION_ATTEMPTS, STALE_IN_PROGRESS_MINUTES, FAILED_PROMOTION_BACKOFF_MINUTES);
        if (pending.isEmpty()) {
            return;
        }

        log.info("Promoting {} pending '{}' archive manifest(s) to verified remote storage", pending.size(), TARGET_TABLE);
        for (ArchiveManifestEntity manifest : pending) {
            try {
                ArchiveManifestEntity result = remoteArchivePromoter.get().promote(manifest);
                if (result.status() != ArchiveStatus.VERIFIED) {
                    log.warn("Remote promotion did not reach VERIFIED for {} ({}): status={}, error={}",
                            manifest.tradingDate(), manifest.manifestId(), result.status(), result.errorMessage());
                }
            } catch (Exception e) {
                log.error("Unexpected failure promoting manifest {} for trading date {}",
                        manifest.manifestId(), manifest.tradingDate(), e);
            }
        }
    }

    private boolean isRemoteVerifiedArchive(LocalDate date, ArchiveManifestEntity entity) {
        return entity.status() == ArchiveStatus.VERIFIED
                && date.equals(entity.tradingDate()) && TARGET_TABLE.equals(entity.targetTable())
                && entity.manifestId() != null && entity.completedAt() != null
                && entity.recordCount() > 0 && entity.compressedSizeBytes() > 0
                && entity.checksumSha256() != null && entity.checksumSha256().matches("[0-9a-fA-F]{64}")
                && entity.storageUri() != null && entity.storageUri().matches("s3://[^/\\s]+/.+");
    }
}
