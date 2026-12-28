package com.marketdata.historical.derivation;

import com.marketdata.calendar.model.MarketSegment;
import com.marketdata.historical.dataset.DatasetProcessingJob;
import com.marketdata.historical.dataset.StaleCandlePartition;
import com.marketdata.historical.dataset.StaleCandlePartitionService;
import com.marketdata.instrument.canonical.CanonicalInstrument;
import com.marketdata.instrument.canonical.CanonicalInstrumentIdResolver;
import com.marketdata.instrument.canonical.CanonicalInstrumentRepository;
import com.marketdata.instrument.canonical.CanonicalInstrumentSegmentResolver;
import com.marketdata.instrument.canonical.LiveMarketDataProvider;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.scheduling.annotation.Scheduled;
import org.springframework.stereotype.Component;

import java.util.List;
import java.util.Optional;
import java.util.UUID;

/**
 * Batch 5.3: the automatic affected-partition reprocessing half of correction reconciliation.
 * Claims each {@code PENDING_REPROCESS} {@link StaleCandlePartition} (rem-4.5 generation-aware
 * claim semantics -- see {@link StaleCandlePartitionService#beginReprocessing}), resolves its
 * canonical instrument identity, and submits a single-instrument/single-date derivation batch
 * covering every target timeframe via the existing {@link DerivationOrchestrationService}
 * (reused rather than duplicated, per the mandate's "reuse existing outbox/spool infrastructure"
 * principle applied to the Flink submission infrastructure here). {@link DerivationJobStatusPoller}
 * reconciles each submitted job's outcome back onto the claimed partition (see its class javadoc).
 *
 * <p>Unresolved/ambiguous canonical-identity lookups (rem-4.2) are left {@code PENDING_REPROCESS}
 * (not claimed, not failed) and logged, so the next sweep retries once the mapping is resolvable
 * -- consistent with {@code CanonicalInstrumentIdResolver}'s documented "miss is not an error"
 * contract.</p>
 */
@Component
public class StalePartitionReprocessingScheduler {
    @org.springframework.beans.factory.annotation.Autowired
    private com.marketdata.calendar.service.ContractSessions sessions;

    private static final Logger log = LoggerFactory.getLogger(StalePartitionReprocessingScheduler.class);

    /** Every currently-supported derived timeframe (Batch 5.2/5.5), reprocessed together as one
     * unit per corrected 1m partition. */
    private static final List<String> ALL_TARGET_TIMEFRAME_CODES =
            List.of("3m", "5m", "10m", "15m", "30m", "1h", "1d");

    private final StaleCandlePartitionService staleCandlePartitionService;
    private final CanonicalInstrumentIdResolver canonicalInstrumentIdResolver;
    private final LiveMarketDataProvider liveMarketDataProvider;
    private final DerivationOrchestrationService orchestrationService;
    private final StalePartitionReprocessingLinkRepository linkRepository;
    private final CanonicalInstrumentRepository canonicalInstrumentRepository;
    private final MarketSegment defaultSegment;
    @org.springframework.beans.factory.annotation.Autowired
    private com.marketdata.calendar.service.TradingCalendarService calendar;

    /**
     * Pre-Task-1.7 constructor, retained so existing callers/tests that construct this scheduler
     * without a {@link CanonicalInstrumentRepository} keep compiling. {@code canonicalInstrumentRepository}
     * is {@code null} in that case, so every partition falls back to {@code defaultSegment} exactly
     * as before -- no silent behavior change for callers that don't opt in.
     */
    public StalePartitionReprocessingScheduler(
            StaleCandlePartitionService staleCandlePartitionService,
            CanonicalInstrumentIdResolver canonicalInstrumentIdResolver,
            LiveMarketDataProvider liveMarketDataProvider,
            DerivationOrchestrationService orchestrationService,
            StalePartitionReprocessingLinkRepository linkRepository,
            @Value("${marketdata.historical.derivation.reprocessing.default-segment:NSE_EQUITY}") String defaultSegment
    ) {
        this(staleCandlePartitionService, canonicalInstrumentIdResolver, liveMarketDataProvider, orchestrationService,
                linkRepository, null, defaultSegment);
    }

    @org.springframework.beans.factory.annotation.Autowired
    public StalePartitionReprocessingScheduler(
            StaleCandlePartitionService staleCandlePartitionService,
            CanonicalInstrumentIdResolver canonicalInstrumentIdResolver,
            LiveMarketDataProvider liveMarketDataProvider,
            DerivationOrchestrationService orchestrationService,
            StalePartitionReprocessingLinkRepository linkRepository,
            CanonicalInstrumentRepository canonicalInstrumentRepository,
            @Value("${marketdata.historical.derivation.reprocessing.default-segment:NSE_EQUITY}") String defaultSegment
    ) {
        this.staleCandlePartitionService = staleCandlePartitionService;
        this.canonicalInstrumentIdResolver = canonicalInstrumentIdResolver;
        this.liveMarketDataProvider = liveMarketDataProvider;
        this.orchestrationService = orchestrationService;
        this.linkRepository = linkRepository;
        this.canonicalInstrumentRepository = canonicalInstrumentRepository;
        // Task 1.7 remediation (closes KI-14): stale_candle_partitions is keyed only by
        // (instrumentToken, tradingDate, timeframe) -- it does not carry a market segment itself,
        // so the segment is now resolved per-partition from the instrument's own canonical
        // identity (see CanonicalInstrumentSegmentResolver), which correctly distinguishes
        // NSE_FNO/BSE_FNO/MCX_COMMODITY corrections from NSE_EQUITY/BSE_EQUITY ones. This
        // configured value remains the fallback only for the genuinely unresolvable case: no
        // canonical instrument row found, or an exchange code this platform doesn't yet map.
        this.defaultSegment = MarketSegment.valueOf(defaultSegment);
    }

    @Scheduled(fixedDelayString = "${marketdata.historical.derivation.reprocessing.sweep-interval-ms:30000}")
    public void reprocessPendingPartitions() {
        List<StaleCandlePartition> pending = staleCandlePartitionService.findPendingReprocess();
        if (pending.isEmpty()) {
            return;
        }
        log.info("Stale-partition reprocessing sweep found {} pending partition(s).", pending.size());
        for (StaleCandlePartition partition : pending) {
            try {
                reprocessOne(partition);
            } catch (RuntimeException e) {
                log.error("Unexpected error reprocessing stale partition instrumentToken={} tradingDate={}: {}",
                        partition.instrumentToken(), partition.tradingDate(), e.getMessage(), e);
            }
        }
    }

    private void reprocessOne(StaleCandlePartition partition) {
        var provider = liveMarketDataProvider.current();
        if (provider != com.marketdata.instrument.canonical.ProviderName.KITE)
            throw new IllegalStateException("Legacy candle partition requires Kite authority");
        var canonicalInstrumentId = sessionIdentity(partition,provider);
        if (canonicalInstrumentId.isEmpty()) {
            log.warn("Cannot resolve canonical instrument id for stale partition instrumentToken={}; "
                    + "leaving PENDING_REPROCESS for a later sweep (explicit unresolved-mapping classification, "
                    + "per rem-4.2).", partition.instrumentToken());
            return;
        }

        Optional<Long> claimedGeneration = staleCandlePartitionService.beginReprocessing(
                partition.instrumentToken(), partition.tradingDate(), partition.timeframe());
        if (claimedGeneration.isEmpty()) {
            // Already claimed by a concurrent sweep/instance, or no longer PENDING_REPROCESS.
            return;
        }

        try {
            MarketSegment resolvedSegment = resolveSegment(canonicalInstrumentId.get(), partition);
            DatasetProcessingJob job = orchestrationService.submitDerivationBatch(
                    List.of(canonicalInstrumentId.get()), provider.name(),
                    partition.tradingDate(), partition.tradingDate(), resolvedSegment, ALL_TARGET_TIMEFRAME_CODES);
            linkRepository.insert(job.id(), partition.instrumentToken(), partition.tradingDate(),
                    partition.timeframe(), claimedGeneration.get());
            log.info("Submitted reprocessing batch for stale partition instrumentToken={} tradingDate={} "
                            + "as dataset_processing_jobs id={} (claimedGeneration={})",
                    partition.instrumentToken(), partition.tradingDate(), job.id(), claimedGeneration.get());
        } catch (RuntimeException e) {
            // Submission itself failed (not a Flink-side failure, which is handled by the
            // poller) -- release the claim immediately so the next sweep retries, instead of
            // leaving the partition stuck REPROCESSING with no job ever actually submitted.
            log.error("Failed to submit reprocessing batch for stale partition instrumentToken={} tradingDate={}; "
                    + "releasing claim for retry: {}", partition.instrumentToken(), partition.tradingDate(),
                    e.getMessage(), e);
            staleCandlePartitionService.abandonReprocessing(partition.instrumentToken(), partition.tradingDate(),
                    partition.timeframe());
        }
    }

    /**
     * Task 1.7: resolves the actual {@link MarketSegment} this partition's instrument trades on
     * (equity vs. F&amp;O vs. commodity), instead of unconditionally assuming
     * {@link #defaultSegment}. Falls back to {@link #defaultSegment} -- logged, never silently --
     * whenever the canonical instrument cannot be looked up or its exchange code isn't one this
     * platform currently maps (never fabricates a segment it isn't sure of).
     */
    private MarketSegment resolveSegment(String canonicalInstrumentIdString, StaleCandlePartition partition) {
        if (canonicalInstrumentRepository == null) {
            return defaultSegment;
        }
        UUID canonicalId;
        try {
            canonicalId = UUID.fromString(canonicalInstrumentIdString);
        } catch (IllegalArgumentException e) {
            log.warn("Stale partition instrumentToken={}: resolved canonical id '{}' is not a UUID; "
                            + "falling back to configured default segment {}.",
                    partition.instrumentToken(), canonicalInstrumentIdString, defaultSegment);
            return defaultSegment;
        }
        Optional<CanonicalInstrument> instrument = canonicalInstrumentRepository.findById(canonicalId);
        if (instrument.isEmpty()) {
            log.warn("Stale partition instrumentToken={}: no canonical instrument row found for id={}; "
                            + "falling back to configured default segment {}.",
                    partition.instrumentToken(), canonicalId, defaultSegment);
            return defaultSegment;
        }
        Optional<MarketSegment> resolved = CanonicalInstrumentSegmentResolver.resolve(instrument.get());
        if (resolved.isEmpty()) {
            log.warn("Stale partition instrumentToken={}: canonical instrument {} has unrecognized exchange '{}'; "
                            + "falling back to configured default segment {}.",
                    partition.instrumentToken(), canonicalId, instrument.get().exchange(), defaultSegment);
            return defaultSegment;
        }
        return resolved.get();
    }

    private Optional<String> sessionIdentity(StaleCandlePartition partition,
            com.marketdata.instrument.canonical.ProviderName provider) {
        var day = partition.tradingDate();
        var zone = com.marketdata.common.constants.MarketTimeConstants.IST_ZONE_ID;
        if (calendar == null) { // Standalone legacy constructor. Keep the stricter full-day requirement.
            var start = day.atStartOfDay(zone);
            return CanonicalInstrumentIdResolver.interval(canonicalInstrumentIdResolver, provider,
                    partition.instrumentToken(), start.toInstant(), start.plusDays(1).toInstant());
        }
        if (sessions!=null) {
            var plan=sessions.at(day,partition.instrumentToken(),null,java.time.Instant.now());
            if (!plan.permits(plan.open(),plan.close())) return Optional.empty();
            return CanonicalInstrumentIdResolver.interval(canonicalInstrumentIdResolver,provider,partition.instrumentToken(),
                    plan.open(),plan.close()).filter(plan.canonical().toString()::equals);
        }
        var matches = new java.util.HashSet<String>();
        for (var segment : MarketSegment.values()) {
            var hours = calendar.getSessionWindow(day,segment);
            if (hours == null || !hours.isTradingDay() || !hours.tradingStart().isBefore(hours.tradingEnd())) continue;
            CanonicalInstrumentIdResolver.interval(canonicalInstrumentIdResolver,provider,partition.instrumentToken(),
                    day.atTime(hours.tradingStart()).atZone(zone).toInstant(),
                    day.atTime(hours.tradingEnd()).atZone(zone).toInstant())
                    .filter(id -> resolveSegment(id,partition) == segment).ifPresent(matches::add);
        }
        return matches.size()==1 ? Optional.of(matches.iterator().next()) : Optional.empty();
    }
}
