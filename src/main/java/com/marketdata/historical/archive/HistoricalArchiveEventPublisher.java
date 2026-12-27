package com.marketdata.historical.archive;

import com.marketdata.candle.model.CandleBar;
import com.marketdata.candle.model.CandleCorrectionRecord;
import com.marketdata.historical.model.HistoricalCandleRecord;
import com.marketdata.instrument.canonical.CanonicalInstrument;
import com.marketdata.instrument.canonical.CanonicalInstrumentMappingService;
import com.marketdata.instrument.canonical.CanonicalInstrumentRepository;
import com.marketdata.instrument.canonical.LiveMarketDataProvider;
import com.marketdata.instrument.canonical.ProviderName;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.stereotype.Component;

import java.time.Instant;
import java.util.UUID;

/** Qualify the whole half-open interval before creating a durable publication obligation. */
@Component
public class HistoricalArchiveEventPublisher {

    private static final Logger log = LoggerFactory.getLogger(HistoricalArchiveEventPublisher.class);

    private final CanonicalInstrumentMappingService mappingService;
    private final CanonicalInstrumentRepository canonicalInstrumentRepository;
    private final LiveMarketDataProvider liveProvider;
    private final HistoricalArchiveOutboxRepository outboxRepository;
    private final HistoricalArchiveOutboxDispatcher dispatcher;

    public HistoricalArchiveEventPublisher(
            CanonicalInstrumentMappingService mappingService,
            CanonicalInstrumentRepository canonicalInstrumentRepository,
            LiveMarketDataProvider liveProvider,
            HistoricalArchiveOutboxRepository outboxRepository,
            HistoricalArchiveOutboxDispatcher dispatcher
    ) {
        this.mappingService = mappingService;
        this.canonicalInstrumentRepository = canonicalInstrumentRepository;
        this.liveProvider = liveProvider;
        this.outboxRepository = outboxRepository;
        this.dispatcher = dispatcher;
    }

    private static final class IdentityGap extends IllegalStateException {
        IdentityGap(String reason) { super(reason); }
    }

    /** Preflight in the reconstruction transaction before any candle or intent is written. */
    public java.util.Optional<String> liveIdentityGap(CandleBar bar, UUID canonicalId, String provider) {
        try {
            requireIdentity(ProviderName.valueOf(provider), bar.instrumentToken(),
                    bar.bucketStartTime(), bar.bucketEndTime(), canonicalId);
            return java.util.Optional.empty();
        } catch (IdentityGap missing) {
            return java.util.Optional.of(missing.getMessage());
        }
    }

    private CanonicalInstrument requireIdentity(ProviderName provider, long token, Instant start, Instant end,
                                                UUID pinned) {
        var range = mappingService.historicalCoverage(provider, token, start, end);
        if (range == null || !range.isFullyResolved() || range.canonicalInstrumentId() == null)
            throw new IdentityGap("Archive interval identity unavailable: " +
                    (range == null ? "unavailable" : range.status()));
        UUID id = range.canonicalInstrumentId();
        if (pinned != null && !id.equals(pinned))
            throw new IdentityGap("Archive identity differs from captured identity");
        return range.instrument(canonicalInstrumentRepository)
                .filter(instrument -> id.equals(instrument.canonicalInstrumentId()))
                .orElseThrow(() -> new IdentityGap("Missing canonical instrument for archive"));
    }

    /** Legacy best-effort entry. Transactional ingestion calls the throwing variant. */
    public void publishCandle(HistoricalCandleRecord candle, UUID sourceJobId, UUID sourceChunkId) {
        try {
            publishCandleOrThrow(candle, sourceJobId, sourceChunkId);
        } catch (RuntimeException failure) {
            log.error("Historical archive not recorded for job {} ({})", sourceJobId, failure.getClass().getSimpleName());
        }
    }

    public void publishCandleOrThrow(HistoricalCandleRecord candle, UUID sourceJobId, UUID sourceChunkId) {
        publishCandleOrThrow(candle, sourceJobId, sourceChunkId, null);
    }

    public void publishCandleOrThrow(HistoricalCandleRecord candle, UUID sourceJobId, UUID sourceChunkId,
                                     UUID persistedIdentity) {
        ProviderName provider = ProviderName.valueOf(candle.sourceProvider());
        var instrument = requireIdentity(provider, candle.instrumentToken(), candle.bucketStartTime(),
                candle.bucketEndTime(), persistedIdentity);
        candle.requireCompletedAt(Instant.now());
        recordAndDispatch(new HistoricalArchiveRecord(HistoricalArchiveRecord.CURRENT_SCHEMA_VERSION,
                UUID.randomUUID(), instrument.canonicalInstrumentId().toString(), provider.name(),
                candle.instrumentToken(), instrument.exchange(), instrument.segment(), instrument.tradingSymbol(),
                candle.interval().name(), candle.bucketStartTime(), candle.bucketEndTime(), candle.open(),
                candle.high(), candle.low(), candle.close(), candle.volume(), candle.openInterest(),
                sourceJobId, sourceChunkId, Instant.now(), HistoricalArchiveRecord.SOURCE_SYSTEM_HISTORICAL_BACKFILL, 0));
    }

    /** Compatibility entry for the original Kite-only contract. Never used for delayed dispatch. */
    public void publishCorrectedCandle(CandleBar bar, CandleCorrectionRecord correction) {
        try {
            recordAndDispatch(liveRecord(bar, null, ProviderName.KITE, correction.correctionId(),
                    correction.correctionSequence(), correction.appliedAt()));
        } catch (RuntimeException failure) {
            log.error("Correction archive not recorded for {} ({})",
                    correction.correctionId(), failure.getClass().getSimpleName());
        }
    }

    public void publishNormalLiveCandle(CandleBar closedCandle) {
        try {
            publishNormalLiveCandleOrThrow(closedCandle);
        } catch (RuntimeException failure) {
            log.error("Live candle archive not recorded ({})", failure.getClass().getSimpleName());
        }
    }

    public void publishNormalLiveCandleOrThrow(CandleBar bar) {
        publishNormalLiveCandleOrThrow(bar, null);
    }

    public void publishNormalLiveCandleOrThrow(CandleBar bar, UUID persistedIdentity) {
        recordAndDispatch(liveRecord(bar, persistedIdentity, liveProvider.legacySource(), UUID.randomUUID(), 0, bar.generatedAt()));
    }

    /** A pinned correction owns its own retry. Complete that job only after this insert succeeds. */
    public void recordCorrectionIntent(CandleCorrectionRecord correction, UUID canonicalId, String provider) {
        if (canonicalId == null || provider == null || correction.correctionSequence() <= 0)
            throw new IllegalStateException("Missing correction evidence");
        outboxRepository.insertPending(liveRecord(correction.correctedCandle(), canonicalId, ProviderName.valueOf(provider),
                correction.correctionId(), correction.correctionSequence(), correction.appliedAt()));
    }

    public void recordCommittedLiveCandleIntent(CandleBar bar, UUID canonicalId, String provider,
                                                UUID eventId, int sequence) {
        if (canonicalId == null) throw new IllegalStateException("Missing committed identity");
        outboxRepository.insertPending(liveRecord(bar, canonicalId, ProviderName.valueOf(provider),
                eventId, sequence, bar.generatedAt()));
    }

    private HistoricalArchiveRecord liveRecord(CandleBar bar, UUID pinned, ProviderName provider,
                                                UUID eventId, int sequence, Instant available) {
        if (!bar.hasCompletionEvidence() || available == null || available.isBefore(bar.bucketEndTime())) {
            throw new IllegalArgumentException("Final live candle needs original completion evidence");
        }
        var instrument = requireIdentity(provider, bar.instrumentToken(), bar.bucketStartTime(), bar.bucketEndTime(), pinned);
        boolean corrected = sequence > 0;
        return new HistoricalArchiveRecord(HistoricalArchiveRecord.CURRENT_SCHEMA_VERSION,
                eventId, instrument.canonicalInstrumentId().toString(), provider.name(), bar.instrumentToken(),
                instrument.exchange(), instrument.segment(), instrument.tradingSymbol(), bar.timeFrame().name(),
                bar.bucketStartTime(), bar.bucketEndTime(), bar.open(), bar.high(), bar.low(), bar.close(),
                bar.volume(), bar.openInterest(), corrected ? HistoricalArchiveRecord.LIVE_CORRECTION_PSEUDO_JOB_ID
                : HistoricalArchiveRecord.LIVE_NORMAL_PSEUDO_JOB_ID, eventId, Instant.now(),
                corrected ? HistoricalArchiveRecord.SOURCE_SYSTEM_LIVE_CORRECTION
                        : HistoricalArchiveRecord.SOURCE_SYSTEM_LIVE_NORMAL, sequence, available);
    }

    private void recordAndDispatch(HistoricalArchiveRecord event) {
        outboxRepository.insertPending(event);
        if (org.springframework.transaction.support.TransactionSynchronizationManager.isActualTransactionActive()) {
            return;
        }
        UUID logicalEventId = HistoricalArchiveRecord.computeLogicalEventId(
                event.canonicalInstrumentId(), event.provider(), event.interval(),
                event.bucketStartTime(), event.sourceSystem(), event.archiveSequence());
        dispatcher.dispatchNow(logicalEventId);
    }
}
