package com.marketdata.candle.correction;

import com.marketdata.candle.correction.outbox.CandleCorrectionOutboxRepository;
import com.marketdata.candle.model.*;
import com.marketdata.candle.repository.CandleRepository;
import com.marketdata.candle.validator.CandleIntegrityValidator;
import com.marketdata.common.models.NormalizedTick;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.context.ApplicationEventPublisher;
import org.springframework.stereotype.Component;
import org.springframework.transaction.annotation.Transactional;

import java.math.BigDecimal;
import java.time.Instant;
import java.util.Optional;
import java.util.UUID;

@Component
public class CandleCorrectionEngine implements LateTickHandler {

    private static final Logger log = LoggerFactory.getLogger(CandleCorrectionEngine.class);

    private final CandleRepository candleRepository;
    private final CandleIntegrityValidator validator;
    private final ApplicationEventPublisher eventPublisher;
    private final CandleCorrectionOutboxRepository outboxRepository;

    public CandleCorrectionEngine(
            CandleRepository candleRepository,
            CandleIntegrityValidator validator,
            ApplicationEventPublisher eventPublisher,
            CandleCorrectionOutboxRepository outboxRepository
    ) {
        this.candleRepository = candleRepository;
        this.validator = validator;
        this.eventPublisher = eventPublisher;
        this.outboxRepository = outboxRepository;
    }

    @Override
    @Transactional
    public Optional<CandleBar> handleLateArrivingTick(NormalizedTick tick, CandleKey closedKey) {
        log.warn("LATE TICK ARRIVAL: Token: {} arrived at {} for closed bucket: {}",
                tick.instrumentToken(), tick.exchangeTimestamp(), closedKey.bucketStartTime());

        Optional<CandleBar> existingCandleOpt = candleRepository.findForCorrection(
                closedKey.instrumentToken(), closedKey.bucketStartTime(), closedKey.timeFrame()
        );

        if (existingCandleOpt.isEmpty()) {
            log.error("Cannot correct non-existent persisted candle for key: {}", closedKey);
            return Optional.empty();
        }

        CandleBar old = existingCandleOpt.get();
        BigDecimal price = tick.lastPrice();

        BigDecimal newHigh = price.compareTo(old.high()) > 0 ? price : old.high();
        BigDecimal newLow = price.compareTo(old.low()) < 0 ? price : old.low();
        BigDecimal newClose = old.close(); // Close remains invariant unless the late tick had later nanos

        CandleBar corrected = new CandleBar(
                old.instrumentToken(),
                old.bucketStartTime(),
                old.bucketEndTime(),
                old.timeFrame(),
                old.open(),
                newHigh,
                newLow,
                newClose,
                old.volume(),
                tick.openInterest() != null
                        ? tick.openInterest()
                        : old.openInterest(),
                old.tickCount() + 1,
                true,
                false,
                Instant.now()
        );

        validator.validateOrThrow(corrected);

        // Applies the correction and atomically increments the persisted correction_sequence
        // ordinal (Phase 5.2) -- this is the deterministic, non-invented tie-break key the
        // archive/Iceberg layer uses to select the authoritative version of this candle,
        // never the publish-time wall clock. Must happen before building the record below so
        // the published/archived event carries the real new sequence value.
        int correctionSequence = candleRepository.applyCorrection(corrected);

        CandleCorrectionRecord record = new CandleCorrectionRecord(
                UUID.randomUUID(),
                old.instrumentToken(),
                old.bucketStartTime(),
                old.timeFrame(),
                old,
                corrected,
                "LATE_EXCHANGE_TICK_INSERTION",
                Instant.now(),
                correctionSequence
        );

        candleRepository.saveCorrection(record);

        // rem-4.1: durably record publish intent in the SAME transaction as the
        // correction write above, so a rollback removes both together and a crash
        // after commit always leaves a recoverable row for
        // CandleCorrectionOutboxDispatcher to find and publish, even if this
        // process never gets a chance to attempt the publish itself.
        var canonical = candleRepository.liveCorrectionIdentity(old);
        if (canonical.isPresent()) outboxRepository.insertPending(record, canonical.get());
        else outboxRepository.insertPending(record);

        // Published inside the active transaction; Spring dispatches this to
        // @TransactionalEventListener(AFTER_COMMIT) subscribers (see
        // CandleCorrectionPublishingListener) strictly after the above writes commit,
        // so a Kafka publish is never observed for a correction that failed to persist.
        // This is now only a low-latency "nudge" to dispatch the outbox row immediately
        // -- the outbox row inserted above is the actual durability guarantee.
        eventPublisher.publishEvent(record);

        log.info("Successfully applied late-tick correction to candle: {}", closedKey);
        return Optional.of(corrected);
    }
}