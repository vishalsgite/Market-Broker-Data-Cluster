package com.marketdata.normalization.service;

import com.marketdata.candle.aggregator.CandleAggregator;
import com.marketdata.candle.reconstruction.CandleCoverageLedger.Reason;
import com.marketdata.candle.reconstruction.CaptureInterruption;
import com.marketdata.common.models.NormalizedTick;
import com.marketdata.common.time.HighResolutionNanoClock;
import com.marketdata.ingestion.model.RawQuotePacket;
import com.marketdata.instrument.model.Instrument;
import com.marketdata.instrument.resolver.InstrumentResolver;
import com.marketdata.normalization.mapper.TickNormalizationMapper;
import com.marketdata.normalization.model.EnrichedNormalizedEvent;
import com.marketdata.normalization.model.NormalizationResult;
import com.marketdata.observability.metrics.MarketDataMetricsFacade;
import com.marketdata.observability.tracing.NanoLatencyTimer;
import com.marketdata.observability.logging.MdcLoggingContext;
import com.marketdata.observability.tracing.NumericTraceIdAllocator;
import com.marketdata.observability.tracing.TraceContext;
import com.marketdata.publishing.service.MarketDataPublishingService;
import com.marketdata.quality.model.QualityCheckResult;
import com.marketdata.quality.validator.MarketDataQualityValidator;
import com.marketdata.subscription.strategy.DynamicAtmOptionStrategy;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.context.ApplicationEventPublisher;
import org.springframework.stereotype.Service;

import com.marketdata.publishing.service.TickCustody;
import com.marketdata.publishing.service.TickCustody.Outcome;
import java.util.concurrent.CompletionStage;
import java.time.Instant;
import java.util.Objects;

@Service
public class MarketDataNormalizationServiceImpl implements MarketDataNormalizationService {

    private static final Logger log = LoggerFactory.getLogger(MarketDataNormalizationServiceImpl.class);
    private static final String STAGE_NORMALIZATION = "normalization";
    private static final String PIPELINE_SOURCE_KITE_WS = "KITE_WEBSOCKET_BINARY";

    private final InstrumentResolver instrumentResolver;
    private final TickNormalizationMapper normalizationMapper;
    private final MarketDataQualityValidator qualityValidator;
    private final CandleAggregator candleAggregator;
    private final MarketDataPublishingService publishingService;
    private final MarketDataMetricsFacade metricsFacade;
    private final HighResolutionNanoClock nanoClock;
    private final ApplicationEventPublisher eventPublisher;
    private final DynamicAtmOptionStrategy atmOptionStrategy;
    private final NumericTraceIdAllocator traceIdAllocator;

    public MarketDataNormalizationServiceImpl(
            InstrumentResolver instrumentResolver,
            TickNormalizationMapper normalizationMapper,
            MarketDataQualityValidator qualityValidator,
            CandleAggregator candleAggregator,
            MarketDataPublishingService publishingService,
            MarketDataMetricsFacade metricsFacade,
            HighResolutionNanoClock nanoClock,
            ApplicationEventPublisher eventPublisher,
            DynamicAtmOptionStrategy atmOptionStrategy,
            NumericTraceIdAllocator traceIdAllocator
    ) {
        this.instrumentResolver = instrumentResolver;
        this.normalizationMapper = normalizationMapper;
        this.qualityValidator = qualityValidator;
        this.candleAggregator = candleAggregator;
        this.publishingService = publishingService;
        this.metricsFacade = metricsFacade;
        this.nanoClock = nanoClock;
        this.eventPublisher = eventPublisher;
        this.atmOptionStrategy = atmOptionStrategy;
        this.traceIdAllocator = traceIdAllocator;
    }

    // Keep validator acceptance and synchronous event delivery in the same order.
    // Gates live only while callers exist. Unrelated tokens do not share a gate.
    private static final class Gate { int callers; }
    private final java.util.concurrent.ConcurrentMap<Long, Gate> gates = new java.util.concurrent.ConcurrentHashMap<>();

    @Override
    public NormalizationResult normalizeAndRoute(RawQuotePacket rawPacket) {
        if (rawPacket == null) {
            return NormalizationResult.failure("RawQuotePacket is null", 0L);
        }
        String traceId = traceIdAllocator.nextId();
        TraceContext traceContext = TraceContext.startNew(traceId);
        MdcLoggingContext.setContext(traceContext, rawPacket.instrumentToken(), null);
        try {
            long token = rawPacket.instrumentToken();
            var gate = gates.compute(token, (k, previous) -> {
                Gate current = previous == null ? new Gate() : previous;
                current.callers++;
                return current;
            });
            try {
                synchronized (gate) { return normalizeAndRouteWithTrace(rawPacket, traceId); }
            } finally {
                gates.compute(token, (k, current) -> --current.callers == 0 ? null : current);
            }
        } finally {
            MdcLoggingContext.clear();
        }
    }

    @org.springframework.beans.factory.annotation.Autowired(required=false)
    private com.marketdata.instrument.kite.KiteMappingAuthority mapping;
    @org.springframework.beans.factory.annotation.Autowired
    private CaptureInterruption coverage;

    private void interrupted(NormalizedTick tick, Reason reason) {
        // Non-Spring decoder fixtures have no acquisition authority.
        if (coverage != null) coverage.record(tick, reason);
    }

    private boolean qualified(Instrument observed, String reserved) {
        if (mapping==null) return true;
        if (observed==null) return false;
        try {
            return mapping.live(observed.instrumentToken(),false)
                    .filter(b->b.canonical().toString().equals(reserved)
                            && b.master().equals(observed.versionId()) && b.venue().equals(observed.exchange())
                            && b.segment().equals(observed.segment())).isPresent();
        } catch (org.springframework.dao.DataAccessException unavailable) {
            return false;
        }
    }

    private NormalizationResult normalizeAndRouteWithTrace(RawQuotePacket rawPacket, String traceId) {
        long startNanos = System.nanoTime();
        EnrichedNormalizedEvent enrichedEvent;

        try {
            // Select the master that covered receipt before applying its price scale.
            Instant ingressTimestamp = rawPacket.origin() == null ? nanoClock.instant() : rawPacket.origin().receivedAt();
            var cached=instrumentResolver.resolveByToken(rawPacket.instrumentToken());
            // A freshly downloaded decimal and the persisted NUMERIC value may
            // differ only in scale. Use the exact resolver object for its version.
            Instrument instrument=mapping==null ? cached.orElse(null)
                    : mapping.atReceipt(rawPacket.instrumentToken(),ingressTimestamp)
                            .map(row->cached.filter(i->i.versionId().equals(row.versionId())).orElse(row)).orElse(null);
            enrichedEvent = normalizationMapper.mapToNormalizedEvent(rawPacket, instrument, ingressTimestamp);

        } catch (Exception e) {
            long elapsed = System.nanoTime() - startNanos;
            log.error("Normalization failed for token {}: {}", rawPacket.instrumentToken(), e.getMessage(), e);
            return NormalizationResult.failure(e.getMessage(), elapsed);
        }

        long normElapsedNanos = System.nanoTime() - startNanos;
        metricsFacade.recordStageLatency(STAGE_NORMALIZATION, normElapsedNanos);

        NormalizedTick tick = enrichedEvent.tick();

        TickCustody.Ticket ticket = null;
        if (tick.wireObservation() != null && tick.wireObservation().delivery() != null) {
            try {
                ticket = publishingService.reserveIdentified(tick, traceId).orElse(null);
            } catch (RuntimeException rejected) {
                interrupted(tick, Reason.ADMISSION_REFUSED);
                log.error("Tick reservation refused delivery={} type={}", tick.wireObservation().delivery().key(),
                        rejected.getClass().getSimpleName());
                return NormalizationResult.failure("Custody admission refused", System.nanoTime() - startNanos);
            }
            // Recovery reuses the validated envelope. It cannot repeat local market effects.
            if (ticket != null && ticket.retry()) return result(enrichedEvent, startNanos, ticket.send());
        }

        Instrument resolvedInstrument = enrichedEvent.context().instrument();
        QualityCheckResult qualityResult;
        try {
            if (ticket != null) enrichedEvent = enrichedEvent.admitted(ticket);
            boolean eligible=qualified(resolvedInstrument, enrichedEvent.admittedCanonical());
            if (!eligible) interrupted(tick, Reason.MAPPING_MISSING);
            qualityResult = instrumentResolver.withCurrentInstrument(tick.instrumentToken(),
                    current -> qualityValidator.validate(tick, PIPELINE_SOURCE_KITE_WS,
                            eligible && Objects.equals(resolvedInstrument, current.orElse(null)) ? resolvedInstrument : null));
        } catch (RuntimeException failure) {
            if (ticket != null) ticket.cancelAdmission();
            throw failure;
        }
        if (!qualityResult.isValid() || qualityResult.isQuarantined()) {
            if (ticket != null) ticket.cancelAdmission();
            return NormalizationResult.failure("Quarantined by quality validator", System.nanoTime() - startNanos);
        }

        // Send outside the resolver/validation lock, before any optional local effect can throw.
        var custody = ticket == null ? null : ticket.send();
        if (custody != null) custody.thenAccept(outcome -> {
            if (outcome == Outcome.ACKNOWLEDGED) recordLatency(rawPacket);
            else if (outcome == Outcome.UNRESOLVED) interrupted(tick, Reason.OBSERVATION_MISSING);
        });
        atmOptionStrategy.updateSpotPriceFromTick(tick, resolvedInstrument);
        candleAggregator.processTick(tick);
        if (ticket == null) {
            publishingService.publishNormalizedTick(tick, traceId).thenAccept(receipt -> recordLatency(rawPacket));
        }
        eventPublisher.publishEvent(enrichedEvent);
        return custody == null ? NormalizationResult.success(enrichedEvent, System.nanoTime() - startNanos)
                : result(enrichedEvent, startNanos, custody);
    }

    private void recordLatency(RawQuotePacket raw) {
        if (raw.ingressNanos() > 0) metricsFacade.recordE2eLatency(System.nanoTime() - raw.ingressNanos());
    }

    private NormalizationResult result(EnrichedNormalizedEvent event, long started, CompletionStage<Outcome> custody) {
        boolean failed = custody.toCompletableFuture().getNow(null) == Outcome.UNRESOLVED;
        return new NormalizationResult(!failed, event, failed ? "Unresolved tick custody" : null,
                System.nanoTime() - started, custody);
    }
}
