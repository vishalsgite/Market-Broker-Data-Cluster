package com.marketdata.normalization.service;

import com.marketdata.candle.aggregator.CandleAggregator;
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

    @Override
    public NormalizationResult normalizeAndRoute(RawQuotePacket rawPacket) {
        if (rawPacket == null) {
            return NormalizationResult.failure("RawQuotePacket is null", 0L);
        }
        String traceId = traceIdAllocator.nextId();
        TraceContext traceContext = TraceContext.startNew(traceId);
        MdcLoggingContext.setContext(traceContext, rawPacket.instrumentToken(), null);
        try {
            return normalizeAndRouteWithTrace(rawPacket, traceId);
        } finally {
            MdcLoggingContext.clear();
        }
    }

    private NormalizationResult normalizeAndRouteWithTrace(RawQuotePacket rawPacket, String traceId) {
        long startNanos = System.nanoTime();
        EnrichedNormalizedEvent enrichedEvent;

        try {
            // 1. Sub-microsecond In-Memory Instrument Metadata Lookup
            Instrument instrument = instrumentResolver.resolveByToken(rawPacket.instrumentToken()).orElse(null);

            // 2. Execute Price, Unit, Depth, and Timestamp Normalization
            // Compatibility inputs without a captured envelope retain the legacy clock.
            Instant ingressTimestamp = rawPacket.origin() == null ? nanoClock.instant() : rawPacket.origin().receivedAt();
            enrichedEvent = normalizationMapper.mapToNormalizedEvent(rawPacket, instrument, ingressTimestamp);

        } catch (Exception e) {
            long elapsed = System.nanoTime() - startNanos;
            log.error("Normalization failed for token {}: {}", rawPacket.instrumentToken(), e.getMessage(), e);
            return NormalizationResult.failure(e.getMessage(), elapsed);
        }

        long normElapsedNanos = System.nanoTime() - startNanos;
        metricsFacade.recordStageLatency(STAGE_NORMALIZATION, normElapsedNanos);

        NormalizedTick tick = enrichedEvent.tick();

        // 3. Validate Normalized Tick through Quality Gate
        Instrument resolvedInstrument = enrichedEvent.context().instrument();
        QualityCheckResult qualityResult = instrumentResolver.withCurrentInstrument(tick.instrumentToken(),
                current -> qualityValidator.validate(tick, PIPELINE_SOURCE_KITE_WS,
                        Objects.equals(resolvedInstrument, current.orElse(null)) ? resolvedInstrument : null));

        if (!qualityResult.isValid() || qualityResult.isQuarantined()) {
            // Tick was rejected and routed to Kafka DLQ by MarketDataQualityValidator
            return NormalizationResult.failure("Quarantined by quality validator", System.nanoTime() - startNanos);
        }

        // Keep ATM selection current before downstream publication or persistence can fail.
        atmOptionStrategy.updateSpotPriceFromTick(tick, resolvedInstrument);

        // 4. Route Validated Tick to In-Memory 1-Minute Candle Aggregator
        candleAggregator.processTick(tick);

        // 5. Publish Validated Tick to Kafka Topic (marketdata.ticks.normalized)
        publishingService.publishNormalizedTick(tick, traceId)
                .whenComplete((receipt, ex) -> {
                    if (ex == null && rawPacket.ingressNanos() > 0) {
                        long totalE2eNanos = System.nanoTime() - rawPacket.ingressNanos();
                        metricsFacade.recordE2eLatency(totalE2eNanos);
                    }
                });

        // 6. Emit EnrichedNormalizedEvent for local Redis Quote Cache / Persistence Buffer
        eventPublisher.publishEvent(enrichedEvent);

        long totalDurationNanos = System.nanoTime() - startNanos;
        return NormalizationResult.success(enrichedEvent, totalDurationNanos);
    }
}