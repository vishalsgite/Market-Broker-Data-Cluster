package com.marketdata.publishing.service;

import com.marketdata.candle.model.CandleBar;
import com.marketdata.candle.model.TimeFrame;
import com.marketdata.candle.repository.CandleRepository;
import com.marketdata.common.models.NormalizedTick;
import com.marketdata.config.kafka.KafkaTopicProperties;
import com.marketdata.historical.archive.HistoricalArchiveEventPublisher;
import com.marketdata.instrument.canonical.CanonicalInstrumentIdResolver;
import com.marketdata.instrument.canonical.LiveMarketDataProvider;
import com.marketdata.instrument.canonical.ProviderName;
import com.marketdata.observability.tracing.KafkaTraceHeaders;
import com.marketdata.publishing.kafka.KafkaDurableEventPublisher;
import com.marketdata.publishing.kafka.KafkaTickEventPublisher;
import com.marketdata.publishing.model.EventMetadata;
import com.marketdata.publishing.model.EventType;
import com.marketdata.publishing.model.MarketEventEnvelope;
import com.marketdata.publishing.model.PublishReceipt;
import com.marketdata.publishing.schema.MarketEventSchemaRegistry;
import com.marketdata.observability.logging.MdcLoggingContext;
import com.marketdata.observability.tracing.NumericTraceIdAllocator;
import org.apache.kafka.clients.producer.ProducerRecord;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.slf4j.MDC;
import org.springframework.beans.factory.annotation.Qualifier;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.context.event.EventListener;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.stereotype.Service;

import java.util.Collections;
import java.util.concurrent.CompletableFuture;

@Service
public class MarketDataPublishingServiceImpl implements MarketDataPublishingService {

    private static final Logger log = LoggerFactory.getLogger(MarketDataPublishingServiceImpl.class);

    private final KafkaTickEventPublisher tickPublisher;
    private final TickCustody custody;
    @Value("${marketdata.publishing.max-pending-ticks:65536}")
    private int capacity = 65536;
    @Value("${marketdata.publishing.shutdown-wait-ms:30000}")
    private long shutdownWaitMillis = 30000;

    @jakarta.annotation.PreDestroy
    public void shutdown() { custody.drain(shutdownWaitMillis); }

    @jakarta.annotation.PostConstruct
    void validateCustodyLimits() {
        if (capacity < 1 || shutdownWaitMillis < 0)
            throw new IllegalArgumentException("Invalid tick custody bounds");
    }

    public int pendingTicks() { return custody.pending(); }

    @Override
    public java.util.Optional<TickCustody.Ticket> reserveIdentified(NormalizedTick tick, String traceId) {
        return java.util.Optional.of(custody.reserve(tick, capacity, () -> {
            var provider = liveTickSource();
            if (!provider.name().equals(tick.wireObservation().delivery().provider()))
                throw new IllegalStateException("Unexpected tick owner");
            return envelope(tick, traceId, instanceId + EventMetadata.livePersistenceSuffix(provider), provider);
        }));
    }
    private final KafkaDurableEventPublisher durablePublisher;
    private final MarketEventSchemaRegistry schemaRegistry;
    private final CandleRepository candleRepository;
    private final CanonicalInstrumentIdResolver canonicalIdResolver;
    private final LiveMarketDataProvider liveProvider;
    private final String instanceId;
    private final NumericTraceIdAllocator traceIdAllocator;
    private final KafkaTemplate<String, Object> systemEventKafkaTemplate;
    private final String systemEventsTopic;
    private final HistoricalArchiveEventPublisher historicalArchiveEventPublisher;

    public MarketDataPublishingServiceImpl(
            KafkaTickEventPublisher tickPublisher,
            KafkaDurableEventPublisher durablePublisher,
            MarketEventSchemaRegistry schemaRegistry,
            CandleRepository candleRepository,
            CanonicalInstrumentIdResolver canonicalIdResolver,
            LiveMarketDataProvider liveProvider,
            @Value("${spring.application.name:market-data-service}") String appName,
            NumericTraceIdAllocator traceIdAllocator,
            @Qualifier("durableKafkaTemplate") KafkaTemplate<String, Object> systemEventKafkaTemplate,
            KafkaTopicProperties topicProperties,
            HistoricalArchiveEventPublisher historicalArchiveEventPublisher
    ) {
        this.tickPublisher = tickPublisher;
        this.custody = new TickCustody(tickPublisher);
        this.durablePublisher = durablePublisher;
        this.schemaRegistry = schemaRegistry;
        this.candleRepository = candleRepository;
        this.canonicalIdResolver = canonicalIdResolver;
        this.liveProvider = liveProvider;
        this.instanceId = appName + "-" + System.getenv().getOrDefault("HOSTNAME", "node-1");
        this.traceIdAllocator = traceIdAllocator;
        this.systemEventKafkaTemplate = systemEventKafkaTemplate;
        this.systemEventsTopic = topicProperties.systemEvents();
        this.historicalArchiveEventPublisher = historicalArchiveEventPublisher;
    }

    @Override
    public CompletableFuture<PublishReceipt> publishNormalizedTick(NormalizedTick tick, String traceId) {
        var provider = liveTickSource();
        return tickPublisher.publish(envelope(tick, traceId, instanceId + EventMetadata.livePersistenceSuffix(provider), provider));
    }

    @Override
    public CompletableFuture<PublishReceipt> publishReplayedTick(NormalizedTick tick, String traceId) {
        var replay = envelope(tick, traceId, instanceId, liveProvider.legacySource());
        if (replay.metadata().canonicalInstrumentId() == null)
            throw new IllegalStateException("Missing tick replay identity");
        return tickPublisher.publish(replay);
    }

    @Override
    public CompletableFuture<PublishReceipt> publishPinnedTick(NormalizedTick tick, String traceId, String canonical) {
        var replay = envelope(tick, traceId, instanceId, liveProvider.legacySource());
        if (canonical == null || !canonical.equals(replay.metadata().canonicalInstrumentId()))
            throw new IllegalStateException("Unqualified original tick identity");
        return tickPublisher.publish(replay);
    }

    private ProviderName liveTickSource() {
        if (liveProvider.current() != ProviderName.KITE)
            throw new IllegalStateException("Legacy live tick publication requires Kite selection");
        return ProviderName.KITE;
    }

    private MarketEventEnvelope<NormalizedTick> envelope(NormalizedTick tick, String traceId, String sourceInstance,
                                                        ProviderName provider) {
        var wire = tick.wireObservation();
        if (wire != null && wire.delivery() != null && !provider.name().equals(wire.delivery().provider()))
            throw new IllegalStateException("Foreign tick cannot enter the Kite topic");
        String resolvedTraceId = resolveTraceId(traceId);
        String canonicalId = CanonicalInstrumentIdResolver.captured(canonicalIdResolver, provider, tick).orElse(null);
        EventMetadata metadata = EventMetadata.create(
                EventType.TICK_NORMALIZED,
                tick.instrumentToken(),
                resolvedTraceId,
                sourceInstance,
                canonicalId
        );

        MarketEventEnvelope<NormalizedTick> envelope = new MarketEventEnvelope<>(metadata, tick);
        schemaRegistry.validateOrThrow(envelope);

        return envelope;
    }

    @Override
    public CompletableFuture<PublishReceipt> publishFinalizedCandle(CandleBar candle, String traceId) {
        return publishCandle(candle, traceId, null);
    }

    @Override
    public CompletableFuture<PublishReceipt> publishPinnedCandle(CandleBar bar, String traceId, String canonical) {
        return publishCandle(bar, traceId, java.util.Objects.requireNonNull(canonical));
    }

    private CompletableFuture<PublishReceipt> publishCandle(CandleBar candle, String traceId, String expected) {
        if (!candle.hasCompletionEvidence()) {
            throw new IllegalArgumentException("Final candle requires original closure evidence");
        }
        if (candle.isSynthetic()) {
            throw new IllegalArgumentException("Synthetic candles cannot be published as finalized market data");
        }

        EventType eventType = resolveCandleEventType(candle.timeFrame());
        String resolvedTraceId = resolveTraceId(traceId);
        String canonicalId = CanonicalInstrumentIdResolver.interval(canonicalIdResolver, liveProvider.legacySource(), candle.instrumentToken(),
                            candle.bucketStartTime(), candle.bucketEndTime())
                .orElseThrow(() -> new IllegalStateException("Missing full-interval candle identity"));
        if (expected != null && !expected.equals(canonicalId))
            throw new IllegalStateException("Historical candle identity differs from stored origin");

        EventMetadata metadata = EventMetadata.create(
                eventType,
                candle.instrumentToken(),
                resolvedTraceId,
                instanceId,
                canonicalId
        );

        MarketEventEnvelope<CandleBar> envelope = new MarketEventEnvelope<>(metadata, candle);
        schemaRegistry.validateOrThrow(envelope);

        return durablePublisher.publish(envelope);
    }

    @EventListener
    public void onCandleClosedEvent(CandleBar closedCandle) {
        if (closedCandle == null) {
            return;
        }

        // 1. Persistence-Before-Publication: Persist every candle (1m, 5m, 15m) with its timeframe first.
        // R1.10: for the authoritative 1-minute, non-synthetic candle, durable archival intent is
        // recorded in the SAME database transaction as the candle persistence itself (see
        // CandleRepository#upsertWithArchiveIntent / JdbcCandleRepository), so a failure recording
        // archival intent rolls back the candle write too -- treated identically to any other
        // persistence failure below (publication is aborted; the candle is never silently lost
        // from TimescaleDB, and the in-memory CandleBar is never incorrectly treated as persisted).
        try {
            if (closedCandle.timeFrame() == TimeFrame.ONE_MINUTE && !closedCandle.isSynthetic()) {
                candleRepository.upsertWithArchiveIntent(closedCandle);
            } else {
                candleRepository.upsertBatch(Collections.singletonList(closedCandle));
            }
        } catch (Exception e) {
            log.error("CRITICAL: Failed to persist {} candle for token {} at {}. Aborting Kafka publication to prevent DB/Kafka divergence.",
                    closedCandle.timeFrame().getCode(), closedCandle.instrumentToken(), closedCandle.bucketStartTime(), e);
            return;
        }

        // Keep marked synthetic bars available for local display, but never publish them as live market data.
        if (closedCandle.isSynthetic()) {
            log.warn("Persisted synthetic {} candle for local use; suppressing finalized Kafka publication (token={}, bucket={})",
                    closedCandle.timeFrame().getCode(), closedCandle.instrumentToken(), closedCandle.bucketStartTime());
            return;
        }

        publishFinalizedCandle(closedCandle, null);
    }

    @Override
    public void publishSystemEvent(String eventName, Object payload) {
        log.info("Emitting system market event: {}", eventName);
        ProducerRecord<String, Object> record = new ProducerRecord<>(systemEventsTopic, eventName, payload);
        KafkaTraceHeaders.add(record.headers(), null);
        systemEventKafkaTemplate.send(record)
                .whenComplete((result, ex) -> {
                    if (ex != null) {
                        log.error("Failed to publish system event [{}] to Kafka topic: {}", eventName, systemEventsTopic, ex);
                    }
                });
    }

    private EventType resolveCandleEventType(TimeFrame timeFrame) {
        if (timeFrame == null) {
            return EventType.CANDLE_ONE_MINUTE;
        }
        return switch (timeFrame) {
            case ONE_MINUTE -> EventType.CANDLE_ONE_MINUTE;
            case FIVE_MINUTE -> EventType.CANDLE_FIVE_MINUTE;
            case FIFTEEN_MINUTE -> EventType.CANDLE_FIFTEEN_MINUTE;
            default -> EventType.CANDLE_HIGHER_TIMEFRAME;
        };
    }

    private String resolveTraceId(String traceId) {
        if (NumericTraceIdAllocator.isValid(traceId)) {
            return traceId;
        }
        String activeTraceId = MDC.get(MdcLoggingContext.KEY_TRACE_ID);
        return NumericTraceIdAllocator.isValid(activeTraceId) ? activeTraceId : traceIdAllocator.nextId();
    }
}