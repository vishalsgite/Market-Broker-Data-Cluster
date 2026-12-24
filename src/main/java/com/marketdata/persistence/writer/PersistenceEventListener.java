package com.marketdata.persistence.writer;

import com.marketdata.common.models.QuoteSnapshot;
import com.marketdata.instrument.canonical.CanonicalInstrumentIdResolver;
import com.marketdata.instrument.canonical.LiveMarketDataProvider;
import com.marketdata.instrument.canonical.ProviderName;
import com.marketdata.normalization.model.EnrichedNormalizedEvent;
import com.marketdata.observability.metrics.MarketDataMetricsFacade;
import com.marketdata.persistence.entity.TickEntity;
import com.marketdata.persistence.mapper.PersistenceEntityMapper;
import com.marketdata.normalization.model.TimestampSource;
import org.springframework.context.event.EventListener;
import org.springframework.stereotype.Component;

@Component
public class PersistenceEventListener {

    private final PersistenceEntityMapper mapper;
    private final RedisQuoteCacheWriter quoteCacheWriter;
    private final MarketDataPersistenceWriter persistenceWriter;
    private final CanonicalInstrumentIdResolver canonicalIdResolver;
    private final LiveMarketDataProvider liveProvider;
    private final MarketDataMetricsFacade metricsFacade;

    public PersistenceEventListener(
            PersistenceEntityMapper mapper,
            RedisQuoteCacheWriter quoteCacheWriter,
            MarketDataPersistenceWriter persistenceWriter,
            CanonicalInstrumentIdResolver canonicalIdResolver,
            LiveMarketDataProvider liveProvider,
            MarketDataMetricsFacade metricsFacade
    ) {
        this.mapper = mapper;
        this.quoteCacheWriter = quoteCacheWriter;
        this.persistenceWriter = persistenceWriter;
        this.canonicalIdResolver = canonicalIdResolver;
        this.liveProvider = liveProvider;
        this.metricsFacade = metricsFacade;
    }

    @EventListener
    public void onNormalizedMarketEvent(EnrichedNormalizedEvent event) {
        // E1: count every tick reaching this fan-out stage, so a scheduled reconciliation job
        // can compare it against upstream quality-passed and downstream DB-inserted counts.
        metricsFacade.incrementPersistenceListenerEvents();

        // Phase 4: resolve canonical instrument id once (read-optimized, no per-tick DB/REST
        // call -- same in-memory resolver used for Phase 3 Kafka partitioning) and stamp it
        // onto both persistence targets. The live provider is resolved via LiveMarketDataProvider
        // (single authoritative seam -- see its javadoc), not hardcoded here.
        var owner = liveProvider.current();
        var wire = event.tick().wireObservation();
        // This event type can write a live Kite alias. Foreign traffic has raw custody only.
        boolean authorized = owner == ProviderName.KITE
                && (wire == null || wire.delivery() == null || owner.name().equals(wire.delivery().provider()));
        String canonicalId = authorized
                ? event.admittedCanonical() : null;
        // The admitted event already carries the decision used by the Kafka ticket.
        // Standalone event callers still need a point-in-time lookup.
        if (authorized && canonicalId == null) {
            canonicalId = CanonicalInstrumentIdResolver.captured(canonicalIdResolver, owner, event.tick()).orElse(null);
        }

        // 1. Update L1 + L2 Redis Quote Snapshot Cache
        QuoteSnapshot snapshot = mapper.toQuoteSnapshot(event).withCanonicalInstrumentId(canonicalId);
        if (authorized) quoteCacheWriter.updateQuoteCache(snapshot);

        // 2. Enqueue into lock-free TimescaleDB Micro-Batch Buffer
        TickEntity tickEntity = mapper.toTickEntity(event.tick()).withCanonicalInstrumentId(canonicalId);
        if (canonicalId != null && event.tick().timestampSource() == TimestampSource.EXCHANGE_WIRE
                && event.tick().exchangeTimestamp() != null) {
            tickEntity = tickEntity.withCandleProvider(owner.name());
        }
        persistenceWriter.bufferTickForPersistence(tickEntity);
    }
}