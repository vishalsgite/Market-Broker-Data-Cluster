package com.marketdata.persistence.mapper;

import com.marketdata.candle.model.CandleBar;
import com.marketdata.common.models.NormalizedTick;
import com.marketdata.common.models.QuoteSnapshot;
import com.marketdata.normalization.model.EnrichedNormalizedEvent;
import com.marketdata.persistence.entity.CandleEntity;
import com.marketdata.persistence.entity.TickEntity;
import com.marketdata.persistence.entity.TickProvenance;
import org.springframework.stereotype.Component;

import java.math.BigDecimal;
import java.math.RoundingMode;
import java.time.Instant;

@Component
public class DefaultPersistenceEntityMapper implements PersistenceEntityMapper {

    private static final BigDecimal HUNDRED = new BigDecimal("100");

    @Override
    public TickEntity toTickEntity(NormalizedTick tick) {
        Instant effectiveEventTime = tick.exchangeTimestamp() != null
                ? tick.exchangeTimestamp()
                : tick.systemIngressTimestamp();

        // Preserve exact nullable semantics: never coerce unavailable fields (null) into 0 or BigDecimal.ZERO
        return new TickEntity(
                null,
                effectiveEventTime,
                tick.systemIngressTimestamp(),
                tick.instrumentToken(),
                tick.lastPrice(),
                tick.lastTradedQuantity(),
                tick.totalVolume(),
                tick.averagePrice(),
                tick.openInterest(),
                tick.oiDayHigh(),
                tick.oiDayLow(),
                tick.totalBuyQuantity(),
                tick.totalSellQuantity(),
                tick.exchangeTimestamp(),
                tick.lastTradedTimestamp(),
                tick.marketDepth(),
                null, null, new TickProvenance(tick.systemIngressTimestamp(), tick.exchangeTimestamp(),
                        tick.timestampSource(), tick.wireObservation())
        );
    }

    @Override
    public CandleEntity toCandleEntity(CandleBar bar) {
        return new CandleEntity(
                bar.bucketStartTime(),
                bar.instrumentToken(),
                bar.open(),
                bar.high(),
                bar.low(),
                bar.close(),
                bar.volume(),
                bar.openInterest(),
                bar.tickCount(),
                bar.isClosed()
        );
    }

    @Override
    public QuoteSnapshot toQuoteSnapshot(EnrichedNormalizedEvent event) {
        NormalizedTick tick = event.tick();
        BigDecimal prevClose = event.previousClose();
        BigDecimal changePercent = null;

        if (prevClose != null && prevClose.compareTo(BigDecimal.ZERO) > 0) {
            changePercent = tick.lastPrice()
                    .subtract(prevClose)
                    .divide(prevClose, 4, RoundingMode.HALF_UP)
                    .multiply(HUNDRED)
                    .setScale(2, RoundingMode.HALF_UP);
        }

        // Preserve null for volume and openInterest when unavailable (e.g., spot indices or LTP packets)
        var instrument = event.context().instrument();
        var wire = tick.wireObservation();
        boolean bound = instrument != null && instrument.isActive() && wire != null
                && tick.instrumentToken() == instrument.instrumentToken()
                && instrument.versionId() != null && instrument.versionId().equals(wire.masterVersion());
        return new QuoteSnapshot(
                tick.instrumentToken(),
                tick.lastPrice(),
                changePercent,
                tick.totalVolume(),
                tick.openInterest(),
                event.dayHigh(),
                event.dayLow(),
                event.dayOpen(),
                prevClose,
                tick.systemIngressTimestamp(), null,
                new QuoteSnapshot.Evidence(tick.wireObservation() == null ? null : tick.wireObservation().masterVersion(),
                        tick.exchangeTimestamp(), tick.timestampSource(),
                        tick.wireObservation() == null ? null : tick.wireObservation().delivery(),
                        tick.wireObservation() == null ? null : tick.wireObservation().fields().indexChangeRaw(),
                        null, false, bound ? instrument.exchange() : null, bound ? instrument.segment() : null), null
        );
    }
}