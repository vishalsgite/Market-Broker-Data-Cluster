package com.marketdata.normalization.mapper;

import com.marketdata.common.models.DepthEntry;
import com.marketdata.common.models.OrderBookDepth;
import com.marketdata.ingestion.model.RawDepthLevel;
import com.marketdata.ingestion.model.RawMarketDepth;
import com.marketdata.normalization.model.PriceScaleSpec;
import com.marketdata.normalization.unit.PriceUnitConverter;
import org.springframework.stereotype.Component;

import java.math.BigDecimal;

@Component
public class DepthNormalizationMapper {

    private final PriceUnitConverter priceConverter;

    public DepthNormalizationMapper(PriceUnitConverter priceConverter) {
        this.priceConverter = priceConverter;
    }

    public OrderBookDepth mapDepth(RawMarketDepth rawDepth, PriceScaleSpec scaleSpec) {
        if (rawDepth == null) {
            return null;
        }

        DepthEntry[] normalizedBids = mapLevels(rawDepth.buyLevels(), scaleSpec);
        DepthEntry[] normalizedAsks = mapLevels(rawDepth.sellLevels(), scaleSpec);

        return new OrderBookDepth(normalizedBids, normalizedAsks);
    }

    private DepthEntry[] mapLevels(RawDepthLevel[] rawLevels, PriceScaleSpec scaleSpec) {
        DepthEntry[] entries = new DepthEntry[5];
        if (rawLevels == null) {
            for (int i = 0; i < 5; i++) {
                entries[i] = DepthEntry.EMPTY;
            }
            return entries;
        }

        int limit = Math.min(rawLevels.length, 5);
        for (int i = 0; i < limit; i++) {
            RawDepthLevel raw = rawLevels[i];
            if (raw != null && (raw.quantity() < 0 || raw.priceInPaise() < 0 || raw.orders() < 0)) {
                throw new IllegalArgumentException("Negative or unrepresentable depth field at rank " + (i + 1));
            }
            if (raw == null || (raw.quantity() == 0 && raw.priceInPaise() == 0 && raw.orders() == 0)) {
                entries[i] = DepthEntry.EMPTY;
            } else {
                BigDecimal levelPrice = priceConverter.toNormalizedPrice(raw.priceInPaise(), scaleSpec);
                entries[i] = new DepthEntry(
                        raw.quantity(),
                        levelPrice,
                        raw.orders()
                );
            }
        }

        for (int i = limit; i < 5; i++) {
            entries[i] = DepthEntry.EMPTY;
        }

        return entries;
    }
}