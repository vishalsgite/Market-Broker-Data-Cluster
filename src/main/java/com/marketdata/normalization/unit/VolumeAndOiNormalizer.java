package com.marketdata.normalization.unit;

import com.marketdata.ingestion.model.RawTickType;
import org.springframework.stereotype.Component;

@Component
public class VolumeAndOiNormalizer {

    public Integer normalizeLastTradedQuantity(int rawQty, RawTickType tickType) {
        if (tickType == RawTickType.LTP || tickType == RawTickType.INDEX_QUOTE) {
            return null; // Explicitly missing, not zero
        }
        if (rawQty < 0) throw new IllegalArgumentException("Negative or unrepresentable rawQty");
        return rawQty;
    }

    public Long normalizeCumulativeVolume(long rawVolume, RawTickType tickType) {
        if (tickType == RawTickType.LTP || tickType == RawTickType.INDEX_QUOTE) {
            return null; // Explicitly missing
        }
        if (rawVolume < 0) throw new IllegalArgumentException("Negative or unrepresentable rawVolume");
        return rawVolume;
    }

    public Long normalizeOpenInterest(long rawOi, RawTickType tickType) {
        if (tickType != RawTickType.FULL_OI) {
            return null; // Explicitly missing unless it's a FULL_OI packet
        }
        if (rawOi < 0) throw new IllegalArgumentException("Negative or unrepresentable rawOi");
        return rawOi;
    }

    public Integer normalizeOrderBookTotalQuantity(int rawTotalQty, RawTickType tickType) {
        if (tickType == RawTickType.LTP || tickType == RawTickType.INDEX_QUOTE) {
            return null;
        }
        if (rawTotalQty < 0) throw new IllegalArgumentException("Negative or unrepresentable rawTotalQty");
        return rawTotalQty;
    }
}