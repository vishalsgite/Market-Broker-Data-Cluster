package com.marketdata.normalization.unit;

import com.marketdata.instrument.model.Instrument;
import com.marketdata.normalization.model.PriceScaleSpec;
import org.springframework.stereotype.Component;

import java.math.BigDecimal;
import java.math.RoundingMode;

@Component
public class SegmentPriceUnitConverter implements PriceUnitConverter {

    @Override
    public PriceScaleSpec resolveScaleSpec(Instrument instrument) {
        if (instrument == null || instrument.segment() == null) {
            return PriceScaleSpec.STANDARD_PAISE;
        }

        String segment = instrument.segment().strip().toUpperCase(java.util.Locale.ROOT);
        // Both official v3 SDKs distinguish BCD and NCO from CDS.
        if (segment.startsWith("BCD") || segment.startsWith("NCO")) {
            return new PriceScaleSpec(4, 4, instrument.tickSize());
        }
        if (segment.startsWith("CDS")) {
            return PriceScaleSpec.CURRENCY_DERIVATIVES;
        }

        return new PriceScaleSpec(
                2,
                2,
                instrument.tickSize() != null ? instrument.tickSize() : PriceScaleSpec.STANDARD_PAISE.defaultTickSize()
        );
    }

    @Override
    public BigDecimal toNormalizedPrice(long rawWirePrice, PriceScaleSpec spec) {
        if (rawWirePrice < 0L) throw new IllegalArgumentException("Negative wire price");
        if (rawWirePrice == 0L) {
            return BigDecimal.ZERO.setScale(spec.scale(), RoundingMode.UNNECESSARY);
        }

        // Fast O(1) unscaled conversion without division object allocation
        BigDecimal scaled = BigDecimal.valueOf(rawWirePrice, spec.divisorPowerOfTen());

        if (spec.scale() != spec.divisorPowerOfTen()) {
            return scaled.setScale(spec.scale(), RoundingMode.UNNECESSARY);
        }

        return scaled;
    }

    @Override
    public BigDecimal quantizeToTickSize(BigDecimal price, BigDecimal tickSize, int scale) {
        if (price == null || price.compareTo(BigDecimal.ZERO) <= 0) {
            return BigDecimal.ZERO.setScale(scale, RoundingMode.UNNECESSARY);
        }
        if (tickSize == null || tickSize.compareTo(BigDecimal.ZERO) <= 0) {
            return price.setScale(scale, RoundingMode.HALF_UP);
        }

        // Fast check: If remainder is already 0, return price directly without allocating new BigDecimal
        BigDecimal remainder = price.remainder(tickSize);
        if (remainder.compareTo(BigDecimal.ZERO) == 0) {
            return price;
        }

        BigDecimal steps = price.divide(tickSize, 0, RoundingMode.HALF_UP);
        return steps.multiply(tickSize).setScale(scale, RoundingMode.HALF_UP);
    }
}