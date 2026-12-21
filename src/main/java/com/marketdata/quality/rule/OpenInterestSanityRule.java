package com.marketdata.quality.rule;

import com.marketdata.common.models.NormalizedTick;
import com.marketdata.quality.model.QualityViolationRecord;
import com.marketdata.quality.model.QualityViolationType;
import com.marketdata.quality.model.TickSanityState;
import com.marketdata.quality.model.ValidationSeverity;
import org.springframework.stereotype.Component;

import java.util.Optional;

@Component
public class OpenInterestSanityRule implements QualityRule {

    @Override
    public String getName() {
        return "OPEN_INTEREST_SANITY_RULE";
    }

    @Override
    public int getOrder() {
        return 5;
    }

    @Override
    public Optional<QualityViolationRecord> evaluate(NormalizedTick tick, TickSanityState previousState) {
        // R13 fix: Open Interest must never be negative; reject regardless of prior state.
        if (tick.openInterest() != null && tick.openInterest() < 0) {
            return Optional.of(new QualityViolationRecord(
                    QualityViolationType.NEGATIVE_OPEN_INTEREST,
                    ValidationSeverity.CRITICAL,
                    getName(),
                    "Open Interest must not be negative",
                    String.valueOf(tick.openInterest()),
                    ">= 0"
            ));
        }

        if (previousState == null || previousState.openInterest() == null || tick.openInterest() == null) {
            return Optional.empty();
        }

        long prevOi = previousState.openInterest();
        long currentOi = tick.openInterest();

        // If an actively traded contract suddenly reports exact 0 OI mid-day
        if (prevOi > 100000 && currentOi == 0) {
            return Optional.of(new QualityViolationRecord(
                    QualityViolationType.ANOMALOUS_OI_COLLAPSE,
                    ValidationSeverity.WARNING,
                    getName(),
                    "Active derivative contract suddenly collapsed to 0 Open Interest",
                    "0",
                    "> " + prevOi
            ));
        }

        return Optional.empty();
    }
}