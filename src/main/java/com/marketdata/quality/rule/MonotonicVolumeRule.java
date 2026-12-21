package com.marketdata.quality.rule;

import com.marketdata.common.models.NormalizedTick;
import com.marketdata.quality.model.QualityViolationRecord;
import com.marketdata.quality.model.QualityViolationType;
import com.marketdata.quality.model.TickSanityState;
import com.marketdata.quality.model.ValidationSeverity;
import org.springframework.stereotype.Component;

import java.util.Optional;

@Component
public class MonotonicVolumeRule implements QualityRule {

    @Override
    public String getName() {
        return "MONOTONIC_VOLUME_RULE";
    }

    @Override
    public int getOrder() {
        return 3;
    }

    @Override
    public Optional<QualityViolationRecord> evaluate(NormalizedTick tick, TickSanityState previousState) {
        if (previousState == null || previousState.totalVolume() == null || tick.totalVolume() == null) {
            return Optional.empty(); // Initial state, cannot validate delta
        }

        long currentVolume = tick.totalVolume();
        long prevVolume = previousState.totalVolume();

        if (currentVolume < prevVolume) {
            return Optional.of(new QualityViolationRecord(
                    QualityViolationType.NEGATIVE_VOLUME_DELTA,
                    ValidationSeverity.CRITICAL,
                    getName(),
                    "Cumulative traded volume cannot decrease during the trading day",
                    String.valueOf(currentVolume),
                    ">= " + prevVolume
            ));
        }

        return Optional.empty();
    }
}