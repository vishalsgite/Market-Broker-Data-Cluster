package com.marketdata.dhan;

import org.springframework.context.annotation.Condition;
import org.springframework.context.annotation.ConditionContext;
import org.springframework.core.type.AnnotatedTypeMetadata;

/** The legacy financial writer stays Kite in dual acquisition mode. */
final class DhanAcquisition implements Condition {
    @Override public boolean matches(ConditionContext context, AnnotatedTypeMetadata metadata) {
        var env = context.getEnvironment();
        return "DHAN".equalsIgnoreCase(env.getProperty("marketdata.provider.live-selection"))
                || env.getProperty("marketdata.hybrid.enabled", Boolean.class, false);
    }
}
