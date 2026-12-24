package com.marketdata.dhan;

import com.marketdata.instrument.model.InstrumentType;
import com.marketdata.instrument.resolver.InstrumentResolver;
import com.marketdata.subscription.model.*;
import com.marketdata.subscription.selection.SubscriptionTier;
import com.marketdata.subscription.strategy.SubscriptionStrategy;
import org.springframework.boot.autoconfigure.condition.ConditionalOnProperty;
import org.springframework.jdbc.core.namedparam.NamedParameterJdbcTemplate;
import org.springframework.stereotype.Component;

import java.util.*;

/** Use the versioned constituent list for both planners. Resolve NSE in the applied
 * vintage even when an identically named BSE listing makes a symbol ambiguous. */
@Component
@ConditionalOnProperty(name="marketdata.hybrid.enabled",havingValue="true")
public record HybridConstituents(HybridPolicy policy,DhanSettings settings,InstrumentResolver resolver,
                                 NamedParameterJdbcTemplate db) implements SubscriptionStrategy {
    @Override public String getStrategyName() { return "HYBRID_CONSTITUENT"; }
    @Override public boolean isEnabled() {
        return !settings.constituents().isEmpty()
                && policy.rules().stream().anyMatch(r -> r.group()==HybridPolicy.Group.EQUITY);
    }
    @Override public Set<SubscriptionTarget> resolveTargets() {
        if (!isEnabled()) return Set.of();
        var version=resolver.getActiveMasterVersion();
        if (version==null) return Set.of();
        var tokens=db.queryForList("""
                SELECT min(instrument_token) FROM kite_contract_vintage
                WHERE version_id=:version AND instrument_class='EQUITY' AND valid_to IS NULL
                  AND available_at<=statement_timestamp() AND exchange='NSE' AND segment='NSE'
                  AND trading_symbol IN (:symbols)
                GROUP BY trading_symbol HAVING count(*)=1 ORDER BY trading_symbol
                """,Map.of("version",version,"symbols",settings.constituents()),Long.class);
        var targets=new LinkedHashSet<SubscriptionTarget>();
        for (long token:tokens) {
            resolver.resolveByToken(token)
                    .filter(i -> i.isActive() && i.versionId().equals(version) && i.instrumentType()==InstrumentType.EQ
                            && "NSE".equals(i.exchange()) && "NSE".equals(i.segment())
                            && settings.constituents().contains(i.tradingSymbol()))
                    .ifPresent(i -> targets.add(SubscriptionTarget.fromInstrument(i,SubscriptionMode.FULL,
                            SubscriptionPriority.EXTENDED_COVERAGE,getStrategyName(),SubscriptionTier.T2_EXTENDED)));
        }
        return targets;
    }
}
