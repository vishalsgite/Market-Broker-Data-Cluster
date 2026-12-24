package com.marketdata.dhan;

import com.marketdata.instrument.canonical.*;
import org.springframework.boot.context.properties.ConfigurationProperties;
import org.springframework.boot.context.properties.bind.DefaultValue;
import java.time.Duration;
import java.util.*;

/** Scoped grants for a current reference read. No rule grants event or candle authority. */
@ConfigurationProperties(value="marketdata.hybrid", ignoreUnknownFields=false)
public record HybridPolicy(boolean enabled, String version, String approval, String kiteSpot,
                           String kiteContext, boolean compare,
                           @DefaultValue("PT10S") Duration transitionDelay, List<Rule> rules) {
    public enum Group { SPOT, CONTEXT, EQUITY, FUTURE, CALL, PUT }
    public enum Source { KITE, DHAN }
    public enum Book { NONE, KITE5, DHAN5, ASSIGNED }
    public record Rule(Group group, Source price, Source volume, Source oi, Source day,
                       @DefaultValue("NONE") Book depth, Duration freshness, boolean priceFallback) {
        public Rule {
            boolean index = group == Group.SPOT || group == Group.CONTEXT;
            if (group == null || price == null || depth == null || !positive(freshness)
                    || index && (depth != Book.NONE || volume != null || priceFallback)
                    || (index || group == Group.EQUITY) && oi != null
                    || day == Source.DHAN && index)
                throw new IllegalArgumentException("Unsupported hybrid grant for " + group);
        }
    }
    private static boolean positive(Duration t) {
        return t != null && t.isPositive() && t.compareTo(Duration.ofDays(1)) < 0;
    }

    public HybridPolicy {
        rules = rules == null ? List.of() : List.copyOf(rules);
        if (enabled && (version == null || version.isBlank() || approval == null || approval.isBlank()
                || !positive(transitionDelay) || rules.isEmpty()
                || Objects.equals(kiteSpot,kiteContext) && kiteSpot != null
                || rules.stream().map(Rule::group).distinct().count()!=rules.size()
                || rules.stream().anyMatch(r -> r.group == Group.SPOT && blank(kiteSpot)
                                             || r.group == Group.CONTEXT && blank(kiteContext))))
            throw new IllegalArgumentException("Hybrid requires a version, approval and unambiguous instrument grants");
    }

    private static boolean blank(String s) { return s == null || s.isBlank(); }

    void validate(DhanSettings settings,com.marketdata.config.application.ApplicationProperties.DhanSubscriptionMode mode) {
        for (var rule:rules) {
            boolean needsDhan = rule.price==Source.DHAN || rule.priceFallback || rule.day==Source.DHAN
                    || rule.oi==Source.DHAN || rule.volume==Source.DHAN || rule.depth==Book.DHAN5 || rule.depth==Book.ASSIGNED;
            if (!needsDhan) continue;
            boolean roster = switch(rule.group) {
                case SPOT -> !blank(settings.spot());
                case CONTEXT -> !blank(settings.context());
                case EQUITY -> !settings.constituents().isEmpty();
                case FUTURE -> settings.futures()>0;
                case CALL,PUT -> settings.options();
            };
            if (!roster || rule.depth==Book.ASSIGNED && settings.depth20().isEmpty() && settings.depth200().isEmpty()
                    || rule.depth==Book.DHAN5 && !mode.name().equals("FULL") && !settings.standaloneDepth()
                    || mode.name().equals("TICKER") && (rule.volume==Source.DHAN || rule.oi==Source.DHAN || rule.day==Source.DHAN))
                throw new IllegalArgumentException("Dhan subscriptions cannot satisfy " + rule.group);
        }
    }
    Rule rule(CanonicalInstrument instrument, DhanSettings scope) {
        var symbol = instrument.tradingSymbol();
        Group group = switch (instrument.instrumentClass()) {
            case INDEX -> !"NSE".equals(instrument.exchange()) || !"INDICES".equals(instrument.segment()) ? null
                    : symbol.equals(kiteSpot) ? Group.SPOT : symbol.equals(kiteContext) ? Group.CONTEXT : null;
            case EQUITY -> "NSE".equals(instrument.exchange()) && "NSE".equals(instrument.segment())
                    && scope.constituents().contains(symbol) ? Group.EQUITY : null;
            case FUTURE -> "NFO".equals(instrument.exchange()) && "NFO-FUT".equals(instrument.segment())
                    && instrument.expiryDate()!=null && scope.underlying().equals(instrument.underlying()) ? Group.FUTURE : null;
            case OPTION -> "NFO".equals(instrument.exchange()) && "NFO-OPT".equals(instrument.segment())
                    && scope.underlying().equals(instrument.underlying()) && instrument.expiryDate()!=null
                    && instrument.strikePrice()!=null && instrument.optionType()!=null
                    ? switch (instrument.optionType()) { case CE -> Group.CALL; case PE -> Group.PUT; } : null;
        };
        return rules.stream().filter(r -> r.group == group).findFirst().orElse(null);
    }
}
