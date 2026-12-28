package com.marketdata.dhan;

import com.marketdata.observation.Delivery;
import com.marketdata.observation.MarketObservation;
import com.marketdata.observation.MarketObservation.*;
import java.math.BigDecimal;
import java.time.*;
import java.util.*;
import static com.marketdata.dhan.HybridPolicy.*;
import static com.marketdata.observation.MarketObservation.Field.*;

/** Current display/reference selection. A read is never a trade, increment or candle input. */
final class HybridSelection {
    private HybridSelection() {}
    enum Product { PRICE, VOLUME, OI, DAY, BOOK }
    record Inputs(String baseline, List<MarketObservation> observations,Instant start) {
        Inputs(String baseline,List<MarketObservation> observations) { this(baseline,observations,Instant.MIN); }
        static final Inputs EMPTY = new Inputs("",List.of());
    }
    record Mark(Source source, String baseline, Delivery delivery, Instant receipt, Instant exchange,
                Instant trade, BigDecimal number, boolean baselineStart) {}
    record State(String version, long gateway, Source using, Instant waitingSince, Map<Product,Mark> floors) {
        static final State EMPTY = new State("",0,null,null,Map.of());
    }
    record Pick(Source source, String unit, String clock, Instant expiresAt, Scope scope, Delivery delivery,
                Clocks clocks, Map<Field,Value> fields) {
        BigDecimal number(Field field) { return fields.get(field) instanceof Scalar s ? s.number() : null; }
    }
    record Result(State next, Map<Product,Pick> selected, Map<Product,String> withheld,
                  String priceStatus, Map<Source,String> priceAssessment, String volumeStatus,
                  Map<Source,Pick> comparison, String comparisonStatus) {}

    private static boolean active(Instant t, Instant now, Duration ttl) {
        return t!=null && !t.isAfter(now) && now.isBefore(t.plus(ttl));
    }

    private static boolean follows(Mark old, Delivery delivery, Clocks clocks) {
        if (old==null || old.delivery.equals(delivery)) return true;
        if (clocks.receipt().isBefore(old.receipt)) return false;
        if (old.delivery.provider().equals(delivery.provider()) && old.delivery.generation().equals(delivery.generation()))
            return delivery.comparePosition(old.delivery)>0;
        return clocks.receipt().isAfter(old.receipt);
    }

    private static boolean comparableSwitch(Mark old, Pick next) {
        // Only last-trade vs last-trade. Never substitute an exchange or ingress clock.
        var trade = next.clocks.lastTrade();
        return old.trade!=null && trade!=null && (trade.isAfter(old.trade)
                || trade.equals(old.trade) && old.number.compareTo(next.number(PRICE))==0);
    }

    private static Pick find(Product product, Source source, Inputs input, Mark old,
                             Rule rule, Instant now, Map<Product,String> reasons) {
        if (source==null) return null;
        reasons.put(product,"NO_QUALIFIED_OBSERVATION");
        boolean price = product==Product.PRICE;
        // A later receipt can carry an older trade and a new snapshot. Only price
        // competes on the last-trade clock. Preserve the original clocks on every pick.
        Instant latestTrade = price && source==Source.DHAN ? input.observations.stream()
                .filter(m -> m.fields().containsKey(PRICE))
                .map(MarketObservation::clocks)
                .filter(c -> !c.knownAt().isAfter(now) && c.lastTrade()!=null && !c.lastTrade().isAfter(c.receipt()))
                .map(MarketObservation.Clocks::lastTrade)
                .max(Comparator.naturalOrder()).orElse(null) : null;
        for (var m : input.observations) {
            var c = m.clocks();
            var fields = m.fields();
            Field required = switch (product) {
                case PRICE -> PRICE;
                case VOLUME -> VOLUME;
                case OI -> OI;
                case DAY -> OPEN;
                case BOOK -> BIDS;
            };
            if (!fields.containsKey(required) || fields.get(required) instanceof Missing miss
                    && (miss.presence()==Presence.ABSENT_BY_MODE || miss.presence()==Presence.NOT_APPLICABLE)) continue;
            // Even a tie on trade time must be possible at this packet's own receipt.
            if (latestTrade!=null && (!latestTrade.equals(c.lastTrade()) || latestTrade.isAfter(c.receipt()))) continue;
            if (price && c.lastTrade()!=null && c.lastTrade().isBefore(input.start)) {
                reasons.put(product,"BEFORE_CONTINUOUS_SESSION");
                return null;
            }
            if (!active(c.receipt(),now,rule.freshness()) || c.knownAt().isAfter(now)) {
                reasons.put(product,"STALE_OR_NOT_KNOWN");
                return null;
            }
            if (!follows(old,m.delivery(),c)) {
                reasons.put(product,"POSITION_REGRESSION");
                return null;
            }
            Instant economic = c.economic();
            if (price && economic==null) economic=c.lastTrade();
            if (price && (economic==null || source==Source.KITE && c.exchange()==null)
                    || economic!=null && (economic.isAfter(c.receipt()) || !active(economic,now,rule.freshness()))
                    || price && c.lastTrade()!=null && c.lastTrade().isAfter(c.receipt())) {
                reasons.put(product,"CLOCK_UNAVAILABLE_OR_STALE");
                // A sparse packet without an economic clock cannot replace the previous priced snapshot.
                if (economic==null && price) continue;
                return null;
            }
            if (old!=null && (c.exchange()!=null && old.exchange!=null && c.exchange().isBefore(old.exchange)
                    || price && old.trade!=null && (c.lastTrade()==null || c.lastTrade().isBefore(old.trade))
                    || price && source==Source.KITE && old.exchange!=null && c.exchange()==null)) {
                reasons.put(product,"ECONOMIC_REGRESSION");
                return null;
            }
            var selected = new EnumMap<Field,Value>(Field.class);
            var members = switch (product) {
                case PRICE -> List.of(PRICE);
                case VOLUME -> List.of(VOLUME);
                case OI -> List.of(OI);
                case DAY -> List.of(OPEN,HIGH,LOW,source==Source.KITE ? PRIOR_CLOSE : DAY_CLOSE);
                case BOOK -> List.of(BIDS,ASKS);
            };
            for (var f : members) {
                var value = fields.get(f);
                if (value==null || value instanceof Missing || value instanceof Scalar s
                        && (s.number().signum()<0 || s.number().signum()==0 && f!=OI && f!=VOLUME)) {
                    reasons.put(product,"INCOMPLETE_OR_INVALID");
                    return null;
                }
                selected.put(f,value);
            }
            if (product==Product.DAY && (((Scalar)fields.get(HIGH)).number().compareTo(((Scalar)fields.get(OPEN)).number())<0
                    || ((Scalar)fields.get(LOW)).number().compareTo(((Scalar)fields.get(OPEN)).number())>0)) {
                reasons.put(product,"INVALID_RANGE");
                return null;
            }
            if (product==Product.BOOK && !completeBook(selected,5)) {
                reasons.put(product,"PARTIAL_OR_INVALID_BOOK");
                return null;
            }
            var unit = switch (product) {
                case PRICE,DAY -> rule.group()==Group.SPOT || rule.group()==Group.CONTEXT ? "INDEX_POINTS" : "INR";
                case VOLUME -> "PROVIDER_CUMULATIVE_UNITS";
                case OI -> "PROVIDER_SNAPSHOT_UNITS";
                case BOOK -> "INR_PROVIDER_QUANTITY_ORDERS";
            };
            // LTT bounds a price. It does not timestamp an OI or book update.
            var freshnessBound = economic==null ? c.receipt() : economic;
            var pick = new Pick(source, unit, c.exchange()!=null ? "EXCHANGE"
                    : c.providerUpdate()!=null ? "PROVIDER_UPDATE" : price ? "LAST_TRADE" : "RECEIPT_ONLY",
                    freshnessBound.plus(rule.freshness()),m.scope(),m.delivery(),c,selected);
            if (price && old!=null && old.source!=source && (!comparableSwitch(old,pick)
                    || !active(c.lastTrade(),now,rule.freshness()))) {
                reasons.put(product,"NO_COMMON_TRADE_BOUND");
                return null;
            }
            reasons.remove(product);
            return pick;
        }
        return null;
    }

    private static boolean completeBook(Map<Field,Value> fields, int n) {
        BigDecimal bid = null;
        for (var side : List.of(BIDS,ASKS)) {
            var v = fields.get(side);
            var levels = v instanceof UnsignedSide u ? u.levels() : ((Side)v).levels().stream()
                    .map(x -> new UnsignedLevel(x.quantity(),x.price(),x.orderCount())).toList();
            if (levels.size()!=n) return false;
            BigDecimal previous = null;
            for (var l : levels) {
                if (l.quantity()==0 || l.price().signum()<=0 || previous!=null && (side==BIDS
                        ? previous.compareTo(l.price())<=0 : previous.compareTo(l.price())>=0)) return false;
                if (previous==null && side==BIDS) bid=l.price();
                if (side==ASKS && bid.compareTo(l.price())>=0) return false;
                previous=l.price();
            }
        }
        return true;
    }

    static Result decide(HybridPolicy policy, Rule rule, Instant now, long gateway, State old,
                         Inputs kite, Inputs dhan) {
        var inputs = Map.of(Source.KITE,kite,Source.DHAN,dhan);
        var floors = new EnumMap<Product,Mark>(Product.class);
        floors.putAll(old.floors);
        var selected = new EnumMap<Product,Pick>(Product.class);
        var reasons = new EnumMap<Product,String>(Product.class);
        var primary = rule.price();
        var secondary = primary==Source.KITE ? Source.DHAN : Source.KITE;
        var floor = floors.get(Product.PRICE);
        var preferred = find(Product.PRICE,primary,inputs.get(primary),floor,rule,now,reasons);
        var alternateReasons = new EnumMap<Product,String>(Product.class);
        var alternative = rule.priceFallback() && floor!=null
                ? find(Product.PRICE,secondary,inputs.get(secondary),floor,rule,now,alternateReasons) : null;
        boolean same = old.gateway==gateway && old.version.equals(policy.version());
        var using = same && old.using!=null ? old.using : primary;
        Instant waiting = same ? old.waitingSince : null;
        String status = using==primary ? "PRIMARY" : "FALLBACK";
        if (rule.priceFallback() && (using==primary ? preferred==null : preferred!=null)) {
            if (waiting==null || now.isBefore(waiting)) waiting=now;
            var next = using==primary ? alternative : preferred;
            // An alternate must have been observed since the outage. A returning primary
            // already has to beat the fallback receipt and trade floors. Requiring yet
            // another tick after that read can strand an otherwise fresh quiet contract.
            if (!now.isBefore(waiting.plus(policy.transitionDelay())) && next!=null
                    && (using==secondary || !next.clocks.receipt().isBefore(waiting))) {
                using = next.source;
                waiting = null;
                status = using==primary ? "RESTORED" : "FALLBACK";
            } else status = using==primary ? "FALLBACK_PENDING" : "RESTORE_PENDING";
        } else waiting=null;
        var price = using==primary ? preferred : alternative;
        var assessment = new EnumMap<Source,String>(Source.class);
        assessment.put(primary,preferred!=null ? "QUALIFIED_PRIMARY" : reasons.get(Product.PRICE));
        assessment.put(secondary,!rule.priceFallback() ? "NO_SWITCH_GRANT"
                : using==primary && preferred!=null ? "PRIMARY_AVAILABLE" : floor==null ? "NO_PRIOR_BASELINE"
                : alternative!=null ? "QUALIFIED_ALTERNATE" : alternateReasons.get(Product.PRICE));
        if (price!=null) {
            selected.put(Product.PRICE,price);
            reasons.remove(Product.PRICE);
        } else if (using==secondary) reasons.putAll(alternateReasons);
        if (price==null && !reasons.containsKey(Product.PRICE)) reasons.put(Product.PRICE,"NO_AUTHORITY");

        String volumeStatus = "UNAVAILABLE";
        for (var product : List.of(Product.VOLUME,Product.OI,Product.DAY,Product.BOOK)) {
            Source source = switch (product) {
                case VOLUME -> rule.volume();
                case OI -> rule.oi();
                case DAY -> rule.day();
                case BOOK -> switch (rule.depth()) {
                    case KITE5 -> Source.KITE;
                    case DHAN5 -> Source.DHAN;
                    default -> null;
                };
                default -> throw new IllegalStateException();
            };
            if (source==null) continue;
            var prior = floors.get(product);
            var input = inputs.get(source);
            var choice = find(product,source,input,prior,rule,now,reasons);
            if (choice==null) continue;
            if (product==Product.VOLUME) {
                if (prior!=null && prior.source==source && choice.number(VOLUME).compareTo(prior.number)<0) {
                    reasons.put(product,"UNEXPLAINED_COUNTER_DECREASE");
                    continue;
                }
                volumeStatus = !same || prior==null || prior.source!=source || !input.baseline.equals(prior.baseline)
                        || prior.delivery.equals(choice.delivery) && prior.baselineStart
                        ? "NEW_BASELINE" : "CUMULATIVE_ONLY";
            }
            selected.put(product,choice);
        }
        boolean baselineStart = volumeStatus.equals("NEW_BASELINE");
        selected.forEach((p,v) -> {
            var prior = floors.get(p);
            var exchange = v.clocks.exchange();
            var trade = v.clocks.lastTrade();
            floors.put(p,new Mark(v.source,inputs.get(v.source).baseline,v.delivery,v.clocks.receipt(),
                    exchange==null && prior!=null ? prior.exchange : exchange,
                    p!=Product.PRICE ? null : trade==null && prior!=null ? prior.trade : trade,
                    p==Product.PRICE ? v.number(PRICE) : p==Product.VOLUME ? v.number(VOLUME) : v.number(OI),
                    p==Product.VOLUME && baselineStart));
        });

        var comparison = new EnumMap<Source,Pick>(Source.class);
        if (policy.compare()) inputs.forEach((source,data) -> {
            var candidate = find(Product.PRICE,source,data,null,rule,now,new EnumMap<>(Product.class));
            if (candidate!=null) comparison.put(source,candidate);
        });
        String comparisonStatus = !policy.compare() ? "DISABLED" : comparison.size()!=2 ? "INCOMPLETE"
                : comparison.get(primary).number(PRICE).compareTo(comparison.get(secondary).number(PRICE))==0
                ? "EQUAL_VALUE_ONLY" : "DIFFERENT_SNAPSHOTS";
        return new Result(new State(policy.version(),gateway,using,waiting,floors),selected,reasons,
                status,assessment,volumeStatus,comparison,comparisonStatus);
    }
}
