package com.marketdata.observation;

import com.marketdata.observation.MarketObservation.*;

import java.math.BigDecimal;
import java.time.Duration;
import java.time.Instant;
import java.util.*;

import static com.marketdata.observation.MarketObservation.Field.*;

/** A bounded projection. Journal replay, not this latest-value map, owns arbitrary historical cuts. */
public final class TemporalMarketState {
    public enum Result { APPLIED, NO_UPDATE, INVALID, FUTURE, LATE, REDELIVERY, REVISION_MISMATCH, VOLUME_DECREASE }
    public enum Eligibility { ELIGIBLE, NO_CUTOFF, UNKNOWN_AUTHORITY, NO_BUDGET, NOT_KNOWN, STALE, WITHDRAWN }

    /** Independent high-water marks survive packets which do not contain that clock. */
    public record Cell(Value value, MarketObservation origin, Instant exchangeFloor, Instant updateFloor) {
        public Cell(Value value, MarketObservation origin) {
            this(value, origin, origin.clocks().exchange(), origin.clocks().providerUpdate());
        }

        static Cell advance(Value value, MarketObservation message, Cell previous) {
            if (previous == null) return new Cell(value, message);
            return new Cell(value, message, max(previous.exchangeFloor, message.clocks().exchange()),
                    max(previous.updateFloor, message.clocks().providerUpdate()));
        }

        private static Instant max(Instant floor, Instant time) {
            return floor == null || (time != null && time.isAfter(floor)) ? time : floor;
        }
        public Eligibility eligibility(Instant cutoff, Duration budget) {
            if (cutoff == null) return Eligibility.NO_CUTOFF;
            var clocks = origin.clocks();
            if (clocks.knownAt().isAfter(cutoff)) return Eligibility.NOT_KNOWN;
            if (value.presence() == Presence.WITHDRAWN) return Eligibility.WITHDRAWN;
            var time = clocks.economic();
            if (time == null) return Eligibility.UNKNOWN_AUTHORITY;
            if (budget == null) return Eligibility.NO_BUDGET;
            if (budget.isNegative()) throw new IllegalArgumentException("Negative age budget");
            return Duration.between(time, cutoff).compareTo(budget) > 0 ? Eligibility.STALE : Eligibility.ELIGIBLE;
        }
        public boolean carriedBy(MarketObservation message) {
            return !origin.delivery().equals(message.delivery());
        }
        public boolean corrected() { return origin.kind() == Kind.CORRECTION; }
    }

    public enum Decision {
        APPLIED, UNCHANGED, MISSING, INVALID, LATE, WITHDRAWN, UNKNOWN_AUTHORITY,
        REVISION_MISMATCH, REJECTED_GROUP, VOLUME_DECREASE, FUTURE
    }

    public record Update(Result result, MarketObservation message, Map<Field, Cell> state,
                         Map<Field, Decision> decisions) {
        public Update {
            state = Map.copyOf(state);
            decisions = Map.copyOf(decisions);
        }

        public Decision decision(Field field) { return decisions.getOrDefault(field, Decision.MISSING); }

        /** A caller without a validated clock and budget cannot qualify an exchange bar. */
        public boolean contributesPrice() { return false; }

        public boolean contributesPrice(Instant cutoff, Duration budget) {
            Cell price = state.get(PRICE);
            if (result != Result.APPLIED || message.scope().role() != Role.LIVE || price == null
                    || price.carriedBy(message) || message.clocks().exchange() == null
                    || price.eligibility(cutoff, budget) != Eligibility.ELIGIBLE) return false;
            return switch (message.kind()) {
                case LAST_PRICE, FULL, QUOTE, INDEX -> true;
                default -> false;
            };
        }
    }

    private enum Group { PRICE_BAR, INTEREST, BOOK, REFERENCE, REVISION }

    private static Group group(MarketObservation m, Field field) {
        if (m.revises() != null) return Group.REVISION;
        return switch (field) {
            case PRICE, VOLUME, LAST_QUANTITY, AVERAGE, HIGH, LOW, OPEN, DAY_CLOSE -> Group.PRICE_BAR;
            case OI, OI_HIGH, OI_LOW -> Group.INTEREST;
            case BIDS, ASKS, BUY_TOTAL, SELL_TOTAL -> Group.BOOK;
            default -> Group.REFERENCE;
        };
    }

    private final int capacity;
    private record Binding(Map<Field, Cell> cells, long admission) {}
    private final Map<Scope, Binding> assigned = new HashMap<>();

    public TemporalMarketState(int capacity) {
        if (capacity <= 0) throw new IllegalArgumentException("Invalid scope capacity");
        this.capacity = capacity;
    }

    public synchronized void assign(Scope scope) {
        if (assigned.containsKey(scope)) return;
        if (assigned.size() >= capacity) throw new IllegalStateException("State capacity reached");
        assigned.put(Objects.requireNonNull(scope), new Binding(Map.of(), 0));
    }

    public synchronized void retire(Scope scope) { assigned.remove(scope); }

    private Binding binding(Scope scope) {
        var current = assigned.get(scope);
        if (current == null) throw new IllegalStateException("Unassigned or retired scope");
        return current;
    }

    public synchronized Map<Field, Cell> latest(Scope scope) { return binding(scope).cells; }

    public synchronized void restore(ObservationJournal journal, Scope scope, Instant cutoff) {
        if (assigned.containsKey(scope)) throw new IllegalStateException("Cannot replace an active binding");
        if (assigned.size() >= capacity) throw new IllegalStateException("State capacity reached");
        var recovered = journal.snapshot(scope, cutoff);
        assigned.put(scope, new Binding(recovered.cells(), recovered.admission()));
    }

    /** Optimistic scope fence. A stale writer must restore before attempting further admissions. */
    public synchronized Update accept(ObservationJournal journal, MarketObservation message) {
        if (org.springframework.transaction.support.TransactionSynchronizationManager.isActualTransactionActive())
            throw new IllegalStateException("State admission requires its own commit boundary");
        Binding prior = binding(message.scope());
        long admission = journal.admit(message, prior.admission);
        if (admission == 0) return duplicate(message, prior.cells);
        var update = reduce(prior.cells, message);
        assigned.put(message.scope(), new Binding(update.state(), admission));
        return update;
    }

    /** In-memory reduction is separate from journal-backed admission. */
    public synchronized Update apply(MarketObservation message) {
        Binding prior = binding(message.scope());
        var update = reduce(prior.cells, message);
        if (update.result == Result.APPLIED)
            assigned.put(message.scope(), new Binding(update.state, -1));
        return update;
    }

    private static Update duplicate(MarketObservation m, Map<Field, Cell> prior) {
        var decisions = new EnumMap<Field, Decision>(Field.class);
        m.fields().keySet().forEach(f -> decisions.put(f, Decision.UNCHANGED));
        return new Update(Result.REDELIVERY, m, prior, decisions);
    }

    static Update reduce(Map<Field, Cell> prior, MarketObservation m) {
        for (var existing : prior.values()) {
            if (existing.origin.delivery().equals(m.delivery())) {
                if (!existing.origin.equals(m)) throw new IllegalStateException("Conflicting delivery evidence");
                return duplicate(m, prior);
            }
        }
        var decisions = new EnumMap<Field, Decision>(Field.class);
        var blocked = EnumSet.noneOf(Group.class);
        boolean range = validRange(m);
        boolean book = validBook(m);
        for (var item : m.fields().entrySet()) {
            Field field = item.getKey();
            Group group = group(m, field);
            Decision decision = assess(prior.get(field), field, item.getValue(), m);
            if (decision != Decision.MISSING && ((!range && (group == Group.PRICE_BAR || group == Group.REVISION))
                    || (!book && (group == Group.BOOK || group == Group.REVISION)))) decision = Decision.INVALID;
            decisions.put(field, decision);
            if (rejects(decision) && group != Group.REFERENCE) blocked.add(group);
        }
        var next = new EnumMap<Field, Cell>(Field.class);
        next.putAll(prior);
        Result result = Result.NO_UPDATE;
        for (var item : decisions.entrySet()) {
            Field field = item.getKey();
            Decision decision = item.getValue();
            if (decision == Decision.MISSING) continue;
            if (rejects(decision)) {
                if (result == Result.NO_UPDATE) result = Result.valueOf(decision.name());
            } else if (blocked.contains(group(m, field))) {
                item.setValue(Decision.REJECTED_GROUP);
            } else {
                next.put(field, Cell.advance(m.fields().get(field), m, prior.get(field)));
                result = Result.APPLIED;
            }
        }
        return new Update(result, m, next, decisions);
    }

    private static boolean rejects(Decision d) {
        return switch (d) {
            case LATE, INVALID, REVISION_MISMATCH, VOLUME_DECREASE, FUTURE -> true;
            default -> false;
        };
    }

    private static boolean regresses(Instant next, Instant floor) {
        return next != null && floor != null && next.isBefore(floor);
    }

    private static Decision assess(Cell previous, Field field, Value value, MarketObservation m) {
        var clocks = m.clocks();
        if (m.kind() == Kind.UNSUPPORTED || !valid(field, value)) return Decision.INVALID;
        if (value instanceof Missing && value.presence() != Presence.WITHDRAWN) return Decision.MISSING;
        if (regresses(clocks.receipt(), clocks.exchange()) || regresses(clocks.receipt(), clocks.providerUpdate()))
            return Decision.FUTURE;
        if (m.revises() != null && (previous == null || !previous.origin.delivery().equals(m.revises())))
            return Decision.REVISION_MISMATCH;
        if (previous != null) {
            var old = previous.origin;
            if (clocks.knownAt().isBefore(old.clocks().knownAt())) return Decision.LATE;
            if (m.revises() == null) {
                if (m.delivery().comparePosition(old.delivery()) <= 0 || clocks.receipt().isBefore(old.clocks().receipt())
                        || regresses(clocks.exchange(), previous.exchangeFloor)
                        || regresses(clocks.providerUpdate(), previous.updateFloor)) return Decision.LATE;
                if (field == VOLUME && previous.value instanceof Scalar baseline
                        && ((Scalar) value).number().compareTo(baseline.number()) < 0) return Decision.VOLUME_DECREASE;
            }
        }
        if (value.presence() == Presence.WITHDRAWN) return Decision.WITHDRAWN;
        return clocks.economic() == null ? Decision.UNKNOWN_AUTHORITY : Decision.APPLIED;
    }

    private static boolean validBook(MarketObservation m) {
        BigDecimal bid = null;
        for (Field field : new Field[]{BIDS, ASKS}) {
            var v = m.fields().get(field);
            if (!(v instanceof Side || v instanceof UnsignedSide)) continue;
            if (!valid(field,v)) return false;
            var prices = v instanceof UnsignedSide u
                    ? u.levels().stream().filter(l -> l.quantity()!=0).map(UnsignedLevel::price).toList()
                    : ((Side)v).levels().stream().filter(l -> l.quantity()!=0).map(l -> l.price()).toList();
            BigDecimal prior = null;
            for (var price : prices) {
                if (price == null || (prior != null && (field == BIDS
                        ? price.compareTo(prior) >= 0 : price.compareTo(prior) <= 0))) return false;
                if (prior == null && field == BIDS) bid = price;
                if (bid != null && field == ASKS && bid.compareTo(price) >= 0) return false;
                prior = price;
            }
        }
        return true;
    }

    private static boolean valid(Field field, Value value) {
        if (value instanceof Missing absence) return absence.presence() != Presence.INVALID;
        if (value instanceof UnsignedSide side)
            return side.levels().stream().allMatch(l -> l.quantity()==0 || l.price().signum()>0);
        if (value instanceof Side side) {
            return side.levels().stream().allMatch(l -> l.quantity() >= 0 && l.orderCount() >= 0
                    && l.price() != null && l.price().signum() >= 0 && (l.quantity() == 0 || l.price().signum() > 0));
        }
        if (!(value instanceof Scalar scalar)) return true;
        BigDecimal n = scalar.number();
        return switch (field) {
            case OI, PRIOR_OI, OI_HIGH, OI_LOW, VOLUME, LAST_QUANTITY, BUY_TOTAL, SELL_TOTAL ->
                    n.signum() >= 0 && n.compareTo(BigDecimal.valueOf(Long.MAX_VALUE)) <= 0
                            && n.stripTrailingZeros().scale() <= 0;
            case INDEX_CHANGE -> n.stripTrailingZeros().scale() <= 0;
            case AVERAGE -> n.signum() >= 0;
            default -> n.signum() > 0;
        };
    }

    private static boolean validRange(MarketObservation m) {
        if (m.fields().get(HIGH) instanceof Scalar high && m.fields().get(LOW) instanceof Scalar low
                && high.number().compareTo(low.number()) < 0) return false;
        for (Field f : new Field[]{OPEN, DAY_CLOSE, PRICE}) {
            if (!(m.fields().get(f) instanceof Scalar s)) continue;
            if (m.fields().get(HIGH) instanceof Scalar high && high.number().compareTo(s.number()) < 0) return false;
            if (m.fields().get(LOW) instanceof Scalar low && low.number().compareTo(s.number()) > 0) return false;
        }
        return true;
    }
}
