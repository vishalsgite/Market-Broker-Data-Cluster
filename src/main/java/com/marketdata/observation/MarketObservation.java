package com.marketdata.observation;

import com.fasterxml.jackson.annotation.JsonSubTypes;
import com.fasterxml.jackson.annotation.JsonTypeInfo;
import com.marketdata.common.models.DepthEntry;

import java.math.BigDecimal;
import java.time.Instant;
import java.time.LocalDate;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.Set;
import java.util.UUID;

/** An internal message, never a replacement for the normalized tick topic. */
public record MarketObservation(Scope scope, Delivery delivery, Kind kind, String shape,
                                Clocks clocks, Map<Field, Value> fields, Delivery revises) {
    public enum Role { LIVE, SHADOW, HISTORICAL }
    public enum Kind {
        LAST_PRICE, QUOTE, FULL, INDEX, OI_ONLY, PREVIOUS_CLOSE, PREVIOUS_OI, DEPTH, STATUS,
        AUCTION, OPTION_CHAIN, HISTORICAL, CORRECTION, WITHDRAWAL, UNSUPPORTED, OHLC
    }
    public enum Field {
        PRICE, LAST_QUANTITY, AVERAGE, OPEN, HIGH, LOW, DAY_CLOSE, PRIOR_CLOSE, SETTLEMENT,
        VOLUME, BUY_TOTAL, SELL_TOTAL, OI, PRIOR_OI, OI_HIGH, OI_LOW, INDEX_CHANGE,
        BIDS, ASKS, MARKET_STATUS, INDICATION, CHAIN, REASON
    }
    public enum Presence {
        PRESENT, PRESENT_ZERO, ABSENT_BY_MODE, NOT_APPLICABLE, PROVIDER_UNAVAILABLE,
        UNKNOWN, INVALID, WITHDRAWN
    }

    /** Session supplied by the effective calendar. Canonical identity refers to the exact contract. */
    public record Scope(String provider, UUID generation, String venue, String segment, long securityId,
                        UUID canonical, UUID master, LocalDate session, Role role) {
        public Scope {
            if (provider.isBlank() || venue.isBlank() || segment.isBlank() || securityId <= 0)
                throw new IllegalArgumentException("Incomplete instrument authority");
            Objects.requireNonNull(generation);
            Objects.requireNonNull(canonical);
            Objects.requireNonNull(master);
            Objects.requireNonNull(session);
            Objects.requireNonNull(role);
        }
    }

    /** knownAt is the supplied availability boundary for this state, never inferred from LTT. */
    public record Clocks(Instant receipt, Instant knownAt, Instant exchange, Instant providerUpdate,
                         Instant lastTrade) {
        public Clocks {
            if (knownAt.isBefore(receipt)) throw new IllegalArgumentException("Availability precedes receipt");
        }
        public Instant economic() {
            return exchange != null ? exchange : providerUpdate;
        }
    }

    @JsonTypeInfo(use = JsonTypeInfo.Id.NAME, property = "type")
    @JsonSubTypes({
        @JsonSubTypes.Type(value = Scalar.class, name = "number"),
        @JsonSubTypes.Type(value = Side.class, name = "side"),
        @JsonSubTypes.Type(value = UnsignedSide.class, name = "side-u32"),
        @JsonSubTypes.Type(value = Text.class, name = "text"),
        @JsonSubTypes.Type(value = Missing.class, name = "missing")
    })
    public sealed interface Value permits Scalar, Side, UnsignedSide, Text, Missing {
        default Presence presence() { return Presence.PRESENT; }
    }
    public record Scalar(BigDecimal number) implements Value {
        public Scalar { Objects.requireNonNull(number); }
        public Presence presence() { return number.signum() == 0 ? Presence.PRESENT_ZERO : Presence.PRESENT; }
    }
    public record Side(List<DepthEntry> levels) implements Value {
        public Side { levels = List.copyOf(levels); }
    }
    /** Dhan FULL uses uint32. Keep the legacy int32 side type for compatible frames. */
    public record UnsignedLevel(long quantity, BigDecimal price, int orderCount) {
        public UnsignedLevel {
            if (quantity < 0 || quantity > 0xffff_ffffL || price.signum()<0 || orderCount<0 || orderCount>65535)
                throw new IllegalArgumentException("Invalid depth entry");
        }
    }
    public record UnsignedSide(List<UnsignedLevel> levels) implements Value {
        public UnsignedSide { levels = List.copyOf(levels); }
    }
    public record Text(String value) implements Value {
        public Text { if (value.isBlank()) throw new IllegalArgumentException("Empty observation"); }
    }
    public record Missing(Presence presence, String reason) implements Value {
        public Missing {
            if (presence == Presence.PRESENT || presence == Presence.PRESENT_ZERO || reason.isBlank())
                throw new IllegalArgumentException("Invalid absence");
            Objects.requireNonNull(presence);
        }
    }

    public MarketObservation {
        Objects.requireNonNull(clocks);
        fields = Map.copyOf(fields);
        if (!scope.provider.equals(delivery.provider()) || !scope.generation.equals(delivery.generation())
                || shape.isBlank() || fields.isEmpty()) throw new IllegalArgumentException("Invalid origin or shape");
        boolean revision = kind == Kind.CORRECTION || kind == Kind.WITHDRAWAL;
        if (revision != (revises != null) || (revision && delivery.comparePosition(revises) <= 0))
            throw new IllegalArgumentException("Invalid revision lineage");
        if (kind == Kind.HISTORICAL && scope.role != Role.HISTORICAL)
            throw new IllegalArgumentException("History cannot update live state");
        for (var item : fields.entrySet()) {
            Field field = item.getKey();
            Value value = item.getValue();
            boolean allowed = switch (kind) {
                case OI_ONLY -> field == Field.OI;
                case PREVIOUS_CLOSE -> field == Field.PRIOR_CLOSE;
                case PREVIOUS_OI -> field == Field.PRIOR_OI;
                case LAST_PRICE -> field == Field.PRICE;
                case QUOTE -> switch (field) {
                    case PRICE, LAST_QUANTITY, AVERAGE, OPEN, HIGH, LOW, DAY_CLOSE, PRIOR_CLOSE,
                            VOLUME, BUY_TOTAL, SELL_TOTAL -> true;
                    default -> false;
                };
                case INDEX -> switch (field) {
                    case PRICE, OPEN, HIGH, LOW, PRIOR_CLOSE, INDEX_CHANGE -> true;
                    default -> false;
                };
                case OHLC -> switch (field) {
                    case OPEN, HIGH, LOW, DAY_CLOSE -> true;
                    default -> false;
                };
                case DEPTH -> field == Field.BIDS || field == Field.ASKS;
                case STATUS -> field == Field.MARKET_STATUS;
                case AUCTION -> field == Field.INDICATION;
                case OPTION_CHAIN -> field == Field.CHAIN;
                case UNSUPPORTED -> field == Field.REASON;
                case FULL -> field != Field.MARKET_STATUS && field != Field.INDICATION && field != Field.CHAIN
                        && field != Field.REASON && field != Field.INDEX_CHANGE;
                case CORRECTION, WITHDRAWAL, HISTORICAL -> true;
            };
            boolean validType = value instanceof Missing || switch (field) {
                case BIDS, ASKS -> value instanceof Side || value instanceof UnsignedSide
                        && scope.role()==Role.LIVE && "DHAN".equals(scope.provider());
                case MARKET_STATUS, CHAIN, REASON -> value instanceof Text;
                default -> value instanceof Scalar;
            };
            if (!allowed || !validType || (kind == Kind.WITHDRAWAL) != (value.presence() == Presence.WITHDRAWN))
                throw new IllegalArgumentException("Field incompatible with observation " + field);
        }
        if (Set.of(Kind.LAST_PRICE, Kind.FULL, Kind.QUOTE, Kind.INDEX).contains(kind)
                && !(fields.get(Field.PRICE) instanceof Scalar))
            throw new IllegalArgumentException("Priced observation requires price");
    }

    public Presence presence(Field field) {
        if (fields.containsKey(field)) return fields.get(field).presence();
        if (kind == Kind.INDEX && switch (field) {
            case LAST_QUANTITY, AVERAGE, VOLUME, OI, PRIOR_OI, OI_HIGH, OI_LOW, BUY_TOTAL, SELL_TOTAL, BIDS, ASKS -> true;
            default -> false;
        }) return Presence.NOT_APPLICABLE;
        return Presence.ABSENT_BY_MODE;
    }

    public boolean sameBusinessState(MarketObservation other) {
        return scope.equals(other.scope) && fields.equals(other.fields) && kind == other.kind
                && shape.equals(other.shape) && Objects.equals(revises, other.revises)
                && Objects.equals(clocks.exchange, other.clocks.exchange)
                && Objects.equals(clocks.providerUpdate, other.clocks.providerUpdate)
                && Objects.equals(clocks.lastTrade, other.clocks.lastTrade);
    }
}
