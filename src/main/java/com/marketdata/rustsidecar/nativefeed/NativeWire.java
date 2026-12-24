package com.marketdata.rustsidecar.nativefeed;

import com.fasterxml.jackson.databind.JsonNode;
import com.marketdata.observation.Delivery;
import com.marketdata.observation.MarketObservation;
import com.marketdata.common.models.DepthEntry;

import java.math.BigDecimal;
import java.nio.charset.StandardCharsets;
import java.security.MessageDigest;
import java.security.NoSuchAlgorithmException;
import java.time.Instant;
import java.time.LocalDate;
import java.util.*;
import static com.marketdata.observation.MarketObservation.*;
import static com.marketdata.observation.MarketObservation.Field.*;

/** The packet and capture form immutable custody evidence. The native adapter always projects SHADOW. */
public final class NativeWire {
    private NativeWire() {}

    private static final java.util.regex.Pattern CONNECTION =
            java.util.regex.Pattern.compile("[0-9a-f]{64}");

    static void prepareBinding(com.fasterxml.jackson.databind.ObjectMapper mapper, NativeSettings settings) {
        var original = settings.bindings().getFirst();
        try {
            byte[] encoded = mapper.writeValueAsBytes(original);
            var tree = mapper.readTree(encoded);
            if (!tree.isObject() || !original.equals(mapper.treeToValue(tree, NativeSettings.Binding.class))
                    || !original.equals(mapper.readValue(encoded, NativeSettings.Binding.class)))
                throw new IllegalStateException("Shadow binding codec mismatch");
        } catch (java.io.IOException invalid) {
            throw new IllegalStateException("Shadow binding codec unavailable", invalid);
        }
    }

    public record Capture(String provider, UUID generation, long frame, String connection, String session,
                          UUID master, long mapping, long receipt_seconds, int receipt_nanos, long monotonic,
                          int schema, String topic, String authority) {
        public Capture {
            Objects.requireNonNull(generation);
            Objects.requireNonNull(master);
            if (schema != 3 || frame <= 0 || mapping <= 0 || !Set.of("KITE","DHAN").contains(provider)
                    || !CONNECTION.matcher(connection).matches() || topic.isBlank() || receipt_seconds <= 0
                    || receipt_nanos < 0 || receipt_nanos >= 1_000_000_000
                    || !day(Instant.ofEpochSecond(receipt_seconds, receipt_nanos)).equals(session))
                throw new IllegalArgumentException("Invalid capture");
        }
        public Instant receipt() { return Instant.ofEpochSecond(receipt_seconds, receipt_nanos); }
        public Delivery id(int packet, int component) {
            return new Delivery(provider,generation,frame,packet,component);
        }
    }

    private static String day(Instant time) {
        return time.atZone(com.marketdata.common.constants.MarketTimeConstants.IST_ZONE_ID).toLocalDate().toString();
    }

    public static String digest(byte[] bytes) {
        return digest(bytes, 0, bytes.length);
    }

    static String digest(byte[] bytes, int start, int count) {
        try {
            MessageDigest hash = MessageDigest.getInstance("SHA-256");
            hash.update(bytes, start, count);
            return HexFormat.of().formatHex(hash.digest());
        }
        catch (NoSuchAlgorithmException impossible) { throw new AssertionError(impossible); }
    }

    public record Frame(Capture capture, String payload) {
        public static Frame of(NativeSettings s, String provider, String connection, byte[] bytes,
                               Delivery.Capture id, Instant received, long monotonic) {
            if (connection.isBlank() || bytes.length == 0 || bytes.length > s.maxFrameBytes())
                throw new IllegalArgumentException("Invalid native frame");
            return new Frame(new Capture(provider.toUpperCase(Locale.ROOT), id.generation(), id.frame(),
                    digest(connection.getBytes(StandardCharsets.UTF_8)),day(received),s.master(),s.mapping(),
                    received.getEpochSecond(),received.getNano(),monotonic,3,s.topic(),s.authority()),
                    Base64.getEncoder().encodeToString(bytes));
        }
    }

    public static Packet decodeDhan(Capture capture, int ordinal, byte[] raw, UUID binding) {
        return NativeSemantics.decodeDhan(capture, ordinal, raw, binding);
    }

    public record Packet(int schema, Capture capture, int packet, String delivery, long security,
                         Integer segment, UUID canonical, String kind, Integer code, int length,
                         String raw, JsonNode fields, String quality) {
        public Packet {
            if (schema != 3 || !capture.id(packet,0).key().equals(delivery)
                    || length < 8 || length > 65535 || Base64.getDecoder().decode(raw).length != length
                    || !fields.isObject() || quality.isBlank() || kind.isBlank())
                throw new IllegalArgumentException("Invalid observation");
            fields = fields.deepCopy();
        }
        public JsonNode fields() { return fields.deepCopy(); }
        public String key() { return canonical == null ? delivery : canonical.toString(); }

        private long word(JsonNode n) {
            if (!n.isIntegralNumber() || !n.canConvertToLong() || n.longValue()<0 || n.longValue()>0xffffffffL)
                throw new IllegalArgumentException("Word outside unsigned domain");
            return n.longValue();
        }

        private Instant seconds(String field) {
            if (!fields.has(field)) return null;
            long seconds=word(fields.get(field));
            return seconds==0 ? null : Instant.ofEpochSecond(seconds);
        }

        private BigDecimal price(JsonNode node, int scale) {
            long rawWord=word(node);
            if ("KITE".equals(capture.provider)) return BigDecimal.valueOf(rawWord,scale);
            float value=Float.intBitsToFloat((int)rawWord);
            if (!Float.isFinite(value) || value<0) throw new IllegalArgumentException("Invalid float");
            // Shortest decimal round-tripping to exactly the same binary32. Keep bits in evidence.
            return new BigDecimal(Float.toString(value));
        }

        private Value value(Field f, JsonNode n, int scale) {
            return switch(f) {
                case BIDS,ASKS -> {
                    if (!n.isArray() || n.size()!=5) throw new IllegalArgumentException("Expected five ranks");
                    var side=new ArrayList<DepthEntry>(5);
                    var unsigned = new ArrayList<UnsignedLevel>(5);
                    for (JsonNode entry:n) {
                        if (!entry.isArray() || entry.size()!=3 || word(entry.get(2))>65535)
                            throw new IllegalArgumentException("Invalid rank");
                        long qty = word(entry.get(0));
                        var px = price(entry.get(1),scale);
                        int orders = Math.toIntExact(word(entry.get(2)));
                        if ("DEPTH_WIDTH".equals(quality)) unsigned.add(new UnsignedLevel(qty,px,orders));
                        else side.add(new DepthEntry(Math.toIntExact(qty),px,orders));
                    }
                    yield unsigned.isEmpty() ? new Side(side) : new UnsignedSide(unsigned);
                }
                case PRICE,AVERAGE,OPEN,HIGH,LOW,PRIOR_CLOSE,DAY_CLOSE -> {
                    var px=price(n,scale);
                    if (f==DAY_CLOSE && px.signum()==0)
                        yield new Missing(Presence.UNKNOWN,"Zero day-close authority unconfirmed. See wire word.");
                    yield new Scalar(px);
                }
                case INDEX_CHANGE -> {
                    if (!n.isIntegralNumber() || !n.canConvertToInt()) throw new IllegalArgumentException("Index word");
                    yield new Scalar(BigDecimal.valueOf(n.intValue()));
                }
                case VOLUME,OI,OI_HIGH,OI_LOW,BUY_TOTAL,SELL_TOTAL,LAST_QUANTITY,PRIOR_OI ->
                        new Scalar(BigDecimal.valueOf(word(n)));
                default -> throw new IllegalArgumentException("Unsupported field");
            };
        }

        void verify(NativeSettings s) {
            if (!s.authority().equals(capture.authority) || !s.master().equals(capture.master)
                    || s.mapping()!=capture.mapping || !s.topic().equals(capture.topic))
                throw new IllegalStateException("Missing original economic authority");
            NativeSemantics.verify(this);
            if (kind.equals("STATUS") || kind.equals("DISCONNECT")) {
                if (canonical!=null) throw new IllegalStateException("Control with canonical identity");
                return;
            }
            var approved = s.bindings().stream().filter(x->x.provider().equals(capture.provider)
                    && x.security()==security && Objects.equals(segment,x.segmentCode()))
                    .map(NativeSettings.Binding::canonical).findFirst().orElse(null);
            if (!Objects.equals(approved,canonical))
                throw new IllegalStateException("Unverified native canonical identity");
        }

        public List<MarketObservation> project(NativeSettings s, Instant knownAt) {
            verify(s);
            if (!quality.equals("OBSERVED") || kind.equals("STATUS") || kind.equals("DISCONNECT")) return List.of();
            var b=s.bindings().stream().filter(x->x.provider().equals(capture.provider) && x.security()==security
                    && Objects.equals(segment,x.segmentCode()) && x.canonical().equals(canonical))
                    .findFirst().orElseThrow(()->new IllegalStateException("Unverified native binding"));
            return observations(new Scope(b.provider(),capture.generation,b.venue(),b.segment(),security,b.canonical(),
                    capture.master,LocalDate.parse(capture.session),Role.SHADOW), b.priceScale(), knownAt);
        }

        public List<MarketObservation> dhanLive(String venue, String exchangeSegment, Instant knownAt) {
            if (!"DHAN".equals(capture.provider) || !Set.of("OBSERVED","DEPTH_WIDTH").contains(quality) || canonical == null
                    || !com.marketdata.connectivity.dhan.DhanExchangeSegment.fromCode(segment).orElseThrow()
                            .wireName().equals(exchangeSegment)) throw new IllegalArgumentException("Invalid Dhan binding");
            NativeSemantics.verify(this,true);
            return observations(new Scope("DHAN",capture.generation,venue,exchangeSegment,security,canonical,
                    capture.master,LocalDate.parse(capture.session),Role.LIVE), 0, knownAt);
        }

        private List<MarketObservation> observations(Scope scope, int scale, Instant knownAt) {
            var clocks=new Clocks(capture.receipt(),knownAt,seconds("exchange"),null,seconds("last_trade"));
            var values=new EnumMap<Field,Value>(Field.class);
            fields.fields().forEachRemaining(entry->{
                String k=entry.getKey();
                if (!Set.of("exchange","last_trade","extension").contains(k)) {
                    Field f=Field.valueOf(k);
                    values.put(f,value(f,entry.getValue(),scale));
                }
            });
            String shape=capture.provider+"/"+length;
            if (kind.equals("DEPTH") && scope.role()==Role.LIVE) return List.of(
                    new MarketObservation(scope,capture.id(packet,0),Kind.DEPTH,shape,clocks,
                            Map.of(BIDS,values.get(BIDS),ASKS,values.get(ASKS)),null),
                    new MarketObservation(scope,capture.id(packet,1),Kind.LAST_PRICE,shape,clocks,
                            Map.of(PRICE,values.get(PRICE)),null));
            if (kind.equals("REFERENCE")) return List.of(
                    new MarketObservation(scope,capture.id(packet,0),Kind.PREVIOUS_CLOSE,shape,clocks,
                            Map.of(PRIOR_CLOSE,values.get(PRIOR_CLOSE)),null),
                    new MarketObservation(scope,capture.id(packet,1),Kind.PREVIOUS_OI,shape,clocks,
                            Map.of(PRIOR_OI,values.get(PRIOR_OI)),null));
            return List.of(new MarketObservation(scope,capture.id(packet,0),Kind.valueOf(kind),shape,clocks,values,null));
        }
    }
}
