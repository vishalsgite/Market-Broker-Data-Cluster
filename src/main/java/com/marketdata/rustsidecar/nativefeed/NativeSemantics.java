package com.marketdata.rustsidecar.nativefeed;


import com.fasterxml.jackson.databind.JsonNode;

import java.nio.ByteBuffer;
import java.nio.ByteOrder;
import java.util.Base64;
import java.util.Objects;

/** Independent read-only wire comparison. Never uses the economics asserted by the sender as an oracle. */
final class NativeSemantics {
    private final ByteBuffer raw;
    private final boolean dhan;
    private final JsonNode fields;
    private com.fasterxml.jackson.databind.node.ObjectNode output;

    // Use the same wire traversal for the operational JVM receiver and shadow verification.
    static NativeWire.Packet decodeDhan(NativeWire.Capture capture, int ordinal, byte[] data, java.util.UUID id) {
        if (!"DHAN".equals(capture.provider()) || data.length < 8) throw new IllegalArgumentException("Dhan header");
        var v = new NativeSemantics(data);
        require(v.u16(1) == data.length);
        int code = Byte.toUnsignedInt(data[0]);
        long security = v.u32(4);
        String kind = v.dhan(code, data.length);
        if (code == 7 || code == 50) id = null;
        else if (!kind.equals("UNSUPPORTED") && (security == 0 || id == null)) v.quality = "UNMAPPED";
        return new NativeWire.Packet(3, capture, ordinal, capture.id(ordinal, 0).key(), security,
                Byte.toUnsignedInt(data[3]), id, kind, code, data.length,
                Base64.getEncoder().encodeToString(data), v.output, v.quality);
    }

    private NativeSemantics(byte[] data) {
        dhan = true;
        standaloneDepth = true;
        raw = ByteBuffer.wrap(data).order(ByteOrder.LITTLE_ENDIAN);
        output = com.fasterxml.jackson.databind.node.JsonNodeFactory.instance.objectNode();
        fields = output;
    }

    private boolean standaloneDepth;
    private String quality = "OBSERVED";
    private int checked;

    private NativeSemantics(NativeWire.Packet p) {
        dhan = "DHAN".equals(p.capture().provider());
        raw = ByteBuffer.wrap(Base64.getDecoder().decode(p.raw()))
                .order(dhan ? ByteOrder.LITTLE_ENDIAN : ByteOrder.BIG_ENDIAN);
        fields = p.fields();
    }

    private static void require(boolean ok) {
        if (!ok) throw new IllegalArgumentException("Native semantic mismatch");
    }

    private long u32(int offset) { return Integer.toUnsignedLong(raw.getInt(offset)); }
    private int u16(int offset) { return Short.toUnsignedInt(raw.getShort(offset)); }

    private static void number(JsonNode n, long expected) {
        require(n != null && n.isIntegralNumber() && n.canConvertToLong() && n.longValue() == expected);
    }

    private void check(String name, long expected) {
        if (output != null) output.put(name, expected);
        else number(fields.get(name), expected);
        checked++;
    }

    private void checkFloat(int offset) {
        float value = raw.getFloat(offset);
        if (!Float.isFinite(value) || value < 0) quality = "INVALID_NUMBER";
    }

    private void price(String name, int offset) {
        if (dhan) checkFloat(offset);
        check(name, u32(offset));
    }

    private void depth() {
        for (int side=0; side<2; side++) {
            String name = side == 0 ? "BIDS" : "ASKS";
            var levels = output == null ? fields.path(name) : output.putArray(name);
            require(levels.isArray() && (output != null || levels.size() == 5));
            checked++;
            for (int i=0; i<5; i++) {

                int base = dhan ? (raw.capacity() == 112 ? 12 : 62)+20*i : 64+12*(5*side+i);
                long qty = u32(dhan ? base+side*4 : base);
                int px = dhan ? base+12+side*4 : base+4;
                if (dhan) checkFloat(px);
                if (qty > Integer.MAX_VALUE) quality = "DEPTH_WIDTH";
                if (output != null) {
                    output.withArray(name).addArray().add(qty).add(u32(px)).add(u16(base + 8 + 2 * side));
                    continue;
                }
                JsonNode rank = levels.get(i);
                require(rank.isArray() && rank.size()==3);
                number(rank.get(0), qty);
                number(rank.get(1), u32(px));
                number(rank.get(2), u16(dhan ? base+8+2*side : base+8));
            }
        }
    }

    private String kite(int size) {
        switch (size) {
            case 8: price("PRICE",4); return "LAST_PRICE";
            case 28,32:
                price("PRICE",4);
                price("HIGH",8);
                price("LOW",12);
                price("OPEN",16);
                price("PRIOR_CLOSE",20);
                check("INDEX_CHANGE",raw.getInt(24));
                if (size==32) check("exchange",u32(28));
                return "INDEX";
            case 44,184,188:
                price("PRICE",4);
                check("LAST_QUANTITY",u32(8));
                price("AVERAGE",12);
                check("VOLUME",u32(16));
                check("BUY_TOTAL",u32(20));
                check("SELL_TOTAL",u32(24));
                price("OPEN",28);
                price("HIGH",32);
                price("LOW",36);
                price("PRIOR_CLOSE",40);
                if (size==44) return "QUOTE";
                check("last_trade",u32(44));
                check("OI",u32(48));
                check("OI_HIGH",u32(52));
                check("OI_LOW",u32(56));
                check("exchange",u32(60));
                depth();
                if (size==188) check("extension",raw.getInt(184));
                return "FULL";
            default: quality="UNSUPPORTED"; return "UNSUPPORTED";
        }
    }

    private String dhan(int code, int size) {
        int length = switch(code) {
            case 2,6 -> 16;
            case 3 -> standaloneDepth ? 112 : -1;
            case 4 -> 50;
            case 5 -> 12;
            case 7 -> 8;
            case 8 -> 162;
            case 50 -> 10;
            default -> -1;
        };
        if (length!=size) {
            quality=length<0 ? "UNSUPPORTED" : "INVALID_LENGTH";
            return "UNSUPPORTED";
        }
        switch(code) {
            case 3: price("PRICE",8); depth(); return "DEPTH";
            case 5: check("OI",u32(8)); return "OI_ONLY";
            case 6: price("PRIOR_CLOSE",8); check("PRIOR_OI",u32(12)); return "REFERENCE";
            case 7: return "STATUS";
            case 50: check("reason",u16(8)); return "DISCONNECT";
            case 2: price("PRICE",8); check("last_trade",u32(12)); return "LAST_PRICE";
            default:
                price("PRICE",8);
                check("LAST_QUANTITY",u16(12));
                check("last_trade",u32(14));
                price("AVERAGE",18);
                check("VOLUME",u32(22));
                check("SELL_TOTAL",u32(26));
                check("BUY_TOTAL",u32(30));
                int start=code==4?34:46;
                price("OPEN",start);
                price("DAY_CLOSE",start+4);
                price("HIGH",start+8);
                price("LOW",start+12);
                if (code==4) return "QUOTE";
                check("OI",u32(34));
                check("OI_HIGH",u32(38));
                check("OI_LOW",u32(42));
                depth();
                return "FULL";
        }
    }

    static void verify(NativeWire.Packet p) {
        verify(p,false);
    }

    static void verify(NativeWire.Packet p, boolean standaloneDepth) {
        var v=new NativeSemantics(p);
        v.standaloneDepth = standaloneDepth;
        int size = v.raw.remaining();
        require(p.length()==size && p.security()==v.u32(v.dhan ? 4 : 0));
        require(Objects.equals(p.segment(),v.dhan ? Byte.toUnsignedInt(v.raw.get(3)) : null));
        require(Objects.equals(p.code(),v.dhan ? Byte.toUnsignedInt(v.raw.get(0)) : null));
        if (v.dhan) require(v.u16(1)==size);
        String kind=v.dhan ? v.dhan(p.code(),size) : v.kite(size);
        require(kind.equals(p.kind()) && v.fields.size()==v.checked);
        if ("STATUS".equals(kind) || "DISCONNECT".equals(kind)) require(p.canonical()==null);
        else if (!"UNSUPPORTED".equals(kind) && (p.security()==0 || p.canonical()==null)) v.quality="UNMAPPED";
        require(v.quality.equals(p.quality()));
    }
}
