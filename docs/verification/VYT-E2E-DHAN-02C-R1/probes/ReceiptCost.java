package com.marketdata.rustsidecar.nativefeed;

import com.fasterxml.jackson.databind.ObjectMapper;
import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.node.*;
import java.lang.management.ManagementFactory;
import java.nio.file.*;
import java.util.*;

public class ReceiptCost {
    static final ObjectMapper mapper = new ObjectMapper();
    static long mutations;
    static void reject(JsonNode altered) throws Exception {
        try {
            NativeSemantics.verify(mapper.treeToValue(altered, NativeWire.Packet.class));
        } catch (IllegalArgumentException expected) {
            mutations++;
            return;
        }
        throw new AssertionError("Changed economic receipt accepted");
    }

    static void vary(JsonNode packet, JsonNode node) throws Exception {
        if (node instanceof ArrayNode list) {
            for (int i=0;i<list.size();i++) {
                var old = list.get(i);
                if (old.isArray()) vary(packet, old);
                else {
                    list.set(i, LongNode.valueOf(old.longValue() ^ 1));
                    reject(packet);
                    list.set(i,old);
                }
            }
        } else if (node instanceof ObjectNode obj) {
            var keys = new ArrayList<String>();
            obj.fieldNames().forEachRemaining(keys::add);
            for (var k: keys) {
                var old = obj.remove(k);
                reject(packet);
                obj.set(k, old);
                if (old.isArray()) vary(packet, old);
                else {
                    obj.put(k,old.longValue() ^ 1);
                    reject(packet);
                    obj.set(k,old);
                }
            }
            obj.put("EXTRA",0);
            reject(packet);
            obj.remove("EXTRA");
        }
    }

    public static void main(String[] args) throws Exception {
        var packets = new ArrayList<NativeWire.Packet>();
        for (String s:Files.readAllLines(Path.of(args[0]))) {
            var n=mapper.readTree(s);
            var packet=mapper.treeToValue(n,NativeWire.Packet.class);
            NativeSemantics.verify(packet);
            packets.add(packet);
            vary(n,n.get("fields"));
            for (String key:List.of("kind","quality")) {
                var clone = (ObjectNode)n.deepCopy();
                reject(clone.put(key,"MISMATCH"));
            }
        }
        if (packets.size()<280 || mutations<1000) throw new AssertionError();
        System.out.printf("RECEIPTS originals=%d negatives=%d%n",packets.size(),mutations);
        var mx=(com.sun.management.ThreadMXBean)ManagementFactory.getThreadMXBean();
        for (int pass=0;pass<2;pass++) {
            long cpu=mx.getCurrentThreadCpuTime(), allocated=mx.getCurrentThreadAllocatedBytes();
            int runs=pass==0 ? 20 : 200;
            for (int i=0;i<runs;i++) packets.forEach(NativeSemantics::verify);
            long count=(long)runs*packets.size();
            System.out.printf("VERIFY calls=%d cpuNsPer=%d allocatedPer=%d%n",count,
                    (mx.getCurrentThreadCpuTime()-cpu)/count,(mx.getCurrentThreadAllocatedBytes()-allocated)/count);
        }
    }
}
