package com.marketdata.rustsidecar.nativefeed;

import com.marketdata.ingestion.parser.*;
import com.marketdata.ingestion.model.*;
import com.fasterxml.jackson.databind.JsonNode;
import java.math.BigDecimal;
import java.nio.*;
import java.nio.file.*;
import java.util.*;
import static org.junit.jupiter.api.Assertions.*;

public class ShadowParity {
    public static void main(String[] args) throws Exception {
        int kite=0,dhan=0,wide=0;
        for (String line: Files.readAllLines(Path.of("../native10-oracle/logs/shadow.txt"))) {
            if(!line.startsWith("S RAW ")) continue;
            var packet=ShadowFields.JSON.readValue(line.split(" ",4)[3],NativeWire.Packet.class);
            var original=Base64.getDecoder().decode(packet.raw());
            var f=packet.fields();
            if(packet.capture().provider().equals("DHAN")) {
                var jvm=NativeWire.decodeDhan(packet.capture(),packet.packet(),original,packet.canonical());
                assertEquals(dhan++,jvm.packet());
                assertEquals(packet.delivery(),jvm.delivery());
                assertEquals(packet.quality(),jvm.quality());
                assertEquals(packet.kind(),jvm.kind());
                assertEquals(packet.segment(),jvm.segment());
                assertEquals(packet.security(),jvm.security());
                assertEquals(packet.fields(),ShadowFields.JSON.readTree(jvm.fields().toString()));
                var obs=jvm.dhanLive(jvm.segment()==2?"NFO":"NSE",jvm.segment()==2?"NSE_FNO":"NSE_EQ",packet.capture().receipt());
                assertEquals("REFERENCE".equals(packet.kind())?2:1,obs.size());
                if(jvm.quality().equals("DEPTH_WIDTH"))wide++;
                continue;
            }
            kite++;
            var frame=ByteBuffer.allocate(original.length+4).putShort((short)1).putShort((short)original.length).put(original).array();
            var env=new RawPacketEnvelope(frame,0,frame.length,packet.capture().monotonic(),packet.capture().receipt(),"fixture");
            var raw=new KiteBinaryPacketDecoder().decode(env);
            assertEquals(1,raw.size());
            var jvm=raw.getFirst();
            assertEquals(packet.packet(),jvm.origin().packetIndex());
            assertEquals(packet.capture().receipt(),jvm.origin().receivedAt());
            assertEquals(packet.security(),jvm.instrumentToken());
            assertEquals(f.get("PRICE").longValue(),jvm.lastPricePaise());
            assertEquals(f.get("OPEN").longValue(),jvm.openPricePaise());
            assertEquals(f.get("HIGH").longValue(),jvm.highPricePaise());
            assertEquals(f.get("LOW").longValue(),jvm.lowPricePaise());
            assertEquals(f.get("PRIOR_CLOSE").longValue(),jvm.closePricePaise());
            var tick=KiteObservationTest.event(frame,packet.capture().receipt()).tick();
            assertEquals(0,tick.lastPrice().compareTo(BigDecimal.valueOf(f.get("PRICE").longValue(),2)));
            assertEquals(f.has("exchange")?java.time.Instant.ofEpochSecond(f.get("exchange").longValue()):null,jvm.exchangeTimestamp());
            assertEquals(f.has("last_trade")?java.time.Instant.ofEpochSecond(f.get("last_trade").longValue()):null,jvm.lastTradedTimestamp());
            if(f.has("INDEX_CHANGE"))assertEquals(f.get("INDEX_CHANGE").intValue(),jvm.origin().indexChangeRaw());
            if(f.has("extension"))assertEquals(f.get("extension").intValue(),jvm.origin().extensionRaw());
            if(f.has("VOLUME")){
                assertEquals(f.get("LAST_QUANTITY").longValue(),jvm.lastTradedQuantity());
                assertEquals(f.get("AVERAGE").longValue(),jvm.averageTradedPricePaise());
                assertEquals(f.get("BUY_TOTAL").longValue(),jvm.totalBuyQuantity());
                assertEquals(f.get("SELL_TOTAL").longValue(),jvm.totalSellQuantity());
                assertEquals(f.get("VOLUME").longValue(),jvm.volumeTraded());
            }
            if(f.has("OI")){
                assertEquals(f.get("OI").longValue(),jvm.openInterest());
                assertEquals(f.get("OI_HIGH").longValue(),jvm.openInterestDayHigh());
                assertEquals(f.get("OI_LOW").longValue(),jvm.openInterestDayLow());
                compare(f.get("BIDS"),jvm.depth().buyLevels());
                compare(f.get("ASKS"),jvm.depth().sellLevels());
            }
            var shortEnv=new RawPacketEnvelope(frame,0,frame.length-1,1,packet.capture().receipt(),"fixture");
            assertTrue(new KiteBinaryPacketDecoder().decode(shortEnv).isEmpty());
        }
        assertEquals(27,kite);
        assertEquals(9,dhan);
        assertEquals(1,wide);
        System.out.println("PASS LAKE-01 LAKE-02 shadow parity 27 Kite and 9 Dhan packets, 27 truncated Kite controls, one Dhan width flag");
    }
    static void compare(JsonNode rows,RawDepthLevel[] levels){
        assertEquals(5,levels.length);
        for(int i=0;i<5;i++){
            assertEquals(rows.get(i).get(0).longValue(),levels[i].quantity());
            assertEquals(rows.get(i).get(1).longValue(),levels[i].priceInPaise());
            assertEquals(rows.get(i).get(2).longValue(),levels[i].orders());
        }
    }
}
