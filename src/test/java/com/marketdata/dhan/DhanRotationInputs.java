package com.marketdata.dhan;

import com.fasterxml.jackson.databind.JsonNode;
import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.test.util.ReflectionTestUtils;

import java.net.http.WebSocket;
import java.nio.ByteBuffer;
import java.nio.charset.StandardCharsets;
import java.time.Instant;
import java.util.*;

import static com.marketdata.dhan.DhanAcquisitionTest.*;
import static org.junit.jupiter.api.Assertions.*;
import static org.mockito.Mockito.*;

/** The fixture specifies products, contracts and row multiplicity. Only the dynamically
 * assigned capture UUID and receipt clock come from the pre-SQL custody boundary. */
final class DhanRotationInputs {
    private record Stamp(UUID source, Instant receipt) {}
    private record Expected(Stamp stamp, DhanRoster roster, String product, String symbol, byte[] original) {}
    private final Map<String,Expected> pending = new HashMap<>();
    private final Map<String,Expected> privateRows = new HashMap<>();
    private final Queue<Stamp> received = new java.util.concurrent.ConcurrentLinkedQueue<>();
    private final Set<String> requests = new HashSet<>(Set.of(
            "LTP","QUOTE","OHLC","EXPIRIES","CHAIN","SPARSE","NEWS","COMPANY",
            "TECHNICAL:INDEX:11","TECHNICAL:INDEX:12","TECHNICAL:EQUITY:11",
            "EQUITY:PRICE_GAINERS","EQUITY:PRICE_LOSERS",
            "FUTIDX:TOP_VOLUME","FUTIDX:OI_GAINERS","FUTIDX:OI_LOSERS",
            "OPTIDX:TOP_VOLUME","OPTIDX:OI_GAINERS","OPTIDX:OI_LOSERS","OPTIDX:HIGHEST_OI"));

    DhanRotationInputs(DhanStore store) {
        var real=(DhanCustody)ReflectionTestUtils.getField(store,"custody");
        var tap=mock(DhanCustody.class,org.mockito.AdditionalAnswers.delegatesTo(real));
        doAnswer(call -> {
            DhanCustody.Batch capture=call.getArgument(0);
            var first=capture.entries().getFirst();
            received.add(new Stamp(first.source(),first.receipt()));
            real.deliver(capture,call.getArgument(1));
            return null;
        }).when(tap).deliver(any(),any());
        ReflectionTestUtils.setField(store,"custody",tap);
    }

    void socket(WebSocket.Listener listener, WebSocket socket, DhanRoster master,
                ByteBuffer payload, String product, String symbol) {
        var source=(UUID)ReflectionTestUtils.getField(listener,"source");
        byte[] raw=payload.array().clone();
        listener.onBinary(socket,payload,true);
        var stamp=received.remove();
        assertEquals(source,stamp.source());
        // Exactly one original frame on each producing socket in this fixture.
        String id=product.equals("FULL") ? "v1:DHAN:"+source+":1:0:0" : source+"/1/0";
        assertNull(pending.put(id,new Expected(stamp,master,product,symbol,raw)));
    }

    void response(DhanRoster master, DhanRest.Request job, String body, boolean valid, boolean sparse) {
        var stamp=received.remove();
        String key=stamp.source().toString();
        var raw=body.getBytes(StandardCharsets.UTF_8);
        assertNull(privateRows.put(key+(valid?"/raw":"/error"),
                new Expected(stamp,master,valid?"RESPONSE":"QUARANTINE",null,raw)));
        if (!valid) return;
        String identity=job.product().name(), product=identity, symbol=null;
        var p=job.parameters();
        switch (job.product()) {
            case LTP, QUOTE, OHLC -> {
                assertEquals(Map.of("IDX_I",List.of(11L)),p);
                product="REST_"+identity;
                symbol="SPOT";
            }
            case EXPIRIES -> symbol="SPOT";
            case COMPANY -> symbol="STOCK";
            case NEWS -> assertEquals(List.of("11"),p.get("stockList"));
            case TECHNICAL -> {
                identity+=":"+p.get("instrument")+":"+p.get("securityId");
                symbol=p.get("instrument").equals("EQUITY")?"STOCK":p.get("securityId").equals("11")?"SPOT":"VIX";
            }
            case MOVERS -> {
                String instrument=((List<?>)p.get("instrument")).getFirst().toString();
                identity=instrument+":"+p.get("category");
                if (!instrument.equals("EQUITY")) assertEquals(EXPIRY.toString(),p.get("expiry"));
            }
            case CHAIN -> {
                assertEquals(EXPIRY.toString(),p.get("Expiry"));
                if (sparse) identity="SPARSE";
                symbol=sparse?"ROOT-CALL2":"ROOT-CALL";
                if (!sparse) assertNull(pending.put(key+"/2",new Expected(stamp,master,"CHAIN","ROOT-PUT",null)));
                assertNull(pending.put(key+"/coverage",new Expected(stamp,master,"CHAIN_COVERAGE","SPOT",null)));
            }
        }
        assertTrue(requests.remove(identity),identity);
        assertNull(pending.put(key+"/1",new Expected(stamp,master,product,symbol,null)));
    }

    Set<String> pendingIds() {
        assertTrue(requests.isEmpty(),requests::toString);
        assertTrue(received.isEmpty(),"unplanned acquisition");
        assertEquals(24,privateRows.size());
        assertEquals(27,pending.size());
        return Set.copyOf(pending.keySet());
    }

    void checkSql(JdbcTemplate db, boolean published) throws Exception {
        var unseen=new HashMap<>(pending);
        unseen.putAll(privateRows);
        for (var row:db.queryForList("""
                SELECT delivery, evidence::text doc, original, product, topic, acknowledged_at, master,
                       source_id, canonical, abs(extract(epoch FROM (received_at-(evidence->>'receipt')::timestamptz))) <= 0.000001 precise
                  FROM dhan_acquisition WHERE product<>'ROSTER'
                """)) {
            String id=(String)row.get("delivery");
            Expected e=unseen.remove(id);
            assertNotNull(e,id);
            assertEquals(e.roster.master,row.get("master"));
            assertEquals(e.stamp.source,row.get("source_id"));
            assertEquals(e.product,row.get("product"));
            assertEquals(e.symbol==null?null:e.roster.symbols.get(e.symbol).canonical(),row.get("canonical"));
            assertEquals(Boolean.TRUE,row.get("precise"));
            assertArrayEquals(e.original,(byte[])row.get("original"));
            assertEquals(pending.containsKey(id)?TOPIC:null,row.get("topic"));
            assertEquals(published && pending.containsKey(id),row.get("acknowledged_at")!=null);
            check(id,JSON.readTree((String)row.get("doc")),e);
        }
        assertTrue(unseen.isEmpty(),unseen::toString);
    }

    void checkDelivery(String id, JsonNode event) {
        assertTrue(pending.containsKey(id),id);
        check(id,event,pending.get(id));
    }

    private static void check(String id,JsonNode doc,Expected e) {
        assertEquals(id,doc.path("delivery").asText());
        assertEquals("DHAN",doc.path("provider").asText());
        assertEquals(e.product,doc.path("product").asText());
        assertEquals(e.stamp.source.toString(),doc.path("sourceId").asText());
        assertEquals(e.stamp.receipt,Instant.parse(doc.path("receipt").asText()));
        assertEquals(e.roster.master.toString(),doc.path("master").asText());
        if (e.symbol!=null) {
            var expected=e.roster.symbols.get(e.symbol);
            assertEquals(expected.canonical().toString(),doc.at("/binding/canonical").asText());
            assertEquals(expected.version(),doc.at("/binding/version").asLong());
        }
        switch (e.product) {
            case "FULL" -> {
                var obs=doc.at("/observations/0");
                assertEquals(doc.path("receipt"),obs.at("/clocks/receipt"));
                assertEquals(doc.path("receipt"),obs.at("/clocks/knownAt"));
                var fields=obs.path("fields");
                exact(fields,"/PRICE/number",e.roster.session().generation()==1?"100.25":"112.5");
                exact(fields,"/LAST_QUANTITY/number","2");
                exact(fields,"/AVERAGE/number","99.5");
                exact(fields,"/VOLUME/number","21000");
                exact(fields,"/OI/number","0");
                for (var side:List.of("BIDS","ASKS")) {
                    var levels=fields.path(side).path("levels");
                    boolean bid=side.equals("BIDS");
                    assertEquals(5,levels.size());
                    for (int i=0;i<5;i++) {
                        exact(levels.get(i),"/price",""+(bid?100-i:101+i));
                        exact(levels.get(i),"/quantity",""+(bid?10+i:20+i));
                        exact(levels.get(i),"/orderCount",bid?"1":"3");
                    }
                }
            }
            case "DEPTH_200_BID","DEPTH_20_ASK" -> {
                boolean bid=e.product.equals("DEPTH_200_BID");
                var data=doc.path("data");
                assertEquals(bid?"BID":"ASK",data.path("side").asText());
                assertEquals(bid?200:20,data.path("capacity").asInt());
                assertEquals(bid?200:20,data.path("levels").size());
                int i=0;
                for (var level:data.path("levels")) {
                    exact(level,"/rank",""+(i+1));
                    exact(level,"/price",""+(bid?500-i:501+i));
                    exact(level,"/quantity",""+(i+1));
                    exact(level,"/orders",""+(i+7));
                    i++;
                }
            }
            case "REST_LTP","REST_QUOTE","REST_OHLC" -> exact(doc,"/data/result/last_price","25000.15");
            case "CHAIN" -> assertEquals(e.symbol.equals("ROOT-PUT")?"PE":"CE",doc.at("/data/result/side").asText());
        }
    }
}
