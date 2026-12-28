package com.marketdata.dhan;

import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.node.ArrayNode;
import com.fasterxml.jackson.databind.node.ObjectNode;
import com.marketdata.fixture.LoopbackWs;
import com.marketdata.connectivity.ownership.LiveGatewayOwnership;
import io.zonky.test.db.postgres.embedded.EmbeddedPostgres;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;
import org.springframework.test.util.ReflectionTestUtils;

import com.marketdata.config.security.ServiceApiTokenFilter;
import org.springframework.test.web.servlet.setup.MockMvcBuilders;
import static org.springframework.test.web.servlet.request.MockMvcRequestBuilders.get;
import static org.springframework.test.web.servlet.result.MockMvcResultMatchers.status;
import java.io.ByteArrayOutputStream;
import java.net.http.*;
import java.nio.file.Path;
import java.time.*;
import java.util.*;
import static com.marketdata.dhan.DhanAcquisitionTest.*;
import static org.awaitility.Awaitility.await;
import static org.junit.jupiter.api.Assertions.*;
import static org.mockito.Mockito.*;

class DhanWireTest {
    @TempDir Path receipts;

    @Test void operatorCoverageSeparatesAllocationsReceiptAgeAndQuarantine() throws Exception {
        try (var pg=EmbeddedPostgres.builder().start();
             var rig=new DhanRig(pg,receipts,null);
             var live=rig.new Feed(0,"SPOT","STOCK","ROOT-FUT","ROOT-CALL")) {
            var wanted=Set.of(rig.roster.spot().key(),rig.roster.symbols.get("STOCK").key(),
                    rig.roster.symbols.get("ROOT-FUT").key(),rig.roster.symbols.get("ROOT-PUT").key());
            ReflectionTestUtils.setField(rig.gateway,"subscribed",wanted);
            when(rig.routes.getConnections()).thenReturn(List.of(live.connection));
            live.connection.setState(com.marketdata.connectivity.model.ConnectionState.CONNECTED);
            String path="/api/v1/subscriptions/dhan-ordinary";
            var api=MockMvcBuilders.standaloneSetup(new DhanOrdinaryStatusController(rig.gateway))
                    .addFilters(new ServiceApiTokenFilter("fixture-operator")).build();
            api.perform(get(path).header("Authorization","Bearer invalid").param("maxAgeMillis","5000"))
                    .andExpect(status().isUnauthorized());
            api.perform(get(path).header("Authorization","Bearer fixture-operator"))
                    .andExpect(status().isBadRequest());
            api.perform(get(path).header("Authorization","Bearer fixture-operator").param("maxAgeMillis","0"))
                    .andExpect(status().isBadRequest());

            live.peer.binary(packet(2,16,0,11).putFloat(25000).putInt(TRADE).array());
            live.peer.binary(packet(5,12,2,21).putInt(0).array());
            await().atMost(Duration.ofSeconds(15)).until(()->live.connection.getTotalFramesReceived()==2);
            var reply=api.perform(get(path).header("Authorization","Bearer fixture-operator").param("maxAgeMillis","60000"))
                    .andExpect(status().isOk()).andReturn().getResponse().getContentAsString();
            assertFalse(reply.contains("local-fixture"));
            var doc=JSON.readTree(reply);
            assertEquals("DHAN",doc.path("provider").asText());
            assertFalse(doc.path("analyticsEligible").asBoolean(true));
            assertEquals(rig.roster.master.toString(),doc.path("master").asText());
            var actual=new HashMap<String,String>();
            for (var line:doc.path("instruments")) {
                String id=line.path("segment").asText()+"/"+line.path("securityId").asText();
                assertNull(actual.put(id,line.path("status").asText()));
                if (id.equals("IDX_I/11")) {
                    assertEquals("TICKER",line.path("requestedMode").asText());
                    assertEquals(live.connection.dhanAttempt(),line.at("/allocations/0/attempt").asLong());
                    assertEquals(live.source.toString(),line.path("source").asText());
                    assertEquals("v1:DHAN:"+live.source+":1:0:0",line.path("delivery").asText());
                    assertTrue(line.path("ageMillis").asLong(-1)>=0);
                } else assertFalse(line.hasNonNull("receipt"));
            }
            assertEquals(Map.of("IDX_I/11","OBSERVED","NSE_EQ/11","MISSING_PRICE",
                    "NSE_FNO/21","MISSING_PRICE","NSE_FNO/31","EXTRA","NSE_FNO/32","MISSING_ALLOCATION"),actual);
            var stale=rig.gateway.ordinary(1).orElseThrow().instruments().stream()
                    .filter(item->item.segment().equals("IDX_I")).findFirst().orElseThrow();
            assertEquals("STALE",stale.status());
            live.peer.binary(packet(2,16,2,777).putFloat(1).putInt(TRADE).array());
            await().atMost(Duration.ofSeconds(15)).until(()->live.connection.getTotalFramesReceived()==3);
            assertEquals("QUARANTINE_BARRIER",rig.gateway.ordinary(60000).orElseThrow().instruments().stream()
                    .filter(item->item.segment().equals("IDX_I")).findFirst().orElseThrow().status());
            live.connection.setState(com.marketdata.connectivity.model.ConnectionState.DISCONNECTED);
            assertEquals(3,rig.gateway.ordinary(60000).orElseThrow().instruments().stream()
                    .filter(item->item.status().equals("DISCONNECTED")).count());
            rig.auth.denyData(rig.auth.current().orElseThrow());
            api.perform(get(path).header("Authorization","Bearer fixture-operator").param("maxAgeMillis","5000"))
                    .andExpect(status().isServiceUnavailable());
        } finally {
            org.springframework.security.core.context.SecurityContextHolder.clearContext();
        }
    }

    @Test void ordinaryFramesKeepKnownBoundariesAndSeparateControls() throws Exception {
        try (var pg=EmbeddedPostgres.builder().start();
             var rig=new DhanRig(pg,receipts,null);
             var feed=rig.new Feed(0,"ROOT-FUT","SPOT")) {
            var raw=List.of(
                    packet(2,16,2,21).putFloat(100.05f).putInt(0).array(),
                    packet(4,50,2,21).putFloat(Float.NaN).array(),
                    prices(4,21).array(),
                    packet(5,12,2,21).putInt(0).array(),
                    packet(6,16,2,21).putFloat(94).putInt(88).array(),
                    packet(8,162,0,11).array(),
                    packet(2,16,127,21).array(),
                    packet(2,16,2,777).array(),
                    packet(127,16,2,21).array(),
                    prices(8,21).putInt(62,-1).putInt(66,Integer.MIN_VALUE).array());
            var bytes=new ByteArrayOutputStream();
            for (byte[] item:raw) bytes.writeBytes(item);
            byte[] combined=bytes.toByteArray();
            feed.peer.send(2,Arrays.copyOf(combined,23));
            feed.peer.send(0x89,new byte[]{1});
            feed.peer.send(0x80,Arrays.copyOfRange(combined,23,combined.length));
            feed.peer.binary(side(20,41,11,20).array()); // wrong channel
            feed.peer.binary(prices(8,21).array());
            await().atMost(Duration.ofSeconds(15)).until(()->feed.connection.getTotalFramesReceived()==3);
            var rows=rig.db.queryForList("""
                    select original,product,evidence::text doc,delivery,topic from dhan_acquisition
                    where source_id=? order by admission
                    """,feed.source);
            assertEquals(List.of("LAST_PRICE","QUARANTINE","QUOTE","OI_ONLY","REFERENCE",
                    "QUARANTINE","QUARANTINE","QUARANTINE","QUARANTINE","FULL","QUARANTINE","FULL"),
                    rows.stream().map(r->r.get("product")).toList());
            for (int i=0;i<raw.size();i++) {
                var row=rows.get(i);
                assertArrayEquals(raw.get(i),(byte[])row.get("original"));
                var doc=JSON.readTree((String)row.get("doc"));
                if ("QUARANTINE".equals(row.get("product"))) {
                    assertNull(row.get("topic"));
                    assertTrue(doc.at("/data/failure").isTextual());
                    continue;
                }
                assertEquals("v1:DHAN:"+feed.source+":1:"+i+":0",row.get("delivery"));
                if (i==0) {
                    exact(doc,"/observations/0/fields/PRICE/number","100.05");
                    var clocks=doc.at("/observations/0/clocks");
                    assertFalse(clocks.hasNonNull("exchange"));
                    assertFalse(clocks.hasNonNull("lastTrade"));
                }
                if (i==2 || i==4) checkDerivative(doc,rig.roster,rig.db);
                if (i==3) {
                    assertEquals(1,doc.at("/observations/0/fields").size());
                    exact(doc,"/observations/0/fields/OI/number","0");
                }
                if (i==9) {
                    assertEquals("offline.wide",row.get("topic"));
                    exact(doc,"/observations/0/fields/BIDS/levels/0/quantity","4294967295");
                    exact(doc,"/observations/0/fields/ASKS/levels/0/quantity","2147483648");
                }
            }
            assertEquals(7,rig.db.queryForObject("select count(*) from typed_market_observations",Integer.class));
        }
    }

    @Test void specialistSidesReplaceIndependentlyOnRealTransport() throws Exception {
        try (var pg=EmbeddedPostgres.builder().start();
             var rig=new DhanRig(pg,receipts,null);
             var peer=new LoopbackWs()) {
            var http=mock(HttpClient.class);
            var builder=mock(WebSocket.Builder.class,RETURNS_SELF);
            when(http.newWebSocketBuilder()).thenReturn(builder);
            when(builder.buildAsync(any(),any())).thenAnswer(inv ->
                    rig.client.newWebSocketBuilder().buildAsync(peer.uri(),inv.getArgument(1)));
            var owner=(LiveGatewayOwnership)ReflectionTestUtils.getField(rig.store,"owner");
            var specialist=new DhanSpecialists(http,rig.auth,rig.store,owner);
            var stock=rig.roster.symbols.get("STOCK");
            var channel=new DhanSpecialists.Channel(20,List.of(stock));
            var listener=specialist.new Listener(channel,rig.roster);
            listener.open();
            await().atMost(Duration.ofSeconds(10)).until(()->peer.messages().size()==1);
            assertEquals("11",JSON.readTree(peer.messages().getFirst()).at("/InstrumentList/0/SecurityId").asText());
            peer.binary(side(20,51,11,20).array());
            await().atMost(Duration.ofSeconds(10)).until(()->listener.book(stock.key(),Instant.now()).isPresent());
            var initial=listener.book(stock.key(),Instant.now()).orElseThrow();
            assertTrue(initial.bid().isEmpty());
            var ask=initial.ask().orElseThrow();
            var rule=new HybridPolicy.Rule(HybridPolicy.Group.EQUITY,HybridPolicy.Source.KITE,
                    null,null,null,HybridPolicy.Book.ASSIGNED,Duration.ofMinutes(1),false);
            var authority=mock(HybridAuthority.class,CALLS_REAL_METHODS);
            assertTrue(validSide(authority,rule,ask));
            var beforeResume=Instant.parse(ask.path("receipt").asText()).plusNanos(1);
            assertEquals(Boolean.FALSE, ReflectionTestUtils.invokeMethod(authority,"side",JSON.createObjectNode(),
                    "ASK",Optional.of(ask),20,beforeResume,rule,beforeResume));
            var levels=(ArrayNode)ask.at("/data/levels");
            assertEquals(20,levels.size());
            for (int i=0;i<20;i++) {
                exact(levels.get(i),"/rank",""+(i+1));
                exact(levels.get(i),"/price",""+(501+i));
                exact(levels.get(i),"/quantity",""+(1+i));
                exact(levels.get(i),"/orders",""+(7+i));
            }
            // Wire rank is implicit. Deliberately corrupt an explicit rank at the read contract.
            for (int rank:List.of(9,11)) {
                ((ObjectNode)levels.get(9)).put("rank",rank);
                assertFalse(validSide(authority,rule,ask));
            }
            ((ObjectNode)levels.get(9)).put("rank",10).put("price",400);
            assertFalse(validSide(authority,rule,ask));
            peer.binary(side(20,41,11,20).array());
            await().atMost(Duration.ofSeconds(10)).until(()->listener.book(stock.key(),Instant.now())
                    .orElseThrow().bid().isPresent());
            var latest=listener.book(stock.key(),Instant.now()).orElseThrow();
            Instant bidDeadline=Instant.parse(latest.bid().orElseThrow().at("/data/staleAt").asText());
            peer.binary(side(20,51,11,2).array());
            await().atMost(Duration.ofSeconds(10)).until(()->listener.book(stock.key(),Instant.now())
                    .orElseThrow().ask().orElseThrow().at("/data/levels").size()==2);
            var one=listener.book(stock.key(),bidDeadline).orElseThrow();
            assertTrue(one.bid().isEmpty());
            assertEquals(2,one.ask().orElseThrow().at("/data/levels").size());
            assertFalse(validSide(authority,rule,one.ask().orElseThrow()));
            peer.binary(side(20,51,11,0).array());
            await().atMost(Duration.ofSeconds(10)).until(()->listener.book(stock.key(),Instant.now())
                    .orElseThrow().ask().orElseThrow().at("/data/levels").isEmpty());
            listener.close();
            assertTrue(listener.book(stock.key(),Instant.now()).isEmpty());
            assertEquals(4,rig.db.queryForObject("select count(*) from dhan_acquisition where product like 'DEPTH_%'",Integer.class));
        }
    }

    @Test void auctionAndIndexArriveTogetherAsSeparateProviderReferences() throws Exception {
        try (var pg=EmbeddedPostgres.builder().start();
             var rig=new DhanRig(pg,receipts,null);
             var peer=new LoopbackWs()) {
            var http=mock(HttpClient.class);
            var builder=mock(WebSocket.Builder.class,RETURNS_SELF);
            when(http.newWebSocketBuilder()).thenReturn(builder);
            when(builder.buildAsync(any(),any())).thenAnswer(inv ->
                    rig.client.newWebSocketBuilder().buildAsync(peer.uri(),inv.getArgument(1)));
            var owner=(LiveGatewayOwnership)ReflectionTestUtils.getField(rig.store,"owner");
            var specialist=new DhanSpecialists(http,rig.auth,rig.store,owner);
            var stock=rig.roster.symbols.get("STOCK");
            var spot=rig.roster.spot();
            var channel=new DhanSpecialists.Channel(0,List.of(stock,spot));
            var listener=specialist.new Listener(channel,rig.roster);
            listener.open();
            await().atMost(Duration.ofSeconds(10)).until(()->peer.messages().size()==1);
            assertEquals(2,JSON.readTree(peer.messages().getFirst()).at("/InstrumentCount").asInt());
            var equity=packet(9,128,1,11).putFloat(100.5f).putInt(110).putInt(140);
            for (int i=0;i<5;i++) equity.putInt(i+8).putInt(i+17).putShort((short)2).putShort((short)4)
                    .putFloat(100-i).putFloat(101+i);
            equity.putInt(-30).putFloat(99);
            var index=packet(10,12,0,11).putFloat(25003);
            var frame=new ByteArrayOutputStream();
            frame.writeBytes(equity.array());
            frame.writeBytes(index.array());
            assertEquals(2,DhanSpecialists.parse(rig.roster,channel,UUID.randomUUID(),1,Instant.now(),frame.toByteArray()).size());
            peer.binary(frame.toByteArray());
            await().atMost(Duration.ofSeconds(15)).until(()->rig.db.queryForObject(
                    "select count(*) from dhan_acquisition where product<>'ROSTER'",Integer.class)==2);
            var rows=rig.db.queryForList("select canonical,original,evidence::text as doc from dhan_acquisition where product<>'ROSTER' order by admission");
            for(int i=0;i<2;i++) {
                assertArrayEquals(i==0?equity.array():index.array(),(byte[])rows.get(i).get("original"));
                assertEquals((i==0?stock:spot).canonical(),rows.get(i).get("canonical"));
                var doc=JSON.readTree((String)rows.get(i).get("doc"));
                assertFalse(doc.path("analyticsEligible").asBoolean(true));
                assertTrue(doc.path("observations").isEmpty());
                assertEquals(i==0?"CAS_AUCTION":"CAS_INDEX",doc.path("product").asText());
                if (i==0) {
                    exact(doc,"/data/imbalance","-30");
                    exact(doc,"/data/indicative","100.5");
                    exact(doc,"/data/buy","110");
                    exact(doc,"/data/sell","140");
                    exact(doc,"/data/bids/4/quantity","12");
                    exact(doc,"/data/asks/4/price","105");
                } else exact(doc,"/data","25003");
            }
            assertTrue(listener.book(stock.key(),Instant.now()).isEmpty());
            listener.close();
        }
    }

    @Test void aggregateAccountBudgetAndFiftyLevelTwentySubscriptions() {
        var names=java.util.stream.IntStream.range(0,51).mapToObj(i->"EQ"+i).toList();
        var one=capacity(1,List.of(),List.of(),List.of());
        one.validate(1);
        assertThrows(IllegalArgumentException.class,()->one.validate(2));
        var fifty=names.subList(0,50);
        var four=capacity(4,fifty,List.of("CALL"),List.of("EQ0"));
        assertEquals(4,four.requiredSockets(1));
        four.validate(1);
        assertThrows(IllegalArgumentException.class,()->four.validate(2));
        var five=capacity(5,fifty,List.of("CALL","PUT"),List.of("EQ0"));
        assertEquals(5,five.requiredSockets(1));
        five.validate(1);
        assertThrows(IllegalArgumentException.class,()->five.validate(2));
        assertThrows(IllegalArgumentException.class,()->capacity(5,names,List.of(),List.of()).validate(1));
        assertThrows(IllegalArgumentException.class,()->capacity(6,List.of(),List.of(),List.of()).validate(1));
    }

    private static DhanSettings capacity(int budget,List<String> twenty,List<String> deep,List<String> auction) {
        return new DhanSettings("SPOT","VIX","ROOT","v1",List.of("STOCK"),1,1,1,List.of(),0,0,
                twenty,deep,auction,budget,Duration.ofSeconds(10),false,false,Set.of(),List.of(),
                "5",10,Duration.ofMinutes(1),Duration.ofMinutes(5),TOPIC);
    }

    @Test void oneSocketPerPrioritizedContractAndNoCarryOnReassignment() throws Exception {
        var config=capacity(3,List.of(),List.of("ROOT-CALL","ROOT-CALL2"),List.of());
        assertEquals(3,config.requiredSockets(1));
        config.validate(1);
        assertThrows(IllegalArgumentException.class,()->config.validate(2));
        try (var pg=EmbeddedPostgres.builder().start();
             var rig=new DhanRig(pg,receipts,null);
             var ordinary=rig.new Feed(0,"ROOT-CALL");
             var first=new LoopbackWs();
             var next=new LoopbackWs()) {
            var http=mock(HttpClient.class);
            var builder=mock(WebSocket.Builder.class,RETURNS_SELF);
            when(http.newWebSocketBuilder()).thenReturn(builder);
            var peers=new ArrayDeque<>(List.of(first,next));
            when(builder.buildAsync(any(),any())).thenAnswer(inv ->
                    rig.client.newWebSocketBuilder().buildAsync(peers.remove().uri(),inv.getArgument(1)));
            var owner=(LiveGatewayOwnership)ReflectionTestUtils.getField(rig.store,"owner");
            var specialist=new DhanSpecialists(http,rig.auth,rig.store,owner);
            var old=rig.roster.symbols.get("ROOT-CALL");
            var replacement=rig.roster.symbols.get("ROOT-CALL2");
            var original=specialist.new Listener(new DhanSpecialists.Channel(200,List.of(old)),rig.roster);
            original.open();
            await().atMost(Duration.ofSeconds(10)).until(()->first.messages().size()==1);
            assertEquals("31",JSON.readTree(first.messages().getFirst()).path("SecurityId").asText());
            first.binary(side(200,41,31,200).array());
            // Independent side clocks. Deliberately cross the best bid without combining books.
            first.binary(side(200,51,31,200).putDouble(12,499).array());
            await().atMost(Duration.ofSeconds(10)).until(()->original.book(old.key(),Instant.now())
                    .flatMap(DhanGateway.Book::ask).isPresent());
            var snapshot=original.book(old.key(),Instant.now()).orElseThrow();
            assertEquals(200,snapshot.capacity());
            for (var member:List.of(snapshot.bid().orElseThrow(),snapshot.ask().orElseThrow())) {
                boolean bid=member==snapshot.bid().orElseThrow();
                assertEquals(bid?"BID":"ASK",member.at("/data/side").asText());
                assertEquals(200,member.at("/data/levels").size());
                for (int i=0;i<200;i++) {
                    var rank=member.at("/data/levels/"+i);
                    exact(rank,"/rank",""+(i+1));
                    exact(rank,"/price",""+(bid?500-i:i==0?499:501+i));
                    exact(rank,"/quantity",""+(1+i));
                    exact(rank,"/orders",""+(7+i));
                }
            }
            assertNotEquals(snapshot.ask().orElseThrow().path("id"),snapshot.bid().orElseThrow().path("id"));
            ordinary.peer.binary(prices(8,31).array());
            await().atMost(Duration.ofSeconds(10)).until(()->ordinary.connection.getTotalFramesReceived()==1);
            assertEquals(snapshot,original.book(old.key(),Instant.now()).orElseThrow());
            var retired=(WebSocket)ReflectionTestUtils.getField(original,"socket");
            original.close();
            var active=specialist.new Listener(new DhanSpecialists.Channel(200,List.of(replacement)),rig.roster);
            active.open();
            await().atMost(Duration.ofSeconds(10)).until(()->next.messages().size()==1);
            assertEquals("33",JSON.readTree(next.messages().getFirst()).path("SecurityId").asText());
            original.onBinary(retired,side(200,41,31,2),true);
            next.binary(side(200,41,33,1).array());
            await().atMost(Duration.ofSeconds(10)).until(()->active.book(replacement.key(),Instant.now()).isPresent());
            assertTrue(original.book(old.key(),Instant.now()).isEmpty());
            assertTrue(active.book(old.key(),Instant.now()).isEmpty());
            var book=active.book(replacement.key(),Instant.now()).orElseThrow();
            assertTrue(book.ask().isEmpty());
            assertEquals(1,book.bid().orElseThrow().at("/data/levels").size());
            assertNotEquals(snapshot.connection(),book.connection());
            active.close();
            assertEquals(3,rig.db.queryForObject("select count(*) from dhan_acquisition where product like 'DEPTH_%'",Integer.class));
            assertEquals(1,rig.db.queryForObject("select count(*) from dhan_acquisition where product='FULL'",Integer.class));
        }
    }

    private static boolean validSide(HybridAuthority authority,HybridPolicy.Rule rule,JsonNode side) {
        var received=Instant.parse(side.path("receipt").asText());
        return Boolean.TRUE.equals(ReflectionTestUtils.invokeMethod(authority,"side",JSON.createObjectNode(),
                "ASK",Optional.of(side),20,received,rule,received));
    }
}
