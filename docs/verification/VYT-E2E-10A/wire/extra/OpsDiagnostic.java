package com.marketdata.dhan;

import com.marketdata.fixture.LoopbackWs;
import com.marketdata.connectivity.connection.WebSocketConnection;
import com.marketdata.connectivity.dhan.*;
import com.marketdata.connectivity.heartbeat.HeartbeatMonitor;
import com.marketdata.connectivity.manager.DhanWebSocketConnectionManager;
import com.marketdata.connectivity.model.*;
import com.marketdata.connectivity.websocket.JavaNetDhanWebSocketClient;
import com.marketdata.observability.metrics.MarketDataMetricsFacade;
import io.zonky.test.db.postgres.embedded.EmbeddedPostgres;
import org.junit.jupiter.api.*;
import org.junit.jupiter.api.io.TempDir;
import org.springframework.test.util.ReflectionTestUtils;
import org.springframework.context.ApplicationEventPublisher;
import java.net.http.*;
import java.nio.ByteBuffer;
import java.nio.file.Path;
import java.time.*;
import java.util.*;
import java.util.concurrent.*;
import java.util.function.*;
import static com.marketdata.dhan.DhanAcquisitionTest.*;
import static org.awaitility.Awaitility.await;
import static org.junit.jupiter.api.Assertions.*;
import static org.mockito.Mockito.*;

class OpsDiagnostic {
    @TempDir Path receipts;
    final Map<WebSocket,LoopbackWs> peers=new ConcurrentHashMap<>();
    final Map<WebSocket,WebSocket.Listener> listeners=new ConcurrentHashMap<>();
    DhanWebSocketConnectionManager manager;
    static Set<Integer> ids(LoopbackWs p,int message,int code) throws Exception {
        var doc=JSON.readTree(p.messages().get(message));
        assertEquals(code,doc.path("RequestCode").asInt());
        var seen=new HashSet<Integer>();
        for (var instrument:doc.path("InstrumentList"))
            assertTrue(seen.add(instrument.path("SecurityId").asInt()));
        assertEquals(doc.path("InstrumentCount").asInt(),seen.size());
        return seen;
    }
    static int count(OpsRig rig,String product) {
        return rig.db.queryForObject("select count(*) from dhan_acquisition where product=?", Integer.class,product);
    }
    static void waitFor(Callable<Boolean> test) {
        await().atMost(Duration.ofSeconds(30)).until(test);
    }
    static byte[] tick(int segment,int id,float price) {
        return packet(2,16,segment,id).putFloat(price).putInt(TRADE).array();
    }
    static byte[] disconnect(int code) {
        return packet(50,10,0,0).putShort((short)code).array();
    }
    static String status(OpsRig rig,long id) {
        var row=rig.gateway.ordinary(60000).orElseThrow().instruments().stream().filter(
                q->q.segment().equals("NSE_FNO") && q.securityId()==id).findFirst().orElseThrow();
        return row.status();
    }
    @Test void exercise() throws Exception {
        try (var pg=EmbeddedPostgres.builder().start();
             var rig=new OpsRig(pg,receipts,null)) {
            try {
            var http=mock(HttpClient.class);
            var builder=mock(WebSocket.Builder.class,RETURNS_SELF);
            when(http.newWebSocketBuilder()).thenReturn(builder);
            when(builder.buildAsync(any(),any())).thenAnswer(inv -> {
                var peer=new LoopbackWs();
                WebSocket.Listener listener=inv.getArgument(1);
                return rig.client.newWebSocketBuilder().buildAsync(peer.uri(),listener)
                    .thenApply(s->{peers.put(s,peer); listeners.put(s,listener); return s;});
            });
            ApplicationEventPublisher events=event->{
                if (event instanceof DhanConnectionStateManager.DhanConnectionStateChangedEvent e)
                    manager.onConnectionStateChanged(e);
                if (event instanceof DhanFeedDisconnectedEvent e)
                    manager.onFeedDisconnected(e);
            };
            var properties=DhanTestProperties.with(DhanTestProperties.liveDhan("local-fixture","123",2,3,"FULL"));
            var states=new DhanConnectionStateManager(events);
            var client=new JavaNetDhanWebSocketClient(http,mock(HeartbeatMonitor.class),states,null,
                    events,mock(MarketDataMetricsFacade.class),properties);
            manager=new DhanWebSocketConnectionManager(client,states,rig.auth,properties);
            ReflectionTestUtils.setField(client,"gateway",rig.gateway);
            ReflectionTestUtils.setField(manager,"gateway",rig.gateway);
            ReflectionTestUtils.setField(rig.gateway,"sockets",manager);
            ReflectionTestUtils.setField(rig.gateway,"refresh","INSTALLED");
            var initial=new LinkedHashSet<DhanInstrumentKey>();
            for(String name:List.of("SPOT","VIX","STOCK","ROOT-FUT","ROOT-CALL","ROOT-PUT"))
                initial.add(rig.roster.symbols.get(name).key());
            ReflectionTestUtils.setField(rig.gateway,"subscribed",Set.copyOf(initial));
            manager.subscribe(initial);
            manager.startConnections().get(20,TimeUnit.SECONDS);
            var spotId=rig.roster.spot().key();
            var callKey=rig.roster.symbols.get("ROOT-CALL").key();
            var stock=rig.roster.symbols.get("STOCK").key();
            var second=rig.roster.symbols.get("ROOT-CALL2").key();
            var stable=manager.getConnections().stream().filter(c->manager.allocatedInstruments(c.getConnectionId()).contains(spotId))
                    .findFirst().orElseThrow();
            var moving=manager.getConnections().stream().filter(c->manager.allocatedInstruments(c.getConnectionId()).contains(callKey))
                    .findFirst().orElseThrow();
            var key=moving.getConnectionId();
            var healthy=peers.get(stable.getSocket());
            var original=peers.get(moving.getSocket());
            waitFor(()->original.messages().size()==1 && healthy.messages().size()==2);
            assertEquals(Set.of(21,31,32),ids(original,0,21));
            assertEquals(Set.of(11,12),ids(healthy,0,15));
            assertEquals(Set.of(11),ids(healthy,1,21));
            manager.subscribe(initial);manager.subscribe(initial);
            manager.unsubscribe(List.of(callKey));manager.unsubscribe(List.of(callKey));
            manager.subscribe(initial);manager.subscribe(initial);
            waitFor(()->original.messages().size()==3);
            assertEquals(Set.of(31),ids(original,1,22)); assertEquals(Set.of(31),ids(original,2,21));
            System.out.println("E10PROBE SUB12 one duplicate-safe remove/add initial=21,31,32 unchanged=11,12,11");
            original.binary(tick(2,777,71)); original.binary(tick(2,31,15));
            waitFor(()->count(rig,"QUARANTINE")==1 && count(rig,"LAST_PRICE")==1);
            assertTrue(rig.gateway.quote(callKey).isPresent());
            assertTrue(rig.gateway.quote(rig.roster.symbols.get("ROOT-PUT").key()).isEmpty());
            System.out.println("E10PROBE partial call received put silent invalid777 quarantined health="+rig.gateway.health().getStatus());
            assertEquals("MISSING_PRICE",status(rig,32));
            assertEquals("OBSERVED",status(rig,31));
            var q=rig.gateway.ordinary(60_000).orElseThrow();
            assertEquals(6,q.instruments().size());
            System.out.println("E10OPS missingPut=32 receivedCall=31 staleOrders="+q.instruments().stream().filter(i->i.status().equals("MISSING_PRICE")).count());
            original.send(0x02,Arrays.copyOf(tick(2,31,99),10));
            healthy.binary(tick(0,11,25050));waitFor(()->count(rig,"LAST_PRICE")==2);
            rig.gateway.reconcile();waitFor(()->original.messages().size()==5);
            assertEquals(Set.of(31,32),ids(original,3,22));assertEquals(Set.of(33,34),ids(original,4,21));
            original.send(0x80,Arrays.copyOfRange(tick(2,31,99),10,16));
            original.binary(tick(2,33,16));
            waitFor(()->count(rig,"QUARANTINE")==2 && count(rig,"LAST_PRICE")==3);
            assertTrue(rig.gateway.quote(callKey).isEmpty());
            exact(rig.gateway.quote(second).orElseThrow(),"/observations/0/fields/PRICE/number","16");
            assertEquals("OBSERVED",status(rig,33));
            assertEquals("MISSING_PRICE",status(rig,34));
            assertTrue(rig.gateway.ordinary(60_000).orElseThrow().instruments().stream().noneMatch(i->i.securityId()==31));
            healthy.binary(tick(0,11,25000));waitFor(()->count(rig,"LAST_PRICE")==4);
            rig.gateway.reconcile();waitFor(()->original.messages().size()==7);
            assertEquals(Set.of(33,34),ids(original,5,22));assertEquals(Set.of(31,32),ids(original,6,21));
            healthy.binary(tick(0,11,25200));waitFor(()->count(rig,"LAST_PRICE")==5);
            rig.gateway.reconcile();waitFor(()->original.messages().size()==9);
            assertEquals(Set.of(31,32),ids(original,7,22));assertEquals(Set.of(39,40),ids(original,8,21));
            System.out.println("E10PROBE SUB04,05,18 25000->25050->25000->25200 changes=3 old=99 quarantined replacement=16 final=21,39,40");
            var retired=moving.getSocket();
            original.binary(tick(2,21,29));
            waitFor(()->status(rig,21).equals("OBSERVED"));
            original.close();
            healthy.binary(tick(1,11,101));
            waitFor(()->moving.getSocket()!=retired && moving.getState()==ConnectionState.CONNECTED);
            var next=peers.get(moving.getSocket());
            waitFor(()->next.messages().size()==1);
            assertEquals(Set.of(21,39,40),ids(next,0,21));
            var future=rig.roster.symbols.get("ROOT-FUT").key();
            assertEquals("MISSING_PRICE",status(rig,21));
            next.binary(tick(2,21,32));
            waitFor(()->rig.gateway.quote(future).isPresent());
            listeners.get(retired).onBinary(retired,ByteBuffer.wrap(tick(2,21,81)),true);
            exact(rig.gateway.quote(future).orElseThrow(),"/observations/0/fields/PRICE/number","32");
            assertEquals("OBSERVED",status(rig,21));
            assertEquals(moving.dhanAttempt(),rig.gateway.ordinary(60_000).orElseThrow().instruments().stream()
                    .filter(i->i.securityId()==21).findFirst().orElseThrow().allocations().getFirst().attempt());
            System.out.println("E10OPS prior attempt withheld until current delivery, old listener fenced");
            var firstReconnect=moving.getSocket();
            next.send(0x88,new byte[]{3,(byte)232});
            healthy.binary(tick(1,11,102));
            waitFor(()->moving.getSocket()!=firstReconnect && moving.getState()==ConnectionState.CONNECTED);
            var fresh=peers.get(moving.getSocket());
            waitFor(()->fresh.messages().size()==1);
            assertEquals(Set.of(21,39,40),ids(fresh,0,21));
            waitFor(()->rig.gateway.quote(stock).map(s->s.at("/observations/0/fields/PRICE/number").asDouble()==102).orElse(false));
            assertEquals(2,healthy.messages().size());
            assertEquals(4,peers.size());
            System.out.println("E10PROBE REC11,12,13 SUB17 abrupt tcp+clean close count=2 replays=2 healthy subscriptions=unchanged price=102 retired81 ignored future=32");
            fresh.binary(disconnect(805));
            waitFor(()->count(rig,"DISCONNECT")==1);
            fresh.send(0x88,new byte[]{3,(byte)232});
            waitFor(()->moving.getState()==ConnectionState.SUSPENDED);
            assertEquals(3,manager.allocatedInstruments(key).size());
            assertEquals("DISCONNECTED",status(rig,21));
            System.out.println("E10OPS 805 retained allocations, disconnected status");
            assertTrue(rig.auth.hasUsableCredentials());
            assertFalse(rig.auth.dataDenied());
            assertEquals(4,peers.size());
            manager.forceReconnect(key).get(20,TimeUnit.SECONDS);
            var restored=peers.get(moving.getSocket());
            waitFor(()->restored.messages().size()==1);
            assertEquals(Set.of(21,39,40),ids(restored,0,21));
            restored.binary(tick(2,21,35));
            waitFor(()->rig.gateway.quote(future).map(s->s.at("/observations/0/fields/PRICE/number").asDouble()==35).orElse(false));
            assertEquals(5,peers.size());
            System.out.println("E10PROBE REC14 805 preserved pending 21,39,40, no auto-reconnect. Operator reconnect replayed exactly once, future35 confirmed");
            restored.binary(disconnect(806));
            waitFor(()->rig.auth.dataDenied());
            assertTrue(rig.auth.hasUsableCredentials());assertFalse(rig.gateway.canConnect());
            assertTrue(rig.gateway.ordinary(60_000).isEmpty());
            System.out.println("E10OPS 806 withheld after entitlement gate");
            assertThrows(ExecutionException.class,()->manager.forceReconnect(key).get(3,TimeUnit.SECONDS));
            System.out.println("E10PROBE 806 denied, current auth true. PG last="+count(rig,"LAST_PRICE")+" invalid="+count(rig,"QUARANTINE")+" controls="+count(rig,"DISCONNECT"));
            } finally {
                if (manager!=null) manager.stopAllConnections();
                for(var p:peers.values()) try {p.close();} catch (Exception e) { System.err.println("closed fixture "+e.getClass().getSimpleName()); }
            }
        }
    }
}
