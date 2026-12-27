package com.marketdata.dhan;

import com.marketdata.connectivity.dhan.*;
import com.marketdata.connectivity.heartbeat.HeartbeatMonitor;
import com.marketdata.connectivity.manager.DhanWebSocketConnectionManager;
import com.marketdata.connectivity.websocket.JavaNetDhanWebSocketClient;
import com.marketdata.fixture.LoopbackWs;
import com.marketdata.auth.service.DhanAuthServiceImpl;
import com.marketdata.config.application.*;
import com.fasterxml.jackson.databind.ObjectMapper;
import io.zonky.test.db.postgres.embedded.EmbeddedPostgres;
import java.net.http.*;
import java.nio.file.Path;
import java.time.*;
import java.util.*;
import java.util.concurrent.TimeUnit;
import org.springframework.test.util.ReflectionTestUtils;
import static com.marketdata.dhan.DhanAcquisitionTest.*;
import static org.awaitility.Awaitility.await;
import static org.junit.jupiter.api.Assertions.*;
import static org.mockito.Mockito.*;

public final class Ceiling {
    static final List<String> names=java.util.stream.IntStream.range(0,51).mapToObj(i->"EQ"+i).toList();
    static DhanSettings selection(int n) {
        var selected=names.subList(0,n);
        return new DhanSettings("SPOT","VIX","ROOT","v1",selected,1,1,1,List.of(),0,0,
                selected,List.of(),List.of(),2,Duration.ofSeconds(4),true,false,
                EnumSet.allOf(DhanSettings.Product.class),List.of("RSI_14"),"5",10,Duration.ofMinutes(1),Duration.ofMinutes(5),TOPIC);
    }
    public static void main(String[] args) throws Exception {
        var dir=Path.of(args[0]);
        try(var pg=EmbeddedPostgres.builder().start();var d=new ColdSessions(pg,dir,false)){
            d.start();
            try(var rig=new CeilingRig(pg,dir,null,d);
                var ordinary=new LoopbackWs();var depth=new LoopbackWs()) {
                var beans=new org.springframework.beans.factory.support.DefaultListableBeanFactory();
                beans.registerSingleton("mapper",JSON);
                assertThrows(IllegalArgumentException.class,()->new DhanAuthServiceImpl(rig.props,beans.getBeanProvider(ObjectMapper.class),beans.getBeanProvider(Clock.class),"HISTORICAL"));
                assertThrows(IllegalArgumentException.class,()->new DhanAuthServiceImpl(DhanTestProperties.with(d.configuration(true)),beans.getBeanProvider(ObjectMapper.class),beans.getBeanProvider(Clock.class),"GATEWAY"));
                System.out.println("HIST-02 mismatched live/history bindings rejected both ways");
                var budget=Integer.getInteger("slots");
                boolean single=budget==1;
                assertEquals(50,names.subList(0,50).size());
                assertThrows(IllegalArgumentException.class,()->selection(51).validate(1));
                selection(50).validate(1);
                assertTrue(rig.auth.claim(budget));
                assertFalse(rig.auth.claim(budget+1));
                var http=mock(HttpClient.class);
                var builder=mock(WebSocket.Builder.class,RETURNS_SELF);
                when(http.newWebSocketBuilder()).thenReturn(builder);
                var calls=new java.util.concurrent.atomic.AtomicInteger();
                when(builder.buildAsync(any(),any())).thenAnswer(inv->{
                    var peer=calls.incrementAndGet()==1?ordinary:depth;
                    return rig.client.newWebSocketBuilder().buildAsync(peer.uri(),inv.getArgument(1));
                });
                var state=new DhanConnectionStateManager(e->{});
                var wire=new JavaNetDhanWebSocketClient(http,mock(HeartbeatMonitor.class),state,null,e->{},null,rig.props);
                ReflectionTestUtils.setField(wire,"gateway",rig.gateway);
                var manager=new DhanWebSocketConnectionManager(wire,state,rig.auth,rig.props);
                ReflectionTestUtils.setField(manager,"gateway",rig.gateway);
                ReflectionTestUtils.setField(rig.gateway,"sockets",manager);
                var keys=names.subList(0,50).stream().map(symbol->rig.roster.symbols.get(symbol).key()).toList();
                manager.subscribe(keys.subList(0,12));
                manager.startConnections().get(20,TimeUnit.SECONDS);
                await().atMost(8,TimeUnit.SECONDS).until(()->ordinary.messages().size()==1);
                assertThrows(IllegalStateException.class,()->manager.subscribe(keys.subList(0,13)));
                var conn=manager.getPrimaryConnection().orElseThrow();
                assertEquals(Set.copyOf(keys.subList(0,12)),manager.allocatedInstruments(conn.getConnectionId()));
                var req=JSON.readTree(ordinary.messages().getFirst());
                assertEquals(12,req.get("InstrumentCount").intValue());
                var specialist=new DhanSpecialists(http,rig.auth,rig.store,rig.owner);
                specialist.plan(rig.roster);
                if(single) {
                    assertEquals(1,calls.get());
                    assertThrows(IllegalStateException.class,()->rig.auth.reserve(rig.auth.current().orElseThrow()));
                    System.out.println("SLOT-03 real ordinary accepted 12, BSS one slot denied extra channel");
                } else {
                    await().atMost(8,TimeUnit.SECONDS).until(()->depth.messages().size()==1);
                    var plan=JSON.readTree(depth.messages().getFirst());
                    assertEquals(23,plan.get("RequestCode").intValue());
                    assertEquals(50,plan.get("InstrumentCount").intValue());
                    assertEquals(keys.stream().map(DhanInstrumentKey::securityIdString).toList(),plan.findValuesAsText("SecurityId"));
                    assertEquals(2,calls.get());
                    System.out.println("WS-03 JDK ordinary 12 exact, refused 13. Specialist 50 exact ordered IDs, refused 51 before startup.");
                    specialist.stop();
                    depth.awaitClosed();
                }
                wire.disconnect(conn,1000,"finished").get(10,TimeUnit.SECONDS);
                manager.stopAllConnections();
                await().atMost(8,TimeUnit.SECONDS).until(rig.auth::drained);
            }
        }
        System.out.println("PASS Ceilings");
    }
}
