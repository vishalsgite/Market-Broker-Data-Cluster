package com.marketdata.dhan;
import com.marketdata.auth.service.DhanAuthServiceImpl;
import com.marketdata.config.application.*;
import com.marketdata.config.kafka.KafkaProducerConfig;
import com.marketdata.connectivity.dhan.*;
import com.marketdata.connectivity.heartbeat.HeartbeatMonitor;
import com.marketdata.connectivity.manager.DhanWebSocketConnectionManager;
import com.marketdata.connectivity.ownership.GatewayGenerationTest;
import com.marketdata.instrument.canonical.*;
import com.marketdata.instrument.dhan.*;
import com.marketdata.observation.ObservationJournal;
import io.zonky.test.db.postgres.embedded.EmbeddedPostgres;
import org.springframework.boot.autoconfigure.kafka.KafkaProperties;
import org.springframework.core.io.ClassPathResource;
import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.jdbc.core.namedparam.NamedParameterJdbcTemplate;
import org.springframework.jdbc.datasource.init.ResourceDatabasePopulator;
import org.springframework.kafka.test.EmbeddedKafkaKraftBroker;
import org.springframework.test.util.ReflectionTestUtils;
import java.net.http.*;
import java.time.*;
import java.util.*;
import static com.marketdata.dhan.DhanAcquisitionTest.*;
import com.marketdata.fixture.LoopbackWs;
import com.marketdata.connectivity.websocket.DhanWebSocketFrameListener;
import com.marketdata.connectivity.connection.WebSocketConnection;
import com.marketdata.connectivity.model.ConnectionIdentifier;
import com.marketdata.observability.health.WebSocketLivenessHealthIndicator;
import com.zaxxer.hikari.HikariDataSource;
import org.springframework.mock.env.MockEnvironment;
import org.springframework.kafka.core.*;
import java.io.ByteArrayInputStream;
import java.nio.file.Path;
import java.util.concurrent.atomic.AtomicLong;
import java.util.concurrent.TimeUnit;
import static java.nio.charset.StandardCharsets.UTF_8;
import static org.mockito.Mockito.*;

import static org.junit.jupiter.api.Assertions.*;
import static org.awaitility.Awaitility.await;
import com.marketdata.connectivity.websocket.JavaNetDhanWebSocketClient;
public class BudgetBridge {
    static void open(ManagedRig rig,int slots,int gen,ColdSessions bss) throws Exception {
        assertTrue(rig.auth.claim(slots));
        assertFalse(rig.auth.claim(slots+1));
        List<LoopbackWs> peers=new ArrayList<>();
        var session=rig.auth.current().orElseThrow();
        var http=mock(HttpClient.class);
        var builder=mock(WebSocket.Builder.class,RETURNS_SELF);
        when(http.newWebSocketBuilder()).thenReturn(builder);
        when(builder.buildAsync(any(),any())).thenAnswer(inv -> {
            var peer=new LoopbackWs();
            peers.add(peer);
            return rig.client.newWebSocketBuilder().buildAsync(peer.uri(),inv.getArgument(1));
        });
        var wire=new JavaNetDhanWebSocketClient(http,mock(HeartbeatMonitor.class),new DhanConnectionStateManager(e->{}),null,e->{},null,rig.props);
        ReflectionTestUtils.setField(wire,"gateway",rig.gateway);
        var id=ConnectionIdentifier.of("DHAN_WS_CONN_1");
        var conn=new WebSocketConnection(id);
        var stock=rig.roster.symbols.get("STOCK");
        var fut=rig.roster.symbols.get("ROOT-FUT");
        var option=rig.roster.symbols.get("ROOT-CALL");
        when(rig.routes.getConnections()).thenReturn(List.of(conn));
        when(rig.routes.allocatedInstruments(id)).thenReturn(Set.of(fut.key()));
        var specialist=new DhanSpecialists(http,rig.auth,rig.store,rig.owner);
        var channels=new ArrayList<DhanSpecialists.Channel>();
        channels.add(new DhanSpecialists.Channel(20,List.of(stock)));
        channels.add(new DhanSpecialists.Channel(200,List.of(fut)));
        channels.add(new DhanSpecialists.Channel(0,List.of(stock,rig.roster.spot())));
        if(slots==5)channels.add(new DhanSpecialists.Channel(200,List.of(option)));
        var listeners=new ArrayList<DhanSpecialists.Listener>();
        try {
            wire.connectManaged(conn,session,rig.auth).get(10,TimeUnit.SECONDS);
            wire.sendSubscribe(conn,ApplicationProperties.DhanSubscriptionMode.FULL,List.of(fut.key()));
            for(var c:channels) {
                var listener=specialist.new Listener(c,rig.roster);
                listeners.add(listener);listener.open();
            }
            await().atMost(Duration.ofSeconds(10)).until(()->peers.size()==slots &&
                  peers.stream().allMatch(p->p.messages().size()==1));
            assertThrows(IllegalStateException.class,()->rig.auth.reserve(session));
            var extra=specialist.new Listener(new DhanSpecialists.Channel(200,List.of(rig.roster.symbols.get("ROOT-PUT"))),rig.roster);
            extra.open();
            assertEquals(slots,peers.size());
            assertEquals(slots,ReflectionTestUtils.getField(rig.auth,"charged"));
            String[] ids={"21","11","21","11","31"};
            for(int i=0;i<slots;i++) {
                var req=JSON.readTree(peers.get(i).messages().getFirst());
                assertEquals(ids[i],req.findValue("SecurityId").asText());
            }
            System.out.println("WS-"+slots+" G"+gen+" connected="+slots+" extra refused peers="+peers.size());
            int before=rig.db.queryForObject("select count(*) from dhan_acquisition where product<>'ROSTER'",Integer.class);
            byte[] auction=packet(10,12,0,11).putFloat(25003).array();
            peers.get(0).binary(prices(8,21).putFloat(8,gen==1?100.25f:112.50f).array());
            peers.get(1).binary(side(20,51,11,20).array());
            peers.get(2).binary(side(200,41,21,200).array());
            peers.get(3).binary(auction);
            await().atMost(Duration.ofSeconds(15)).until(()->rig.db.queryForObject(
                "select count(*) from dhan_acquisition where product<>'ROSTER'",Integer.class)==before+4);
            var latest=rig.gateway.quote(fut.key()).orElseThrow();
            assertEquals(gen==1?100.25:112.50,latest.at("/observations/0/fields/PRICE/number").asDouble());
            if(gen==1 && slots==4) {
                bss.issue(2);rig.refresh(2);
                assertFalse(rig.gateway.authorized(session));
                peers.get(0).binary(prices(8,21).putFloat(8,999).array());
                peers.get(1).binary(side(20,51,11,1).array());
                peers.get(2).binary(side(200,41,21,1).array());
                peers.get(3).binary(packet(10,12,0,11).putFloat(999).array());
            }
            for(var l:listeners)l.close();
            wire.disconnect(conn,1000,"done").get(10,TimeUnit.SECONDS);
            for(var p:peers)p.awaitClosed();
            await().atMost(Duration.ofSeconds(10)).until(rig.auth::drained);
            assertEquals(before+4,rig.db.queryForObject(
                "select count(*) from dhan_acquisition where product<>'ROSTER'",Integer.class));
            System.out.println("PASS G"+gen+" active=4 retired="+(gen==1&&slots==4?4:0)+" chargedAfterClose=0");
        } finally {for(var peer:peers)peer.close();}
    }
    public static void main(String[] args) throws Exception {
        int n=Integer.getInteger("slots");
        Path dir=Path.of(args[0]);
        try(var pg=EmbeddedPostgres.builder().start();var bss=new ColdSessions(pg,dir,false)){
            bss.start();
            try(var rig=new ManagedRig(pg,dir,null,bss)){
                open(rig,n,1,bss);
                if(n==4){
                    rig.advance();
                    open(rig,n,2,bss);
                    assertEquals(2,rig.db.queryForObject("select count(*) from dhan_acquisition where product='FULL'",Integer.class));
                    assertTrue(rig.gateway.quote(rig.roster.symbols.get("ROOT-FUT").key()).isEmpty());
                    System.out.println("ROT-08 four restored, active price=112.50");
                }
            }
        }
    }
}
