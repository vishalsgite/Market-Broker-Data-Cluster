package com.marketdata.connectivity.session;
import static org.junit.jupiter.api.Assertions.*;
import com.fasterxml.jackson.databind.ObjectMapper;
import java.nio.file.Path;
import java.net.http.HttpClient;
import java.time.*;
import java.util.*;
import com.marketdata.dhan.ColdSessions;
import io.zonky.test.db.postgres.embedded.EmbeddedPostgres;
public final class ColdJoin {
  static final ObjectMapper JSON=new ObjectMapper().findAndRegisterModules();
  public static void main(String[] args) throws Exception {
    var dir=Path.of(args[0]);
    try(var pg=EmbeddedPostgres.builder().start();var k=ColdSessions.kite(pg,dir);var d=new ColdSessions(pg,dir,false)){
      var kcfg=new BrokerSessionProperties(k.base,"mbdc",ColdSessions.KITE_LIVE,"fixture","FIX123","market",true,
           Duration.ofSeconds(2),Duration.ofMillis(100),Duration.ofSeconds(30),Duration.ofSeconds(4),
           Duration.ZERO,Duration.ofSeconds(1));
      var clock=Clock.systemUTC();
      var kite=new HttpBrokerSessionClient(kcfg,"OFFLINE_TEST_ONLY",JSON,clock,HttpClient.newHttpClient());
      var dhan=HttpBrokerSessionClient.dhan(d.configuration(false),JSON,clock);
      var history=HttpBrokerSessionClient.dhan(d.configuration(true),JSON,clock);
      for(int step=0;step<3;step++) {
        if(step==1)k.start();
        if(step==2)d.start();
        for(int i=0;i<3;i++) {
          kite.poll();dhan.poll();
          assertEquals(step<1?"BSS_UNAVAILABLE":"WAITING_FOR_AUTH",kite.status().state());
          assertEquals(step<2?"BSS_UNAVAILABLE":"WAITING_FOR_AUTH",dhan.status().state());
          assertTrue(kite.current().isEmpty() && dhan.current().isEmpty());
          assertFalse(kite.claimSockets(1)); assertFalse(dhan.claimSockets(1));
          Thread.sleep(120);
        }
      }
      System.out.println("SYNC-02 dual origin down, Kite-only empty, then two empty. Nine loops, zero grants");
      k.kiteLogin();
      d.issue(1);
      kite.poll();dhan.poll();history.poll();
      assertTrue(kite.isUsable(1));assertTrue(dhan.isUsable(1));assertTrue(history.isUsable(1));
      assertNotEquals(kite.current().get().sessionId(),dhan.current().get().sessionId());
      assertEquals(history.current().get().sessionId(),dhan.current().get().sessionId());
      assertTrue(kite.claimSockets(2));assertTrue(dhan.claimSockets(4));
      assertFalse(dhan.claimSockets(5));assertFalse(history.claimSockets(1));
      var kc=JSON.readTree(k.request("/internal/v1/kite/status",ColdSessions.KITE_LIVE,null).body()).path("session");
      var sc=JSON.readTree(k.request("/internal/v1/kite/status","s".repeat(36),null).body()).path("session");
      assertEquals(kc,sc);assertEquals(kite.current().get().sessionId().toString(),kc.path("sessionId").textValue());
      assertTrue(kc.path("revision").asLong()>=1 && kc.path("usable").asBoolean());
      assertEquals(kite.status().expiresAt(),Instant.parse(kc.path("expiresAt").textValue()));
      assertTrue(Instant.parse(sc.path("usableUntil").textValue()).isAfter(Instant.now()));
      System.out.println("API-12 HIST-01 DUAL-01 exact G1 sessions and deadlines; distinct UUID, history denied live grant alongside 2+4 current scopes");
      d.owner("revoke",Map.of("generation",1,"mode","LOCAL"));
      dhan.poll();history.poll();kite.poll();
      assertTrue(dhan.current().isEmpty() && history.current().isEmpty());
      assertTrue(kite.isUsable(1));
      d.issue(2); dhan.poll();history.poll();kite.poll();
      assertTrue(dhan.isUsable(2));assertTrue(kite.isUsable(1));
      var last=System.nanoTime();
      var outcome=k.request("/owner/v1/kite/revoke",ColdSessions.KITE_OWNER,Map.of("generation",1,"mode","BROKER"));
      assertEquals(200,outcome.statusCode());
      assertEquals("BROKER_REVOKED",JSON.readTree(outcome.body()).get("outcome").asText());
      assertTrue(kite.isUsable(1));
      k.stop();kite.poll();
      org.awaitility.Awaitility.await().atMost(Duration.ofSeconds(6)).pollInterval(Duration.ofMillis(10)).until(()->!kite.isUsable(1));
      System.out.println("REAL-05 local cutoff ms since last contact="+(System.nanoTime()-last)/1000000);
      dhan.poll();assertTrue(dhan.isUsable(2));
      k.start();kite.poll();
      assertTrue(kite.current().isEmpty());assertEquals("REVOKED",kite.status().state());
      k.kiteLogin(2);kite.poll();dhan.poll();
      assertTrue(kite.isUsable(2));assertTrue(dhan.isUsable(2));
      assertNotEquals(kite.current().get().sessionId(),dhan.current().get().sessionId());
      kite.releaseSockets();dhan.releaseSockets();
      System.out.println("DUAL-05 withdrawal Dhan G1 and then Kite G1 independent, 2xG2 recovered, no authority substitution");
    }
  }
}
