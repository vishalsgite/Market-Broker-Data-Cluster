package com.marketdata.dhan;

import com.fasterxml.jackson.databind.ObjectMapper;
import com.marketdata.connectivity.session.HttpBrokerSessionClient;
import io.zonky.test.db.postgres.embedded.EmbeddedPostgres;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.condition.EnabledIfSystemProperty;
import org.junit.jupiter.api.io.TempDir;
import java.nio.file.Path;
import java.time.*;
import java.util.*;

import static com.marketdata.dhan.PackagedSessions.*;
import static org.junit.jupiter.api.Assertions.*;

@EnabledIfSystemProperty(named="phase9.bss",matches=".+")
class ManagedSessionsTest {
    @Test void manualGenerationScopeAndRestart(@TempDir Path dir) throws Exception {
        try (var pg=EmbeddedPostgres.builder().start(); var app=new PackagedSessions(pg,dir,false)) {
            var history=HttpBrokerSessionClient.dhan(app.configuration(true),new ObjectMapper().findAndRegisterModules(),Clock.systemUTC());
            history.poll();
            assertTrue(history.current().isEmpty());
            app.issue("wrong",Instant.now().plusSeconds(600),"IDENTITY_MISMATCH");
            app.issue("expired",Instant.now().minusSeconds(1),"EXPIRED");
            app.reject=true;
            app.issue("rejected",Instant.now().plusSeconds(600),"BROKER_REJECTED");
            app.reject=false;
            app.issue(1);
            history.poll();
            var first=history.current().orElseThrow();
            assertTrue((PREFIX+"1").equals(first.accessToken()));
            assertFalse(history.claimSockets(1));
            assertEquals(409,app.request("/internal/v1/dhan/socket-owner",HISTORY,Map.of("instanceId",UUID.randomUUID())).statusCode());
            assertEquals(403,app.request("/owner/v1/dhan/login",LIVE,Map.of()).statusCode());
            assertEquals(403,app.request("/internal/v1/kite/status",LIVE,null).statusCode());
            var before=app.owner("status",null).path("revision").longValue();
            app.stop();
            history.poll();
            assertEquals("BSS_UNAVAILABLE_CACHED",history.status().state());
            org.awaitility.Awaitility.await().atMost(Duration.ofSeconds(5)).until(() -> history.current().isEmpty());
            app.start();
            history.poll();
            assertEquals(first.sessionId(),history.current().orElseThrow().sessionId());
            app.issue(2);
            history.poll();
            assertTrue(app.owner("status",null).path("revision").longValue()>before);
            assertEquals(2,history.current().orElseThrow().generation());
            history.reportTokenRejection(1);
            assertTrue(history.isUsable(2));
            assertEquals(400,app.request("/owner/v1/dhan/revoke",OWNER,Map.of("mode","BROKER","generation",2)).statusCode());
            app.owner("revoke",Map.of("mode","LOCAL","generation",2));
            history.poll();
            assertTrue(history.current().isEmpty());
            app.unknown=true;
            app.issue("uncertain",Instant.now().plusSeconds(600),"EXCHANGE_UNKNOWN");
            history.poll();
            assertTrue(history.current().isEmpty());
            assertEquals(409,app.request("/owner/v1/dhan/login",OWNER,Map.of()).statusCode());
        }
    }

    @Test void authorizedConsent(@TempDir Path dir) throws Exception {
        try (var pg=EmbeddedPostgres.builder().start(); var app=new PackagedSessions(pg,dir,true)) {
            app.issue(1);
            var live=HttpBrokerSessionClient.dhan(app.configuration(false),new ObjectMapper().findAndRegisterModules(),Clock.systemUTC());
            live.poll();
            assertTrue(live.isUsable(1));
            assertFalse(live.claimSockets(5));
            assertTrue(live.claimSockets(4));
            var second=HttpBrokerSessionClient.dhan(app.configuration(false),new ObjectMapper().findAndRegisterModules(),Clock.systemUTC());
            second.poll();
            assertFalse(second.claimSockets(1));
            live.releaseSockets();
        }
    }
}
