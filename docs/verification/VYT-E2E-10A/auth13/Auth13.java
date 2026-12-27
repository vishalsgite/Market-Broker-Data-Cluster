package com.marketdata.connectivity.session;

import com.fasterxml.jackson.databind.ObjectMapper;
import com.marketdata.dhan.PackagedSessions;
import com.sun.net.httpserver.HttpExchange;
import io.zonky.test.db.postgres.embedded.EmbeddedPostgres;
import java.io.IOException;
import java.net.http.HttpClient;
import java.nio.charset.StandardCharsets;
import java.nio.file.Path;
import java.time.Clock;
import java.time.Duration;
import java.time.Instant;
import java.util.concurrent.*;
import java.util.concurrent.atomic.AtomicInteger;
import static org.junit.jupiter.api.Assertions.*;

/** Real operator replacements at two packaged origins, no automated challenge or external broker. */
public final class Auth13 {
    static final ObjectMapper JSON = new ObjectMapper().findAndRegisterModules();
    static final CountDownLatch waiting = new CountDownLatch(2);
    static final CountDownLatch finish = new CountDownLatch(1);
    static final AtomicInteger exchanges = new AtomicInteger(), denied = new AtomicInteger(), bad = new AtomicInteger();

    static void hold(HttpExchange x, boolean kite) throws IOException {
        try (x) {
            if (kite) {
                exchanges.incrementAndGet();
                var body = new String(x.getRequestBody().readAllBytes(), StandardCharsets.UTF_8);
                if (!x.getRequestMethod().equals("POST") || !body.contains("fixture_handoff_kite2")
                        || body.contains("synthetic_market_") || x.getRequestHeaders().containsKey("access-token"))
                    bad.incrementAndGet();
            } else {
                denied.incrementAndGet();
                if (!x.getRequestMethod().equals("GET") ||
                        !"synthetic_market_rejected".equals(x.getRequestHeaders().getFirst("access-token")))
                    bad.incrementAndGet();
            }
            waiting.countDown();
            try {
                if (!finish.await(6, TimeUnit.SECONDS)) throw new IOException("No overlap");
            } catch (InterruptedException interrupted) {
                Thread.currentThread().interrupt();
                throw new IOException("Interrupted");
            }
            var reply = (kite ? """
                    {"status":"success","data":{"user_id":"FIX123","api_key":"OFFLINE_TEST_ONLY",
                     "broker":"ZERODHA","access_token":"synthetic_market_replaced"}}
                    """ : "{}").getBytes(StandardCharsets.UTF_8);
            x.sendResponseHeaders(kite ? 200 : 401, reply.length);
            x.getResponseBody().write(reply);
        }
    }

    static HttpBrokerSessionClient kite(PackagedSessions k, boolean history) {
        var cfg = new BrokerSessionProperties(k.base, history ? "mbdc-history" : "mbdc",
                history ? "h".repeat(36) : PackagedSessions.KITE_LIVE, "fixture","FIX123","market",true,
                Duration.ofSeconds(2),Duration.ofMillis(100),Duration.ofSeconds(30),Duration.ofSeconds(4),
                Duration.ZERO,Duration.ofSeconds(2));
        return new HttpBrokerSessionClient(cfg,"OFFLINE_TEST_ONLY",JSON,Clock.systemUTC(),
                HttpClient.newBuilder().proxy(HttpClient.Builder.NO_PROXY).build());
    }

    static BrokerSessionClient.Credentials usable(HttpBrokerSessionClient live,
            HttpBrokerSessionClient history, long generation, String label, int slots) {
        var grant = live.current().orElseThrow();
        assertEquals(generation, grant.generation());
        assertTrue(grant.accessToken().equals("synthetic_market_" + label));
        assertEquals(grant, history.current().orElseThrow());
        assertTrue(live.claimSockets(slots));
        assertFalse(history.claimSockets(1));
        return grant;
    }

    public static void main(String[] args) throws Exception {
        var dir = Path.of(args[0]);
        try (var pg=EmbeddedPostgres.builder().start();
             var k=PackagedSessions.kite(pg,dir);
             var d=new PackagedSessions(pg,dir,false);
             var workers=Executors.newFixedThreadPool(2)) {
            k.kiteLogin();
            d.issue(1);
            var kl=kite(k,false);
            var kh=kite(k,true);
            var dl=HttpBrokerSessionClient.dhan(d.configuration(false),JSON,Clock.systemUTC());
            var dh=HttpBrokerSessionClient.dhan(d.configuration(true),JSON,Clock.systemUTC());
            Runnable poll=()->{kl.poll();kh.poll();dl.poll();dh.poll();};
            poll.run();
            var oldK=usable(kl,kh,1,"kite",2);
            var oldD=usable(dl,dh,1,"1",4);
            assertNotEquals(oldK.sessionId(),oldD.sessionId());
            System.out.println("AUTH-13 G1+G1 distinct. Live slots 2 and 4. History slots denied at both origins.");

            var kc=k.broker.createContext("/session/token",ex->hold(ex,true));
            var dc=d.broker.createContext("/v2/profile",ex->hold(ex,false));
            var success=workers.submit(()->{k.kiteLogin(2);return true;});
            var failure=workers.submit(()->d.issue("rejected",Instant.now().plusSeconds(600),"BROKER_REJECTED"));
            try {
                assertTrue(waiting.await(4,TimeUnit.SECONDS));
                poll.run();
                for (var c : new HttpBrokerSessionClient[]{kl,kh,dl,dh}) assertTrue(c.current().isEmpty());
            } finally {
                finish.countDown();
            }
            assertTrue(success.get(10,TimeUnit.SECONDS));
            failure.get(10,TimeUnit.SECONDS);
            k.broker.removeContext(kc);
            d.broker.removeContext(dc);
            assertEquals(1,exchanges.get());
            assertEquals(1,denied.get());
            assertEquals(0,bad.get());
            for(int i=0;i<3;i++) {
                poll.run();
                var fresh=usable(kl,kh,2,"replaced",2);
                assertNotEquals(oldK.sessionId(),fresh.sessionId());
                assertNotEquals(oldD.sessionId(),fresh.sessionId());
                assertFalse(kl.isUsable(1));
                assertTrue(dl.current().isEmpty() && dh.current().isEmpty());
                assertFalse(dl.claimSockets(1));
                assertFalse(dh.claimSockets(1));
                assertEquals(1,dl.status().generation());
            }
            System.out.println("AUTH-13 concurrent provider requests Kite=1 Dhan=1 misrouted=0. Dhan 401, live+history withheld, claims denied. Kite G2 and two slots available for three polls.");
            d.issue(2);
            poll.run();
            var nowK=usable(kl,kh,2,"replaced",2);
            var nowD=usable(dl,dh,2,"2",4);
            assertNotEquals(nowK.sessionId(),nowD.sessionId());
            assertNotEquals(oldD.sessionId(),nowD.sessionId());
            kl.releaseSockets();
            dl.releaseSockets();
            System.out.println("PASS AUTH-13 Dhan fresh owner replacement restored G2. Kite retained G2. No shared credential.");
        }
    }
}
