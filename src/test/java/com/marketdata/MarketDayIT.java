package com.marketdata;

import com.fasterxml.jackson.databind.ObjectMapper;
import com.marketdata.connectivity.manager.WebSocketConnectionManagerImpl;
import com.marketdata.connectivity.session.BrokerSessionClient;
import com.marketdata.dhan.DhanGateway;
import com.marketdata.dhan.HybridAuthority;
import com.marketdata.dhan.HybridPolicy;
import org.springframework.context.ApplicationContext;
import com.marketdata.fixture.LoopbackWs;
import com.marketdata.instrument.kite.KiteMappingAuthority;
import com.marketdata.instrument.provider.InstrumentProvider;
import com.marketdata.persistence.writer.RedisQuoteCacheWriter;
import com.marketdata.subscription.repository.SubscriptionRepository;
import java.net.URI;
import java.net.http.*;
import java.time.*;
import java.util.*;
import java.util.concurrent.*;
import org.apache.kafka.clients.consumer.KafkaConsumer;
import org.apache.kafka.common.serialization.StringDeserializer;
import org.junit.jupiter.api.*;
import org.springframework.beans.factory.SmartInitializingSingleton;
import org.springframework.beans.factory.annotation.*;
import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.boot.test.context.TestConfiguration;
import org.springframework.boot.test.mock.mockito.MockBean;
import org.springframework.context.annotation.*;
import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.kafka.test.EmbeddedKafkaBroker;
import org.springframework.kafka.test.context.EmbeddedKafka;
import org.springframework.test.context.*;
import org.springframework.test.annotation.DirtiesContext;

import static com.marketdata.HybridGatewayTest.*;
import static org.awaitility.Awaitility.await;
import static org.junit.jupiter.api.Assertions.*;
import static org.mockito.Mockito.*;

/** Explicit rehearsal. Both BSS processes and all socket peers are loopback fixtures. */
@SpringBootTest
@EmbeddedKafka(partitions=1, topics={"fixture.dhan","fixture.wide","marketdata.ticks.normalized"},
        bootstrapServersProperty="spring.kafka.bootstrap-servers",
        brokerProperties={"transaction.state.log.replication.factor=1","transaction.state.log.min.isr=1"})
@DirtiesContext(classMode=DirtiesContext.ClassMode.AFTER_EACH_TEST_METHOD)
class MarketDayIT {
    private final static Duration TIMEOUT=Duration.ofSeconds(60);
    @MockBean(name="wsHttpClient") HttpClient outbound;

    @DynamicPropertySource
    static void setup(DynamicPropertyRegistry registry) throws Exception {
        assertTrue(Boolean.getBoolean("isolated.test.infrastructure"));
        assertNotNull(System.getProperty("phase9.bss"));
        for (var pair:HybridGatewayTest.class.getAnnotation(SpringBootTest.class).properties()) {
            int p=pair.indexOf('=');
            registry.add(pair.substring(0,p),()->pair.substring(p+1));
        }
        HybridGatewayTest.provisionBrokers(registry,1800);
    }

    @AfterAll static void close() throws Exception { HybridGatewayTest.release(); }

    @TestConfiguration(proxyBeanMethods=false)
    static class Fixture {
        @Bean @Primary InstrumentProvider master() { return new HybridGatewayTest.Fixture().syntheticMaster(); }
        @Bean Peers peers(@Qualifier("wsHttpClient") HttpClient client) { return new Peers(client); }
    }

    static final class Peers implements SmartInitializingSingleton, AutoCloseable {
        final ScheduledExecutorService keepalive=Executors.newSingleThreadScheduledExecutor();
        final HttpClient routed;
        final HttpClient local=HttpClient.newBuilder().proxy(HttpClient.Builder.NO_PROXY).build();
        final List<LoopbackWs> kite=new CopyOnWriteArrayList<>(),dhan=new CopyOnWriteArrayList<>(),
                twenty=new CopyOnWriteArrayList<>(),deep=new CopyOnWriteArrayList<>();
        com.sun.net.httpserver.HttpServer csv;
        Peers(HttpClient routed) { this.routed=routed; }
        @Override public void afterSingletonsInstantiated() {
            try {
                assertTrue(mockingDetails(routed).isMock());
                csv=com.sun.net.httpserver.HttpServer.create(new java.net.InetSocketAddress("127.0.0.1",0),0);
                csv.createContext("/test.csv",e -> {
                    var bytes=HybridGatewayTest.Fixture.dhanMaster().getBytes(java.nio.charset.StandardCharsets.UTF_8);
                    try(e){e.sendResponseHeaders(200,bytes.length);e.getResponseBody().write(bytes);}
                });
                csv.start();
                // Emit real control frames during packaged BSS restarts. A retired peer can close mid-ping.
                keepalive.scheduleAtFixedRate(()->{
                    for(var group:List.of(kite,dhan,twenty,deep)) if(!group.isEmpty()) {
                        try { group.getLast().send(0x89,new byte[]{1}); }
                        catch (Exception retired) { /* transport lifecycle asserted by roster and delivery checks */ }
                    }
                },2,2,TimeUnit.SECONDS);
                doAnswer(c -> {
                    HttpRequest req=c.getArgument(0);
                    assertEquals("/test.csv",req.uri().getPath());
                    return local.send(HttpRequest.newBuilder(URI.create("http://127.0.0.1:"+csv.getAddress().getPort()+"/test.csv"))
                            .build(),HttpResponse.BodyHandlers.ofInputStream());
                }).when(routed).send(any(),any());
                var builder=mock(WebSocket.Builder.class,RETURNS_SELF);
                when(routed.newWebSocketBuilder()).thenReturn(builder);
                when(builder.buildAsync(any(),any())).thenAnswer(c -> {
                    URI uri=c.getArgument(0);
                    List<LoopbackWs> peers=switch(uri.getHost()) {
                        case "127.0.0.1" -> kite;
                        case "api-feed.dhan.co" -> dhan;
                        case "depth-api-feed.dhan.co" -> twenty;
                        case "full-depth-api.dhan.co" -> deep;
                        default -> throw new AssertionError("unapproved transport");
                    };
                    var server=new LoopbackWs();
                    peers.add(server);
                    return local.newWebSocketBuilder().connectTimeout(Duration.ofSeconds(5))
                            .buildAsync(server.uri(),c.getArgument(1));
                });
            } catch(Exception e) { throw new AssertionError(e); }
        }
        @Override public void close() throws Exception {
            keepalive.shutdownNow();
            if(csv!=null) csv.stop(0);
            for(var group:List.of(kite,dhan,twenty,deep)) for(var p:group) p.close();
            local.shutdownNow();
        }
    }

    // Start another reference reader against the same retained transition, without creating another owner.
    static AnnotationConfigApplicationContext reader(ApplicationContext app, HybridPolicy policy) {
        var child=new AnnotationConfigApplicationContext();
        // Share the running beans without propagating this reader's close event to the gateway.
        var parent=(org.springframework.context.ConfigurableApplicationContext) app;
        child.getEnvironment().merge(parent.getEnvironment());
        child.getBeanFactory().setParentBeanFactory(parent.getBeanFactory());
        child.registerBean("candidatePolicy",HybridPolicy.class,()->policy,def->def.setPrimary(true));
        child.register(HybridAuthority.class);
        try {
            child.refresh();
            if (!child.containsLocalBean("hybridAuthority")) throw new IllegalStateException("Reader not started");
            return child;
        }
        catch (RuntimeException failure) { child.close(); throw failure; }
    }

    static void versionedRead(ApplicationContext app, UUID key, long original) {
        var policy=app.getBean(HybridPolicy.class);
        var update=policy.rules().stream().map(rule -> rule.group()!=HybridPolicy.Group.FUTURE ? rule :
                new HybridPolicy.Rule(rule.group(),rule.price(),HybridPolicy.Source.DHAN,rule.oi(),rule.day(),
                        rule.depth(),rule.freshness(),rule.priceFallback())).toList();
        var next=new HybridPolicy(true,"rehearsal-v2",policy.approval(),policy.kiteSpot(),policy.kiteContext(),
                policy.compare(),policy.transitionDelay(),update);
        long revision;
        try(var ctx=reader(app,next)) {
            var view=ctx.getBean(HybridAuthority.class).current(1026,key);
            revision=view.path("decisionId").longValue();
            assertTrue(revision>original);
            assertEquals("DHAN",view.at("/decision/selection/selected/VOLUME/source").asText());
            assertEquals("NEW_BASELINE",view.at("/decision/selection/volumeStatus").asText());
        }
        try(var ctx=reader(app,next)) {
            var changed=ctx.getBean(HybridAuthority.class);
            var replay=changed.replay(original);
            assertFalse(replay.path("currentPriceEligible").asBoolean(true));
            assertEquals(policy.version(),replay.at("/decision/policy").asText());
            assertEquals("KITE",replay.at("/decision/selection/selected/VOLUME/source").asText());
            assertEquals(revision,changed.current(1026,key).path("decisionId").longValue());
        }
        var incompatible=new HybridPolicy(true,policy.version(),policy.approval(),policy.kiteSpot(),policy.kiteContext(),
                policy.compare(),policy.transitionDelay(),update);
        var failure=assertThrows(org.springframework.beans.BeansException.class,()->reader(app,incompatible));
        assertEquals("Hybrid policy changed without a new version",failure.getMostSpecificCause().getMessage());
    }

    @Test void dualDay(@Autowired ApplicationContext app,@Autowired Peers peers, @Autowired BrokerSessionClient client,
            @Autowired WebSocketConnectionManagerImpl manager, @Autowired SubscriptionRepository subscriptions,
            @Autowired com.marketdata.auth.service.DhanAuthService dhanAuth,
            @Autowired DhanGateway gateway, @Autowired KiteMappingAuthority mappings, @Autowired HybridAuthority authority,
            @Autowired RedisQuoteCacheWriter cache, @Autowired JdbcTemplate db, @Autowired EmbeddedKafkaBroker broker,
            @Autowired ObjectMapper json) throws Exception {
        syntheticSession(db);
        var expected=new TreeMap<String,Integer>();
        for(var p:List.of("25000","15","100.25","100.25","100.25","100.25")) {
            int i=expected.size();
            expected.put("K/"+TOKENS[i]+"/"+p,3);
        }
        expected.put("D/11/LAST_PRICE/25000",2);
        expected.put("D/12/LAST_PRICE/15",1);
        expected.put("D/11/FULL/100.25",1);
        expected.put("D/21/FULL/100.25",1);
        expected.put("D/31/FULL/100.5",1);
        expected.put("D/32/FULL/100.25",1);
        expected.put("D/21/FULL/112.5",1);
        expected.put("D/11/DEPTH_20_ASK/20",1);
        expected.put("D/32/DEPTH_200_BID/200",1);
        System.out.println("DAY10 manifest "+expected);
        await().atMost(Duration.ofMinutes(25)).until(() -> mappings.current().orElseThrow().ready());
        await().atMost(TIMEOUT).until(() -> gateway.canConnect() && !peers.dhan.isEmpty());
        assertTrue(client.current().isEmpty());
        kiteSessions.kiteLogin();
        await().atMost(TIMEOUT).until(() -> client.isUsable(1));
        manager.startPrimaryConnection().get(15,TimeUnit.SECONDS);
        await().atMost(TIMEOUT).until(() -> !peers.kite.isEmpty()
                && manager.getPrimaryConnection().orElseThrow().getSocket()!=null);
        var id=manager.getPrimaryConnection().orElseThrow().getConnectionId().value();
        for(int i=0;i<6;i++){
            subscriptions.upsert(dispatched(mappings,i,id));
        }
        int s=now();
        var d=peers.dhan.getFirst();
        d.binary(dhan(2,16,0,11).putFloat(25000).putInt(s).array());
        d.binary(dhan(2,16,0,12).putFloat(15).putInt(s).array());
        d.binary(full(1,11,s,100.25f).array());
        d.binary(full(2,21,s,100.25f).array());
        peers.kite.getFirst().binary(kite(s));
        await().atMost(TIMEOUT).until(()->d.messages().stream().anyMatch(m->m.contains("\"SecurityId\":\"31\"")));
        d.binary(full(2,31,s,100.5f).array());
        d.binary(full(2,32,s,100.25f).array());
        await().atMost(TIMEOUT).until(()->!peers.twenty.isEmpty() && !peers.deep.isEmpty());
        peers.twenty.getFirst().binary(side(20,51,11,20).array());
        peers.deep.getFirst().binary(side(200,41,32,200).array());
        counts(db,6,8);
        var k=mappings.live(1026,false).orElseThrow().canonical();
        await().atMost(TIMEOUT).until(()->cache.getLatestQuote(1026).isPresent());
        var decision=authority.current(1026,k);
        var selection=decision.at("/decision/selection/selected");
        assertEquals("KITE",selection.at("/PRICE/source").asText());
        assertEquals("DHAN",selection.at("/OI/source").asText());
        assertEquals(5_000_000,selection.at("/OI/fields/OI/number").asLong(-1));
        assertEquals(1_000_000,selection.at("/VOLUME/fields/VOLUME/number").asLong(-1));
        assertEquals(100.25,selection.at("/PRICE/fields/PRICE/number").asDouble());
        System.out.println("DAY10 opening=14 primary=KITE OI=DHAN");
        versionedRead(app,k,decision.path("decisionId").longValue());
        sessions.restart();
        assertTrue(client.isUsable(1));
        peers.kite.getLast().binary(kite(now()));
        counts(db,12,8);
        kiteSessions.restart();
        await().atMost(TIMEOUT).until(gateway::canConnect);
        sessions.issue(2);
        await().atMost(TIMEOUT).until(()->peers.dhan.size()>=2 && dhanAuth.current().filter(a->a.generation()==2 && gateway.authorized(a)).isPresent()
                && !peers.dhan.getLast().messages().isEmpty());
        var current=peers.dhan.getLast();
        assertNotSame(d,current);
        current.binary(dhan(2,16,0,11).putFloat(25000).putInt(now()).array());
        current.binary(full(2,21,now(),112.5f).array());
        counts(db,12,10);
        assertEquals(Map.of("1",8,"2",2),db.query("""
                SELECT r.evidence#>>'{brokerSession,generation}' AS generation,count(*) AS n
                FROM dhan_acquisition d JOIN dhan_acquisition r
                  ON r.gateway=d.gateway AND r.master=d.master AND r.product='ROSTER'
                WHERE d.acknowledged_at IS NOT NULL GROUP BY 1
                """,rs->{
            Map<String,Integer> byGeneration=new HashMap<>();
            while(rs.next()) byGeneration.put(rs.getString("generation"),rs.getInt("n"));
            return byGeneration;
        }));
        var old=peers.kite.getLast();
        kiteSessions.kiteLogin(2);
        await().atMost(TIMEOUT).until(()->client.isUsable(2) && peers.kite.getLast()!=old
                && manager.getPrimaryConnection().orElseThrow().getSocket()!=null);
        peers.kite.getLast().binary(kite(now()));
        counts(db,18,10);
        var observed=new TreeMap<String,Integer>();
        var ids=new HashSet<String>();
        try(var consumer = new KafkaConsumer<String,String>(Map.of("bootstrap.servers",broker.getBrokersAsString(),
                "isolation.level","read_committed","enable.auto.commit",false),new StringDeserializer(),new StringDeserializer())) {
            var parts=List.of("marketdata.ticks.normalized","fixture.dhan","fixture.wide").stream()
                    .flatMap(t->consumer.partitionsFor(t).stream())
                    .map(p->new org.apache.kafka.common.TopicPartition(p.topic(),p.partition())).toList();
            consumer.assign(parts);
            consumer.seekToBeginning(parts);
            var ends=consumer.endOffsets(parts);
            long stop=System.nanoTime()+TimeUnit.SECONDS.toNanos(30);
            do {
                for(var record:consumer.poll(Duration.ofMillis(400))) {
                    var e=json.readTree(record.value());
                    String key;
                    if(record.topic().startsWith("fixture.")) {
                        assertFalse(e.path("analyticsEligible").asBoolean(true));
                        var delivery=e.path("delivery").asText();
                        assertTrue(ids.add(delivery));
                        assertTrue(db.queryForObject("select evidence=?::jsonb from dhan_acquisition where delivery=?",Boolean.class,record.value(),delivery));
                        var product=e.path("product").asText();
                        var value=product.startsWith("DEPTH") ? Integer.toString(e.at("/data/levels").size())
                            : new java.math.BigDecimal(e.at("/observations/0/fields/PRICE/number").asText()).stripTrailingZeros().toPlainString();
                        key="D/"+e.at("/binding/key/securityId").asText()+"/"+product+"/"+value;
                    } else {
                        var wire=e.at("/payload/wireObservation");
                        var delivery=json.treeToValue(wire.path("delivery"),com.marketdata.observation.Delivery.class);
                        assertTrue(ids.add(delivery.key()));
                        assertTrue(db.queryForObject("select observation_provenance->'wire'=?::jsonb from market_tick_deliveries where delivery_id=?",Boolean.class,wire.toString(),delivery.key()));
                        key="K/"+e.at("/metadata/instrumentToken").asText()+"/"+new java.math.BigDecimal(e.at("/payload/lastPrice").asText()).stripTrailingZeros().toPlainString();
                    }
                    observed.merge(key,1,Integer::sum);
                }
                if(parts.stream().allMatch(p->consumer.position(p)>=ends.get(p))) break;
            } while (System.nanoTime()<stop);
            for(var part:parts) assertEquals(ends.get(part).longValue(),consumer.position(part));
        }
        System.out.println("DAY10 observed "+observed);
        assertEquals(expected,observed);
        assertEquals(28,ids.size());
        assertEquals(0,db.queryForObject("select count(*) from historical_archive_outbox where provider='DHAN'",Integer.class));
        System.out.println("DAY10 PASS unique=28 pending=0 restarts=2 rotations=2");
    }

    static int now() { return Math.toIntExact(Instant.now().getEpochSecond()); }
    static void counts(JdbcTemplate db,int k,int d) {
        await().atMost(TIMEOUT).untilAsserted(()->{
            assertEquals(k,db.queryForObject("select count(*) from market_tick_deliveries",Integer.class));
            assertEquals(d,db.queryForObject("select count(*) from dhan_acquisition where acknowledged_at is not null",Integer.class));
        });
        System.out.printf("DAY10 committed kite=%d dhan=%d%n",k,d);
    }
}
