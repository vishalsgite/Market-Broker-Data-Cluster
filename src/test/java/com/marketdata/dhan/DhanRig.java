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

/** A static synthetic grant and a real Dhan gateway. Only configuration, the
 * CSV download, socket allocation and heartbeat monitor are fixture boundaries. */
final class DhanRig implements AutoCloseable {
    private final java.util.concurrent.ScheduledExecutorService authority =
            java.util.concurrent.Executors.newSingleThreadScheduledExecutor();
    final HikariDataSource pool = new HikariDataSource();
    final JdbcTemplate db;
    final DhanStore store;
    final DhanAuthServiceImpl auth;
    final DhanGateway gateway;
    final DhanRoster roster;
    final KafkaTemplate<String,Object> producer;
    final HttpClient client=HttpClient.newBuilder().proxy(HttpClient.Builder.NO_PROXY).build();
    final DhanWebSocketConnectionManager routes=mock(DhanWebSocketConnectionManager.class);

    DhanRig(EmbeddedPostgres pg, Path receipts, EmbeddedKafkaKraftBroker broker) throws Exception {
        pool.setDataSource(pg.getPostgresDatabase());
        pool.setMaximumPoolSize(6);
        db=new JdbcTemplate(pool);
        for (String name : List.of("11__canonical_instrument_mapping","45__live_gateway_ownership",
                "51__typed_market_observations","54__gateway_generation","61__dhan_acquisition"))
            new ResourceDatabasePopulator(new ClassPathResource("db/migration/V"+name+".sql")).execute(pool);
        var owner=GatewayGenerationTest.gateway(db);
        owner.initialize();
        authority.scheduleWithFixedDelay(owner::checkRegistration,5,5,TimeUnit.SECONDS);
        var named=new NamedParameterJdbcTemplate(db);
        var mappings=new CanonicalInstrumentMappingServiceImpl(new JdbcCanonicalInstrumentRepository(named),
                new JdbcProviderInstrumentMappingRepository(named),event -> {});
        var props=DhanTestProperties.with(DhanTestProperties.liveDhan("local-fixture","123",2,16,"FULL"));
        auth=new DhanAuthServiceImpl(props);
        var entries=new ArrayList<DhanScripMasterParser.Entry>();
        DhanScripMasterParser.parse(new ByteArrayInputStream(CSV.getBytes(UTF_8)),entries::add);
        var kafka=new KafkaProperties();
        if (broker!=null) kafka.setBootstrapServers(List.of(broker.getBrokersAsString()));
        producer=broker==null ? null : new KafkaProducerConfig(JSON,kafka).durableKafkaTemplate();
        var settings=new DhanSettings("SPOT","VIX","ROOT","v1",List.of("STOCK"),1,1,1,List.of(),0,0,
                List.of(),List.of(),List.of(),2,Duration.ofSeconds(4),true,false,
                EnumSet.allOf(DhanSettings.Product.class),List.of("RSI_14"),"5",10,Duration.ofMinutes(1),Duration.ofMinutes(5),TOPIC);
        store=new DhanStore(owner,new ObservationJournal(db,JSON),JSON,db,producer,settings);
        ReflectionTestUtils.setField(store,"wideDepthTopic","offline.wide");
        store.openCustody(new MockEnvironment().withProperty(
                "marketdata.provider.dhan.pro.receipt-directory",receipts.toString()));
        roster=owner.withQuotePin(tx -> store.install(() -> {
            var r=new DhanRoster(settings,TODAY,entries,mappings::registerMapping);
            r.bind(auth.current().orElseThrow());
            return r;
        }));
        gateway=new DhanGateway(props,settings,owner,mock(DhanInstrumentMappingSyncService.class),
                mappings,auth,store,mock(WebSocketLivenessHealthIndicator.class),mock(HttpClient.class),false);
        ReflectionTestUtils.setField(gateway,"current",roster);
        ReflectionTestUtils.setField(gateway,"subscribed",roster.all.keySet());
        ReflectionTestUtils.setField(gateway,"sockets",routes);
    }

    final class Feed implements AutoCloseable {
        final LoopbackWs peer=new LoopbackWs();
        final UUID source;
        final WebSocket socket;
        final WebSocketConnection connection;
        Feed(int index, String... symbols) throws Exception {
            var id=ConnectionIdentifier.of("DHAN_WS_CONN_"+index);
            var assigned=new HashSet<DhanInstrumentKey>();
            for (String symbol:symbols) assigned.add(roster.symbols.get(symbol).key());
            when(routes.allocatedInstruments(id)).thenReturn(assigned);
            connection=new WebSocketConnection(id);
            var listener=new DhanWebSocketFrameListener(connection,mock(HeartbeatMonitor.class),
                    ()->{},null,code->{},new AtomicLong()) {
                @Override public void onError(WebSocket socket,Throwable error) {
                    for (Throwable cause=error;cause!=null;cause=cause.getCause())
                        System.err.println("E10 failure "+cause.getClass().getName()+" at "+cause.getStackTrace()[0]);
                    super.onError(socket,error);
                }
            };
            ReflectionTestUtils.setField(listener,"gateway",gateway);
            source=(UUID)ReflectionTestUtils.getField(listener,"source");
            socket=client.newWebSocketBuilder().buildAsync(peer.uri(),listener).get(10,TimeUnit.SECONDS);
        }
        @Override public void close() throws Exception {
            try {
                if (!socket.isOutputClosed()) socket.sendClose(1000,"finished").get(5,TimeUnit.SECONDS);
                peer.awaitClosed();
            } finally { peer.close(); }
        }
    }

    @Override public void close() throws Exception {
        authority.close();
        store.closeCustody();
        if (producer!=null) ((DefaultKafkaProducerFactory<?,?>)producer.getProducerFactory()).destroy();
        client.close();
        pool.close();
    }
}
