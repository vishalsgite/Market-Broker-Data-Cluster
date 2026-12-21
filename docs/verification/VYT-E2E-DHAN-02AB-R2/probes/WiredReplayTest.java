package com.marketdata;

import com.marketdata.connectivity.ownership.LiveGatewayOwnership;
import com.marketdata.instrument.kite.KiteInstrumentMappingSyncService;
import com.marketdata.instrument.model.OptionType;
import com.marketdata.instrument.provider.InstrumentProvider;
import com.marketdata.instrument.repository.InstrumentRepository;
import com.marketdata.instrument.resolver.InstrumentResolver;
import org.junit.jupiter.api.AfterAll;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.condition.EnabledIfSystemProperty;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.boot.test.context.TestConfiguration;
import org.springframework.boot.test.mock.mockito.MockBean;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Primary;
import org.springframework.data.redis.core.StringRedisTemplate;
import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.kafka.test.EmbeddedKafkaBroker;
import org.springframework.kafka.test.context.EmbeddedKafka;
import org.springframework.test.annotation.DirtiesContext;
import org.springframework.test.context.DynamicPropertyRegistry;
import org.springframework.test.context.DynamicPropertySource;
import org.testcontainers.containers.GenericContainer;
import org.testcontainers.containers.PostgreSQLContainer;
import org.testcontainers.utility.DockerImageName;

import java.io.ByteArrayInputStream;
import java.io.IOException;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.util.UUID;

import static org.assertj.core.api.Assertions.assertThat;

@SpringBootTest(properties = {
        "marketdata.live.role=HISTORICAL",
        "marketdata.broker-session.base-url=",
        "marketdata.broker-session.allow-insecure-mock=true",
        "marketdata.provider.kite.api-key=OFFLINE_TEST_ONLY",
        "marketdata.provider.kite.historical-api-enabled=false",
        "marketdata.provider.kite.instruments-url=http://127.0.0.1:1",
        "marketdata.provider.kite.historical-base-url=http://127.0.0.1:1",
        "marketdata.provider.kite.websocket-url=ws://127.0.0.1:1",
        "marketdata.provider.dhan.enabled=false",
        "marketdata.provider.dhan.live-feed-enabled=false",
        "marketdata.provider.dhan.rolling-option-enabled=false",
        "marketdata.provider.angel-one.live-feed-enabled=false",
        "marketdata.historical.enabled=false",
        "marketdata.historical.archive.remote.enabled=false",
        "marketdata.rust-sidecar.enabled=false"
})
@EmbeddedKafka(partitions = 1, bootstrapServersProperty = "spring.kafka.bootstrap-servers",
        brokerProperties = {"transaction.state.log.replication.factor=1", "transaction.state.log.min.isr=1"})
@DirtiesContext
@EnabledIfSystemProperty(named = "isolated.test.infrastructure", matches = "true")
class WiredReplayTest {
    private static final PostgreSQLContainer<?> DATABASE = new PostgreSQLContainer<>(
            DockerImageName.parse("timescale/timescaledb-ha:pg16").asCompatibleSubstituteFor("postgres"));
    private static final GenericContainer<?> REDIS = new GenericContainer<>("redis:7-alpine").withExposedPorts(6379);

    // Keep the asynchronous roster fan-out outside this startup test.
    @MockBean
    private KiteInstrumentMappingSyncService mappingListener;

    @DynamicPropertySource
    static void configureIsolatedDependencies(DynamicPropertyRegistry registry) throws IOException {
        DATABASE.start();
        REDIS.start();
        registry.add("spring.datasource.url", DATABASE::getJdbcUrl);
        registry.add("spring.datasource.username", DATABASE::getUsername);
        registry.add("spring.datasource.password", DATABASE::getPassword);
        registry.add("spring.data.redis.host", REDIS::getHost);
        registry.add("spring.data.redis.port", REDIS::getFirstMappedPort);
        registry.add("spring.data.redis.password", () -> "");
        var spool = Files.createTempDirectory("mbdc-context-");
        for (String path : new String[]{"persistence.fallback-spool-dir", "persistence.emergency-spool-dir",
                "publishing.fallback-spool-dir", "connectivity.raw-frame-spool-dir",
                "historical.archive.fallback-spool-dir"}) {
            registry.add("marketdata." + path, () -> spool.resolve(path).toString());
        }
    }

    @AfterAll
    static void stopFixtures() {
        try {
            REDIS.stop();
        } finally {
            DATABASE.stop();
        }
    }

    @TestConfiguration(proxyBeanMethods = false)
    static class Fixture {
        @Bean
        @Primary
        InstrumentProvider syntheticMaster() {
            return new InstrumentProvider() {
                public String getSourceUrl() {
                    return "fixture://local/synthetic-master";
                }

                public ByteArrayInputStream downloadInstrumentsStream() {
                    var csv = new StringBuilder("instrument_token,exchange_token,tradingsymbol,name,last_price,"
                            + "expiry,strike,tick_size,lot_size,instrument_type,segment,exchange\n"
                            + "1,1,NIFTY 50,NIFTY 50,0,,0,0,0,EQ,INDICES,NSE\n"
                            + "2,2,NIFTY BANK,NIFTY BANK,0,,0,0,0,EQ,INDICES,NSE\n");
                    for (int i = 3; i <= 30000; i++) {
                        csv.append(i).append(',').append(i).append(",EQ").append(i)
                                .append(",SYN,0,,0,0.05,1,EQ,NSE,NSE\n");
                    }
                    csv.append("30001,30001,SYNCE,SYN,0,2026-12-29,125.123456,0.05,1,CE,NFO-OPT,NFO\n");
                    return new ByteArrayInputStream(csv.toString().getBytes(StandardCharsets.UTF_8));
                }
            };
        }
    }


    @Test
    void threePacketsInRealComposition(
            @Autowired com.marketdata.normalization.service.MarketDataNormalizationServiceImpl router,
            @Autowired com.marketdata.quality.rule.TimestampFreshnessRule freshness,
            @Autowired com.marketdata.candle.aggregator.InMemoryCandleAggregator aggregator,
            @Autowired com.marketdata.candle.builder.RollingCandleBuffer buffer,
            @Autowired com.marketdata.subscription.selection.InMemoryMarketObservationProvider liquidity,
            @Autowired com.marketdata.persistence.writer.RedisQuoteCacheWriter quotes) {
        var at=java.time.Instant.ofEpochSecond(1750000010L);
        var clock=java.time.Clock.fixed(at,java.time.ZoneOffset.UTC);
        org.springframework.test.util.ReflectionTestUtils.setField(freshness,"clock",clock);
        org.springframework.test.util.ReflectionTestUtils.setField(aggregator,"clock",clock);
        var buf=java.nio.ByteBuffer.allocate(374).putShort((short)2);
        for(int i=0;i<2;i++){
            var packet=java.nio.ByteBuffer.wrap(com.marketdata.ingestion.parser.KiteObservationTest.frame(184));
            packet.putInt(64,(int)at.getEpochSecond());
            for(int rank=0;rank<5;rank++){
                packet.putInt(72+rank*12,12000+i-rank);
                packet.putInt(132+rank*12,12700+rank);
            }
            buf.put(packet.array(),2,186);
        }
        var feed=new com.marketdata.ingestion.parser.KiteBinaryPacketDecoder();
        var frame=new com.marketdata.ingestion.model.RawPacketEnvelope(buf.array(),0,374,0,at,"test");
        var packets=feed.decode(frame);
        int accepted=0;
        for(int index:new int[]{0,1,0})if(router.normalizeAndRoute(packets.get(index)).isSuccess())accepted++;
        var winner=liquidity.latest(257).orElseThrow().bestBid();
        var bar=buffer.getAllActiveBuckets().values().stream().mapToLong(x->x.getTickCount()).sum();
        var cached=quotes.getLatestQuote(257).orElseThrow().evidence().delivery();
        System.out.printf("PROBE springABA accepted=%d bid=%s liveBucket=%d cachePacket=%d%n",accepted,winner,bar,cached.packet());
        var previous=Boolean.getBoolean("previous");
        assertThat(accepted).isEqualTo(previous?3:2);
        assertThat(winner).isEqualByComparingTo(previous?"120.00":"120.01");
        assertThat(cached.packet()).isEqualTo(1);
    }
}
