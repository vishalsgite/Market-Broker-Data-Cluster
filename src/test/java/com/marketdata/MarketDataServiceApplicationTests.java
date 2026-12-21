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
class MarketDataServiceApplicationTests {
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
    void quoteCacheSurvivesSubMillisecondModeChangeAndColdRead(
            @Autowired org.springframework.data.redis.core.RedisTemplate<String, Object> template,
            @Autowired com.marketdata.observability.metrics.MarketDataMetricsFacade metrics) {
        var warm = new com.marketdata.persistence.writer.RedisQuoteCacheWriter(template, Runnable::run, metrics);
        var cold = new com.marketdata.persistence.writer.RedisQuoteCacheWriter(template, Runnable::run, metrics);
        var mapper = new com.marketdata.persistence.mapper.DefaultPersistenceEntityMapper();
        var receipt = com.marketdata.ingestion.parser.KiteObservationTest.RECEIPT;
        for (int size : new int[]{184, 8}) {
            var bytes = com.marketdata.ingestion.parser.KiteObservationTest.frame(size);
            var event = com.marketdata.ingestion.parser.KiteObservationTest.event(bytes,
                    size == 184 ? receipt : receipt.plusNanos(1));
            warm.updateQuoteCache(mapper.toQuoteSnapshot(event));
        }
        var reloaded = cold.getLatestQuote(257).orElseThrow();
        assertThat(reloaded.lastUpdated()).isEqualTo(receipt.plusNanos(1));
        assertThat(reloaded.openInterest()).isNull();
        assertThat(reloaded.prior().receipt()).isEqualTo(receipt);
        assertThat(reloaded.prior().oi()).isEqualTo(1500L);
    }

    @Test
    void contextLoads(@Autowired InstrumentRepository repository, @Autowired InstrumentResolver resolver,
                      @Autowired LiveGatewayOwnership ownership,
                      @Autowired JdbcTemplate sql, @Autowired StringRedisTemplate redis,
                      @Autowired EmbeddedKafkaBroker broker) {
        assertThat(ownership.acceptsLiveWork()).isFalse();
        assertThat(sql.queryForObject("SELECT count(*) FROM live_gateway_ownership", Integer.class)).isZero();
        assertThat(sql.queryForObject("SELECT count(*) FROM instrument_master_versions WHERE status='ACTIVE'",
                Integer.class)).isOne();
        var active = repository.getActiveMasterVersion().orElseThrow();
        assertThat(active.sourceUrl()).isEqualTo("fixture://local/synthetic-master");
        assertThat(active.totalRecords()).isEqualTo(30001);
        assertThat(active.derivativeCount()).isOne();
        assertThat(resolver.getActiveMasterVersion()).isEqualTo(active.versionId());
        assertThat(resolver.resolveByToken(30001).orElseThrow().lotSize()).isOne();
        var option = repository.findDerivativeByTokenAndVersion(30001, active.versionId()).orElseThrow();
        assertThat(option.optionType()).isEqualTo(OptionType.CE);
        assertThat(option.strikePrice()).isEqualByComparingTo("125.123456");
        assertThat(option.tickSize()).isEqualByComparingTo("0.05");
        assertThat(sql.queryForList("""
                SELECT table_name || '.' || column_name || '=' || numeric_precision || ',' || numeric_scale
                FROM information_schema.columns WHERE table_schema = current_schema()
                AND table_name IN ('exchange_instruments', 'derivative_contracts', 'canonical_instruments',
                    'provider_instrument_master_snapshots', 'instrument_contract_spec_versions')
                AND column_name IN ('tick_size', 'strike_price', 'last_price')
                """, String.class)).contains(
                "exchange_instruments.tick_size=8,4", "exchange_instruments.last_price=12,4",
                "derivative_contracts.tick_size=18,6", "derivative_contracts.strike_price=18,6",
                "canonical_instruments.tick_size=18,6", "canonical_instruments.strike_price=18,6",
                "provider_instrument_master_snapshots.tick_size=18,6",
                "provider_instrument_master_snapshots.strike_price=18,6",
                "instrument_contract_spec_versions.tick_size=18,6");
        assertThat(sql.queryForObject("""
                SELECT data_type FROM information_schema.columns WHERE table_schema = current_schema()
                AND table_name = 'market_ticks' AND column_name = 'observation_provenance'
                """, String.class)).isEqualTo("jsonb");
        String key = UUID.randomUUID().toString();
        redis.opsForValue().set(key, active.versionId().toString());
        assertThat(redis.opsForValue().get(key)).isEqualTo(active.versionId().toString());
        assertThat(broker.getBrokersAsString()).isNotBlank();
    }

    @Test
    void migratedTimescaleProjection(@Autowired JdbcTemplate sql,
            @Autowired com.marketdata.persistence.repository.TimescaleTickRepository repository) {
        var mapper = new com.marketdata.persistence.mapper.DefaultPersistenceEntityMapper();
        var versions = java.util.stream.IntStream.of(11, 12).mapToObj(change -> mapper.toTickEntity(
                com.marketdata.ingestion.parser.KiteObservationTest.tick(
                        com.marketdata.ingestion.parser.KiteObservationTest.word(32, 24, change)))).toList();
        assertThat(repository.batchInsertTicks(versions)).isEqualTo(2);
        assertThat(repository.batchInsertTicks(versions)).isZero();
        assertThat(sql.queryForObject("SELECT count(*) FROM market_ticks WHERE tick_id=?",
                Integer.class, versions.getFirst().tickId())).isEqualTo(1);
        assertThat(sql.queryForObject("SELECT count(*) FROM market_tick_observations WHERE tick_id=?",
                Integer.class, versions.getFirst().tickId())).isEqualTo(2);
    }
}
