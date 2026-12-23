package com.marketdata;

import com.marketdata.connectivity.ownership.LiveGatewayOwnership;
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
                    csv.append("3,3,INDIA VIX,INDIA VIX,0,,0,0,0,EQ,INDICES,NSE\n");
                    for (int i = 4; i <= 30000; i++) {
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

    @Test
    void rewrittenInsertCountsAreNotReceiptCounts(@Autowired JdbcTemplate sql) {
        sql.execute((org.springframework.jdbc.core.ConnectionCallback<Void>) connection -> {
            try (var statement=connection.createStatement()) {
                statement.execute("CREATE TEMP TABLE rewrite_fixture (n bigint PRIMARY KEY)");
                try (var add=connection.prepareStatement("INSERT INTO rewrite_fixture(n) VALUES (?) ON CONFLICT(n) DO NOTHING")) {
                    for (int n=0;n<8;n++) {add.setLong(1,n);add.addBatch();}
                    var counts=add.executeBatch();
                    try (var r=statement.executeQuery("SELECT count(*) FROM rewrite_fixture")) {
                        assertThat(r.next()).isTrue();
                        assertThat(r.getInt(1)).isEqualTo(8);
                        System.out.printf("R22 BATCH %d,%d,%d%n",counts.length,
                                java.util.Arrays.stream(counts).filter(x->x>0).count(),r.getInt(1));
                    }
                } finally {statement.execute("DROP TABLE pg_temp.rewrite_fixture");}
            }
            return null;
        });
    }

    @Test
    void qualifyAsynchronousRoster(@Autowired com.marketdata.instrument.kite.KiteMappingAuthority authority,
                                   @Autowired JdbcTemplate sql, @Autowired InstrumentResolver resolver,
                                   @Autowired com.marketdata.instrument.canonical.CanonicalInstrumentIdResolver ids,
                                   @Autowired com.marketdata.persistence.writer.RedisQuoteCacheWriter cache) throws Exception {
        org.awaitility.Awaitility.await().atMost(java.time.Duration.ofMinutes(25)).until(() ->
                authority.current().filter(a -> a.ready() || a.failures() != 0).isPresent());
        var active = authority.current().orElseThrow();
        assertThat(active.failures()).isZero();
        assertThat(active.ready()).isTrue();
        assertThat(active.master()).isEqualTo(resolver.getActiveMasterVersion());
        var digest = java.security.MessageDigest.getInstance("SHA-256");
        var position = new java.util.concurrent.atomic.AtomicInteger();
        sql.query("""
                SELECT x.instrument_token,x.exchange_token,x.version_id,c.canonical_instrument_id,c.exchange,
                       c.segment,c.instrument_class,c.underlying,c.trading_symbol,c.expiry_date,c.strike_price,
                       c.option_type,c.lot_size,c.tick_size
                FROM kite_activation_binding b JOIN kite_master_activation a USING(activation)
                JOIN exchange_instruments x ON x.version_id=a.version_id AND x.instrument_token=b.instrument_token
                JOIN canonical_instruments c ON c.canonical_instrument_id=b.canonical_instrument_id
                JOIN provider_instrument_mappings m ON m.provider='KITE' AND m.effective_to IS NULL
                  AND m.mapping_version=b.mapping_version AND m.provider_instrument_id=b.instrument_token::text
                  AND m.canonical_instrument_id=c.canonical_instrument_id AND m.mapping_status='ACTIVE'
                  AND m.exchange=c.exchange AND m.segment=c.segment AND m.validation_status='VALID'
                JOIN provider_instrument_master_snapshots p ON p.run_id=a.run_id AND p.provider=m.provider
                  AND p.provider_instrument_id=m.provider_instrument_id AND p.trading_symbol=c.trading_symbol
                  AND p.underlying=c.underlying AND p.instrument_class=c.instrument_class
                  AND p.expiry_date IS NOT DISTINCT FROM c.expiry_date AND p.option_type IS NOT DISTINCT FROM c.option_type
                  AND p.strike_price IS NOT DISTINCT FROM c.strike_price AND p.exchange=c.exchange AND p.segment=c.segment
                JOIN instrument_contract_spec_versions s ON s.provider=m.provider AND s.provider_instrument_id=m.provider_instrument_id
                  AND s.canonical_instrument_id=c.canonical_instrument_id AND s.effective_to IS NULL
                  AND s.lot_size=c.lot_size AND s.tick_size=c.tick_size AND s.lot_size=p.lot_size AND s.tick_size=p.tick_size
                WHERE a.activation=? ORDER BY b.instrument_token
                """, (org.springframework.jdbc.core.RowCallbackHandler) r -> {
            int i=position.incrementAndGet();
            String symbol=switch(i) {
                case 1 -> "NIFTY 50";
                case 2 -> "NIFTY BANK";
                case 3 -> "INDIA VIX";
                case 30001 -> "SYNCE";
                default -> "EQ"+i;
            };
            String expected = i<=3 ? "NSE|INDICES|INDEX|"+symbol+"||||"+symbol
                    : i==30001 ? "NFO|NFO-OPT|OPTION|SYN|2026-12-29|125.123456|CE|SYNCE"
                    : "NSE|NSE|EQUITY|SYN||||"+symbol;
            String actual = String.join("|",r.getString(5),r.getString(6),r.getString(7),r.getString(8),
                    java.util.Objects.toString(r.getDate(10),""),java.util.Objects.toString(r.getBigDecimal(11),""),
                    java.util.Objects.toString(r.getString(12),""),r.getString(9));
            assertThat(actual).as("token %s",i).isEqualTo(expected);
            assertThat(r.getInt(1)).isEqualTo(i);
            assertThat(r.getInt(2)).isEqualTo(i);
            assertThat(r.getObject(3)).isEqualTo(active.master());
            UUID id=r.getObject(4,UUID.class);
            assertThat(id).isEqualTo(UUID.nameUUIDFromBytes(expected.getBytes(StandardCharsets.UTF_8)));
            assertThat(r.getInt(13)).isEqualTo(i<=3?0:1);
            assertThat(r.getBigDecimal(14)).isEqualByComparingTo(i<=3?"0":"0.05");
            if (i<=3) assertThat(sql.queryForObject("SELECT canonical_instrument_id FROM reference_index_catalog WHERE reference_code=?",
                    UUID.class,symbol.replace(' ','_'))).isEqualTo(id);
            digest.update((i+"|"+id+"\n").getBytes(StandardCharsets.UTF_8));
        },active.id());
        assertThat(position.get()).isEqualTo(30001);
        var kite=com.marketdata.instrument.canonical.ProviderName.KITE;
        var identity=UUID.nameUUIDFromBytes("NFO|NFO-OPT|OPTION|SYN|2026-12-29|125.123456|CE|SYNCE"
                .getBytes(StandardCharsets.UTF_8)).toString();
        assertThat(ids.resolve(kite,30001)).contains(identity);
        assertThat(ids.resolve(kite,30002)).isEmpty();
        assertThat(org.springframework.test.util.ReflectionTestUtils.getField(cache,"mapping")).isSameAs(authority);
        var time=sql.queryForObject("SELECT clock_timestamp()",java.sql.Timestamp.class).toInstant();
        var wire=new com.marketdata.common.models.WireObservation("KITE_V3",active.master(),0,null,
                new com.marketdata.observation.Delivery("KITE",new UUID(1,1),1,0,0));
        var captured=new com.marketdata.common.models.NormalizedTick(30001,time,java.math.BigDecimal.TEN,
                null,null,null,null,null,null,null,com.marketdata.normalization.model.TimestampSource.MISSING,
                null,null,null,null,wire);
        assertThat(com.marketdata.instrument.canonical.CanonicalInstrumentIdResolver.captured(ids,kite,captured))
                .contains(identity);
        assertThat(authority.atReceipt(30001,time).orElseThrow().versionId()).isEqualTo(active.master());
        assertThat(authority.interval(30001,time,time.plusNanos(1000))).contains(identity);
        assertThat(authority.interval(30001,java.time.Instant.EPOCH,time)).isEmpty();
        assertThat(sql.queryForObject("SELECT count(*) FROM provider_instrument_mappings WHERE provider='KITE' AND effective_to IS NULL",
                Integer.class)).isEqualTo(30001);
        System.out.printf("R22 ROSTER %d,%s%n",position.get(),java.util.HexFormat.of().formatHex(digest.digest()));
    }
}
