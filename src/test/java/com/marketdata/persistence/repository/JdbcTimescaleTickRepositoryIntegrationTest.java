package com.marketdata.persistence.repository;

import com.marketdata.persistence.entity.TickEntity;
import org.junit.jupiter.api.AfterAll;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.Test;
import org.opentest4j.TestAbortedException;
import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.jdbc.core.namedparam.NamedParameterJdbcTemplate;
import org.springframework.jdbc.datasource.DriverManagerDataSource;
import org.testcontainers.containers.PostgreSQLContainer;
import org.testcontainers.DockerClientFactory;

import java.math.BigDecimal;
import java.time.Instant;
import java.util.List;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;

class JdbcTimescaleTickRepositoryIntegrationTest {

    private static PostgreSQLContainer<?> postgres;
    private static JdbcTimescaleTickRepository repository;

    @BeforeAll
    static void startPostgresAndCreateSchema() throws Exception {
        String isolatedPort = System.getProperty("isolated.test.postgres.port");
        DriverManagerDataSource dataSource;
        if (isolatedPort != null && !isolatedPort.isBlank()) {
            int port = Integer.parseInt(isolatedPort);
            if (port < 1 || port > 65535) {
                throw new IllegalArgumentException("Invalid isolated PostgreSQL port");
            }
            String password = System.getenv("ISOLATED_TEST_POSTGRES_PASSWORD");
            if (password == null || password.isBlank()) {
                throw new IllegalStateException("Missing isolated PostgreSQL test password");
            }
            dataSource = new DriverManagerDataSource(
                    "jdbc:postgresql://127.0.0.1:" + port + "/isolated_s1_test", "isolated_s1_test", password);
        } else {
            if (!DockerClientFactory.instance().isDockerAvailable()) {
                throw new TestAbortedException("PostgreSQL integration test requires an available Docker daemon");
            }
            postgres = new PostgreSQLContainer<>("postgres:16-alpine");
            postgres.start();
            dataSource = new DriverManagerDataSource(
                    postgres.getJdbcUrl(), postgres.getUsername(), postgres.getPassword()
            );
        }
        JdbcTemplate jdbcTemplate = new JdbcTemplate(dataSource);
        jdbcTemplate.execute("""
                CREATE TABLE market_ticks (
                    tick_id UUID NOT NULL,
                    time TIMESTAMPTZ NOT NULL,
                    system_ingress_time TIMESTAMPTZ NOT NULL,
                    instrument_token BIGINT NOT NULL,
                    last_price NUMERIC NOT NULL,
                    last_traded_quantity INTEGER,
                    volume_traded BIGINT,
                    average_traded_price NUMERIC,
                    open_interest BIGINT,
                    open_interest_day_high BIGINT,
                    open_interest_day_low BIGINT,
                    total_buy_quantity INTEGER,
                    total_sell_quantity INTEGER,
                    exchange_timestamp TIMESTAMPTZ,
                    last_traded_timestamp TIMESTAMPTZ,
                    observation_provenance JSONB,
                    market_depth JSONB,
                    canonical_instrument_id UUID,
                    PRIMARY KEY (time, instrument_token, tick_id)
                )
                """);
        jdbcTemplate.execute(java.nio.file.Files.readString(java.nio.file.Path.of(
                "src/main/resources/db/migration/V50__market_tick_deliveries.sql")));
        repository = new JdbcTimescaleTickRepository(
                jdbcTemplate, new NamedParameterJdbcTemplate(jdbcTemplate)
        );
    }

    @AfterAll
    static void stopPostgres() {
        if (postgres != null) {
            postgres.stop();
        }
    }

    @Test
    void batchPersistsNormalizedTickAndCanReadItBack() {
        Instant eventTime = Instant.parse("2026-11-08T10:00:00Z");
        Instant ingressTime = eventTime.plusMillis(3);
        Instant lastTradedTime = eventTime.minusMillis(2);
        TickEntity tick = new TickEntity(
                null, eventTime, ingressTime, 7654321L, new BigDecimal("123.45"),
                5, 1200L, new BigDecimal("122.98"), 300L, 400L, 250L, 40, 50,
                eventTime.minusMillis(1), lastTradedTime, null, null
        );

        int inserted = repository.batchInsertTicks(List.of(tick));
        List<TickEntity> persisted = repository.findTicksByTokenAndTimeRange(
                7654321L, eventTime.minusSeconds(1), eventTime.plusSeconds(1), 10
        );

        assertTrue(inserted >= 1);
        assertEquals(1, persisted.size());
        assertEquals(7654321L, persisted.getFirst().instrumentToken());
        assertEquals(new BigDecimal("123.45"), persisted.getFirst().lastPrice());
        assertEquals(ingressTime, persisted.getFirst().systemIngressTimestamp());
        assertEquals(40, persisted.getFirst().totalBuyQuantity());
        assertEquals(50, persisted.getFirst().totalSellQuantity());
        assertEquals(eventTime.minusMillis(1), persisted.getFirst().exchangeTimestamp());
        // Task 2.17: last-traded timestamp must round-trip distinctly from exchange timestamp.
        assertEquals(lastTradedTime, persisted.getFirst().lastTradedTimestamp());
    }

    @Test
    void refusesConflictingWireEvidenceWithoutChangingLegacyTickIds() {
        var mapper = new com.marketdata.persistence.mapper.DefaultPersistenceEntityMapper();
        // A genuine conflict reuses the same capture, not just the same legacy fingerprint.
        var capture = com.marketdata.observation.Delivery.accept();
        var price = new com.marketdata.normalization.unit.SegmentPriceUnitConverter();
        var normalizer = new com.marketdata.normalization.mapper.DefaultTickNormalizationMapper(price,
                new com.marketdata.normalization.unit.VolumeAndOiNormalizer(),
                new com.marketdata.normalization.timestamp.ExchangeTimestampNormalizer(),
                new com.marketdata.normalization.mapper.DepthNormalizationMapper(price));
        var rows = java.util.stream.IntStream.of(11, 12).mapToObj(value -> {
            var bytes = com.marketdata.ingestion.parser.KiteObservationTest.word(32, 24, value);
            var receipt = com.marketdata.ingestion.parser.KiteObservationTest.RECEIPT;
            var packet = new com.marketdata.ingestion.parser.KiteBinaryPacketDecoder().decode(
                    new com.marketdata.ingestion.model.RawPacketEnvelope(bytes, 0, bytes.length, 1, receipt, "fixture", capture));
            return mapper.toTickEntity(normalizer.mapToNormalizedEvent(packet.getFirst(), null, receipt).tick());
        }).toList();
        assertEquals(rows.getFirst().tickId(), rows.getLast().tickId());
        assertEquals(1, repository.batchInsertTicks(List.of(rows.getFirst())));
        assertEquals(0, repository.batchInsertTicks(List.of(rows.getFirst())));
        org.junit.jupiter.api.Assertions.assertThrows(IllegalStateException.class,
                () -> repository.batchInsertTicks(List.of(rows.getLast())));
    }
}
