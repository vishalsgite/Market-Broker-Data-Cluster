package com.marketdata.instrument.contractspec;

import com.marketdata.instrument.canonical.ProviderName;
import io.zonky.test.db.postgres.embedded.EmbeddedPostgres;
import org.flywaydb.core.Flyway;
import org.junit.jupiter.api.AfterAll;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.jdbc.core.namedparam.NamedParameterJdbcTemplate;

import javax.sql.DataSource;
import java.io.IOException;
import java.math.BigDecimal;
import java.time.Instant;
import java.util.Optional;
import java.util.UUID;

import static org.assertj.core.api.Assertions.assertThat;

/**
 * Task 2.8 real-Postgres evidence for {@link JdbcInstrumentContractSpecHistoryRepository}:
 * append-on-genuine-change, no-op on identical re-observation, stale/out-of-order
 * observation rejection, and point-in-time {@code resolveAsOf} lookup.
 */
class JdbcInstrumentContractSpecHistoryRepositoryPostgresTest {

    private static EmbeddedPostgres embeddedPostgres;
    private static DataSource dataSource;
    private JdbcInstrumentContractSpecHistoryRepository repository;
    private UUID canonicalInstrumentId;

    @BeforeAll
    static void startPostgresAndMigrate() throws IOException {
        embeddedPostgres = EmbeddedPostgres.builder().start();
        dataSource = embeddedPostgres.getPostgresDatabase();

        new JdbcTemplate(dataSource).execute("""
                CREATE TABLE canonical_instruments (
                    canonical_instrument_id UUID NOT NULL PRIMARY KEY,
                    instrument_class VARCHAR(16) NOT NULL,
                    underlying VARCHAR(64),
                    expiry_date DATE,
                    strike_price NUMERIC(18, 6),
                    option_type VARCHAR(2),
                    exchange VARCHAR(16) NOT NULL,
                    segment VARCHAR(16) NOT NULL,
                    lot_size INTEGER NOT NULL CONSTRAINT ck_canonical_lot_size CHECK (lot_size > 0),
                    tick_size NUMERIC(18, 6) NOT NULL CONSTRAINT ck_canonical_tick_size CHECK (tick_size > 0),
                    trading_symbol VARCHAR(64) NOT NULL,
                    status VARCHAR(16) NOT NULL
                )
                """);

        // V43 (Part 5, Prompt 5 of 5 / B3) ALTERs `archive_manifests` (created by V6, also
        // skipped by this baseline); stub matches V6's real schema closely enough to satisfy
        // that ALTER.
        new JdbcTemplate(dataSource).execute("""
                CREATE TABLE archive_manifests (
                    manifest_id UUID PRIMARY KEY,
                    trading_date DATE NOT NULL,
                    target_table VARCHAR(128) NOT NULL,
                    storage_uri TEXT NOT NULL,
                    record_count BIGINT NOT NULL DEFAULT 0,
                    compressed_size_bytes BIGINT NOT NULL DEFAULT 0,
                    checksum_sha256 VARCHAR(64) NOT NULL,
                    status VARCHAR(32) NOT NULL,
                    error_message TEXT,
                    started_at TIMESTAMPTZ NOT NULL,
                    completed_at TIMESTAMPTZ
                )
                """);

        com.marketdata.historical.coverage.CoverageSchemaFixture.install(dataSource);
        Flyway flyway = Flyway.configure()
                .dataSource(dataSource)
                .locations("classpath:db/migration")
                .baselineVersion("40")
                .baselineDescription("Pre-V41 schema stubbed (canonical_instruments, archive_manifests; see above)")
                .baselineOnMigrate(true)
                .load();
        com.marketdata.migration.MasterSchemaFixture.installAfterV38(dataSource);
        flyway.baseline();
        flyway.migrate();
    }

    @AfterAll
    static void stopPostgres() throws IOException {
        if (embeddedPostgres != null) {
            embeddedPostgres.close();
        }
    }

    @BeforeEach
    void setUp() {
        JdbcTemplate plain = new JdbcTemplate(dataSource);
        plain.execute("TRUNCATE TABLE instrument_contract_spec_versions");
        plain.execute("TRUNCATE TABLE canonical_instruments CASCADE");
        canonicalInstrumentId = UUID.randomUUID();
        plain.update("""
                INSERT INTO canonical_instruments (
                    canonical_instrument_id, instrument_class, exchange, segment, lot_size, tick_size,
                    trading_symbol, status
                ) VALUES (?, 'EQUITY', 'NSE', 'EQ', 1, 0.05, 'RELIANCE', 'ACTIVE')
                """, canonicalInstrumentId);
        repository = new JdbcInstrumentContractSpecHistoryRepository(new NamedParameterJdbcTemplate(dataSource));
    }

    @Test
    void firstObservationCreatesVersionOne() {
        Instant observedAt = Instant.parse("2026-01-01T00:00:00Z");
        repository.appendIfChanged(canonicalInstrumentId, ProviderName.KITE, "128031238",
                250, new BigDecimal("0.05"), ContractTradingStatus.ACTIVE, "INR", observedAt, "SYNC_1");

        Optional<InstrumentContractSpecVersion> current = repository.resolveAsOf(
                canonicalInstrumentId, ProviderName.KITE, observedAt.plusSeconds(1));
        assertThat(current).isPresent();
        assertThat(current.get().recordVersion()).isEqualTo(1);
        assertThat(current.get().isCurrent()).isTrue();
    }

    @Test
    void identicalReobservationDoesNotAppendNewVersion() {
        Instant first = Instant.parse("2026-01-01T00:00:00Z");
        Instant second = Instant.parse("2026-01-02T00:00:00Z");
        repository.appendIfChanged(canonicalInstrumentId, ProviderName.KITE, "128031238",
                250, new BigDecimal("0.05"), ContractTradingStatus.ACTIVE, "INR", first, "SYNC_1");
        repository.appendIfChanged(canonicalInstrumentId, ProviderName.KITE, "128031238",
                250, new BigDecimal("0.05"), ContractTradingStatus.ACTIVE, "INR", second, "SYNC_2");

        assertThat(repository.history(canonicalInstrumentId, ProviderName.KITE)).hasSize(1);
    }

    @Test
    void genuineChangeClosesPreviousVersionAndAppendsNewOne() {
        Instant first = Instant.parse("2026-01-01T00:00:00Z");
        Instant second = Instant.parse("2026-01-02T00:00:00Z");
        repository.appendIfChanged(canonicalInstrumentId, ProviderName.KITE, "128031238",
                250, new BigDecimal("0.05"), ContractTradingStatus.ACTIVE, "INR", first, "SYNC_1");
        repository.appendIfChanged(canonicalInstrumentId, ProviderName.KITE, "128031238",
                500, new BigDecimal("0.05"), ContractTradingStatus.ACTIVE, "INR", second, "SYNC_2");

        var history = repository.history(canonicalInstrumentId, ProviderName.KITE);
        assertThat(history).hasSize(2);
        InstrumentContractSpecVersion newest = history.get(0);
        InstrumentContractSpecVersion oldest = history.get(1);
        assertThat(newest.lotSize()).isEqualTo(500);
        assertThat(newest.isCurrent()).isTrue();
        assertThat(oldest.lotSize()).isEqualTo(250);
        assertThat(oldest.isCurrent()).isFalse();
        assertThat(oldest.effectiveTo()).isEqualTo(second);

        assertThat(repository.resolveAsOf(canonicalInstrumentId, ProviderName.KITE, first.plusSeconds(1)))
                .get().extracting(InstrumentContractSpecVersion::lotSize).isEqualTo(250);
        assertThat(repository.resolveAsOf(canonicalInstrumentId, ProviderName.KITE, second.plusSeconds(1)))
                .get().extracting(InstrumentContractSpecVersion::lotSize).isEqualTo(500);
    }

    @Test
    void tokenOnlyChangeIsVisibleAtItsObservedBoundary() throws Exception {
        Instant first = Instant.parse("2026-01-01T00:00:00Z");
        Instant changed = first.plusSeconds(3600);
        repository.appendIfChanged(canonicalInstrumentId, ProviderName.KITE, "1001", 250,
                new BigDecimal("0.05"), ContractTradingStatus.ACTIVE, "INR", first, "SYNC_1");
        repository.appendIfChanged(canonicalInstrumentId, ProviderName.KITE, "1002", 250,
                new BigDecimal("0.05"), ContractTradingStatus.ACTIVE, "INR", changed, "SYNC_2");
        var mvc = org.springframework.test.web.servlet.setup.MockMvcBuilders
                .standaloneSetup(new InstrumentContractSpecController(repository)).build();
        var get = org.springframework.test.web.servlet.request.MockMvcRequestBuilders.get(
                "/api/v1/reference-data/contract-specs/{canonicalId}", canonicalInstrumentId);
        var before = mvc.perform(get.param("provider", "KITE").param("observedAsOf", first.toString()))
                .andReturn().getResponse();
        assertThat(before.getStatus()).isEqualTo(200);
        assertThat(before.getContentAsString()).contains("\"providerInstrumentId\":\"1001\"")
                .doesNotContain("effectiveTo");
        var after = new InstrumentContractSpecController(repository).findObserved(canonicalInstrumentId, ProviderName.KITE, changed);
        assertThat(after.getBody().providerInstrumentId()).isEqualTo("1002");
        assertThat(after.getBody().recordVersion()).isEqualTo(2);
    }

    @Test
    void observedBatchPreservesHistoricalVersionsAcrossRepresentativeCohortSizes() throws Exception {
        var jdbc = new JdbcTemplate(dataSource);
        var ids = java.util.stream.IntStream.range(0, 128).mapToObj(i -> UUID.randomUUID()).toList();
        jdbc.batchUpdate("""
                INSERT INTO canonical_instruments (canonical_instrument_id, instrument_class, exchange, segment,
                    lot_size, tick_size, trading_symbol, status)
                VALUES (?, 'EQUITY', 'NSE', 'EQ', 1, 0.05, 'FIXTURE', 'ACTIVE')
                """, ids.stream().map(id -> new Object[]{id}).toList());
        Instant asOf = Instant.parse("2026-01-01T00:00:00Z");
        for (var id : ids) {
            repository.appendIfChanged(id, ProviderName.KITE, "old", 25, new BigDecimal("0.05"),
                    ContractTradingStatus.ACTIVE, "INR", asOf, "FIXTURE_1");
            repository.appendIfChanged(id, ProviderName.KITE, "new", 50, new BigDecimal("0.10"),
                    ContractTradingStatus.ACTIVE, "INR", asOf.plusSeconds(2), "FIXTURE_2");
        }
        var controller = new InstrumentContractSpecController(repository);
        for (int count : new int[]{84, 128}) {
            long start = System.nanoTime();
            var oldBatch = controller.findObservedBatch(new InstrumentContractSpecController.ObservedBatch(
                    ids.subList(0, count), ProviderName.KITE, asOf.plusSeconds(1)));
            assertThat(oldBatch.getBody()).hasSize(count).allSatisfy(spec -> {
                assertThat(spec.providerInstrumentId()).isEqualTo("old");
                assertThat(spec.recordVersion()).isEqualTo(1);
            });
            var newest = controller.findObservedBatch(new InstrumentContractSpecController.ObservedBatch(
                    ids.subList(0, count), ProviderName.KITE, asOf.plusSeconds(2)));
            assertThat(newest.getBody()).hasSize(count).allSatisfy(spec -> assertThat(spec.recordVersion()).isEqualTo(2));
            System.out.printf(java.util.Locale.ROOT, "SPEC_BATCH contracts=%d lookups=2 elapsed_ms=%.2f%n",
                    count, (System.nanoTime() - start) / 1_000_000.0);
        }
        var mvc = org.springframework.test.web.servlet.setup.MockMvcBuilders.standaloneSetup(controller).build();
        var response = mvc.perform(org.springframework.test.web.servlet.request.MockMvcRequestBuilders
                .post("/api/v1/reference-data/contract-specs/observed-batch")
                .contentType(org.springframework.http.MediaType.APPLICATION_JSON)
                .content("{\"canonicalInstrumentIds\":[\"" + ids.getFirst()
                        + "\"],\"provider\":\"KITE\",\"observedAsOf\":\"" + asOf + "\"}"))
                .andReturn().getResponse();
        assertThat(response.getStatus()).isEqualTo(200);
        assertThat(response.getContentAsString()).contains("\"providerInstrumentId\":\"old\"").doesNotContain("effectiveTo");
    }

    @Test
    void staleOutOfOrderObservationIsIgnored() {
        Instant first = Instant.parse("2026-01-02T00:00:00Z");
        Instant staleEarlier = Instant.parse("2026-01-01T00:00:00Z");
        repository.appendIfChanged(canonicalInstrumentId, ProviderName.KITE, "128031238",
                250, new BigDecimal("0.05"), ContractTradingStatus.ACTIVE, "INR", first, "SYNC_1");
        repository.appendIfChanged(canonicalInstrumentId, ProviderName.KITE, "128031238",
                999, new BigDecimal("0.05"), ContractTradingStatus.ACTIVE, "INR", staleEarlier, "SYNC_STALE");

        assertThat(repository.history(canonicalInstrumentId, ProviderName.KITE)).hasSize(1);
        assertThat(repository.resolveAsOf(canonicalInstrumentId, ProviderName.KITE, first.plusSeconds(1)))
                .get().extracting(InstrumentContractSpecVersion::lotSize).isEqualTo(250);
    }

    @Test
    void nextLotAndTickMustNotLeakAcrossTheLastNanosecond() {
        Instant change = Instant.parse("2026-01-02T04:00:00.123456Z");
        repository.appendIfChanged(canonicalInstrumentId, ProviderName.KITE, "101", 75,
                new BigDecimal("0.05"), ContractTradingStatus.ACTIVE, "INR", change.minusSeconds(60), "before");
        repository.appendIfChanged(canonicalInstrumentId, ProviderName.KITE, "101", 65,
                new BigDecimal("0.10"), ContractTradingStatus.ACTIVE, "INR", change, "after");
        var before = change.minusNanos(1);
        var single = repository.resolveAsOf(canonicalInstrumentId,ProviderName.KITE,before).orElseThrow();
        var batch = repository.resolveObservedBatch(java.util.List.of(canonicalInstrumentId),ProviderName.KITE,before);
        System.out.printf("E06 SPEC before single=%d batch=%d tick=%s%n",single.lotSize(),batch.getFirst().lotSize(),single.tickSize());
        assertThat(single.lotSize()).isEqualTo(75);
        assertThat(single.tickSize()).isEqualByComparingTo("0.05");
        assertThat(batch).containsExactly(single);
        var after = repository.resolveAsOf(canonicalInstrumentId,ProviderName.KITE,change).orElseThrow();
        assertThat(after.lotSize()).isEqualTo(65);
        assertThat(after.tickSize()).isEqualByComparingTo("0.10");
        assertThat(repository.resolveObservedBatch(java.util.List.of(canonicalInstrumentId),ProviderName.KITE,change))
                .containsExactly(after);
        var later = change.plusNanos(1);
        assertThat(repository.resolveAsOf(canonicalInstrumentId, ProviderName.KITE, later)).contains(after);
        assertThat(repository.resolveObservedBatch(java.util.List.of(canonicalInstrumentId), ProviderName.KITE, later))
                .containsExactly(after);
    }

    @Test
    void populatedUpgradeAndSubMicrosecondObservationKeepTheirOwnClocks() throws Exception {
        var base = java.nio.file.Path.of("src/main/resources/db/migration");
        var ddl = java.nio.file.Files.readString(base.resolve("V41__reference_data_foundation.sql"));
        try (var connection = dataSource.getConnection()) {
            connection.setAutoCommit(false);
            var jdbc = new JdbcTemplate(new org.springframework.jdbc.datasource.SingleConnectionDataSource(connection,true));
            jdbc.execute("CREATE SCHEMA earlier");
            jdbc.execute("SET LOCAL search_path = earlier, public");
            jdbc.execute(ddl.substring(ddl.indexOf("CREATE TABLE instrument_contract_spec_versions"),
                    ddl.indexOf("CREATE TABLE corporate_actions")));
            jdbc.update("""
                    INSERT INTO instrument_contract_spec_versions(canonical_instrument_id,provider,provider_instrument_id,
                        lot_size,tick_size,effective_from,source_observed_at,source_lineage)
                    VALUES (?,'KITE','101',75,0.05,'2026-01-01 00:00Z','2026-01-01 00:00Z','earlier')
                    """,canonicalInstrumentId);
            jdbc.execute(java.nio.file.Files.readString(base.resolve("V63__observed_specification_precision.sql")));
            var upgraded = new JdbcInstrumentContractSpecHistoryRepository(new NamedParameterJdbcTemplate(jdbc));
            var changed = Instant.parse("2026-01-02T04:00:00.123456231Z");
            upgraded.appendIfChanged(canonicalInstrumentId, ProviderName.KITE,"101",65,new BigDecimal("0.10"),
                    ContractTradingStatus.ACTIVE,"INR",changed,"latest");
            var prior = upgraded.resolveAsOf(canonicalInstrumentId,ProviderName.KITE,changed.minusNanos(1)).orElseThrow();
            assertThat(prior.lotSize()).isEqualTo(75);
            assertThat(prior.effectiveTo()).isEqualTo(changed);
            var successor = upgraded.resolveAsOf(canonicalInstrumentId,ProviderName.KITE,changed).orElseThrow();
            assertThat(successor.lotSize()).isEqualTo(65);
            assertThat(successor.sourceObservedAt()).isEqualTo(changed);
            assertThat(upgraded.resolveObservedBatch(java.util.List.of(canonicalInstrumentId),ProviderName.KITE,changed))
                    .containsExactly(successor);
            org.junit.jupiter.api.Assertions.assertThrows(IllegalStateException.class, () -> upgraded.appendIfChanged(
                    canonicalInstrumentId,ProviderName.KITE,"101",20,new BigDecimal("0.10"),
                    ContractTradingStatus.ACTIVE,"INR",changed.plusNanos(1),"collision"));
            assertThat(upgraded.history(canonicalInstrumentId,ProviderName.KITE)).hasSize(2);
            assertThat(upgraded.resolveAsOf(canonicalInstrumentId,ProviderName.KITE,changed.plusNanos(1)))
                    .contains(successor);
            connection.rollback();
        }
    }
}
