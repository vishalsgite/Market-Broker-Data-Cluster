package com.marketdata.referencedata.indexcatalog;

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
import java.util.UUID;

import static org.assertj.core.api.Assertions.assertThat;

/**
 * Task 2.6 real-Postgres evidence for {@link JdbcReferenceIndexCatalogRepository}:
 * idempotent {@code registerIfAbsent} (repeated seeding attempts never overwrite or
 * duplicate an existing catalog entry).
 */
class JdbcReferenceIndexCatalogRepositoryPostgresTest {

    private static EmbeddedPostgres embeddedPostgres;
    private static DataSource dataSource;
    private JdbcReferenceIndexCatalogRepository repository;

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
        plain.execute("TRUNCATE TABLE reference_index_catalog");
        plain.execute("TRUNCATE TABLE canonical_instruments CASCADE");
        repository = new JdbcReferenceIndexCatalogRepository(new NamedParameterJdbcTemplate(dataSource));
    }

    private UUID insertCanonicalInstrument() {
        UUID id = UUID.randomUUID();
        new JdbcTemplate(dataSource).update("""
                INSERT INTO canonical_instruments (
                    canonical_instrument_id, instrument_class, exchange, segment, lot_size, tick_size,
                    trading_symbol, status
                ) VALUES (?, 'INDEX', 'NSE', 'INDICES', 1, 0.01, 'INDIA VIX', 'ACTIVE')
                """, id);
        return id;
    }

    @Test
    void registerIfAbsentCreatesNewEntry() {
        UUID id = insertCanonicalInstrument();
        repository.registerIfAbsent(id, "INDIA_VIX", ReferenceIndexCategory.VOLATILITY_INDEX, "India VIX");

        assertThat(repository.findByReferenceCode("INDIA_VIX")).isPresent();
        assertThat(repository.findByReferenceCode("INDIA_VIX").get().canonicalInstrumentId()).isEqualTo(id);
    }

    @Test
    void repeatedRegisterIfAbsentDoesNotDuplicateOrOverwrite() {
        UUID id = insertCanonicalInstrument();
        repository.registerIfAbsent(id, "INDIA_VIX", ReferenceIndexCategory.VOLATILITY_INDEX, "India VIX");
        // Simulate a re-sync attempting to register the same code again, even with a
        // different (incorrect) category/description -- must be a no-op.
        repository.registerIfAbsent(id, "INDIA_VIX", ReferenceIndexCategory.BENCHMARK_INDEX, "Different description");

        assertThat(repository.findAll()).hasSize(1);
        assertThat(repository.findByReferenceCode("INDIA_VIX").get().referenceCategory())
                .isEqualTo(ReferenceIndexCategory.VOLATILITY_INDEX);
    }

    @Test
    void differentReferenceCodesCoexist() {
        UUID vixId = insertCanonicalInstrument();
        UUID niftyId = UUID.randomUUID();
        new JdbcTemplate(dataSource).update("""
                INSERT INTO canonical_instruments (
                    canonical_instrument_id, instrument_class, exchange, segment, lot_size, tick_size,
                    trading_symbol, status
                ) VALUES (?, 'INDEX', 'NSE', 'INDICES', 1, 0.01, 'NIFTY 50', 'ACTIVE')
                """, niftyId);

        repository.registerIfAbsent(vixId, "INDIA_VIX", ReferenceIndexCategory.VOLATILITY_INDEX, "India VIX");
        repository.registerIfAbsent(niftyId, "NIFTY_50", ReferenceIndexCategory.BENCHMARK_INDEX, "Nifty 50");

        assertThat(repository.findAll()).hasSize(2);
    }
}
