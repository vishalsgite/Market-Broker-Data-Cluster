package com.marketdata.persistence.repository;

import com.marketdata.persistence.entity.ArchiveManifestEntity;
import com.marketdata.persistence.entity.ArchiveStatus;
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
import java.time.Instant;
import java.time.LocalDate;
import java.util.List;
import java.util.Optional;
import java.util.UUID;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;

/**
 * Batch 7 / Part 5 (Prompt 5 of 5): Docker-independent real-Postgres validation of
 * {@link ArchiveManifestRepository}. Exercises {@code save}/{@code findVerifiedManifest}
 * (pre-existing) and {@code claimPendingRemotePromotions} (B3: supersedes the former
 * {@code findPendingRemotePromotion}, adding FAILED-manifest retry with backoff/attempt budget
 * and atomic {@code FOR UPDATE SKIP LOCKED} claiming) against the actual
 * {@code archive_manifests} table (V6, plus V43's additive {@code promotion_attempts}/
 * {@code last_attempt_at} columns), using the same embedded-Postgres-with-stubs pattern as
 * {@code HistoricalArchiveOutboxPostgresTest}: archive_manifests has no cross-table foreign
 * keys, so baselining at V18 and letting Flyway run only V19+ would skip V6 entirely -- instead
 * this test creates the table manually using V6's exact DDL, then runs V19+ (including V43) to
 * confirm no later migration alters it incompatibly.
 */
class ArchiveManifestRepositoryPostgresTest {

    private static EmbeddedPostgres embeddedPostgres;
    private static DataSource dataSource;

    private JdbcTemplate jdbc;
    private ArchiveManifestRepository repository;

    @BeforeAll
    static void startPostgresAndMigrate() throws IOException {
        embeddedPostgres = EmbeddedPostgres.builder().start();
        dataSource = embeddedPostgres.getPostgresDatabase();

        // V6's exact archive_manifests DDL (has no FK dependencies on other tables).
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
        new JdbcTemplate(dataSource).execute("""
                CREATE INDEX archive_manifests_verified_lookup_idx
                    ON archive_manifests (trading_date, target_table)
                    WHERE status = 'VERIFIED'
                """);
        // Remaining stubs reused verbatim from HistoricalArchiveOutboxPostgresTest's
        // established baseline-at-V18 pattern, needed to satisfy later migrations' FK/ALTER
        // targets (V22, V24, V41) even though this test never queries these tables directly.
        new JdbcTemplate(dataSource).execute("""
                CREATE TABLE historical_backfill_jobs (
                    job_id UUID NOT NULL PRIMARY KEY
                )
                """);
        new JdbcTemplate(dataSource).execute("""
                CREATE TABLE market_candles_1m (
                    bucket TIMESTAMPTZ NOT NULL,
                    instrument_token BIGINT NOT NULL,
                    timeframe TEXT NOT NULL
                )
                """);
        new JdbcTemplate(dataSource).execute("""
                CREATE TABLE dataset_manifest_publications (
                    job_id UUID NOT NULL,
                    dataset_version INTEGER NOT NULL,
                    completeness_status VARCHAR(16) NOT NULL,
                    status VARCHAR(16) NOT NULL DEFAULT 'PENDING',
                    updated_at TIMESTAMPTZ NOT NULL DEFAULT now(),
                    PRIMARY KEY (job_id, dataset_version, completeness_status)
                )
                """);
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

        com.marketdata.historical.coverage.CoverageSchemaFixture.install(dataSource);
        Flyway flyway = Flyway.configure()
                .dataSource(dataSource)
                .locations("classpath:db/migration")
                .baselineVersion("18")
                .baselineDescription("Pre-V19 schema stubbed manually (archive_manifests from V6 above)")
                .baselineOnMigrate(true)
                .load();
        com.marketdata.migration.MasterSchemaFixture.install(dataSource);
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
        jdbc = new JdbcTemplate(dataSource);
        jdbc.execute("TRUNCATE TABLE archive_manifests");
        repository = new ArchiveManifestRepository(new NamedParameterJdbcTemplate(dataSource));
    }

    @Test
    void savePersistsAndFindVerifiedManifestReturnsOnlyVerifiedRowsForExactDateAndTable() {
        LocalDate day = LocalDate.of(2026, 1, 5);
        repository.save(manifest(day, "market_ticks", ArchiveStatus.LOCAL_STAGED));

        assertTrue(repository.findVerifiedManifest(day, "market_ticks").isEmpty());

        repository.save(manifest(day, "market_ticks", ArchiveStatus.VERIFIED));

        Optional<ArchiveManifestEntity> found = repository.findVerifiedManifest(day, "market_ticks");
        assertTrue(found.isPresent());
        assertEquals(ArchiveStatus.VERIFIED, found.get().status());
        assertEquals("market_ticks", found.get().targetTable());
    }

    @Test
    void claimPendingRemotePromotionsReturnsFreshAndStaleInProgressOldestFirstAndMarksThemInProgress() {
        LocalDate oldest = LocalDate.of(2026, 1, 1);
        LocalDate middle = LocalDate.of(2026, 1, 2);
        LocalDate newest = LocalDate.of(2026, 1, 3);

        LocalDate recentlyFailed = LocalDate.of(2026, 1, 4);
        repository.save(manifest(newest, "market_ticks", ArchiveStatus.LOCAL_STAGED));
        repository.save(manifest(oldest, "market_ticks", ArchiveStatus.IN_PROGRESS));
        repository.save(manifest(middle, "market_ticks", ArchiveStatus.VERIFIED));
        repository.save(manifest(recentlyFailed, "market_ticks", ArchiveStatus.FAILED));
        // Force the IN_PROGRESS row's lease to look stale (last_attempt_at far in the past).
        jdbc.update(
                "UPDATE archive_manifests SET last_attempt_at = now() - interval '1 hour' WHERE trading_date = ?",
                java.sql.Date.valueOf(oldest));
        // Mark the FAILED row as attempted very recently (still within the backoff window) --
        // a FAILED manifest with no recorded attempt yet (last_attempt_at IS NULL) is, by
        // design, immediately eligible for its first claim attempt; only a FAILED manifest with
        // a known recent attempt should wait out the backoff.
        jdbc.update(
                "UPDATE archive_manifests SET last_attempt_at = now(), promotion_attempts = 1 WHERE trading_date = ?",
                java.sql.Date.valueOf(recentlyFailed));

        List<ArchiveManifestEntity> claimed = repository.claimPendingRemotePromotions("market_ticks", 5, 10, 30);

        assertEquals(2, claimed.size());
        assertEquals(oldest, claimed.get(0).tradingDate());
        assertEquals(newest, claimed.get(1).tradingDate());
        assertEquals(ArchiveStatus.IN_PROGRESS, claimed.get(0).status());
        assertEquals(ArchiveStatus.IN_PROGRESS, claimed.get(1).status());
    }

    @Test
    void claimPendingRemotePromotionsIsScopedToTheRequestedTargetTable() {
        repository.save(manifest(LocalDate.of(2026, 1, 1), "market_ticks", ArchiveStatus.LOCAL_STAGED));
        repository.save(manifest(LocalDate.of(2026, 1, 1), "market_depth_snapshots", ArchiveStatus.LOCAL_STAGED));

        List<ArchiveManifestEntity> claimed = repository.claimPendingRemotePromotions("market_ticks", 5, 10, 30);

        assertEquals(1, claimed.size());
        assertEquals("market_ticks", claimed.get(0).targetTable());
    }

    @Test
    void claimPendingRemotePromotionsExcludesFailedManifestsWithinTheBackoffWindowButIncludesThemAfterwards() {
        LocalDate day = LocalDate.of(2026, 1, 1);
        repository.save(manifest(day, "market_ticks", ArchiveStatus.FAILED));
        jdbc.update("UPDATE archive_manifests SET last_attempt_at = now(), promotion_attempts = 1 WHERE trading_date = ?",
                java.sql.Date.valueOf(day));

        assertEquals(0, repository.claimPendingRemotePromotions("market_ticks", 5, 10, 30).size());

        jdbc.update("UPDATE archive_manifests SET last_attempt_at = now() - interval '1 hour' WHERE trading_date = ?",
                java.sql.Date.valueOf(day));

        List<ArchiveManifestEntity> claimed = repository.claimPendingRemotePromotions("market_ticks", 5, 10, 30);
        assertEquals(1, claimed.size());
    }

    @Test
    void claimPendingRemotePromotionsExcludesFailedManifestsThatExhaustedMaxAttempts() {
        LocalDate day = LocalDate.of(2026, 1, 1);
        repository.save(manifest(day, "market_ticks", ArchiveStatus.FAILED));
        jdbc.update(
                "UPDATE archive_manifests SET last_attempt_at = now() - interval '1 hour', promotion_attempts = 5 WHERE trading_date = ?",
                java.sql.Date.valueOf(day));

        assertEquals(0, repository.claimPendingRemotePromotions("market_ticks", 5, 10, 30).size());
    }

    private static ArchiveManifestEntity manifest(LocalDate tradingDate, String targetTable, ArchiveStatus status) {
        return new ArchiveManifestEntity(
                UUID.randomUUID(), tradingDate, targetTable,
                "file:///var/archive/" + targetTable + "_" + tradingDate + ".jsonl.gz",
                1000L, 2048L, "a".repeat(64), status, null, Instant.now(), null);
    }
}
