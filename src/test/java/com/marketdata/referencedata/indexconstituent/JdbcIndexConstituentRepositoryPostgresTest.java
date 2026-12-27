package com.marketdata.referencedata.indexconstituent;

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
import java.time.LocalDate;
import java.util.List;
import java.util.Optional;
import java.util.UUID;

import static org.assertj.core.api.Assertions.assertThat;

/**
 * Task 2.12 real-Postgres evidence for {@link JdbcIndexConstituentRepository}: idempotent
 * membership registration (no reopening of an already-open row), departure closing,
 * survivorship-bias-safe point-in-time membership lookup, and weight revision bump.
 */
class JdbcIndexConstituentRepositoryPostgresTest {

    private static EmbeddedPostgres embeddedPostgres;
    private static DataSource dataSource;
    private JdbcIndexConstituentRepository repository;
    private UUID constituentId;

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
        plain.execute("TRUNCATE TABLE index_constituent_weights");
        plain.execute("TRUNCATE TABLE index_constituent_membership");
        plain.execute("TRUNCATE TABLE canonical_instruments CASCADE");
        constituentId = UUID.randomUUID();
        plain.update("""
                INSERT INTO canonical_instruments (
                    canonical_instrument_id, instrument_class, exchange, segment, lot_size, tick_size,
                    trading_symbol, status
                ) VALUES (?, 'EQUITY', 'NSE', 'EQ', 1, 0.05, 'RELIANCE', 'ACTIVE')
                """, constituentId);
        repository = new JdbcIndexConstituentRepository(new NamedParameterJdbcTemplate(dataSource));
    }

    @Test
    void repeatedMembershipImportDoesNotReopenOrDuplicate() {
        LocalDate effFrom = LocalDate.parse("2026-01-01");
        Instant observedAt = Instant.parse("2026-01-01T00:00:00Z");
        IndexConstituentMembership first = repository.upsertMembership(
                "NIFTY_50", constituentId, "RELIANCE", effFrom, null, observedAt, "NSE", "https://nse.in/idx");
        IndexConstituentMembership second = repository.upsertMembership(
                "NIFTY_50", constituentId, "RELIANCE", effFrom.plusDays(5), null, observedAt.plusSeconds(10), "NSE", "https://nse.in/idx");

        assertThat(second.id()).isEqualTo(first.id());
        assertThat(repository.findMembershipAsOf("NIFTY_50", effFrom.plusDays(100))).hasSize(1);
    }

    @Test
    void closeMembershipExcludesFromSubsequentPointInTimeLookup() {
        LocalDate effFrom = LocalDate.parse("2026-01-01");
        LocalDate effTo = LocalDate.parse("2026-06-01");
        repository.upsertMembership("NIFTY_50", constituentId, "RELIANCE", effFrom, null,
                Instant.parse("2026-01-01T00:00:00Z"), "NSE", "https://nse.in/idx");
        repository.closeMembership("NIFTY_50", constituentId, effTo);

        List<IndexConstituentMembership> beforeDeparture = repository.findMembershipAsOf("NIFTY_50", effTo.minusDays(1));
        List<IndexConstituentMembership> afterDeparture = repository.findMembershipAsOf("NIFTY_50", effTo.plusDays(1));

        assertThat(beforeDeparture).hasSize(1);
        assertThat(afterDeparture).isEmpty();
    }

    @Test
    void survivorshipBiasSafeLookupExcludesMembersNotYetJoinedAtAsOfDate() {
        LocalDate effFrom = LocalDate.parse("2026-06-01");
        repository.upsertMembership("NIFTY_50", constituentId, "RELIANCE", effFrom, null,
                Instant.parse("2026-06-01T00:00:00Z"), "NSE", "https://nse.in/idx");

        assertThat(repository.findMembershipAsOf("NIFTY_50", effFrom.minusDays(1))).isEmpty();
        assertThat(repository.findMembershipAsOf("NIFTY_50", effFrom)).hasSize(1);
    }

    @Test
    void identicalWeightReobservationDoesNotBumpRevision() {
        LocalDate obsDate = LocalDate.parse("2026-01-05");
        IndexConstituentWeight first = repository.upsertWeight(
                "NIFTY_50", constituentId, obsDate, new BigDecimal("9.25"), "NSE", "https://nse.in/idx-weights");
        IndexConstituentWeight second = repository.upsertWeight(
                "NIFTY_50", constituentId, obsDate, new BigDecimal("9.25"), "NSE", "https://nse.in/idx-weights");

        assertThat(first.revision()).isEqualTo(1);
        assertThat(second.revision()).isEqualTo(1);
        assertThat(second.id()).isEqualTo(first.id());
    }

    @Test
    void changedWeightBumpsRevision() {
        LocalDate obsDate = LocalDate.parse("2026-01-05");
        repository.upsertWeight("NIFTY_50", constituentId, obsDate, new BigDecimal("9.25"), "NSE", "https://nse.in/idx-weights");
        IndexConstituentWeight revised = repository.upsertWeight(
                "NIFTY_50", constituentId, obsDate, new BigDecimal("9.40"), "NSE", "https://nse.in/idx-weights");

        assertThat(revised.revision()).isEqualTo(2);
        Optional<IndexConstituentWeight> latest = repository.findLatestWeightAsOf("NIFTY_50", constituentId, obsDate);
        assertThat(latest).isPresent();
        assertThat(latest.get().weightPercent()).isEqualByComparingTo("9.40");
    }

    @Test
    void knowledgeCutoffWithholdsLateImportsAndFutureDepartures() {
        JdbcTemplate sql = new JdbcTemplate(dataSource);
        var api = new IndexConstituentController(repository);
        LocalDate joined = LocalDate.of(2020, 1, 1);
        LocalDate left = joined.plusMonths(6);
        Instant original = Instant.parse("2020-01-01T00:00:00Z");
        repository.upsertMembership("NIFTY_50", constituentId, "RELIANCE", joined, null,
                original, "NSE", "roster-A");
        assertThat(api.findMembershipAsOf("NIFTY_50", joined, original).getBody()).isEmpty();

        Instant imported = sql.queryForObject("SELECT ingestion_timestamp FROM index_constituent_membership",
                java.sql.Timestamp.class).toInstant();
        assertThat(api.findMembershipAsOf("NIFTY_50", joined, imported.minusNanos(1)).getBody()).isEmpty();
        repository.closeMembership("NIFTY_50", constituentId, left);
        Instant closed = sql.queryForObject("SELECT close_observed_at FROM index_constituent_membership",
                java.sql.Timestamp.class).toInstant();
        assertThat(api.findMembershipAsOf("NIFTY_50", left, imported).getBody()).singleElement().satisfies(row -> {
            assertThat(row.constituentCanonicalInstrumentId()).isEqualTo(constituentId);
            assertThat(row.effectiveTo()).isNull();
        });
        assertThat(api.findMembershipAsOf("NIFTY_50", left, closed).getBody()).isEmpty();
        assertThat(api.findMembershipAsOf("NIFTY_50", joined, closed).getBody()).singleElement()
                .satisfies(row -> assertThat(row.effectiveTo()).isEqualTo(left));

        sql.update("UPDATE index_constituent_membership SET close_observed_at = NULL");
        assertThat(api.findMembershipAsOf("NIFTY_50", joined, closed).getBody()).isEmpty();
        assertThat(api.findMembershipAsOf("NIFTY_50", joined, null).getBody()).hasSize(1);
    }

    @Test
    void anObservationOneNanosecondAfterTheCutoffCannotBeRoundedIntoTheRoster() {
        Instant cutoff = Instant.parse("2100-01-01T00:00:00Z");
        LocalDate joined = LocalDate.of(2020, 1, 1);
        var api = new IndexConstituentController(repository);
        Throwable refused = org.assertj.core.api.Assertions.catchThrowable(() ->
                api.importMembership("NIFTY_50", new IndexConstituentMembershipImportRequest(
                        constituentId, "RELIANCE", joined, null, cutoff.plusNanos(1), "NSE", "roster-A")));
        assertThat(repository.findMembershipAsOf("NIFTY_50", joined, cutoff)).isEmpty();
        assertThat(refused).isInstanceOf(IllegalArgumentException.class).hasMessageContaining("microsecond");
        org.assertj.core.api.Assertions.assertThatThrownBy(() -> new IndexConstituentMembershipImportRequest(
                constituentId, "RELIANCE", joined, cutoff.plusNanos(1), cutoff, "NSE", "roster-A"))
                .isInstanceOf(IllegalArgumentException.class);
        assertThat(repository.findMembershipAsOf("NIFTY_50", joined)).isEmpty();
        api.importMembership("NIFTY_50", new IndexConstituentMembershipImportRequest(
                constituentId, "RELIANCE", joined, null, cutoff.plusNanos(1000), "NSE", "roster-A"));
        assertThat(repository.findMembershipAsOf("NIFTY_50", joined, cutoff.plusNanos(999))).isEmpty();
        assertThat(repository.findMembershipAsOf("NIFTY_50", joined, cutoff.plusNanos(1000))).hasSize(1);
    }

    @Test
    void pendingAnnouncementAndObservationEachWithholdMembership() {
        Instant future = Instant.parse("2100-01-01T00:00:00Z");
        LocalDate joined = LocalDate.of(2020, 1, 1);
        repository.upsertMembership("NIFTY_50", constituentId, "RELIANCE", joined, future,
                future.plusSeconds(10), "NSE", "roster-A");
        assertThat(repository.findMembershipAsOf("NIFTY_50", joined, future)).isEmpty();
        assertThat(repository.findMembershipAsOf("NIFTY_50", joined, future.plusSeconds(10))).hasSize(1);
        new JdbcTemplate(dataSource).update("UPDATE index_constituent_membership SET announcement_timestamp = ?",
                java.sql.Timestamp.from(future.plusSeconds(11)));
        assertThat(repository.findMembershipAsOf("NIFTY_50", joined, future.plusSeconds(10))).isEmpty();
    }

}
