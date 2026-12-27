package com.marketdata.referencedata.corporateaction;

import io.zonky.test.db.postgres.embedded.EmbeddedPostgres;
import org.flywaydb.core.Flyway;
import org.junit.jupiter.api.AfterAll;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.jdbc.core.namedparam.NamedParameterJdbcTemplate;
import org.springframework.test.web.servlet.setup.MockMvcBuilders;

import javax.sql.DataSource;
import java.io.IOException;
import java.math.BigDecimal;
import java.time.Instant;
import java.time.LocalDate;
import java.util.List;
import java.util.UUID;

import static org.assertj.core.api.Assertions.assertThat;
import static org.springframework.test.web.servlet.request.MockMvcRequestBuilders.post;

/**
 * Task 2.11 real-Postgres evidence for {@link JdbcCorporateActionRepository}: idempotent
 * revision-on-change (including NULL ex-date handling), cancellation, and point-in-time
 * {@code findActiveAsOf} lookup excluding cancelled/invalid rows.
 */
class JdbcCorporateActionRepositoryPostgresTest {

    private static EmbeddedPostgres embeddedPostgres;
    private static DataSource dataSource;
    private JdbcCorporateActionRepository repository;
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
        plain.execute("TRUNCATE TABLE corporate_actions");
        plain.execute("TRUNCATE TABLE canonical_instruments CASCADE");
        canonicalInstrumentId = UUID.randomUUID();
        plain.update("""
                INSERT INTO canonical_instruments (
                    canonical_instrument_id, instrument_class, exchange, segment, lot_size, tick_size,
                    trading_symbol, status
                ) VALUES (?, 'EQUITY', 'NSE', 'EQ', 1, 0.05, 'RELIANCE', 'ACTIVE')
                """, canonicalInstrumentId);
        repository = new JdbcCorporateActionRepository(new NamedParameterJdbcTemplate(dataSource));
    }

    private CorporateActionImportRequest dividendRequest(LocalDate exDate, BigDecimal amount) {
        return new CorporateActionImportRequest(
                canonicalInstrumentId, CorporateActionType.CASH_DIVIDEND,
                Instant.parse("2026-01-01T00:00:00Z"), Instant.parse("2026-01-02T00:00:00Z"),
                exDate, exDate.plusDays(2), exDate.plusDays(10), null,
                amount, "INR", null, null, "NSE", "https://nse.in/ca/sample", "MANUAL_IMPORT_V1");
    }

    @Test
    void splitRemainsUnknownUntilThePublicationMicrosecond() {
        Instant published = Instant.parse("2026-01-02T04:00:00.123456Z");
        LocalDate effective = LocalDate.of(2026, 1, 5);
        CorporateActionImportRequest split = new CorporateActionImportRequest(
                canonicalInstrumentId, CorporateActionType.STOCK_SPLIT, published.minusSeconds(60),
                published, effective, effective.plusDays(1), null, effective,
                null, null, 2, 1, "SYNTHETIC", "fixture:split", "MANUAL_IMPORT_V1");

        CorporateAction first = repository.upsertRevision(split);
        assertThat(repository.upsertRevision(split)).isEqualTo(first);
        assertThat(repository.findActiveAsOf(canonicalInstrumentId, published.minusNanos(1))).isEmpty();
        assertThat(repository.findActiveAsOf(canonicalInstrumentId, published)).containsExactly(first);
        assertThat(repository.findActiveAsOf(canonicalInstrumentId, published.plusNanos(1))).containsExactly(first);
        assertThat(first.effectiveDate()).isEqualTo(effective);
        assertThat(first.revision()).isOne();
    }

    @Test
    void unrepresentablePublicationCannotReplaceAnActiveAction() throws Exception {
        LocalDate exDate = LocalDate.of(2026, 2, 1);
        CorporateAction first = repository.upsertRevision(dividendRequest(exDate, BigDecimal.ONE));
        var mvc = MockMvcBuilders.standaloneSetup(new CorporateActionController(repository)).build();
        for (String suffix : List.of("001", "999")) {
            var response = mvc.perform(post("/api/v1/reference-data/corporate-actions")
                    .contentType("application/json").content("""
                            {"canonicalInstrumentId":"%s","actionType":"CASH_DIVIDEND","exDate":"2026-02-01",
                            "sourcePublicationTimestamp":"2026-01-02T04:00:00.123456%sZ","dividendAmount":2,
                            "dividendCurrency":"INR","sourceOrganization":"SYNTHETIC","sourceLineage":"MANUAL_IMPORT_V1"}
                            """.formatted(canonicalInstrumentId, suffix))).andReturn().getResponse();
            List<CorporateAction> active = repository.findActiveAsOf(canonicalInstrumentId,
                    Instant.parse("2026-01-02T04:00:00.123456Z"));
            assertThat(response.getStatus()).as("actions at last whole microsecond %s", active).isEqualTo(400);
            assertThat(active).extracting(CorporateAction::id).containsExactly(first.id());
            assertThat(repository.findHistory(canonicalInstrumentId, CorporateActionType.CASH_DIVIDEND, exDate))
                    .extracting(CorporateAction::id).containsExactly(first.id());
        }
    }

    @Test
    void repeatedIdenticalImportDoesNotCreateNewRevision() {
        LocalDate exDate = LocalDate.parse("2026-02-01");
        CorporateAction first = repository.upsertRevision(dividendRequest(exDate, new BigDecimal("8.50")));
        CorporateAction second = repository.upsertRevision(dividendRequest(exDate, new BigDecimal("8.50")));

        assertThat(first.revision()).isEqualTo(1);
        assertThat(second.revision()).isEqualTo(1);
        assertThat(second.id()).isEqualTo(first.id());
    }

    @Test
    void changedDividendAmountCreatesNewRevisionAndMarksOldRevised() {
        LocalDate exDate = LocalDate.parse("2026-02-01");
        repository.upsertRevision(dividendRequest(exDate, new BigDecimal("8.50")));
        CorporateAction revised = repository.upsertRevision(dividendRequest(exDate, new BigDecimal("9.00")));

        assertThat(revised.revision()).isEqualTo(2);
        List<CorporateAction> history = repository.findHistory(canonicalInstrumentId, CorporateActionType.CASH_DIVIDEND, exDate);
        assertThat(history).hasSize(2);
        assertThat(history.get(0).cancellationStatus()).isEqualTo(CorporateActionCancellationStatus.ACTIVE);
        assertThat(history.get(1).cancellationStatus()).isEqualTo(CorporateActionCancellationStatus.REVISED);
    }

    @Test
    void nullExDateIsHandledConsistentlyForIdempotency() {
        CorporateActionImportRequest request = new CorporateActionImportRequest(
                canonicalInstrumentId, CorporateActionType.CASH_DIVIDEND,
                null, Instant.parse("2026-01-02T00:00:00Z"),
                null, null, null, null,
                new BigDecimal("5.00"), "INR", null, null, "NSE", "https://nse.in/ca/announced", "MANUAL_IMPORT_V1");

        CorporateAction first = repository.upsertRevision(request);
        CorporateAction second = repository.upsertRevision(request);

        assertThat(first.revision()).isEqualTo(1);
        assertThat(second.revision()).isEqualTo(1);
    }

    @Test
    void cancelExcludesFromActiveLookup() {
        LocalDate exDate = LocalDate.parse("2026-02-01");
        repository.upsertRevision(dividendRequest(exDate, new BigDecimal("8.50")));
        repository.cancel(canonicalInstrumentId, CorporateActionType.CASH_DIVIDEND, exDate);

        List<CorporateAction> active = repository.findActiveAsOf(canonicalInstrumentId, Instant.parse("2026-06-01T00:00:00Z"));
        assertThat(active).isEmpty();
    }

    @Test
    void structurallyInvalidDividendIsMarkedInvalidAndExcludedFromActiveLookup() {
        LocalDate exDate = LocalDate.parse("2026-02-01");
        repository.upsertRevision(dividendRequest(exDate, new BigDecimal("-1.00")));

        List<CorporateAction> active = repository.findActiveAsOf(canonicalInstrumentId, Instant.parse("2026-06-01T00:00:00Z"));
        assertThat(active).isEmpty();
    }
}
