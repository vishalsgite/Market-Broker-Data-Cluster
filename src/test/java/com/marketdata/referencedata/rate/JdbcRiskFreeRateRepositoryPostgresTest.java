package com.marketdata.referencedata.rate;

import com.marketdata.config.application.JacksonConfig;
import com.marketdata.referencedata.common.ReferenceValidationStatus;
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
import java.util.Optional;

import static org.assertj.core.api.Assertions.assertThat;

/**
 * Task 2.7 real-Postgres evidence for {@link JdbcRiskFreeRateRepository}: idempotent
 * same-content re-import, genuine revision-on-change, future-publication exclusion from
 * point-in-time lookup, and INVALID-row exclusion -- behaviour that cannot be meaningfully
 * exercised against an in-memory fake (real unique-constraint / row-locking semantics).
 */
class JdbcRiskFreeRateRepositoryPostgresTest {

    private static EmbeddedPostgres embeddedPostgres;
    private static DataSource dataSource;
    private JdbcRiskFreeRateRepository repository;

    @BeforeAll
    static void startPostgresAndMigrate() throws IOException {
        embeddedPostgres = EmbeddedPostgres.builder().start();
        dataSource = embeddedPostgres.getPostgresDatabase();

        // V41 FK-references canonical_instruments (created by V11); baselining past V1-V40
        // (which require the real TimescaleDB extension, unavailable in embedded Postgres)
        // requires manually stubbing just that one referenced table, mirroring the stubbing
        // technique in UpsertWithArchiveIntentAtomicityPostgresTest.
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
        new JdbcTemplate(dataSource).execute("TRUNCATE TABLE risk_free_rate_observations");
        repository = new JdbcRiskFreeRateRepository(new NamedParameterJdbcTemplate(dataSource));
    }

    private static RiskFreeRateImportRequest request(LocalDate observationDate, Instant availableAt, BigDecimal rate) {
        return new RiskFreeRateImportRequest(
                "INR_TBILL_91D", "RBI", "TBILL_91D", "INR", RateCategory.TBILL_YIELD, "91D",
                observationDate, observationDate, availableAt, availableAt,
                rate, "PERCENT_PER_ANNUM", "ANNUALIZED", "https://rbi.org.in/sample", "MANUAL_IMPORT_V1");
    }

    @Test
    void applicationWireMapperSerializesAvailableAndMissingLookupEvidence() throws Exception {
        var boundary = Instant.parse("2026-01-09T18:00:00Z");
        var recorded = repository.upsertRevision(request(LocalDate.parse("2026-01-09"), boundary,
                new BigDecimal("6.75")), ReferenceValidationStatus.VALID);
        var controller = new RiskFreeRateController(new RiskFreeRateServiceImpl(repository));
        var mapper = new JacksonConfig().objectMapper();
        var fresh = controller.resolveAsOf("INR_TBILL_91D", boundary.plusSeconds(1), java.time.Duration.ofDays(7)).getBody();
        var missing = controller.resolveAsOf("INR_TBILL_91D", boundary.minusSeconds(1), java.time.Duration.ofDays(7)).getBody();
        assertThat(fresh.observation()).isPresent();
        assertThat(missing.observation()).isEmpty();

        String freshWire = mapper.writeValueAsString(fresh);
        String missingWire = mapper.writeValueAsString(missing);
        var known = mapper.readTree(freshWire);
        assertThat(known.path("availabilityStatus").asText()).as(freshWire).isEqualTo("AVAILABLE");
        assertThat(known.path("observation").path("revision").asInt()).isEqualTo(recorded.revision());
        assertThat(known.path("observation").path("observedRate").decimalValue()).isEqualByComparingTo(recorded.observedRate());
        assertThat(known.path("observation").path("availabilityTimestamp").asText()).isEqualTo(boundary.toString());
        var unknown = mapper.readTree(missingWire);
        assertThat(unknown.path("availabilityStatus").asText()).as(missingWire).isEqualTo("UNAVAILABLE");
        assertThat(unknown.path("observation").isNull()).isTrue();
    }

    @Test
    void repeatedIdenticalImportDoesNotCreateNewRevision() {
        LocalDate obsDate = LocalDate.parse("2026-01-09");
        Instant availableAt = Instant.parse("2026-01-09T18:00:00Z");
        RiskFreeRateObservation first = repository.upsertRevision(
                request(obsDate, availableAt, new BigDecimal("6.75")), ReferenceValidationStatus.VALID);
        RiskFreeRateObservation second = repository.upsertRevision(
                request(obsDate, availableAt, new BigDecimal("6.75")), ReferenceValidationStatus.VALID);

        assertThat(first.revision()).isEqualTo(1);
        assertThat(second.revision()).isEqualTo(1);
        assertThat(repository.findLatestRevision("INR_TBILL_91D", obsDate)).isEqualTo(1);
    }

    @Test
    void differingContentForSameObservationDateCreatesNewRevisionPreservingOriginal() {
        LocalDate obsDate = LocalDate.parse("2026-01-09");
        Instant availableAt = Instant.parse("2026-01-09T18:00:00Z");
        repository.upsertRevision(request(obsDate, availableAt, new BigDecimal("6.75")), ReferenceValidationStatus.VALID);
        RiskFreeRateObservation revised = repository.upsertRevision(
                request(obsDate, availableAt.plusSeconds(3600), new BigDecimal("6.80")), ReferenceValidationStatus.VALID);

        assertThat(revised.revision()).isEqualTo(2);
        assertThat(repository.findHistory("INR_TBILL_91D", 10)).hasSize(2);
    }

    @Test
    void findLatestAsOfNeverReturnsAnObservationPublishedAfterAsOf() {
        LocalDate obsDate = LocalDate.parse("2026-01-09");
        Instant availableAt = Instant.parse("2026-01-09T18:00:00Z");
        repository.upsertRevision(request(obsDate, availableAt, new BigDecimal("6.75")), ReferenceValidationStatus.VALID);

        Optional<RiskFreeRateObservation> beforeAvailable = repository.findLatestAsOf(
                "INR_TBILL_91D", availableAt.minusSeconds(1));
        Optional<RiskFreeRateObservation> afterAvailable = repository.findLatestAsOf(
                "INR_TBILL_91D", availableAt.plusSeconds(1));

        assertThat(beforeAvailable).isEmpty();
        assertThat(afterAvailable).isPresent();
        assertThat(afterAvailable.get().observedRate()).isEqualByComparingTo("6.75");
    }

    @Test
    void exactDateFindsBackdatedCorrectionWithoutRewritingEarlierKnowledge() throws Exception {
        var date = LocalDate.parse("2026-01-09");
        var available = Instant.parse("2026-01-09T18:00:00Z");
        repository.upsertRevision(request(date, available, new BigDecimal("6.75")), ReferenceValidationStatus.VALID);
        repository.upsertRevision(request(date.plusDays(1), available.plusSeconds(86400), new BigDecimal("7.10")),
                ReferenceValidationStatus.VALID);
        var cut = Instant.now();
        // Give the PostgreSQL microsecond clock a distinct boundary for the late import.
        Thread.sleep(5);
        repository.upsertRevision(request(date, available, new BigDecimal("6.80")), ReferenceValidationStatus.VALID);
        repository.upsertRevision(request(date, available, new BigDecimal("200")), ReferenceValidationStatus.INVALID);
        var controller = new RiskFreeRateController(new RiskFreeRateServiceImpl(repository));
        var earlier = controller.resolveObservationAsOf("INR_TBILL_91D", date, cut, java.time.Duration.ofDays(36500)).getBody();
        var corrected = controller.resolveObservationAsOf("INR_TBILL_91D", date, Instant.now(), java.time.Duration.ofDays(36500)).getBody();
        assertThat(earlier.observation().orElseThrow().revision()).isEqualTo(1);
        assertThat(corrected.observation().orElseThrow().revision()).isEqualTo(2);
        assertThat(corrected.observation().orElseThrow().observedRate()).isEqualByComparingTo("6.80");
        var mvc = org.springframework.test.web.servlet.setup.MockMvcBuilders.standaloneSetup(controller)
                .setMessageConverters(new org.springframework.http.converter.json.MappingJackson2HttpMessageConverter(
                        new JacksonConfig().objectMapper())).build();
        var result = mvc.perform(org.springframework.test.web.servlet.request.MockMvcRequestBuilders
                .get("/api/v1/reference-data/risk-free-rate/INR_TBILL_91D/observations/2026-01-09")
                .param("knownBy", Instant.now().toString()).param("maxAge", "P36500D"))
                .andExpect(org.springframework.test.web.servlet.result.MockMvcResultMatchers.status().isOk())
                .andReturn();
        assertThat(new JacksonConfig().objectMapper().readTree(result.getResponse().getContentAsString())
                .path("observation").path("revision").asInt()).isEqualTo(2);
        assertThat(repository.findLatestAsOf("INR_TBILL_91D", Instant.now()).orElseThrow().observationDate())
                .isEqualTo(date.plusDays(1));
    }

    @Test
    void latestApplicableSeparatesValuationDateFromActualKnowledgeAndPreservesRevisions() throws Exception {
        var date = LocalDate.parse("2026-01-09");
        var available = Instant.parse("2026-01-09T08:00:00Z");
        var series = "INR_TBILL_91D";
        var first = repository.upsertRevision(request(date, available, new BigDecimal("6.75")), ReferenceValidationStatus.VALID);
        assertThat(repository.findLatestApplicable(series, date, first.retrievalTimestamp().minusMillis(1))).isEmpty();
        var current = repository.upsertRevision(rate(date.plusDays(1), date.plusDays(1), null, available.plusSeconds(1), "7.10"),
                ReferenceValidationStatus.VALID);
        var earlierKnowledge = Instant.now();
        Thread.sleep(5);
        var correction = repository.upsertRevision(rate(date, date, null, available.plusSeconds(2), "6.80"),
                ReferenceValidationStatus.VALID);
        repository.upsertRevision(rate(date.plusDays(1), date.plusDays(1), null, available, "200"), ReferenceValidationStatus.INVALID);
        repository.upsertRevision(rate(date.plusDays(1), date.plusDays(1), null, available, "7.20"),
                ReferenceValidationStatus.UNVERIFIED);
        repository.upsertRevision(rate(date.plusDays(2), date.plusDays(10), null, available, "9.00"), ReferenceValidationStatus.VALID);
        repository.upsertRevision(rate(date.plusDays(3), date.plusDays(3), Instant.now().plusSeconds(3600), available, "9.50"),
                ReferenceValidationStatus.VALID);
        var now = Instant.now();
        assertThat(repository.findLatestApplicable(series, date.plusDays(3), now).orElseThrow().observedRate())
                .isEqualByComparingTo("7.10");
        assertThat(repository.findLatestApplicable(series, date.plusDays(3), earlierKnowledge).orElseThrow().revision())
                .isEqualTo(current.revision());
        assertThat(repository.findLatestApplicable(series, date, earlierKnowledge).orElseThrow().observedRate())
                .isEqualByComparingTo("6.75");
        assertThat(repository.findLatestApplicable(series, date, now).orElseThrow().revision()).isEqualTo(correction.revision());
        assertThat(repository.findObservationAsOf(series, date, now).orElseThrow().observedRate()).isEqualByComparingTo("6.80");
        assertThat(repository.findLatestAsOf(series, now).orElseThrow().observationDate()).isEqualTo(date);

        var json = new JacksonConfig().objectMapper();
        var controller = new RiskFreeRateController(new RiskFreeRateServiceImpl(repository));
        var mvc = org.springframework.test.web.servlet.setup.MockMvcBuilders.standaloneSetup(controller)
                .setMessageConverters(new org.springframework.http.converter.json.MappingJackson2HttpMessageConverter(json)).build();
        var result = mvc.perform(org.springframework.test.web.servlet.request.MockMvcRequestBuilders
                .get("/api/v1/reference-data/risk-free-rate/INR_TBILL_91D/latest-applicable")
                .param("valuationDate", date.plusDays(3).toString())
                .param("knownBy", now.toString()).param("maxAge", "P36500D"))
                .andExpect(org.springframework.test.web.servlet.result.MockMvcResultMatchers.status().isOk())
                .andReturn();
        var response = json.readTree(result.getResponse().getContentAsString());
        assertThat(response.path("availabilityStatus").asText()).isEqualTo("AVAILABLE");
        assertThat(response.path("observation").path("observationDate").asText()).isEqualTo(date.plusDays(1).toString());
        assertThat(response.path("observation").path("retrievalTimestamp").isTextual()).isTrue();
        assertThat(controller.resolveLatestApplicable(series, date.plusDays(3), now, java.time.Duration.ofSeconds(1))
                .getBody().availabilityStatus().name()).isEqualTo("STALE");
    }

    private static RiskFreeRateImportRequest rate(LocalDate date, LocalDate effective, Instant published,
                                                 Instant available, String percentage) {
        return new RiskFreeRateImportRequest("INR_TBILL_91D", "RBI", "FIXTURE", "INR", RateCategory.TBILL_YIELD,
                "91D", date, effective, published, available, new BigDecimal(percentage), "PERCENT_PER_ANNUM",
                "CONTINUOUSLY_COMPOUNDED", "fixture", "SYNTHETIC_TEST");
    }

    @Test
    void findLatestAsOfExcludesInvalidRows() {
        LocalDate obsDate = LocalDate.parse("2026-01-09");
        Instant availableAt = Instant.parse("2026-01-09T18:00:00Z");
        repository.upsertRevision(request(obsDate, availableAt, new BigDecimal("6.75")), ReferenceValidationStatus.INVALID);

        Optional<RiskFreeRateObservation> result = repository.findLatestAsOf("INR_TBILL_91D", availableAt.plusSeconds(1));

        assertThat(result).isEmpty();
    }
}
