package com.marketdata.instrument.parser;

import com.marketdata.instrument.canonical.*;
import com.marketdata.instrument.contractspec.*;
import com.marketdata.instrument.kite.KiteInstrumentMappingSyncService;
import com.marketdata.instrument.model.*;
import com.marketdata.instrument.provider.InstrumentProvider;
import com.marketdata.instrument.repository.*;
import com.marketdata.instrument.resolver.InMemoryInstrumentResolver;
import com.marketdata.instrument.service.InstrumentMasterServiceImpl;
import com.marketdata.instrument.service.InstrumentMasterSyncedEvent;
import com.marketdata.instrument.snapshot.*;
import com.marketdata.instrument.validator.DefaultInstrumentValidator;
import io.zonky.test.db.postgres.embedded.EmbeddedPostgres;
import org.junit.jupiter.api.Test;
import org.springframework.context.annotation.AnnotationConfigApplicationContext;
import org.springframework.core.io.ClassPathResource;
import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.jdbc.core.namedparam.NamedParameterJdbcTemplate;
import org.springframework.jdbc.datasource.DataSourceTransactionManager;
import org.springframework.transaction.annotation.EnableTransactionManagement;

import java.io.ByteArrayInputStream;
import java.io.IOException;
import java.math.BigDecimal;
import java.nio.charset.StandardCharsets;
import java.time.Instant;
import java.time.LocalDate;
import java.util.*;

import static com.marketdata.instrument.parser.MasterIntegrityTest.*;
import static org.assertj.core.api.Assertions.*;

class MasterActivationPostgresTest {
    @EnableTransactionManagement
    static class Transactions {}

    private String row = OPTION;
    private final List<UUID> published = new ArrayList<>();
    private InstrumentRepository repository;
    private JdbcTemplate sql;
    private InMemoryInstrumentResolver resolver;
    private InstrumentMasterServiceImpl service;
    private boolean listenerFailure;

    private static String ddl(String file) throws IOException {
        return new ClassPathResource("db/migration/" + file + ".sql").getContentAsString(StandardCharsets.UTF_8);
    }

    private void restart() {
        resolver = new InMemoryInstrumentResolver();
        var provider = new InstrumentProvider() {
            public String getSourceUrl() { return "fixture://kite"; }
            public ByteArrayInputStream downloadInstrumentsStream() {
                return new ByteArrayInputStream((BASE + row).getBytes(StandardCharsets.UTF_8));
            }
        };
        service = new InstrumentMasterServiceImpl(provider, new StreamingCsvInstrumentParser(),
                new DefaultInstrumentValidator(), repository, resolver, event -> {
                    if (listenerFailure) throw new IllegalStateException("listener failure");
                    published.add(((InstrumentMasterSyncedEvent) event).versionId());
                });
        service.initializeCacheOnStartup();
    }

    private void active(UUID version, String tick, int lot) {
        assertThat(repository.getActiveMasterVersion().orElseThrow().versionId()).isEqualTo(version);
        assertThat(resolver.getActiveMasterVersion()).isEqualTo(version);
        assertThat(sql.queryForObject("SELECT count(*) FROM instrument_master_versions WHERE status='ACTIVE'",
                Integer.class)).isOne();
        var instrument = resolver.resolveByToken(30001).orElseThrow();
        assertThat(instrument.exchangeToken()).isEqualTo(30001);
        assertThat(instrument.tickSize()).isEqualByComparingTo(tick);
        assertThat(instrument.lotSize()).isEqualTo(lot);
        var option = resolver.resolveOptionContract("SYN", LocalDate.of(2026, 12, 29),
                new BigDecimal("125.123456"), OptionType.CE).orElseThrow();
        assertThat(option.versionId()).isEqualTo(version);
        assertThat(option.lotSize()).isEqualTo(lot);
        assertThat(option.tickSize()).isEqualByComparingTo(tick);
    }

    private void installMasterSchema() throws IOException {
        String v1 = ddl("V1__initial_schema");
        sql.execute(v1.substring(v1.indexOf("CREATE TABLE IF NOT EXISTS instrument_master_versions")));
        sql.execute(ddl("V3__instrument_master"));
        sql.execute(ddl("V11__canonical_instrument_mapping"));
        sql.execute(ddl("V16__provider_instrument_master_snapshots"));
        String v41 = ddl("V41__reference_data_foundation");
        sql.execute(v41.substring(v41.indexOf("CREATE TABLE instrument_contract_spec_versions"),
                v41.indexOf("CREATE TABLE corporate_actions")));
        sql.execute(ddl("V47__allow_nontradable_index_sizes"));
        sql.execute(ddl("V63__observed_specification_precision"));
    }

    @Test
    void emptyRestartAndScheduledSyncRequireGrantWhileLocalDataSurvivesExpiry() throws Exception {
        var hits = new java.util.concurrent.atomic.AtomicInteger();
        var endpoint = com.sun.net.httpserver.HttpServer.create(new java.net.InetSocketAddress("127.0.0.1", 0), 0);
        endpoint.createContext("/master", exchange -> {
            try (exchange) {
                hits.incrementAndGet();
                byte[] bytes = (BASE + OPTION).getBytes(StandardCharsets.UTF_8);
                exchange.sendResponseHeaders(200, bytes.length);
                exchange.getResponseBody().write(bytes);
            }
        });
        endpoint.start();
        try (var db = EmbeddedPostgres.builder().start();
             var context = new AnnotationConfigApplicationContext();
             var http = java.net.http.HttpClient.newHttpClient()) {
            var dataSource = db.getPostgresDatabase();
            sql = new JdbcTemplate(dataSource);
            installMasterSchema();
            context.register(Transactions.class);
            context.registerBean(DataSourceTransactionManager.class, () -> new DataSourceTransactionManager(dataSource));
            context.registerBean(NamedParameterJdbcTemplate.class, () -> new NamedParameterJdbcTemplate(dataSource));
            context.register(JdbcInstrumentRepository.class);
            context.refresh();
            repository = context.getBean(InstrumentRepository.class);
            String url = "http://127.0.0.1:" + endpoint.getAddress().getPort() + "/master";
            String expired = Instant.EPOCH.toString();
            String current = Instant.now().plusSeconds(300).toString();
            for (String grant : List.of("", expired, current, expired)) {
                try (var child = new AnnotationConfigApplicationContext()) {
                    child.setParent(context);
                    child.getEnvironment().getPropertySources().addFirst(
                            new org.springframework.core.env.MapPropertySource("isolated", Map.of(
                                    "marketdata.provider.kite.instruments-url", url,
                                    "marketdata.provider.kite.master-authorized-until", grant,
                                    "marketdata.provider.live-selection", "KITE")));
                    child.registerBean(java.net.http.HttpClient.class, () -> http, bd -> bd.setDestroyMethodName(""));
                    child.register(StreamingCsvInstrumentParser.class, DefaultInstrumentValidator.class,
                            InMemoryInstrumentResolver.class, com.marketdata.instrument.provider.KiteInstrumentProvider.class,
                            InstrumentMasterServiceImpl.class, com.marketdata.instrument.scheduler.InstrumentMasterScheduler.class);
                    int before = hits.get();
                    child.refresh();
                    if (!current.equals(grant)) {
                        var scheduler = child.getBean(com.marketdata.instrument.scheduler.InstrumentMasterScheduler.class);
                        scheduler.scheduleDailyMasterDownload();
                        scheduler.scheduleDailyMasterDownload();
                        assertThat(hits.get()).isEqualTo(before);
                    } else {
                        assertThat(hits.get()).isOne();
                    }
                    resolver = child.getBean(InMemoryInstrumentResolver.class);
                    if (hits.get() == 1) active(resolver.getActiveMasterVersion(), "0.05", 1);
                    else assertThat(repository.getActiveMasterVersion()).isEmpty();
                }
            }
            assertThat(hits.get()).isOne();
        } finally {
            endpoint.stop(0);
        }
    }

    @Test
    void candidateLifecycleAndPointInTimeHistory() throws Exception {
        try (var db = EmbeddedPostgres.builder().start();
             var context = new AnnotationConfigApplicationContext()) {
            var dataSource = db.getPostgresDatabase();
            sql = new JdbcTemplate(dataSource);
            installMasterSchema();
            context.register(Transactions.class);
            context.registerBean(DataSourceTransactionManager.class, () -> new DataSourceTransactionManager(dataSource));
            context.registerBean(NamedParameterJdbcTemplate.class, () -> new NamedParameterJdbcTemplate(dataSource));
            context.register(JdbcInstrumentRepository.class, JdbcCanonicalInstrumentRepository.class,
                    JdbcProviderInstrumentMappingRepository.class, CanonicalInstrumentMappingServiceImpl.class,
                    JdbcInstrumentMasterSnapshotRepository.class, JdbcInstrumentContractSpecHistoryRepository.class);
            context.refresh();
            repository = context.getBean(InstrumentRepository.class);
            var mappings = context.getBean(CanonicalInstrumentMappingService.class);
            var specs = context.getBean(InstrumentContractSpecHistoryRepository.class);
            var sync = new KiteInstrumentMappingSyncService(mappings, new InstrumentMasterSnapshotRecorderImpl(
                    context.getBean(InstrumentMasterSnapshotRepository.class)),
                    new InstrumentContractSpecHistoryRecorderImpl(specs));

            restart();
            UUID first = resolver.getActiveMasterVersion();
            Instant activated = repository.getActiveMasterVersion().orElseThrow().activatedAt();
            assertThat(activated).isNotNull();
            active(first, "0.05", 1);
            assertThat(repository.getActiveMasterVersion().orElseThrow().sourceUrl()).isEqualTo("fixture://kite");
            mapDerivative(sync, first);
            UUID canonical = mappings.resolveCanonicalId(ProviderName.KITE, "30001", Instant.now()).orElseThrow();
            var initialSpec = specs.history(canonical, ProviderName.KITE).getFirst();
            row = OPTION.replace("0.05", "bad");
            assertThatThrownBy(service::syncMasterDaily).hasRootCauseMessage("Invalid Kite master row 30002: tick_size");
            UUID failed = sql.queryForObject("SELECT version_id FROM instrument_master_versions WHERE status='FAILED'", UUID.class);
            assertThat(repository.loadInstrumentsByVersion(failed)).isEmpty();
            assertThatThrownBy(() -> service.rollbackToVersion(failed)).isInstanceOf(IllegalArgumentException.class);
            active(first, "0.05", 1);
            assertThat(published).isEmpty();
            restart();
            active(first, "0.05", 1);
            row = OPTION.replace("0.05,1,", "0.0025,65,");
            var third = service.syncMasterDaily();
            assertThat(third.versionNumber()).isEqualTo(3);
            active(third.versionId(), "0.0025", 65);
            assertThat(published).containsExactly(third.versionId());
            restart();
            active(third.versionId(), "0.0025", 65);
            mapDerivative(sync, third.versionId());
            var latest = specs.history(canonical, ProviderName.KITE).getFirst();
            assertThat(specs.resolveAsOf(canonical, ProviderName.KITE, initialSpec.effectiveFrom())
                    .orElseThrow().lotSize()).isOne();
            assertThat(latest.lotSize()).isEqualTo(65);
            assertThat(latest.tickSize()).isEqualByComparingTo("0.0025");
            assertThat(specs.resolveAsOf(canonical, ProviderName.KITE, latest.effectiveFrom())
                    .orElseThrow().lotSize()).isEqualTo(65);
            assertThat(specs.resolveAsOf(canonical, ProviderName.DHAN, latest.effectiveFrom())).isEmpty();
            assertThat(sql.queryForObject("SELECT count(*) FROM provider_instrument_master_snapshots " +
                    "WHERE provider='KITE' AND provider_instrument_id='30001' AND strike_price=125.123456",
                    Integer.class)).isEqualTo(2);
            assertThat(repository.findDerivativeByTokenAndVersion(30001, first).orElseThrow().lotSize()).isOne();
            assertThat(repository.findByTokenAndVersion(30001, first).orElseThrow().tickSize()).isEqualByComparingTo("0.05");

            // Force failure after the instrument inserts. No partial candidate or new event may escape.
            sql.execute("ALTER TABLE derivative_contracts ADD CONSTRAINT fail_insert CHECK (lot_size <> 66)");
            row = row.replace(",65,", ",66,");
            assertThatThrownBy(service::syncMasterDaily).isInstanceOf(IllegalStateException.class);
            assertThat(sql.queryForObject("SELECT count(*) FROM exchange_instruments i JOIN instrument_master_versions v " +
                    "USING(version_id) WHERE v.status='FAILED'", Integer.class)).isZero();
            assertThat(published).containsExactly(third.versionId());
            active(third.versionId(), "0.0025", 65);
            assertThatThrownBy(() -> repository.activateMasterVersion(failed)).isInstanceOf(IllegalStateException.class);
            active(third.versionId(), "0.0025", 65);
            service.rollbackToVersion(first);
            restart();
            assertThat(repository.getActiveMasterVersion().orElseThrow().activatedAt()).isEqualTo(activated);
            active(first, "0.05", 1);
            listenerFailure = true;
            row = OPTION;
            assertThatThrownBy(service::syncMasterDaily).hasMessage("listener failure");
            active(resolver.getActiveMasterVersion(), "0.05", 1);
            assertThat(resolver.getActiveMasterVersion()).isNotEqualTo(first);

            listenerFailure = false;
            row = OPTION.replace("SYNCE", "SYNPE").replace(",CE,", ",PE,");
            var reused = service.syncMasterDaily();
            mapDerivative(sync, reused.versionId());
            var boundary = sql.queryForObject("""
                    SELECT max(effective_from) FROM provider_instrument_mappings
                    WHERE provider='KITE' AND provider_instrument_id='30001'
                    """, java.sql.Timestamp.class).toInstant();
            assertThat(mappings.resolveCanonicalId(ProviderName.KITE, "30001", boundary.minusNanos(1000)))
                    .contains(canonical);
            assertThat(mappings.resolveCanonicalId(ProviderName.KITE, "30001", boundary).orElseThrow())
                    .isNotEqualTo(canonical);
            assertThat(repository.findDerivativeByTokenAndVersion(30001, first).orElseThrow().optionType())
                    .isEqualTo(OptionType.CE);
            assertThat(repository.findDerivativeByTokenAndVersion(30001, reused.versionId()).orElseThrow().optionType())
                    .isEqualTo(OptionType.PE);
            assertThat(repository.findActiveBySymbol("SYNPE")).isPresent();

            row = OPTION + "\n" + OPTION.replace("30001", "30002").replace("NFO", "BFO")
                    + "\n30003,30003,SYNFUT,SYN,0,2026-12-29,0,0.05,1,FUT,NFO-FUT,NFO";
            service.syncMasterDaily();
            assertThat(repository.findActiveBySymbol("SYNCE")).isEmpty();
            assertThat(resolver.resolveBySymbol("SYNCE")).isEmpty();
            assertThat(repository.findActiveOptionChain("SYN", LocalDate.of(2026, 12, 29)))
                    .hasSize(2).allMatch(contract -> contract.optionType() == OptionType.CE);
            assertIdentityPolicyAcrossVersions();
        }
    }

    private void assertIdentityPolicyAcrossVersions() {
        var expiry = MasterIdentitySnapshotTest.EXPIRY;
        var first = MasterIdentitySnapshotTest.FIRST;
        var second = MasterIdentitySnapshotTest.SECOND;
        String unicode = "stra\u00dfe";
        row = second + "\n" + first.replace("DEMO", unicode);
        var version = service.syncMasterDaily().versionId();
        restart();
        assertThat(resolver.getActiveMasterVersion()).isEqualTo(version);
        for (String query : List.of(" DEMO100ce ", "\tdemo100CE", "STRASSE100CE")) {
            var cached = resolver.resolveBySymbol(query).orElseThrow();
            var stored = repository.findActiveBySymbol(query).orElseThrow();
            assertThat(stored.instrumentToken()).isEqualTo(cached.instrumentToken());
            assertThat(stored.tradingSymbol()).isEqualTo(cached.tradingSymbol());
        }
        assertThat(repository.findByTokenAndVersion(30002, version).orElseThrow().tradingSymbol())
                .isEqualTo("demo100ce");
        assertThat(repository.findDerivativeByTokenAndVersion(30002, version).orElseThrow().underlying())
                .isEqualTo("demo");
        for (String query : List.of(" Demo ", "STRASSE")) {
            var cached = resolver.getActiveOptionChain(query, expiry);
            assertThat(cached).hasSize(1);
            assertThat(repository.findActiveOptionChain(query, expiry)).isEqualTo(cached);
            assertThat(repository.findKnownDerivatives(List.of(query), true, false,
                    List.of(expiry), List.of(new BigDecimal("100.00")))).isEqualTo(cached);
        }
        assertThat(repository.findKnownIndices(List.of(" nifty 50 "))).hasSize(1);
        var notifications = List.copyOf(published);
        row = first + "\n" + second;
        assertThatThrownBy(service::syncMasterDaily).isInstanceOf(IllegalStateException.class)
                .hasRootCauseInstanceOf(com.marketdata.instrument.controller.exception.MasterValidationException.class);
        assertThat(repository.getActiveMasterVersion().orElseThrow().versionId()).isEqualTo(version);
        assertThat(resolver.getActiveMasterVersion()).isEqualTo(version);
        assertThat(published).isEqualTo(notifications);

        // Seed a separate legacy vintage, exactly as a case-sensitive validator could have accepted it.
        var legacy = parse(BASE + row);
        UUID old = legacy.instruments().getFirst().versionId();
        sql.update("""
                INSERT INTO instrument_master_versions
                (version_id, source_url, total_records, derivative_count, checksum_sha256, status)
                VALUES (?, 'fixture://legacy', ?, 2, 'fixture', 'SUPERSEDED')
                """, old, legacy.instruments().size());
        repository.saveInstrumentsBatch(legacy.instruments());
        repository.saveDerivativesBatch(legacy.derivatives());
        assertThatThrownBy(() -> service.rollbackToVersion(old))
                .isInstanceOf(com.marketdata.instrument.controller.exception.MasterValidationException.class);
        assertThat(published).isEqualTo(notifications);
        assertThat(resolver.getActiveMasterVersion()).isEqualTo(version);
        assertThat(repository.getActiveMasterVersion().orElseThrow().versionId()).isEqualTo(version);
        assertThat(repository.findByTokenAndVersion(30001, old).orElseThrow().tradingSymbol()).isEqualTo("DEMO100CE");
        restart();
        assertThat(resolver.getActiveMasterVersion()).isEqualTo(version);
        assertThat(resolver.resolveBySymbol(" DEMO100CE ").orElseThrow().tradingSymbol()).isEqualTo("demo100ce");

        row = first + "\n" + second.replace("NFO", "BFO");
        var twoVenues = service.syncMasterDaily().versionId();
        restart();
        assertThat(resolver.getActiveMasterVersion()).isEqualTo(twoVenues);
        for (String query : List.of("DEMO100CE", "demo100ce", "  Demo100Ce  ")) {
            assertThat(repository.findActiveBySymbol(query)).isEmpty();
            assertThat(resolver.resolveBySymbol(query)).isEmpty();
        }
        assertThat(repository.findActiveOptionChain(" DEMO ", expiry))
                .containsExactlyInAnyOrderElementsOf(resolver.getActiveOptionChain("demo", expiry)).hasSize(2);
        assertThat(repository.findByTokenAndVersion(30001, version).orElseThrow().tradingSymbol())
                .isEqualTo(unicode + "100CE");
        assertThat(repository.findByTokenAndVersion(30001, twoVenues).orElseThrow().tradingSymbol())
                .isEqualTo("DEMO100CE");
    }

    private void mapDerivative(KiteInstrumentMappingSyncService sync, UUID version) {
        var result = sync.sync(List.of(repository.findByTokenAndVersion(30001, version).orElseThrow()),
                List.of(repository.findDerivativeByTokenAndVersion(30001, version).orElseThrow()));
        assertThat(result.registered()).isOne();
    }
}
