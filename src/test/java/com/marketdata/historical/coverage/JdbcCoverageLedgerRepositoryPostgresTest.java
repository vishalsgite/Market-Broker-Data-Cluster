package com.marketdata.historical.coverage;

import com.marketdata.candle.model.TimeFrame;
import com.marketdata.calendar.model.MarketSegment;
import com.marketdata.calendar.resolver.TradingDayCalculator;
import com.marketdata.calendar.service.TradingCalendarService;
import static org.mockito.Mockito.*;
import org.junit.jupiter.api.AfterAll;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.opentest4j.TestAbortedException;
import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.jdbc.core.namedparam.NamedParameterJdbcTemplate;
import org.springframework.jdbc.datasource.DriverManagerDataSource;
import org.testcontainers.DockerClientFactory;
import org.testcontainers.containers.PostgreSQLContainer;

import java.time.Instant;
import java.time.LocalDate;
import java.time.ZoneOffset;
import java.util.List;
import java.util.UUID;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;

/**
 * Validates the real Postgres SQL (ON CONFLICT upsert, partial index creation, candle-day
 * aggregation query) behind {@link JdbcCoverageLedgerRepository} — Capability E / Task 4.1.
 */
class JdbcCoverageLedgerRepositoryPostgresTest {

    private static PostgreSQLContainer<?> postgres;

    private JdbcTemplate jdbc;
    private JdbcCoverageLedgerRepository repository;

    @BeforeAll
    static void startPostgres() {
        if (!DockerClientFactory.instance().isDockerAvailable()) {
            throw new TestAbortedException("Coverage ledger integration test requires an available Docker daemon");
        }
        postgres = new PostgreSQLContainer<>("postgres:16-alpine");
        postgres.start();
    }

    @AfterAll
    static void stopPostgres() {
        if (postgres != null) {
            postgres.stop();
        }
    }

    @BeforeEach
    void setUp() throws java.io.IOException {
        prepare(false);
    }

    private void prepare(boolean legacy) throws java.io.IOException {
        String schema = "test_" + java.util.UUID.randomUUID().toString().replace("-", "");
        String url = postgres.getJdbcUrl();
        new JdbcTemplate(new DriverManagerDataSource(url, postgres.getUsername(), postgres.getPassword()))
                .execute("CREATE SCHEMA " + schema);
        DriverManagerDataSource dataSource = new DriverManagerDataSource(
                url + (url.contains("?") ? "&" : "?") + "currentSchema=" + schema,
                postgres.getUsername(), postgres.getPassword());
        jdbc = new JdbcTemplate(dataSource);
        jdbc.execute(java.nio.file.Files.readString(java.nio.file.Path.of("src/main/resources/db/migration",
                "V14__historical_coverage_ledger.sql")));
        jdbc.execute(java.nio.file.Files.readString(java.nio.file.Path.of("src/main/resources/db/migration",
                "V17__coverage_ledger_job_lineage.sql")));
        jdbc.execute("""
                CREATE TABLE market_candles_1m (
                    bucket TIMESTAMPTZ NOT NULL,
                    instrument_token BIGINT NOT NULL,
                    timeframe VARCHAR(8) NOT NULL,
                    is_synthetic BOOLEAN NOT NULL DEFAULT FALSE,
                    is_closed BOOLEAN NOT NULL DEFAULT TRUE
                )
                """);
        jdbc.execute("""
                CREATE TABLE historical_backfill_jobs (
                    job_id UUID PRIMARY KEY,
                    instrument_token BIGINT NOT NULL,
                    trading_symbol TEXT NOT NULL,
                    is_derivative BOOLEAN NOT NULL DEFAULT FALSE,
                    timeframe VARCHAR(32) NOT NULL DEFAULT 'MINUTE'
                )
                """);
        String upgrade = java.nio.file.Files.readString(java.nio.file.Path.of("src/main/resources/db/migration",
                "V65__coverage_coordinate_evidence.sql"));
        if (legacy) {
            jdbc.update("INSERT INTO historical_coverage_ledger(instrument_token,trading_symbol,timeframe,trading_date,"
                    + "status,checked_at,candle_count,expected_candle_count) VALUES (501,'SPOT','1m','2026-01-05','COMPLETE',now(),375,375)");
        }
        jdbc.execute(upgrade);
        repository = new JdbcCoverageLedgerRepository(new NamedParameterJdbcTemplate(dataSource));
    }

    @Test
    void upsertInsertsThenUpdatesOnConflict() {
        LocalDate day = LocalDate.of(2026, 1, 5);
        Instant checkedAt = Instant.parse("2026-01-06T02:35:00Z");
        CoverageLedgerEntry missing = new CoverageLedgerEntry(
                501, "NIFTY", TimeFrame.ONE_MINUTE, day, false, 0, 375, CoverageStatus.MISSING,
                null, null, checkedAt
        );
        repository.upsert(missing);
        assertEquals(1, countLedgerRows());

        CoverageLedgerEntry complete = new CoverageLedgerEntry(
                501, "NIFTY", TimeFrame.ONE_MINUTE, day, false, 375, 375, CoverageStatus.COMPLETE,
                Instant.parse("2026-01-05T03:45:00Z"), Instant.parse("2026-01-05T10:00:00Z"), checkedAt.plusSeconds(60)
        );
        repository.upsert(complete);
        assertEquals(1, countLedgerRows(), "Same (token, timeframe, date) key must update, not duplicate");

        List<CoverageLedgerEntry> gaps = repository.findGaps(501, TimeFrame.ONE_MINUTE, day, day);
        assertTrue(gaps.isEmpty(), "Updated row is COMPLETE, so it must not appear as a gap");
    }

    @Test
    void upsertPersistsAndOverwritesJobCompletionLineage() {
        LocalDate day = LocalDate.of(2026, 1, 5);
        UUID jobId = UUID.randomUUID();
        CoverageLedgerEntry scheduled = new CoverageLedgerEntry(
                501, "NIFTY", TimeFrame.ONE_MINUTE, day, false, 100, 375, CoverageStatus.PARTIAL,
                null, null, Instant.now(), CoverageSource.SCHEDULED, null
        );
        repository.upsert(scheduled);
        List<CoverageLedgerEntry> gapsAfterScheduled = repository.findGaps(501, TimeFrame.ONE_MINUTE, day, day);
        assertEquals(CoverageSource.SCHEDULED, gapsAfterScheduled.get(0).source());
        assertEquals(null, gapsAfterScheduled.get(0).sourceJobId());

        CoverageLedgerEntry fromJob = new CoverageLedgerEntry(
                501, "NIFTY", TimeFrame.ONE_MINUTE, day, false, 375, 375, CoverageStatus.COMPLETE,
                Instant.now(), Instant.now(), Instant.now(), CoverageSource.JOB_COMPLETION, jobId
        );
        repository.upsert(fromJob);
        assertEquals(1, countLedgerRows(), "Same (token, timeframe, date) key must update, not duplicate");
        List<CoverageLedgerEntry> gapsAfterJob = repository.findGaps(501, TimeFrame.ONE_MINUTE, day, day);
        assertTrue(gapsAfterJob.isEmpty(), "Now COMPLETE, so no longer a gap");
    }

    @Test
    void findGapsExcludesCompleteRows() {
        LocalDate day1 = LocalDate.of(2026, 1, 5);
        LocalDate day2 = LocalDate.of(2026, 1, 6);
        repository.upsert(new CoverageLedgerEntry(501, "NIFTY", TimeFrame.ONE_MINUTE, day1, false,
                0, 375, CoverageStatus.MISSING, null, null, Instant.now()));
        repository.upsert(new CoverageLedgerEntry(501, "NIFTY", TimeFrame.ONE_MINUTE, day2, false,
                375, 375, CoverageStatus.COMPLETE, Instant.now(), Instant.now(), Instant.now()));

        List<CoverageLedgerEntry> gaps = repository.findGaps(501, TimeFrame.ONE_MINUTE, day1, day2);
        assertEquals(1, gaps.size());
        assertEquals(day1, gaps.get(0).tradingDate());
        assertEquals(CoverageStatus.MISSING, gaps.get(0).status());
    }

    @Test
    void countCandlesForDayAggregatesOnlyMatchingDayAndTimeframe() {
        long token = 777;
        insertCandle(token, "1m", "2026-01-05T04:00:00Z");
        insertCandle(token, "1m", "2026-01-05T04:01:00Z");
        insertCandle(token, "1m", "2026-01-06T04:00:00Z"); // different day, excluded
        insertCandle(token, "5m", "2026-01-05T04:00:00Z"); // different timeframe, excluded

        CandleDayCount count = repository.countCandlesForDay(token, TimeFrame.ONE_MINUTE, LocalDate.of(2026, 1, 5));
        assertEquals(2, count.candleCount());
    }

    @Test
    void findDistinctBackfilledInstrumentsReturnsEachTokenOnceWithItsTimeframe() {
        insertBackfillJob(501, "NIFTY", false, "MINUTE");
        insertBackfillJob(501, "NIFTY", false, "MINUTE");
        insertBackfillJob(256265, "NIFTY-FUT", true, "FIVE_MINUTE");

        List<BackfilledInstrument> instruments = repository.findDistinctBackfilledInstruments();
        assertEquals(2, instruments.size());
        assertTrue(instruments.stream().anyMatch(i -> i.instrumentToken() == 501 && i.timeframe() == TimeFrame.ONE_MINUTE));
        assertTrue(instruments.stream().anyMatch(i -> i.instrumentToken() == 256265 && i.timeframe() == TimeFrame.FIVE_MINUTE));
    }

    private int countLedgerRows() {
        Integer count = jdbc.queryForObject("SELECT COUNT(*) FROM historical_coverage_ledger", Integer.class);
        return count == null ? 0 : count;
    }

    private void insertCandle(long token, String timeframe, String isoInstant) {
        jdbc.update("INSERT INTO market_candles_1m (bucket, instrument_token, timeframe) VALUES (?, ?, ?)",
                java.sql.Timestamp.from(Instant.parse(isoInstant).atZone(ZoneOffset.UTC).toInstant()), token, timeframe);
    }

    private void insertBackfillJob(long token, String symbol, boolean isDerivative, String timeframe) {
        jdbc.update("INSERT INTO historical_backfill_jobs (job_id, instrument_token, trading_symbol, is_derivative, timeframe) VALUES (?, ?, ?, ?, ?)",
                UUID.randomUUID(), token, symbol, isDerivative, timeframe);
    }

    @Test
    void equalCountsCannotHideMissingMinute() {
        var date=LocalDate.of(2026,1,5);
        var segment=MarketSegment.NSE_EQUITY;
        var days=mock(TradingDayCalculator.class);
        var calendar=mock(TradingCalendarService.class);
        when(days.isTradingDay(date,segment)).thenReturn(true);
        var window=HistoricalCoverageGapDetectionServiceTest.standardWindow(segment);
        when(calendar.getSessionWindow(date,segment)).thenReturn(window);
        var service=new HistoricalCoverageGapDetectionService(days,calendar,repository,0.9);
        jdbc.execute("""
                INSERT INTO market_candles_1m(bucket,instrument_token,timeframe)
                SELECT '2026-01-05 09:15:00+05:30'::timestamptz + n * interval '1 minute',501,'1m'
                FROM generate_series(0,374) n
                """);
        assertEquals(CoverageStatus.COMPLETE,service.reconcileDay(501,"SPOT",false,TimeFrame.ONE_MINUTE,date).status());
        jdbc.update("UPDATE market_candles_1m SET bucket=bucket+interval '1 minute' WHERE bucket='2026-01-05 05:15Z'");
        var gap=service.reconcileDay(501,"SPOT",false,TimeFrame.ONE_MINUTE,date);
        assertEquals(375,gap.candleCount());
        assertEquals(CoverageStatus.PARTIAL,gap.status());
        var grid = HistoricalCoverageGapDetectionService.compare(window,TimeFrame.ONE_MINUTE,
                repository.countCandlesForDay(501,TimeFrame.ONE_MINUTE,date));
        assertEquals(List.of(Instant.parse("2026-01-05T05:15:00Z")),grid.missing());
        assertEquals(List.of(Instant.parse("2026-01-05T05:16:00Z")),grid.duplicates());
        jdbc.update("DELETE FROM market_candles_1m WHERE bucket='2026-01-05 05:16Z'");
        insertCandle(501,"1m","2026-01-05T05:16:00Z");
        assertEquals(CoverageStatus.PARTIAL,service.reconcileDay(501,"SPOT",false,TimeFrame.ONE_MINUTE,date).status());
        jdbc.update("INSERT INTO market_candles_1m VALUES ('2026-01-05 05:15Z',501,'1m',true)");
        assertEquals(CoverageStatus.PARTIAL,service.reconcileDay(501,"SPOT",false,TimeFrame.ONE_MINUTE,date).status());
    }

    @Test
    void legacyThresholdNeedsCoordinateRecheck() throws java.io.IOException {
        prepare(true);
        var date=LocalDate.of(2026,1,5);
        assertEquals(CoverageStatus.PARTIAL,repository.findGaps(501,TimeFrame.ONE_MINUTE,date,date).getFirst().status());
        assertEquals("COMPLETE",jdbc.queryForObject("SELECT status FROM historical_coverage_ledger",String.class));
    }

    @Test void jobCoverageCannotBorrowRowsFromOtherJobsOrProviders() throws Exception {
        var migrations = java.nio.file.Path.of("src/main/resources/db/migration");
        for (var sql : List.of("V38__historical_archive_outbox.sql", "V58__archive_origin_and_conflict.sql"))
            jdbc.execute(java.nio.file.Files.readString(migrations.resolve(sql)));

        var days = mock(TradingDayCalculator.class);
        var calendar = mock(TradingCalendarService.class);
        var day = LocalDate.parse("2026-01-05");
        var segment = MarketSegment.NSE_EQUITY;
        when(days.isTradingDay(day, segment)).thenReturn(true);
        when(calendar.getSessionWindow(day, segment))
                .thenReturn(HistoricalCoverageGapDetectionServiceTest.standardWindow(segment));
        var service = new HistoricalCoverageGapDetectionService(days, calendar, repository, 0.9);
        var id = UUID.randomUUID();
        var from = Instant.parse("2026-01-05T09:58:00Z");
        var end = Instant.parse("2026-01-05T18:30:00Z");
        var job = new com.marketdata.historical.model.BackfillJobProgress(id, 501, "SPOT", false,
                com.marketdata.historical.model.HistoricalInterval.MINUTE, from, end, 1, 1, 2,
                com.marketdata.historical.model.BackfillJobState.COMPLETED, null, from, end, "KITE");
        var finalMinute = UUID.randomUUID();
        var insert = """
                INSERT INTO historical_archive_outbox(logical_event_id,canonical_instrument_id,provider,
                    instrument_token,timeframe,bucket_start_time,source_system,source_job_id,payload)
                VALUES (?,?,?,501,'MINUTE',?,'S1-HISTORICAL-BACKFILL',?,'{}')
                """;
        var contract = UUID.randomUUID();
        jdbc.update(insert, UUID.randomUUID(), contract, "KITE", java.sql.Timestamp.from(from), id);
        jdbc.update(insert, finalMinute, contract, "KITE", java.sql.Timestamp.from(from.plusSeconds(60)), UUID.randomUUID());
        jdbc.update(insert, UUID.randomUUID(), contract, "DHAN", java.sql.Timestamp.from(from.plusSeconds(60)), id);
        var incomplete = service.findJobGaps(job);
        assertEquals(1, incomplete.size());
        assertEquals(1, incomplete.getFirst().candleCount());
        assertEquals(2, incomplete.getFirst().expectedCandleCount());
        assertEquals(CoverageStatus.PARTIAL, incomplete.getFirst().status());

        jdbc.update("""
                INSERT INTO historical_archive_origin(logical_event_id,source_job_id,source_chunk_id,record_id)
                VALUES(?,?,?,?)
                """, finalMinute, id, UUID.randomUUID(), UUID.randomUUID());
        assertTrue(service.findJobGaps(job).isEmpty());
        verify(days, never()).isTradingDay(day.plusDays(1), segment);
    }

}
