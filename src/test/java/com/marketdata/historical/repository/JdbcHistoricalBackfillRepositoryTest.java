package com.marketdata.historical.repository;

import com.marketdata.historical.model.HistoricalCandleRecord;
import com.marketdata.historical.model.HistoricalInterval;
import org.junit.jupiter.api.Test;
import org.springframework.jdbc.core.namedparam.MapSqlParameterSource;
import org.springframework.jdbc.core.namedparam.NamedParameterJdbcTemplate;

import java.math.BigDecimal;
import java.time.Instant;
import java.util.List;

import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.Mockito.*;

class JdbcHistoricalBackfillRepositoryTest {

    @Test
    void historicalUpsertIsIdempotentAndDoesNotReplaceValidLiveCandles() {
        NamedParameterJdbcTemplate jdbc = mock(NamedParameterJdbcTemplate.class);
        com.marketdata.instrument.canonical.CanonicalInstrumentMappingService mappingService =
                mock(com.marketdata.instrument.canonical.CanonicalInstrumentMappingService.class);
        JdbcHistoricalBackfillRepository repository = new JdbcHistoricalBackfillRepository(jdbc, mappingService, mock(com.marketdata.candle.metrics.CandleMetricsRecorder.class));
        Instant bucket = Instant.parse("2024-01-02T03:45:00Z");
        HistoricalCandleRecord candle = new HistoricalCandleRecord(
                123L, bucket, bucket.plusSeconds(60), HistoricalInterval.MINUTE,
                BigDecimal.ONE, BigDecimal.TEN, BigDecimal.ONE, BigDecimal.TEN, 500L, null
        );

        repository.batchUpsertHistoricalCandles(List.of(candle));

        var sql = org.mockito.ArgumentCaptor.forClass(String.class);
        verify(jdbc).batchUpdate(sql.capture(), any(MapSqlParameterSource[].class));
        assertTrue(sql.getValue().contains("ON CONFLICT (bucket, instrument_token, timeframe)"));
        assertTrue(sql.getValue().contains("data_source = 'HISTORICAL'"));
        assertTrue(sql.getValue().contains("source_provider = EXCLUDED.source_provider"));
        assertTrue(sql.getValue().contains("high_price = EXCLUDED.high_price"));
        assertTrue(sql.getValue().contains("low_price = EXCLUDED.low_price"));
        assertTrue(sql.getValue().contains("data_source <> 'LIVE'"));
        assertTrue(sql.getValue().contains("is_synthetic = TRUE"));
        assertTrue(sql.getValue().contains("canonical_instrument_id"));
        assertTrue(sql.getValue().contains("COALESCE(EXCLUDED.canonical_instrument_id, market_candles_1m.canonical_instrument_id)"));
        verify(mappingService).historicalCoverage(com.marketdata.instrument.canonical.ProviderName.KITE, 123L, bucket,bucket.plusSeconds(60));
    }

    @Test
    void historicalUpsertResolvesCanonicalIdAsOfTheCandleBucketAndNeverFabricatesAnUnresolvedMapping() {
        NamedParameterJdbcTemplate jdbc = mock(NamedParameterJdbcTemplate.class);
        com.marketdata.instrument.canonical.CanonicalInstrumentMappingService mappingService =
                mock(com.marketdata.instrument.canonical.CanonicalInstrumentMappingService.class);
        java.util.UUID canonicalId = java.util.UUID.randomUUID();
        Instant bucket = Instant.parse("2024-06-01T09:15:00Z");
        when(mappingService.historicalCoverage(com.marketdata.instrument.canonical.ProviderName.DHAN, 999L, bucket,bucket.plusSeconds(60)))
                .thenReturn(com.marketdata.instrument.canonical.MappingCoverageResult.fullyResolved(canonicalId));
        JdbcHistoricalBackfillRepository repository = new JdbcHistoricalBackfillRepository(jdbc, mappingService, mock(com.marketdata.candle.metrics.CandleMetricsRecorder.class));
        HistoricalCandleRecord mapped = new HistoricalCandleRecord(
                999L, bucket, bucket.plusSeconds(60), HistoricalInterval.MINUTE,
                BigDecimal.ONE, BigDecimal.TEN, BigDecimal.ONE, BigDecimal.TEN, 500L, null, "DHAN"
        );
        HistoricalCandleRecord unresolvable = new HistoricalCandleRecord(
                111L, bucket, bucket.plusSeconds(60), HistoricalInterval.MINUTE,
                BigDecimal.ONE, BigDecimal.TEN, BigDecimal.ONE, BigDecimal.TEN, 500L, null, "DHAN"
        );

        repository.batchUpsertHistoricalCandles(List.of(mapped, unresolvable));

        var batchCaptor = org.mockito.ArgumentCaptor.forClass(MapSqlParameterSource[].class);
        verify(jdbc).batchUpdate(anyString(), batchCaptor.capture());
        MapSqlParameterSource[] batch = batchCaptor.getValue();
        assertTrue(canonicalId.equals(batch[0].getValue("canonicalId")));
        assertTrue(batch[1].getValue("canonicalId") == null);
    }

    @Test
    void historicalUpsertLeavesCanonicalIdUnresolvedForAnUnrecognizedSourceProvider() {
        NamedParameterJdbcTemplate jdbc = mock(NamedParameterJdbcTemplate.class);
        com.marketdata.instrument.canonical.CanonicalInstrumentMappingService mappingService =
                mock(com.marketdata.instrument.canonical.CanonicalInstrumentMappingService.class);
        JdbcHistoricalBackfillRepository repository = new JdbcHistoricalBackfillRepository(jdbc, mappingService, mock(com.marketdata.candle.metrics.CandleMetricsRecorder.class));
        Instant bucket = Instant.parse("2024-06-01T09:15:00Z");
        HistoricalCandleRecord candle = new HistoricalCandleRecord(
                777L, bucket, bucket.plusSeconds(60), HistoricalInterval.MINUTE,
                BigDecimal.ONE, BigDecimal.TEN, BigDecimal.ONE, BigDecimal.TEN, 500L, null, "UNKNOWN_PROVIDER"
        );

        repository.batchUpsertHistoricalCandles(List.of(candle));

        var batchCaptor = org.mockito.ArgumentCaptor.forClass(MapSqlParameterSource[].class);
        verify(jdbc).batchUpdate(anyString(), batchCaptor.capture());
        assertTrue(batchCaptor.getValue()[0].getValue("canonicalId") == null);
        org.mockito.Mockito.verifyNoInteractions(mappingService);
    }

    @Test
    void historicalUpsertGuardsAgainstCrossProviderTokenCollisionAndSignalsTheConflict() {
        // Part 1 / Task 1.1/1.2 regression: a 0-row batchUpdate result means the ON CONFLICT
        // ... WHERE guard rejected the write (a different provider/canonical instrument already
        // occupies that bucket/token/timeframe key). This must be observable, not silent.
        NamedParameterJdbcTemplate jdbc = mock(NamedParameterJdbcTemplate.class);
        com.marketdata.instrument.canonical.CanonicalInstrumentMappingService mappingService =
                mock(com.marketdata.instrument.canonical.CanonicalInstrumentMappingService.class);
        when(jdbc.batchUpdate(anyString(), any(MapSqlParameterSource[].class))).thenReturn(new int[]{0});
        com.marketdata.candle.metrics.CandleMetricsRecorder metrics =
                mock(com.marketdata.candle.metrics.CandleMetricsRecorder.class);
        JdbcHistoricalBackfillRepository repository =
                new JdbcHistoricalBackfillRepository(jdbc, mappingService, metrics);
        Instant bucket = Instant.parse("2024-01-02T03:45:00Z");
        HistoricalCandleRecord candle = new HistoricalCandleRecord(
                500L, bucket, bucket.plusSeconds(60), HistoricalInterval.MINUTE,
                BigDecimal.ONE, BigDecimal.TEN, BigDecimal.ONE, BigDecimal.TEN, 500L, null, "DHAN"
        );

        repository.batchUpsertHistoricalCandles(List.of(candle));

        verify(metrics).recordCrossProviderIdentityConflict("historical");
    }

    @Test
    void historicalUpsertNoLongerBypassesTheGuardOnMatchingSourceProviderAlone() {
        // User-flagged gap fix: the old guard allowed overwrite whenever
        // `source_provider = EXCLUDED.source_provider` matched, regardless of whether canonical
        // identity agreed -- meaning the SAME provider's token reuse (expired contract, remapped
        // security) could silently overwrite a different real instrument's historical data. The
        // SQL must no longer contain that bypass clause.
        NamedParameterJdbcTemplate jdbc = mock(NamedParameterJdbcTemplate.class);
        com.marketdata.instrument.canonical.CanonicalInstrumentMappingService mappingService =
                mock(com.marketdata.instrument.canonical.CanonicalInstrumentMappingService.class);
        JdbcHistoricalBackfillRepository repository = new JdbcHistoricalBackfillRepository(jdbc, mappingService,
                mock(com.marketdata.candle.metrics.CandleMetricsRecorder.class));
        Instant bucket = Instant.parse("2024-01-02T03:45:00Z");
        HistoricalCandleRecord candle = new HistoricalCandleRecord(
                500L, bucket, bucket.plusSeconds(60), HistoricalInterval.MINUTE,
                BigDecimal.ONE, BigDecimal.TEN, BigDecimal.ONE, BigDecimal.TEN, 500L, null, "DHAN"
        );

        repository.batchUpsertHistoricalCandles(List.of(candle));

        var sql = org.mockito.ArgumentCaptor.forClass(String.class);
        verify(jdbc).batchUpdate(sql.capture(), any(MapSqlParameterSource[].class));
        assertTrue(!sql.getValue().contains(
                "market_candles_1m.source_provider = EXCLUDED.source_provider"));
        assertTrue(sql.getValue().contains(
                "market_candles_1m.canonical_instrument_id = EXCLUDED.canonical_instrument_id"));
    }

    @Test
    void historicalUpsertDurablyRecordsRejectedConflictsWhenConflictRepositoryIsConfigured() {
        NamedParameterJdbcTemplate jdbc = mock(NamedParameterJdbcTemplate.class);
        com.marketdata.instrument.canonical.CanonicalInstrumentMappingService mappingService =
                mock(com.marketdata.instrument.canonical.CanonicalInstrumentMappingService.class);
        when(jdbc.batchUpdate(anyString(), any(MapSqlParameterSource[].class))).thenReturn(new int[]{0});
        com.marketdata.candle.identity.CandleIdentityConflictRepository conflictRepository =
                mock(com.marketdata.candle.identity.CandleIdentityConflictRepository.class);
        JdbcHistoricalBackfillRepository repository = new JdbcHistoricalBackfillRepository(jdbc, mappingService,
                mock(com.marketdata.candle.metrics.CandleMetricsRecorder.class), conflictRepository);
        Instant bucket = Instant.parse("2024-01-02T03:45:00Z");
        HistoricalCandleRecord candle = new HistoricalCandleRecord(
                500L, bucket, bucket.plusSeconds(60), HistoricalInterval.MINUTE,
                BigDecimal.ONE, BigDecimal.TEN, BigDecimal.ONE, BigDecimal.TEN, 500L, null, "DHAN"
        );

        repository.batchUpsertHistoricalCandles(List.of(candle));

        var captor = org.mockito.ArgumentCaptor.forClass(com.marketdata.candle.identity.CandleIdentityConflict.class);
        verify(conflictRepository).record(captor.capture());
        assertTrue("historical".equals(captor.getValue().conflictPath()));
        assertTrue(captor.getValue().instrumentToken() == 500L);
    }

    @Test
    void cancelJobOnlyTransitionsNonTerminalJobsAndReturnsWhetherItDidSo() {
        NamedParameterJdbcTemplate jdbc = mock(NamedParameterJdbcTemplate.class);
        com.marketdata.instrument.canonical.CanonicalInstrumentMappingService mappingService =
                mock(com.marketdata.instrument.canonical.CanonicalInstrumentMappingService.class);
        JdbcHistoricalBackfillRepository repository = new JdbcHistoricalBackfillRepository(jdbc, mappingService, mock(com.marketdata.candle.metrics.CandleMetricsRecorder.class));
        java.util.UUID jobId = java.util.UUID.randomUUID();

        when(jdbc.update(anyString(), any(MapSqlParameterSource.class))).thenReturn(1);
        assertTrue(repository.cancelJob(jobId));

        var sql = org.mockito.ArgumentCaptor.forClass(String.class);
        verify(jdbc).update(sql.capture(), any(MapSqlParameterSource.class));
        assertTrue(sql.getValue().contains("state = 'CANCELLED'"));
        assertTrue(sql.getValue().contains("state NOT IN ('COMPLETED', 'CANCELLED')"));

        reset(jdbc);
        when(jdbc.update(anyString(), any(MapSqlParameterSource.class))).thenReturn(0);
        assertTrue(!repository.cancelJob(jobId));
    }

    @Test
    void archiveUsesOnlyTheIdentityQualifiedForThisBatchElement() {
        var jdbc = mock(NamedParameterJdbcTemplate.class);
        var mapping = mock(com.marketdata.instrument.canonical.CanonicalInstrumentMappingService.class);
        var archive = mock(com.marketdata.historical.archive.HistoricalArchiveEventPublisher.class);
        var repo = new JdbcHistoricalBackfillRepository(jdbc,mapping,
                mock(com.marketdata.candle.metrics.CandleMetricsRecorder.class),null,archive);
        var job = java.util.UUID.randomUUID();
        var chunk = java.util.UUID.randomUUID();
        var id = java.util.UUID.randomUUID();
        var b = Instant.parse("2026-11-11T04:30:00Z");
        var p = BigDecimal.TEN;
        var candle = new HistoricalCandleRecord(50001,b,b.plusSeconds(60),HistoricalInterval.MINUTE,
                p,p,p,p,0,0L,"KITE");
        when(jdbc.batchUpdate(anyString(),any(MapSqlParameterSource[].class))).thenReturn(new int[]{1});
        when(mapping.historicalCoverage(any(),anyLong(),any(),any()))
                .thenReturn(com.marketdata.instrument.canonical.MappingCoverageResult.noMapping())
                .thenReturn(com.marketdata.instrument.canonical.MappingCoverageResult.fullyResolved(id));
        org.junit.jupiter.api.Assertions.assertThrows(IllegalStateException.class, () ->
                repo.batchUpsertHistoricalCandlesWithArchiveIntent(List.of(candle),job,chunk));
        verifyNoInteractions(archive);
        repo.batchUpsertHistoricalCandlesWithArchiveIntent(List.of(candle),job,chunk);
        verify(archive).publishCandleOrThrow(candle,job,chunk,id);
    }
}
