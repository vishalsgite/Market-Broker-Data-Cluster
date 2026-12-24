package com.marketdata.historical.service;

import com.marketdata.config.application.ApplicationProperties;
import com.marketdata.historical.backfill.BackfillTaskCoordinator;
import com.marketdata.historical.client.HistoricalMarketDataProvider;
import com.marketdata.historical.controller.exception.HistoricalJobNotFoundException;
import com.marketdata.historical.model.BackfillAuditRecord;
import com.marketdata.historical.model.BackfillChunkFailure;
import com.marketdata.historical.model.BackfillJobProgress;
import com.marketdata.historical.model.BackfillJobState;
import com.marketdata.historical.model.HistoricalInterval;
import com.marketdata.historical.repository.HistoricalBackfillRepository;
import com.marketdata.instrument.repository.InstrumentRepository;
import com.marketdata.instrument.canonical.*;
import com.marketdata.historical.controller.exception.InvalidHistoricalRequestException;
import org.junit.jupiter.api.Test;

import java.time.Instant;
import java.util.List;
import java.util.Optional;
import java.util.UUID;

import static org.junit.jupiter.api.Assertions.*;
import static org.mockito.Mockito.*;

class HistoricalDataServiceImplTest {

    private final BackfillTaskCoordinator coordinator = mock(BackfillTaskCoordinator.class);
    private final HistoricalMarketDataProvider historicalClient = mock(HistoricalMarketDataProvider.class);
    private final HistoricalBackfillRepository repository = mock(HistoricalBackfillRepository.class);
    private final InstrumentRepository instrumentRepository = mock(InstrumentRepository.class);
    private final ApplicationProperties properties = mock(ApplicationProperties.class);
    private final HistoricalDataServiceImpl service = new HistoricalDataServiceImpl(
            coordinator, historicalClient, repository, instrumentRepository, properties
    );

    @Test
    void cancelDelegatesToCoordinatorWhenJobExists() {
        UUID jobId = UUID.randomUUID();
        when(repository.findJobById(jobId)).thenReturn(Optional.of(job(jobId)));
        when(coordinator.cancelJob(jobId)).thenReturn(true);

        assertTrue(service.cancelBackfillJob(jobId));
        verify(coordinator).cancelJob(jobId);
    }

    @Test
    void cancelThrowsWhenJobUnknown() {
        UUID jobId = UUID.randomUUID();
        when(repository.findJobById(jobId)).thenReturn(Optional.empty());

        assertThrows(HistoricalJobNotFoundException.class, () -> service.cancelBackfillJob(jobId));
        verify(coordinator, never()).cancelJob(any());
    }

    @Test
    void reconciliationSummarizesSucceededFailedAndPendingChunks() {
        UUID jobId = UUID.randomUUID();
        when(repository.findJobById(jobId)).thenReturn(Optional.of(job(jobId)));
        BackfillChunkFailure failure = new BackfillChunkFailure(
                jobId, 123L, Instant.EPOCH, Instant.EPOCH.plusSeconds(60), "boom", Instant.now()
        );
        when(repository.findFailedChunks(jobId)).thenReturn(List.of(failure));

        BackfillAuditRecord reconciliation = service.getReconciliation(jobId);

        assertEquals(jobId, reconciliation.jobId());
        assertEquals(10, reconciliation.totalChunksRequested());
        assertEquals(7, reconciliation.chunksSucceeded());
        assertEquals(1, reconciliation.chunksFailed());
        assertEquals(2, reconciliation.chunksPending());
        assertEquals(List.of(failure), reconciliation.rejectedChunks());
    }

    private BackfillJobProgress job(UUID jobId) {
        Instant now = Instant.now();
        return new BackfillJobProgress(
                jobId, 123L, "NIFTY", false, HistoricalInterval.MINUTE,
                now.minusSeconds(600), now, 10, 7, 700L,
                BackfillJobState.PARTIALLY_FAILED, "1 historical chunk(s) failed", now, now, "KITE"
        );
    }

    @Test
    void synchronousGapRequiresSameProviderAndFullWindowBeforeAndAfterFetch() {
        var mappings = mock(CanonicalInstrumentMappingService.class);
        var contracts = mock(CanonicalInstrumentRepository.class);
        service.identity(mappings,contracts,new LiveMarketDataProvider());
        var start = Instant.parse("2026-11-11T04:30:00Z");
        var end = start.plusSeconds(60);
        var id = new UUID(101,1);
        var contract = mock(CanonicalInstrument.class);
        when(contract.canonicalInstrumentId()).thenReturn(id);
        when(contract.instrumentClass()).thenReturn(InstrumentClass.INDEX);
        when(contracts.findById(id)).thenReturn(Optional.of(contract));
        when(historicalClient.providerName()).thenReturn(ProviderName.KITE);
        var valid = MappingCoverageResult.fullyResolved(id);
        when(mappings.historicalCoverage(ProviderName.KITE,123,start,end))
                .thenReturn(MappingCoverageResult.noMapping(),valid,MappingCoverageResult.noMapping(),valid);
        assertThrows(InvalidHistoricalRequestException.class, () -> service.fetchMissingGapSynchronously(123,start,end,false));
        var price = java.math.BigDecimal.TEN;
        var bars = List.of(new com.marketdata.historical.model.HistoricalCandleRecord(123,start,end,
                HistoricalInterval.MINUTE,price,price,price,price,0,null,"KITE"));
        when(historicalClient.fetchCandles(123,start,end,HistoricalInterval.MINUTE,false,false)).thenReturn(bars);
        assertThrows(InvalidHistoricalRequestException.class, () -> service.fetchMissingGapSynchronously(123,start,end,false));
        verifyNoInteractions(repository);
        var result = service.fetchMissingGapSynchronously(123,start,end,false);
        assertEquals(1,result.size());
        assertNull(result.getFirst().openInterest());
        verify(repository).batchUpsertHistoricalCandlesWithArchiveIntent(eq(bars),any(),any());
        when(historicalClient.providerName()).thenReturn(ProviderName.DHAN);
        when(mappings.historicalCoverage(ProviderName.DHAN,123,start,end)).thenReturn(valid);
        assertThrows(InvalidHistoricalRequestException.class, () -> service.fetchMissingGapSynchronously(123,start,end,false));
        verifyNoMoreInteractions(repository);
    }
}
