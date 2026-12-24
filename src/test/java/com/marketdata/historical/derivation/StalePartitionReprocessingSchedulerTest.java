package com.marketdata.historical.derivation;

import com.marketdata.calendar.model.MarketSegment;
import com.marketdata.historical.dataset.DatasetProcessingJob;
import com.marketdata.historical.dataset.ProcessingJobStatus;
import com.marketdata.historical.dataset.ProcessingJobType;
import com.marketdata.historical.dataset.StaleCandlePartition;
import com.marketdata.historical.dataset.StaleCandlePartitionService;
import com.marketdata.historical.dataset.StalePartitionStatus;
import com.marketdata.instrument.canonical.CanonicalInstrument;
import com.marketdata.instrument.canonical.CanonicalInstrumentIdResolver;
import com.marketdata.instrument.canonical.CanonicalInstrumentRepository;
import com.marketdata.instrument.canonical.CanonicalInstrumentStatus;
import com.marketdata.instrument.canonical.InstrumentClass;
import com.marketdata.instrument.canonical.LiveMarketDataProvider;
import com.marketdata.instrument.canonical.ProviderName;
import org.junit.jupiter.api.Test;

import java.math.BigDecimal;
import java.time.Instant;
import java.time.LocalDate;
import java.util.List;
import java.util.Optional;
import java.util.UUID;

import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.anyLong;
import static org.mockito.ArgumentMatchers.anyString;
import static org.mockito.ArgumentMatchers.eq;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.times;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.verifyNoInteractions;
import static org.mockito.Mockito.when;

class StalePartitionReprocessingSchedulerTest {

    private final StaleCandlePartitionService staleCandlePartitionService = mock(StaleCandlePartitionService.class);
    private final CanonicalInstrumentIdResolver canonicalInstrumentIdResolver = mock(CanonicalInstrumentIdResolver.class);
    private final LiveMarketDataProvider liveMarketDataProvider = mock(LiveMarketDataProvider.class);
    private final DerivationOrchestrationService orchestrationService = mock(DerivationOrchestrationService.class);
    private final StalePartitionReprocessingLinkRepository linkRepository = mock(StalePartitionReprocessingLinkRepository.class);

    private final StalePartitionReprocessingScheduler scheduler = new StalePartitionReprocessingScheduler(
            staleCandlePartitionService, canonicalInstrumentIdResolver, liveMarketDataProvider,
            orchestrationService, linkRepository, "NSE_EQUITY");

    @Test
    void doesNothingWhenNoPartitionsArePending() {
        when(staleCandlePartitionService.findPendingReprocess()).thenReturn(List.of());

        scheduler.reprocessPendingPartitions();

        verifyNoInteractions(canonicalInstrumentIdResolver, orchestrationService, linkRepository);
    }

    @Test
    void skipsAndLeavesPendingWhenCanonicalIdCannotBeResolved() {
        StaleCandlePartition partition = partition(12345L, LocalDate.of(2024, 6, 10));
        when(staleCandlePartitionService.findPendingReprocess()).thenReturn(List.of(partition));
        when(liveMarketDataProvider.current()).thenReturn(ProviderName.KITE);
        when(canonicalInstrumentIdResolver.resolve(ProviderName.KITE, 12345L)).thenReturn(Optional.empty());

        scheduler.reprocessPendingPartitions();

        verify(staleCandlePartitionService, never()).beginReprocessing(anyLong(), any(), anyString());
        verifyNoInteractions(orchestrationService, linkRepository);
    }

    @Test
    void skipsWhenAnotherSweepAlreadyClaimedThePartition() {
        StaleCandlePartition partition = partition(12345L, LocalDate.of(2024, 6, 10));
        when(staleCandlePartitionService.findPendingReprocess()).thenReturn(List.of(partition));
        when(liveMarketDataProvider.current()).thenReturn(ProviderName.KITE);
        when(canonicalInstrumentIdResolver.resolve(ProviderName.KITE, 12345L)).thenReturn(Optional.of("NSE:RELIANCE"));
        when(staleCandlePartitionService.beginReprocessing(12345L, partition.tradingDate(), "1m"))
                .thenReturn(Optional.empty());

        scheduler.reprocessPendingPartitions();

        verifyNoInteractions(orchestrationService, linkRepository);
    }

    @Test
    void submitsABatchAndPersistsTheLinkOnSuccessfulClaim() {
        StaleCandlePartition partition = partition(12345L, LocalDate.of(2024, 6, 10));
        when(staleCandlePartitionService.findPendingReprocess()).thenReturn(List.of(partition));
        when(liveMarketDataProvider.current()).thenReturn(ProviderName.KITE);
        when(canonicalInstrumentIdResolver.resolve(ProviderName.KITE, 12345L)).thenReturn(Optional.of("NSE:RELIANCE"));
        when(staleCandlePartitionService.beginReprocessing(12345L, partition.tradingDate(), "1m"))
                .thenReturn(Optional.of(3L));
        UUID jobId = UUID.randomUUID();
        DatasetProcessingJob job = new DatasetProcessingJob(jobId, ProcessingJobType.TIMEFRAME_DERIVATION, null,
                ProcessingJobStatus.RUNNING, "key", Instant.now(), null, null, "flink-job-x", null, null, null, null, null);
        when(orchestrationService.submitDerivationBatch(eq(List.of("NSE:RELIANCE")), eq("KITE"),
                eq(partition.tradingDate()), eq(partition.tradingDate()), eq(MarketSegment.NSE_EQUITY),
                any())).thenReturn(job);

        scheduler.reprocessPendingPartitions();

        verify(linkRepository).insert(jobId, 12345L, partition.tradingDate(), "1m", 3L);
        verify(staleCandlePartitionService, never()).abandonReprocessing(anyLong(), any(), anyString());
    }

    @Test
    void releasesTheClaimWhenSubmissionFails() {
        StaleCandlePartition partition = partition(12345L, LocalDate.of(2024, 6, 10));
        when(staleCandlePartitionService.findPendingReprocess()).thenReturn(List.of(partition));
        when(liveMarketDataProvider.current()).thenReturn(ProviderName.KITE);
        when(canonicalInstrumentIdResolver.resolve(ProviderName.KITE, 12345L)).thenReturn(Optional.of("NSE:RELIANCE"));
        when(staleCandlePartitionService.beginReprocessing(12345L, partition.tradingDate(), "1m"))
                .thenReturn(Optional.of(3L));
        when(orchestrationService.submitDerivationBatch(any(), anyString(), any(), any(), any(), any()))
                .thenThrow(new DerivationOrchestrationService.DerivationSubmissionException("boom", new RuntimeException()));

        scheduler.reprocessPendingPartitions();

        verify(linkRepository, never()).insert(any(), anyLong(), any(), anyString(), anyLong());
        verify(staleCandlePartitionService, times(1)).abandonReprocessing(12345L, partition.tradingDate(), "1m");
    }

    private static StaleCandlePartition partition(long instrumentToken, LocalDate tradingDate) {
        return new StaleCandlePartition(instrumentToken, tradingDate, "1m", Instant.now(), Instant.now(), 1,
                StalePartitionStatus.PENDING_REPROCESS, 1L, null, "correction-1", null, null);
    }

    // --- Task 1.7: per-partition segment resolution (closes KI-14) ---

    @Test
    void resolvesNseFnoSegmentFromTheInstrumentsOwnExchangeCodeInsteadOfTheConfiguredDefault() {
        CanonicalInstrumentRepository canonicalInstrumentRepository = mock(CanonicalInstrumentRepository.class);
        StalePartitionReprocessingScheduler fnoAwareScheduler = new StalePartitionReprocessingScheduler(
                staleCandlePartitionService, canonicalInstrumentIdResolver, liveMarketDataProvider,
                orchestrationService, linkRepository, canonicalInstrumentRepository, "NSE_EQUITY");

        StaleCandlePartition partition = partition(99999L, LocalDate.of(2024, 6, 10));
        UUID canonicalId = UUID.randomUUID();
        when(staleCandlePartitionService.findPendingReprocess()).thenReturn(List.of(partition));
        when(liveMarketDataProvider.current()).thenReturn(ProviderName.KITE);
        when(canonicalInstrumentIdResolver.resolve(ProviderName.KITE, 99999L))
                .thenReturn(Optional.of(canonicalId.toString()));
        when(staleCandlePartitionService.beginReprocessing(99999L, partition.tradingDate(), "1m"))
                .thenReturn(Optional.of(1L));
        when(canonicalInstrumentRepository.findById(canonicalId)).thenReturn(Optional.of(fnoInstrument(canonicalId)));
        UUID jobId = UUID.randomUUID();
        DatasetProcessingJob job = new DatasetProcessingJob(jobId, ProcessingJobType.TIMEFRAME_DERIVATION, null,
                ProcessingJobStatus.RUNNING, "key", Instant.now(), null, null, "flink-job-x", null, null, null, null, null);
        when(orchestrationService.submitDerivationBatch(eq(List.of(canonicalId.toString())), eq("KITE"),
                eq(partition.tradingDate()), eq(partition.tradingDate()), eq(MarketSegment.NSE_FNO),
                any())).thenReturn(job);

        fnoAwareScheduler.reprocessPendingPartitions();

        verify(orchestrationService).submitDerivationBatch(eq(List.of(canonicalId.toString())), eq("KITE"),
                eq(partition.tradingDate()), eq(partition.tradingDate()), eq(MarketSegment.NSE_FNO), any());
    }

    @Test
    void fallsBackToConfiguredDefaultSegmentWhenCanonicalInstrumentCannotBeFound() {
        CanonicalInstrumentRepository canonicalInstrumentRepository = mock(CanonicalInstrumentRepository.class);
        StalePartitionReprocessingScheduler fnoAwareScheduler = new StalePartitionReprocessingScheduler(
                staleCandlePartitionService, canonicalInstrumentIdResolver, liveMarketDataProvider,
                orchestrationService, linkRepository, canonicalInstrumentRepository, "NSE_EQUITY");

        StaleCandlePartition partition = partition(12345L, LocalDate.of(2024, 6, 10));
        UUID canonicalId = UUID.randomUUID();
        when(staleCandlePartitionService.findPendingReprocess()).thenReturn(List.of(partition));
        when(liveMarketDataProvider.current()).thenReturn(ProviderName.KITE);
        when(canonicalInstrumentIdResolver.resolve(ProviderName.KITE, 12345L))
                .thenReturn(Optional.of(canonicalId.toString()));
        when(staleCandlePartitionService.beginReprocessing(12345L, partition.tradingDate(), "1m"))
                .thenReturn(Optional.of(1L));
        when(canonicalInstrumentRepository.findById(canonicalId)).thenReturn(Optional.empty());
        UUID jobId = UUID.randomUUID();
        DatasetProcessingJob job = new DatasetProcessingJob(jobId, ProcessingJobType.TIMEFRAME_DERIVATION, null,
                ProcessingJobStatus.RUNNING, "key", Instant.now(), null, null, "flink-job-x", null, null, null, null, null);
        when(orchestrationService.submitDerivationBatch(any(), anyString(), any(), any(),
                eq(MarketSegment.NSE_EQUITY), any())).thenReturn(job);

        fnoAwareScheduler.reprocessPendingPartitions();

        verify(orchestrationService).submitDerivationBatch(eq(List.of(canonicalId.toString())), eq("KITE"),
                eq(partition.tradingDate()), eq(partition.tradingDate()), eq(MarketSegment.NSE_EQUITY), any());
    }

    private static CanonicalInstrument fnoInstrument(UUID canonicalId) {
        Instant now = Instant.now();
        return new CanonicalInstrument(
                canonicalId, InstrumentClass.FUTURE, "NIFTY", LocalDate.of(2024, 6, 27), null, null,
                "NFO", "NFO-FUT", 50, new BigDecimal("0.05"), "NIFTY24JUNFUT",
                CanonicalInstrumentStatus.ACTIVE, null, null, now, now);
    }

    @Test void preOpenMasterDoesNotNeedMidnightCoverage() {
        var date=LocalDate.of(2024,6,10);
        var day=partition(12345L,date);
        var calendar=mock(com.marketdata.calendar.service.TradingCalendarService.class);
        org.springframework.test.util.ReflectionTestUtils.setField(scheduler,"calendar",calendar);
        var open=java.time.LocalTime.of(9,15);
        var close=java.time.LocalTime.of(15,30);
        when(calendar.getSessionWindow(date,MarketSegment.NSE_EQUITY)).thenReturn(
                new com.marketdata.calendar.model.TradingSessionWindow(date,MarketSegment.NSE_EQUITY,
                        com.marketdata.calendar.model.MarketSessionState.CLOSED,open,open,open,close,close,true));
        when(staleCandlePartitionService.findPendingReprocess()).thenReturn(List.of(day));
        when(liveMarketDataProvider.current()).thenReturn(ProviderName.KITE);
        var mapping=mock(com.marketdata.instrument.kite.KiteMappingAuthority.class);
        org.springframework.test.util.ReflectionTestUtils.setField(canonicalInstrumentIdResolver,"authority",mapping);
        var first=Instant.parse("2024-06-10T03:45:00Z");
        var last=Instant.parse("2024-06-10T10:00:00Z");
        when(mapping.interval(12345L,first,last)).thenReturn(Optional.of(UUID.randomUUID().toString()));
        scheduler.reprocessPendingPartitions();
        System.out.println("A2 SESSION "+org.mockito.Mockito.mockingDetails(staleCandlePartitionService)
                .getInvocations().stream().map(x->x.getMethod().getName()).toList());
        verify(staleCandlePartitionService).beginReprocessing(12345L,date,"1m");
    }
}
