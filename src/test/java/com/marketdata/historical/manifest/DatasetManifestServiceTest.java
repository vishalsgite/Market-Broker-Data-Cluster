package com.marketdata.historical.manifest;

import com.marketdata.config.application.ApplicationProperties;
import com.marketdata.historical.controller.exception.HistoricalJobNotFoundException;
import com.marketdata.historical.coverage.CoverageLedgerEntry;
import com.marketdata.historical.coverage.CoverageSource;
import com.marketdata.historical.coverage.CoverageStatus;
import com.marketdata.historical.coverage.HistoricalCoverageGapDetectionService;
import com.marketdata.candle.model.TimeFrame;
import com.marketdata.historical.model.BackfillAuditRecord;
import com.marketdata.historical.model.BackfillChunkFailure;
import com.marketdata.historical.model.BackfillJobProgress;
import com.marketdata.historical.model.BackfillJobState;
import com.marketdata.historical.model.HistoricalInterval;
import com.marketdata.historical.derivation.IcebergSnapshotInspectorClient;
import com.marketdata.historical.repository.HistoricalBackfillRepository;
import com.marketdata.instrument.canonical.CanonicalInstrumentMappingService;
import com.marketdata.instrument.canonical.MappingCoverageResult;
import com.marketdata.instrument.canonical.ProviderName;
import org.junit.jupiter.api.Test;

import java.time.Instant;
import java.time.LocalDate;
import java.util.List;
import java.util.Optional;
import java.util.UUID;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.anyInt;
import static org.mockito.ArgumentMatchers.eq;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.verifyNoMoreInteractions;
import static org.mockito.Mockito.when;

class DatasetManifestServiceTest {

    private final HistoricalBackfillRepository repository = mock(HistoricalBackfillRepository.class);
    private final CanonicalInstrumentMappingService canonicalMappingService = mock(CanonicalInstrumentMappingService.class);
    private final ApplicationProperties properties = mock(ApplicationProperties.class);
    private final ApplicationProperties.Provider provider = mock(ApplicationProperties.Provider.class);
    private final DatasetManifestService service =
            new DatasetManifestService(repository, canonicalMappingService, properties);

    @Test
    void buildsCompleteManifestWithResolvedCanonicalId() {
        UUID jobId = UUID.randomUUID();
        Instant from = Instant.parse("2025-01-01T03:45:00Z");
        Instant to = Instant.parse("2025-01-02T10:00:00Z");
        UUID canonicalId = UUID.randomUUID();
        when(properties.provider()).thenReturn(provider);
        when(provider.historicalSelection()).thenReturn("kite");
        when(repository.findJobById(jobId)).thenReturn(Optional.of(new BackfillJobProgress(
                jobId, 256265L, "NIFTY", false, HistoricalInterval.MINUTE, from, to,
                10, 10, 1000L, BackfillJobState.COMPLETED, null, from, to, "KITE"
        )));
        when(repository.findFailedChunks(jobId)).thenReturn(List.<BackfillChunkFailure>of());
        when(canonicalMappingService.resolveMappingCoverage(eq(ProviderName.KITE), eq("256265"), eq(from), eq(to)))
                .thenReturn(MappingCoverageResult.fullyResolved(canonicalId));

        DatasetManifest manifest = service.buildManifest(jobId);

        assertEquals(jobId, manifest.jobId());
        assertEquals(256265L, manifest.instrumentToken());
        assertEquals("NIFTY", manifest.tradingSymbol());
        assertEquals("KITE", manifest.provider());
        assertEquals(canonicalId, manifest.canonicalInstrumentId());
        assertEquals(DatasetCompletenessStatus.COMPLETE, manifest.completenessStatus());
        assertEquals(1000L, manifest.recordCount());
        assertEquals(DatasetManifest.CURRENT_SCHEMA_VERSION, manifest.schemaVersion());
        assertTrue(manifest.missingDataSummary().isEmpty());
        assertEquals(MissingDataEvaluationStatus.UNAVAILABLE, manifest.missingDataEvaluationStatus());
        assertEquals(null, manifest.archivePublicationCounts());
    }

    @Test
    void buildsManifestWithNullCanonicalIdWhenUnresolvedRatherThanFabricatingOne() {
        UUID jobId = UUID.randomUUID();
        Instant from = Instant.parse("2025-01-01T03:45:00Z");
        Instant to = Instant.parse("2025-01-02T10:00:00Z");
        when(properties.provider()).thenReturn(provider);
        when(provider.historicalSelection()).thenReturn("dhan");
        when(repository.findJobById(jobId)).thenReturn(Optional.of(new BackfillJobProgress(
                jobId, 11536L, "BANKNIFTY", true, HistoricalInterval.FIVE_MINUTE, from, to,
                10, 0, 0L, BackfillJobState.FAILED, "rate limited", from, to, "DHAN"
        )));
        when(repository.findFailedChunks(jobId)).thenReturn(List.<BackfillChunkFailure>of());
        when(canonicalMappingService.historicalCoverage(eq(ProviderName.DHAN), eq(11536L), eq(from), eq(to)))
                .thenReturn(MappingCoverageResult.noMapping());

        DatasetManifest manifest = service.buildManifest(jobId);

        org.mockito.Mockito.verify(canonicalMappingService).historicalCoverage(ProviderName.DHAN,11536L,from,to);
        org.mockito.Mockito.verify(canonicalMappingService,org.mockito.Mockito.never())
                .resolveMappingCoverage(ProviderName.DHAN,"11536",from,to);
        assertEquals(null, manifest.canonicalInstrumentId());
        assertEquals(DatasetCompletenessStatus.FAILED, manifest.completenessStatus());
        assertTrue(manifest.isDerivative());
        assertFalse(manifest.provider() == null);
        assertEquals(MissingDataEvaluationStatus.UNAVAILABLE, manifest.missingDataEvaluationStatus());
    }

    @Test
    void leavesManifestLevelCanonicalIdUnresolvedWhenJobSpansMultipleMappingValidityPeriods() {
        // User-flagged gap fix: a job whose [startTime, endTime] genuinely crosses a canonical
        // mapping-validity transition (contract expiry/remap mid-range) must not have this
        // summary field silently attribute the whole range to whichever single endpoint
        // happened to be checked -- it must be left unresolved instead.
        UUID jobId = UUID.randomUUID();
        Instant from = Instant.parse("2025-01-01T03:45:00Z");
        Instant to = Instant.parse("2025-06-01T10:00:00Z");
        UUID canonicalIdAtStart = UUID.randomUUID();
        UUID canonicalIdAtEnd = UUID.randomUUID();
        when(properties.provider()).thenReturn(provider);
        when(provider.historicalSelection()).thenReturn("kite");
        when(repository.findJobById(jobId)).thenReturn(Optional.of(new BackfillJobProgress(
                jobId, 256265L, "NIFTY", false, HistoricalInterval.MINUTE, from, to,
                10, 10, 1000L, BackfillJobState.COMPLETED, null, from, to, "KITE"
        )));
        when(repository.findFailedChunks(jobId)).thenReturn(List.<BackfillChunkFailure>of());
        when(canonicalMappingService.resolveMappingCoverage(eq(ProviderName.KITE), eq("256265"), eq(from), eq(to)))
                .thenReturn(MappingCoverageResult.ambiguousMultipleIdentities(List.of(canonicalIdAtStart, canonicalIdAtEnd)));

        DatasetManifest manifest = service.buildManifest(jobId);

        assertEquals(null, manifest.canonicalInstrumentId());
    }

    @Test
    void usesTheSingleResolvedCanonicalIdWhenOnlyOneEndpointResolves() {
        UUID jobId = UUID.randomUUID();
        Instant from = Instant.parse("2025-01-01T03:45:00Z");
        Instant to = Instant.parse("2025-06-01T10:00:00Z");
        UUID canonicalIdAtStart = UUID.randomUUID();
        when(properties.provider()).thenReturn(provider);
        when(provider.historicalSelection()).thenReturn("kite");
        when(repository.findJobById(jobId)).thenReturn(Optional.of(new BackfillJobProgress(
                jobId, 256265L, "NIFTY", false, HistoricalInterval.MINUTE, from, to,
                10, 10, 1000L, BackfillJobState.COMPLETED, null, from, to, "KITE"
        )));
        when(repository.findFailedChunks(jobId)).thenReturn(List.<BackfillChunkFailure>of());
        when(canonicalMappingService.resolveMappingCoverage(eq(ProviderName.KITE), eq("256265"), eq(from), eq(to)))
                .thenReturn(MappingCoverageResult.fullyResolved(canonicalIdAtStart));

        DatasetManifest manifest = service.buildManifest(jobId);

        assertEquals(canonicalIdAtStart, manifest.canonicalInstrumentId());
    }

    @Test
    void leavesCanonicalIdUnresolvedForAnUnrecognizedProviderCodeRatherThanDefaultingToKite() {
        UUID jobId = UUID.randomUUID();
        Instant from = Instant.parse("2025-01-01T03:45:00Z");
        Instant to = Instant.parse("2025-01-02T10:00:00Z");
        when(properties.provider()).thenReturn(provider);
        // Regression guard: this must never silently fall back to KITE for any other/
        // unexpected value -- see the resolveHistoricalProvider javadoc. Since Task 1.3,
        // the provider resolved is the one captured on the job itself, not current config.
        when(provider.historicalSelection()).thenReturn("angel_one");
        when(repository.findJobById(jobId)).thenReturn(Optional.of(new BackfillJobProgress(
                jobId, 999L, "SENSEX", false, HistoricalInterval.MINUTE, from, to,
                10, 10, 1000L, BackfillJobState.COMPLETED, null, from, to, "angel_one"
        )));
        when(repository.findFailedChunks(jobId)).thenReturn(List.<BackfillChunkFailure>of());

        DatasetManifest manifest = service.buildManifest(jobId);

        assertEquals(null, manifest.canonicalInstrumentId());
        verifyNoMoreInteractions(canonicalMappingService);
    }

    @Test
    void throwsNotFoundWhenJobDoesNotExist() {
        UUID jobId = UUID.randomUUID();
        when(repository.findJobById(jobId)).thenReturn(Optional.empty());

        assertThrows(HistoricalJobNotFoundException.class, () -> service.buildManifest(jobId));
    }

    @Test
    void populatesMissingDataSummaryFromCoverageLedgerGapsWhenCoverageServiceWired() {
        UUID jobId = UUID.randomUUID();
        Instant from = Instant.parse("2025-01-01T03:45:00Z");
        Instant to = Instant.parse("2025-01-02T10:00:00Z");
        HistoricalCoverageGapDetectionService coverageService = mock(HistoricalCoverageGapDetectionService.class);
        DatasetManifestService wiredService =
                new DatasetManifestService(repository, canonicalMappingService, properties, coverageService);
        when(properties.provider()).thenReturn(provider);
        when(provider.historicalSelection()).thenReturn("kite");
        when(repository.findJobById(jobId)).thenReturn(Optional.of(new BackfillJobProgress(
                jobId, 256265L, "NIFTY", false, HistoricalInterval.MINUTE, from, to,
                10, 8, 800L, BackfillJobState.PARTIALLY_FAILED, "2 chunk(s) failed", from, to, "KITE"
        )));
        when(repository.findFailedChunks(jobId)).thenReturn(List.<BackfillChunkFailure>of());
        when(canonicalMappingService.resolveMappingCoverage(eq(ProviderName.KITE), eq("256265"), any(Instant.class), any(Instant.class)))
                .thenReturn(MappingCoverageResult.noMapping());
        CoverageLedgerEntry gap = new CoverageLedgerEntry(
                256265L, "NIFTY", TimeFrame.ONE_MINUTE, LocalDate.of(2025, 1, 2), false,
                100, 375, CoverageStatus.PARTIAL, null, null, Instant.now(), CoverageSource.JOB_COMPLETION, jobId
        );
        when(coverageService.findJobGaps(any())).thenReturn(List.of(gap));

        DatasetManifest manifest = wiredService.buildManifest(jobId);

        assertEquals(MissingDataEvaluationStatus.EVALUATED, manifest.missingDataEvaluationStatus());
        assertEquals(1, manifest.missingDataSummary().size());
        DatasetManifestGap manifestGap = manifest.missingDataSummary().get(0);
        assertEquals(LocalDate.of(2025, 1, 2), manifestGap.tradingDate());
        assertEquals(CoverageStatus.PARTIAL, manifestGap.status());
        assertEquals(100, manifestGap.candleCount());
        assertEquals(375, manifestGap.expectedCandleCount());
    }

    @Test
    void missingDataEvaluationStatusIsEvaluatedWithEmptySummaryWhenCoverageLookupFindsNoGaps() {
        UUID jobId = UUID.randomUUID();
        Instant from = Instant.parse("2025-01-01T03:45:00Z");
        Instant to = Instant.parse("2025-01-02T10:00:00Z");
        HistoricalCoverageGapDetectionService coverageService = mock(HistoricalCoverageGapDetectionService.class);
        DatasetManifestService wiredService =
                new DatasetManifestService(repository, canonicalMappingService, properties, coverageService);
        when(properties.provider()).thenReturn(provider);
        when(provider.historicalSelection()).thenReturn("kite");
        when(repository.findJobById(jobId)).thenReturn(Optional.of(new BackfillJobProgress(
                jobId, 256265L, "NIFTY", false, HistoricalInterval.MINUTE, from, to,
                10, 10, 1000L, BackfillJobState.COMPLETED, null, from, to, "KITE"
        )));
        when(repository.findFailedChunks(jobId)).thenReturn(List.<BackfillChunkFailure>of());
        when(canonicalMappingService.resolveMappingCoverage(eq(ProviderName.KITE), eq("256265"), any(Instant.class), any(Instant.class)))
                .thenReturn(MappingCoverageResult.noMapping());
        when(coverageService.findJobGaps(any())).thenReturn(List.of());

        DatasetManifest manifest = wiredService.buildManifest(jobId);

        assertEquals(MissingDataEvaluationStatus.EVALUATED, manifest.missingDataEvaluationStatus());
        assertTrue(manifest.missingDataSummary().isEmpty());
    }

    @Test
    void missingDataEvaluationStatusIsUnavailableRatherThanFabricatedCleanWhenCoverageLookupThrows() {
        UUID jobId = UUID.randomUUID();
        Instant from = Instant.parse("2025-01-01T03:45:00Z");
        Instant to = Instant.parse("2025-01-02T10:00:00Z");
        HistoricalCoverageGapDetectionService coverageService = mock(HistoricalCoverageGapDetectionService.class);
        DatasetManifestService wiredService =
                new DatasetManifestService(repository, canonicalMappingService, properties, coverageService);
        when(properties.provider()).thenReturn(provider);
        when(provider.historicalSelection()).thenReturn("kite");
        when(repository.findJobById(jobId)).thenReturn(Optional.of(new BackfillJobProgress(
                jobId, 256265L, "NIFTY", false, HistoricalInterval.MINUTE, from, to,
                10, 10, 1000L, BackfillJobState.COMPLETED, null, from, to, "KITE"
        )));
        when(repository.findFailedChunks(jobId)).thenReturn(List.<BackfillChunkFailure>of());
        when(canonicalMappingService.resolveMappingCoverage(eq(ProviderName.KITE), eq("256265"), any(Instant.class), any(Instant.class)))
                .thenReturn(MappingCoverageResult.noMapping());
        when(coverageService.findJobGaps(any()))
                .thenThrow(new RuntimeException("ledger db down"));

        DatasetManifest manifest = wiredService.buildManifest(jobId);

        assertTrue(manifest.missingDataSummary().isEmpty());
        assertEquals(MissingDataEvaluationStatus.UNAVAILABLE, manifest.missingDataEvaluationStatus());
    }

    @Test
    void publishReliablyIsNoOpWhenReliabilityCollaboratorsNotWired() {
        UUID jobId = UUID.randomUUID();
        Instant from = Instant.parse("2025-01-01T03:45:00Z");
        Instant to = Instant.parse("2025-01-02T10:00:00Z");
        when(properties.provider()).thenReturn(provider);
        when(provider.historicalSelection()).thenReturn("kite");
        when(repository.findJobById(jobId)).thenReturn(Optional.of(new BackfillJobProgress(
                jobId, 256265L, "NIFTY", false, HistoricalInterval.MINUTE, from, to,
                10, 10, 1000L, BackfillJobState.COMPLETED, null, from, to, "KITE"
        )));
        when(repository.findFailedChunks(jobId)).thenReturn(List.<BackfillChunkFailure>of());
        when(canonicalMappingService.resolveMappingCoverage(eq(ProviderName.KITE), eq("256265"), any(Instant.class), any(Instant.class)))
                .thenReturn(MappingCoverageResult.noMapping());

        DatasetManifestPublicationOutcome outcome = service.publishReliably(jobId);

        assertEquals(DatasetManifestPublicationOutcome.NOT_CONFIGURED, outcome);
    }

    @Test
    void publishReliablyRecordsAttemptThenMarksPublishedOnSuccess() {
        UUID jobId = UUID.randomUUID();
        Instant from = Instant.parse("2025-01-01T03:45:00Z");
        Instant to = Instant.parse("2025-01-02T10:00:00Z");
        KafkaDatasetManifestEventPublisher publisher = mock(KafkaDatasetManifestEventPublisher.class);
        DatasetManifestPublicationRepository publicationRepository = mock(DatasetManifestPublicationRepository.class);
        DatasetManifestService wiredService = new DatasetManifestService(
                repository, canonicalMappingService, properties, null, publisher, publicationRepository);
        when(properties.provider()).thenReturn(provider);
        when(provider.historicalSelection()).thenReturn("kite");
        when(repository.findJobById(jobId)).thenReturn(Optional.of(new BackfillJobProgress(
                jobId, 256265L, "NIFTY", false, HistoricalInterval.MINUTE, from, to,
                10, 10, 1000L, BackfillJobState.COMPLETED, null, from, to, "KITE"
        )));
        when(repository.findFailedChunks(jobId)).thenReturn(List.<BackfillChunkFailure>of());
        when(canonicalMappingService.resolveMappingCoverage(eq(ProviderName.KITE), eq("256265"), any(Instant.class), any(Instant.class)))
                .thenReturn(MappingCoverageResult.noMapping());
        when(publicationRepository.find(eq(jobId), eq(1), eq(DatasetCompletenessStatus.COMPLETE)))
                .thenReturn(Optional.empty());
        when(publisher.publish(any(DatasetManifest.class)))
                .thenReturn(List.of(java.util.concurrent.CompletableFuture.completedFuture(null)));

        DatasetManifestPublicationOutcome outcome = wiredService.publishReliably(jobId);

        assertEquals(DatasetManifestPublicationOutcome.PUBLISH_ATTEMPTED, outcome);
        org.mockito.Mockito.verify(publicationRepository)
                .recordAttempt(eq(jobId), eq(1), eq(DatasetCompletenessStatus.COMPLETE), any());
        org.mockito.Mockito.verify(publicationRepository, org.mockito.Mockito.timeout(2000))
                .markPublished(eq(jobId), eq(1), eq(DatasetCompletenessStatus.COMPLETE));
    }

    @Test
    void publishReliablyMarksFailedWhenKafkaSendFails() {
        UUID jobId = UUID.randomUUID();
        Instant from = Instant.parse("2025-01-01T03:45:00Z");
        Instant to = Instant.parse("2025-01-02T10:00:00Z");
        KafkaDatasetManifestEventPublisher publisher = mock(KafkaDatasetManifestEventPublisher.class);
        DatasetManifestPublicationRepository publicationRepository = mock(DatasetManifestPublicationRepository.class);
        DatasetManifestService wiredService = new DatasetManifestService(
                repository, canonicalMappingService, properties, null, publisher, publicationRepository);
        when(properties.provider()).thenReturn(provider);
        when(provider.historicalSelection()).thenReturn("kite");
        when(repository.findJobById(jobId)).thenReturn(Optional.of(new BackfillJobProgress(
                jobId, 256265L, "NIFTY", false, HistoricalInterval.MINUTE, from, to,
                10, 10, 1000L, BackfillJobState.COMPLETED, null, from, to, "KITE"
        )));
        when(repository.findFailedChunks(jobId)).thenReturn(List.<BackfillChunkFailure>of());
        when(canonicalMappingService.resolveMappingCoverage(eq(ProviderName.KITE), eq("256265"), any(Instant.class), any(Instant.class)))
                .thenReturn(MappingCoverageResult.noMapping());
        when(publicationRepository.find(eq(jobId), eq(1), eq(DatasetCompletenessStatus.COMPLETE)))
                .thenReturn(Optional.empty());
        java.util.concurrent.CompletableFuture<Void> failed = new java.util.concurrent.CompletableFuture<>();
        failed.completeExceptionally(new RuntimeException("broker unavailable"));
        when(publisher.publish(any(DatasetManifest.class))).thenReturn(List.of(failed));

        DatasetManifestPublicationOutcome outcome = wiredService.publishReliably(jobId);

        assertEquals(DatasetManifestPublicationOutcome.PUBLISH_ATTEMPTED, outcome);
        org.mockito.Mockito.verify(publicationRepository, org.mockito.Mockito.timeout(2000))
                .markFailed(eq(jobId), eq(1), eq(DatasetCompletenessStatus.COMPLETE), any());
        org.mockito.Mockito.verify(publicationRepository, org.mockito.Mockito.never())
                .markPublished(any(), anyInt(), any());
    }

    @Test
    void publishReliablySkipsAlreadyPublishedLogicalIdentityWithoutResendingToKafka() {
        UUID jobId = UUID.randomUUID();
        Instant from = Instant.parse("2025-01-01T03:45:00Z");
        Instant to = Instant.parse("2025-01-02T10:00:00Z");
        KafkaDatasetManifestEventPublisher publisher = mock(KafkaDatasetManifestEventPublisher.class);
        DatasetManifestPublicationRepository publicationRepository = mock(DatasetManifestPublicationRepository.class);
        DatasetManifestService wiredService = new DatasetManifestService(
                repository, canonicalMappingService, properties, null, publisher, publicationRepository);
        when(properties.provider()).thenReturn(provider);
        when(provider.historicalSelection()).thenReturn("kite");
        when(repository.findJobById(jobId)).thenReturn(Optional.of(new BackfillJobProgress(
                jobId, 256265L, "NIFTY", false, HistoricalInterval.MINUTE, from, to,
                10, 10, 1000L, BackfillJobState.COMPLETED, null, from, to, "KITE"
        )));
        when(repository.findFailedChunks(jobId)).thenReturn(List.<BackfillChunkFailure>of());
        when(canonicalMappingService.resolveMappingCoverage(eq(ProviderName.KITE), eq("256265"), any(Instant.class), any(Instant.class)))
                .thenReturn(MappingCoverageResult.noMapping());
        when(publicationRepository.find(eq(jobId), eq(1), eq(DatasetCompletenessStatus.COMPLETE)))
                .thenReturn(Optional.of(new DatasetManifestPublicationRecord(
                        jobId, 1, DatasetCompletenessStatus.COMPLETE, "dataset-id",
                        DatasetManifestPublicationStatus.PUBLISHED, 1, null, Instant.now(), Instant.now(), true
                )));

        DatasetManifestPublicationOutcome outcome = wiredService.publishReliably(jobId);

        assertEquals(DatasetManifestPublicationOutcome.ALREADY_PUBLISHED, outcome);
        org.mockito.Mockito.verify(publisher, org.mockito.Mockito.never()).publish(any());
        org.mockito.Mockito.verify(publicationRepository, org.mockito.Mockito.never())
                .recordAttempt(any(), anyInt(), any(), any());
    }

    @Test
    void buildManifestPopulatesArchivePublicationCountsWhenTrackerIsWired() {
        UUID jobId = UUID.randomUUID();
        Instant from = Instant.parse("2025-01-01T03:45:00Z");
        Instant to = Instant.parse("2025-01-02T10:00:00Z");
        com.marketdata.historical.archive.HistoricalArchivePublicationTracker tracker =
                mock(com.marketdata.historical.archive.HistoricalArchivePublicationTracker.class);
        DatasetManifestService wiredService = new DatasetManifestService(
                repository, canonicalMappingService, properties, null, null, null, tracker);
        when(properties.provider()).thenReturn(provider);
        when(provider.historicalSelection()).thenReturn("kite");
        when(repository.findJobById(jobId)).thenReturn(Optional.of(new BackfillJobProgress(
                jobId, 256265L, "NIFTY", false, HistoricalInterval.MINUTE, from, to,
                10, 10, 1000L, BackfillJobState.COMPLETED, null, from, to, "KITE"
        )));
        when(repository.findFailedChunks(jobId)).thenReturn(List.<BackfillChunkFailure>of());
        when(canonicalMappingService.resolveMappingCoverage(eq(ProviderName.KITE), eq("256265"), any(Instant.class), any(Instant.class)))
                .thenReturn(MappingCoverageResult.noMapping());
        when(tracker.findCounts(jobId)).thenReturn(Optional.of(
                new com.marketdata.historical.repository.ArchivePublicationCounts(10, 8, 2)));

        DatasetManifest manifest = wiredService.buildManifest(jobId);

        assertEquals(10, manifest.archivePublicationCounts().attempted());
        assertEquals(8, manifest.archivePublicationCounts().confirmed());
        assertEquals(2, manifest.archivePublicationCounts().unconfirmed());
    }

    @Test
    void buildManifestLeavesArchivePublicationCountsNullWhenTrackerLookupFails() {
        UUID jobId = UUID.randomUUID();
        Instant from = Instant.parse("2025-01-01T03:45:00Z");
        Instant to = Instant.parse("2025-01-02T10:00:00Z");
        com.marketdata.historical.archive.HistoricalArchivePublicationTracker tracker =
                mock(com.marketdata.historical.archive.HistoricalArchivePublicationTracker.class);
        DatasetManifestService wiredService = new DatasetManifestService(
                repository, canonicalMappingService, properties, null, null, null, tracker);
        when(properties.provider()).thenReturn(provider);
        when(provider.historicalSelection()).thenReturn("kite");
        when(repository.findJobById(jobId)).thenReturn(Optional.of(new BackfillJobProgress(
                jobId, 256265L, "NIFTY", false, HistoricalInterval.MINUTE, from, to,
                10, 10, 1000L, BackfillJobState.COMPLETED, null, from, to, "KITE"
        )));
        when(repository.findFailedChunks(jobId)).thenReturn(List.<BackfillChunkFailure>of());
        when(canonicalMappingService.resolveMappingCoverage(eq(ProviderName.KITE), eq("256265"), any(Instant.class), any(Instant.class)))
                .thenReturn(MappingCoverageResult.noMapping());
        when(tracker.findCounts(jobId)).thenReturn(Optional.empty());

        DatasetManifest manifest = wiredService.buildManifest(jobId);

        assertEquals(null, manifest.archivePublicationCounts());
    }

    // --- Batch 3 / R1.02: archival coverage reconciliation (distinct-row count vs. Kafka-confirmed count) ---

    @Test
    void icebergArchiveCommitStatusIsCommittedWhenDistinctRowCountCoversAllConfirmedPublications() {
        UUID jobId = UUID.randomUUID();
        Instant from = Instant.parse("2025-01-01T03:45:00Z");
        Instant to = Instant.parse("2025-01-02T10:00:00Z");
        com.marketdata.historical.archive.HistoricalArchivePublicationTracker tracker =
                mock(com.marketdata.historical.archive.HistoricalArchivePublicationTracker.class);
        IcebergSnapshotInspectorClient inspectorClient = mock(IcebergSnapshotInspectorClient.class);
        DatasetManifestService wiredService = new DatasetManifestService(
                repository, canonicalMappingService, properties, null, null, null, tracker, inspectorClient);
        when(properties.provider()).thenReturn(provider);
        when(provider.historicalSelection()).thenReturn("kite");
        when(repository.findJobById(jobId)).thenReturn(Optional.of(new BackfillJobProgress(
                jobId, 256265L, "NIFTY", false, HistoricalInterval.MINUTE, from, to,
                10, 10, 1000L, BackfillJobState.COMPLETED, null, from, to, "KITE"
        )));
        when(repository.findFailedChunks(jobId)).thenReturn(List.<BackfillChunkFailure>of());
        when(canonicalMappingService.resolveMappingCoverage(eq(ProviderName.KITE), eq("256265"), any(Instant.class), any(Instant.class)))
                .thenReturn(MappingCoverageResult.noMapping());
        when(tracker.findCounts(jobId)).thenReturn(Optional.of(
                new com.marketdata.historical.repository.ArchivePublicationCounts(10, 8, 2)));
        when(inspectorClient.countJobCommittedRows(jobId.toString())).thenReturn(Optional.of(8L));

        DatasetManifest manifest = wiredService.buildManifest(jobId);

        assertEquals(IcebergArchiveCommitStatus.COMMITTED, manifest.icebergArchiveCommitStatus());
    }

    @Test
    void icebergArchiveCommitStatusIsNotCommittedWhenDistinctRowCountFallsShortOfConfirmedPublications() {
        // R1.02 regression guard: at least one row existing must not be mistaken for complete
        // coverage -- a duplicate committed row cannot compensate for a different missing one.
        UUID jobId = UUID.randomUUID();
        Instant from = Instant.parse("2025-01-01T03:45:00Z");
        Instant to = Instant.parse("2025-01-02T10:00:00Z");
        com.marketdata.historical.archive.HistoricalArchivePublicationTracker tracker =
                mock(com.marketdata.historical.archive.HistoricalArchivePublicationTracker.class);
        IcebergSnapshotInspectorClient inspectorClient = mock(IcebergSnapshotInspectorClient.class);
        DatasetManifestService wiredService = new DatasetManifestService(
                repository, canonicalMappingService, properties, null, null, null, tracker, inspectorClient);
        when(properties.provider()).thenReturn(provider);
        when(provider.historicalSelection()).thenReturn("kite");
        when(repository.findJobById(jobId)).thenReturn(Optional.of(new BackfillJobProgress(
                jobId, 256265L, "NIFTY", false, HistoricalInterval.MINUTE, from, to,
                10, 10, 1000L, BackfillJobState.COMPLETED, null, from, to, "KITE"
        )));
        when(repository.findFailedChunks(jobId)).thenReturn(List.<BackfillChunkFailure>of());
        when(canonicalMappingService.resolveMappingCoverage(eq(ProviderName.KITE), eq("256265"), any(Instant.class), any(Instant.class)))
                .thenReturn(MappingCoverageResult.noMapping());
        when(tracker.findCounts(jobId)).thenReturn(Optional.of(
                new com.marketdata.historical.repository.ArchivePublicationCounts(10, 8, 2)));
        // Only 5 distinct rows actually visible in Iceberg despite 8 Kafka-confirmed publications.
        when(inspectorClient.countJobCommittedRows(jobId.toString())).thenReturn(Optional.of(5L));

        DatasetManifest manifest = wiredService.buildManifest(jobId);

        assertEquals(IcebergArchiveCommitStatus.NOT_COMMITTED, manifest.icebergArchiveCommitStatus());
    }

    @Test
    void icebergArchiveCommitStatusIsUnknownWhenInspectorCannotBeInvoked() {
        UUID jobId = UUID.randomUUID();
        Instant from = Instant.parse("2025-01-01T03:45:00Z");
        Instant to = Instant.parse("2025-01-02T10:00:00Z");
        IcebergSnapshotInspectorClient inspectorClient = mock(IcebergSnapshotInspectorClient.class);
        DatasetManifestService wiredService = new DatasetManifestService(
                repository, canonicalMappingService, properties, null, null, null, null, inspectorClient);
        when(properties.provider()).thenReturn(provider);
        when(provider.historicalSelection()).thenReturn("kite");
        when(repository.findJobById(jobId)).thenReturn(Optional.of(new BackfillJobProgress(
                jobId, 256265L, "NIFTY", false, HistoricalInterval.MINUTE, from, to,
                10, 10, 1000L, BackfillJobState.COMPLETED, null, from, to, "KITE"
        )));
        when(repository.findFailedChunks(jobId)).thenReturn(List.<BackfillChunkFailure>of());
        when(canonicalMappingService.resolveMappingCoverage(eq(ProviderName.KITE), eq("256265"), any(Instant.class), any(Instant.class)))
                .thenReturn(MappingCoverageResult.noMapping());
        when(inspectorClient.countJobCommittedRows(jobId.toString())).thenReturn(Optional.empty());

        DatasetManifest manifest = wiredService.buildManifest(jobId);

        assertEquals(IcebergArchiveCommitStatus.UNKNOWN, manifest.icebergArchiveCommitStatus());
    }

    @Test void successfulChunkWithConfirmedOmittedMinuteCannotCertifyTheRange() {
        UUID jobId = UUID.randomUUID();
        Instant from = Instant.parse("2025-01-02T03:45:00Z");
        Instant end = Instant.parse("2025-01-02T18:30:00Z"); // Exclusive midnight
        LocalDate day = LocalDate.of(2025, 1, 2);
        var coverage = mock(HistoricalCoverageGapDetectionService.class);
        var wired = new DatasetManifestService(repository, canonicalMappingService, properties, coverage);
        when(repository.findJobById(jobId)).thenReturn(Optional.of(new BackfillJobProgress(
                jobId, 256265L, "NIFTY", false, HistoricalInterval.MINUTE, from, end,
                1, 1, 374L, BackfillJobState.COMPLETED, null, from, end, "KITE")));
        when(canonicalMappingService.resolveMappingCoverage(ProviderName.KITE, "256265", from, end))
                .thenReturn(MappingCoverageResult.fullyResolved(UUID.randomUUID()));
        var gap = new CoverageLedgerEntry(256265L, "NIFTY", TimeFrame.ONE_MINUTE, day, false, 374, 375,
                CoverageStatus.PARTIAL, from, from.plusSeconds(374 * 60), end, CoverageSource.JOB_COMPLETION, jobId);
        when(coverage.findJobGaps(any())).thenReturn(List.of(gap));
        var manifest = wired.buildManifest(jobId);
        assertEquals(374L, manifest.recordCount());
        assertEquals(1, manifest.missingDataSummary().size());
        assertEquals(DatasetCompletenessStatus.PARTIAL, manifest.completenessStatus());
        var submitted = repository.findJobById(jobId).orElseThrow();
        org.mockito.Mockito.verify(coverage).findJobGaps(submitted);
    }

}
