package com.marketdata.historical.query;

import com.marketdata.historical.controller.exception.HistoricalJobNotFoundException;
import com.marketdata.historical.controller.exception.InvalidHistoricalRequestException;
import com.marketdata.historical.dataset.ConstituentAvailabilityStatus;
import com.marketdata.historical.dataset.DatasetProcessingJob;
import com.marketdata.historical.dataset.DatasetProcessingJobRepository;
import com.marketdata.historical.dataset.ProcessingJobStatus;
import com.marketdata.historical.dataset.ProcessingJobType;
import com.marketdata.historical.dataset.RevisionCompletenessStatus;
import com.marketdata.historical.dataset.ResearchDatasetConstituent;
import com.marketdata.historical.dataset.ResearchDatasetConstituentRepository;
import com.marketdata.historical.dataset.ResearchDatasetRevision;
import com.marketdata.historical.dataset.ResearchDatasetRevisionRepository;
import com.marketdata.historical.dataset.RevisionStatus;
import com.marketdata.historical.derivation.IcebergSnapshotInspectorClient;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

import java.time.Instant;
import java.time.LocalDate;
import java.util.List;
import java.util.Optional;
import java.util.UUID;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.when;

/**
 * Verifies {@link RevisionSnapshotResolver}'s revision/scope validation and pinned-snapshot
 * resolution (extracted from {@code HistoricalDatasetQueryService} so Batch 5.6's export path
 * can reuse the exact same correctness guarantees).
 */
class RevisionSnapshotResolverTest {

    private ResearchDatasetRevisionRepository revisionRepository;
    private ResearchDatasetConstituentRepository constituentRepository;
    private DatasetProcessingJobRepository processingJobRepository;
    private IcebergSnapshotInspectorClient snapshotInspectorClient;
    private RevisionSnapshotResolver resolver;

    private final UUID datasetId = UUID.randomUUID();
    private final UUID revisionId = UUID.randomUUID();
    private final UUID instrumentId = UUID.randomUUID();
    private final UUID sourceJobId = UUID.randomUUID();
    private final UUID secondSourceJobId = UUID.randomUUID();

    @BeforeEach
    void setUp() {
        revisionRepository = mock(ResearchDatasetRevisionRepository.class);
        constituentRepository = mock(ResearchDatasetConstituentRepository.class);
        processingJobRepository = mock(DatasetProcessingJobRepository.class);
        snapshotInspectorClient = mock(IcebergSnapshotInspectorClient.class);
        resolver = new RevisionSnapshotResolver(
                revisionRepository, constituentRepository, processingJobRepository, snapshotInspectorClient);
    }

    private ResearchDatasetRevision publishedRevision() {
        return publishedRevision(sourceJobId);
    }

    private ResearchDatasetRevision publishedRevision(UUID producer) {
        return new ResearchDatasetRevision(
                revisionId, datasetId, 1, 1, Instant.parse("2024-01-01T00:00:00Z"),
                Instant.parse("2024-01-31T00:00:00Z"), RevisionCompletenessStatus.COMPLETE,
                "hash", RevisionStatus.PUBLISHED, producer, Instant.now(), Instant.now());
    }

    private ResearchDatasetConstituent constituent(LocalDate tradingDate) {
        return new ResearchDatasetConstituent(
                1L, revisionId, 123L, instrumentId, "1m", tradingDate,
                ConstituentAvailabilityStatus.AVAILABLE, sourceJobId, null, 375);
    }

    private ResearchDatasetConstituent constituent(LocalDate tradingDate, UUID sourceJobIdForRow) {
        return new ResearchDatasetConstituent(
                2L, revisionId, 123L, instrumentId, "1m", tradingDate,
                ConstituentAvailabilityStatus.AVAILABLE, sourceJobIdForRow, null, 375);
    }

    @Test
    void resolvesTheSoleSnapshotIdViaTheInspectorWhenOnlyOneSourceJobContributes() {
        // Batch 3 / R1.05: even a single candidate must now be routed through the inspector so an
        // expired/missing pin fails loudly at resolution time rather than resolving silently.
        when(revisionRepository.findById(revisionId)).thenReturn(Optional.of(publishedRevision()));
        when(constituentRepository.findByRevision(revisionId)).thenReturn(
                List.of(constituent(LocalDate.of(2024, 1, 2))));
        when(processingJobRepository.findById(sourceJobId)).thenReturn(Optional.of(
                new DatasetProcessingJob(sourceJobId, ProcessingJobType.TIMEFRAME_DERIVATION, datasetId,
                        ProcessingJobStatus.COMPLETED, "key", Instant.now(), Instant.now(), null, "flink-1", 777L, null, null, null, null)));
        when(snapshotInspectorClient.resolveLatest(List.of(777L))).thenReturn(Optional.of(777L));

        RevisionSnapshotResolver.Resolution resolution = resolver.resolve(
                datasetId, revisionId, instrumentId, "1m",
                Instant.parse("2024-01-02T00:00:00Z"), Instant.parse("2024-01-03T00:00:00Z"));

        assertThat(resolution.isEmpty()).isFalse();
        assertThat(resolution.pinnedSnapshotId()).isEqualTo(777L);
        assertThat(resolution.matchingConstituents()).hasSize(1);
    }

    @Test
    void failsLoudlyWhenTheSoleCandidateSnapshotNoLongerExists() {
        // Batch 3 / R1.05: simulates a pinned snapshot expired by IcebergCompactionJob's
        // ExpireSnapshots maintenance task — the inspector reports it cannot confirm the pin, and
        // this must surface as an explicit failure, never a silently-substituted result.
        when(revisionRepository.findById(revisionId)).thenReturn(Optional.of(publishedRevision()));
        when(constituentRepository.findByRevision(revisionId)).thenReturn(
                List.of(constituent(LocalDate.of(2024, 1, 2))));
        when(processingJobRepository.findById(sourceJobId)).thenReturn(Optional.of(
                new DatasetProcessingJob(sourceJobId, ProcessingJobType.TIMEFRAME_DERIVATION, datasetId,
                        ProcessingJobStatus.COMPLETED, "key", Instant.now(), Instant.now(), null, "flink-1", 777L, null, null, null, null)));
        when(snapshotInspectorClient.resolveLatest(List.of(777L))).thenReturn(Optional.empty());

        assertThatThrownBy(() -> resolver.resolve(
                datasetId, revisionId, instrumentId, "1m",
                Instant.parse("2024-01-02T00:00:00Z"), Instant.parse("2024-01-03T00:00:00Z")))
                .isInstanceOf(IcebergQueryFailedException.class)
                .hasMessageContaining("777");
    }

    @Test
    void resolvesTheTrueLatestSnapshotViaTheInspectorWhenMultipleSourceJobsContribute() {
        // A carried-forward member retains its earlier pin. The inspector must use
        // sequence order, not the numeric order of the two snapshot ids.
        when(revisionRepository.findById(revisionId)).thenReturn(Optional.of(publishedRevision(secondSourceJobId)));
        when(constituentRepository.findByRevision(revisionId)).thenReturn(List.of(
                constituent(LocalDate.of(2024, 1, 2)),
                constituent(LocalDate.of(2024, 1, 3), UUID.randomUUID())));
        when(constituentRepository.findEarlierPublishers(revisionId)).thenReturn(java.util.Map.of(1L, sourceJobId));
        when(processingJobRepository.findById(sourceJobId)).thenReturn(Optional.of(
                new DatasetProcessingJob(sourceJobId, ProcessingJobType.TIMEFRAME_DERIVATION, datasetId,
                        ProcessingJobStatus.COMPLETED, "key", Instant.now(), Instant.now(), null, "flink-1", 999L, null, null, null, null)));
        when(processingJobRepository.findById(secondSourceJobId)).thenReturn(Optional.of(
                new DatasetProcessingJob(secondSourceJobId, ProcessingJobType.TIMEFRAME_DERIVATION, datasetId,
                        ProcessingJobStatus.COMPLETED, "key2", Instant.now(), Instant.now(), null, "flink-2", 500L, null, null, null, null)));
        when(snapshotInspectorClient.resolveLatest(List.of(500L, 999L))).thenReturn(Optional.of(500L));

        RevisionSnapshotResolver.Resolution resolution = resolver.resolve(
                datasetId, revisionId, instrumentId, "1m",
                Instant.parse("2024-01-02T00:00:00Z"), Instant.parse("2024-01-04T00:00:00Z"));

        assertThat(resolution.pinnedSnapshotId()).isEqualTo(500L);
    }

    @Test
    void throwsIcebergQueryFailedWhenTheInspectorCannotResolveMultipleCandidates() {
        when(revisionRepository.findById(revisionId)).thenReturn(Optional.of(publishedRevision(secondSourceJobId)));
        when(constituentRepository.findByRevision(revisionId)).thenReturn(List.of(
                constituent(LocalDate.of(2024, 1, 2)),
                constituent(LocalDate.of(2024, 1, 3), UUID.randomUUID())));
        when(constituentRepository.findEarlierPublishers(revisionId)).thenReturn(java.util.Map.of(1L, sourceJobId));
        when(processingJobRepository.findById(sourceJobId)).thenReturn(Optional.of(
                new DatasetProcessingJob(sourceJobId, ProcessingJobType.TIMEFRAME_DERIVATION, datasetId,
                        ProcessingJobStatus.COMPLETED, "key", Instant.now(), Instant.now(), null, "flink-1", 999L, null, null, null, null)));
        when(processingJobRepository.findById(secondSourceJobId)).thenReturn(Optional.of(
                new DatasetProcessingJob(secondSourceJobId, ProcessingJobType.TIMEFRAME_DERIVATION, datasetId,
                        ProcessingJobStatus.COMPLETED, "key2", Instant.now(), Instant.now(), null, "flink-2", 500L, null, null, null, null)));
        when(snapshotInspectorClient.resolveLatest(List.of(500L, 999L))).thenReturn(Optional.empty());

        assertThatThrownBy(() -> resolver.resolve(datasetId, revisionId, instrumentId, "1m",
                Instant.parse("2024-01-02T00:00:00Z"), Instant.parse("2024-01-04T00:00:00Z")))
                .isInstanceOf(IcebergQueryFailedException.class);
    }

    @Test
    void returnsEmptyResolutionWhenNoConstituentsMatchScope() {
        when(revisionRepository.findById(revisionId)).thenReturn(Optional.of(publishedRevision()));
        when(constituentRepository.findByRevision(revisionId)).thenReturn(List.of());

        RevisionSnapshotResolver.Resolution resolution = resolver.resolve(
                datasetId, revisionId, instrumentId, "1m",
                Instant.parse("2024-01-02T00:00:00Z"), Instant.parse("2024-01-03T00:00:00Z"));

        assertThat(resolution.isEmpty()).isTrue();
        assertThat(resolution.pinnedSnapshotId()).isNull();
    }

    @Test
    void throwsNotFoundWhenRevisionBelongsToAnotherDataset() {
        ResearchDatasetRevision wrongDataset = new ResearchDatasetRevision(
                revisionId, UUID.randomUUID(), 1, 1, Instant.now(), Instant.now(),
                RevisionCompletenessStatus.COMPLETE, "hash", RevisionStatus.PUBLISHED, sourceJobId,
                Instant.now(), Instant.now());
        when(revisionRepository.findById(revisionId)).thenReturn(Optional.of(wrongDataset));

        assertThatThrownBy(() -> resolver.resolve(datasetId, revisionId, instrumentId, "1m",
                Instant.parse("2024-01-02T00:00:00Z"), Instant.parse("2024-01-03T00:00:00Z")))
                .isInstanceOf(HistoricalJobNotFoundException.class);
    }

    @Test
    void throwsInvalidRequestWhenRevisionNotYetPublished() {
        ResearchDatasetRevision pending = new ResearchDatasetRevision(
                revisionId, datasetId, 1, 1, Instant.now(), Instant.now(),
                RevisionCompletenessStatus.COMPLETE, "hash", RevisionStatus.PENDING, sourceJobId,
                Instant.now(), null);
        when(revisionRepository.findById(revisionId)).thenReturn(Optional.of(pending));

        assertThatThrownBy(() -> resolver.resolve(datasetId, revisionId, instrumentId, "1m",
                Instant.parse("2024-01-02T00:00:00Z"), Instant.parse("2024-01-03T00:00:00Z")))
                .isInstanceOf(InvalidHistoricalRequestException.class);
    }

    @Test
    void throwsIcebergQueryFailedWhenSourceJobHasNoRecordedSnapshot() {
        when(revisionRepository.findById(revisionId)).thenReturn(Optional.of(publishedRevision()));
        when(constituentRepository.findByRevision(revisionId)).thenReturn(
                List.of(constituent(LocalDate.of(2024, 1, 2))));
        when(processingJobRepository.findById(sourceJobId)).thenReturn(Optional.of(
                new DatasetProcessingJob(sourceJobId, ProcessingJobType.TIMEFRAME_DERIVATION, datasetId,
                        ProcessingJobStatus.COMPLETED, "key", Instant.now(), Instant.now(), null, "flink-1", null, null, null, null, null)));

        assertThatThrownBy(() -> resolver.resolve(datasetId, revisionId, instrumentId, "1m",
                Instant.parse("2024-01-02T00:00:00Z"), Instant.parse("2024-01-03T00:00:00Z")))
                .isInstanceOf(IcebergQueryFailedException.class);
    }

    @Test
    void throwsIcebergQueryFailedWhenSourceJobNoLongerExists() {
        when(revisionRepository.findById(revisionId)).thenReturn(Optional.of(publishedRevision()));
        when(constituentRepository.findByRevision(revisionId)).thenReturn(
                List.of(constituent(LocalDate.of(2024, 1, 2))));
        when(processingJobRepository.findById(sourceJobId)).thenReturn(Optional.empty());

        assertThatThrownBy(() -> resolver.resolve(datasetId, revisionId, instrumentId, "1m",
                Instant.parse("2024-01-02T00:00:00Z"), Instant.parse("2024-01-03T00:00:00Z")))
                .isInstanceOf(IcebergQueryFailedException.class);
    }

    @Test
    void distinctBackfillCannotReplaceAnUnconfirmedOrForeignProducer() {
        UUID producer = UUID.randomUUID();
        when(revisionRepository.findById(revisionId)).thenReturn(Optional.of(publishedRevision(producer)));
        when(constituentRepository.findByRevision(revisionId)).thenReturn(
                List.of(constituent(LocalDate.of(2024, 1, 2))));
        var from = Instant.parse("2024-01-02T00:00:00Z");
        var to = from.plusSeconds(60);
        for (var status : List.of(ProcessingJobStatus.RUNNING, ProcessingJobStatus.COMPLETED)) {
            when(processingJobRepository.findById(producer)).thenReturn(Optional.of(
                    new DatasetProcessingJob(producer, ProcessingJobType.TIMEFRAME_DERIVATION,
                            status == ProcessingJobStatus.RUNNING ? datasetId : UUID.randomUUID(),
                            status, "key", from, to, null, "flink", 81L, null, null, null, null)));
            assertThatThrownBy(() -> resolver.resolve(datasetId, revisionId, instrumentId, "1m", from, to))
                    .isInstanceOf(IcebergQueryFailedException.class);
        }
        org.mockito.Mockito.verifyNoInteractions(snapshotInspectorClient);
        when(processingJobRepository.findById(producer)).thenReturn(Optional.of(
                new DatasetProcessingJob(producer, ProcessingJobType.TIMEFRAME_DERIVATION, datasetId,
                        ProcessingJobStatus.COMPLETED, "key", from, to, null, "flink", 81L, null, null, null, null)));
        when(snapshotInspectorClient.resolveLatest(List.of(81L))).thenReturn(Optional.of(82L));
        assertThatThrownBy(() -> resolver.resolve(datasetId, revisionId, instrumentId, "1m", from, to))
                .isInstanceOf(IcebergQueryFailedException.class);
        when(snapshotInspectorClient.resolveLatest(List.of(81L))).thenReturn(Optional.of(81L));
        var actual = resolver.resolve(datasetId, revisionId, instrumentId, "1m", from, to);
        assertThat(actual.pinnedSnapshotId()).isEqualTo(81L);
        assertThat(actual.matchingConstituents().getFirst().sourceJobId()).isEqualTo(sourceJobId);
        org.mockito.Mockito.verify(processingJobRepository, org.mockito.Mockito.never()).findById(sourceJobId);
    }
}
