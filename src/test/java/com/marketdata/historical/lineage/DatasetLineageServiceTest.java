package com.marketdata.historical.lineage;

import com.marketdata.historical.controller.exception.HistoricalJobNotFoundException;
import com.marketdata.historical.dataset.ConstituentAvailabilityStatus;
import com.marketdata.historical.dataset.DatasetProcessingJob;
import com.marketdata.historical.dataset.DatasetProcessingJobRepository;
import com.marketdata.historical.dataset.ProcessingJobStatus;
import com.marketdata.historical.dataset.ProcessingJobType;
import com.marketdata.historical.dataset.ResearchDatasetConstituent;
import com.marketdata.historical.dataset.ResearchDatasetConstituentRepository;
import com.marketdata.historical.dataset.ResearchDatasetRevision;
import com.marketdata.historical.dataset.ResearchDatasetRevisionRepository;
import com.marketdata.historical.dataset.RevisionCompletenessStatus;
import com.marketdata.historical.dataset.RevisionStatus;
import com.marketdata.historical.derivation.StalePartitionReprocessingLinkRepository;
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
 * Batch 5.7: verifies {@link DatasetLineageService} builds the constituent -> source job ->
 * (optional) triggering-correction chain correctly, caches repeated job/link lookups, and
 * rejects a revision that doesn't belong to the requested dataset.
 */
class DatasetLineageServiceTest {

    private final ResearchDatasetRevisionRepository revisionRepository = mock(ResearchDatasetRevisionRepository.class);
    private final ResearchDatasetConstituentRepository constituentRepository = mock(ResearchDatasetConstituentRepository.class);
    private final DatasetProcessingJobRepository processingJobRepository = mock(DatasetProcessingJobRepository.class);
    private final StalePartitionReprocessingLinkRepository reprocessingLinkRepository =
            mock(StalePartitionReprocessingLinkRepository.class);
    private final DatasetLineageService service = new DatasetLineageService(
            revisionRepository, constituentRepository, processingJobRepository, reprocessingLinkRepository);

    private final UUID datasetId = UUID.randomUUID();
    private final UUID revisionId = UUID.randomUUID();
    private final UUID jobId = UUID.randomUUID();

    private ResearchDatasetRevision revision(UUID forDatasetId) {
        return new ResearchDatasetRevision(revisionId, forDatasetId, 1, 1,
                Instant.parse("2024-01-01T00:00:00Z"), Instant.parse("2024-01-02T00:00:00Z"),
                RevisionCompletenessStatus.COMPLETE, "hash-1", RevisionStatus.PUBLISHED, jobId,
                Instant.now(), Instant.now());
    }

    private ResearchDatasetConstituent constituent(long id, UUID sourceJobId) {
        return new ResearchDatasetConstituent(id, revisionId, 123L, UUID.randomUUID(), "1m",
                LocalDate.of(2024, 1, 1), ConstituentAvailabilityStatus.AVAILABLE, sourceJobId, null, 375);
    }

    private DatasetProcessingJob job(UUID id, String flinkJobId) {
        return new DatasetProcessingJob(id, ProcessingJobType.TIMEFRAME_DERIVATION, datasetId,
                ProcessingJobStatus.COMPLETED, "idem-" + id, Instant.now(), Instant.now(), null, flinkJobId, 999L, null, null, null, null);
    }

    @BeforeEach
    void setUp() {
        when(revisionRepository.findById(revisionId)).thenReturn(Optional.of(revision(datasetId)));
    }

    @Test
    void throwsWhenRevisionNotFound() {
        when(revisionRepository.findById(revisionId)).thenReturn(Optional.empty());

        assertThatThrownBy(() -> service.getLineage(datasetId, revisionId))
                .isInstanceOf(HistoricalJobNotFoundException.class);
    }

    @Test
    void throwsWhenRevisionBelongsToDifferentDataset() {
        when(revisionRepository.findById(revisionId)).thenReturn(Optional.of(revision(UUID.randomUUID())));

        assertThatThrownBy(() -> service.getLineage(datasetId, revisionId))
                .isInstanceOf(HistoricalJobNotFoundException.class);
    }

    @Test
    void buildsLineageWithoutCorrectionLinkWhenNonePresent() {
        when(constituentRepository.findByRevision(revisionId)).thenReturn(List.of(constituent(1L, jobId)));
        when(processingJobRepository.findById(jobId)).thenReturn(Optional.of(job(jobId, "flink-1")));
        when(reprocessingLinkRepository.findByProcessingJobId(jobId)).thenReturn(Optional.empty());

        DatasetLineageService.DatasetLineageResponse response = service.getLineage(datasetId, revisionId);

        assertThat(response.constituentCount()).isEqualTo(1);
        assertThat(response.distinctSourceJobCount()).isEqualTo(1);
        DatasetLineageService.ConstituentLineage lineage = response.constituents().get(0);
        assertThat(lineage.sourceJobId()).isEqualTo(jobId);
        assertThat(lineage.sourceJobFlinkJobId()).isEqualTo("flink-1");
        assertThat(lineage.triggeredByCorrection()).isFalse();
        assertThat(lineage.correctionClaimedGeneration()).isNull();
    }

    @Test
    void buildsLineageWithCorrectionLinkWhenPresent() {
        when(constituentRepository.findByRevision(revisionId)).thenReturn(List.of(constituent(1L, jobId)));
        when(processingJobRepository.findById(jobId)).thenReturn(Optional.of(job(jobId, "flink-1")));
        when(reprocessingLinkRepository.findByProcessingJobId(jobId)).thenReturn(Optional.of(
                new StalePartitionReprocessingLinkRepository.StalePartitionReprocessingLink(
                        jobId, 123L, LocalDate.of(2024, 1, 1), "1m", 5L)));

        DatasetLineageService.DatasetLineageResponse response = service.getLineage(datasetId, revisionId);

        DatasetLineageService.ConstituentLineage lineage = response.constituents().get(0);
        assertThat(lineage.triggeredByCorrection()).isTrue();
        assertThat(lineage.correctionClaimedGeneration()).isEqualTo(5L);
    }

    @Test
    void cachesRepeatedJobAndLinkLookupsAcrossConstituents() {
        when(constituentRepository.findByRevision(revisionId)).thenReturn(
                List.of(constituent(1L, jobId), constituent(2L, jobId), constituent(3L, jobId)));
        when(processingJobRepository.findById(jobId)).thenReturn(Optional.of(job(jobId, "flink-1")));
        when(reprocessingLinkRepository.findByProcessingJobId(jobId)).thenReturn(Optional.empty());

        DatasetLineageService.DatasetLineageResponse response = service.getLineage(datasetId, revisionId);

        assertThat(response.constituentCount()).isEqualTo(3);
        assertThat(response.distinctSourceJobCount()).isEqualTo(1);
        org.mockito.Mockito.verify(processingJobRepository, org.mockito.Mockito.times(1)).findById(jobId);
        org.mockito.Mockito.verify(reprocessingLinkRepository, org.mockito.Mockito.times(1)).findByProcessingJobId(jobId);
    }

    @Test
    void handlesMissingSourceJobGracefully() {
        when(constituentRepository.findByRevision(revisionId)).thenReturn(List.of(constituent(1L, jobId)));
        when(processingJobRepository.findById(jobId)).thenReturn(Optional.empty());

        DatasetLineageService.DatasetLineageResponse response = service.getLineage(datasetId, revisionId);

        DatasetLineageService.ConstituentLineage lineage = response.constituents().get(0);
        assertThat(lineage.sourceJobType()).isNull();
        assertThat(lineage.sourceJobStatus()).isNull();
        assertThat(lineage.triggeredByCorrection()).isFalse();
        org.mockito.Mockito.verify(reprocessingLinkRepository, org.mockito.Mockito.never()).findByProcessingJobId(org.mockito.ArgumentMatchers.any());
    }

    @Test
    void acquisitionIdentityRemainsDistinctFromTheSnapshotAndUnrelatedCorrections() {
        var source = UUID.randomUUID();
        when(constituentRepository.findByRevision(revisionId)).thenReturn(List.of(constituent(1L, source)));
        when(processingJobRepository.findById(jobId)).thenReturn(Optional.of(job(jobId, "flink-publisher")));
        when(reprocessingLinkRepository.findByProcessingJobId(jobId)).thenReturn(Optional.of(
                new StalePartitionReprocessingLinkRepository.StalePartitionReprocessingLink(
                        jobId, 124L, LocalDate.of(2024, 1, 1), "1m", 9L)));
        var lineage = service.getLineage(datasetId, revisionId);
        var item = lineage.constituents().getFirst();
        assertThat(lineage.revisionProducedByJobId()).isEqualTo(jobId);
        assertThat(item.sourceJobId()).isEqualTo(source);
        assertThat(item.sourceJobProducedSnapshotId()).isEqualTo(999L);
        assertThat(item.triggeredByCorrection()).isFalse();
        assertThat(item.correctionClaimedGeneration()).isNull();
        org.mockito.Mockito.verify(processingJobRepository, org.mockito.Mockito.never()).findById(source);
    }
}
