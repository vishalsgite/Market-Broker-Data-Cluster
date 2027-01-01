package com.marketdata.historical.lineage;

import com.marketdata.historical.controller.exception.HistoricalJobNotFoundException;
import com.marketdata.historical.dataset.DatasetProcessingJob;
import com.marketdata.historical.dataset.DatasetProcessingJobRepository;
import com.marketdata.historical.dataset.ResearchDatasetConstituent;
import com.marketdata.historical.dataset.ResearchDatasetConstituentRepository;
import com.marketdata.historical.dataset.ResearchDatasetRevision;
import com.marketdata.historical.dataset.ResearchDatasetRevisionRepository;
import com.marketdata.historical.derivation.StalePartitionReprocessingLinkRepository;
import org.springframework.stereotype.Service;

import java.util.List;
import java.util.HashMap;
import java.util.Optional;
import java.util.UUID;

/**
 * A constituent names the historical backfill, while the revision names the publisher.
 * The processing metadata describes the first publication of the exact contribution. Correction provenance requires
 * the affected instrument, trading date and timeframe to match the linked partition.
 */
@Service
public class DatasetLineageService {

    private final ResearchDatasetRevisionRepository revisionRepository;
    private final ResearchDatasetConstituentRepository constituentRepository;
    private final DatasetProcessingJobRepository processingJobRepository;
    private final StalePartitionReprocessingLinkRepository reprocessingLinkRepository;

    public DatasetLineageService(
            ResearchDatasetRevisionRepository revisionRepository,
            ResearchDatasetConstituentRepository constituentRepository,
            DatasetProcessingJobRepository processingJobRepository,
            StalePartitionReprocessingLinkRepository reprocessingLinkRepository
    ) {
        this.revisionRepository = revisionRepository;
        this.constituentRepository = constituentRepository;
        this.processingJobRepository = processingJobRepository;
        this.reprocessingLinkRepository = reprocessingLinkRepository;
    }

    public DatasetLineageResponse getLineage(UUID datasetId, UUID revisionId) {
        ResearchDatasetRevision revision = revisionRepository.findById(revisionId)
                .orElseThrow(() -> new HistoricalJobNotFoundException("Research dataset revision not found: " + revisionId));
        if (!revision.researchDatasetId().equals(datasetId)) {
            throw new HistoricalJobNotFoundException(
                    "Research dataset revision " + revisionId + " does not belong to dataset " + datasetId);
        }

        List<ResearchDatasetConstituent> constituents = constituentRepository.findByRevision(revisionId);
        var earlier = constituentRepository.findEarlierPublishers(revisionId);
        var jobs = new HashMap<UUID, Optional<DatasetProcessingJob>>();
        var links = new HashMap<UUID, Optional<StalePartitionReprocessingLinkRepository.StalePartitionReprocessingLink>>();
        List<ConstituentLineage> lineages = constituents.stream().map(c -> {
            if (c.sourceJobId() == null) return toLineage(c, null, null);
            UUID publisher = earlier.getOrDefault(c.id(), revision.producedByJobId());
            var producer = jobs.computeIfAbsent(publisher, processingJobRepository::findById)
                    .filter(job -> publisher.equals(job.id()) && datasetId.equals(job.researchDatasetId()));
            var link = producer.flatMap(job -> links.computeIfAbsent(job.id(), reprocessingLinkRepository::findByProcessingJobId));
            return toLineage(c, producer.orElse(null), link.filter(p ->
                    p.processingJobId().equals(publisher) && p.instrumentToken() == c.instrumentToken()
                    && p.tradingDate().equals(c.tradingDate()) && p.timeframe().equals(c.timeframe())).orElse(null));
        }).toList();

        long distinctSourceJobCount = constituents.stream().map(ResearchDatasetConstituent::sourceJobId).filter(java.util.Objects::nonNull).distinct().count();
        return new DatasetLineageResponse(
                datasetId, revisionId, revision.revisionNumber(), revision.status(),
                revision.outputContentHash(), revision.producedByJobId(),
                lineages.size(), (int) distinctSourceJobCount, lineages);
    }

    private ConstituentLineage toLineage(
            ResearchDatasetConstituent constituent,
            DatasetProcessingJob job,
            StalePartitionReprocessingLinkRepository.StalePartitionReprocessingLink correctionLink
    ) {
        return new ConstituentLineage(
                constituent.instrumentToken(),
                constituent.canonicalInstrumentId(),
                constituent.timeframe(),
                constituent.tradingDate(),
                constituent.availabilityStatus(),
                constituent.sourceJobId(),
                constituent.supersededByJobId(),
                job == null ? null : job.jobType(),
                job == null ? null : job.status(),
                job == null ? null : job.idempotencyKey(),
                job == null ? null : job.flinkJobId(),
                job == null ? null : job.producedIcebergSnapshotId(),
                correctionLink != null,
                correctionLink == null ? null : correctionLink.claimedGeneration());
    }

    /** Aggregate lineage for a single published revision. */
    public record DatasetLineageResponse(
            UUID researchDatasetId,
            UUID researchDatasetRevisionId,
            int revisionNumber,
            com.marketdata.historical.dataset.RevisionStatus revisionStatus,
            String outputContentHash,
            UUID revisionProducedByJobId,
            int constituentCount,
            int distinctSourceJobCount,
            List<ConstituentLineage> constituents
    ) {
    }

    /** The source ID identifies the acquisition job. Legacy processing fields describe the contribution publisher. */
    public record ConstituentLineage(
            long instrumentToken,
            UUID canonicalInstrumentId,
            String timeframe,
            java.time.LocalDate tradingDate,
            com.marketdata.historical.dataset.ConstituentAvailabilityStatus availabilityStatus,
            UUID sourceJobId,
            UUID supersededByJobId,
            com.marketdata.historical.dataset.ProcessingJobType sourceJobType,
            com.marketdata.historical.dataset.ProcessingJobStatus sourceJobStatus,
            String sourceJobIdempotencyKey,
            String sourceJobFlinkJobId,
            Long sourceJobProducedSnapshotId,
            boolean triggeredByCorrection,
            Long correctionClaimedGeneration
    ) {
    }
}
