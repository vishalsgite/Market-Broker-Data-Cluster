package com.marketdata.historical.query;

import com.marketdata.historical.controller.exception.HistoricalJobNotFoundException;
import com.marketdata.historical.controller.exception.InvalidHistoricalRequestException;
import com.marketdata.historical.dataset.DatasetProcessingJob;
import com.marketdata.historical.dataset.ProcessingJobStatus;
import com.marketdata.historical.dataset.DatasetProcessingJobRepository;
import com.marketdata.historical.dataset.ResearchDatasetConstituent;
import com.marketdata.historical.dataset.ResearchDatasetConstituentRepository;
import com.marketdata.historical.dataset.ResearchDatasetRevision;
import com.marketdata.historical.dataset.ResearchDatasetRevisionRepository;
import com.marketdata.historical.dataset.RevisionStatus;
import com.marketdata.historical.derivation.IcebergSnapshotInspectorClient;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.stereotype.Component;

import java.time.LocalDate;
import java.time.ZoneOffset;
import java.time.Instant;
import java.util.List;
import java.util.UUID;

/**
 * Shared "resolve a revision's matching constituents and their pinned Iceberg snapshot id"
 * logic, extracted out of {@link HistoricalDatasetQueryService} (originally Batch 5.5-only) so
 * that Batch 5.6's revision-specific Parquet export can reuse the exact same scope-resolution
 * and snapshot-pinning correctness guarantees rather than duplicating them — a MERGE decision
 * per the platform's "no blind duplication" rule, since both features need the identical
 * "never silently substitute the table's current HEAD for a published revision's data"
 * invariant.
 */
@Component
public class RevisionSnapshotResolver {

    private static final Logger log = LoggerFactory.getLogger(RevisionSnapshotResolver.class);

    private final ResearchDatasetRevisionRepository revisionRepository;
    private final ResearchDatasetConstituentRepository constituentRepository;
    private final DatasetProcessingJobRepository processingJobRepository;
    private final IcebergSnapshotInspectorClient snapshotInspectorClient;

    public RevisionSnapshotResolver(
            ResearchDatasetRevisionRepository revisionRepository,
            ResearchDatasetConstituentRepository constituentRepository,
            DatasetProcessingJobRepository processingJobRepository,
            IcebergSnapshotInspectorClient snapshotInspectorClient
    ) {
        this.revisionRepository = revisionRepository;
        this.constituentRepository = constituentRepository;
        this.processingJobRepository = processingJobRepository;
        this.snapshotInspectorClient = snapshotInspectorClient;
    }

    /**
     * Validates that {@code revisionId} belongs to {@code datasetId} and is published, resolves
     * the constituents matching the requested instrument/timeframe/date-range scope, and
     * resolves the pinned snapshot id (or {@code null}/empty if nothing matches the scope).
     *
     * @throws HistoricalJobNotFoundException if the revision doesn't exist or belongs to a
     *         different dataset
     * @throws InvalidHistoricalRequestException if the revision is not yet published
     * @throws IcebergQueryFailedException if the revision's processing job lacks a
     *         recorded snapshot id (a genuine data-integrity failure, never silently masked)
     */
    public Resolution resolve(
            UUID datasetId, UUID revisionId, UUID canonicalInstrumentId, String timeframe,
            Instant from, Instant to
    ) {
        ResearchDatasetRevision revision = revisionRepository.findById(revisionId)
                .orElseThrow(() -> new HistoricalJobNotFoundException("Research dataset revision not found: " + revisionId));
        if (!revision.researchDatasetId().equals(datasetId)) {
            throw new HistoricalJobNotFoundException(
                    "Research dataset revision " + revisionId + " does not belong to dataset " + datasetId);
        }
        if (revision.status() == RevisionStatus.PENDING) {
            throw new InvalidHistoricalRequestException(
                    "Revision " + revisionId + " is not yet published; cannot query an in-progress revision.");
        }

        LocalDate fromDate = from.atZone(ZoneOffset.UTC).toLocalDate();
        LocalDate toDate = to.atZone(ZoneOffset.UTC).toLocalDate();
        List<ResearchDatasetConstituent> matchingConstituents = constituentRepository.findByRevision(revisionId).stream()
                .filter(c -> c.canonicalInstrumentId().equals(canonicalInstrumentId))
                .filter(c -> c.timeframe().equals(timeframe))
                .filter(c -> !c.tradingDate().isBefore(fromDate) && !c.tradingDate().isAfter(toDate))
                .toList();

        if (matchingConstituents.isEmpty()) {
            log.info("RevisionSnapshotResolver: no constituent rows for revision={} instrument={} "
                            + "timeframe={} range=[{},{})", revisionId, canonicalInstrumentId, timeframe, fromDate, toDate);
            return new Resolution(List.of(), null);
        }

        Long pinnedSnapshotId = resolvePinnedSnapshotId(revision, matchingConstituents);
        return new Resolution(matchingConstituents, pinnedSnapshotId);
    }

    /**
     * V22 source_job_id names a historical backfill. V21 produced_by_job_id is the
     * processing job that published this revision. A backfill can contribute to
     * many revisions and its UUID conveys no authority to choose a table snapshot.
     * Require the inspector to confirm the exact pin even for a single candidate.
     */
    private long resolvePinnedSnapshotId(ResearchDatasetRevision revision,
                                         List<ResearchDatasetConstituent> members) {
        var earlier = constituentRepository.findEarlierPublishers(revision.id());
        var publishers = new java.util.HashSet<UUID>();
        var candidates = new java.util.TreeSet<Long>();
        for (var member : members) {
            if (member.sourceJobId() == null || !revision.id().equals(member.researchDatasetRevisionId())) {
                throw new IcebergQueryFailedException("Missing acquisition provenance for constituent " + member.id());
            }
            UUID producer = earlier.getOrDefault(member.id(), revision.producedByJobId());
            if (publishers.add(producer)) candidates.add(requireSnapshot(revision, producer));
        }
        // Only the inspector can order multiple candidates by Iceberg sequence number.
        return snapshotInspectorClient.resolveLatest(List.copyOf(candidates))
                .filter(candidates::contains)
                .orElseThrow(() -> new IcebergQueryFailedException(
                        "Revision " + revision.id() + " requires Iceberg snapshots " + candidates
                                + " but the snapshot inspector could not confirm a constituent pin."));
    }

    private long requireSnapshot(ResearchDatasetRevision revision, UUID producer) {
        DatasetProcessingJob job = processingJobRepository.findById(producer)
                .orElseThrow(() -> new IcebergQueryFailedException(
                        "Missing processing job " + producer + " for revision " + revision.id()));
        Long pin = job.producedIcebergSnapshotId();
        if (!producer.equals(job.id()) || !revision.researchDatasetId().equals(job.researchDatasetId())
                || job.status() != ProcessingJobStatus.COMPLETED || pin == null || pin <= 0) {
            throw new IcebergQueryFailedException(
                    "Unqualified processing job " + producer + " for revision " + revision.id());
        }
        return pin;
    }

    /** @param matchingConstituents empty if nothing in the revision matches the requested scope */
    public record Resolution(List<ResearchDatasetConstituent> matchingConstituents, Long pinnedSnapshotId) {
        public boolean isEmpty() {
            return matchingConstituents.isEmpty();
        }
    }
}
