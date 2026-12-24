package com.marketdata.historical.manifest;

import com.marketdata.calendar.model.MarketSegment;
import com.marketdata.candle.model.TimeFrame;
import com.marketdata.config.application.ApplicationProperties;
import com.marketdata.historical.controller.exception.HistoricalJobNotFoundException;
import com.marketdata.historical.coverage.CoverageLedgerEntry;
import com.marketdata.historical.coverage.HistoricalCoverageGapDetectionService;
import com.marketdata.historical.model.BackfillAuditRecord;
import com.marketdata.historical.model.BackfillAuditRecordFactory;
import com.marketdata.historical.model.BackfillChunkFailure;
import com.marketdata.historical.model.BackfillJobProgress;
import com.marketdata.historical.archive.HistoricalArchivePublicationTracker;
import com.marketdata.historical.derivation.IcebergSnapshotInspectorClient;
import com.marketdata.historical.repository.ArchivePublicationCounts;
import com.marketdata.historical.repository.HistoricalBackfillRepository;
import com.marketdata.instrument.canonical.CanonicalInstrumentMappingService;
import com.marketdata.instrument.canonical.MappingCoverageResult;
import com.marketdata.instrument.canonical.ProviderName;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.stereotype.Service;

import java.time.Instant;
import java.time.LocalDate;
import java.time.ZoneId;
import java.util.List;
import java.util.Locale;
import java.util.Optional;
import java.util.UUID;
import java.util.concurrent.CompletableFuture;

/**
 * Builds an MVP {@link DatasetManifest} (Capability I / Phase 3 Task 4.3) for a completed or
 * in-progress historical backfill job, by projecting the already-persisted job/chunk state —
 * never by re-deriving or fabricating data the job itself didn't produce.
 *
 * <p>Depends directly on {@link HistoricalBackfillRepository} rather than {@code
 * HistoricalDataService} so this bean can be safely injected into {@code
 * BackfillTaskCoordinator}/{@code BackfillWorker} (Batch 4.3 auto-publish hook) without creating
 * a circular Spring bean dependency ({@code HistoricalDataServiceImpl} itself depends on {@code
 * BackfillTaskCoordinator}).
 *
 * <p><b>Phase 4.3 reliability fix:</b> this is now the single owner of dataset-manifest
 * publication ({@link #publishReliably(UUID)}), used by both the automatic {@code
 * BackfillWorker} completion hook and the manual {@code POST /jobs/{jobId}/manifest/publish}
 * endpoint, so the two paths can never diverge in assembly or deduplication rules. Publication
 * intent is persisted via {@link DatasetManifestPublicationRepository} before the Kafka send is
 * attempted, and the resulting success/failure is recorded asynchronously once the broker
 * acknowledges (or fails to), so a crash or Kafka outage leaves a durable, recoverable record
 * rather than a silently lost event — see {@link DatasetManifestPublicationRecoveryScheduler}
 * for restart recovery.
 */
@Service
public class DatasetManifestService {

    private static final Logger log = LoggerFactory.getLogger(DatasetManifestService.class);
    private static final ZoneId MARKET_ZONE = ZoneId.of("Asia/Kolkata");

    private final HistoricalBackfillRepository repository;
    private final CanonicalInstrumentMappingService canonicalMappingService;
    private final ApplicationProperties properties;
    private final HistoricalCoverageGapDetectionService coverageService;
    private final KafkaDatasetManifestEventPublisher manifestEventPublisher;
    private final DatasetManifestPublicationRepository publicationRepository;
    private final HistoricalArchivePublicationTracker archivePublicationTracker;
    private final IcebergSnapshotInspectorClient icebergSnapshotInspectorClient;

    public DatasetManifestService(
            HistoricalBackfillRepository repository,
            CanonicalInstrumentMappingService canonicalMappingService,
            ApplicationProperties properties
    ) {
        this(repository, canonicalMappingService, properties, null);
    }

    /**
     * Overload accepting the Batch 4.3 coverage-ledger lookup used to populate {@link
     * DatasetManifest#missingDataSummary()}. {@code null} is accepted and simply yields an
     * {@link MissingDataEvaluationStatus#UNAVAILABLE} evaluation with an empty list, preserving
     * the pre-4.3 manifest shape's data content.
     */
    public DatasetManifestService(
            HistoricalBackfillRepository repository,
            CanonicalInstrumentMappingService canonicalMappingService,
            ApplicationProperties properties,
            HistoricalCoverageGapDetectionService coverageService
    ) {
        this(repository, canonicalMappingService, properties, coverageService, null, null);
    }

    /**
     * Full constructor additionally accepting the Phase 4.3 reliability collaborators used by
     * {@link #publishReliably(UUID)}. Both are accepted as {@code null} (used by every
     * pre-reliability-fix constructor above) and simply make {@link #publishReliably(UUID)} a
     * no-op, so {@link #buildManifest(UUID)} (used by {@code GET /jobs/{jobId}/manifest} and
     * every pre-existing test) is entirely unaffected.
     */
    public DatasetManifestService(
            HistoricalBackfillRepository repository,
            CanonicalInstrumentMappingService canonicalMappingService,
            ApplicationProperties properties,
            HistoricalCoverageGapDetectionService coverageService,
            KafkaDatasetManifestEventPublisher manifestEventPublisher,
            DatasetManifestPublicationRepository publicationRepository
    ) {
        this(repository, canonicalMappingService, properties, coverageService, manifestEventPublisher,
                publicationRepository, null);
    }

    /**
     * Full constructor additionally accepting the Task 1.6 archive-publication tracker used to
     * populate {@link DatasetManifest#archivePublicationCounts()}. {@code null} is accepted
     * (every pre-existing constructor above) and simply yields a {@code null}
     * {@code archivePublicationCounts} (tracking unavailable, never fabricated as all-zero) —
     * {@link DatasetManifestEventFactory} treats that as "no evidence of a problem" and does not
     * withhold {@code DATASET_READY} on that basis alone.
     *
     * <p>Part 1 residual remediation (item 9): explicitly marked {@code @Autowired} so Spring's
     * constructor selection is unambiguous by declaration (all four collaborators added here are
     * unconditional {@code @Service}/{@code @Component}/{@code @Repository} beans, so this
     * constructor is always satisfiable).
     */
    public DatasetManifestService(
            HistoricalBackfillRepository repository,
            CanonicalInstrumentMappingService canonicalMappingService,
            ApplicationProperties properties,
            HistoricalCoverageGapDetectionService coverageService,
            KafkaDatasetManifestEventPublisher manifestEventPublisher,
            DatasetManifestPublicationRepository publicationRepository,
            HistoricalArchivePublicationTracker archivePublicationTracker
    ) {
        this(repository, canonicalMappingService, properties, coverageService, manifestEventPublisher,
                publicationRepository, archivePublicationTracker, null);
    }

    /**
     * Full constructor additionally accepting the Part 1 residual remediation (item 3 / KI-41)
     * Iceberg archive-commit verifier used to populate {@link
     * DatasetManifest#icebergArchiveCommitStatus()}. {@code null} is accepted (every
     * pre-existing constructor above) and simply yields {@link IcebergArchiveCommitStatus#UNKNOWN}
     * -- never fabricated as {@code COMMITTED} -- which {@link DatasetManifestEventFactory}
     * treats the same as {@code NOT_COMMITTED} for {@code DATASET_READY} gating purposes.
     *
     * <p>Explicitly marked {@code @Autowired} so Spring's constructor selection is unambiguous
     * by declaration (every collaborator here is an unconditional {@code @Service}/{@code
     * @Component}/{@code @Repository} bean, so this constructor is always satisfiable).
     */
    @org.springframework.beans.factory.annotation.Autowired
    public DatasetManifestService(
            HistoricalBackfillRepository repository,
            CanonicalInstrumentMappingService canonicalMappingService,
            ApplicationProperties properties,
            HistoricalCoverageGapDetectionService coverageService,
            KafkaDatasetManifestEventPublisher manifestEventPublisher,
            DatasetManifestPublicationRepository publicationRepository,
            HistoricalArchivePublicationTracker archivePublicationTracker,
            IcebergSnapshotInspectorClient icebergSnapshotInspectorClient
    ) {
        this.repository = repository;
        this.canonicalMappingService = canonicalMappingService;
        this.properties = properties;
        this.coverageService = coverageService;
        this.manifestEventPublisher = manifestEventPublisher;
        this.publicationRepository = publicationRepository;
        this.archivePublicationTracker = archivePublicationTracker;
        this.icebergSnapshotInspectorClient = icebergSnapshotInspectorClient;
    }

    public DatasetManifest buildManifest(UUID jobId) {
        BackfillJobProgress job = repository.findJobById(jobId)
                .orElseThrow(() -> new HistoricalJobNotFoundException("Historical backfill job not found: " + jobId));
        List<BackfillChunkFailure> rejected = repository.findFailedChunks(jobId);
        BackfillAuditRecord audit = BackfillAuditRecordFactory.from(job, rejected);

        MarketSegment segment = job.derivative() ? MarketSegment.NSE_FNO : MarketSegment.NSE_EQUITY;
        // Part 1 / Task 1.3 & 1.4 (tightened post-review): use the provider actually captured
        // on the job at submission time (job.provider()), not the currently-configured provider
        // -- configuration can change after the job ran. Resolve canonical identity at BOTH ends
        // of the job's own historical time window (job.startTime() and job.endTime()), not a
        // single point and never wall-clock "now": an instrument's canonical mapping is
        // effective-dated, and a backfill job whose [startTime, endTime] genuinely spans a
        // mapping-validity transition (e.g. a contract expiry/remap mid-range) would otherwise
        // have this single manifest-level summary field silently attribute the WHOLE range to
        // whichever one endpoint happened to be resolved, misrepresenting the other part. When
        // both endpoints resolve and disagree, the manifest-level id is left unresolved (logged)
        // rather than fabricating one of the two candidates -- the per-candle persisted
        // canonical_instrument_id (resolved per-row, asOf each candle's own bucket time in
        // JdbcHistoricalBackfillRepository) remains the authoritative, unaffected source of
        // truth; only this convenience summary field is affected.
        String providerCode = job.provider();
        UUID canonicalInstrumentId = resolveManifestCanonicalInstrumentId(job, providerCode);

        DatasetCompletenessStatus status = DatasetCompletenessStatus.fromChunkCounts(
                audit.chunksSucceeded(), audit.chunksFailed(), audit.chunksPending()
        );
        MissingDataEvaluation missingData = missingDataSummary(job);
        ArchivePublicationCounts archivePublicationCounts = archivePublicationCounts(job);
        IcebergArchiveCommitStatus icebergArchiveCommitStatus = icebergArchiveCommitStatus(job, archivePublicationCounts);

        return new DatasetManifest(
                DatasetManifest.datasetIdFor(job.instrumentToken(), job.interval(), job.startTime(), job.endTime()),
                1,
                DatasetManifest.CURRENT_SCHEMA_VERSION,
                job.jobId(),
                job.instrumentToken(),
                job.tradingSymbol(),
                job.derivative(),
                segment,
                providerCode == null ? null : providerCode.toUpperCase(Locale.ROOT),
                canonicalInstrumentId,
                job.interval(),
                job.startTime(),
                job.endTime(),
                audit.chunksSucceeded(),
                audit.chunksFailed(),
                audit.chunksPending(),
                audit.candlesPersisted(),
                status,
                missingData.status(),
                missingData.gaps(),
                job.createdAt(),
                Instant.now(),
                archivePublicationCounts,
                icebergArchiveCommitStatus
        );
    }

    /**
     * Resolves the manifest-level {@code canonicalInstrumentId} summary field by checking
     * canonical identity at both {@code job.startTime()} and {@code job.endTime()}. See the
     * call-site comment in {@link #buildManifest(UUID)} for the full rationale.
     */
    private UUID resolveManifestCanonicalInstrumentId(BackfillJobProgress job, String providerCode) {
        Optional<ProviderName> providerName = resolveHistoricalProvider(providerCode);
        if (providerName.isEmpty()) {
            return null;
        }
        String tokenStr = Long.toString(job.instrumentToken());
        // R1.03 fix (Part 1 residual review): a distinct-ids-only check over the job's whole
        // [startTime, endTime) range cannot tell true continuous coverage apart from an
        // A -> unmapped -> A history -- both produce exactly one distinct id. Use the
        // continuous-coverage check instead, which additionally detects that gap as well as
        // A -> B -> A / overlapping-conflict identity transitions.
        MappingCoverageResult coverage = providerName.get() == ProviderName.DHAN
                ? canonicalMappingService.historicalCoverage(ProviderName.DHAN, job.instrumentToken(), job.startTime(), job.endTime())
                : canonicalMappingService.resolveMappingCoverage(providerName.get(), tokenStr, job.startTime(), job.endTime());

        return switch (coverage.status()) {
            case FULLY_RESOLVED -> coverage.canonicalInstrumentId();
            case NO_MAPPING -> {
                log.warn("No resolvable canonical mapping overlaps job {}'s range [{}, {}) for instrument_token={} "
                                + "-- leaving manifest-level canonical_instrument_id unresolved. Per-candle "
                                + "canonical_instrument_id values persisted during the backfill remain authoritative.",
                        job.jobId(), job.startTime(), job.endTime(), job.instrumentToken());
                yield null;
            }
            case NO_CONTINUOUS_MAPPING -> {
                log.warn("Job {}'s range [{}, {}) for instrument_token={} has at least one uncovered gap with no "
                                + "valid canonical mapping (e.g. an unmapped interval before/after/between valid "
                                + "mappings) -- leaving manifest-level canonical_instrument_id unresolved rather "
                                + "than fabricating continuity. Observed canonical id(s) during mapped sub-periods: "
                                + "{}. Per-candle canonical_instrument_id values persisted during the backfill "
                                + "remain authoritative and are unaffected by this summary-field ambiguity.",
                        job.jobId(), job.startTime(), job.endTime(), job.instrumentToken(), coverage.distinctCanonicalIds());
                yield null;
            }
            case AMBIGUOUS_MULTIPLE_IDENTITIES -> {
                log.warn("Job {} spans {} distinct canonical mapping-validity periods ({}) across its full range "
                                + "[{}, {}) for instrument_token={} -- not merely at the two endpoints -- leaving "
                                + "manifest-level canonical_instrument_id unresolved rather than fabricating a "
                                + "single value. Per-candle canonical_instrument_id values persisted during the "
                                + "backfill remain authoritative and are unaffected by this summary-field ambiguity.",
                        job.jobId(), coverage.distinctCanonicalIds().size(), coverage.distinctCanonicalIds(),
                        job.startTime(), job.endTime(), job.instrumentToken());
                yield null;
            }
        };
    }

    /**
     * Resolves {@code historicalSelection} (validated upstream to {@code kite} or {@code dhan}
     * only -- see {@code ApplicationProperties.Provider#historicalSelection()}) to its canonical
     * {@link ProviderName}, explicitly, rather than defaulting an unrecognized value to
     * {@code KITE}. A silent "anything not dhan is Kite" fallback would misattribute canonical
     * instrument identity the moment a third historical provider code is ever introduced; this
     * method instead returns empty and logs, leaving {@code canonicalInstrumentId} unresolved
     * (never fabricated) for any value it does not explicitly recognize.
     */
    private Optional<ProviderName> resolveHistoricalProvider(String providerCode) {        if (providerCode == null || providerCode.isBlank()) {
            log.warn("No historical provider configured -- leaving canonical_instrument_id unresolved");
            return Optional.empty();
        }
        return switch (providerCode.trim().toLowerCase(Locale.ROOT)) {
            case "kite" -> Optional.of(ProviderName.KITE);
            case "dhan" -> Optional.of(ProviderName.DHAN);
            default -> {
                log.warn("Unrecognized historical provider '{}' -- leaving canonical_instrument_id unresolved",
                        providerCode);
                yield Optional.empty();
            }
        };
    }

    /**
     * Reliably publishes the current manifest for {@code jobId} to Kafka, sharing identical
     * assembly and deduplication rules between the automatic ({@code BackfillWorker}) and manual
     * ({@code POST /jobs/{jobId}/manifest/publish}) call paths.
     *
     * <p><b>Logical publication identity</b> is {@code (jobId, datasetVersion, completenessStatus)}
     * — deliberately not {@code jobId} alone, because a resumed job can legitimately pass through
     * more than one terminal {@code completenessStatus} over its lifetime (e.g. {@code PARTIAL}
     * then later {@code COMPLETE} after a resume), and each distinct outcome is a genuinely new
     * logical publication worth recording. Re-publishing the *same* outcome (e.g. a retry after a
     * Kafka failure, or the manual endpoint called after auto-publish already ran) reuses the same
     * row and is recognized as a duplicate once that row reaches {@code PUBLISHED} — it is skipped,
     * not re-sent.
     *
     * <p><b>Never throws.</b> Any failure (manifest build failure, publication-repository failure)
     * is logged and reflected only in the returned {@link DatasetManifestPublicationOutcome}, so a
     * manifest-publication problem can never affect the backfill job's own persisted outcome.
     *
     * <p><b>Limitation (documented, not hidden):</b> because the Kafka send is asynchronous and this
     * method does not block on the broker ack, a crash between {@link
     * DatasetManifestPublicationRepository#recordAttempt} and the Kafka ack leaves the row in
     * {@code PENDING}; {@link DatasetManifestPublicationRecoveryScheduler} is responsible for
     * retrying it after restart. If the Kafka send itself fully succeeds but the JVM crashes before
     * the {@code markPublished} write lands, the row is retried on the next recovery pass and the
     * same (deterministic, see {@link DatasetManifestEventFactory}) events are re-sent — this is an
     * at-least-once guarantee, not exactly-once; consumers must already tolerate Kafka redelivery.
     */
    public DatasetManifestPublicationOutcome publishReliably(UUID jobId) {
        if (manifestEventPublisher == null || publicationRepository == null) {
            log.debug("Dataset manifest publication skipped for job {}: reliability collaborators not configured; "
                    + "no durable publication tracking is available in this deployment.", jobId);
            return DatasetManifestPublicationOutcome.NOT_CONFIGURED;
        }
        try {
            DatasetManifest manifest = buildManifest(jobId);
            return publishReliably(manifest);
        } catch (RuntimeException e) {
            log.warn("Dataset manifest publication attempt failed unexpectedly for job {}: {}", jobId, e.getMessage(), e);
            return DatasetManifestPublicationOutcome.ERROR;
        }
    }

    private DatasetManifestPublicationOutcome publishReliably(DatasetManifest manifest) {
        UUID jobId = manifest.jobId();
        int datasetVersion = manifest.datasetVersion();
        DatasetCompletenessStatus completenessStatus = manifest.completenessStatus();

        Optional<DatasetManifestPublicationRecord> existing =
                publicationRepository.find(jobId, datasetVersion, completenessStatus);
        if (existing.isPresent() && existing.get().status() == DatasetManifestPublicationStatus.PUBLISHED) {
            log.info("Skipping duplicate dataset manifest publication for job {} (datasetVersion={}, "
                            + "completenessStatus={}): already published (attempt {}).",
                    jobId, datasetVersion, completenessStatus, existing.get().attemptCount());
            return DatasetManifestPublicationOutcome.ALREADY_PUBLISHED;
        }

        publicationRepository.recordAttempt(jobId, datasetVersion, completenessStatus, manifest.datasetId());
        List<CompletableFuture<Void>> futures = manifestEventPublisher.publish(manifest);
        CompletableFuture.allOf(futures.toArray(new CompletableFuture[0])).whenComplete((ignored, ex) -> {
            try {
                if (ex == null) {
                    publicationRepository.markPublished(jobId, datasetVersion, completenessStatus);
                    log.info("Dataset manifest publication confirmed for job {} (datasetVersion={}, completenessStatus={})",
                            jobId, datasetVersion, completenessStatus);
                } else {
                    publicationRepository.markFailed(jobId, datasetVersion, completenessStatus, ex.getMessage());
                    log.error("Dataset manifest publication failed for job {} (datasetVersion={}, completenessStatus={}); "
                                    + "left PENDING retry for the recovery scheduler.",
                            jobId, datasetVersion, completenessStatus, ex);
                }
            } catch (RuntimeException recordingFailure) {
                // The publication-state write itself failed (e.g. DB unavailable at exactly the
                // wrong moment). Never allowed to propagate: the Kafka send's own outcome above
                // is unaffected, and the row remains eligible for the next recovery sweep either
                // way (it is still PENDING from recordAttempt, or stale from a prior attempt).
                log.error("Failed to record dataset manifest publication outcome for job {} (datasetVersion={}, "
                                + "completenessStatus={}); the recovery scheduler will re-evaluate this row.",
                        jobId, datasetVersion, completenessStatus, recordingFailure);
            }
        });
        return DatasetManifestPublicationOutcome.PUBLISH_ATTEMPTED;
    }

    /**
     * Rebuilds and re-attempts publication for a job whose prior publication attempt is still
     * {@code PENDING} or {@code FAILED}. Used only by {@link DatasetManifestPublicationRecoveryScheduler}.
     * The manifest is rebuilt fresh from current job/coverage state rather than replaying a stored
     * snapshot, consistent with this service's "never fabricate, always project current truth"
     * contract — the job's own persisted outcome does not change after it reaches a terminal
     * state, so the rebuilt manifest's {@code completenessStatus} will match the original row's key.
     */
    DatasetManifestPublicationOutcome retryPublication(UUID jobId) {
        return publishReliably(jobId);
    }

    /**
     * Looks up actual reconciled coverage gaps (Batch 4.2 ledger) for this job's instrument,
     * timeframe and date range, and reports whether that lookup was actually possible. Never
     * fabricates data and never throws: an unavailable coverage service or lookup failure yields
     * {@link MissingDataEvaluationStatus#UNAVAILABLE} with an empty list — which callers must not
     * interpret as "no gaps found" (see {@link MissingDataEvaluationStatus}).
     */
    private MissingDataEvaluation missingDataSummary(BackfillJobProgress job) {
        if (coverageService == null) {
            return new MissingDataEvaluation(MissingDataEvaluationStatus.UNAVAILABLE, List.of());
        }
        try {
            TimeFrame timeframe = TimeFrame.fromCode(job.interval().getTimeFrameCode());
            LocalDate from = job.startTime().atZone(MARKET_ZONE).toLocalDate();
            LocalDate to = job.endTime().atZone(MARKET_ZONE).toLocalDate();
            List<CoverageLedgerEntry> gaps = coverageService.findGaps(job.instrumentToken(), timeframe, from, to);
            List<DatasetManifestGap> manifestGaps = gaps.stream()
                    .map(gap -> new DatasetManifestGap(
                            gap.tradingDate(), gap.status(), gap.candleCount(), gap.expectedCandleCount()
                    ))
                    .toList();
            return new MissingDataEvaluation(MissingDataEvaluationStatus.EVALUATED, manifestGaps);
        } catch (RuntimeException e) {
            log.warn("Coverage gap lookup failed while building manifest for job {}: missing-data status marked "
                            + "UNAVAILABLE rather than assumed clean: {}", job.jobId(), e.getMessage(), e);
            return new MissingDataEvaluation(MissingDataEvaluationStatus.UNAVAILABLE, List.of());
        }
    }

    private record MissingDataEvaluation(MissingDataEvaluationStatus status, List<DatasetManifestGap> gaps) {
    }

    /**
     * Looks up this job's current archive-topic (Kafka) publication counters (Task 1.6), never
     * fabricating a result: returns {@code null} when the tracker collaborator is not wired in
     * this deployment or the lookup itself fails, which {@link DatasetManifestEventFactory}
     * treats as "no evidence of a problem" rather than as a positive all-zero result.
     */
    private ArchivePublicationCounts archivePublicationCounts(BackfillJobProgress job) {
        if (archivePublicationTracker == null) {
            return null;
        }
        return archivePublicationTracker.findCounts(job.jobId()).orElse(null);
    }

    /**
     * Part 1 residual remediation (item 3 / KI-41), extended by Batch 3 / R1.01+R1.02: verifies
     * whether this job's candles have actually been committed to the data-lake Iceberg table,
     * via a bounded subprocess invocation (see {@link IcebergSnapshotInspectorClient}), and that
     * the <em>complete</em> set of distinct expected observations has landed -- not merely that
     * at least one row exists. Never fabricates {@code COMMITTED}: an unwired collaborator, a
     * failed/unavailable verification, or an Iceberg row count that cannot be confirmed to cover
     * every distinct Kafka-confirmed observation all yield a non-{@code COMMITTED} result, which
     * {@link DatasetManifestEventFactory} treats as "not yet safe to declare DATASET_READY".
     *
     * <p><b>Scope boundary (R1.14/R1.02):</b> {@code counts.confirmed()} proves Kafka archive-topic
     * publication only, not Iceberg persistence -- it is used here purely as the best available
     * count of distinct observations this job is expected to have archived, against which the
     * genuinely-committed Iceberg row count is reconciled. A duplicate committed Iceberg row (from
     * a retried archival publish that also replayed into the table) cannot compensate for a
     * different, still-missing observation, because {@code countJobCommittedRows} counts distinct
     * {@code record_id} values, not raw rows.</p>
     */
    private IcebergArchiveCommitStatus icebergArchiveCommitStatus(BackfillJobProgress job, ArchivePublicationCounts counts) {
        if (icebergSnapshotInspectorClient == null) {
            return IcebergArchiveCommitStatus.UNKNOWN;
        }
        Optional<Long> committedRowCount = icebergSnapshotInspectorClient.countJobCommittedRows(job.jobId().toString());
        if (committedRowCount.isEmpty()) {
            return IcebergArchiveCommitStatus.UNKNOWN;
        }
        long committed = committedRowCount.get();
        if (committed == 0) {
            return IcebergArchiveCommitStatus.NOT_COMMITTED;
        }
        if (counts != null && counts.confirmed() > 0 && committed < counts.confirmed()) {
            log.warn("Job {} has {} Kafka-confirmed archive publication(s) but only {} distinct row(s) "
                            + "actually committed to Iceberg; archival coverage is incomplete, not merely unverified.",
                    job.jobId(), counts.confirmed(), committed);
            return IcebergArchiveCommitStatus.NOT_COMMITTED;
        }
        return IcebergArchiveCommitStatus.COMMITTED;
    }

    /**
     * Part 1 residual remediation (item 2): re-evaluates a {@code PUBLISHED}/{@code COMPLETE}
     * logical publication whose {@code DATASET_READY} event was previously withheld, and
     * publishes it if the manifest is now actually ready (see {@link
     * DatasetManifestEventFactory}). Used only by {@link DatasetManifestPublicationRecoveryScheduler
     * #reconcileDatasetReadiness()}.
     *
     * <p>Deliberately republishes the full event set returned by {@link
     * DatasetManifestEventFactory#eventsFor} (i.e. {@code JOB_COMPLETED} alongside {@code
     * DATASET_READY}) rather than inventing a DATASET_READY-only send path: {@code
     * DatasetManifestEventFactory} derives a deterministic {@code eventId} from {@code
     * (datasetId, datasetVersion, eventType)}, so a redundant {@code JOB_COMPLETED} resend is a
     * safe, consumer-deduplicable no-op, consistent with this system's at-least-once delivery
     * convention.
     */
    DatasetManifestPublicationOutcome reconcileDatasetReadiness(UUID jobId) {
        if (manifestEventPublisher == null || publicationRepository == null) {
            return DatasetManifestPublicationOutcome.NOT_CONFIGURED;
        }
        try {
            DatasetManifest manifest = buildManifest(jobId);
            return reconcileDatasetReadiness(manifest);
        } catch (RuntimeException e) {
            log.warn("Dataset readiness reconciliation failed unexpectedly for job {}: {}", jobId, e.getMessage(), e);
            return DatasetManifestPublicationOutcome.ERROR;
        }
    }

    private DatasetManifestPublicationOutcome reconcileDatasetReadiness(DatasetManifest manifest) {
        UUID jobId = manifest.jobId();
        int datasetVersion = manifest.datasetVersion();
        DatasetCompletenessStatus completenessStatus = manifest.completenessStatus();

        boolean nowReady = DatasetManifestEventFactory.eventsFor(manifest).stream()
                .anyMatch(event -> event.eventType() == DatasetManifestEventType.DATASET_READY);
        if (!nowReady) {
            return DatasetManifestPublicationOutcome.NOT_YET_READY;
        }

        List<CompletableFuture<Void>> futures = manifestEventPublisher.publish(manifest);
        CompletableFuture.allOf(futures.toArray(new CompletableFuture[0])).whenComplete((ignored, ex) -> {
            try {
                if (ex == null) {
                    publicationRepository.markDatasetReadyPublished(jobId, datasetVersion, completenessStatus);
                    log.info("Dataset readiness reconciliation: DATASET_READY confirmed published for job {} "
                                    + "(datasetVersion={})", jobId, datasetVersion);
                } else {
                    log.error("Dataset readiness reconciliation: DATASET_READY publish failed for job {}; "
                                    + "will re-evaluate on the next sweep.", jobId, ex);
                }
            } catch (RuntimeException recordingFailure) {
                log.error("Dataset readiness reconciliation: failed to record DATASET_READY publication for "
                                + "job {}: {}", jobId, recordingFailure.getMessage(), recordingFailure);
            }
        });
        return DatasetManifestPublicationOutcome.READY_PUBLISH_ATTEMPTED;
    }
}
