package com.marketdata.historical.controller;

import com.marketdata.historical.controller.dto.PageResponseDto;
import com.marketdata.historical.controller.dto.HistoricalCandleQueryResponseDto;
import com.marketdata.historical.controller.dto.HistoricalCandleResponseDto;
import com.marketdata.historical.controller.dto.ResearchDatasetConstituentResponseDto;
import com.marketdata.historical.controller.dto.ResearchDatasetResponseDto;
import com.marketdata.historical.controller.dto.ResearchDatasetRevisionCoverageResponseDto;
import com.marketdata.historical.controller.dto.ResearchDatasetRevisionResponseDto;
import com.marketdata.historical.controller.exception.HistoricalJobNotFoundException;
import com.marketdata.historical.controller.exception.InvalidHistoricalRequestException;
import com.marketdata.historical.dataset.ConstituentAvailabilityStatus;
import com.marketdata.historical.dataset.ResearchDataset;
import com.marketdata.historical.dataset.ResearchDatasetConstituent;
import com.marketdata.historical.dataset.ResearchDatasetConstituentRepository;
import com.marketdata.historical.dataset.ResearchDatasetRepository;
import com.marketdata.historical.dataset.ResearchDatasetRevision;
import com.marketdata.historical.dataset.ResearchDatasetRevisionRepository;
import com.marketdata.historical.query.HistoricalCandleQueryOutcome;
import com.marketdata.historical.query.HistoricalDatasetQueryService;
import org.springframework.http.ResponseEntity;
import org.springframework.web.bind.annotation.GetMapping;
import org.springframework.web.bind.annotation.PathVariable;
import org.springframework.web.bind.annotation.RequestMapping;
import org.springframework.web.bind.annotation.RequestParam;
import org.springframework.web.bind.annotation.RestController;

import java.time.Instant;
import java.util.List;
import java.util.Map;
import java.util.UUID;
import java.util.stream.Collectors;

/**
 * Batch 5.4 research-dataset metadata, discovery, constituent, coverage and quality REST APIs.
 * Read-only: all dataset/revision/constituent state is created exclusively by
 * {@code ResearchDatasetService}/{@code ResearchDatasetRevisionService} as part of dataset
 * derivation — this controller never mutates it. Authentication is already enforced globally
 * (see {@code WebSecurityConfig}'s {@code anyRequest().authenticated()}); no per-endpoint
 * annotation is required.
 *
 * <p>Introduces this module's first {@code page}/{@code size} pagination convention (0-based
 * page, size capped at {@value #MAX_PAGE_SIZE}), applied in-memory over the existing
 * (small-cardinality per dataset/revision) repository list methods rather than new paginated SQL
 * queries, to avoid repository-interface churn beyond the dataset-listing case.
 */
@RestController
@RequestMapping("/api/v1/historical/research-datasets")
public class ResearchDatasetController {

    private static final int DEFAULT_PAGE_SIZE = 50;
    private static final int MAX_PAGE_SIZE = 200;
    private static final int MAX_QUERY_ROWS = 10000;

    private final ResearchDatasetRepository datasetRepository;
    private final ResearchDatasetRevisionRepository revisionRepository;
    private final ResearchDatasetConstituentRepository constituentRepository;
    private final HistoricalDatasetQueryService queryService;

    public ResearchDatasetController(
            ResearchDatasetRepository datasetRepository,
            ResearchDatasetRevisionRepository revisionRepository,
            ResearchDatasetConstituentRepository constituentRepository,
            HistoricalDatasetQueryService queryService
    ) {
        this.datasetRepository = datasetRepository;
        this.revisionRepository = revisionRepository;
        this.constituentRepository = constituentRepository;
        this.queryService = queryService;
    }

    /** Discovery/metadata: paginated listing of all research dataset scopes, newest first. */
    @GetMapping
    public ResponseEntity<PageResponseDto<ResearchDatasetResponseDto>> listDatasets(
            @RequestParam(defaultValue = "0") int page,
            @RequestParam(defaultValue = "" + DEFAULT_PAGE_SIZE) int size
    ) {
        int validatedSize = validateSize(size);
        validatePage(page);
        List<ResearchDataset> items = datasetRepository.findAll(validatedSize, page * validatedSize);
        long total = datasetRepository.countAll();
        List<ResearchDatasetResponseDto> dtos = items.stream().map(ResearchDatasetResponseDto::from).toList();
        return ResponseEntity.ok(PageResponseDto.of(dtos, page, validatedSize, total));
    }

    /** Metadata: single dataset scope detail. */
    @GetMapping("/{datasetId}")
    public ResponseEntity<ResearchDatasetResponseDto> getDataset(@PathVariable UUID datasetId) {
        ResearchDataset dataset = datasetRepository.findById(datasetId)
                .orElseThrow(() -> new HistoricalJobNotFoundException("Research dataset not found: " + datasetId));
        return ResponseEntity.ok(ResearchDatasetResponseDto.from(dataset));
    }

    /** Discovery: paginated listing of all revisions for a dataset, oldest-first (publication order). */
    @GetMapping("/{datasetId}/revisions")
    public ResponseEntity<PageResponseDto<ResearchDatasetRevisionResponseDto>> listRevisions(
            @PathVariable UUID datasetId,
            @RequestParam(defaultValue = "0") int page,
            @RequestParam(defaultValue = "" + DEFAULT_PAGE_SIZE) int size
    ) {
        requireDatasetExists(datasetId);
        int validatedSize = validateSize(size);
        validatePage(page);
        List<ResearchDatasetRevision> all = revisionRepository.findAllByDataset(datasetId);
        List<ResearchDatasetRevisionResponseDto> pageItems = paginate(all, page, validatedSize)
                .stream().map(ResearchDatasetRevisionResponseDto::from).toList();
        return ResponseEntity.ok(PageResponseDto.of(pageItems, page, validatedSize, all.size()));
    }

    /** Metadata: single revision detail. */
    @GetMapping("/{datasetId}/revisions/{revisionId}")
    public ResponseEntity<ResearchDatasetRevisionResponseDto> getRevision(
            @PathVariable UUID datasetId, @PathVariable UUID revisionId) {
        ResearchDatasetRevision revision = requireRevision(datasetId, revisionId);
        return ResponseEntity.ok(ResearchDatasetRevisionResponseDto.from(revision));
    }

    /** Constituent listing: paginated (instrument, timeframe, trading-date) rows for a revision. */
    @GetMapping("/{datasetId}/revisions/{revisionId}/constituents")
    public ResponseEntity<PageResponseDto<ResearchDatasetConstituentResponseDto>> listConstituents(
            @PathVariable UUID datasetId, @PathVariable UUID revisionId,
            @RequestParam(defaultValue = "0") int page,
            @RequestParam(defaultValue = "" + DEFAULT_PAGE_SIZE) int size
    ) {
        requireRevision(datasetId, revisionId);
        int validatedSize = validateSize(size);
        validatePage(page);
        List<ResearchDatasetConstituent> all = constituentRepository.findByRevision(revisionId);
        List<ResearchDatasetConstituentResponseDto> pageItems = paginate(all, page, validatedSize)
                .stream().map(ResearchDatasetConstituentResponseDto::from).toList();
        return ResponseEntity.ok(PageResponseDto.of(pageItems, page, validatedSize, all.size()));
    }

    /** Coverage/quality: constituent-availability-status breakdown for a revision. */
    @GetMapping("/{datasetId}/revisions/{revisionId}/coverage")
    public ResponseEntity<ResearchDatasetRevisionCoverageResponseDto> getCoverage(
            @PathVariable UUID datasetId, @PathVariable UUID revisionId) {
        ResearchDatasetRevision revision = requireRevision(datasetId, revisionId);
        List<ResearchDatasetConstituent> constituents = constituentRepository.findByRevision(revisionId);
        Map<ConstituentAvailabilityStatus, Long> counts = constituents.stream()
                .collect(Collectors.groupingBy(ResearchDatasetConstituent::availabilityStatus, Collectors.counting()));
        return ResponseEntity.ok(new ResearchDatasetRevisionCoverageResponseDto(
                revisionId, revision.completenessStatus(), constituents.size(), counts));
    }

    /**
     * Quality is an alias over the same coverage breakdown — kept as a distinct, separately
     * documented endpoint per the mandate's explicit "quality API" requirement, rather than
     * silently folding it into {@code /coverage}, in case the two diverge in a future revision.
     */
    @GetMapping("/{datasetId}/revisions/{revisionId}/quality")
    public ResponseEntity<ResearchDatasetRevisionCoverageResponseDto> getQuality(
            @PathVariable UUID datasetId, @PathVariable UUID revisionId) {
        return getCoverage(datasetId, revisionId);
    }

    /**
     * Batch 5.5 bounded Iceberg query API: revision-specific, snapshot-pinned OHLCV/OI history
     * for one canonical instrument/timeframe/date-range scope. {@code instrumentId} and {@code
     * timeframe} are required; {@code from}/{@code to} are required ISO-8601 instants (exclusive
     * upper bound); {@code page}/{@code size} paginate over the already row-capped bounded result
     * (not a separate unbounded query) — the response's {@code resolvedSnapshotId} is the exact
     * Iceberg snapshot the (pre-pagination) data was read from, letting callers verify a
     * historical revision's query genuinely returned that revision's pinned data.
     */
    @GetMapping("/{datasetId}/revisions/{revisionId}/data")
    public ResponseEntity<HistoricalCandleQueryResponseDto> queryHistoricalData(
            @PathVariable UUID datasetId, @PathVariable UUID revisionId,
            @RequestParam UUID instrumentId,
            @RequestParam String timeframe,
            @RequestParam Instant from,
            @RequestParam Instant to,
            @RequestParam(defaultValue = "0") int page,
            @RequestParam(defaultValue = "" + DEFAULT_PAGE_SIZE) int size
    ) {
        int validatedSize = validateSize(size);
        validatePage(page);
        HistoricalCandleQueryOutcome outcome = queryService.query(
                datasetId, revisionId, instrumentId, timeframe, from, to, MAX_QUERY_ROWS);

        List<HistoricalCandleResponseDto> all = outcome.rows().stream()
                .map(HistoricalCandleResponseDto::from).toList();
        List<HistoricalCandleResponseDto> pageItems = paginate(all, page, validatedSize);
        PageResponseDto<HistoricalCandleResponseDto> pageResponse =
                PageResponseDto.of(pageItems, page, validatedSize, all.size());
        return ResponseEntity.ok().header("X-MBDC-Candle-Scope", "UNVERIFIED_V1")
                .body(new HistoricalCandleQueryResponseDto(
                pageResponse, outcome.resolvedSnapshotId(), outcome.truncated()));
    }

    private void requireDatasetExists(UUID datasetId) {
        datasetRepository.findById(datasetId)
                .orElseThrow(() -> new HistoricalJobNotFoundException("Research dataset not found: " + datasetId));
    }

    private ResearchDatasetRevision requireRevision(UUID datasetId, UUID revisionId) {
        requireDatasetExists(datasetId);
        ResearchDatasetRevision revision = revisionRepository.findById(revisionId)
                .orElseThrow(() -> new HistoricalJobNotFoundException("Research dataset revision not found: " + revisionId));
        if (!revision.researchDatasetId().equals(datasetId)) {
            throw new HistoricalJobNotFoundException(
                    "Research dataset revision " + revisionId + " does not belong to dataset " + datasetId);
        }
        return revision;
    }

    private static <T> List<T> paginate(List<T> all, int page, int size) {
        int from = Math.min(page * size, all.size());
        int to = Math.min(from + size, all.size());
        return all.subList(from, to);
    }

    private static int validateSize(int size) {
        if (size <= 0 || size > MAX_PAGE_SIZE) {
            throw new InvalidHistoricalRequestException(
                    "size must be between 1 and " + MAX_PAGE_SIZE + ", got " + size);
        }
        return size;
    }

    private static void validatePage(int page) {
        if (page < 0) {
            throw new InvalidHistoricalRequestException("page must be >= 0, got " + page);
        }
    }
}
