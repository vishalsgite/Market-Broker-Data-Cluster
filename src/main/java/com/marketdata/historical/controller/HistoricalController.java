package com.marketdata.historical.controller;

import com.marketdata.candle.model.CandleBar;
import com.marketdata.candle.model.TimeFrame;
import com.marketdata.candle.repository.CandleRepository;
import com.marketdata.historical.controller.dto.BackfillJobStatusResponseDto;
import com.marketdata.historical.controller.dto.DiscoverBackfillRequestDto;
import com.marketdata.historical.controller.dto.TriggerBackfillRequestDto;
import com.marketdata.historical.controller.exception.HistoricalJobNotFoundException;
import com.marketdata.historical.model.BackfillAuditRecord;
import com.marketdata.historical.model.BackfillJobProgress;
import com.marketdata.historical.model.BackfillChunkFailure;
import com.marketdata.historical.model.HistoricalCoverage;
import com.marketdata.historical.repository.HistoricalBackfillRepository;
import com.marketdata.historical.service.HistoricalDataService;
import com.marketdata.historical.backfill.MultiInstrumentBackfillEngine;
import com.marketdata.historical.manifest.DatasetManifest;
import com.marketdata.historical.manifest.DatasetManifestService;
import jakarta.validation.Valid;
import org.springframework.http.ResponseEntity;
import org.springframework.web.bind.annotation.*;

import java.time.Instant;
import java.util.List;
import java.util.UUID;

@RestController
@RequestMapping("/api/v1/historical")
public class HistoricalController {

    private final HistoricalDataService historicalDataService;
    private final CandleRepository candleRepository;
    private final MultiInstrumentBackfillEngine backfillEngine;
    private final HistoricalBackfillRepository historicalRepository;
    private final DatasetManifestService datasetManifestService;

    public HistoricalController(
            HistoricalDataService historicalDataService,
            CandleRepository candleRepository,
            MultiInstrumentBackfillEngine backfillEngine,
            HistoricalBackfillRepository historicalRepository,
            DatasetManifestService datasetManifestService
    ) {
        this.historicalDataService = historicalDataService;
        this.candleRepository = candleRepository;
        this.backfillEngine = backfillEngine;
        this.historicalRepository = historicalRepository;
        this.datasetManifestService = datasetManifestService;
    }

    @PostMapping("/backfill/discover")
    public ResponseEntity<List<UUID>> triggerDiscoveredBackfill(
            @RequestBody @Valid DiscoverBackfillRequestDto request
    ) {
        return ResponseEntity.accepted().body(backfillEngine.submit(request));
    }

    @PostMapping("/backfill")
    public ResponseEntity<UUID> triggerBackfill(@RequestBody @Valid TriggerBackfillRequestDto request) {
        UUID jobId = historicalDataService.submitBackfillJob(
                request.instrumentToken(),
                request.tradingSymbol(),
                request.fromTimestamp(),
                request.toTimestamp(),
                request.timeFrame(),
                request.isDerivative()
        );
        return ResponseEntity.accepted().body(jobId);
    }

    @GetMapping("/jobs/{jobId}")
    public ResponseEntity<BackfillJobStatusResponseDto> getJobStatus(@PathVariable UUID jobId) {
        BackfillJobProgress progress = historicalDataService.getJobStatus(jobId)
                .orElseThrow(() -> new HistoricalJobNotFoundException("Historical backfill job not found: " + jobId));

        return ResponseEntity.ok(new BackfillJobStatusResponseDto(
                progress.jobId(),
                progress.instrumentToken(),
                progress.tradingSymbol(),
                progress.interval().name(),
                progress.startTime(),
                progress.endTime(),
                progress.totalChunks(),
                progress.completedChunks(),
                progress.totalCandlesPersisted(),
                progress.getPercentageComplete(),
                progress.state(),
                progress.errorMessage(),
                progress.updatedAt()
        ));
    }

    @PostMapping("/jobs/{jobId}/resume")
    public ResponseEntity<Void> resumeJob(@PathVariable UUID jobId) {
        if (!historicalDataService.resumeBackfillJob(jobId)) {
            return ResponseEntity.status(409).build();
        }
        return ResponseEntity.accepted().build();
    }

    @PostMapping("/jobs/{jobId}/cancel")
    public ResponseEntity<Void> cancelJob(@PathVariable UUID jobId) {
        if (!historicalDataService.cancelBackfillJob(jobId)) {
            return ResponseEntity.status(409).build();
        }
        return ResponseEntity.accepted().build();
    }

    @GetMapping("/jobs/{jobId}/reconciliation")
    public ResponseEntity<BackfillAuditRecord> getReconciliation(@PathVariable UUID jobId) {
        return ResponseEntity.ok(historicalDataService.getReconciliation(jobId));
    }

    @GetMapping("/jobs/{jobId}/failures")
    public ResponseEntity<List<BackfillChunkFailure>> getFailedChunks(@PathVariable UUID jobId) {
        historicalDataService.getJobStatus(jobId)
                .orElseThrow(() -> new HistoricalJobNotFoundException("Historical backfill job not found: " + jobId));
        return ResponseEntity.ok(historicalRepository.findFailedChunks(jobId));
    }

    @GetMapping("/jobs/{jobId}/manifest")
    public ResponseEntity<DatasetManifest> getManifest(@PathVariable UUID jobId) {
        return ResponseEntity.ok(datasetManifestService.buildManifest(jobId));
    }

    @PostMapping("/jobs/{jobId}/manifest/publish")
    public ResponseEntity<DatasetManifest> publishManifest(@PathVariable UUID jobId) {
        DatasetManifest manifest = datasetManifestService.buildManifest(jobId);
        datasetManifestService.publishReliably(jobId);
        return ResponseEntity.accepted().body(manifest);
    }

    @GetMapping("/coverage/{instrumentToken}")
    public ResponseEntity<HistoricalCoverage> getCoverage(
            @PathVariable long instrumentToken,
            @RequestParam Instant from,
            @RequestParam Instant to,
            @RequestParam(defaultValue = "ONE_MINUTE") TimeFrame timeFrame
    ) {
        return ResponseEntity.ok(historicalRepository.findCoverage(instrumentToken, from, to, timeFrame));
    }

    @GetMapping("/candles/{instrumentToken}")
    public ResponseEntity<List<CandleBar>> queryPersistedCandles(
            @PathVariable long instrumentToken,
            @RequestParam Instant from,
            @RequestParam Instant to,
            @RequestParam(defaultValue = "ONE_MINUTE") TimeFrame timeFrame
    ) {
        List<CandleBar> candles = candleRepository.findHistoricalRange(instrumentToken, from, to, timeFrame);
        return ResponseEntity.ok().header("X-MBDC-Candle-Scope", "UNVERIFIED_V1").body(candles);
    }
}