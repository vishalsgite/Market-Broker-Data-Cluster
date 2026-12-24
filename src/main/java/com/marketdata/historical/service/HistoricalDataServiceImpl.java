package com.marketdata.historical.service;

import com.marketdata.candle.model.CandleBar;
import com.marketdata.candle.model.TimeFrame;
import com.marketdata.historical.backfill.BackfillTaskCoordinator;
import com.marketdata.historical.client.HistoricalMarketDataProvider;
import com.marketdata.historical.model.BackfillAuditRecord;
import com.marketdata.historical.model.BackfillAuditRecordFactory;
import com.marketdata.historical.model.BackfillChunkFailure;
import com.marketdata.historical.model.BackfillJobProgress;
import com.marketdata.historical.model.HistoricalCandleRecord;
import com.marketdata.historical.model.HistoricalInterval;
import com.marketdata.historical.repository.HistoricalBackfillRepository;
import com.marketdata.config.application.ApplicationProperties;
import com.marketdata.instrument.repository.InstrumentRepository;
import com.marketdata.instrument.canonical.CanonicalInstrumentMappingService;
import com.marketdata.instrument.canonical.CanonicalInstrumentRepository;
import com.marketdata.instrument.canonical.CanonicalInstrument;
import com.marketdata.instrument.canonical.InstrumentClass;
import com.marketdata.instrument.canonical.LiveMarketDataProvider;
import org.springframework.beans.factory.annotation.Autowired;
import com.marketdata.historical.controller.exception.HistoricalJobNotFoundException;
import com.marketdata.historical.controller.exception.HistoricalFeatureUnavailableException;
import com.marketdata.historical.controller.exception.InvalidHistoricalRequestException;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.stereotype.Service;

import java.time.Instant;
import java.util.ArrayList;
import java.util.List;
import java.util.Optional;
import java.util.UUID;

@Service
public class HistoricalDataServiceImpl implements HistoricalDataService {

    private static final Logger log = LoggerFactory.getLogger(HistoricalDataServiceImpl.class);

    private final BackfillTaskCoordinator coordinator;
    private final HistoricalMarketDataProvider historicalClient;
    private final HistoricalBackfillRepository repository;
    private CanonicalInstrumentMappingService mappings;
    private CanonicalInstrumentRepository contracts;
    private LiveMarketDataProvider live;

    @Autowired
    void identity(CanonicalInstrumentMappingService mappings, CanonicalInstrumentRepository contracts,
                  LiveMarketDataProvider live) {
        this.mappings = mappings;
        this.contracts = contracts;
        this.live = live;
    }

    private CanonicalInstrument requireContract(long token, Instant from, Instant to) {
        if (mappings == null || from == null || to == null || !from.isBefore(to)) {
            throw new InvalidHistoricalRequestException("Historical mapping evidence unavailable");
        }
        return mappings.historicalCoverage(historicalClient.providerName(), token, from, to)
                .resolvedCanonicalInstrumentId().flatMap(contracts::findById)
                .orElseThrow(() -> new InvalidHistoricalRequestException("No single qualified contract for requested interval"));
    }
    private final ApplicationProperties properties;

    public HistoricalDataServiceImpl(
            BackfillTaskCoordinator coordinator,
            HistoricalMarketDataProvider historicalClient,
            HistoricalBackfillRepository repository,
            InstrumentRepository instrumentRepository,
            ApplicationProperties properties
    ) {
        this.coordinator = coordinator;
        this.historicalClient = historicalClient;
        this.repository = repository;
        this.properties = properties;
    }

    @Override
    public UUID submitBackfillJob(
            long instrumentToken,
            String symbol,
            Instant from,
            Instant to,
            TimeFrame timeFrame,
            boolean isDerivative
    ) {
        if (!properties.historical().enabled() || !historicalClient.isEntitlementActive()) {
            throw new HistoricalFeatureUnavailableException("Historical backfill is disabled or the selected provider is not ready");
        }
        var knownInstrument = requireContract(instrumentToken, from, to);
        if (!knownInstrument.tradingSymbol().equalsIgnoreCase(symbol)) {
            throw new InvalidHistoricalRequestException("Trading symbol differs from qualified historical contract");
        }
        boolean derivative = knownInstrument.instrumentClass() == InstrumentClass.OPTION
                || knownInstrument.instrumentClass() == InstrumentClass.FUTURE;
        HistoricalInterval interval = HistoricalInterval.resolve(timeFrame, properties.historical().defaultInterval());
        return coordinator.submitJob(instrumentToken, symbol, from, to, interval, derivative);
    }

    @Override
    public Optional<BackfillJobProgress> getJobStatus(UUID jobId) {
        return repository.findJobById(jobId);
    }

    @Override
    public boolean resumeBackfillJob(UUID jobId) {
        if (repository.findJobById(jobId).isEmpty()) {
            throw new HistoricalJobNotFoundException("Historical backfill job not found: " + jobId);
        }
        if (!properties.historical().enabled() || !historicalClient.isEntitlementActive()) {
            throw new HistoricalFeatureUnavailableException("Historical backfill is disabled or the selected provider is not ready");
        }
        return coordinator.resumeJob(jobId);
    }

    @Override
    public boolean cancelBackfillJob(UUID jobId) {
        if (repository.findJobById(jobId).isEmpty()) {
            throw new HistoricalJobNotFoundException("Historical backfill job not found: " + jobId);
        }
        return coordinator.cancelJob(jobId);
    }

    @Override
    public BackfillAuditRecord getReconciliation(UUID jobId) {
        BackfillJobProgress job = repository.findJobById(jobId)
                .orElseThrow(() -> new HistoricalJobNotFoundException("Historical backfill job not found: " + jobId));
        List<BackfillChunkFailure> rejected = repository.findFailedChunks(jobId);
        return BackfillAuditRecordFactory.from(job, rejected);
    }

    @Override
    public List<CandleBar> fetchMissingGapSynchronously(
            long instrumentToken,
            Instant from,
            Instant to,
            boolean isDerivative
    ) {
        log.info("SYNCHRONOUS GAP RECOVERY: Fetching missing interval for token: {} [{} to {}]", instrumentToken, from, to);
        var contract = requireContract(instrumentToken, from, to);
        var provider = historicalClient.providerName();
        // CandleBar has no provider dimension. This path feeds a live-provider-only consumer.
        if (provider != live.current() || isDerivative != (contract.instrumentClass() == InstrumentClass.OPTION
                || contract.instrumentClass() == InstrumentClass.FUTURE)) {
            throw new InvalidHistoricalRequestException("Gap source or product incompatible with live projection");
        }
        List<HistoricalCandleRecord> rawCandles = historicalClient.fetchCandles(
                instrumentToken,
                from,
                to,
                HistoricalInterval.MINUTE,
                false,
                isDerivative
        );

        if (rawCandles.isEmpty()) {
            return List.of();
        }

        Instant received = Instant.now();
        Instant previous = null;
        for (var bar : rawCandles) {
            if (bar.bucketEndTime().isAfter(received) || !provider.name().equals(bar.sourceProvider()) || bar.instrumentToken() != instrumentToken
                    || bar.interval() != HistoricalInterval.MINUTE || bar.bucketStartTime().isBefore(from)
                    || bar.bucketEndTime().isAfter(to) || (previous != null && previous.isAfter(bar.bucketStartTime()))) {
                throw new InvalidHistoricalRequestException("Inconsistent synchronous gap response");
            }
            previous = bar.bucketEndTime();
        }
        if (!contract.canonicalInstrumentId().equals(requireContract(instrumentToken,from,to).canonicalInstrumentId())) {
            throw new InvalidHistoricalRequestException("Gap identity changed during acquisition");
        }
        String request = provider + "|" + instrumentToken + "|" + from + "|" + to;
        UUID job = UUID.nameUUIDFromBytes(("gap-job|" + request).getBytes(java.nio.charset.StandardCharsets.UTF_8));
        UUID chunk = UUID.nameUUIDFromBytes(("gap-chunk|" + request).getBytes(java.nio.charset.StandardCharsets.UTF_8));
        repository.batchUpsertHistoricalCandlesWithArchiveIntent(rawCandles, job, chunk);

        List<CandleBar> bars = new ArrayList<>(rawCandles.size());
        for (HistoricalCandleRecord r : rawCandles) {
            bars.add(new CandleBar(
                    r.instrumentToken(),
                    r.bucketStartTime(),
                    r.bucketEndTime(),
                    TimeFrame.ONE_MINUTE,
                    r.open(),
                    r.high(),
                    r.low(),
                    r.close(),
                    r.volume(),
                    r.openInterest(),
                    1,
                    true,
                    false,
                    received
            ));
        }

        return bars;
    }
}