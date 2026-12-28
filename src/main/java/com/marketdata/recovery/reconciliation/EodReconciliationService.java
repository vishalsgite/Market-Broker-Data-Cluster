package com.marketdata.recovery.reconciliation;

import com.marketdata.candle.model.CandleBar;
import com.marketdata.candle.model.TimeFrame;
import com.marketdata.candle.repository.CandleRepository;
import com.marketdata.common.constants.MarketTimeConstants;
import com.marketdata.historical.client.HistoricalMarketDataProvider;
import com.marketdata.historical.model.HistoricalCandleRecord;
import com.marketdata.historical.model.HistoricalInterval;
import com.marketdata.publishing.service.MarketDataPublishingService;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.stereotype.Service;

import java.math.BigDecimal;
import java.time.Instant;
import java.time.LocalDate;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.UUID;
import java.util.function.Function;
import java.util.stream.Collectors;

@Service
public class EodReconciliationService {
    @org.springframework.beans.factory.annotation.Autowired
    private com.marketdata.calendar.service.ContractSessions sessions;

    private static final Logger log = LoggerFactory.getLogger(EodReconciliationService.class);

    private final HistoricalMarketDataProvider historicalClient;
    private final CandleRepository candleRepository;
    private final ReconciliationRepository reconciliationRepository;
    private final MarketDataPublishingService publishingService;
    private final BigDecimal priceTolerance;

    public EodReconciliationService(
            HistoricalMarketDataProvider historicalClient,
            CandleRepository candleRepository,
            ReconciliationRepository reconciliationRepository,
            MarketDataPublishingService publishingService,
            @Value("${marketdata.recovery.reconciliation.price-tolerance:0.05}") String priceToleranceStr
    ) {
        this.historicalClient = historicalClient;
        this.candleRepository = candleRepository;
        this.reconciliationRepository = reconciliationRepository;
        this.publishingService = publishingService;
        this.priceTolerance = new BigDecimal(priceToleranceStr);
    }

    public ReconciliationReport reconcileTradingDay(LocalDate date, long instrumentToken) {
        log.info("Starting EOD Authoritative Reconciliation for token {} on {}", instrumentToken, date);

        Instant marketOpen = date.atTime(MarketTimeConstants.REGULAR_SESSION_START)
                .atZone(MarketTimeConstants.IST_ZONE_ID).toInstant();
        Instant marketClose = date.atTime(MarketTimeConstants.REGULAR_SESSION_END)
                .atZone(MarketTimeConstants.IST_ZONE_ID).toInstant();

        if (sessions!=null) {
            var plan=sessions.at(date,instrumentToken,null,Instant.now());
            if (!plan.permits(plan.open(),plan.close())) throw new IllegalStateException("Unverified EOD session");
            marketOpen=plan.open();
            marketClose=plan.close();
        }

        // 1. Load locally aggregated 1-minute candles from TimescaleDB
        List<CandleBar> localBars = candleRepository.findHistoricalRange(
                instrumentToken, marketOpen, marketClose, TimeFrame.ONE_MINUTE
        );
        Map<Instant, CandleBar> localBarMap = localBars.stream()
                .collect(Collectors.toMap(CandleBar::bucketStartTime, Function.identity(), (a, b) -> a));

        // 2. Fetch official 1-minute candles from Zerodha Kite Historical API
        List<HistoricalCandleRecord> officialBars = historicalClient.fetchCandles(
                instrumentToken, marketOpen, marketClose, HistoricalInterval.MINUTE, false, true
        );

        int totalEvaluated = officialBars.size();
        int matchedCount = 0;
        int discrepanciesCount = 0;
        int healedCount = 0;
        int missingBackfilledCount = 0;

        List<CandleBar> barsToUpsert = new ArrayList<>();
        List<CandleVarianceRecord> variances = new ArrayList<>();

        for (HistoricalCandleRecord official : officialBars) {
            CandleBar local = localBarMap.get(official.bucketStartTime());

            if (local == null) {
                discrepanciesCount++;
                missingBackfilledCount++;
                healedCount++;

                CandleBar healedBar = toAuthoritativeCandleBar(official);
                barsToUpsert.add(healedBar);
                variances.add(new CandleVarianceRecord(
                        instrumentToken,
                        official.bucketStartTime(),
                        DiscrepancyType.MISSING_LOCAL_BAR,
                        BigDecimal.ZERO,
                        official.close(),
                        0L,
                        official.volume(),
                        true
                ));
                continue;
            }

            boolean priceDiff = !isWithinTolerance(local.open(), official.open()) ||
                    !isWithinTolerance(local.high(), official.high()) ||
                    !isWithinTolerance(local.low(), official.low()) ||
                    !isWithinTolerance(local.close(), official.close());

            boolean volumeDiff = local.volume() != official.volume();

            if (local.isSynthetic() || priceDiff || volumeDiff) {
                discrepanciesCount++;
                healedCount++;

                DiscrepancyType type = local.isSynthetic() ? DiscrepancyType.SYNTHETIC_BAR_REPLACED :
                        (priceDiff ? DiscrepancyType.OHLC_PRICE_VARIANCE : DiscrepancyType.VOLUME_VARIANCE);

                CandleBar healedBar = toAuthoritativeCandleBar(official);
                barsToUpsert.add(healedBar);
                variances.add(new CandleVarianceRecord(
                        instrumentToken,
                        official.bucketStartTime(),
                        type,
                        local.close(),
                        official.close(),
                        local.volume(),
                        official.volume(),
                        true
                ));
            } else {
                matchedCount++;
            }
        }

        // 3. Auto-Heal TimescaleDB & Re-publish corrected candles to Kafka
        if (!barsToUpsert.isEmpty()) {
            candleRepository.upsertBatch(barsToUpsert);
            for (CandleBar healed : barsToUpsert) {
                publishingService.publishFinalizedCandle(healed, "eod-recon-heal");
            }
            log.info("Auto-healed {} discrepant/missing 1m bars for token {} on {}",
                    barsToUpsert.size(), instrumentToken, date);
        }

        String status = discrepanciesCount == 0 ? "PASSED_EXACT" : "HEALED_VERIFIED";

        ReconciliationReport report = new ReconciliationReport(
                UUID.randomUUID(),
                instrumentToken,
                date,
                totalEvaluated,
                matchedCount,
                discrepanciesCount,
                healedCount,
                missingBackfilledCount,
                status,
                variances,
                Instant.now()
        );

        reconciliationRepository.saveReport(report);
        return report;
    }

    private boolean isWithinTolerance(BigDecimal a, BigDecimal b) {
        if (a == null || b == null) return false;
        return a.subtract(b).abs().compareTo(priceTolerance) <= 0;
    }

    private CandleBar toAuthoritativeCandleBar(HistoricalCandleRecord r) {
        return new CandleBar(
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
                Instant.now()
        );
    }
}