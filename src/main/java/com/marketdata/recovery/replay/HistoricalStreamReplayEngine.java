package com.marketdata.recovery.replay;

import com.marketdata.candle.model.CandleBar;
import com.marketdata.candle.model.TimeFrame;
import com.marketdata.candle.repository.CandleRepository;
import com.marketdata.common.models.NormalizedTick;
import com.marketdata.normalization.model.TimestampSource;
import com.marketdata.persistence.entity.TickEntity;
import com.marketdata.persistence.repository.TimescaleTickRepository;
import com.marketdata.publishing.service.MarketDataPublishingService;
import com.marketdata.observability.tracing.NumericTraceIdAllocator;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.stereotype.Component;

import java.time.Instant;
import java.util.List;
import java.util.UUID;

@Component
public class HistoricalStreamReplayEngine implements ReplayEngine {

    private static final Logger log = LoggerFactory.getLogger(HistoricalStreamReplayEngine.class);

    private final SpoolReplayEngine spoolReplayEngine;
    private final CandleRepository candleRepository;
    private final TimescaleTickRepository tickRepository;
    private final MarketDataPublishingService publishingService;
    private final NumericTraceIdAllocator traceIdAllocator;

    public HistoricalStreamReplayEngine(
            SpoolReplayEngine spoolReplayEngine,
            CandleRepository candleRepository,
            TimescaleTickRepository tickRepository,
            MarketDataPublishingService publishingService,
            NumericTraceIdAllocator traceIdAllocator
    ) {
        this.spoolReplayEngine = spoolReplayEngine;
        this.candleRepository = candleRepository;
        this.tickRepository = tickRepository;
        this.publishingService = publishingService;
        this.traceIdAllocator = traceIdAllocator;
    }

    @Override
    public SpoolReplayResult drainAndReplayDiskSpool(boolean deleteAfterReplay) {
        return spoolReplayEngine.replayAllSpooledFiles(deleteAfterReplay);
    }

    @Override
    public ReplayResult replayHistoricalWindow(ReplayRequest request) {
        long startMs = System.currentTimeMillis();
        UUID replayId = UUID.randomUUID();
        int candlesReplayed = 0;
        int ticksReplayed = 0;

        String traceId = traceIdAllocator.nextId();

        if (request.replayCandles()) {
            List<CandleBar> bars = candleRepository.findHistoricalRange(
                    request.instrumentToken(),
                    request.fromTimestamp(),
                    request.toTimestamp(),
                    TimeFrame.ONE_MINUTE
            );
            for (CandleBar bar : bars) {
                publishingService.publishFinalizedCandle(bar, traceId);
                candlesReplayed++;
            }
        }

        if (request.replayTicks()) {
            ticksReplayed = tickRepository.replay(request.instrumentToken(), request.fromTimestamp(),
                    request.toTimestamp(), t -> {
                var provenance = t.provenance();
                TimestampSource source = provenance == null ? TimestampSource.MISSING : provenance.source();

                NormalizedTick normTick = new NormalizedTick(
                        t.instrumentToken(),
                        t.systemIngressTimestamp(),
                        t.lastPrice(),
                        t.lastTradedQuantity(),
                        t.volumeTraded(),
                        t.averageTradedPrice(),
                        t.openInterest(),
                        t.openInterestDayHigh(),
                        t.openInterestDayLow(),
                        t.exchangeTimestamp(),
                        source,
                        t.marketDepth(),
                        t.totalBuyQuantity(),
                        t.totalSellQuantity(),
                        t.lastTradedTimestamp(), provenance == null ? null : provenance.wire()
                );
                publishingService.publishReplayedTick(normTick, traceId);
            });
        }

        long elapsedMs = System.currentTimeMillis() - startMs;
        log.info("Historical stream replay {} completed in {}ms: Candles={}, Ticks={}",
                replayId, elapsedMs, candlesReplayed, ticksReplayed);

        return new ReplayResult(
                replayId,
                request.instrumentToken(),
                ticksReplayed,
                candlesReplayed,
                elapsedMs,
                Instant.now()
        );
    }
}