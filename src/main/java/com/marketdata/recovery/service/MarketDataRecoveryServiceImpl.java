package com.marketdata.recovery.service;

import com.marketdata.calendar.model.MarketSegment;
import com.marketdata.calendar.service.TradingCalendarService;
import com.marketdata.common.constants.MarketTimeConstants;
import com.marketdata.connectivity.ownership.LiveGatewayOwnership;
import com.marketdata.recovery.checkpoint.CheckpointManager;
import com.marketdata.recovery.checkpoint.StreamCheckpoint;
import com.marketdata.recovery.gap.DataGapRecord;
import com.marketdata.recovery.gap.GapDetectionService;
import com.marketdata.recovery.gap.GapRepository;
import com.marketdata.recovery.reconciliation.EodReconciliationService;
import com.marketdata.recovery.reconciliation.ReconciliationReport;
import com.marketdata.recovery.replay.ReplayEngine;
import com.marketdata.recovery.replay.ReplayRequest;
import com.marketdata.recovery.replay.ReplayResult;
import com.marketdata.recovery.replay.SpoolReplayResult;
import com.marketdata.subscription.model.SubscriptionRecord;
import com.marketdata.subscription.repository.SubscriptionRepository;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.stereotype.Service;

import java.time.Clock;
import java.time.Instant;
import java.time.LocalDate;
import java.util.ArrayList;
import java.util.List;
import java.util.Optional;

@Service
public class MarketDataRecoveryServiceImpl implements MarketDataRecoveryService {
    @org.springframework.beans.factory.annotation.Autowired
    private com.marketdata.calendar.service.ContractSessions sessions;

    private static final Logger log = LoggerFactory.getLogger(MarketDataRecoveryServiceImpl.class);

    private final CheckpointManager checkpointManager;
    private final GapDetectionService gapDetectionService;
    private final GapRepository gapRepository;
    private final EodReconciliationService reconciliationService;
    private final ReplayEngine replayEngine;
    private final SubscriptionRepository subscriptionRepository;
    private final TradingCalendarService calendarService;
    private final Clock clock;
    private final LiveGatewayOwnership ownership;

    public MarketDataRecoveryServiceImpl(
            CheckpointManager checkpointManager,
            GapDetectionService gapDetectionService,
            GapRepository gapRepository,
            EodReconciliationService reconciliationService,
            ReplayEngine replayEngine,
            SubscriptionRepository subscriptionRepository,
            TradingCalendarService calendarService,
            Clock clock,
            LiveGatewayOwnership ownership
    ) {
        this.checkpointManager = checkpointManager;
        this.gapDetectionService = gapDetectionService;
        this.gapRepository = gapRepository;
        this.reconciliationService = reconciliationService;
        this.replayEngine = replayEngine;
        this.subscriptionRepository = subscriptionRepository;
        this.calendarService = calendarService;
        this.clock = clock;
        this.ownership = ownership;
    }

    @Override
    public void runStartupCheckpointGapRecovery() {
        if (!calendarService.isCurrentTimeTradingWindow(MarketSegment.NSE_FNO)) {
            log.info("Startup outside active trading window. Skipping intraday checkpoint gap recovery.");
            return;
        }

        Instant now = clock.instant();
        LocalDate today = now.atZone(MarketTimeConstants.IST_ZONE_ID).toLocalDate();
        Instant defaultOpen = today.atTime(MarketTimeConstants.REGULAR_SESSION_START)
                .atZone(MarketTimeConstants.IST_ZONE_ID).toInstant();

        List<SubscriptionRecord> activeSubs = subscriptionRepository.findAllActive();
        for (SubscriptionRecord sub : activeSubs) {
            long token = sub.instrumentToken();
            Optional<StreamCheckpoint> cpOpt = checkpointManager.getCheckpoint(token);

            Instant todayMarketOpen, until;
            try {
                var plan=sessions==null ? null : sessions.at(today,token,null,now);
                if (plan!=null && !plan.hours().isTradingDay()) continue;
                todayMarketOpen=plan==null ? defaultOpen : plan.open();
                until=plan==null || now.isBefore(plan.close()) ? now : plan.close();
            } catch (com.marketdata.calendar.service.ContractSessions.MissingTerms missing) {
                log.warn("Unresolved startup session for {}",token);
                continue;
            }
            Instant gapStart = cpOpt.map(StreamCheckpoint::lastTickTime)
                    .filter(t -> t.isAfter(todayMarketOpen))
                    .orElse(todayMarketOpen);

            if (until.isAfter(gapStart.plusSeconds(60))) {
                log.info("Startup gap detected for token {}: [{} -> {}]", token, gapStart, now);
                gapDetectionService.recoverTokenGap(token, gapStart, until, "STARTUP_RECOVERY");
            }
        }
    }

    @Override
    public DataGapRecord triggerManualGapRecovery(long instrumentToken, Instant from, Instant to) {
        return gapDetectionService.recoverTokenGap(instrumentToken, from, to, "MANUAL_API_TRIGGER");
    }

    @Override
    public ReconciliationReport reconcileInstrumentForDate(long instrumentToken, LocalDate tradingDate) {
        return reconciliationService.reconcileTradingDay(tradingDate, instrumentToken);
    }

    @Override
    public List<ReconciliationReport> reconcileAllActiveSubscriptions(LocalDate tradingDate) {
        List<SubscriptionRecord> activeSubs = subscriptionRepository.findAllActive();
        List<ReconciliationReport> reports = new ArrayList<>(activeSubs.size());

        log.info("Running EOD reconciliation across {} active subscriptions for date {}", activeSubs.size(), tradingDate);
        for (SubscriptionRecord sub : activeSubs) {
            try {
                ReconciliationReport report = reconciliationService.reconcileTradingDay(tradingDate, sub.instrumentToken());
                reports.add(report);
            } catch (Exception e) {
                log.error("EOD reconciliation failed for token {}", sub.instrumentToken(), e);
            }
        }
        return reports;
    }

    @Override
    public SpoolReplayResult triggerSpoolReplay(boolean deleteAfterReplay) {
        ownership.requireLiveWork();
        return replayEngine.drainAndReplayDiskSpool(deleteAfterReplay);
    }

    @Override
    public ReplayResult triggerHistoricalStreamReplay(ReplayRequest request) {
        ownership.requireLiveWork();
        return replayEngine.replayHistoricalWindow(request);
    }

    @Override
    public List<DataGapRecord> getRecentDataGaps(int limit) {
        return gapRepository.findRecentGaps(limit);
    }
}