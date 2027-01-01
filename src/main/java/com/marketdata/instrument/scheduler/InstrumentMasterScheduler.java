package com.marketdata.instrument.scheduler;

import com.marketdata.instrument.service.InstrumentMasterService;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.scheduling.annotation.Scheduled;
import org.springframework.stereotype.Component;

@Component
public class InstrumentMasterScheduler {
    @org.springframework.beans.factory.annotation.Value("${marketdata.provider.live-selection:KITE}")
    private String liveSelection = "KITE";
    private boolean kiteSelected() { return liveSelection.equalsIgnoreCase("KITE"); }


    private static final Logger log = LoggerFactory.getLogger(InstrumentMasterScheduler.class);

    private final InstrumentMasterService masterService;

    public InstrumentMasterScheduler(InstrumentMasterService masterService) {
        this.masterService = masterService;
    }

    /**
     * Executes daily at 08:00:00 AM IST (Monday to Friday)
     * Broker updates instruments between 07:30 AM and 08:00 AM IST.
     */
    @Scheduled(cron = "0 0 8 * * MON-FRI", zone = "Asia/Kolkata")
    public void scheduleDailyMasterDownload() {
        if (!kiteSelected()) return;
        log.info("CRON TRIGGER: Starting morning 08:00 AM IST Instrument Master download...");
        try {
            masterService.syncMasterDaily();
        } catch (org.springframework.web.server.ResponseStatusException denied) {
            if (denied.getStatusCode().value() != 403) throw denied;
            log.info("Skipping scheduled master synchronization without an active reference grant");
        } catch (Exception e) {
            log.error("CRON ERROR: Morning Instrument Master synchronization failed", e);
        }
    }
}