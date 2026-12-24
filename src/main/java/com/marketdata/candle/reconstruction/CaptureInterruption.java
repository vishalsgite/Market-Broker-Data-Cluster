package com.marketdata.candle.reconstruction;

import com.marketdata.candle.reconstruction.CandleCoverageLedger.Reason;
import com.marketdata.candle.reconstruction.CandleCoverageLedger.Scope;
import com.marketdata.common.models.NormalizedTick;
import com.marketdata.connectivity.ownership.LiveGatewayOwnership;
import com.marketdata.normalization.model.TimestampSource;
import org.springframework.stereotype.Component;

import java.nio.charset.StandardCharsets;
import java.time.temporal.ChronoUnit;
import java.util.UUID;

/** Preserve a failed identified delivery without guessing a canonical identity or packet count. */
@Component
public class CaptureInterruption {
    private static final org.slf4j.Logger LOG = org.slf4j.LoggerFactory.getLogger(CaptureInterruption.class);
    private final CandleCoverageLedger ledger;
    private final LiveGatewayOwnership owner;

    public CaptureInterruption(CandleCoverageLedger ledger, LiveGatewayOwnership owner) {
        this.ledger = ledger;
        this.owner = owner;
    }

    public void record(NormalizedTick tick, Reason reason) {
        var wire = tick.wireObservation();
        if (wire == null || wire.delivery() == null) {
            owner.coverageLost(reason);
            return;
        }
        var delivery = wire.delivery();
        var at = tick.timestampSource() == TimestampSource.EXCHANGE_WIRE && tick.exchangeTimestamp() != null
                ? tick.exchangeTimestamp().truncatedTo(ChronoUnit.MINUTES) : null;
        UUID id = UUID.nameUUIDFromBytes((delivery.key() + "/" + reason).getBytes(StandardCharsets.UTF_8));
        try {
            ledger.gap(id, new Scope(delivery.provider(), null, tick.instrumentToken(), at,
                    at == null ? null : at.plusSeconds(60), owner.executionId()), reason, delivery);
        } catch (org.springframework.dao.DataAccessException | org.springframework.transaction.TransactionException
                 | IllegalStateException failure) {
            owner.coverageLost(reason);
            LOG.error("Coverage detail unavailable, execution uncertainty retained. Cause {}",
                    failure.getClass().getSimpleName());
        }
    }
}
