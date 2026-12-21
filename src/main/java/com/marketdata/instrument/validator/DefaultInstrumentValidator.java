package com.marketdata.instrument.validator;

import com.marketdata.instrument.controller.exception.MasterValidationException;
import com.marketdata.instrument.model.DerivativeContract;
import com.marketdata.instrument.model.Instrument;
import com.marketdata.instrument.model.InstrumentType;
import com.marketdata.instrument.model.MasterIdentity;
import com.marketdata.instrument.parser.InstrumentParser.ParsedMasterResult;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.stereotype.Component;

import java.util.HashMap;
import java.util.HashSet;
import java.util.List;
import java.util.Set;

@Component
public class DefaultInstrumentValidator implements InstrumentValidator {

    private static final Logger log = LoggerFactory.getLogger(DefaultInstrumentValidator.class);
    private static final int MINIMUM_EXPECTED_INSTRUMENTS = 30000;

    @Override
    public void validateMasterOrThrow(ParsedMasterResult masterResult) {
        List<Instrument> instruments = masterResult.instruments();
        List<DerivativeContract> derivatives = masterResult.derivatives();

        if (instruments == null || instruments.size() < MINIMUM_EXPECTED_INSTRUMENTS) {
            throw new MasterValidationException(String.format(
                    "Master validation failed: Insufficient records. Received %d, expected >= %d",
                    instruments != null ? instruments.size() : 0, MINIMUM_EXPECTED_INSTRUMENTS
            ));
        }

        if (derivatives == null || masterResult.totalProcessedCount() != instruments.size()) {
            throw new MasterValidationException("Incomplete master counts");
        }
        var version = instruments.getFirst().versionId();
        var contracts = new HashMap<Long, DerivativeContract>(derivatives.size());
        var identities = new HashSet<MasterIdentity.VenueContract>();
        for (var contract : derivatives) {
            var key = new MasterIdentity.VenueContract(contract);
            if (!identities.add(key)) throw new MasterValidationException("Duplicate derivative identity");
            if (!version.equals(contract.versionId())
                    || contracts.putIfAbsent(contract.instrumentToken(), contract) != null) {
                throw new MasterValidationException("Duplicate or foreign derivative mapping");
            }
        }
        Set<Long> tokens = new HashSet<>(instruments.size());
        Set<MasterIdentity.Listing> listings = new HashSet<>();
        boolean hasNifty = false;
        boolean hasBankNifty = false;
        for (var inst : instruments) {
            if (!version.equals(inst.versionId()) || !inst.isActive()) {
                throw new MasterValidationException("Inactive or foreign instrument");
            }
            if (!tokens.add(inst.instrumentToken())) {
                throw new MasterValidationException("Duplicate instrument token " + inst.instrumentToken());
            }
            if (!listings.add(new MasterIdentity.Listing(inst))) {
                throw new MasterValidationException("Duplicate exchange listing");
            }
            try {
                inst.validateMasterSegment();
            } catch (IllegalArgumentException ex) {
                throw new MasterValidationException("Incompatible segment for token " + inst.instrumentToken());
            }
            var contract = contracts.remove(inst.instrumentToken());
            if (inst.requiresContract() != (contract != null) || (contract != null && !matches(inst, contract))) {
                throw new MasterValidationException("Missing or inconsistent contract for token " + inst.instrumentToken());
            }
            if (inst.instrumentType() == InstrumentType.INDEX) {
                String benchmark = MasterIdentity.text(inst.tradingSymbol());
                hasNifty |= "NIFTY 50".equals(benchmark);
                hasBankNifty |= "NIFTY BANK".equals(benchmark);
            }
        }
        if (!contracts.isEmpty()) throw new MasterValidationException("Orphan derivative mapping");
        if (!hasNifty || !hasBankNifty) {
            throw new MasterValidationException("Master validation failed: Core benchmark index (NIFTY/BANKNIFTY) missing!");
        }
        log.info("Instrument master validated, {} instruments", instruments.size());
    }

    private static boolean matches(Instrument instrument, DerivativeContract contract) {
        return instrument.tradingSymbol().equals(contract.tradingSymbol())
                && instrument.exchange().equals(contract.exchange())
                && contract.underlying().equals(instrument.name())
                && instrument.lotSize() == contract.lotSize()
                && instrument.tickSize().compareTo(contract.tickSize()) == 0
                && (contract.isFuture() ? instrument.instrumentType() == InstrumentType.FUT
                        : instrument.instrumentType().name().equals(contract.optionType().name()));
    }
}
