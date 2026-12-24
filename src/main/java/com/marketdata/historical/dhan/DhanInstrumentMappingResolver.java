package com.marketdata.historical.dhan;

import com.marketdata.historical.client.HistoricalClientException;
import com.marketdata.instrument.model.DerivativeContract;
import com.marketdata.instrument.model.Instrument;
import com.marketdata.instrument.model.InstrumentType;
import com.marketdata.instrument.repository.InstrumentRepository;
import org.springframework.stereotype.Component;
import org.springframework.boot.autoconfigure.condition.ConditionalOnProperty;

import java.math.BigDecimal;
import java.util.List;
import java.util.Locale;
import java.util.Objects;
import java.util.Set;

@Component
@ConditionalOnProperty(name = "marketdata.provider.historical-selection", havingValue = "dhan")
public class DhanInstrumentMappingResolver {
    private static final Set<String> CHART_SEGMENTS = Set.of(
            "NSE_EQ", "NSE_FNO", "BSE_EQ", "BSE_FNO", "MCX_COMM", "IDX_I");
    private static final Set<String> CHART_INSTRUMENTS = Set.of(
            "INDEX", "FUTIDX", "OPTIDX", "EQUITY", "FUTSTK", "OPTSTK", "FUTCOM", "OPTFUT");
    private final DhanInstrumentMappingRepository mappings;
    private final InstrumentRepository instruments;

    public DhanInstrumentMappingResolver(DhanInstrumentMappingRepository mappings, InstrumentRepository instruments) {
        this.mappings = mappings;
        this.instruments = instruments;
    }

    public DhanInstrumentMapping resolve(long token) {
        List<DhanInstrumentMapping> found = mappings.findByInstrumentToken(token);
        if (found == null || found.isEmpty()) {
            throw new HistoricalClientException("Dhan mapping_missing: no configured provider mapping for canonical instrument");
        }
        if (found.size() != 1) {
            throw new HistoricalClientException("Dhan mapping_collision: multiple provider mappings for canonical instrument");
        }
        DhanInstrumentMapping mapping = found.getFirst();
        if (mapping.instrumentToken() != token) {
            throw new HistoricalClientException("Dhan mapping_identity_mismatch: mapping canonical token does not match request");
        }
        Instrument canonical = instruments.findByTokenAndVersion(token, mapping.versionId())
                .orElseThrow(() -> new HistoricalClientException("Dhan mapping_identity_mismatch: canonical instrument snapshot is missing"));
        DerivativeContract derivative = instruments.findDerivativeByTokenAndVersion(token, mapping.versionId()).orElse(null);
        boolean derivativeType = canonical.instrumentType() == InstrumentType.FUT
                || canonical.instrumentType() == InstrumentType.CE || canonical.instrumentType() == InstrumentType.PE;
        if (derivativeType && derivative == null) {
            throw new HistoricalClientException("Dhan mapping_identity_mismatch: derivative identity is incomplete");
        }
        if (derivative != null && switch (canonical.instrumentType()) {
            case CE -> derivative.optionType() != com.marketdata.instrument.model.OptionType.CE
                    || derivative.strikePrice() == null;
            case PE -> derivative.optionType() != com.marketdata.instrument.model.OptionType.PE
                    || derivative.strikePrice() == null;
            case FUT -> derivative.optionType() != null || derivative.strikePrice() != null;
            default -> true;
        }) {
            throw new HistoricalClientException("Dhan mapping_identity_mismatch: derivative type does not match canonical instrument type");
        }
        if (!same(mapping.identityExchange(), canonical.exchange())
                || !same(mapping.identitySegment(), canonical.segment())
                || !same(mapping.identitySymbol(), canonical.tradingSymbol())
                || mapping.identityInstrumentType() != canonical.instrumentType()
                || mapping.identityLotSize() != canonical.lotSize()
                || !same(mapping.identityTickSize(), canonical.tickSize())
                || !same(mapping.identityUnderlying(), derivative == null ? null : derivative.underlying())
                || !Objects.equals(mapping.identityExpiry(), derivative == null ? null : derivative.expiryDate())
                || !same(mapping.identityStrike(), derivative == null ? null : derivative.strikePrice())
                || mapping.identityOptionRight() != (derivative == null ? null : derivative.optionType())
                || (derivative != null && (!same(derivative.exchange(), canonical.exchange())
                    || !same(derivative.tradingSymbol(), canonical.tradingSymbol())
                    || derivative.lotSize() != canonical.lotSize()
                    || !same(derivative.tickSize(), canonical.tickSize())))) {
            throw new HistoricalClientException("Dhan mapping_identity_mismatch: mapping does not match canonical instrument contract");
        }
        if (mapping.securityId() == null || mapping.securityId().isBlank()
                || mapping.exchangeSegment() == null || mapping.exchangeSegment().isBlank()
                || mapping.instrument() == null || mapping.instrument().isBlank()) {
            throw new HistoricalClientException("Dhan mapping_identity_mismatch: provider contract keys are incomplete");
        }
        if (!CHART_SEGMENTS.contains(mapping.exchangeSegment())
                || !CHART_INSTRUMENTS.contains(mapping.instrument())) {
            throw new HistoricalClientException("Dhan mapping_identity_mismatch: unsupported chart exchange segment or instrument");
        }
        return mapping;
    }

    private static boolean same(String a, String b) {
        if (a == null || b == null) return a == b;
        return a.trim().toUpperCase(Locale.ROOT).equals(b.trim().toUpperCase(Locale.ROOT));
    }

    private static boolean same(BigDecimal a, BigDecimal b) {
        return a == null || b == null ? a == b : a.compareTo(b) == 0;
    }

    @org.springframework.beans.factory.annotation.Autowired
    private com.marketdata.instrument.canonical.CanonicalInstrumentMappingService identity;

    public void requireWindow(DhanInstrumentMapping mapping, java.time.Instant from, java.time.Instant to) {
        if (identity == null || !identity.historicalCoverage(com.marketdata.instrument.canonical.ProviderName.DHAN,
                mapping.instrumentToken(), from, to).isFullyResolved()
                || !mapping.equals(resolve(mapping.instrumentToken())))
            throw new HistoricalClientException("Dhan historical period identity unavailable");
    }
}
