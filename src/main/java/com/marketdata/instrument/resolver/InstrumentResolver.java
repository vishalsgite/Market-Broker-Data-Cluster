package com.marketdata.instrument.resolver;

import com.marketdata.instrument.model.DerivativeContract;
import com.marketdata.instrument.model.Instrument;
import com.marketdata.instrument.model.OptionType;

import java.math.BigDecimal;
import java.time.LocalDate;
import java.util.List;
import java.util.Optional;
import java.util.UUID;
import java.util.function.Function;

public interface InstrumentResolver {
    Optional<Instrument> resolveByToken(long instrumentToken);
    <T> T withCurrentInstrument(long instrumentToken, Function<Optional<Instrument>, T> action);
    Optional<Instrument> resolveBySymbol(String tradingSymbol);
    Optional<DerivativeContract> resolveOptionContract(String underlying, LocalDate expiry, BigDecimal strike, OptionType optionType);
    Optional<DerivativeContract> resolveNearestFuture(String underlying, LocalDate targetExpiry);
    List<DerivativeContract> getActiveOptionChain(String underlying, LocalDate expiry);
    List<DerivativeContract> getActiveFutures(String underlying);
    List<LocalDate> getAvailableExpiries(String underlying);
    UUID getActiveMasterVersion();
    /** Build without touching the active view. Run once after commit. Stale or repeated installation fails. */
    Runnable prepareReload(List<Instrument> instruments, List<DerivativeContract> derivatives);
    void reloadCache(List<Instrument> instruments, List<DerivativeContract> derivatives);
    int totalLoadedInstruments();
}