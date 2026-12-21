package com.marketdata.instrument.repository;

import com.marketdata.instrument.model.DerivativeContract;
import com.marketdata.instrument.model.Instrument;
import com.marketdata.instrument.model.MasterSyncStatus;
import com.marketdata.instrument.model.MasterVersionRecord;

import java.time.LocalDate;
import java.util.Collection;
import java.util.List;
import java.util.Optional;
import java.math.BigDecimal;
import java.util.UUID;

public interface InstrumentRepository {
    void createMasterVersion(MasterVersionRecord version);
    void updateMasterVersionStatus(UUID versionId, MasterSyncStatus status, int total, int equities, int derivatives);
    Optional<MasterVersionRecord> getActiveMasterVersion();
    MasterVersionRecord persistAndActivate(UUID versionId, List<Instrument> instruments,
                                           List<DerivativeContract> derivatives);
    void activateMasterVersion(UUID versionId);
    void saveInstrumentsBatch(Collection<Instrument> instruments);
    void saveDerivativesBatch(Collection<DerivativeContract> derivatives);
    List<Instrument> loadInstrumentsByVersion(UUID versionId);
    List<DerivativeContract> loadDerivativesByVersion(UUID versionId);
    Optional<Instrument> findActiveByToken(long instrumentToken);
    Optional<Instrument> findKnownByToken(long instrumentToken);
    Optional<Instrument> findByTokenAndVersion(long instrumentToken, UUID versionId);
    Optional<DerivativeContract> findDerivativeByTokenAndVersion(long instrumentToken, UUID versionId);
    Optional<Instrument> findActiveBySymbol(String tradingSymbol);
    List<DerivativeContract> findActiveOptionChain(String underlying, LocalDate expiryDate);
    List<Instrument> findKnownIndices(Collection<String> symbols);
    List<DerivativeContract> findKnownDerivatives(
            Collection<String> underlyings,
            boolean includeOptions,
            boolean includeFutures,
            Collection<LocalDate> expiries,
            Collection<BigDecimal> strikes
    );
}