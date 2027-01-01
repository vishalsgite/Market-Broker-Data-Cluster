package com.marketdata.instrument.service;

import com.marketdata.instrument.controller.exception.MasterDownloadFailedException;
import com.marketdata.instrument.controller.exception.MasterValidationException;
import com.marketdata.instrument.model.DerivativeContract;
import com.marketdata.instrument.model.Instrument;
import com.marketdata.instrument.model.MasterSyncStatus;
import com.marketdata.instrument.model.MasterVersionRecord;
import com.marketdata.instrument.parser.InstrumentParser;
import com.marketdata.instrument.parser.InstrumentParser.ParsedMasterResult;
import com.marketdata.instrument.provider.InstrumentProvider;
import com.marketdata.instrument.repository.InstrumentRepository;
import com.marketdata.instrument.resolver.InstrumentResolver;
import com.marketdata.instrument.validator.InstrumentValidator;
import jakarta.annotation.PostConstruct;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.context.ApplicationEventPublisher;
import org.springframework.context.event.ContextRefreshedEvent;
import org.springframework.context.event.EventListener;
import org.springframework.stereotype.Service;

import java.io.InputStream;
import java.util.List;
import java.util.Optional;
import java.util.UUID;

@Service
public class InstrumentMasterServiceImpl implements InstrumentMasterService {
    @org.springframework.beans.factory.annotation.Value("${marketdata.provider.live-selection:KITE}")
    private String liveSelection = "KITE";
    private boolean kiteSelected() { return liveSelection.equalsIgnoreCase("KITE"); }


    private static final Logger log = LoggerFactory.getLogger(InstrumentMasterServiceImpl.class);

    private final InstrumentProvider provider;
    private final InstrumentParser parser;
    private final InstrumentValidator validator;
    private final InstrumentRepository repository;
    private final InstrumentResolver resolver;
    private final ApplicationEventPublisher eventPublisher;
    private boolean initializing;
    private InstrumentMasterSyncedEvent startupNotification;

    public InstrumentMasterServiceImpl(
            InstrumentProvider provider,
            InstrumentParser parser,
            InstrumentValidator validator,
            InstrumentRepository repository,
            InstrumentResolver resolver,
            ApplicationEventPublisher eventPublisher
    ) {
        this.provider = provider;
        this.parser = parser;
        this.validator = validator;
        this.repository = repository;
        this.resolver = resolver;
        this.eventPublisher = eventPublisher;
    }

    @PostConstruct
    @Override
    public synchronized void initializeCacheOnStartup() {
        if (!kiteSelected()) return;
        startupNotification = null;
        initializing = true;
        try {
            loadInitialMaster();
        } finally {
            initializing = false;
        }
    }

    private void loadInitialMaster() {
        log.info("Checking for existing active Instrument Master version in database...");
        Optional<MasterVersionRecord> activeVersionOpt = repository.getActiveMasterVersion();

        if (activeVersionOpt.isPresent()) {
            MasterVersionRecord active = activeVersionOpt.get();
            log.info("Loading instruments from active version {} (Version Number: {})...",
                    active.versionId(), active.versionNumber());

            List<Instrument> instruments = repository.loadInstrumentsByVersion(active.versionId());
            List<DerivativeContract> derivatives = repository.loadDerivativesByVersion(active.versionId());

            validateVersion(active.versionId(), new ParsedMasterResult(instruments, derivatives, active.totalRecords()));
            if (active.derivativeCount() != derivatives.size()) {
                throw new IllegalStateException("Active master derivative count mismatch");
            }
            resolver.reloadCache(instruments, derivatives);
            log.info("Startup Instrument Cache ready with {} active instruments.", instruments.size());
            notifyMasterSync(new InstrumentMasterSyncedEvent(active.versionId(), instruments, derivatives));
        } else if (provider.acquisitionBlocked()) {
            log.info("No local instrument master and no active reference grant. Waiting for local installation.");
        } else {
            log.warn("No active Instrument Master version found in database! Triggering cold master sync...");
            syncMasterDaily();
        }
    }

    @Override
    public synchronized MasterVersionRecord syncMasterDaily() {
        if (!kiteSelected() || provider.acquisitionBlocked()) {
            throw new org.springframework.web.server.ResponseStatusException(
                    org.springframework.http.HttpStatus.FORBIDDEN, "No current Kite master grant");
        }
        UUID newVersionId = UUID.randomUUID();
        String sourceUrl = provider.getSourceUrl();
        log.info("STARTING INSTRUMENT MASTER SYNC: New Version ID = {}", newVersionId);

        if (sourceUrl == null || sourceUrl.isBlank()) throw new IllegalStateException("Missing master source");
        MasterVersionRecord initialRecord = MasterVersionRecord.createInitial(newVersionId, sourceUrl);
        repository.createMasterVersion(initialRecord);

        ParsedMasterResult result;
        Runnable install;
        MasterVersionRecord active;
        try {
            try (InputStream stream = provider.downloadInstrumentsStream()) {
                result = parser.parse(stream, newVersionId);
            }
            validateVersion(newVersionId, result);
            install = resolver.prepareReload(result.instruments(), result.derivatives());
            active = repository.persistAndActivate(newVersionId, result.instruments(), result.derivatives());
        } catch (Exception failure) {
            try {
                repository.updateMasterVersionStatus(newVersionId, MasterSyncStatus.FAILED, 0, 0, 0);
            } catch (RuntimeException statusError) {
                failure.addSuppressed(statusError);
            }
            // Only row and validation messages generated locally may enter the diagnostic.
            String reason = failure instanceof MasterValidationException
                    || (failure instanceof MasterDownloadFailedException && failure.getMessage() != null
                    && failure.getMessage().startsWith("Invalid Kite master"))
                    ? failure.getMessage() : failure.getClass().getSimpleName();
            log.error("Master candidate {} rejected ({})", newVersionId, reason);
            throw new IllegalStateException("Instrument master synchronization failed", failure);
        }

        // Listener failures must propagate without changing an already committed version to FAILED.
        install.run();
        notifyMasterSync(new InstrumentMasterSyncedEvent(newVersionId, result.instruments(), result.derivatives()));
        return active;
    }

    private void validateVersion(UUID expected, ParsedMasterResult result) {
        validator.validateMasterOrThrow(result);
        if (result.instruments().stream().anyMatch(row -> !expected.equals(row.versionId()))
                || result.derivatives().stream().anyMatch(row -> !expected.equals(row.versionId()))) {
            throw new IllegalStateException("Master version mismatch");
        }
    }

    private void notifyMasterSync(InstrumentMasterSyncedEvent event) {
        if (initializing) {
            startupNotification = event;
        } else {
            startupNotification = null;
            eventPublisher.publishEvent(event);
        }
    }

    /** Another process can activate a roster without a local Spring event. */
    @org.springframework.scheduling.annotation.Scheduled(fixedDelayString="${marketdata.mapping.reconcile-ms:30000}")
    public synchronized void reconcileLocalRoster() {
        if (!kiteSelected()) return;
        var active=repository.getActiveMasterVersion().orElse(null);
        if (active==null || active.versionId().equals(resolver.getActiveMasterVersion())) return;
        var version=active.versionId();
        var rows=repository.loadInstrumentsByVersion(version);
        var contracts=repository.loadDerivativesByVersion(version);
        validateVersion(version,new ParsedMasterResult(rows,contracts,active.totalRecords()));
        var install=resolver.prepareReload(rows,contracts);
        if (repository.getActiveMasterVersion().filter(v->v.versionId().equals(version)).isEmpty()) return;
        install.run();
        notifyMasterSync(new InstrumentMasterSyncedEvent(version,rows,contracts));
    }

    @EventListener(ContextRefreshedEvent.class)
    synchronized void publishStartupMaster() {
        // Annotation-based mapping listeners are registered after singleton initialization.
        var startup = startupNotification;
        startupNotification = null;
        if (startup != null) eventPublisher.publishEvent(startup);
    }

    @Override
    public Optional<MasterVersionRecord> getCurrentActiveVersion() {
        return repository.getActiveMasterVersion();
    }

    @Override
    public synchronized void rollbackToVersion(UUID versionId) {
        log.warn("INITIATING INSTRUMENT MASTER ROLLBACK to version: {}", versionId);
        List<Instrument> instruments = repository.loadInstrumentsByVersion(versionId);
        List<DerivativeContract> derivatives = repository.loadDerivativesByVersion(versionId);

        if (instruments.isEmpty()) {
            throw new IllegalArgumentException("Cannot rollback: Target version contains no persisted records: " + versionId);
        }

        validateVersion(versionId, new ParsedMasterResult(instruments, derivatives, instruments.size()));
        Runnable install = resolver.prepareReload(instruments, derivatives);
        repository.activateMasterVersion(versionId);
        install.run();
        notifyMasterSync(new InstrumentMasterSyncedEvent(versionId, instruments, derivatives));
        log.info("Rollback complete. Active version is now: {}", versionId);
    }
}