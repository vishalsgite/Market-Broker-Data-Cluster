package com.marketdata.instrument.snapshot;

import java.time.Clock;
import java.time.LocalDate;
import java.time.ZoneId;
import java.util.ArrayList;
import java.util.List;
import java.util.UUID;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;

import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.stereotype.Service;

import com.marketdata.instrument.canonical.CanonicalInstrumentAttributes;
import com.marketdata.instrument.canonical.ProviderName;

/**
 * Real snapshot recorder: starts a run row per {@link #beginSnapshot(ProviderName)}, buffers
 * recorded entries and flushes them in batches, and finalizes the run as
 * COMPLETED/PARTIAL/FAILED. All public methods are guaranteed not to throw -- any internal
 * persistence failure is logged and the session is flipped into a terminal failed state so
 * that it stops attempting further writes, without ever propagating back to the calling
 * sync service (whose own canonical-mapping registration must proceed unaffected).
 */
@Service
public class InstrumentMasterSnapshotRecorderImpl implements InstrumentMasterSnapshotRecorder {

    private static final Logger log = LoggerFactory.getLogger(InstrumentMasterSnapshotRecorderImpl.class);
    private static final ZoneId IST = ZoneId.of("Asia/Kolkata");
    private static final int FLUSH_BATCH_SIZE = 500;

    private final InstrumentMasterSnapshotRepository repository;
    private final Clock clock;

    @org.springframework.beans.factory.annotation.Autowired
    public InstrumentMasterSnapshotRecorderImpl(InstrumentMasterSnapshotRepository repository) {
        this(repository, Clock.system(IST));
    }

    InstrumentMasterSnapshotRecorderImpl(InstrumentMasterSnapshotRepository repository, Clock clock) {
        this.repository = repository;
        this.clock = clock;
    }

    @Override
    public SnapshotRecordingSession beginSnapshot(ProviderName provider) {
        LocalDate snapshotDate = LocalDate.now(clock);
        UUID runId;
        try {
            runId = repository.startRun(provider, snapshotDate);
        } catch (RuntimeException e) {
            log.warn("Instrument master snapshot run could not be started for provider {}; "
                    + "snapshot archival disabled for this sync run", provider, e);
            return NoOpInstrumentMasterSnapshotRecorder.INSTANCE.beginSnapshot(provider);
        }
        return new RecordingSession(provider, snapshotDate, runId);
    }

    private final class RecordingSession implements SnapshotRecordingSession {

        private final ProviderName provider;
        private final LocalDate snapshotDate;
        private final UUID runId;

        @Override public UUID runId() { return runId; }
        private final List<InstrumentMasterSnapshotRepository.PendingEntry> buffer = new ArrayList<>(FLUSH_BATCH_SIZE);
        private final AtomicInteger totalPersisted = new AtomicInteger(0);
        private final AtomicBoolean terminal = new AtomicBoolean(false);

        private RecordingSession(ProviderName provider, LocalDate snapshotDate, UUID runId) {
            this.provider = provider;
            this.snapshotDate = snapshotDate;
            this.runId = runId;
        }

        @Override
        public synchronized void record(String providerInstrumentId, CanonicalInstrumentAttributes attributes) {
            if (terminal.get()) return;
            try {
                buffer.add(new InstrumentMasterSnapshotRepository.PendingEntry(providerInstrumentId, attributes));
                if (buffer.size() >= FLUSH_BATCH_SIZE) {
                    flush();
                }
            } catch (RuntimeException e) {
                log.warn("Failed to buffer instrument master snapshot entry for provider {} id {}",
                        provider, providerInstrumentId, e);
            }
        }

        @Override
        public synchronized void complete(int totalParsed) {
            if (terminal.get()) return;
            try {
                flush();
                repository.completeRun(runId, totalParsed, totalPersisted.get());
            } catch (RuntimeException e) {
                log.warn("Failed to finalize instrument master snapshot run {} for provider {}", runId, provider, e);
                safeFail("finalization error: " + e.getMessage());
            } finally {
                terminal.set(true);
            }
        }

        @Override
        public synchronized void fail(String reason) {
            if (terminal.get()) return;
            safeFail(reason);
            terminal.set(true);
        }

        private void flush() {
            if (buffer.isEmpty()) return;
            int persisted = repository.appendEntries(runId, provider, snapshotDate, buffer);
            totalPersisted.addAndGet(persisted);
            buffer.clear();
        }

        private void safeFail(String reason) {
            try {
                repository.failRun(runId, reason);
            } catch (RuntimeException e) {
                log.warn("Failed to mark instrument master snapshot run {} as FAILED", runId, e);
            }
        }
    }
}
