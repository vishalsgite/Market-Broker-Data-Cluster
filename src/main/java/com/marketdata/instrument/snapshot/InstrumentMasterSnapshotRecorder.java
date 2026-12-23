package com.marketdata.instrument.snapshot;

import com.marketdata.instrument.canonical.CanonicalInstrumentAttributes;
import com.marketdata.instrument.canonical.ProviderName;

/**
 * Entry point for recording a provider instrument-master snapshot. A new session is
 * started once per sync run via {@link #beginSnapshot(ProviderName)}; every instrument the
 * caller successfully parses from the provider's instrument master is then reported via
 * {@link SnapshotRecordingSession#record(String, CanonicalInstrumentAttributes)}.
 *
 * <p>Snapshot recording is a strictly best-effort, secondary concern: a failure inside the
 * snapshot archive must never be allowed to abort or corrupt canonical-mapping
 * registration, which is the sync services' primary responsibility. See
 * {@link SnapshotRecordingSession} for the corresponding swallow-all-exceptions contract.
 */
public interface InstrumentMasterSnapshotRecorder {

    SnapshotRecordingSession beginSnapshot(ProviderName provider);

    /**
     * A single snapshot-recording run in progress. All methods on this interface are
     * guaranteed to never throw: any internal failure (persistence error, etc.) is caught,
     * logged, and reflected only in the eventual run status recorded by {@link #complete(int)}
     * or an internally-triggered {@code FAILED} status -- callers never need their own
     * try/catch around snapshot recording calls.
     */
    interface SnapshotRecordingSession {
        default java.util.UUID runId() { return null; }

        /** Records one successfully-parsed instrument. Never throws. */
        void record(String providerInstrumentId, CanonicalInstrumentAttributes attributes);

        /**
         * Finalizes the run as {@code COMPLETED}/{@code PARTIAL} depending on how many of the
         * {@code totalParsed} entries the caller reported were actually persisted. Never throws.
         */
        void complete(int totalParsed);

        /** Finalizes the run as {@code FAILED} with the given reason. Never throws. */
        void fail(String reason);
    }
}
