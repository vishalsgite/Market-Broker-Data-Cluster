package com.marketdata.instrument.canonical;

import java.time.Instant;
import java.util.List;
import java.util.Optional;
import java.util.UUID;

/**
 * Core business logic for registering, validating, and resolving canonical
 * instrument identity and provider mappings (Phase 1 mandate).
 */
public interface CanonicalInstrumentMappingService {

    /**
     * Registers (or re-affirms) that {@code request.providerInstrumentId()} on
     * {@code request.provider()} identifies the instrument described by
     * {@code request.attributes()}.
     *
     * <ul>
     *   <li>If no canonical instrument with the derived id exists yet, one is created.
     *   <li>If no active mapping exists for (provider, providerInstrumentId), one is created.
     *   <li>If an active mapping already exists and points at the SAME canonical id, the call
     *       is an idempotent no-op (duplicate mapping — no new version, no error).
     *   <li>If an active mapping already exists but points at a DIFFERENT canonical id, the old
     *       mapping is superseded (effectiveTo = now, status = SUPERSEDED) and a new, higher
     *       mapping version is inserted (mapping update / version transition).
     *   <li>If {@code request.attributes()} fails structural validation, the row is still
     *       persisted (for audit) but with {@code validationStatus = INVALID}; it is never
     *       resolvable (invalid mapping).
     * </ul>
     */
    MappingRegistrationResult registerMapping(MappingRegistrationRequest request);

    /**
     * Resolves the canonical instrument id currently backing (provider, providerInstrumentId)
     * as of {@code asOf}, or empty if unknown, expired, invalid, or revoked. Never fabricates
     * an identity (unknown provider token case).
     */
    Optional<UUID> resolveCanonicalId(ProviderName provider, String providerInstrumentId, Instant asOf);

    /**
     * Resolves every distinct canonical instrument id that was validly mapped to
     * (provider, providerInstrumentId) for ANY part of {@code [from, to)} -- not merely at
     * the two endpoints. An endpoints-only check cannot detect a mapping-validity
     * transition that reverts to its original value by the time the range ends
     * (A -&gt; B -&gt; A): both endpoints resolve to A, yet B was genuinely in effect for
     * part of the range. This method examines the full mapping-version history so such
     * an intermediate transition is never silently missed. Returns an empty list if no
     * valid mapping overlaps the range at all.
     */
    List<UUID> resolveDistinctCanonicalIdsOverlapping(
            ProviderName provider, String providerInstrumentId, Instant from, Instant to);

    /**
     * Evaluates whether (provider, providerInstrumentId) has CONTINUOUS, unambiguous valid
     * canonical-mapping coverage across the entire half-open interval {@code [from, to)}
     * (R1.03 / Part-1 residual review finding). Unlike {@link
     * #resolveDistinctCanonicalIdsOverlapping}, this detects an unmapped sub-interval even
     * when it is bracketed by mappings to the SAME canonical id (A -&gt; unmapped -&gt; A), which
     * a distinct-ids-only check cannot distinguish from true continuous coverage. Also detects
     * genuinely conflicting/overlapping mappings and sequential identity transitions
     * (A -&gt; B -&gt; A). Never fabricates an identity: any ambiguity or gap yields an unresolved
     * {@link MappingCoverageResult}.
     */
    MappingCoverageResult resolveMappingCoverage(
            ProviderName provider, String providerInstrumentId, Instant from, Instant to);

    /** Builds the full current mapping snapshot (every currently-resolvable mapping), tagged with the current sync version. */
    MappingSnapshot buildFullSnapshot();

    /** Builds the incremental delta since {@code baseVersion}, or empty if there is nothing new. */
    Optional<MappingDelta> buildDeltaSince(long baseVersion);

    /** The sync version the service's backing store is currently at. */
    long currentSyncVersion();

    /** The chart adapter takes a local master token. This need not be a native provider key. */
    default MappingCoverageResult historicalCoverage(ProviderName provider, long token, Instant from, Instant to) {
        return provider == ProviderName.KITE ? resolveMappingCoverage(provider, Long.toString(token), from, to)
                : MappingCoverageResult.noMapping();
    }
}
