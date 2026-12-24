package com.marketdata.instrument.canonical;

import java.util.List;
import java.util.Optional;
import java.util.UUID;

/**
 * Result of {@link CanonicalInstrumentMappingService#resolveMappingCoverage}. {@code
 * canonicalInstrumentId} is populated only when {@code status == FULLY_RESOLVED}; {@code
 * distinctCanonicalIds} always lists every canonical id that was genuinely in effect for any
 * part of the requested interval (useful for diagnostics/logging even when unresolved).
 */
public record MappingCoverageResult(
        MappingCoverageStatus status,
        UUID canonicalInstrumentId,
        List<UUID> distinctCanonicalIds,
        HistoricalContracts.Selection vintage
) {
    public MappingCoverageResult(MappingCoverageStatus status, UUID id, List<UUID> ids) {
        this(status, id, ids, null);
    }

    public Optional<CanonicalInstrument> instrument(CanonicalInstrumentRepository catalog) {
        if (!isFullyResolved()) return Optional.empty();
        return vintage == null ? catalog.findById(canonicalInstrumentId) : Optional.of(vintage.instrument());
    }


    public MappingCoverageResult {
        distinctCanonicalIds = List.copyOf(distinctCanonicalIds);
    }

    public static MappingCoverageResult fullyResolved(UUID canonicalInstrumentId) {
        return new MappingCoverageResult(MappingCoverageStatus.FULLY_RESOLVED, canonicalInstrumentId, List.of(canonicalInstrumentId));
    }

    public static MappingCoverageResult noMapping() {
        return new MappingCoverageResult(MappingCoverageStatus.NO_MAPPING, null, List.of());
    }

    public static MappingCoverageResult noContinuousMapping(List<UUID> distinctCanonicalIds) {
        return new MappingCoverageResult(MappingCoverageStatus.NO_CONTINUOUS_MAPPING, null, distinctCanonicalIds);
    }

    public static MappingCoverageResult ambiguousMultipleIdentities(List<UUID> distinctCanonicalIds) {
        return new MappingCoverageResult(MappingCoverageStatus.AMBIGUOUS_MULTIPLE_IDENTITIES, null, distinctCanonicalIds);
    }

    public boolean isFullyResolved() {
        return status == MappingCoverageStatus.FULLY_RESOLVED;
    }

    public Optional<UUID> resolvedCanonicalInstrumentId() {
        return Optional.ofNullable(canonicalInstrumentId);
    }
}
