package com.marketdata.referencedata.indexconstituent;

import java.math.BigDecimal;
import java.time.Instant;
import java.time.LocalDate;
import java.util.List;
import java.util.Optional;
import java.util.UUID;

public interface IndexConstituentRepository {

    /**
     * Idempotently imports a membership observation: if the constituent is already an open
     * (current) member as of an earlier {@code effectiveFrom}, this is a no-op (prevents a
     * re-run of the same import from fabricating a membership "gap and rejoin"). A
     * constituent leaving the index is represented by a separate {@link #closeMembership}
     * call, never by silently never-reappearing (which would be indistinguishable from
     * "not yet imported").
     */
    IndexConstituentMembership upsertMembership(
            String indexCode, UUID constituentCanonicalInstrumentId, String constituentSymbol,
            LocalDate effectiveFrom, Instant announcementTimestamp, Instant membershipObservedAt,
            String sourceOrganization, String sourceReference
    );

    void closeMembership(String indexCode, UUID constituentCanonicalInstrumentId, LocalDate effectiveTo);

    IndexConstituentWeight upsertWeight(
            String indexCode, UUID constituentCanonicalInstrumentId, LocalDate weightObservationDate,
            BigDecimal weightPercent, String sourceOrganization, String sourceReference
    );

    /**
     * Constituent membership as of {@code asOfDate} -- survivorship-bias-safe: a constituent
     * that was a member on {@code asOfDate} but has since left the index is still returned
     * for an {@code asOfDate} within its original membership window, and a constituent that
     * joined after {@code asOfDate} is never returned.
     */
    List<IndexConstituentMembership> findMembershipAsOf(String indexCode, LocalDate asOfDate);

    Optional<IndexConstituentWeight> findLatestWeightAsOf(String indexCode, UUID constituentCanonicalInstrumentId, LocalDate asOfDate);

    /** The membership facts available by knownAt, including only then-observed departures. */
    List<IndexConstituentMembership> findMembershipAsOf(String indexCode, LocalDate asOfDate, Instant knownAt);

}
