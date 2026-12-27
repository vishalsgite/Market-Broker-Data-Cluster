package com.marketdata.referencedata.indexconstituent;

import java.time.Instant;
import java.time.LocalDate;
import java.util.UUID;

public record IndexConstituentMembershipImportRequest(
        UUID constituentCanonicalInstrumentId,
        String constituentSymbol,
        LocalDate effectiveFrom,
        Instant announcementTimestamp,
        Instant membershipObservedAt,
        String sourceOrganization,
        String sourceReference
) {
    public IndexConstituentMembershipImportRequest {
        requireExactClocks(announcementTimestamp, membershipObservedAt);
    }

    // PostgreSQL rounds finer instants on bind. Never make a roster knowable early.
    static void requireExactClocks(Instant announcement, Instant observed) {
        if ((announcement != null && announcement.getNano() % 1000 != 0)
                || (observed != null && observed.getNano() % 1000 != 0)) {
            throw new IllegalArgumentException("Membership timestamps must have microsecond precision or coarser");
        }
    }
}
