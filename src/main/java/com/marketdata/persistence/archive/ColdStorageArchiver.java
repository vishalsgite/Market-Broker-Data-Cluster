package com.marketdata.persistence.archive;

import com.marketdata.persistence.entity.ArchiveManifestEntity;

import java.time.LocalDate;

public interface ColdStorageArchiver {
    ArchiveManifestEntity archiveTradingDayTicks(LocalDate tradingDate);

    /** Reproduce the archived content from the current authoritative rows before retiring any chunk. */
    default boolean matchesVerifiedTicks(ArchiveManifestEntity manifest) {
        return false;
    }
}