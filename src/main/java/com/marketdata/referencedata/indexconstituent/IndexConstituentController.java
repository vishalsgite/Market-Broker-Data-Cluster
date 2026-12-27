package com.marketdata.referencedata.indexconstituent;

import org.springframework.http.ResponseEntity;
import org.springframework.web.bind.annotation.GetMapping;
import org.springframework.web.bind.annotation.PathVariable;
import org.springframework.web.bind.annotation.PostMapping;
import org.springframework.web.bind.annotation.RequestBody;
import org.springframework.web.bind.annotation.RequestMapping;
import org.springframework.web.bind.annotation.RequestParam;
import org.springframework.web.bind.annotation.RestController;

import java.time.Instant;
import java.time.LocalDate;
import java.time.ZoneId;
import java.util.List;
import java.util.UUID;

/**
 * Validated-import and point-in-time query REST surface for index constituent membership
 * and weights (Task 2.12). No automated, reliably-available-without-cost NSE index
 * constituent feed was established during this batch (see KNOWN_ISSUES.md); this endpoint
 * is the supported ingestion path -- a validated manual/scripted import.
 */
@RestController
@RequestMapping("/api/v1/reference-data/index-constituents")
public class IndexConstituentController {

    private final IndexConstituentRepository repository;

    public IndexConstituentController(IndexConstituentRepository repository) {
        this.repository = repository;
    }

    @PostMapping("/{indexCode}/membership")
    public ResponseEntity<IndexConstituentMembership> importMembership(
            @PathVariable String indexCode, @RequestBody IndexConstituentMembershipImportRequest request
    ) {
        return ResponseEntity.ok(repository.upsertMembership(indexCode, request.constituentCanonicalInstrumentId(),
                request.constituentSymbol(), request.effectiveFrom(), request.announcementTimestamp(),
                request.membershipObservedAt(), request.sourceOrganization(), request.sourceReference()));
    }

    @PostMapping("/{indexCode}/membership/{constituentCanonicalInstrumentId}/close")
    public ResponseEntity<Void> closeMembership(
            @PathVariable String indexCode, @PathVariable UUID constituentCanonicalInstrumentId,
            @RequestParam LocalDate effectiveTo
    ) {
        repository.closeMembership(indexCode, constituentCanonicalInstrumentId, effectiveTo);
        return ResponseEntity.noContent().build();
    }

    @PostMapping("/{indexCode}/weights")
    public ResponseEntity<IndexConstituentWeight> importWeight(
            @PathVariable String indexCode, @RequestBody IndexConstituentWeightImportRequest request
    ) {
        return ResponseEntity.ok(repository.upsertWeight(indexCode, request.constituentCanonicalInstrumentId(),
                request.weightObservationDate(), request.weightPercent(), request.sourceOrganization(), request.sourceReference()));
    }

    @GetMapping("/{indexCode}/membership")
    public ResponseEntity<List<IndexConstituentMembership>> findMembershipAsOf(
            @PathVariable String indexCode, @RequestParam(required = false) LocalDate asOf,
            @RequestParam(required = false) Instant knownAt
    ) {
        if (knownAt != null) {
            LocalDate date = asOf == null ? knownAt.atZone(ZoneId.of("Asia/Kolkata")).toLocalDate() : asOf;
            return ResponseEntity.ok(repository.findMembershipAsOf(indexCode, date, knownAt));
        }
        LocalDate effectiveAsOf = asOf == null ? LocalDate.now() : asOf;
        return ResponseEntity.ok(repository.findMembershipAsOf(indexCode, effectiveAsOf));
    }
}
