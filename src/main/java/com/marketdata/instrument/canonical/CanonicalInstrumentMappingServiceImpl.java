package com.marketdata.instrument.canonical;

import java.time.Instant;
import java.util.ArrayList;
import java.util.List;
import java.util.Optional;
import java.util.UUID;

import org.springframework.context.ApplicationEventPublisher;
import org.springframework.stereotype.Service;
import org.springframework.transaction.annotation.Isolation;
import org.springframework.transaction.annotation.Transactional;

/**
 * Default {@link CanonicalInstrumentMappingService}. Correctness notes:
 *
 * <ul>
 *   <li>Canonical ids are derived deterministically ({@link CanonicalInstrumentIdGenerator}),
 *       so canonical-instrument creation is a plain idempotent upsert, not a racy
 *       lookup-then-insert.
 *   <li>Per-(provider, providerInstrumentId) registrations are serialized via a small
 *       lock stripe (mirroring the pattern already used in
 *       {@code MarketDataQualityValidatorImpl#tokenLocks}) so that "read active mapping,
 *       decide duplicate/update, write new row + sync log entry" is atomic with respect
 *       to concurrent registrations of the SAME key, while unrelated keys never contend.
 *   <li>{@link ProviderInstrumentMapping#isResolvableAt} is the single gate used by
 *       {@link #resolveCanonicalId}: an ACTIVE-but-INVALID or expired row is never
 *       resolvable, only auditable.
 * </ul>
 */
@Service
public class CanonicalInstrumentMappingServiceImpl implements CanonicalInstrumentMappingService {

    // Standalone pre-V56 contexts have no activation service. The full
    // application requires the authority bean and installs the V56 schema.
    @org.springframework.beans.factory.annotation.Autowired(required=false)
    private org.springframework.jdbc.core.JdbcTemplate db;
    @org.springframework.beans.factory.annotation.Autowired(required=false)
    private HistoricalContracts vintages;
    private final CanonicalInstrumentRepository canonicalInstrumentRepository;
    private final ProviderInstrumentMappingRepository mappingRepository;
    private final ApplicationEventPublisher eventPublisher;
    private final Object[] keyLocks = new Object[1024];

    public CanonicalInstrumentMappingServiceImpl(
            CanonicalInstrumentRepository canonicalInstrumentRepository,
            ProviderInstrumentMappingRepository mappingRepository,
            ApplicationEventPublisher eventPublisher
    ) {
        this.canonicalInstrumentRepository = canonicalInstrumentRepository;
        this.mappingRepository = mappingRepository;
        this.eventPublisher = eventPublisher;
        for (int i = 0; i < keyLocks.length; i++) {
            keyLocks[i] = new Object();
        }
    }

    private Object lockFor(ProviderName provider, String providerInstrumentId) {
        int hash = (provider.name() + "|" + providerInstrumentId).hashCode();
        int idx = Math.floorMod(hash, keyLocks.length);
        return keyLocks[idx];
    }

    /**
     * Registers (or idempotently re-confirms) one provider-instrument mapping.
     *
     * <p><b>Finding C1 fix:</b> this method performs several separate repository
     * writes (close previous mapping, insert new mapping version, append sync-log
     * entry). Each of those repository methods is individually {@code @Transactional}
     * with Spring's default {@code REQUIRED} propagation, so without an enclosing
     * transaction here they would each commit as independent, non-atomic
     * transactions -- a crash between them could leave the previous mapping closed
     * with no replacement, or a mapping row with no corresponding sync-log entry
     * (silently breaking Rust sidecar delta sync). Wrapping the whole method in a
     * single {@code @Transactional} boundary makes the inner calls join this one
     * transaction instead of each committing independently, so the entire mutation
     * is atomic: all of it commits, or none of it does. The in-process lock stripe
     * remains in place to serialize concurrent Java-side registrations of the same
     * key; the transaction boundary additionally protects against partial failure
     * and multi-instance deployments relying on the database's own guarantees.
     */
    @Override
    @Transactional
    public MappingRegistrationResult registerMapping(MappingRegistrationRequest request) {
        boolean roster=com.marketdata.instrument.kite.KiteMappingAuthority.installing();
        if (db!=null && !roster) {
            db.execute("LOCK TABLE provider_instrument_mappings IN SHARE ROW EXCLUSIVE MODE");
            if (request.provider()==ProviderName.KITE && db.queryForObject(
                    "SELECT EXISTS(SELECT FROM kite_master_activation WHERE retired_at IS NULL)",Boolean.class))
                throw new IllegalStateException("Active Kite identities require a roster transaction");
        }
        synchronized (lockFor(request.provider(), request.providerInstrumentId())) {
            MappingValidationResult validation = validate(request.attributes());
            UUID canonicalId = CanonicalInstrumentIdGenerator.generate(request.attributes());
            Instant now = Instant.now();

            // An invalid registration never creates/persists a canonical_instruments row —
            // the DB's own CHECK constraints must never be asked to accept malformed
            // financial data. The in-memory CanonicalInstrument is still constructed purely
            // so the caller gets a fully-formed result to inspect/log, but it is NOT
            // guaranteed findable via canonicalInstrumentRepository.findById afterwards when
            // validation failed, and the mapping row itself stores a null canonical id.
            boolean createdCanonical = false;
            if (validation.isValid()) {
                if (db!=null && db.queryForObject("""
                        SELECT EXISTS(SELECT FROM canonical_instruments c
                          WHERE c.canonical_instrument_id=? AND (c.lot_size<>? OR c.tick_size<>?)
                          AND EXISTS (SELECT FROM provider_instrument_mappings m
                             WHERE m.canonical_instrument_id=c.canonical_instrument_id AND m.provider<>?
                               AND m.effective_to IS NULL AND m.validation_status='VALID'))
                        """,Boolean.class,canonicalId,request.attributes().lotSize(),request.attributes().tickSize(),
                        request.provider().name()))
                    throw new IllegalStateException("Conflicting active contract specifications across providers");
                createdCanonical = canonicalInstrumentRepository.upsertIfAbsent(toCanonicalInstrument(canonicalId, request.attributes(), now));
            }
            CanonicalInstrument canonicalInstrument = validation.isValid()
                    ? canonicalInstrumentRepository.findById(canonicalId)
                        .orElseThrow(() -> new IllegalStateException("canonical instrument vanished immediately after upsert: " + canonicalId))
                    : toCanonicalInstrument(canonicalId, request.attributes(), now);

            UUID persistedCanonicalId = validation.isValid() ? canonicalId : null;

            Optional<ProviderInstrumentMapping> existingActive =
                    mappingRepository.findActiveMapping(request.provider(), request.providerInstrumentId());

            if (existingActive.isPresent()) {
                ProviderInstrumentMapping current = existingActive.get();
                boolean sameTarget = java.util.Objects.equals(current.canonicalInstrumentId(), persistedCanonicalId);
                boolean sameValidation = current.validationStatus() == validation.status();
                if (sameTarget && sameValidation) {
                    // Duplicate mapping: idempotent no-op. No new version, no sync log entry,
                    // no error — re-registering the same fact must never be treated as a conflict.
                    return new MappingRegistrationResult(current, canonicalInstrument, createdCanonical, false, current.mappingVersion());
                }
                // Mapping update / version transition: close out the old row and insert a new,
                // higher-versioned one pointing at the (possibly different) canonical instrument.
                mappingRepository.closeMapping(current.id(), now, MappingStatus.SUPERSEDED);
            }

            long nextVersion = mappingRepository.nextMappingVersion(request.provider(), request.providerInstrumentId());
            ProviderInstrumentMapping newMapping = new ProviderInstrumentMapping(
                    0L,
                    request.provider(),
                    request.providerInstrumentId(),
                    persistedCanonicalId,
                    request.attributes().exchange(),
                    request.attributes().segment(),
                    nextVersion,
                    now,
                    null,
                    request.mappingSource(),
                    MappingStatus.ACTIVE,
                    validation.status(),
                    validation.violations(),
                    now
            );
            ProviderInstrumentMapping inserted = mappingRepository.insert(newMapping);

            MappingEntryStatus syncStatus = validation.isValid() ? MappingEntryStatus.ACTIVE : MappingEntryStatus.REVOKED;
            String syncCanonicalId = validation.isValid() ? canonicalId.toString() : null;
            long syncVersion = mappingRepository.appendSyncLog(request.provider(), request.providerInstrumentId(), syncCanonicalId, syncStatus);

            MappingRegistrationResult result = new MappingRegistrationResult(inserted, canonicalInstrument, createdCanonical, true, syncVersion);
            // A roster transaction exposes one complete snapshot. Per-row callbacks
            // must not publish a partially installed or rolled-back activation.
            if (!com.marketdata.instrument.kite.KiteMappingAuthority.installing())
                eventPublisher.publishEvent(new MappingChangedEvent(syncVersion, result));
            return result;
        }
    }

    /**
     * R5 fix: point-in-time resolution must consult the full mapping history, not only the
     * currently-active row. {@code findActiveMapping} alone is correct for "resolve as of now",
     * but for an {@code asOf} in the past it can incorrectly return empty (or, in principle,
     * mis-point) when the provider token's mapping has since been superseded by a newer version:
     * the currently-active row's {@code effectiveFrom} window would not cover a past {@code asOf}
     * at all. This walks every mapping version ever recorded for (provider, providerInstrumentId)
     * and returns the one whose validity window actually contains {@code asOf} — which may be a
     * SUPERSEDED or EXPIRED row, not necessarily the current ACTIVE one. A REVOKED row is never
     * resolvable regardless of its time window (administrative revocation, not a genuine
     * provider-side identity change). Never fabricates an identity: if no historical version's
     * window covers {@code asOf}, this returns empty rather than falling back to the active row.
     */
    // V56 requires activation evidence. Use mapping history as a second
    // constraint so that administrative revocation remains authoritative.
    private List<CoverageInterval> qualified(String id,Instant from,Instant to) {
        return db.query("""
                SELECT greatest(a.applied_at,m.effective_from),least(a.retired_at,m.effective_to),
                       b.canonical_instrument_id
                FROM kite_master_activation a JOIN kite_activation_binding b USING(activation)
                JOIN provider_instrument_mappings m ON m.provider='KITE' AND m.provider_instrument_id=?
                  AND b.instrument_token::text=m.provider_instrument_id
                  AND b.mapping_version=m.mapping_version AND m.canonical_instrument_id=b.canonical_instrument_id
                WHERE a.applied_at IS NOT NULL AND a.applied_at<=?
                  AND (a.retired_at IS NULL OR a.retired_at>?) AND m.mapping_status<>'REVOKED'
                  AND m.validation_status='VALID' ORDER BY a.activation
                """,(rs,n)->new CoverageInterval(rs.getTimestamp(1).toInstant(),
                rs.getTimestamp(2)==null?Instant.MAX:rs.getTimestamp(2).toInstant(),rs.getObject(3,UUID.class)),
                id,java.sql.Timestamp.from(to.truncatedTo(java.time.temporal.ChronoUnit.MICROS)),
                java.sql.Timestamp.from(from.truncatedTo(java.time.temporal.ChronoUnit.MICROS)));
    }

    @Override
    public Optional<UUID> resolveCanonicalId(ProviderName provider, String providerInstrumentId, Instant asOf) {
        if (db!=null && provider==ProviderName.KITE) {
            var matches=qualified(providerInstrumentId,asOf,asOf).stream()
                    .filter(i->!asOf.isBefore(i.start()) && asOf.isBefore(i.end())).toList();
            return matches.size()==1 ? Optional.of(matches.getFirst().canonicalId()) : Optional.empty();
        }
        List<ProviderInstrumentMapping> history = mappingRepository.findMappingHistory(provider, providerInstrumentId);
        var matching = history.stream().filter(m -> isResolvableAsOfHistorically(m, asOf)).limit(2).toList();
        return matching.size() == 1 ? Optional.of(matching.getFirst().canonicalInstrumentId()) : Optional.empty();
    }

    private static boolean isResolvableAsOfHistorically(ProviderInstrumentMapping mapping, Instant asOf) {
        if (mapping.validationStatus() != ValidationStatus.VALID || mapping.canonicalInstrumentId() == null) {
            return false;
        }
        if (mapping.mappingStatus() == MappingStatus.REVOKED) {
            return false;
        }
        if (asOf.isBefore(mapping.effectiveFrom())) {
            return false;
        }
        return mapping.effectiveTo() == null || asOf.isBefore(mapping.effectiveTo());
    }

    /**
     * Residual Part-1 remediation (item 1): an A -&gt; B -&gt; A mapping-validity transition is
     * invisible to a two-endpoint check (both {@code job.startTime()} and {@code job.endTime()}
     * resolve to A even though B was genuinely in effect for part of the range). This walks the
     * full mapping-version history exactly like {@link #resolveCanonicalId} does for a single
     * instant, but collects every distinct canonical id whose validity window overlaps any part
     * of {@code [from, to)} rather than stopping at the first match for one instant.
     */
    @Override
    public List<UUID> resolveDistinctCanonicalIdsOverlapping(
            ProviderName provider, String providerInstrumentId, Instant from, Instant to) {
        List<ProviderInstrumentMapping> history = mappingRepository.findMappingHistory(provider, providerInstrumentId);
        if (db!=null && provider==ProviderName.KITE)
            return qualified(providerInstrumentId,from,to).stream()
                    .filter(i->i.start().isBefore(to) && i.end().isAfter(from))
                    .map(CoverageInterval::canonicalId).distinct().toList();
        java.util.LinkedHashSet<UUID> distinct = new java.util.LinkedHashSet<>();
        for (ProviderInstrumentMapping mapping : history) {
            if (mapping.validationStatus() != ValidationStatus.VALID
                    || mapping.canonicalInstrumentId() == null
                    || mapping.mappingStatus() == MappingStatus.REVOKED) {
                continue;
            }
            boolean overlaps = mapping.effectiveFrom().isBefore(to)
                    && (mapping.effectiveTo() == null || mapping.effectiveTo().isAfter(from));
            if (overlaps) {
                distinct.add(mapping.canonicalInstrumentId());
            }
        }
        return List.copyOf(distinct);
    }

    /**
     * R1.03 fix: see {@link CanonicalInstrumentMappingService#resolveMappingCoverage} for the
     * rationale. Builds every valid, resolvable mapping-version interval clipped to
     * {@code [from, to)}, sorts by start, then walks them left-to-right tracking how far the
     * interval has been continuously covered so far:
     * <ul>
     *   <li>a clipped interval starting strictly after the current coverage cursor means an
     *       uncovered gap exists immediately before it ({@code NO_CONTINUOUS_MAPPING});</li>
     *   <li>two clipped intervals that overlap in time with DIFFERENT canonical ids are a
     *       genuine identity conflict, not a transition (also surfaced via
     *       {@code AMBIGUOUS_MULTIPLE_IDENTITIES}, distinguishable via the returned distinct-id
     *       list having &gt;1 entry even though no gap was found);</li>
     *   <li>if the walk reaches {@code to} with no gap and exactly one distinct canonical id was
     *       used throughout, coverage is {@code FULLY_RESOLVED}.</li>
     * </ul>
     */
    @Override
    public MappingCoverageResult resolveMappingCoverage(
            ProviderName provider, String providerInstrumentId, Instant from, Instant to) {
        if (!from.isBefore(to)) {
            return MappingCoverageResult.noMapping();
        }
        List<ProviderInstrumentMapping> history = mappingRepository.findMappingHistory(provider, providerInstrumentId);
        List<CoverageInterval> clipped = new ArrayList<>();
        if (db!=null && provider==ProviderName.KITE) {
            for (var entry:qualified(providerInstrumentId,from,to)) {
                var start=entry.start().isAfter(from)?entry.start():from;
                var end=entry.end().isBefore(to)?entry.end():to;
                if (start.isBefore(end)) clipped.add(new CoverageInterval(start,end,entry.canonicalId()));
            }
        } else for (ProviderInstrumentMapping mapping : history) {
            if (mapping.validationStatus() != ValidationStatus.VALID
                    || mapping.canonicalInstrumentId() == null
                    || mapping.mappingStatus() == MappingStatus.REVOKED) {
                continue;
            }
            Instant effFrom = mapping.effectiveFrom();
            Instant effTo = mapping.effectiveTo() == null ? Instant.MAX : mapping.effectiveTo();
            Instant clippedFrom = effFrom.isAfter(from) ? effFrom : from;
            Instant clippedTo = effTo.isBefore(to) ? effTo : to;
            if (clippedFrom.isBefore(clippedTo)) {
                clipped.add(new CoverageInterval(clippedFrom, clippedTo, mapping.canonicalInstrumentId()));
            }
        }
        if (clipped.isEmpty()) {
            return MappingCoverageResult.noMapping();
        }
        clipped.sort(java.util.Comparator.comparing(CoverageInterval::start));

        java.util.LinkedHashSet<UUID> distinctIds = new java.util.LinkedHashSet<>();
        Instant coveredUpTo = from;
        boolean gapFound = false;
        for (CoverageInterval interval : clipped) {
            if (interval.start().isAfter(coveredUpTo)) {
                gapFound = true;
            }
            distinctIds.add(interval.canonicalId());
            if (interval.end().isAfter(coveredUpTo)) {
                coveredUpTo = interval.end();
            }
        }
        if (coveredUpTo.isBefore(to)) {
            gapFound = true;
        }

        List<UUID> distinctIdList = List.copyOf(distinctIds);
        if (gapFound) {
            return MappingCoverageResult.noContinuousMapping(distinctIdList);
        }
        if (distinctIdList.size() > 1) {
            return MappingCoverageResult.ambiguousMultipleIdentities(distinctIdList);
        }
        return MappingCoverageResult.fullyResolved(distinctIdList.get(0));
    }

    private record CoverageInterval(Instant start, Instant end, UUID canonicalId) {
    }

    /**
     * Finding C2 fix: {@code currentSyncVersion()} and {@code findAllActive()} are two
     * separate SQL statements. Under Postgres's default READ COMMITTED isolation each
     * statement gets its own fresh snapshot, so a mapping change committed by another
     * transaction between these two calls could produce a version that does not
     * actually correspond to the rows read (or vice versa). {@code REPEATABLE_READ} in
     * Postgres is full snapshot isolation: every statement in this transaction sees
     * the same consistent snapshot of the database, regardless of call order, so the
     * returned version and rows are guaranteed to represent one consistent state.
     */
    @Override
    @Transactional(readOnly = true, isolation = Isolation.REPEATABLE_READ)
    public MappingSnapshot buildFullSnapshot() {
        long version = mappingRepository.currentSyncVersion();
        List<MappingSnapshotEntry> entries = new ArrayList<>();
        Instant now = Instant.now();
        for (ProviderInstrumentMapping mapping : mappingRepository.findAllActive()) {
            if (mapping.isResolvableAt(now)) {
                entries.add(new MappingSnapshotEntry(
                        mapping.provider(),
                        mapping.providerInstrumentId(),
                        mapping.canonicalInstrumentId().toString(),
                        MappingEntryStatus.ACTIVE
                ));
            }
        }
        return new MappingSnapshot(version, entries);
    }

    @Override
    public Optional<MappingDelta> buildDeltaSince(long baseVersion) {
        List<MappingSyncLogRow> rows = mappingRepository.findSyncLogSince(baseVersion);
        if (rows.isEmpty()) {
            return Optional.empty();
        }
        List<MappingSnapshotEntry> entries = new ArrayList<>(rows.size());
        long newVersion = baseVersion;
        for (MappingSyncLogRow row : rows) {
            entries.add(new MappingSnapshotEntry(
                    row.provider(),
                    row.providerInstrumentId(),
                    row.canonicalInstrumentId(),
                    row.entryStatus()
            ));
            newVersion = Math.max(newVersion, row.syncVersion());
        }
        return Optional.of(new MappingDelta(baseVersion, newVersion, entries));
    }

    @Override
    public long currentSyncVersion() {
        return mappingRepository.currentSyncVersion();
    }

    private static CanonicalInstrument toCanonicalInstrument(UUID canonicalId, CanonicalInstrumentAttributes attributes, Instant now) {
        return new CanonicalInstrument(
                canonicalId,
                attributes.instrumentClass(),
                attributes.underlying(),
                attributes.expiryDate(),
                attributes.strikePrice(),
                attributes.optionType(),
                attributes.exchange(),
                attributes.segment(),
                attributes.lotSize(),
                attributes.tickSize(),
                attributes.tradingSymbol(),
                CanonicalInstrumentStatus.ACTIVE,
                attributes.contractValidFrom(),
                attributes.contractValidTo(),
                now,
                now
        );
    }

    /**
     * Structural validation (mandate: "unknown instruments are rejected or
     * quarantined"). This does not reject the HTTP/call-level request — the
     * mapping is still persisted (as INVALID) for audit — it only controls
     * whether the resulting mapping can ever resolve.
     */
    static MappingValidationResult validate(CanonicalInstrumentAttributes attributes) {
        List<String> violations = new ArrayList<>();
        if (attributes.exchange() == null || attributes.exchange().isBlank()) {
            violations.add("exchange is required");
        }
        if (attributes.segment() == null || attributes.segment().isBlank()) {
            violations.add("segment is required");
        }
        if (attributes.tradingSymbol() == null || attributes.tradingSymbol().isBlank()) {
            violations.add("tradingSymbol is required");
        }
        boolean index = attributes.instrumentClass() == InstrumentClass.INDEX;
        if (attributes.lotSize() < (index ? 0 : 1)) {
            violations.add(index ? "index lotSize must be nonnegative" : "lotSize must be strictly positive");
        }
        if (attributes.tickSize() == null || attributes.tickSize().signum() < (index ? 0 : 1)) {
            violations.add(index ? "index tickSize must be present and nonnegative" : "tickSize must be strictly positive");
        }
        boolean isDerivative = attributes.instrumentClass() == InstrumentClass.FUTURE
                || attributes.instrumentClass() == InstrumentClass.OPTION;
        if (isDerivative && attributes.expiryDate() == null) {
            violations.add(attributes.instrumentClass() + " requires expiryDate");
        }
        if (attributes.instrumentClass() == InstrumentClass.OPTION
                && (attributes.strikePrice() == null || attributes.strikePrice().signum() <= 0)) {
            violations.add("OPTION requires a strictly positive strikePrice");
        }
        if (attributes.instrumentClass() == InstrumentClass.OPTION && attributes.optionType() == null) {
            violations.add("OPTION requires optionType");
        }
        if (!isDerivative && (attributes.expiryDate() != null || attributes.strikePrice() != null || attributes.optionType() != null)) {
            violations.add(attributes.instrumentClass() + " must not carry derivative attributes");
        }
        if (attributes.instrumentClass() == InstrumentClass.FUTURE
                && (attributes.strikePrice() != null || attributes.optionType() != null)) {
            violations.add("FUTURE must not have strikePrice/optionType");
        }
        return violations.isEmpty() ? MappingValidationResult.valid() : MappingValidationResult.invalid(violations);
    }

    @Override
    public MappingCoverageResult historicalCoverage(ProviderName provider, long token, Instant from, Instant to) {
        if (vintages != null && (provider == ProviderName.KITE || provider == ProviderName.DHAN))
            return vintages.resolve(provider, token, from, to).map(HistoricalContracts.Selection::coverage)
                    .orElseGet(MappingCoverageResult::noMapping);
        // Compatibility for standalone pre-V62 readers. Never retry an unresolved V62 query against V10.
        if (provider == ProviderName.KITE)
            return resolveMappingCoverage(provider, Long.toString(token), from, to);
        if (db == null || provider != ProviderName.DHAN || !from.isBefore(to))
            return MappingCoverageResult.noMapping();

        // A V10 chart request uses a master token, unlike the composite native Dhan key.
        // Require the exact configured snapshot, installed before this interval, and
        // agreement of the two independently registered economic identities.
        var keys = db.query("""
                SELECT h.exchange_segment,h.security_id,a.retired_at
                  FROM dhan_historical_instrument_mappings h
                  JOIN kite_master_activation a ON a.version_id=h.version_id
                  JOIN kite_activation_binding b ON b.activation=a.activation AND b.instrument_token=h.instrument_token
                 WHERE h.instrument_token=? AND h.created_at<=? AND a.applied_at<=?
                   AND (a.retired_at IS NULL OR a.retired_at>?)
                """, (rs,n) -> {
            var end = rs.getTimestamp(3);
            if (end != null && end.toInstant().isBefore(to)) return null;
            try {
                var segment = com.marketdata.connectivity.dhan.DhanExchangeSegment.valueOf(rs.getString(1));
                return new com.marketdata.connectivity.dhan.DhanInstrumentKey(segment,
                        Long.parseLong(rs.getString(2))).compositeToken();
            } catch (IllegalArgumentException invalid) {
                return null;
            }
        }, token, cut(from), cut(from), cut(from));
        if (keys.size()!=1 || keys.getFirst()==null) return MappingCoverageResult.noMapping();
        var local = resolveMappingCoverage(ProviderName.KITE,Long.toString(token),from,to);
        var remote = resolveMappingCoverage(provider,Long.toString(keys.getFirst()),from,to);
        return local.isFullyResolved() && remote.isFullyResolved()
                && local.canonicalInstrumentId().equals(remote.canonicalInstrumentId())
                ? remote : MappingCoverageResult.noMapping();
    }

    private static java.sql.Timestamp cut(Instant instant) {
        return java.sql.Timestamp.from(instant.truncatedTo(java.time.temporal.ChronoUnit.MICROS));
    }
}
