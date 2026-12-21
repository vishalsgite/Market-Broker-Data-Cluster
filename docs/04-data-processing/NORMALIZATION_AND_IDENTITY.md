# Normalization & Canonical Identity (Service 1 — Market Broker Data Cluster, MBDC)

> Scope: the tick normalization pipeline (`com.marketdata.normalization.*`) and the
> canonical instrument identity / provider-mapping subsystem
> (`com.marketdata.instrument.canonical.*`, `com.marketdata.instrument.resolver.*`,
> provider sync services, and the Rust-sidecar mapping bridge). Every statement below
> is grounded in the source files listed in "Source files inspected". Where the code
> is ambiguous or the behavior is only partially wired, this is flagged explicitly
> rather than guessed.

## 1. Overview / purpose

Service 1 ingests raw broker-native tick packets (`RawQuotePacket`, decoded from the
Kite WebSocket binary wire format — see `PIPELINE_SOURCE_KITE_WS` in
`MarketDataNormalizationServiceImpl`), converts each one into an exchange-agnostic
`NormalizedTick`, validates it, feeds it into the in-memory 1-minute candle
aggregator, and publishes it to Kafka. In parallel, a separate subsystem
(`com.marketdata.instrument.canonical`) resolves every broker-native instrument
identifier (Kite token / Dhan security id / Angel One token) to a single, stable,
provider-independent `CanonicalInstrumentId`, used for Kafka partitioning and
cross-provider joins.

**Important scoping note (grounded in `PartitionKeyResolver`'s own Javadoc):** as of
the inspected code, the live Java tick-normalization path
(`MarketDataNormalizationServiceImpl` → `DefaultTickNormalizationMapper`) does **not**
call `CanonicalInstrumentIdResolver`/`CanonicalInstrumentMappingService` at all. It
resolves instrument *metadata* (exchange, segment, lot size, tick size, trading
symbol) via `InstrumentResolver.resolveByToken`, which is a completely separate,
provider-specific (`Instrument`/`DerivativeContract`) in-memory cache — not the
canonical-instrument-id cache. Canonical-id resolution for Kafka partitioning is
performed downstream, when `EventMetadata` is built for publishing (not inspected
here beyond `PartitionKeyResolver`), and currently falls back to a provider-qualified
raw token (`"kite:" + instrumentToken`) whenever no canonical id has been resolved
for that tick, per the Phase 3 decision documented in `PartitionKeyResolver`. Dhan
and Angel One ticks are decoded/canonicalized/published entirely by the Rust
sidecar and never pass through this Java pipeline.

```mermaid
flowchart TD
    subgraph Ingestion
        A[RawQuotePacket<br/>Kite WS binary decode]
    end

    subgraph "Normalization (per tick)"
        B["NormalizationPipelineListener<br/>@EventListener onRawQuotePacketDecoded"]
        C["MarketDataNormalizationServiceImpl<br/>.normalizeAndRoute"]
        D["InstrumentResolver<br/>.resolveByToken (metadata only)"]
        E["DefaultTickNormalizationMapper<br/>.mapToNormalizedEvent"]
        E1["ExchangeTimestampNormalizer"]
        E2["VolumeAndOiNormalizer"]
        E3["DepthNormalizationMapper"]
        F["MarketDataQualityValidator<br/>.validate"]
    end

    subgraph "Canonical identity (separate subsystem, not in the per-tick hot path above)"
        G["CanonicalInstrumentMappingService<br/>.registerMapping / .resolveCanonicalId"]
        H["CanonicalInstrumentIdResolver<br/>(provider,token) -> canonicalId cache"]
        I["Provider mapping sync services<br/>(Kite / Dhan / Angel One)"]
    end

    subgraph "Candle / publish handoff"
        J["CandleAggregator.processTick"]
        K["MarketDataPublishingService<br/>.publishNormalizedTick"]
        L["PartitionKeyResolver.resolve<br/>(canonicalId, else provider-qualified token fallback)"]
        M["ApplicationEventPublisher<br/>.publishEvent(EnrichedNormalizedEvent)"]
    end

    A --> B --> C
    C --> D
    C --> E
    E --> E1
    E --> E2
    E --> E3
    C --> F
    F -->|valid| J
    C --> K --> L
    C --> M

    I -->|registerMapping| G
    G -->|MappingChangedEvent AFTER_COMMIT| H
    G -->|MappingChangedEvent AFTER_COMMIT| RustMappingSyncService
    H -.->|used by downstream code,<br/>e.g. StalePartitionReprocessingScheduler,<br/>not by the tick hot path| K
```

## 2. Tick normalization pipeline

Entry point: `NormalizationPipelineListener.onRawQuotePacketDecoded` (a Spring
`@EventListener`) calls `MarketDataNormalizationService.normalizeAndRoute`, whose
only implementation is `MarketDataNormalizationServiceImpl.normalizeAndRoute`.

Step-by-step, from `MarketDataNormalizationServiceImpl.normalizeAndRouteWithTrace`:

1. **Trace/MDC setup.** `normalizeAndRoute` allocates a trace id
   (`NumericTraceIdAllocator.nextId()`), starts a `TraceContext`, and sets MDC
   logging context before delegating to the private
   `normalizeAndRouteWithTrace` method (cleared in a `finally`).
2. **Instrument metadata lookup.** `instrumentResolver.resolveByToken(rawPacket.instrumentToken())`
   — an in-memory, sub-microsecond lookup against `InMemoryInstrumentResolver`'s
   current `ResolverLookupState` snapshot. Comment in the code: "Sub-microsecond
   In-Memory Instrument Metadata Lookup". Returns `null` (not an exception) if the
   token is unknown.
3. **Mapping to a normalized event.** `normalizationMapper.mapToNormalizedEvent(rawPacket, instrument, ingressTimestamp)`,
   implemented by `DefaultTickNormalizationMapper`:
   - **Price scale resolution:** `priceConverter.resolveScaleSpec(resolvedInstrument)` (the
     `PriceUnitConverter` itself was not in the requested file list and is not
     analyzed here beyond its use as a dependency).
   - **Timestamp normalization:** `timestampNormalizer.normalizeTimestamp(rawPacket.exchangeTimestamp(), rawPacket.lastTradedTimestamp(), systemIngressTime, tickType)`,
     implemented by `ExchangeTimestampNormalizer` (see §2.1 below).
   - **Price normalization:** `priceConverter.toNormalizedPrice(...)` applied to last/average/open/high/low/close
     prices (each stored in paise on the wire).
   - **Volume/OI normalization:** `volumeNormalizer.normalizeLastTradedQuantity`,
     `.normalizeCumulativeVolume`, `.normalizeOpenInterest` (called twice, for OI and
     day-high/day-low OI), `.normalizeOrderBookTotalQuantity` — implemented by
     `VolumeAndOiNormalizer` (see §2.2).
   - **Depth normalization:** `depthMapper.mapDepth(rawPacket.depth(), scaleSpec)`,
     implemented by `DepthNormalizationMapper` (see §2.3).
   - **Context assembly:** builds a `NormalizationContext` record carrying the
     resolved `Instrument`, `PriceScaleSpec`, both timestamps, the `TimestampSource`,
     and `ingressNanos`.
   - **Result assembly:** builds a `NormalizedTick` (the canonical tick model used
     downstream) and wraps it, together with day OHLC/previous-close/book-quantity
     fields and the `NormalizationContext`, into an `EnrichedNormalizedEvent`.
4. **Stage latency metric.** `metricsFacade.recordStageLatency("normalization", normElapsedNanos)`.
5. **Quality gate.** `instrumentResolver.withCurrentInstrument(tick.instrumentToken(), ...)`
   re-reads the *current* resolved instrument (under `InMemoryInstrumentResolver`'s
   read lock) and calls `qualityValidator.validate(tick, "KITE_WEBSOCKET_BINARY", resolvedInstrument-or-null)`,
   passing `null` instead of the originally-resolved instrument if the resolver's
   cache was hot-reloaded in between (`Objects.equals(resolvedInstrument, current.orElse(null))`
   gate) — i.e. a mid-flight instrument-master reload invalidates the previously
   resolved metadata for in-flight ticks rather than silently using stale data. If
   `!qualityResult.isValid() || qualityResult.isQuarantined()`, the method returns a
   failure result immediately; a comment notes the tick was "routed to Kafka DLQ by
   MarketDataQualityValidator" (that routing itself lives inside the validator, not
   inspected here).
6. **ATM strategy update.** `atmOptionStrategy.updateSpotPriceFromTick(tick)` — kept
   current "before downstream publication or persistence can fail" per the inline
   comment.
7. **Candle aggregation.** `candleAggregator.processTick(tick)` — routes the
   validated tick to the in-memory 1-minute candle aggregator (this is the "candle
   pipeline handoff" referenced in the diagram above; the aggregator's internals are
   out of scope for this document).
8. **Kafka publish.** `publishingService.publishNormalizedTick(tick, traceId)`,
   with an async completion callback that records end-to-end latency
   (`metricsFacade.recordE2eLatency`) when `rawPacket.ingressNanos() > 0`.
9. **Local fan-out event.** `eventPublisher.publishEvent(enrichedEvent)` — the
   `EnrichedNormalizedEvent` is published as a Spring application event "for local
   Redis Quote Cache / Persistence Buffer" per the inline comment (consumers of this
   event were not in the requested file list).
10. **Result.** Returns `NormalizationResult.success(enrichedEvent, totalDurationNanos)`.

Any exception during steps 2–3 is caught, logged, and converted to
`NormalizationResult.failure(e.getMessage(), elapsed)` — normalization failures are
not re-thrown to the event listener.

### 2.1 Timestamp normalization (`ExchangeTimestampNormalizer`)

The Java live receipt is captured before asynchronous routing. The mapper uses the original envelope time even if normalization runs later. Legacy inputs without packet origin use the caller clock. Monotonic timing never supplies a wall clock.

LTP and tradable quote have no exchange time. Otherwise choose a valid raw exchange instant, then a valid last-trade fallback (minimum 2020-01-01 UTC). Label these EXCHANGE_WIRE and LAST_TRADED_FALLBACK respectively. Missing both yields MISSING. Beyond the permissible future skew, use receipt with CLAMPED_SKEW and retain both raw words separately.

### 2.2 Volume and OI

Require nonnegative representable native counts. LTP and index have no activity fields. Only logical FULL_OI carries OI in the Java Kite path. No lot conversion. Daily totals remain snapshots.

### 2.3 Depth

Return null for missing depth. Map five fixed ranks per side with immutable entries and protected arrays. Preserve individual zero fields in nonempty slots and map all-zero slots to EMPTY. Reject negative or overflowing signed quantities. Derived quote percentage requires a positive close. Redis holds prior values separately with their evidence clocks.

## 3. Canonical instrument identity model

### 3.1 `CanonicalInstrument`

A provider-independent instrument identity record
(`canonicalInstrumentId`, `instrumentClass`, `underlying`, `expiryDate`,
`strikePrice`, `optionType`, `exchange`, `segment`, `lotSize`, `tickSize`,
`tradingSymbol`, `status`, `contractValidFrom`, `contractValidTo`, `createdAt`,
`updatedAt`). Per its Javadoc: "Every broker-native identifier ... must resolve,
through a `ProviderInstrumentMapping`, to exactly one row here." The record's
compact constructor only enforces non-null-ness on structural fields (id, class,
exchange, segment, tradingSymbol, tickSize, status) — financial business
invariants (e.g. "OPTION must have a strike price") are enforced separately by
`CanonicalInstrumentMappingServiceImpl.validate`, not by this record itself, and
by the database's own CHECK constraints (not inspected here).

`CanonicalInstrumentStatus` is a 3-value enum: `ACTIVE`, `INACTIVE`, `DELISTED` —
described as "independent of any provider mapping" (i.e. this is the canonical
instrument's own administrative lifecycle, not a mapping's).

### 3.2 `CanonicalInstrumentIdGenerator` — deterministic id derivation

```java
// CanonicalInstrumentIdGenerator.java
public static UUID generate(CanonicalInstrumentAttributes attributes) {
    String identityKey = attributes.identityKey();
    return UUID.nameUUIDFromBytes(identityKey.getBytes(StandardCharsets.UTF_8));
}
```

The id is a **name-based UUID (`UUID.nameUUIDFromBytes`, i.e. UUIDv3/MD5 of the
key bytes)** derived from `CanonicalInstrumentAttributes.identityKey()`, defined
exactly as:

```java
// CanonicalInstrumentAttributes.java
String identityKey() {
    return String.join("|",
        nullToEmpty(exchange), nullToEmpty(segment), instrumentClass.name(),
        nullToEmpty(underlying),
        expiryDate == null ? "" : expiryDate.toString(),
        strikePrice == null ? "" : strikePrice.stripTrailingZeros().toPlainString(),
        optionType == null ? "" : optionType.name(),
        nullToEmpty(tradingSymbol));
}
// nullToEmpty(s) = s == null ? "" : s.trim().toUpperCase()
```

So the defining key is the pipe-joined tuple **(exchange, segment,
instrumentClass, underlying, expiryDate, strikePrice [trailing-zero-stripped
plain string], optionType, tradingSymbol)**, each string field trimmed and
upper-cased. Two registrations with an identical tuple — even from two different
providers, or the same provider re-synced — always produce the same UUID. This is
explicitly by design (per the class Javadoc): it makes canonical-instrument
creation an idempotent "upsert on id" rather than a racy lookup-then-insert. Note
that `lotSize`, `tickSize`, `contractValidFrom`, `contractValidTo` are **not**
part of the identity key — they are the "mutable operational fields" that
`CanonicalInstrumentRepository.upsertIfAbsent` refreshes in place on a repeat
registration with the same identity key (see §3.4 below and the `R21` regression
test `reRegistrationRefreshesMutableFieldsLikeLotSizeInsteadOfFreezingThem`).

### 3.3 `ProviderInstrumentMapping` — point-in-time model

```java
public record ProviderInstrumentMapping(
    long id, ProviderName provider, String providerInstrumentId,
    UUID canonicalInstrumentId, String exchange, String segment,
    long mappingVersion, Instant effectiveFrom, Instant effectiveTo,
    MappingSource mappingSource, MappingStatus mappingStatus,
    ValidationStatus validationStatus, List<String> validationViolations,
    Instant createdAt
) { ... }
```

Key facts, all directly from the code:

- Rows are **never mutated after creation**. "Superseding/revoking a mapping sets
  `effectiveTo`/`mappingStatus` on the OLD row ... and this new record represents
  either the new active row or an immutable historical snapshot of a prior one."
- `canonicalInstrumentId` is `null` **exactly** when `validationStatus != VALID` —
  an invalid registration is still persisted (for audit/quarantine) but points at
  nothing.
- `mappingVersion` is per-`(provider, providerInstrumentId)`, strictly positive
  (enforced in the compact constructor), and monotonically increasing (see
  `nextMappingVersion` in `ProviderInstrumentMappingRepository`).
- `isResolvableAt(Instant asOf)` is, per its own Javadoc, "the single source of
  truth" gate:
  ```java
  public boolean isResolvableAt(Instant asOf) {
      if (mappingStatus != MappingStatus.ACTIVE || validationStatus != ValidationStatus.VALID
              || canonicalInstrumentId == null) return false;
      if (asOf.isBefore(effectiveFrom)) return false;
      return effectiveTo == null || asOf.isBefore(effectiveTo);
  }
  ```
  Note this method only ever checks `mappingStatus == ACTIVE` — i.e. it answers
  "is this the mapping of record, right now resolvable" and is **not** used for
  historical point-in-time resolution of superseded rows (see §4.2).
- `MappingStatus`: `ACTIVE` ("the mapping of record"), `SUPERSEDED` ("replaced by a
  newer mapping version"), `EXPIRED` ("administratively time-boxed out ...
  without a replacement"), `REVOKED` ("manually revoked"). Its Javadoc states this
  is orthogonal to `ValidationStatus`: "a mapping can be ACTIVE yet INVALID (kept
  for audit, but never resolvable)".
- `ValidationStatus`: `VALID`, `INVALID`, `PENDING_VALIDATION` — "Only VALID
  mappings ever resolve a canonical id; INVALID rows are retained purely for
  audit."
- `MappingSource`: `INSTRUMENT_MASTER_SYNC`, `MANUAL_OVERRIDE`, `PROVIDER_API`.

Cross-reference (per `CURRENT_STATE_VALIDATED.md`, §3, "Canonical identity
resolution inconsistency — CONFIRMED"): `canonical_instruments` uses
`contract_valid_from`/`contract_valid_to DATE` for **contract** validity, which is
"distinct from `provider_instrument_mappings.effective_from/effective_to
TIMESTAMPTZ` for **mapping** validity — two different point-in-time axes." This
document's §3.2 (`contractValidFrom`/`contractValidTo` on `CanonicalInstrument`)
and §3.3 (`effectiveFrom`/`effectiveTo` on `ProviderInstrumentMapping`) are exactly
those two axes.

### 3.4 `CanonicalInstrumentRepository.upsertIfAbsent`

Per its Javadoc: inserts the instrument if its (deterministically derived) id is
not yet known; if it **is** already known, identity-defining fields are left
untouched ("they cannot legitimately differ for the same canonical id") but
mutable operational fields — lot size, tick size, trading symbol, status,
contract-valid-to — are refreshed to the latest supplied values, "R21" fix, so a
real-world mid-life change (e.g. an NSE lot-size revision) is not silently frozen
at first-registration values. Returns `true` only when a brand-new row was
inserted.

## 4. Point-in-time provider→canonical mapping resolution

There are **two distinct resolution entry points** in the code, with materially
different semantics — this divergence is itself a flagged known issue (§7).

### 4.1 `CanonicalInstrumentIdResolver` — "as of now", cache-only, hot-path

`CanonicalInstrumentIdResolver` is a `@Component` holding a
`ConcurrentHashMap<String, String>` keyed by `provider.name().toLowerCase() + ':' + providerInstrumentId`,
mapping to a canonical id string. Per its Javadoc, this exists specifically "for
the Java publish hot path (Phase 3 mandate: Kafka partitioning must use the
canonical instrument id ... and lookups must never make a per-tick DB/REST call)",
mirroring an existing Rust `InMemoryInstrumentMapper` pattern.

- **Startup load:** `@PostConstruct loadInitialSnapshot()` calls
  `mappingService.buildFullSnapshot()` and applies every entry. A failure here is
  caught and logged (`log.error`) rather than failing service startup — per the
  comment, "the resolver simply stays empty ... until a later `MappingChangedEvent`
  or restart succeeds."
- **Live updates:** `@TransactionalEventListener(phase = AFTER_COMMIT, fallbackExecution = true) onMappingChanged(MappingChangedEvent event)`
  recomputes the mapping's current `MappingEntryStatus` via
  `mapping.isResolvableAt(Instant.now())` (i.e. **evaluated at the moment the
  event is handled**, not at any historical timestamp) and applies it to the cache.
  `AFTER_COMMIT` is used specifically so the cache "never observe[s] a mapping
  that a subsequent step in the same transaction could still roll back."
- **Lookup:** `resolve(ProviderName provider, long|String providerInstrumentToken)`
  returns `Optional<String>`, simply reading the cache — **no `asOf` parameter
  exists on this class at all**. A cache miss (unmapped token, not-yet-synced
  instrument, or a startup race before the initial snapshot load completes)
  resolves to `Optional.empty()`; per the Javadoc, "callers fall back to
  token-based partitioning on a miss rather than quarantining."

### 4.2 `CanonicalInstrumentMappingServiceImpl.resolveCanonicalId` — true point-in-time, history-walking

```java
@Override
public Optional<UUID> resolveCanonicalId(ProviderName provider, String providerInstrumentId, Instant asOf) {
    List<ProviderInstrumentMapping> history = mappingRepository.findMappingHistory(provider, providerInstrumentId);
    for (ProviderInstrumentMapping mapping : history) {
        if (isResolvableAsOfHistorically(mapping, asOf)) {
            return Optional.of(mapping.canonicalInstrumentId());
        }
    }
    return Optional.empty();
}

private static boolean isResolvableAsOfHistorically(ProviderInstrumentMapping mapping, Instant asOf) {
    if (mapping.validationStatus() != ValidationStatus.VALID || mapping.canonicalInstrumentId() == null) return false;
    if (mapping.mappingStatus() == MappingStatus.REVOKED) return false;
    if (asOf.isBefore(mapping.effectiveFrom())) return false;
    return mapping.effectiveTo() == null || asOf.isBefore(mapping.effectiveTo());
}
```

Per the method's own Javadoc (labeled "R5 fix"): this exists because
`findActiveMapping` alone is correct only for "resolve as of now" — for a past
`asOf`, the currently-ACTIVE row's window may not cover it at all if the mapping
has since been superseded. This method therefore walks **every** mapping version
ever recorded for `(provider, providerInstrumentId)` (oldest-first, per
`findMappingHistory`'s contract) and returns the first one whose window covers
`asOf` — which may be a `SUPERSEDED` or `EXPIRED` row, not necessarily the current
`ACTIVE` one. A `REVOKED` row is **never** resolvable regardless of its recorded
time window ("administrative revocation, not a genuine provider-side identity
change"). It never fabricates an identity: if no historical version's window
covers `asOf`, it returns empty rather than falling back to the active row.

**Pseudocode** (derived from the real method bodies above, explicitly labeled as
pseudocode, not verbatim code):

```pseudo
function resolveCanonicalId(provider, providerInstrumentId, asOf) -> Optional<UUID>:
    history = mappingRepository.findMappingHistory(provider, providerInstrumentId)   # oldest-first
    for mapping in history:
        if mapping.validationStatus != VALID or mapping.canonicalInstrumentId is null:
            continue
        if mapping.mappingStatus == REVOKED:
            continue
        if asOf < mapping.effectiveFrom:
            continue
        if mapping.effectiveTo is not null and asOf >= mapping.effectiveTo:
            continue
        return Some(mapping.canonicalInstrumentId)   # first (oldest) window containing asOf wins
    return None
```

```mermaid
flowchart TD
    Start([resolveCanonicalId<br/>provider, providerInstrumentId, asOf]) --> H[findMappingHistory<br/>oldest to newest]
    H --> Loop{More rows?}
    Loop -->|no| Empty([return empty])
    Loop -->|yes| V{validationStatus == VALID<br/>and canonicalInstrumentId != null?}
    V -->|no| Loop
    V -->|yes| R{mappingStatus == REVOKED?}
    R -->|yes| Loop
    R -->|no| W{asOf in effectiveFrom..effectiveTo window?}
    W -->|no| Loop
    W -->|yes| Found([return this mapping's canonicalInstrumentId])
```

### 4.3 `resolveMappingCoverage` — continuous interval validation, not just distinct-id overlap (Batch 1 / R1.03)

`resolveCanonicalId(asOf)` (§4.2) answers "what does this single instant resolve
to". A separate question — needed by `DatasetManifestService` to decide whether
a *range* of historical observations can be safely attributed to one canonical
identity — is "was this entire `[from, to)` interval continuously and
unambiguously covered by one mapping". The older
`resolveDistinctCanonicalIdsOverlapping(provider, id, from, to)` answered this
by collecting the distinct canonical ids seen anywhere in the range — but a
mid-range unmapped gap bounded by the *same* canonical id on both sides
(`A → unmapped → A`, e.g. a mapping temporarily revoked and later re-registered
to the same instrument) is indistinguishable from true continuous coverage
under a distinct-ids-only check: both yield exactly one id.

`resolveMappingCoverage(provider, providerInstrumentId, from, to)` fixes this by
performing an actual interval-coverage walk:

```pseudo
function resolveMappingCoverage(provider, providerInstrumentId, from, to) -> MappingCoverageResult:
    history = mappingRepository.findMappingHistory(provider, providerInstrumentId)
    intervals = []
    for mapping in history:
        if mapping.validationStatus != VALID or mapping.canonicalInstrumentId is null:
            continue
        if mapping.mappingStatus == REVOKED:
            continue   # administrative revocation never contributes coverage
        clippedStart = max(mapping.effectiveFrom, from)
        clippedEnd = min(mapping.effectiveTo or +infinity, to)
        if clippedStart < clippedEnd:
            intervals.append((clippedStart, clippedEnd, mapping.canonicalInstrumentId))
    if intervals is empty: return NO_MAPPING
    sort intervals by clippedStart
    coveredUpTo = from
    distinctIds = {}
    for (start, end, id) in intervals:
        if start > coveredUpTo: return NO_CONTINUOUS_MAPPING(distinctIds)   # gap found
        coveredUpTo = max(coveredUpTo, end)
        distinctIds.add(id)
    if coveredUpTo < to: return NO_CONTINUOUS_MAPPING(distinctIds)          # trailing gap
    if distinctIds.size() > 1: return AMBIGUOUS_MULTIPLE_IDENTITIES(distinctIds)
    return FULLY_RESOLVED(the one id)
```

`SUPERSEDED` rows are included (they represent genuine past coverage during
their own historical validity window, matching the existing filter convention
used by `resolveCanonicalId`/`resolveDistinctCanonicalIdsOverlapping`);
`REVOKED` rows are always excluded, even if their window would otherwise close
a gap. `DatasetManifestService.resolveManifestCanonicalInstrumentId()` now calls
this method instead of the distinct-ids check, so a genuine gap or ambiguity
leaves the manifest's `canonicalInstrumentId` unresolved (`null`) — which
`DatasetManifestEventFactory.isReadyForConsumption()` already gates
`DATASET_READY` on. See `CanonicalInstrumentMappingServiceImplTest` for the 12
mandated scenarios (continuous single/adjacent mappings, `A → unmapped → A`,
`A → B → A`, leading/trailing gaps, overlapping conflicting mappings, revoked
mappings, token reuse, expired contracts, half-open boundaries, open-ended
validity).


historical finding, "Provider-aware identity (remove hardcoded
`ProviderName.KITE`)", is recorded as CODE-LEVEL VERIFIED: six call sites that
previously hardcoded `ProviderName.KITE` were replaced with a
`LiveMarketDataProvider` seam. The same note records that
`StalePartitionReprocessingScheduler` resolves canonical ids via
`CanonicalInstrumentIdResolver.resolve(LiveMarketDataProvider.current(), instrumentToken)`
and — on an unresolved/cache-miss mapping — explicitly skips and logs, leaving the
partition `PENDING_REPROCESS`, rather than guessing. This confirms both that (a)
`CanonicalInstrumentIdResolver` lookups are provider-keyed (not a single global
token space), and (b) at least one real caller besides the normalization pipeline
uses it, downstream in historical reprocessing — not in the per-tick hot path.

## 5. Ambiguous / unresolved mapping handling

The canonical-mapping-registration code path (`CanonicalInstrumentMappingServiceImpl`)
does not raise exceptions for "ambiguous" mappings; instead it has clearly-defined,
non-throwing outcomes for every case the test suite exercises
(`CanonicalInstrumentMappingServiceImplTest`, numbered 1–10 per its own class
Javadoc, "covering all 10 mandated Phase 1 scenarios"):

- **Unknown provider token** → `resolveCanonicalId` returns `Optional.empty()`.
  Test: `unknownProviderTokenResolvesToEmpty`.
- **Duplicate mapping (idempotent re-registration of the same fact)** → no new
  mapping version, no sync-log entry, no error; the existing row is returned
  unchanged. Code comment: "Duplicate mapping: idempotent no-op ... re-registering
  the same fact must never be treated as a conflict." Test:
  `duplicateMappingRegistrationIsIdempotent`.
- **Structurally invalid registration** → persisted with
  `validationStatus = INVALID`, `canonicalInstrumentId = null`,
  `validationViolations` populated, never resolvable, but never thrown as an
  exception to the caller. Test: `invalidMappingIsPersistedForAuditButNeverResolvable`.
- **Mapping update / remap (same provider token now points at a different
  canonical instrument)** → the old row is closed (`effectiveTo = now`,
  `mappingStatus = SUPERSEDED`) and a new, higher-versioned row is inserted. Test:
  `mappingUpdateSupersedesThePriorActiveMapping`.
- **Expired mapping** → once a row's `effectiveTo` is reached (or it is
  administratively closed as `EXPIRED`), `resolveCanonicalId` for any `asOf` at or
  after that point returns `Optional.empty()` (unless a newer row's window covers
  it). Test: `expiredMappingIsNoLongerResolvable`.
- **Revoked mapping** → never resolvable, "even if its recorded validity window
  would otherwise cover the requested `asOf`" (administrative revocation is
  absolute, not time-boxed). Test:
  `revokedHistoricalMappingNeverResolvesEvenIfItsValidityWindowCoversAsOf`.
- **Concurrent remap race** (16 threads registering 16 different instruments
  against the *same* `(provider, token)` key simultaneously) → serialized via a
  1024-way lock stripe (`keyLocks`, `lockFor(provider, providerInstrumentId)`,
  mirroring `MarketDataQualityValidatorImpl#tokenLocks`) plus an enclosing
  `@Transactional` boundary around `registerMapping` (documented as fixing
  "Finding C1": without it, the inner repository writes — close-previous /
  insert-new / append-sync-log — would each commit as independent, non-atomic
  transactions). Outcome asserted by the test: exactly one `ACTIVE` row and all
  others `SUPERSEDED`, mapping versions forming an unbroken 1..16 sequence, zero
  lost updates. Test: `concurrentRegistrationsOfTheSameKeyProduceAConsistentVersionSequence`.

There is **no "multiple candidates" ambiguity case** in this subsystem's own data
model: a mapping lookup is always keyed by the exact tuple
`(provider, providerInstrumentId)`, and at most one row can be `ACTIVE` for that
key at a time (enforced procedurally by `registerMapping`'s close-then-insert
sequence under the lock, not by a declared DB constraint visible in this file
set). "Ambiguity" in this subsystem instead manifests as **structural
invalidity** (handled as `INVALID`/never-resolvable, above) or as the **asOf
divergence** described in §4 and flagged again in §7.

### Worked example: a true multi-candidate ambiguity — from a different, related mapping store

A second, unrelated mapping store does implement a true "multiple candidates"
ambiguity check: `DhanInstrumentMappingResolver.resolve(long token)` (used by the
historical-data path, backed by `DhanInstrumentMappingRepository`, **not** the
`provider_instrument_mappings`/`CanonicalInstrumentMappingService` subsystem
described above — this is a legacy/parallel mapping table specific to Dhan
historical chart data). This is taken **directly from the source file**, not a
test fixture:

```java
// DhanInstrumentMappingResolver.java
public DhanInstrumentMapping resolve(long token) {
    List<DhanInstrumentMapping> found = mappings.findByInstrumentToken(token);
    if (found == null || found.isEmpty()) {
        throw new HistoricalClientException("Dhan mapping_missing: no configured provider mapping for canonical instrument");
    }
    if (found.size() != 1) {
        throw new HistoricalClientException("Dhan mapping_collision: multiple provider mappings for canonical instrument");
    }
    ...
    if (mapping.instrumentToken() != token) {
        throw new HistoricalClientException("Dhan mapping_identity_mismatch: mapping canonical token does not match request");
    }
    ...
}
```

So in **this** resolver, an ambiguous (multiple-row) lookup throws
`HistoricalClientException` with the message prefix `Dhan mapping_collision:`, a
missing mapping throws `Dhan mapping_missing:`, and a family of
`Dhan mapping_identity_mismatch:` checks guard against the resolved row's
identity fields (exchange/segment/symbol/instrument type/lot size/tick size/
underlying/expiry/strike/option type) silently drifting from the canonical
`Instrument`/`DerivativeContract` record it is supposed to describe. This is a
structurally different mechanism (synchronous exception) from the
`provider_instrument_mappings` subsystem's silent `Optional.empty()`/never-resolvable
handling in §4–§5 above — flagged as an inconsistency in §7.

## 6. Mapping sync services

All three live-provider sync services funnel provider instrument-master data
through the same `CanonicalInstrumentMappingService.registerMapping(MappingRegistrationRequest)`
call; none of them fabricate or bypass canonical-id derivation.

**Kite** (`KiteInstrumentMappingSyncService`): triggered by
`@EventListener onInstrumentMasterSynced(InstrumentMasterSyncedEvent event)` — "cold-startup
cache load, every successful daily master sync, and explicit rollback." For each
`DerivativeContract`, builds `CanonicalInstrumentAttributes` via `toAttributes(DerivativeContract)`
(class `OPTION`/`FUTURE` based on `isOption()`, segment reconstructed as
`EXCHANGE + "-OPT"/"-FUT"` since `DerivativeContract` doesn't retain the original
CSV segment column) and registers it as `(ProviderName.KITE, String.valueOf(contract.instrumentToken()))`;
for each remaining non-derivative `Instrument` (tokens already registered as a
derivative are skipped, "registering it twice would needlessly create a second
mapping version superseding the first on every sync"), builds attributes via
`toAttributes(Instrument)` (`INDEX` vs `EQUITY` based on `InstrumentType.INDEX`)
and registers as `(ProviderName.KITE, String.valueOf(instrument.instrumentToken()))`.

**Dhan** (`DhanInstrumentMappingSyncService`): on `ApplicationReadyEvent` (if
`properties.provider().dhan().liveFeedEnabled()`) and on the daily cron
(`ProviderInstrumentMappingSyncScheduler.scheduleDailyDhanMappingSync`, `0 5 8 * * MON-FRI` Asia/Kolkata),
downloads the scrip master stream and parses it via `DhanScripMasterParser.parse`,
registering each entry as `(ProviderName.DHAN, String.valueOf(entry.key().compositeToken()))`
where the composite token is `(ExchangeSegment code << 32) | SecurityId` — "identical
to the instrument token emitted by the Rust `dhan-decoder` crate, so decoded ticks
resolve through the same mapping." Each registration result's
`validationStatus` is tallied into `registered`/`invalid`/`failed` counters
returned as a `SyncSummary`.

**Angel One** (`AngelOneInstrumentMappingSyncService`): same shape as Dhan — on
`ApplicationReadyEvent` and the daily cron (`scheduleDailyAngelOneMappingSync`,
`0 10 8 * * MON-FRI` Asia/Kolkata, "Staggered 5 minutes after Kite's 08:00 IST sync"),
parses via `AngelOneScripMasterParser.parse`, registering each entry as
`(ProviderName.ANGEL_ONE, String.valueOf(entry.key().compositeToken()))` where the
composite token is `(exchangeType << 32) | token`.

**Rust sidecar** (`RustMappingSyncService`): does not itself call
`registerMapping` — it is the downstream consumer, bridging
`MappingChangedEvent` (published by `CanonicalInstrumentMappingServiceImpl` on a
real registration change) to the Rust sidecar's control channel.
`@TransactionalEventListener(phase = AFTER_COMMIT, fallbackExecution = true) onMappingChanged`
pushes an incremental update only if the sidecar is currently `HEALTHY`
(`pushCatchUp`): a `MappingDelta` via `mappingService.buildDeltaSince(lastPushedVersion)`
if one has already been pushed, else a full `MappingSnapshot` via
`mappingService.buildFullSnapshot()`. A delta rejected by the sidecar (version
mismatch) triggers an automatic fallback to a full snapshot push. Separately,
`@EventListener onSidecarHealthy(RustSidecarHealthyEvent event)` forces a full
snapshot push whenever the sidecar (re)connects healthy, resetting
`lastPushedVersion` to 0 first ("describes the OLD process instance's state, not
the new one's") and only calling `manager.markMappingSynced()` — making the
sidecar "ready for production frames" — once that snapshot push is confirmed
acknowledged. A known limitation documented directly in the code: `toControlEntry`
can only forward **numeric** `providerInstrumentId` values to the Rust wire
protocol (`i64 provider_instrument_token`); a non-numeric id is skipped with a
warning log, "the mapping remains fully resolvable on the Java side ... only the
Rust-side fast path is unavailable for this specific entry."

## 7. Known issues / assumptions worth flagging

1. **Two different "as of" semantics for the same resolver family, confirmed by
   the codebase's own validated-state doc.** `CanonicalInstrumentIdResolver`
   (§4.1, the in-memory hot-path cache used downstream of normalization) only ever
   answers "resolvable as of now" — its `onMappingChanged` handler evaluates
   `mapping.isResolvableAt(Instant.now())` at event-handling time, and its
   `resolve(...)` method takes no `asOf` parameter at all.
   `CanonicalInstrumentMappingServiceImpl.resolveCanonicalId` (§4.2) supports true
   point-in-time resolution against any `asOf`, including the past. Separately,
   `docs/archive/service-1-phase5/CURRENT_STATE_VALIDATED.md` (§3, "Canonical identity
   resolution inconsistency — CONFIRMED") documents a concrete instance of this
   same class of bug elsewhere in the codebase: `HistoricalArchiveEventPublisher.publishCandle`
   resolves canonical identity **as of the candle's own `bucketStartTime`**, while
   `DatasetManifestService.buildManifest` resolves it **as of `Instant.now()`** —
   "a real, confirmed inconsistency... the manifest's reported canonical
   instrument can differ from what is actually archived in Iceberg for the same
   dataset if a provider mapping changed between the data's trading date and
   manifest-generation time." This document's own normalization/identity pipeline
   is consistent with that same risk pattern: any future caller that needs
   "resolve as of this tick's/candle's own timestamp" semantics must use
   `CanonicalInstrumentMappingService.resolveCanonicalId(provider, id, asOf)`
   directly — using `CanonicalInstrumentIdResolver`'s cache for that purpose would
   silently give "as of now" results instead.
2. **The Java per-tick normalization/publishing hot path does not resolve
   canonical instrument ids at all**, per `PartitionKeyResolver`'s own Javadoc
   ("the Java ingestion path does not yet resolve a canonical id for every tick").
   It falls back to a provider-qualified raw token (`"kite:" + instrumentToken`)
   for Kafka partitioning whenever no canonical id is present on `EventMetadata`,
   logging a warning and incrementing a fallback metric each time. The Javadoc
   states this fallback is expected to "see zero traffic" once canonical mapping
   coverage reaches 100%, implying it is not yet fully relied upon as of this
   reading.
3. **Two structurally different "mapping ambiguity/missing" handling
   philosophies coexist** in the codebase: the canonical
   `provider_instrument_mappings` subsystem (§4–§5) never throws for an unknown or
   ambiguous-in-time lookup — it returns `Optional.empty()` or marks a row
   non-resolvable — while the separate, Dhan-historical-specific
   `DhanInstrumentMappingResolver` (§5, worked example) throws
   `HistoricalClientException` with distinct `mapping_missing` /
   `mapping_collision` / `mapping_identity_mismatch` message prefixes for
   equivalent situations. These are two different mapping tables/repositories
   (`ProviderInstrumentMappingRepository` vs. `DhanInstrumentMappingRepository`),
   not two code paths over the same data, but a reader of this document should
   not assume the "silent no-op" behavior in §5 applies to Dhan historical data
   resolution — it does not.
4. **The Rust sidecar mapping bridge can only forward numeric provider instrument
   ids.** Any provider instrument id that is not parseable as a Java `long` is
   silently skipped (logged as a warning) when pushing a snapshot/delta to the
   sidecar — resolvable on the Java side, but invisible to the Rust fast path.
   This is called out directly in `RustMappingSyncService.toControlEntry`'s
   in-code comment as "a known limitation... not a silent correctness bug," but it
   is worth flagging here as a cross-system coverage gap.
5. **`CanonicalInstrumentIdResolver`'s cache is provider-token-keyed but has no
   explicit staleness/version check against `MappingSnapshot.version()` at lookup
   time** — the resolver tracks `loadedSnapshotVersion` but (within the inspected
   file) never surfaces it to callers or uses it to detect/report a cache that has
   fallen behind (e.g. a disconnected or slow `MappingChangedEvent` listener
   chain). This was not identified as a bug anywhere in the inspected docs, but
   is worth noting as unverified/assumption-level behavior rather than a
   confirmed design decision.
6. **`CanonicalInstrumentIdGenerator`'s id scheme (`UUID.nameUUIDFromBytes`, an
   MD5-based name UUID) is deterministic but is a content hash of untyped,
   uppercased, pipe-joined strings** (`identityKey()`), not a cryptographically
   collision-resistant identifier; this is an accepted trade-off per the class's
   own Javadoc (idempotent upsert over lookup-then-insert) and not flagged as a
   defect in any inspected source, but is noted here since the document is asked
   to describe "the real algorithm" without embellishment.

## 8. Source files inspected

- `src\main\java\com\marketdata\normalization\service\MarketDataNormalizationService.java`
- `src\main\java\com\marketdata\normalization\service\MarketDataNormalizationServiceImpl.java`
- `src\main\java\com\marketdata\normalization\service\NormalizationPipelineListener.java`
- `src\main\java\com\marketdata\normalization\mapper\TickNormalizationMapper.java`
- `src\main\java\com\marketdata\normalization\mapper\DefaultTickNormalizationMapper.java`
- `src\main\java\com\marketdata\normalization\mapper\DepthNormalizationMapper.java`
- `src\main\java\com\marketdata\normalization\model\EnrichedNormalizedEvent.java`
- `src\main\java\com\marketdata\normalization\model\NormalizationContext.java`
- `src\main\java\com\marketdata\normalization\model\NormalizationResult.java`
- `src\main\java\com\marketdata\normalization\timestamp\ExchangeTimestampNormalizer.java`
- `src\main\java\com\marketdata\normalization\timestamp\TimestampNormalizer.java`
- `src\main\java\com\marketdata\normalization\unit\VolumeAndOiNormalizer.java`
- `src\main\java\com\marketdata\common\models\NormalizedTick.java`
- `src\main\java\com\marketdata\instrument\canonical\CanonicalInstrument.java`
- `src\main\java\com\marketdata\instrument\canonical\CanonicalInstrumentAttributes.java`
- `src\main\java\com\marketdata\instrument\canonical\CanonicalInstrumentIdGenerator.java`
- `src\main\java\com\marketdata\instrument\canonical\CanonicalInstrumentIdResolver.java`
- `src\main\java\com\marketdata\instrument\canonical\CanonicalInstrumentMappingService.java`
- `src\main\java\com\marketdata\instrument\canonical\CanonicalInstrumentMappingServiceImpl.java`
- `src\main\java\com\marketdata\instrument\canonical\CanonicalInstrumentRepository.java`
- `src\main\java\com\marketdata\instrument\canonical\CanonicalInstrumentStatus.java`
- `src\main\java\com\marketdata\instrument\canonical\MappingChangedEvent.java`
- `src\main\java\com\marketdata\instrument\canonical\MappingDelta.java`
- `src\main\java\com\marketdata\instrument\canonical\MappingEntryStatus.java`
- `src\main\java\com\marketdata\instrument\canonical\MappingRegistrationRequest.java`
- `src\main\java\com\marketdata\instrument\canonical\MappingRegistrationResult.java`
- `src\main\java\com\marketdata\instrument\canonical\MappingSnapshot.java`
- `src\main\java\com\marketdata\instrument\canonical\MappingSnapshotEntry.java`
- `src\main\java\com\marketdata\instrument\canonical\MappingSource.java`
- `src\main\java\com\marketdata\instrument\canonical\MappingStatus.java`
- `src\main\java\com\marketdata\instrument\canonical\MappingSyncLogRow.java`
- `src\main\java\com\marketdata\instrument\canonical\MappingValidationResult.java`
- `src\main\java\com\marketdata\instrument\canonical\ValidationStatus.java`
- `src\main\java\com\marketdata\instrument\canonical\ProviderInstrumentMapping.java`
- `src\main\java\com\marketdata\instrument\canonical\ProviderInstrumentMappingRepository.java`
- `src\main\java\com\marketdata\instrument\canonical\ProviderName.java`
- `src\main\java\com\marketdata\instrument\canonical\InstrumentClass.java`
- `src\main\java\com\marketdata\instrument\resolver\InstrumentResolver.java`
- `src\main\java\com\marketdata\instrument\resolver\InMemoryInstrumentResolver.java`
- `src\main\java\com\marketdata\instrument\angelone\AngelOneInstrumentMappingSyncService.java`
- `src\main\java\com\marketdata\instrument\dhan\DhanInstrumentMappingSyncService.java`
- `src\main\java\com\marketdata\instrument\kite\KiteInstrumentMappingSyncService.java`
- `src\main\java\com\marketdata\instrument\scheduler\ProviderInstrumentMappingSyncScheduler.java`
- `src\main\java\com\marketdata\historical\dhan\DhanInstrumentMapping.java`
- `src\main\java\com\marketdata\historical\dhan\DhanInstrumentMappingResolver.java`
- `src\main\java\com\marketdata\rustsidecar\mapping\RustMappingSyncService.java`
- `src\main\java\com\marketdata\publishing\kafka\PartitionKeyResolver.java`
- `src\test\java\com\marketdata\instrument\canonical\CanonicalInstrumentMappingServiceImplTest.java`
- `docs\service-1-phase5\CURRENT_STATE_VALIDATED.md`
- `docs\service-1-phase5\EXECUTION_TRACKER.md`

**Files listed in the task but not found at the stated path, or not directly
inspected beyond their role as a dependency (not analyzed in detail because they
were out of scope for this pipeline/identity description or did not exist under
the given path):** `JdbcCanonicalInstrumentRepository.java`,
`JdbcProviderInstrumentMappingRepository.java` (JDBC persistence details were not
required to describe the service-layer algorithm and were not opened in full;
`CanonicalInstrumentRepository`/`ProviderInstrumentMappingRepository` interfaces
were inspected instead, which fully specify the persistence contract);
`DhanInstrumentMappingRepository.java` (interface, not opened — only its usage via
`DhanInstrumentMappingResolver` was inspected); `docs\service-1-phase5\TIMEFRAME_AND_CORRECTION_SEMANTICS.md`
was located but not quoted from directly (the directly relevant "canonical
identity resolution inconsistency" fact was found, and is cited here from,
`CURRENT_STATE_VALIDATED.md` instead, which contains the confirmed/corrected
version of that finding).

## Java delivery v1
An accepted envelope gets one process incarnation and monotonic frame ordinal. Provider, frame, packet and component distinguish transport deliveries. Keep the whole envelope on retry. Delivery.key is independent of legacy event, tick and canonical identities. Never regenerate origin on replay. Economic equivalence is not proof of redelivery. V50 reconciles the stored evidence transactionally. Redis compares receipt and capture within one scope. A new writer generation needs an explicit authority handoff.

## Internal typed observations
Use EnrichedNormalizedEvent.observation with a verified exact scope and independently known availability. For independent adapter inputs, restore the authorized scope in TemporalMarketState from ObservationJournal, then accept each message with the same delivery coordinate on retries. Only supplied prices on applied live priced observations can contribute to quote candles. OI updates stay out of trade paths. A Field cell preserves its own clocks and lineage. No freshness budget means unqualified. Retire the scope at its calendar, owner or instrument boundary. Historical queries use asOf independently of the live map. Do not pass state-only values to ordinary tick consumers.

## Delivery review boundary

Compare exchange and provider update clocks independently for each field. Preserve each floor across missing clocks. A field with unknown authority can be observed without qualifying for a bar. The typed bar predicate requires an explicit cutoff, an age budget, an applied LIVE price from the message and genuine exchange time. The live identified candle path uses marketdata.quality.max-staleness-ms. Retrospective reconstruction is separate. Bar counts describe observations, never individual executions.

TemporalMarketState.accept requires exclusive ownership of its commit boundary. Restore at the latest durable cutoff before appending. A scope lock serializes admissions. New deliveries with decreasing known-at time and stale projection cursors fail closed. Availability is supplied by the adapter. The database cannot establish that an upstream availability claim was true. Use apply only for isolated reduction or replay.

marketdata.quality.delivery-window bounds the recent coordinates per identified validator binding and live candle bucket (default 64). Retired positions are fenced. Resolve conflicts and delayed deliveries outside this window against durable custody. This process-local guard resets on restart. Redis token lookup means last known evidence only. Use getBoundQuote with verified LIVE scope before applying freshness checks. A token and canonical alias share one Lua operation on the existing single Redis instance. Mapping loss or conflict hides the projection until positive resolution. Quiesce old writers before changing master, assignment or owner.
