# Dataset Versioning and Lineage — Research Dataset Subsystem (Service 1)

> Scope: the `com.marketdata.historical.dataset`, `com.marketdata.historical.lineage` and
> `com.marketdata.historical.query` packages that back `research_datasets`,
> `research_dataset_revisions`, `research_dataset_constituents`, `dataset_processing_jobs` and
> `research_dataset_revision_publications`. This document describes the **current, verified**
> implementation (grounded against the source files listed in §11), not a design proposal. Where
> the implementation has evolved beyond, or diverges from, the earlier Phase 5 design document
> (`docs/archive/service-1-phase5/DATASET_VERSIONING_AND_LINEAGE.md`), that is called out explicitly —
> most prominently in §10.

## 1. Overview

A **research dataset** is a durable *scope* (instrument selection + timeframe set + provider
scope). Each time new/changed data is derived for that scope, a new immutable **revision** is
published, carrying its own set of **constituent** rows (one per instrument/timeframe/trading-date)
that point back to the **processing job** that produced them. Revision publication optionally
triggers a reliable Kafka side-flow, and everything is exposed read-only over a discovery/lineage
REST API.

```mermaid
flowchart TB
    subgraph Scope
        RD["research_datasets\n(scope identity: instrument_scope, timeframe_set,\nprovider_scope, latest_revision_number)"]
    end

    subgraph Content["Immutable content generations"]
        REV1["research_dataset_revisions\nrevision_number=1, PUBLISHED->SUPERSEDED\noutput_content_hash, completeness_status"]
        REV2["research_dataset_revisions\nrevision_number=2, PUBLISHED\noutput_content_hash, completeness_status"]
    end

    subgraph Lineage["Per-row lineage"]
        C1["research_dataset_constituents\n(instrument_token, timeframe, trading_date)\n-> source_job_id, superseded_by_job_id"]
    end

    subgraph Jobs["Source jobs"]
        J1["dataset_processing_jobs\nRUNNING -> COMPLETED/FAILED\nidempotency_key, flink_job_id,\nproduced_iceberg_snapshot_id"]
    end

    RD -->|"1:N"| REV1
    RD -->|"1:N"| REV2
    REV2 -->|"1:N"| C1
    C1 -->|"source_job_id"| BACKFILL["historical_backfill_jobs"]
    REV2 -->|"produced_by_job_id"| J1

    subgraph Publication["Kafka outbox side-flow"]
        OUT["research_dataset_revision_publications\n(outbox, keyed by revisionId+eventType)"]
        PUB["KafkaResearchDatasetRevisionEventPublisher"]
        TOPIC["marketdata.historical.research-dataset-revision"]
    end

    REV2 -. "ApplicationEvent after commit\n(AFTER_COMMIT listener)" .-> OUT
    OUT --> PUB --> TOPIC

    subgraph API["REST discovery / lineage"]
        RDC["ResearchDatasetController\n/api/v1/historical/research-datasets"]
        DLC["DatasetLineageController\n.../revisions/{id}/lineage"]
    end

    RD -.-> RDC
    REV2 -.-> RDC
    C1 -.-> RDC
    C1 -.-> DLC
    J1 -.-> DLC
```

    **Legacy contrast (for context only, not this subsystem's focus):** `com.marketdata.historical.manifest.DatasetManifest`/`DatasetManifestService` is an older, still-coexisting mechanism that computes a manifest **on demand** from `historical_backfill_jobs` state (`DatasetManifestService.buildManifest(jobId)`) rather than persisting a revision row; `DatasetManifest.datasetVersion` is a field on that computed record, and `DatasetManifestService.publishReliably` reads it back out (`int datasetVersion = manifest.datasetVersion();`) purely to key its own `(jobId, datasetVersion, completenessStatus)` publication-dedup identity — it is never incremented by any derivation logic the way `research_dataset_revisions.revision_number` is. The research-dataset subsystem documented here supersedes this for dataset-scope versioning; the two mechanisms currently coexist without conflict since they key off different tables.

## 2. The four distinct concepts — confirmed against current code

The earlier design doc (`docs/archive/service-1-phase5/DATASET_VERSIONING_AND_LINEAGE.md` §1) defined
four concepts that must never be conflated. All four are implemented essentially as designed:

| Concept | Design intent | Where it actually lives in code today |
|---|---|---|
| `datasetSchemaVersion` | Row/shape version of the dataset's output format | `ResearchDatasetRevision.datasetSchemaVersion` (int column `dataset_schema_version`, `V21__research_dataset_revisions.sql`). Passed into `ResearchDatasetRevisionService.publishRevision(..., int datasetSchemaVersion, ...)` by the caller; the service does not compute it itself. |
| `datasetVersion` / revision | Content generation for a fixed scope | `ResearchDatasetRevision.revisionNumber` (`revision_number` column), allocated by `ResearchDatasetRevisionService.publishRevision` under a row lock — see §3. `ResearchDataset.latestRevisionNumber` mirrors the current value for O(1) lookup. |
| `publicationAttempt` | Delivery/retry counter for one Kafka announcement | `ResearchDatasetRevisionPublicationRecord.attemptCount` (`attempt_count` column on `research_dataset_revision_publications`, `V28`), incremented by `JdbcResearchDatasetRevisionPublicationRepository.recordAttempt`'s upsert. |
| `eventId` | Deterministic, idempotent Kafka event identity | `ResearchDatasetRevisionEventFactory.eventFor` derives it via `UUID.nameUUIDFromBytes((researchDatasetId + "|" + revisionNumber + "|" + eventType).getBytes(...))` — a deterministic name-based UUID from exactly the `(datasetId, revisionNumber, eventType)` tuple, as designed. |

**Divergence found:** the design doc's idempotency-key proposal for *derivation jobs* (`(research_dataset_id, source_manifest_set_hash, derivation_job_version)`, §4 of the old doc) is not what `dataset_processing_jobs.idempotency_key` actually enforces — the column is a plain `VARCHAR(256)` unique string supplied entirely by the caller (`DatasetProcessingJobRepository.insertRunning(jobType, researchDatasetId, idempotencyKey)`); `DatasetProcessingJobService`/`JdbcDatasetProcessingJobRepository` do not compute or validate its internal shape. The *content*-identity half of the idempotency story (the no-op-refresh rule) is separately and fully implemented via `RevisionContentHasher` (§4) — so the overall guarantee holds, but the specific composite-hash key construction described in the old doc is the caller's responsibility, not a library function in this subsystem.

## 3. Revision number allocation and immutability

`revision_number` is **not** a database sequence. It is allocated by application code inside
`ResearchDatasetRevisionService.publishRevision` (annotated `@Transactional`):

1. `datasetRepository.lockForUpdate(researchDatasetId)` issues `SELECT ... FOR UPDATE` against
   the single `research_datasets` row for this scope (`JdbcResearchDatasetRepository.lockForUpdate`),
   serializing every concurrent publisher for the same dataset on this one row lock.
2. Only *after* acquiring the lock does the method re-fetch `revisionRepository.findLatestPublished(researchDatasetId)`
   — fetching "latest" before the lock would let a second, concurrently-unblocked transaction act
   on a stale snapshot (this exact ordering requirement is documented inline in the service).
3. The next number is `locked.latestRevisionNumber() + 1`.
4. `revisionRepository.insertPublished(...)` inserts the new row directly with `status = 'PUBLISHED'`
   (see the literal `'PUBLISHED'` in the INSERT in `JdbcResearchDatasetRevisionRepository.insertPublished`
   — the row is never first inserted as `PENDING` by current code; see the divergence noted in §10).
5. `datasetRepository.updateLatestRevisionNumber(researchDatasetId, nextRevisionNumber)` persists
   the new counter on the parent row, inside the same transaction.
6. The previous published revision (if any) is flipped via `revisionRepository.markSuperseded(prev.id())`,
   whose SQL is `UPDATE ... SET status = 'SUPERSEDED' WHERE id = :id AND status = 'PUBLISHED'` — a
   conditional update, not an unconditional one, so it is a no-op if the row somehow isn't
   `PUBLISHED` anymore.

The DB-level backstop against a race producing two rows with the same number is the
`UNIQUE (research_dataset_id, revision_number)` constraint (`research_dataset_revisions_revision_key`,
`V21`), exercised directly in
`DatasetProcessingFoundationPostgresTest#revisionNumberUniqueConstraintPreventsDuplicateNumbersForTheSameDataset`.
The row-lock-based serialization is exercised end-to-end (two real concurrent transactions against
Postgres) in `DatasetProcessingFoundationPostgresTest#concurrentPublishAttemptsForTheSameDatasetNeverLeaveTwoPublishedRevisions`,
which asserts exactly one `PUBLISHED` row remains and revision numbers end up `[1, 2]` regardless
of which transaction's thread won the race.

**Immutability enforcement:** `RevisionStatus` (`PENDING, PUBLISHED, SUPERSEDED`) documents in its
Javadoc that a row is immutable once `PUBLISHED`, with exactly one permitted further transition —
`PUBLISHED -> SUPERSEDED` — "performed exactly once when a later revision of the same dataset is
published." This is a code-level/documentation discipline, not a DB trigger: nothing at the SQL
level prevents an arbitrary `UPDATE` of a `PUBLISHED` row. `JdbcResearchDatasetRevisionRepository`
is the only repository implementation in the codebase and exposes no update method other than
`markSuperseded`, so in practice the only code path that can mutate a published row is that one
conditional transition.

## 4. Deterministic content hashing and no-op refresh detection

`RevisionContentHasher.hash(Instant coveredFrom, Instant coveredTo, RevisionCompletenessStatus completenessStatus, List<ConstituentContribution> dedupedConstituentsSortedDeterministically)`
builds one string and hashes it with SHA-256:

```java
StringBuilder sb = new StringBuilder();
sb.append(coveredFrom).append('|').append(coveredTo).append('|').append(completenessStatus).append('|');
for (ConstituentContribution c : dedupedConstituentsSortedDeterministically) {
    sb.append(c.instrumentToken()).append(':')
            .append(c.timeframe()).append(':')
            .append(c.tradingDate()).append(':')
            .append(c.availabilityStatus()).append(':')
            .append(c.recordCount()).append(';');
}
return sha256Hex(sb.toString());
```

Pseudocode for the overall algorithm, including the caller-side sort that the hasher itself
assumes has already happened (`RevisionContentHasher` trusts its input list's order — it does not
sort):

```pseudo
function computeContentHash(coveredFrom, coveredTo, completenessStatus, contributions):
    dedupedWinners = ConstituentDeduplicator.dedupe(contributions)      # see section 5
    sorted = sortBy(dedupedWinners.map(w -> w.contribution),
                     key = (instrumentToken, timeframe, tradingDate))   # ResearchDatasetRevisionService
    buffer = coveredFrom + "|" + coveredTo + "|" + completenessStatus + "|"
    for c in sorted:
        buffer += c.instrumentToken + ":" + c.timeframe + ":" + c.tradingDate + ":"
                  + c.availabilityStatus + ":" + c.recordCount + ";"
    return sha256Hex(buffer)
```

What is hashed is a **compact per-constituent summary** — instrument/timeframe/date identity,
availability status and row count — not the underlying candle data itself, for practical hashing
cost (documented rationale in the class Javadoc). Note `sourceJobId`/`supersededByJobId` are
**not** part of the hash input: two regenerations that resolve to the same winning content via a
different source job (e.g. a retried ingestion job with identical output) still hash identically
and are correctly treated as a no-op.

**No-op-refresh check**, in `ResearchDatasetRevisionService.publishRevision`:

```java
if (latest.isPresent() && latest.get().datasetSchemaVersion() == datasetSchemaVersion
        && latest.get().outputContentHash().equals(contentHash)) {
    markJobCompletedOrFail(producedByJobId);
    return new PublishResult(latest.get(), false);
}
```

Two conditions must both hold: the **schema version** matches (checked as an independent
axis — a schema bump must never be silently discarded just because candle content is
byte-identical) *and* the **content hash** matches. `coveredTo`/`completenessStatus` are
deliberately **not** separately re-checked, because they already feed `RevisionContentHasher.hash`
— re-checking them would be redundant (per the inline code comment). When the no-op condition
holds, the backing `dataset_processing_jobs` row is still marked `COMPLETED` (regenerating
identical output is treated as a valid, successful outcome), but no new `research_dataset_revisions`
row, no new constituents, and (per §9 of this doc / the publication code) no Kafka event are
produced.

This is directly exercised in `DatasetProcessingFoundationPostgresTest#noOpRefreshDoesNotCreateANewRevisionWhenContentIsIdentical`
(asserts `second.created() == false`, same revision id returned, exactly one row in
`research_dataset_revisions`, and the second job still reaches `COMPLETED`), with the schema-axis
independence separately covered by `#schemaVersionChangeCreatesANewRevisionEvenWhenContentIsIdentical`
(same constituent content, `datasetSchemaVersion` 1 → 2, asserts a **second** revision is created
and the first is superseded). The publication-suppression side of the no-op path (no Kafka
publication event requested at all) is unit-tested with mocked repositories in
`ResearchDatasetRevisionServicePublicationTest#issuesNoPublicationRequestOnANoOpRefresh`.

## 5. Source-manifest / constituent deduplication

`ConstituentDeduplicator.dedupe(List<ConstituentContribution> contributions)` groups candidate
contributions by the key `(instrumentToken, timeframe, tradingDate)`. For a group of size 1, the
sole contribution passes through unmodified with `supersededJobId = null`. For a group with more
than one contributing candidate, the exact tie-break rule (from the method body) is:

```pseudo
function dedupe(contributions):
    groups = groupBy(contributions, key = (instrumentToken, timeframe, tradingDate))
    winners = []
    for group in groups:
        if size(group) == 1:
            winners.append(Winner(group[0], supersededJobId = null))
            continue
        sorted = sortBy(group, key = (sourceJobCreatedAt ascending, nullsFirst, sourceJobId as tiebreak))
        winner = sorted[last]                  # latest sourceJobCreatedAt wins
        mostRecentLoser = sorted[last - 1]     # only the second-most-recent is recorded
        winners.append(Winner(winner, supersededJobId = mostRecentLoser.sourceJobId))
    return winners
```

The winner is whichever contribution has the **latest `sourceJobCreatedAt`**; a `null`
`sourceJobCreatedAt` sorts as oldest and always loses against a non-null value
(`Comparator.nullsFirst(Comparator.naturalOrder())`, then `sourceJobId` as a final deterministic
tiebreak). Only the **single most-recent loser** is retained as the `supersededByJobId` audit
pointer — if three or more contributions collide on the same key, earlier losers are not
individually recorded (an explicitly documented limitation in the class Javadoc: "the audit
pointer is singular, not a full list").

`research_dataset_constituents.superseded_by_job_id` carries this pointer through to persistence
(`JdbcResearchDatasetConstituentRepository.insertAll` writes `winner.supersededJobId()` into that
column); it is nullable and has no FK constraint (`V22__research_dataset_constituents.sql`) since a
superseded job may later be purged independently of constituent history.

Order-independence and the latest-wins rule are both verified in `ConstituentDeduplicatorTest`:
`overlappingContributionsOnSameKeyKeepTheMostRecentlyCreatedJobAsWinner` and
`overlappingContributionsOrderIndependentResultIsTheSameWinner` (same two contributions, reversed
input order, same winner either way); `nonOverlappingContributionsAllPassThroughWithNoSupersededMarker`
and `differentTimeframeOrTradingDateIsNotConsideredAnOverlap` confirm non-colliding keys are left
untouched.

## 6. Lineage persistence ordering

The claimed guarantee (per the earlier design doc) is: lineage (constituent rows) is written in
the **same database transaction** as flipping the owning `dataset_processing_jobs` row to
`COMPLETED`, so a crash can never produce a `COMPLETED` job with missing lineage. This **is**
what the current code does, verified directly against `ResearchDatasetRevisionService.publishRevision`:

- The whole method is `@Transactional`.
- Inside that one transaction: `revisionRepository.insertPublished(...)` →
  `constituentRepository.insertAll(revision.id(), deduped)` →
  `datasetRepository.updateLatestRevisionNumber(...)` → `latest.ifPresent(markSuperseded)` →
  `markJobCompletedOrFail(producedByJobId)` (which calls `jobRepository.markCompleted`).
- `markJobCompletedOrFail` throws `IllegalStateException` if `markCompleted` returns `false`
  (the job wasn't `RUNNING`), which rolls back the entire transaction — so a job can never end up
  `COMPLETED` without the constituents (and the owning revision) also having committed, and
  conversely a revision/constituent write can never commit while the job completion silently fails.
- This all-or-nothing behavior is verified end-to-end against Postgres in
  `DatasetProcessingFoundationPostgresTest#publishingARevisionAgainstAnAlreadyTerminalJobFailsLoudlyAndLeavesNoPartialState`
  (asserts `countRows("research_dataset_revisions") == 0` after the thrown exception) and the
  happy path in `#publishRevisionWritesConstituentsAndCompletesJobAtomically` (asserts the
  constituent row, `PUBLISHED` revision, `COMPLETED` job, and updated `latestRevisionNumber` all
  exist together after one call).

**What is *not* independently re-verified here**: the design doc's claim that "the Iceberg write
itself happens first (external system), then the DB transaction commits lineage + job status
atomically" describes an ordering *between this transaction and an external Flink/Iceberg write
that happens before this service method is even called* — that ordering lives in the Flink job
orchestration layer (outside this document's source-file scope; see
`docs/archive/service-1-phase5/FLINK_EXECUTION_AND_RECOVERY.md`), not in
`ResearchDatasetRevisionService`/`DatasetProcessingJobService` themselves. What *is* confirmed in
this subsystem's own code is only the narrower, still-important guarantee: **lineage and job
completion always commit together, atomically, within this service.**

`dataset_processing_jobs.status` is tracked independently of
`historical_backfill_jobs.status`/`ResearchDatasetConstituent` state — `DatasetProcessingJobService`/
`JdbcDatasetProcessingJobRepository` have no reference to the ingestion-job table at all, and
`V20__dataset_processing_jobs.sql`'s header comment states this independence requirement
explicitly. This is exercised in
`DatasetProcessingFoundationPostgresTest#completedJobStatusIsIndependentOfIngestionJobStatus`.

## 7. Coverage / completeness classification

Two distinct classification axes exist at different granularities:

- **Revision-level**: `RevisionCompletenessStatus` — exactly two values, `COMPLETE` and `PARTIAL`.
  Deliberately a *narrower* type than the legacy `com.marketdata.historical.manifest.DatasetCompletenessStatus`
  (which also has a `FAILED` outcome) — per the enum's own Javadoc, a research dataset revision is
  only ever published once it has *some* deterministic content; a failed generation attempt never
  reaches a revision row at all (the owning `dataset_processing_jobs` row simply becomes `FAILED`
  instead). It is supplied by the caller into `publishRevision(..., RevisionCompletenessStatus completenessStatus, ...)`
  — the service does not compute it from the constituent rows itself; it is stored verbatim on
  `research_dataset_revisions.completeness_status` (`CHECK (completeness_status IN ('COMPLETE','PARTIAL'))`, `V21`).

- **Constituent-level**: `ConstituentAvailabilityStatus` — `AVAILABLE`, `MISSING_RECOVERABLE`,
  `UNAVAILABLE_PROVIDER_LIMITATION`, `UNKNOWN`, generalizing the Phase 4.3
  `MissingDataEvaluationStatus` "never fabricate, always distinguish evaluated-vs-unknown"
  discipline (per the enum Javadoc and the `V22` migration header comment). The DB enforces a
  nullability rule tying the two together: `research_dataset_constituents_source_job_required_check`
  requires `source_job_id IS NOT NULL` for `AVAILABLE`/`MISSING_RECOVERABLE` rows, while
  `UNAVAILABLE_PROVIDER_LIMITATION`/`UNKNOWN` rows may have a null `source_job_id` — exercised in
  `DatasetProcessingFoundationPostgresTest#sourceJobRequiredCheckRejectsAnAvailableConstituentWithoutASourceJob`.

Both are surfaced together, read-only, by `ResearchDatasetController.getCoverage`
(`GET /api/v1/historical/research-datasets/{datasetId}/revisions/{revisionId}/coverage`), which
groups the revision's persisted constituents by `ConstituentAvailabilityStatus`
(`Collectors.groupingBy`) and returns that breakdown alongside the revision's own
`completenessStatus` in `ResearchDatasetRevisionCoverageResponseDto`. `getQuality` is a byte-for-byte
alias of `getCoverage` — same method body, kept as a separately documented endpoint "in case the
two diverge in a future revision" (per the controller's own Javadoc), not because they differ
today.

## 8. Publication reliability

Mirrors the proven `DatasetManifestService`/`dataset_manifest_publications` pattern from Phase 4.3,
applied to revisions:

- **Outbox table**: `research_dataset_revision_publications` (`V28`), primary-keyed on
  `(research_dataset_revision_id, event_type)` so `REVISION_PUBLISHED` and `REVISION_SUPERSEDED`
  for the same revision are independent, separately retryable rows. Status is
  `PENDING | PUBLISHED | FAILED`; `recordAttempt`'s SQL is an `INSERT ... ON CONFLICT DO UPDATE`
  that increments `attempt_count` and resets to `PENDING` unless already `PUBLISHED` (never
  regresses an already-published row).
- **Transactional-outbox trigger pattern**: `ResearchDatasetRevisionService.publishRevision`
  publishes a `ResearchDatasetRevisionPublicationRequested` Spring application event *inside* its
  own `@Transactional` method (once for the new revision's `REVISION_PUBLISHED`, once more for a
  superseded prior revision's `REVISION_SUPERSEDED`, if one existed) — but
  `ResearchDatasetRevisionPublicationEventListener.onPublicationRequested` is annotated
  `@TransactionalEventListener(phase = TransactionPhase.AFTER_COMMIT)`, so the actual Kafka send is
  only attempted once the surrounding transaction has durably committed. This is the documented
  "durable-intent-first, nudge-after-commit" pattern, explicitly contrasted in the code comments
  with the unreliable fire-and-forget-inside-the-transaction anti-pattern.
- **Reliable send**: `ResearchDatasetRevisionPublicationService.publishReliably` never throws;
  skips duplicate attempts for an already-`PUBLISHED` `(revisionId, eventType)`; records an attempt
  before sending; and on the async Kafka future's completion marks the outbox row `PUBLISHED` or
  `FAILED` (never silently losing the outcome).
- **Crash/outage recovery backstop**: `ResearchDatasetRevisionPublicationRecoveryScheduler`, a
  `@Scheduled` sweep (configurable interval, default every 5 minutes via
  `marketdata.historical.research-dataset-revision.publication.sweep-interval-ms`), re-invokes
  `publishReliably` for any `PENDING`/`FAILED` row under `maxAttempts` (default 5) that has been
  stale for longer than `retry-delay-seconds` (default 300s).
- The constructor-level publication wiring is nullable by design:
  `ResearchDatasetRevisionService`'s original (pre-Batch-5.4) constructor omits the
  `ApplicationEventPublisher` entirely and delegates to the full constructor with `null`, making
  publication a complete no-op for every pre-5.4 caller/test without requiring a Spring context.

## 9. Worked examples

### 9.1 New historical data becomes available → new revision created

Illustrative, closely modeled on `DatasetProcessingFoundationPostgresTest#newRevisionSupersedesThePreviousPublishedRevision`
and `#publishRevisionWritesConstituentsAndCompletesJobAtomically` (test names/fixtures cited; the
narrative framing below is illustrative):

1. A `research_datasets` scope already exists for `{underlying: NIFTY}` / timeframe `1m` /
   provider `ZERODHA`, with `latestRevisionNumber = 1`. Its only published revision (`revision 1`)
   covers `2024-01-15T00:00:00Z` → `2024-01-16T00:00:00Z` with one constituent:
   `(instrumentToken=256265, timeframe=1m, tradingDate=2024-01-15, AVAILABLE)`.
2. A new ingestion day's data lands, and a Flink derivation job starts via
   `DatasetProcessingJobService.startOrResume(TIMEFRAME_DERIVATION, datasetId, "job-key-6b")`,
   producing a `RUNNING` `dataset_processing_jobs` row.
3. The derivation logic calls `ResearchDatasetRevisionService.publishRevision` with **two**
   contributions — the existing `2024-01-15` row plus a new `2024-01-16` row — and
   `coveredTo = 2024-01-17T00:00:00Z`.
4. Inside the transaction: the dataset row is locked, `latestRevisionNumber=1` is read, the content
   hash is recomputed over both constituents (different from revision 1's hash, since a row was
   added), so the no-op condition is **false**. `revision_number = 2` is allocated, a new
   `PUBLISHED` revision row is inserted, both constituent rows are inserted, `latest_revision_number`
   is bumped to 2, **revision 1 is flipped to `SUPERSEDED`**, and the job is marked `COMPLETED`.
5. If an `ApplicationEventPublisher` is wired, a `REVISION_PUBLISHED` event is requested for
   revision 2 and a `REVISION_SUPERSEDED` event for revision 1, both acted on only after commit.
6. Revision 1 remains permanently queryable (its row is never deleted or mutated beyond the status
   flip) — a consumer that had already pinned to `revision_number=1` keeps seeing exactly the data
   it originally read.

### 9.2 Re-run with identical output → no-op, no new revision

Directly grounded in `DatasetProcessingFoundationPostgresTest#noOpRefreshDoesNotCreateANewRevisionWhenContentIsIdentical`
and the mocked-repository variant `ResearchDatasetRevisionServicePublicationTest#issuesNoPublicationRequestOnANoOpRefresh`:

1. `revision 1` is published for a scope with a single contribution:
   `(instrumentToken=256265, timeframe=1m, tradingDate=2024-01-15, AVAILABLE, recordCount=375)`,
   `coveredFrom/coveredTo = 2024-01-15T00:00:00Z / 2024-01-16T00:00:00Z`, `datasetSchemaVersion=1`.
2. A bug fix in the derivation job (no new source data) triggers a second run under a **different**
   job idempotency key (`job-key-5b`), producing a fresh `RUNNING` `dataset_processing_jobs` row.
3. The second run recomputes the **same** deduplicated, sorted constituent list and calls
   `publishRevision` with the same `datasetSchemaVersion=1`, same `coveredFrom`/`coveredTo`, same
   `RevisionCompletenessStatus.COMPLETE`.
4. `RevisionContentHasher.hash` over identical inputs produces the identical SHA-256 hex string as
   revision 1's stored `outputContentHash`; `datasetSchemaVersion` also matches; the no-op branch
   in `publishRevision` is taken.
5. Result: `PublishResult.created() == false`, the method returns **revision 1's own row**
   unchanged, `countRows("research_dataset_revisions")` stays at `1`, and — critically — the second
   run's job (`job-key-5b`) is still marked `COMPLETED` (the derivation ran correctly and determined
   there was nothing new to publish; that is a successful, not a failed, outcome). No
   `ResearchDatasetRevisionPublicationRequested` event is published for this run at all.

## 10. Known issues / gaps

- **Historical queries depend on retained snapshots.** Each V22 constituent names
  its acquisition in historical_backfill_jobs. The V21 revision identifies the
  processing job that published it. An unchanged contribution carries its first
  publication pin within the same dataset and schema. The join matches the
  canonical identity, instrument token, timeframe, trading date, source job,
  record count and availability. A changed member needs its own publisher.
  The resolver checks that each processing job belongs to the dataset, completed
  and recorded a positive snapshot. The Iceberg inspector must confirm the
  candidates. Its sequence ordering resolves multi-day scope. An unavailable
  snapshot blocks the read. Keep expiration disabled without a retention policy
  for historical pins.
- **`RevisionStatus.PENDING` is defined but effectively unreachable via current code.**
  `JdbcResearchDatasetRevisionRepository.insertPublished` always inserts the row with the literal
  status `'PUBLISHED'`, never `'PENDING'` (despite the column's own `DEFAULT 'PENDING'` in
  `V21__research_dataset_revisions.sql`, and despite `RevisionSnapshotResolver.resolve` containing
  a defensive check — `if (revision.status() == RevisionStatus.PENDING) throw InvalidHistoricalRequestException(...)`
  — for a state no current write path ever produces). This is a harmless but real divergence from
  the lifecycle implied by the enum and the migration's default: either a future direct-insert path
  is expected to use `PENDING` (not yet built), or the enum/column default is now vestigial.
- **Cross-dataset lineage remains explicitly out of scope**, confirmed unchanged from the design
  doc: `DatasetLineageService`/`DatasetLineageController` only resolve *within-S1* lineage
  (constituent → source job → optional triggering correction, via
  `StalePartitionReprocessingLinkRepository`). Nothing in this subsystem records what a downstream
  consumer (e.g. a feature-store build) derived *from* a published revision — the Kafka event
  payload (`ResearchDatasetRevisionEvent`) carries `researchDatasetId`/`revisionNumber` identity
  outward, but consumption-side lineage is that consumer's own responsibility, exactly as the
  original design doc stated.
- **The derivation-job idempotency key is caller-supplied, not library-computed** — see the
  divergence called out at the end of §2. The composite `(research_dataset_id,
  source_manifest_set_hash, derivation_job_version)` hash construction described in the original
  design doc's §4 is not implemented as a reusable function anywhere in
  `com.marketdata.historical.dataset`; `dataset_processing_jobs.idempotency_key` is just a unique
  string, and whatever derives that string lives outside the files inspected for this document.
- **`ConstituentDeduplicator`'s superseded-job audit trail is singular, not a full history.** When
  three or more contributions collide on the same `(instrumentToken, timeframe, tradingDate)` key,
  only the second-most-recent contribution's job id is retained in `supersededByJobId` — earlier
  losers in that group are dropped from the audit trail entirely (this is explicitly acknowledged
  as a documented limitation in `ConstituentDeduplicator`'s own Javadoc, not a newly discovered
  bug, but worth restating here since it directly affects the completeness of per-row lineage).
- **No DB-level trigger prevents mutating a `PUBLISHED` revision row directly.** Immutability is
  enforced only by the narrow surface of `ResearchDatasetRevisionRepository` (no update method
  besides the conditional `markSuperseded`) plus the single production `JdbcResearchDatasetRevisionRepository`
  implementation — a hypothetical future direct-SQL write or a new repository implementation could
  bypass the invariant; there is no `CHECK`/trigger-level backstop analogous to the
  `UNIQUE (research_dataset_id, revision_number)` constraint that protects number uniqueness.

## 11. Source files inspected

Application code:
- `src\main\java\com\marketdata\historical\dataset\ResearchDataset.java`
- `src\main\java\com\marketdata\historical\dataset\ResearchDatasetRevision.java`
- `src\main\java\com\marketdata\historical\dataset\ResearchDatasetConstituent.java`
- `src\main\java\com\marketdata\historical\dataset\ResearchDatasetRepository.java`
- `src\main\java\com\marketdata\historical\dataset\JdbcResearchDatasetRepository.java`
- `src\main\java\com\marketdata\historical\dataset\ResearchDatasetRevisionRepository.java`
- `src\main\java\com\marketdata\historical\dataset\JdbcResearchDatasetRevisionRepository.java`
- `src\main\java\com\marketdata\historical\dataset\ResearchDatasetConstituentRepository.java`
- `src\main\java\com\marketdata\historical\dataset\JdbcResearchDatasetConstituentRepository.java`
- `src\main\java\com\marketdata\historical\dataset\ResearchDatasetService.java`
- `src\main\java\com\marketdata\historical\dataset\ResearchDatasetRevisionService.java`
- `src\main\java\com\marketdata\historical\dataset\DatasetKeyGenerator.java`
- `src\main\java\com\marketdata\historical\dataset\RevisionContentHasher.java`
- `src\main\java\com\marketdata\historical\dataset\ConstituentDeduplicator.java`
- `src\main\java\com\marketdata\historical\dataset\ConstituentContribution.java`
- `src\main\java\com\marketdata\historical\dataset\RevisionStatus.java`
- `src\main\java\com\marketdata\historical\dataset\RevisionCompletenessStatus.java`
- `src\main\java\com\marketdata\historical\dataset\ConstituentAvailabilityStatus.java`
- `src\main\java\com\marketdata\historical\dataset\ProcessingJobType.java`
- `src\main\java\com\marketdata\historical\dataset\ProcessingJobStatus.java`
- `src\main\java\com\marketdata\historical\dataset\DatasetProcessingJob.java`
- `src\main\java\com\marketdata\historical\dataset\DatasetProcessingJobRepository.java`
- `src\main\java\com\marketdata\historical\dataset\JdbcDatasetProcessingJobRepository.java`
- `src\main\java\com\marketdata\historical\dataset\DatasetProcessingJobService.java`
- `src\main\java\com\marketdata\historical\dataset\ResearchDatasetRevisionEvent.java`
- `src\main\java\com\marketdata\historical\dataset\ResearchDatasetRevisionEventFactory.java`
- `src\main\java\com\marketdata\historical\dataset\ResearchDatasetRevisionEventType.java`
- `src\main\java\com\marketdata\historical\dataset\ResearchDatasetRevisionPublicationService.java`
- `src\main\java\com\marketdata\historical\dataset\ResearchDatasetRevisionPublicationRecord.java`
- `src\main\java\com\marketdata\historical\dataset\ResearchDatasetRevisionPublicationStatus.java`
- `src\main\java\com\marketdata\historical\dataset\ResearchDatasetRevisionPublicationRepository.java`
- `src\main\java\com\marketdata\historical\dataset\JdbcResearchDatasetRevisionPublicationRepository.java`
- `src\main\java\com\marketdata\historical\dataset\ResearchDatasetRevisionPublicationEventListener.java`
- `src\main\java\com\marketdata\historical\dataset\ResearchDatasetRevisionPublicationRecoveryScheduler.java`
- `src\main\java\com\marketdata\historical\dataset\ResearchDatasetRevisionPublicationRequested.java`
- `src\main\java\com\marketdata\historical\dataset\KafkaResearchDatasetRevisionEventPublisher.java`
- `src\main\java\com\marketdata\historical\lineage\DatasetLineageController.java`
- `src\main\java\com\marketdata\historical\lineage\DatasetLineageService.java`
- `src\main\java\com\marketdata\historical\controller\ResearchDatasetController.java`
- `src\main\java\com\marketdata\historical\controller\dto\ResearchDatasetResponseDto.java`
- `src\main\java\com\marketdata\historical\controller\dto\ResearchDatasetRevisionResponseDto.java`
- `src\main\java\com\marketdata\historical\controller\dto\ResearchDatasetConstituentResponseDto.java`
- `src\main\java\com\marketdata\historical\controller\dto\ResearchDatasetRevisionCoverageResponseDto.java`
- `src\main\java\com\marketdata\historical\query\RevisionSnapshotResolver.java`
- `src\main\java\com\marketdata\historical\manifest\DatasetManifest.java` (legacy contrast only)
- `src\main\java\com\marketdata\historical\manifest\DatasetManifestService.java` (legacy contrast only)

Flyway migrations:
- `src\main\resources\db\migration\V19__research_datasets.sql`
- `src\main\resources\db\migration\V20__dataset_processing_jobs.sql`
- `src\main\resources\db\migration\V21__research_dataset_revisions.sql`
- `src\main\resources\db\migration\V22__research_dataset_constituents.sql`
- `src\main\resources\db\migration\V28__research_dataset_revision_publications.sql`

Tests (worked examples / grounded assertions):
- `src\test\java\com\marketdata\historical\dataset\DatasetProcessingFoundationPostgresTest.java`
- `src\test\java\com\marketdata\historical\dataset\ConstituentDeduplicatorTest.java`
- `src\test\java\com\marketdata\historical\dataset\DatasetKeyGeneratorTest.java`
- `src\test\java\com\marketdata\historical\dataset\ResearchDatasetRevisionServicePublicationTest.java`

Background context (prior findings, re-verified against the current code above, not restated as
fact without that re-verification):
- `docs\service-1-phase5\DATASET_VERSIONING_AND_LINEAGE.md`
- `docs\service-1-phase5\EXECUTION_TRACKER.md` (the `p54-research-dataset-assembly` row)
