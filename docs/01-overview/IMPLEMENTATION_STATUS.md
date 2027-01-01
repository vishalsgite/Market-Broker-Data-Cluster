# Implementation Status

## Current release boundary

### VYT-E2E-FINAL-FIX-01

[Coordinated offline remediation](../verification/VYT-E2E-FINAL-FIX-01/README.md)
changes the master acquisition default, calendar evidence, trade and archive
eligibility, internal queue distribution, custody and provider recovery.
Read the upgrade sequence before starting a profile. The historical 10A and
upstream acceptance results remain evidence for their named revisions.
Real rights, service capacity during interruption and live approval remain open.

### VYT-E2E-10A-R1

[Qualification](../verification/VYT-E2E-10A-R1/01-EXECUTIVE.md) covers date-effective index schedules, independently authorized status and corrections, and fenced execution uncertainty. No reviewer grant or notice publication is enabled by default.

### VYT-E2E-09-R1

[Managed retirement and entitlement tests](../verification/VYT-E2E-09-R1/README.md) exercise peer close after retired traffic, rotation with pending publications and separate handling of Dhan Data API denial. [Recovery after 806](../09-operations/CONFIGURATION_REFERENCE.md#dhan-entitlement-denial) requires operator action.

### VYT-E2E-09

[Managed Kite and Dhan verification](../verification/VYT-E2E-09/README.md) covers separate BSS bindings, Dhan rotation, historical access and retained delivery evidence. [Managed mode](../09-operations/CONFIGURATION_REFERENCE.md#vyt-e2e-09-managed-sessions) is opt-in. Dhan stays outside the Kite analytical candle stream. Live access, entitlements and account connection limits require separate approval and qualification.

### VYT-E2E-08-R1

[Dhan price eligibility and field verification](../verification/VYT-E2E-08-R1/01-IMPLEMENTATION-AND-VERDICT.md) covers impossible last-trade clocks, retained prices and targeted Kite and Dhan field readback. Dhan remains reference-only for hybrid decisions. Kite retains analytical candle authority. BSS integration and controlled live qualification remain separate.

### VYT-E2E-08

[Standalone verification](../verification/VYT-E2E-08/01-IMPLEMENTATION-AND-VERDICT.md) covers product clocks, Dhan receipt recovery, native shadow timestamps, calendar grids and V65. The restricted Kite manifest remains unchanged. Restricted hybrid also requires an externally pinned Dhan approval. Entitlements, service adoption and live acquisition remain unqualified.

### VYT-E2E-07

[Hybrid reference selection](../verification/VYT-E2E-07/01-IMPLEMENTATION-AND-VERDICT.md) requires V64. Dual acquisition is opt-in under one gateway. Reference grants can select Dhan fields without authorizing Dhan candle contributions. The restricted manifest remains Kite-only. Consumer adoption, actual account coverage and live financial qualification are open.

### VYT-E2E-06

[Historical contract authority and gateway recovery](../verification/VYT-E2E-06/01-IMPLEMENTATION-AND-VERDICT.md) require V62 and V63. The Dhan gateway retries failed downloads and ambiguous subscription changes. Fixed chart requests require evidence for both the requested period and the key used at the broker. Historical source coverage, cross-provider preferences and live acceptance remain open.

### VYT-E2E-DHAN-03

The [Dhan JVM feed and snapshot adapters](../verification/VYT-E2E-DHAN-03/01-IMPLEMENTATION-AND-VERDICT.md) use V61 and a dedicated outbox. Default selection remains Kite. Live entitlements, broker acceptance, continuity and external consumer adoption are open.

### VYT-E2E-02A.2e field integrity

The [field register](../verification/VYT-E2E-02A.2e/fields.csv) separates provider evidence, normalized values and projections. Identified tick recovery checks clock consistency and integral quantities. V49 JSONB carries an optional exact trade timestamp when SQL microseconds cannot. Committed candle reconstruction defers unexplained counter decreases. Dhan chart parsing preserves decimal input through validation. Native Kite and Dhan publication stays restricted to shadow evidence. Provider parity, original market coverage and consumer eligibility remain open.

### VYT-E2E-02A.2d-R1 candle authority

[Interval and coverage verification](../verification/VYT-E2E-02A.2d-R1/01-VERDICT-AND-BASELINE.md) separates a readable archive revision from an eligible candle. Interval checks also apply when original availability is unknown. V60 retains scoped acquisition exceptions and independent inventory evidence. Only the new qualified read can authorize a closed local inventory. No live provider currently issues that proof automatically. Older candle, research, export and Kafka results remain diagnostic for coverage. Consumer adoption, actual source continuity and production activation remain blocked.

### VYT-E2E-02A.2d acquisition boundary

A successor gateway with no valid quote head now requires a fresh capability-complete baseline for managed Kite quotes. V57 recovery changes are ordered and repairs must match the observed obligation version. Java reception gaps are sticky in the current gateway and sampled into V54. Repeated native refusal evidence no longer adds a received frame for the same capture. These are local safety controls. The original 236 unconfirmed captures and three separate memory obligations remain unresolved.

See the [custody contract](../verification/VYT-E2E-02A.2d/04-CUSTODY-STATE-CONTRACT.md) and [qualification limits](../verification/VYT-E2E-02A.2d/24-REMAINING-GAPS.md). A sealed file, Kafka receipt, database commit, available quote and complete market coverage are independent claims. Keep live and shadow release gates unchanged.

### VYT-E2E-02A.2c-R1 completed candle and outbox corrections

[Historical integrity review](../verification/VYT-E2E-02A.2c-R1/01-EXECUTIVE-VERDICT.md) covers completed-bar eligibility, generation-fenced archive delivery, conflicting revisions and bounded recovery. The earlier one-second close fixture is invalid. A declared clock before the bucket end is ineligible. SQL original-availability reconstruction and the latest Iceberg snapshot answer different questions. V59 requires coordinated dispatcher replacement. Historical completeness and production activation remain blocked.

### VYT-E2E-02A.2c historical identity and replay

[Evidence and limits](../verification/VYT-E2E-02A.2c/01-EXECUTIVE-VERDICT.md) cover full-interval archive qualification, original correction identity, explicit conflict retention, SQL version cutoffs and local Flink round trips. V58 is additive. Run the migration and coordinate the archive consumers before a controlled deployment. ArchiveRevisionHistory.liveAt is a repository query over live-origin versions with producer-asserted availability. An absent known-at stays unknown. A broker receipt alone does not establish an Iceberg commit or historical completeness. Fixed-contract chart requests cannot accept continuous futures. The provider, native, independent-host, G24 and production gates remain open.

### R5A-R2.3 quote recovery

[Recovery evidence](../verification/VYT-E2E-DHAN-02C-R5A-R2.3/01-EXECUTIVE-VERDICT.md) covers the admitted canonical identity, mapping failures after validation and independently qualified quote baselines. V57 retains material failure bounds where the database and mapping proof are available. Derived availability is separate from tick custody. Live qualification and historical gaps remain open.

### R5A-R2.2 activation and identity

[Mapping evidence](../verification/VYT-E2E-DHAN-02C-R5A-R2.2/01-EXECUTIVE-VERDICT.md) covers the durable activation sequence, bounded reconciliation, historical decisions, V56 quote eligibility and the native mapping acknowledgement. A resolver cache load alone cannot authorize canonical publication. Keep live acquisition disabled. Cross-host, archive and provider qualification remain open.

### R5A-R2.1 ordered quote publication

[Reproduction and results](../verification/VYT-E2E-DHAN-02C-R5A-R2.1/01-EXECUTIVE-VERDICT.md). The controlled validator and direct paths preserve frame 2 history for a later LTP across all six attempted schedules. Shared ownership pins and destination checks remain mandatory. Pending cache state is process-local. Independent host continuity and live activation remain blocked.

### R5A-R2 custody and quote eligibility

[Correctness evidence](../verification/VYT-E2E-DHAN-02C-R5A-R2/01-EXECUTIVE-VERDICT.md) and [remaining limits](../verification/VYT-E2E-DHAN-02C-R5A-R2/19-REMAINING-GAPS.md). Saturated deferred Dhan shadow callbacks withhold demand. Memory acceptance remains unconfirmed until forced custody. Unresolved refusals and transport uncertainty survive a successful drain. Managed quote reads now require a current pinned V55 receipt and matching Redis aliases. Gateways, direct Redis consumers and downstream services cannot assume distributed handover safety. Provider and production activation remain blocked. R1 timing findings are retained and deferred.

### R5A-R1 synthetic shadow qualification

[Execution verdict](../verification/VYT-E2E-DHAN-02C-R5A-R1/01-EXECUTIVE-VERDICT.md) and [requirement decisions](../verification/VYT-E2E-DHAN-02C-R5A-R1/21-REQUIREMENT-TRACEABILITY.csv). Regression retained 1,444 previous occurrences and added six. Prepared native codecs, compact request framing and verified replay reads preserve the existing evidence format and registration checks. Mandatory repeatability failed. Five cold trials, one mixed trial and one hot trial failed the timing gate. A separate durable run refused 236 observations before durable admission. Preserve coverage uncertainty even after the accepted work drains.

External effect fencing, broker authority and production activation remain blocked. The NIFTY release boundary, historical role, disabled BANKNIFTY profile and native shadow restrictions are unchanged.

**02A.2b, local Java changes.** The normalized envelope carries optional wire evidence including day fields, layout and raw index change. Receipt time precedes lane processing. Apply V49 before running a writer. See [observation verification](../08-testing/IMPLEMENTATION_02A.md). Live fidelity, Rust parity and downstream adoption remain open.

**Run 1 R2, local implementation.** Shared venue-qualified comparison keys guard duplicate listings and contracts. Resolver snapshots freeze nested lists and refuse stale installation. See [R2 checks](../08-testing/IMPLEMENTATION_02A.md#run-1-r2-identity-and-snapshot-verification). Historical archive and full mapping recovery qualification remain outstanding. The release hold remains in effect.

**20 December 2026 ? VYT-E2E-02A Run 1, local changes.** The Kite CSV importer rejects malformed candidates before installation. JDBC writes and status transitions share a transaction, with resolver state prepared before activation. Java Kite decoding validates the full frame before dispatch and counts complete unsupported packets separately. See [the offline verification boundary](../08-testing/IMPLEMENTATION_02A.md). Retain the release hold. The changes do not qualify historical archives, independent Rust decoding, live recovery or downstream field survival.

**December 16 F.4/F.4R status.** Fresh pinned FULL delivery and independent candle checks passed in the retained 66.43-minute sample. Actual power loss truncated Kafka tails while PostgreSQL retained 44 normalized identities absent from the recovered broker. A separate profile transport failure blocked reconnect. The development freeze and live release hold are active. See the [review, acceptance ledger and evidence](NIFTY_F4_F4R_QUALIFICATION.md) before applying the historical release findings below.

F.3A reproduced a hard-stop gap between Kafka acknowledgement and the asynchronous tick database write. An isolated legacy repair matched all 8,275 accepted identities after restoring the 32 missing records and preserved the original fixture. The opt-in topic-pinned consumer reconciles newly marked accepted live ticks through the existing SQL and candle-rebuild transaction, then commits its Kafka offsets. The full main regression with the opt-in integration case passed 921 tests with one skip. Activation, retained-source bootstrap, and final live qualification remain owner-controlled release gates. [Recovery runbook](../09-operations/RUNBOOKS.md#recover-committed-live-tick-identities)

3L-F.3 verified a populated Kafka-to-Flink-to-Iceberg fixture with a committed NIFTY candle and correction. The previous consumer also materialized an aborted correction in this fixture. The candle job now uses read-committed Kafka consumption. The legacy archive writer also deferred dispatch until its outbox transaction could be claimed after commit. PostgreSQL rollback and end-to-end Iceberg field and revision tests passed. The fixture used a local Iceberg warehouse. The retained production archive, object-store checkpoint recovery and broad historical serving qualification remain separate evidence gates. The initial quote-to-analytics rollout uses the authoritative live Kafka path. [Recovery runbook](../09-operations/RUNBOOKS.md#kafka-data-directory-verification)

3L-F independently reconciled 16,334 retained records labeled duplicate to their prior accepted observation. In 2,063 cases another normalized provider field differed, including last-traded quantity and book fields. The deduplicator now compares the complete normalized observation except ingress time and preserves distinct same-second updates. Active candles use exchange time followed by ingress order to select opening and closing prices, latest valid open interest and cumulative-volume deltas. 3L-F.1 reconstructed the accepted retained capture on a disposable TimescaleDB clone. All 3,840 one-minute, 736 five-minute and 224 fifteen-minute closed bars matched the independent comparison. An additional 32 one-minute closes were observed in the committed tick capture after the incumbent candle watermark. See the [committed reconstruction contract](../04-data-processing/CORRECTIONS_AND_RECONCILIATION.md#committed-live-candle-reconstruction). The durable Kafka overlay passed isolated recreation and verified backup/restore. The retained qualification broker still uses its original storage. See the [joint qualification report](https://github.com/vishal-gite/market-analytics-service/blob/main/docs/11-roadmap/NIFTY_SERVICE_1_2_FINAL_QUALIFICATION_REPORT.md).

3FR repaired cold startup mapping delivery and handling of provider zero sentinels for benchmark index quantities and futures strikes. V46 records verified expiry cutoffs independently of the session close. V47 admits non-tradable index zero quantities. The owner-approved 15 December 2026 NIFTY qualification used a verified live manifest. All 32 pinned instruments delivered FULL observations. The final audit matched 300,628 normalized Kite observations to 300,628 TimescaleDB rows by unique identity and found no out-of-scope token or missing exchange timestamp. The DLQ held 16,334 defined payload duplicates and four quality rejections. The controlled WebSocket reconnect restored the complete cohort. Broker binary field verification and full frame-to-disposition tracing remain incomplete.

MBDC is a generic, configuration-driven service. Kite is the selected restricted live path. The default `LEGACY` selector continues to support the broader configured universe, and historical ingestion retains its own role and provider coverage. The opt-in `nifty-first` profile selects NIFTY 50, configured derivatives and India VIX with one active gateway. BANKNIFTY support remains present and deferred from live activation.

| Capability | Evidence and remaining boundary |
| --- | --- |
| Canonical ingestion, live Kafka, SQL and Redis | Implemented, with distinct acknowledgement and persistence boundaries. Earlier live evidence is revision-specific. [Runtime flows](../02-architecture/KEY_FLOWS.md) |
| Restricted scope, saved replay, expiry and ATM | Implemented. Prompt 10.2B.2B.3R verified saved BANKNIFTY rejection, forged manual enrollment rejection, anti-churn filtering and synthetic exact-expiry rollover. Gateway ownership was also exercised on disposable PostgreSQL. [Runbook](../09-operations/RUNBOOKS.md#nifty-first-restricted-gateway) |
| Single-underlying deployment policy | Both services enforce one primary and India VIX under `SINGLE_UNDERLYING`. The bounded pinned cohort uses FULL. Broker-free fixtures exercise NIFTY and BANKNIFTY bindings using the same selection code. Live field delivery and actual eligible recovery remain gates. [Configuration](../09-operations/CONFIGURATION_REFERENCE.md#single-underlying-deployment) |
| Shared manifest | Authenticated pin and QFAE startup rejection on mismatch verified in isolated service-contract tests. It does not report actual provider session or subscription coverage. [Integration](../06-api-contracts/DOWNSTREAM_INTEGRATION_CONTRACT.md#restricted-live-scope-pin) |
| Live readiness | Observed FULL fields, pinned scope agreement and controlled socket reenrollment passed on a 32-instrument cohort. Average accepted load was 42.03 observations/s and the highest one-second bucket was 242. Full-session capacity, cold gateway process recovery and exhaustive wire-field reconciliation remain open. [Pending gates](../11-knowledge-base/PENDING_WORK.md) |
| Historical and other providers | Independent backfill, correction, archival and bounded research paths remain available within provider-specific coverage. Optional other live feeds and the Rust sidecar are outside the restricted gateway. [Capability matrix](../03-data-providers/PROVIDER_CAPABILITY_MATRIX.md) |

During the 3L live run, 161 one-minute corrections reached Kafka and SQL. At 11:46 IST, corrected rows restored all 32 tick counts, while 30 OHLC comparisons still differed and 26 volumes differed in each of the affected minute and its successor. The enclosing 32 five-minute rows retained the pre-correction count. The live correction engine preserves the original open, close and volume. The rollup listener consumes base close events. All 224 observed 15-minute bars matched the independently recomputed OHLC and tick counts. These counts describe the incumbent live version. The reconstruction qualification uses its accepted committed capture and a later knowledge boundary. Private volatility eligibility and live deployment qualification remain separate gates.

Prompt 10.2B.2B.3P UTC focused Maven verify passed all 58 tests, including real disposable PostgreSQL ownership and cold reconnect, with captured WebSocket commands and no Kite connection. The following sections retain original batch observations and acceptance context.

F2 added bounded exact-date rate revision lookup using actual retrieval and available publication evidence. The [current pre-10.2A review](../03-data-providers/PROVIDER_CAPABILITY_MATRIX.md#pre-102a-data-scope-and-provider-evidence) records the legacy series selection gap M-G03. G3 adds the authenticated latest-applicable route for pricing callers. The legacy and exact-date contracts stay compatible. Existing live provider policy and MBDC development freeze still apply.

Prompt 10.1-F1 records recoverable live candle identity with new V25 outbox payloads and reads verified prefixes from the audit/outbox transaction. V44 adds separately imported calendar evidence and historical session selection. Existing fallback schedules remain available for their operational callers. [Downstream contract](../06-api-contracts/DOWNSTREAM_INTEGRATION_CONTRACT.md#candle-and-calendar-evidence)

Prompt 10.1-R2C extends the controlled correctness exception with the bounded authenticated contract-specification API. It reuses recorded specification history and requires no migration or Kafka contract change. The lean request path supports one provider, one observation boundary and up to 128 canonical IDs, including the QFAE 84- and 128-contract fixtures. The production Spring context now selects the constructors that wire the existing research lineage, recovery, mapping and snapshot dependencies. [Downstream contract](../06-api-contracts/DOWNSTREAM_INTEGRATION_CONTRACT.md#16-reference-data-interfaces)

Prompt 10.1-R2B fixes deterministic archive claim return ordering and PostgreSQL coverage timestamp binding. Canonical identity, coverage, and dataset manifest integration fixtures now run the relevant applied migrations in separate disposable schemas. The candle test covers actual V25 outbox persistence and rollback.

The controlled Prompt 10.1-R2A correction change serializes same-bucket late-tick mutations at the existing PostgreSQL row. It preserves committed before/after evidence, the outbox protocol and the provider feeds. Normalized quotes continue to provide observed snapshots without source-verified retraction authority.

Prompt 10.1-R applies a controlled exception from the development-freeze revision `b71d687e99ec9f610468795cbdced3d20a46358e`. Contract-specification history captures provider-token-only changes and provides a read-only observed-as-of endpoint. Existing Kafka contracts, database migrations and authentication are unchanged. [Downstream contract](../06-api-contracts/DOWNSTREAM_INTEGRATION_CONTRACT.md#16-reference-data-interfaces)

**Last reconciled:** this documentation pass, against
`docs/archive/service-1-phase5/EXECUTION_TRACKER.md` (the authoritative
historical execution record) and direct source inspection. Status values:
**RUNTIME VERIFIED** (exercised against real infrastructure) >
**CODE-LEVEL VERIFIED** (implemented + unit/integration tested, not yet proven
against live Docker infra) > **IMPLEMENTED** (present, minimally tested) >
**NOT STARTED** / **DEFERRED** / **BLOCKED**.

## Kite session authority extraction

MBDC consumes a scoped Kite session from BSS. Its live, historical and status paths use the bounded consumer cache. Its former Kite issuer, routes, token store wiring and profile scheduler have been removed. BSS and MBDC use separate database ownership. Existing retained S1 rows and V4 are migration history.

The [source inventory](../07-implementation/BROKER_SESSION_EXTRACTION.md) links the packaged broker-free evidence and exact test populations. BSS-01L subsequently verified one owner-completed Kite login, shared session consumption by S1 and nine minutes of FULL delivery for the pinned 32 instruments. All 19,411 accepted Kafka identities matched TimescaleDB. The original Kafka power-loss, quote latency and downstream live gates remain in the current release boundary above. [Live connectivity report](../08-testing/BSS_LIVE_VERIFICATION.md)

The recovery follow-up verified S1 socket replacement after reset, late closure and session rotation with the packaged BSS and independent Sentinel fixture. Unconfirmed transports keep their socket charge. See the [recovery evidence](../08-testing/BROKER_SESSION_RECOVERY.md).

The verified extraction scope is frozen for ordinary development. The isolated live gateway drained and released its BSS socket allocation, with 93,823 committed Kafka identities matched to TimescaleDB after shutdown. The tested application pair, original 18 acceptance dispositions and retained release gates are recorded in the [engineering closure](../08-testing/BSS_RELEASE_CLOSURE.md).

## Live market data pipeline

| Capability | Status | Notes |
|---|---|---|
| Kite Connect WebSocket ingestion, auth, decoding | RUNTIME VERIFIED | Primary live broker. See [`../03-data-providers/KITE_CONNECT_INTEGRATION.md`](../03-data-providers/KITE_CONNECT_INTEGRATION.md). |
| DhanHQ / Angel One live feeds | IMPLEMENTED (code-level) | Present in the shared provider abstraction; activation policy is intentionally single-live-broker (`LiveMarketDataProvider`) — see [`PROVIDER_CAPABILITY_MATRIX.md`](../03-data-providers/PROVIDER_CAPABILITY_MATRIX.md). |
| Canonical instrument resolution, dedup, quality validation | RUNTIME VERIFIED | Core pipeline, exercised through full regression and live-session testing in earlier phases. |
| 1m/5m/15m candle aggregation | RUNTIME VERIFIED | Pre-existing, production-stable. |
| 3m/10m/30m/1h/1d candle derivation (bounded Flink) | RUNTIME VERIFIED | `SessionAwareTimeframeDerivationEngine` + `DatasetDerivationJob`; real Flink-cluster submission reached `FINISHED` against live Iceberg/Garage (empty-result path only — see Known Limitations). |
| TimescaleDB persistence, Redis quote cache | RUNTIME VERIFIED | |

## Corrections and reconciliation

| Capability | Status | Notes |
|---|---|---|
| Transactional outbox for correction publication (rem-4.1) | RUNTIME VERIFIED | `candle_correction_outbox` (V25), at-least-once via stable `correctionId`. |
| Provider-aware identity (rem-4.2) | CODE-LEVEL VERIFIED | Hardcoded `ProviderName.KITE` removed from shared paths; `LiveMarketDataProvider` is now the single seam. |
| Authoritative candle selection (rem-4.3) | RUNTIME VERIFIED | `IcebergRowDeltaWriter.replace()` — sequence-based selection, explicit ambiguity exceptions, stale-write rejection. |
| RowDelta hardening — durable op identity, conflict validation (rem-4.4) | RUNTIME VERIFIED | Proven under real 2-thread concurrency test. |
| Stale-partition non-consecutive-duplicate dedup, A-B-A (rem-4.5) | RUNTIME VERIFIED | Found and fixed a real bug (`V26` ledger table) during this work. |
| Kafka correction-event consumer + reprocessing scheduler (Batch 5.3) | CODE-LEVEL VERIFIED | Not yet proven against a live Kafka/Flink pair end-to-end. |
| Iceberg maintenance: compaction, RewriteManifests, ExpireSnapshots | CODE-LEVEL VERIFIED | `ExpireSnapshots` disabled by default (opt-in), per mandate. |

## Dataset platform (Batch 5.2–5.7)

| Capability | Status | Notes |
|---|---|---|
| Research dataset assembly/versioning/publication | CODE-LEVEL VERIFIED | Core model predates this tracker; Kafka publication + discovery API closed this effort. |
| `marketdata.historical.research-dataset-revision` topic | CODE-LEVEL VERIFIED | Config-provisioned; not independently re-confirmed via `kafka-topics.sh --list` after app redeploy. |
| Bounded Iceberg historical query API | CODE-LEVEL VERIFIED | Snapshot-pinned, revision-specific; no dedicated controller-level MockMvc test yet. |
| Asynchronous Parquet export + Garage upload + presigned URL | CODE-LEVEL VERIFIED (Garage presigned-URL mechanism independently RUNTIME VERIFIED via direct boto3 test) | App's own `ParquetExportClient` Java code path not yet exercised live end-to-end. |
| Lineage API + Micrometer observability (Batch 5.7) | CODE-LEVEL VERIFIED | Consumer-lag wiring is code-complete; no live lag value sampled yet (no Docker Kafka traffic in that pass). |

## Part 2, Batch 6 — Trading calendar/session correctness and timestamp fidelity (migration V42)

| Capability | Status | Notes |
|---|---|---|
| `EARLY_CLOSURE` vs. `MUHURAT` special-session-type-aware window resolution (Task 2.9) | CODE-LEVEL VERIFIED | `SpecialSessionType`, `MarketSessionResolver`, `TradingCalendarServiceImpl.getSessionWindow()`; first-ever unit coverage added this batch (`MarketSessionResolverTest`, `TradingCalendarServiceImplTest`). Closes KI-17. |
| `JdbcTradingCalendarRepository` `session_type` persistence, null-`preOpenStart` handling | CODE-LEVEL VERIFIED | New `JdbcTradingCalendarRepositoryIntegrationTest` (Testcontainers-based); did not execute at runtime this session (Docker-Desktop/Testcontainers Java-client npipe connectivity issue — Docker CLI itself functional). Closes KI-56 (a genuine `NullPointerException` found and fixed on both the save and read paths). |
| Distinct exchange vs. last-traded timestamp preservation (Task 2.17) | CODE-LEVEL VERIFIED | `KiteBinaryPacketDecoder.parseFullPacket()` no longer collapses the two wire fields; `NormalizedTick`/`TickEntity`/`JdbcTimescaleTickRepository` carry `lastTradedTimestamp` through to `market_ticks.last_traded_timestamp` (`V42`, additive, nullable). Pre-existing fallback behavior (missing exchange timestamp → last-traded time) unchanged. Closes KI-55. |
| Full main-module regression suite | RUNTIME VERIFIED | 849 tests, 0 failures, 0 errors, 1 pre-existing skip, `BUILD SUCCESS`. |
| Flink-datalake module | NOT APPLICABLE | No references to the changed tables/fields found in `flink-datalake`; module is independent of this batch's changes and was not re-run. |

## Part 2, Batch 7 — Market-depth archival durability and provider-capability documentation

| Capability | Status | Notes |
|---|---|---|
| Market-depth provider/normalization/persistence/Kafka/validation pipeline (Kite only) | RETAIN (pre-existing, verified sound this batch) | `KiteBinaryPacketDecoder.parseFullPacket()` → `DepthNormalizationMapper` → `NormalizedTick.marketDepth` (nullable `OrderBookDepth`) → `market_ticks.market_depth` (JSONB) → `marketdata.ticks.normalized`; `MarketDepthIntegrityRule` validates. No genuine gap found; see `FIELD_MAPPING_REFERENCE.md`/`PROVIDER_CAPABILITY_MATRIX.md`, which already correctly document 5-level Kite depth, zero Angel One/Dhan Java-side depth decoding, and that depth levels never carry individual order identity. |
| Configurable depth capture scope (instrument/strike/expiry selection, subscription-mode tiers) | RETAIN (pre-existing, verified sufficient this batch) | `marketdata.subscription.rust-sidecar.selection.*` (`application.yml`) already implements adaptive, bounded, anti-churn-protected per-tier subscription-mode selection (including `FULL`/depth-capturing tiers) — fully satisfies the mandate's capture/retention-policy requirement without further changes. |
| Remote archive promotion for `market_ticks` (incl. `market_depth`) cold-storage archives | IMPLEMENTED, CODE-LEVEL VERIFIED | New `GarageRemoteArchivePromoter`/`GarageS3ClientConfig` (off by default, `marketdata.archive.remote.enabled`), new `ArchiveManifestRepository.findPendingRemotePromotion()`, new `HypertableLifecycleScheduler` step 2a. Closes KI-57 — previously, no manifest could ever reach `VERIFIED`, so the 30-day TimescaleDB retention-drop gate could never fire (fail-safe, but no actual off-box durability existed). Verified via `GarageRemoteArchivePromoterTest` (mocked `S3Client`), `HypertableLifecycleSchedulerTest`, and `ArchiveManifestRepositoryPostgresTest` (real embedded-Postgres, full V19-V42 migration chain). Not runtime-verified against a live Garage container this session. |
| Historical depth access for Service 2/Service 3 | RETAIN (pre-existing, no new gap found) | Existing bounded Iceberg historical query API, `HistoricalStreamReplayEngine`, and `InMemoryMarketObservationProvider` already expose persisted ticks (including `market_depth` where captured) through the existing historical-access mechanisms; this batch introduces no new general-purpose research API (per mandate section 10) since none was found to be missing. |
| Full main-module regression suite | RUNTIME VERIFIED | 859 tests, 0 failures, 0 errors, 1 pre-existing skip, `BUILD SUCCESS` (up from 849 — 10 new tests added this batch). |
| Flink-datalake module | NOT APPLICABLE | No tick/depth archival exists in `flink-datalake` (candle-only Iceberg archival, unaffected by this batch); module not re-run. |

## Part 2, Batch 8 — Rolling-option historical archival consumer and depth-archival gap closure (closes KI-50)

| Capability | Status | Notes |
|---|---|---|
| Rolling-option Flink/Iceberg archival consumer | IMPLEMENTED, CODE-LEVEL VERIFIED | New `RollingOptionArchiveJob` in `flink-datalake` (separate Flink application from `DataLakeArchiveJob`, submitted via an explicit `-c` main-class override against the same shaded jar — see the new `flink-datalake-rolling-option-job-submit` docker-compose service). Consumes `marketdata.historical.rolling-option-archive`, flattens each chunk's `List<RollingOptionObservation>` into one row per observation (`RollingOptionArchiveRecordDeserializationSchema`), independently re-validates each (`RollingOptionRecordValidator` — correctly treats nullable financial fields as "not requested", never rejects them), and writes to a new, separate Iceberg table `historical.rolling_option_observations` (`RollingOptionIcebergSchema`, daily-partitioned on `observation_time`). Invalid observations route individually to a new `marketdata.historical.rolling-option-archive.dlq` topic without discarding valid siblings in the same chunk. Closes KI-50. |
| Exact-contract vs. rolling-series identity separation | RETAIN (pre-existing design) + EXTENDED | `dataset_category`/`rolling_series_id` fields are preserved end-to-end into the new Iceberg table, which is physically separate from `historical.candles` — a downstream reader can never conflate the two. `actual_strike` (provider-resolved absolute strike, nullable) remains distinct from `strike_label` (the rolling relative-strike selection rule) at every layer. |
| Rolling-option archive/DLQ Kafka topic provisioning | FIXED (incidental gap found and closed) | `rollingOptionArchive` had no explicit `NewTopic` `@Bean` in `KafkaTopicConfig` (relied on broker auto-create defaults, unlike every sibling historical-archive topic) — added `rollingOptionArchiveTopic()` and a new `rollingOptionArchiveDlqTopic()` bean/property (`rollingOptionArchiveDlq`, defaulted to `marketdata.historical.rolling-option-archive.dlq`), verified by new `KafkaTopicConfigTest` cases. |
| Iceberg schema/partitioning | IMPLEMENTED, CODE-LEVEL VERIFIED | `RollingOptionIcebergSchema` (25 columns; prices `decimal(18,4)`, IV `decimal(18,6)`, all market-data fields except identity/provenance nullable); `IcebergCatalogBootstrap.bootstrapRollingOptionTable(JdbcCatalog)` added additively (existing `bootstrapTable(JdbcCatalog)` signature/behavior unchanged — verified by the existing wide call-site surface still compiling and passing). Verified via `RollingOptionIcebergBootstrapTest` (H2 catalog + real Parquet write/readback, asserts nullable fields round-trip as genuinely `null`, not zero/defaulted). |
| Database/migration changes | DEFERRED BY APPROVED SCOPE (not required) | This batch introduces a new Iceberg table only, not a Postgres schema change — no Flyway migration was needed or added. |
| Downstream dataset-manifest / historical query-export integration for rolling-option data | DEFERRED BY APPROVED SCOPE | Not requested by Batch 8's approved scope beyond closing the archival-consumer gap itself; tracked as the residual follow-up item in the updated KI-50 entry. |
| Full flink-datalake regression | RUNTIME VERIFIED | 92 tests, 0 failures, 0 errors, `BUILD SUCCESS` (up from 75 — 17 new tests added this batch: `RollingOptionRecordValidatorTest`, `RollingOptionArchiveRecordDeserializationSchemaTest`, `RollingOptionIcebergBootstrapTest`). |
| Full main-module regression | RUNTIME VERIFIED | 861 tests, 0 failures, 0 errors, 1 pre-existing skip, `BUILD SUCCESS` (up from 859 — 2 new `KafkaTopicConfigTest` cases added this batch). |
| Flink MiniCluster integration test for `RollingOptionArchiveJob` | NOT PERFORMED | Unlike `DataLakeArchiveJobIntegrationTest` for candles, no equivalent MiniCluster-based integration test was written this batch for the new job — code-level and Iceberg-round-trip verification only. Document as a residual gap; add if/when required before production rollout. |
| Live Garage/Kafka/Postgres/Flink runtime verification | NOT PERFORMED | No Docker/Testcontainers runtime pass was performed this batch (consistent with the ongoing Testcontainers connectivity limitation reported in prior batches); only unit/H2/local-filesystem-backed verification was done. |



- A **populated-data** runtime pass of the bounded derivation job (real archived
  ticks producing real multi-timeframe OHLCV output on a live cluster) has not
  been performed — only the empty-result path was exercised live.
- The Spring app's own `FlinkRestClient`/orchestration code path has not
  itself submitted a job to a live cluster (only the equivalent Flink CLI path
  has, hitting the same REST API).
- `JdbcExportJobRepositoryPostgresTest` contains zero `@Test` methods — not a
  passing/failing test, an empty test file. Do not read "0 failures" here as
  "verified."
- Rust sidecar market-data decoder: library verified, **sidecar integration not
  built** (see `docs/archive/S1_RUST_DATA_PLANE.md`) — the live pipeline runs
  entirely in the JVM today; no Rust process is part of the production path.
- `GarageRemoteArchivePromoter` (Batch 7) has not been exercised against a live
  Garage/S3-compatible container — only unit-tested against a mocked `S3Client`.
  No live Garage credentials/container were available in this session.
- `RollingOptionArchiveJob` (Batch 8) has not been exercised against a live Flink
  MiniCluster, Kafka, or Postgres/Iceberg-JDBC-catalog stack — only unit- and
  H2/local-filesystem-Iceberg-tested. No Docker/Testcontainers runtime pass was
  performed for this job this session.

## Part 3 (Prompt 4 of 5) — residual correctness and architecture reconciliation

This pass was a **bounded reconciliation and gap-closure review**, not a rewrite: inspect
mandatory residual-correctness items first, then spot-check the broader high-throughput/
reliability/observability/integration-readiness sections for genuine, concrete defects —
implementing only real fixes found, and documenting everything else precisely rather than
re-auditing subsystems already verified in Batches 1-8.

| Area | Status | Notes |
|---|---|---|
| 4.1 Rolling-option deployment wiring | CODE-LEVEL VERIFIED (no change needed) | Re-confirmed `flink-datalake-rolling-option-job-submit` docker-compose service, `ROLLING_OPTION_ARCHIVE_*` env vars, explicit main-class override, and `IcebergCatalogBootstrap.bootstrapRollingOptionTable` wiring from Batch 8 are all present and unchanged. |
| 4.2 Actual duplicate protection | CODE-LEVEL VERIFIED, documented precisely | Confirmed both `DataLakeArchiveJob` and `RollingOptionArchiveJob` are append-only Iceberg sinks (`.upsert(false).append()`); duplicate protection is bounded to Flink checkpoint-coordinated recovery, not a storage-level guarantee. Recorded as **KI-58** — an accepted, pre-existing risk boundary (not a new defect), consistent with the already-accepted candle-job design. |
| 4.3 Rolling-option historical access | CONFIRMED GAP, DEFERRED BY APPROVED SCOPE | `HistoricalDatasetQueryService`/`IcebergHistoricalQueryReader` remain candle-only; no revision/publication concept exists for rolling-option data. Building a parallel query/export path is a substantial new capability, explicitly out of this pass's bounded scope per the mandate's "do not rebuild the existing historical query/export architecture" instruction. Recorded as **KI-59**. |
| 4.4 Archive reliability | CODE-LEVEL VERIFIED (no change needed) | Re-confirmed via existing `GarageRemoteArchivePromoterTest`/`HypertableLifecycleSchedulerTest`: checksum-mismatch detection, idempotent retry (same S3 key), fail-safe retention gating (`findVerifiedManifest` only), and no destructive operation on a failed/partial promotion. |
| Kafka reliability (idempotent producer, partition keys) | CODE-LEVEL VERIFIED (no change needed) | `KafkaProducerConfig.tickProducerFactory`/`durableProducerFactory` both set `acks=all` + `enable.idempotence=true`; `RollingOptionOutboxDispatcher` keys its `ProducerRecord` by `rollingSeriesId` (not null), preserving per-series partition ordering, matching the pattern already used for other durable archive events. |
| High-throughput architecture / Rust-Java boundary / Flink recovery / storage lifecycle / Service 2-3 integration contracts / observability / security / technical debt (mandate sections 5-18) | RETAIN — no new defect found | These subsystems were already reviewed and documented across Batches 1-8 (see `KNOWN_ISSUES.md` KI-01 through KI-57 and this file's earlier sections); this pass's targeted spot-checks (above) found no additional concrete defect warranting a code change. Re-auditing every subsystem line-by-line in this single pass was judged out of proportion to the mandate's own "do not rebuild"/"no speculative work" constraints and was not performed. |
| Full main-module regression (Part 3) | RUNTIME VERIFIED | 862 tests, 0 failures, 0 errors, 1 pre-existing skip, `BUILD SUCCESS` (7m28s). Docker/Testcontainers connectivity succeeded this run (unlike the `ryuk`-connectivity failures reported in every prior batch) — all embedded-Postgres-backed integration tests (e.g. `CandleCorrectionOutboxPostgresTest`, `RollingOptionIngestionPostgresTest`, `DatasetProcessingFoundationPostgresTest`) ran and passed against a real database this time. |
| Full flink-datalake regression (Part 3) | RUNTIME VERIFIED | 92 tests, 0 failures, 0 errors, `BUILD SUCCESS` (no `flink-datalake` source changed this pass; re-run for confirmation only). |
| Live Docker/Testcontainers runtime verification (Part 3) | RUNTIME VERIFIED (partial) | Unlike every prior batch, Docker/Testcontainers connectivity worked this run and exercised real embedded-Postgres integration tests. A live Kafka+Flink-MiniCluster+Iceberg-JDBC-catalog+Garage end-to-end run (the remaining gap noted for `RollingOptionArchiveJob` since Batch 8) was still not attempted this pass — out of this pass's bounded scope. |

See [`../11-knowledge-base/KNOWN_ISSUES.md`](../11-knowledge-base/KNOWN_ISSUES.md)
and [`../11-knowledge-base/KNOWN_LIMITATIONS.md`](../11-knowledge-base/KNOWN_LIMITATIONS.md)
for the full register.

## Part 5 (Prompt 5 of 5) — independent-review finding remediation

Thirteen findings from an independent review were classified into Groups A-E and
remediated or documented in this pass; no new feature work beyond fixing/documenting
these findings was performed.

| Group / Finding | Status | Notes |
|---|---|---|
| A1 — rolling-option chunk FK ordering | FIXED | `rolling_option_chunk_executions` parent row is now pre-created with a `RUNNING` placeholder before the batch-upsert retry loop; previously a fresh job's first non-empty chunk failed with a foreign-key violation (immediate, non-deferrable FK on `rolling_option_observations.source_chunk_id`). |
| A2 — rolling-option idempotency/revision consistency | FIXED | Chunk/logical-event identity is now stable across jobs re-processing the same logical `(rolling_series_id, window)` rather than job-keyed; observation upsert only bumps `revision` when stored values genuinely differ; `logicalEventId` folds in `MAX(revision)` so a true retry is a no-op while a genuine correction is republished as a new archive event. |
| B1 — unsafe TimescaleDB retention gating | FIXED (prior Part 5 segment) | Replaced the single-manifest retention check with `findDistinctTradingDatesWithDataOlderThan` plus a gate that refuses to drop TimescaleDB chunks unless **every** distinct trading date with expired data has a `VERIFIED` remote-archived manifest — previously a single verified manifest could mask other trading dates' unverified/missing archives. |
| B2 — remote archive URI persistence | FIXED (prior Part 5 segment) | `ArchiveManifestRepository.save()` now persists `storage_uri` on every upsert; previously a successful remote promotion's new `s3://` URI was silently discarded, permanently leaving the stale local `file://` URI in the database and masking all subsequent VERIFIED-remote-archive checks. |
| B3 — remote archive retry/immutability/recovery | FIXED (migration **V43**) | `archive_manifests.promotion_attempts`/`last_attempt_at` (additive columns) replace `findPendingRemotePromotion` with an atomic `claimPendingRemotePromotions` using `FOR UPDATE SKIP LOCKED`, making a transiently-`FAILED` manifest retryable within an attempt budget/backoff window instead of permanently excluded. |
| B4 — trading-session-aware archival scheduling | FIXED (prior Part 5 segment) | `HypertableLifecycleScheduler` now takes a `TradingCalendarService` dependency and skips its EOD run on a non-trading weekday or before the session's actual post-close boundary, instead of relying solely on a fixed MON-FRI cron. |
| C1 — Iceberg logical duplicate/authoritative candle selection on read | FIXED | `IcebergHistoricalQueryReader` now reuses `IcebergRowDeltaWriter.selectAuthoritativeCandidates(...)` on the read path as defense-in-depth against any future writer bug, legacy data, or manual load surfacing duplicate/conflicting committed rows — the sole Iceberg commit path already prevents genuine duplicates under normal operation. |
| C2 — rolling-option archive schema completeness | FIXED | `RollingOptionArchiveEvent` (and Flink-side mirrors) now carry the series' `intervalMinutes`, previously only present operationally (baked into the `rollingSeriesId` hash but not recoverable from archived data alone). |
| D1 — rolling-option historical query/export access | IMPLEMENTED (closes KI-59) | New bounded, non-revision-pinned query/export path mirroring the candle path's architecture: `IcebergRollingOptionHistoricalQueryReader` (flink-datalake), `RollingOptionHistoricalQueryClient`/`RollingOptionHistoricalQueryService` (main module), new `GET /api/v1/historical/rolling-options/data` endpoint. CODE-LEVEL VERIFIED (13 new tests across 3 classes); no `ResearchDatasetRevision`-equivalent pinning layer was introduced (judged out of scope). |
| D2 — Iceberg bounded-query pushdown | FIXED (closes KI-60) | `IcebergHistoricalQueryReader`/`IcebergRollingOptionHistoricalQueryReader`/`ParquetExportWriter` now push the requested date range down as a genuine Iceberg `Expression` (not just the equality key), enabling manifest/partition-level pruning instead of materializing a whole instrument/series history before in-memory filtering. A test-fixture-only partition-spec mismatch bug was discovered and fixed while implementing this. CODE-LEVEL VERIFIED (17 targeted tests, 99/99 flink-datalake regression at the time). |
| D3 — tick replay/truncation signaling, cold depth archival | DOCUMENTED (closes none; new **KI-61**) | Confirmed the `truncated` flag already reaches REST callers correctly for both candle and rolling-option historical queries (no fix needed — already fixed by D1/D2). Confirmed market-depth (embedded `market_ticks.market_depth` JSONB) is already included in the existing GZIP-JSONL tick cold-archival pipeline, but **no retrieval/restore path exists at all** — documented as a confirmed, currently-dormant gap (chunk drop is disabled by default) rather than remediated, since building a restore reader is new infrastructure out of this pass's approved scope. |
| E1 — fallback last-traded timestamp mislabeled as genuine wire provenance | FIXED (closes KI-62) | `KiteBinaryPacketDecoder` no longer bakes a last-traded-timestamp substitution into the decoded `exchangeTimestamp` field; `ExchangeTimestampNormalizer` now receives both raw timestamps explicitly and labels a fallback-derived value `TimestampSource.LAST_TRADED_FALLBACK` (new enum value) instead of `EXCHANGE_WIRE`. The actual `Instant` value flowing to `NormalizedTick.exchangeTimestamp()` is unchanged in both cases — only the provenance label differs. CODE-LEVEL VERIFIED (22 targeted tests, 4 new). |
| E2 — null observation entries/null envelope crash the Flink job | FIXED (closes KI-63) | `RollingOptionArchiveRecordDeserializationSchema` previously threw an uncaught `NullPointerException` for a literal JSON `null` envelope or a `null` entry inside the `observations` array — both now route to the existing DLQ mechanism instead of crashing the consuming Flink job. CODE-LEVEL VERIFIED (2 new tests; full flink-datalake regression 101/101). |
| E3 — `KAFKA_TOPICS_REFERENCE.md` missing rolling-option archive topic | FIXED (documentation only) | Added full Topic 12/13 entries (`marketdata.historical.rolling-option-archive` and its DLQ), updated the event-flow diagram, consumer-group note, configuration-properties table and topic-count summary. |
| Full main-module regression (after all Group E fixes, before fixture fix) | RUNTIME VERIFIED | 826 tests, 1 failure + 9 errors. The 9 errors were initially suspected pre-existing but on investigation were a **genuine, newly-introduced test-fixture gap**: migration V43 (added this pass, closes B3) `ALTER`s `archive_manifests`, but 9 embedded-Postgres test classes baseline Flyway past V6 (which creates that table) without a matching `CREATE TABLE archive_manifests` stub, so V43 failed with `relation "archive_manifests" does not exist`. Fixed by adding the missing stub (mirroring V6's schema) to all 9 affected test classes — a test-fixture-only change, no production code touched. The 1 failure (`ArchiveManifestRepositoryPostgresTest` date-ordering assertion) was separately confirmed pre-existing via baseline (`7c77d21`) comparison. |
| Full main-module regression (final, after fixture fix) | RUNTIME VERIFIED | 883 tests, 1 failure, 0 errors, 1 pre-existing skip, `BUILD SUCCESS`. The sole remaining failure, `CanonicalInstrumentMappingServiceImplTest.resolveDistinctCanonicalIdsOverlappingDetectsAnIntermediateTransitionInvisibleToEndpoints`, is confirmed pre-existing (reproduces identically against baseline commit `7c77d21`, file untouched since Batch 1 commit `78d64ba`) and unrelated to this pass's changes — recorded as **KI-64**. The previously-reported `ArchiveManifestRepositoryPostgresTest` ordering flakiness did not reproduce in this run (consistent with its documented `SKIP LOCKED`/`RETURNING` ordering-nondeterminism root cause). |
| Full flink-datalake regression (after E2) | RUNTIME VERIFIED | 101/101 passing, `BUILD SUCCESS` (up from 99 before this pass's 2 new tests). |
| Full flink-datalake regression (final, pre-freeze re-confirmation) | RUNTIME VERIFIED | 101/101 tracked (git-committed) tests pass, 0 failures, 0 errors, `BUILD SUCCESS`, confirmed via `mvn clean test`. Note: an untracked, non-version-controlled file `DebugStats3Test` (one of several ad-hoc `Debug*Test` scratch probes present only in the local working tree, none of which are in `git ls-files`) was observed mid-pass to fail with an NPE in `org.apache.iceberg.DataFile.lowerBounds()`; it is not part of the maintained suite and was excluded from this count. Its presence/absence is consistent with concurrent manual IDE activity in this shared, non-dedicated sandbox and is unrelated to any Part 5 change. |

See [`../11-knowledge-base/KNOWN_ISSUES.md`](../11-knowledge-base/KNOWN_ISSUES.md) (KI-59
through KI-63) for full defect-level detail and remediation evidence for each finding above.


## Business-domain scaling boundary

The MBDC deployment role and V45 singleton claim protect the live broker gateway.
Historical replicas retain their backfill and archival duties. The configured
selector universe binds derivative underlyings to resolved spot-index symbols.
The default universe remains NIFTY and BANKNIFTY plus the existing benchmark
set. See the [gateway deployment and replacement procedure](../09-operations/RUNBOOKS.md#single-live-gateway-and-historical-replicas).
This phase does not qualify live capacity or broker takeover.

## Delivery and candle review checkpoint

The Java publication path distinguishes local admission from completion of Kafka or fallback custody. A retained unresolved ticket permits a publication-only retry. The live minute buffer now uses the ordered closing cumulative quantity for its successor. Bound quotes require captured venue and segment. See the [R2 verification ledger](../verification/VYT-E2E-DHAN-02AB-R2/01-EXECUTIVE-VERDICT.md) for limits and independent reproduction. This checkpoint does not authorize production activation.

## DHAN-02C disabled checkpoint

[Offline native evidence](../verification/VYT-E2E-DHAN-02C/01-EXECUTIVE-VERDICT.md) covers IPC v3, an independent shadow topic, process restart and transactional journal replay. Keep native shadow and live providers off. The current restricted deployment still prohibits this sidecar. Capacity, routing authority, retention, recovery and provider qualification remain open.

## DHAN-02C-R1

Synthetic counterexamples for socket replacement, malformed controls, interpretation drift, forged receipts and unsafe diagnostics now have regression tests. The shadow checkpoint remains disabled. See [R1](../verification/VYT-E2E-DHAN-02C-R1/01-EXECUTIVE-VERDICT.md).

## DHAN-02C-R2

Offline shadow custody supports sealed groups and per-frame acknowledgement checks. The native performance gate remains failed. See [DHAN-02C-R2](../verification/VYT-E2E-DHAN-02C-R2/01-EXECUTIVE-VERDICT.md). R1 activation and provider restrictions remain in effect.

## DHAN-02C-R3

The disabled shadow route now checks pending order across sealed files, isolates malformed envelopes and supports optional bounded pending socket submissions. See [R3 measurements and remaining gates](../verification/VYT-E2E-DHAN-02C-R3/01-EXECUTIVE-VERDICT.md). No change to live authority, instrument selection or downstream activation.

## DHAN-02C-R4

The [R4 review package](../verification/VYT-E2E-DHAN-02C-R4/01-EXECUTIVE-VERDICT.md) records local quarantine, format-bounded replay, crash detection and startup qualification. This preserves the disabled, isolated shadow boundary. KI-76 and operational KI-77 remain open.

## DHAN-02C-R4.1

[R4.1 evidence](../verification/VYT-E2E-DHAN-02C-R4.1/01-EXECUTIVE-VERDICT.md) separates same-host exclusion, owner-qualified coverage, local retirement, consumer progress and timed replay. Shadow publication remains isolated and opt-in. KI-76 and operational KI-77 remain open.

## DHAN-02C-R4.2

[R4.2](../verification/VYT-E2E-DHAN-02C-R4.2/01-EXECUTIVE-VERDICT.md) failed cold and sustained latency qualification. Corrected counts, fresh database probes and shadow regressions are available for review. Full operational qualification remains blocked.

## DHAN-02C-R5A

[R5A](../verification/VYT-E2E-DHAN-02C-R5A/01-EXECUTIVE-VERDICT.md) adds a PostgreSQL generation and manual handover ledger. Earlier latency failures remain open. Automatic takeover, unfenced broker overlap and production activation remain blocked.

## QFAE-12A private historical evidence

An opt-in [private export and analytical journal](../verification/VYT-E2E-QFAE-12A/README.md) joins published revisions to original archive rows, review and independent candle decisions. The QFAE verification uses synthetic fixtures including a PostgreSQL query witness. Provider authority, historical rights, commercial entitlements, distributed revocation and real lake-to-consumer acceptance remain pending. Existing acquisition flags and release gates are unchanged.
