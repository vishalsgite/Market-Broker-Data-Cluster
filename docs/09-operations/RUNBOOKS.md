# Runbooks

## Candle coverage and recovery

1. Read the [qualified API](../06-api-contracts/REST_API_REFERENCE.md#qualified-candles) with the exact provider, canonical UUID, interval, start and knowledge cutoff. On a conflict, missing scope header or service failure, withhold analytics. Never fall back to a raw lookup.
2. In read-only diagnostics compare the evidence IDs in V60 with the overlapping V54 execution, original delivery IDs, tick provenance, historical binding, session and archive revision. A missing roster or clock is a reason to stop. A gap without exact identity must retain its wider scope.
3. Preserve source bytes, pending receipts, conflicts and corrections. Replay only authorized original deliveries through the normal idempotent custody path. Reconcile each expected input against an independent closed inventory before separate audit approval. An operator must never generate a certificate from surviving rows, reconnect state or OHLCV. There is no automatic approval or HTTP write endpoint.
4. Re-query after the new proof time and check all constituent minutes. Leave a disputed or superseded receipt untouched. Escalate for independent reconciliation if the same revision has conflicting proof, the mapping is uncertain or the independent roster is unavailable. Keep downstream trusted consumption disabled until compatible.

## VYT-E2E-02A.2d acquisition recovery

Use the [execution and custody procedure](../verification/VYT-E2E-02A.2d/21-OPERATIONAL-RECOVERY-RUNBOOK.md). Preserve gateway history, leases, unresolved coverage files, failure bounds, raw evidence and committed offsets together. Compare identities and original clocks before allowing dependent activity. A clean reconnect or successful repair of a current quote cannot certify an earlier candle or a missing depth transition. The previous archive owner fencing procedure remains in effect.

## VYT-E2E-02A.2c-R1 archive recovery

1. Pause archive dispatchers and wait for old sends to finish. Preserve the outbox, origin and conflict tables, old payloads, consumer offsets and Iceberg snapshots. Apply V59 and start only upgraded dispatchers. Never mix old unconditional completion with fenced writes.
2. Check status, generation, last attempt, attempt count, publication time and the logical event ID. A rejected renewal forbids sending. For a rejected completion, inspect the current row and broker evidence. Let current ownership or expiry govern recovery. Keep terminal failures for reconciliation.
3. Review impossible, unknown and regressive clocks without changing them. Preserve DLQ records and rejected originals. Resolve an ambiguity against authorized source evidence before publishing an explicit new revision. Do not invent availability from ingestion, replay or bucket end.
4. Compare physical records, logical revisions and snapshot query results separately. Preserve acquisition origin and record IDs across retries. Halt dependent use on conflicts or unexplained differences. If rollback is needed, pause dispatch and retain the additive schema until a compatible fenced build is available.

## VYT-E2E-02A.2c archive reconciliation

1. Preserve input bytes, exact caller window, provider, correction ID, job/chunk, versioned bindings, local spool and all file generations. Never edit the original row to hide a conflict. Work on an isolated copy. Restrict investigation to authorized operators.
2. Check source classification, applicable session, token, exchange segment, canonical UUID, effective date, expiry, lot/tick and activation knowledge. A mapping installed after the cutoff cannot repair that historical view. Escalate ambiguity or an external history gap separately from internal rejection.
3. Inspect aggregate counts locally. Retain restricted payloads in the evidence store. Do not export provider data to logs, metric tags or reports.

```sql
SELECT status, count(*), min(created_at), max(attempt_count)
FROM historical_archive_outbox GROUP BY status;
SELECT count(*) AS conflicts, min(detected_at) AS earliest FROM historical_archive_conflict;
SELECT count(*) AS origins_without_intent FROM historical_archive_origin o
LEFT JOIN historical_archive_outbox x USING (logical_event_id)
WHERE x.logical_event_id IS NULL;
SELECT status, count(*) FROM archive_manifests GROUP BY status;
```

4. Compare the exact version and decimal payload at each boundary. Follow job origins, correction status, Kafka partition/offset, destination snapshot, source sequence and query result. Expect possible repeated physical delivery after an uncertain status update. A correction with an unproved origin, an unmatched obligation or a rejected payload needs authorized reconciliation before release.
5. Use the existing dispatcher leases and bounded retries. Investigate exhausted rows, unreadable local files and partial stages in place. Restore a verified copy to isolated staging, compare byte count and digest, then validate all identities before any approved replay. Never infer a missing tick from a candle or delete a damaged member to clear pending work.
6. Compare cutoff views before and after recovery. Unknown evidence stays unavailable. See [verification and recovery instructions](../verification/VYT-E2E-02A.2c/23-REPRODUCTION-INSTRUCTIONS.md) and retain prior receipt uncertainty.

## R5A-R2.3 unavailable quote

1. Keep acquisition eligibility restricted. Compare gateway status, active and applied activation, queue uncertainty and bounded quote outcomes. Check pending rows with `SELECT reason,count(*) FROM kite_quote_recovery WHERE repaired_at IS NULL GROUP BY reason`.
2. For an affected identity match the original delivery, raw evidence, source and owner, capture master, mapping, session and clocks. Reconcile the Kafka, SQL and spool records separately. Do not rewrite the receipt or use today's mapping for historical repair.
3. Restore dependencies under one qualified owner. Check V55 receipt, both Redis aliases and V56 floor. Wait for an independently qualified FULL for that class and a committed repair. Do not flush aliases or clear a barrier manually. A replacement contract does not resolve the previous contract.
4. On an unrecorded failure, unsupported generation or unknown commit, isolate the affected scope and retain custody evidence for independent reconciliation. A fresh quote does not prove historical completeness.
5. For rollback stop writers, retain V57 and its evidence and disable quote eligibility. Older binaries do not enforce these markers. Requalify before resuming.

## R5A-R2.2 pending activation

Use a coordinated writer stop for V56 and deploy the matching Java and Rust binaries. Review the [upgrade procedure](../verification/VYT-E2E-DHAN-02C-R5A-R2.2/15-DATABASE-MIGRATION-VERIFICATION.md). No live path is approved by this test.

Inspect the latest decisions in a read-only administrative session.

```sql
SELECT activation, version_id, requested_at, mapped_at, applied_at, retired_at,
       entries, failures, last_failure
FROM kite_master_activation ORDER BY activation DESC LIMIT 10;
```

A missing `applied_at` means the current decision is pending. Preserve the source rows, any prior receipts, custody and failure evidence. Check the active master, duplicate authority, failed registration, snapshot count, canonical conflicts, contract terms and reference assignments. Allow bounded retry. When attempts are exhausted, correct the proven dependency under operator control and perform a validated restart or explicit authorized refresh. A rollback is a new activation. Old notifications and token aliases cannot authorize recovery.

If the database is unavailable, treat identity as unknown. If the native version or acknowledgement fails, keep shadow forwarding ineligible and inspect the configured roster before retry. Never backdate availability, mark a run complete manually, drop a historical mapping or use a current token to repair an unqualified vintage.

## R5A-R2.1 uncertain prior fields

Inspect publicationState for the affected token and the four quote health counters. After a failed history update keep views unavailable until an eligible independent baseline commits. Investigate pool and Redis failures, gateway generation, V55 selection and both aliases. Retain the source tick log. Neither a cached price nor a cold application process proves historical completeness. [Failure matrix](../verification/VYT-E2E-DHAN-02C-R5A-R2.1/09-FAILURE-AND-RECOVERY.csv).

## R5A-R2 admission and quote incidents

On refusal or transport loss, retain the spool, coverage.open, lease witness, coverage.refusals, execution ledger and original offsets. Follow [gap disposition](../verification/VYT-E2E-DHAN-02C-R5A-R2/06-COVERAGE-GAP-RECOVERY.md). A quiet writer does not reconcile history. Stop acquisition on failed detail persistence and check storage availability under the existing fence. Do not delete markers to restore health.

For quote ineligibility confirm the gateway generation, database writer availability, V55 deployment, alias agreement and expiry. Keep dependent reads unavailable through uncertainty. Do not clear Redis, seed an old quote by hand, enable an old binary alongside the current one or assume broker sockets have closed. Resume using a legitimate current update under the [managed read protocol](../verification/VYT-E2E-DHAN-02C-R5A-R2/07-CACHE-AUTHORITY-REMEDIATION.md).

## F.4R power-loss evidence hold

Leave application and archive writers stopped when a recovered position is ahead of the topic end. Verify the mounted Kafka and KRaft path, cluster and topic IDs, read-committed stable ends, SQL identities, spool/checkpoint state and Iceberg checkpoint independently. SQL copies cannot restore the original Kafka availability coordinates. Preserve the affected epoch and obtain owner approval for any replay, offset repair, migration or new authentication. The observed broker tail, reconnect failure, and archive tail are documented in the [F.4/F.4R qualification](../01-overview/NIFTY_F4_F4R_QUALIFICATION.md#unexpected-power-shutdown).

Operational procedures for common scenarios. Each assumes `docker-compose.yml`
as the deployment topology — see [`DEPLOYMENT_TOPOLOGY.md`](DEPLOYMENT_TOPOLOGY.md).

## Starting the stack (non-destructive)

```powershell
# Build the data-lake job jar first (required by flink-datalake-job-submit)
mvn -f flink-datalake/pom.xml package -DskipTests

docker compose up -d postgres redis kafka
docker compose up -d garage
docker compose up -d flink-checkpoint-dir-init flink-jobmanager flink-taskmanager
docker compose up -d flink-datalake-job-submit
docker compose up -d app
```

Always start infrastructure dependencies before `app`/Flink job submission;
`depends_on` conditions enforce health but starting in order avoids
unnecessary restart loops.

## Verifying runtime connectivity

```powershell
docker compose ps                                   # all services healthy?
docker compose logs -f app --tail 100                # app startup errors
curl http://localhost:8081/overview                  # Flink JobManager UI/REST reachable
curl http://localhost:8080/actuator/health            # app health
```

## Database unavailable (fallback spool)

The application spools ticks to
`MARKETDATA_PERSISTENCE_FALLBACK_SPOOL_DIR` /
`MARKETDATA_PERSISTENCE_EMERGENCY_SPOOL_DIR` on disk when TimescaleDB is
unreachable. On recovery:
1. Confirm `postgres` is healthy (`docker compose ps`).
2. Check application logs for spool-replay activity.
3. If replay does not occur automatically, inspect the recovery/checkpoint
   package (`src/main/java/com/marketdata/recovery/**`) for the replay entry
   point before manually intervening.

## Recover committed live tick identities

Kafka acknowledgement and asynchronous SQL commit have separate failure boundaries. A hard gateway stop can leave a broker-visible tick in neither SQL nor a fallback spool. Use the topic-pinned recovery consumer to reconcile newly marked accepted live ticks. It reads committed data, checks the gateway owner inside the SQL transaction, inserts through the existing tick and candle-rebuild transaction, then lets Kafka commit the batch offset. An ambiguous offset commit can replay the same SQL identity.

Set `marketdata.persistence.committed-tick-recovery.enabled=true` and supply `marketdata.persistence.committed-tick-recovery.topic-id=<normalized-topic-uuid>` on the fenced gateway. Check the approved exact source and stable positions before boot. The derived group starts at zero for a new partition and refuses an unavailable retained position. Preserve its offsets during takeover. An advanced retained start requires a separately reconciled bootstrap decision. Check the consumer's committed positions, identify gaps by the deterministic tick ID, and check the candle rebuild queue after drainage. Historical replay and unmarked legacy records are outside automatic recovery. For an approved legacy repair, require exact retained source coordinates, original tick identities and independent provenance.

The F.3A isolated legacy repair reconciled all 32 missing identities on a copy, reaching all 8,275 distinct IDs after replay. Repeated insertion kept the same identity set. The original fixture was preserved. Use the role and owner fencing procedure below before replacing a stopped gateway.

## Fresh NIFTY qualification deployment

Keep the preceding run and evidence in their existing namespace. Initialize the next qualification in a separate labelled Compose project with its own durable broker, PostgreSQL, Redis, Garage, Flink checkpoints and gateway spools. The Garage image is shell-less. Its readiness probe invokes /garage status directly. Initialize new named application log and spool mounts for the configured non-root application UID before starting the app.

On the first deployment, wait for the instrument master and all selected canonical mappings. Verify the BSS callback registration, the BSS session state, the committed source pin and the single restricted gateway. The owner authenticates manually after both services pass pre-feed. [BSS migration and manual login](https://github.com/vishalsgite/broker-session-service/blob/main/docs/OPERATIONS.md)

## Kafka data directory verification

Before any release rehearsal, run the broker's `/opt/kafka/bin/kafka-log-dirs.sh --bootstrap-server kafka:29092 --describe` and compare each reported directory with `docker inspect` mount destinations. The 15 December 2026 isolated broker wrote approximately 5.49 GB of partition logs under `/tmp/kafka-logs`. Its `/var/lib/kafka/data` mount was effectively empty. Recreating that container could lose topic identities, transactions and offsets.

Keep the incumbent broker and its local data intact. For a fresh isolated namespace use `docker compose -p <fresh-project> -f docker-compose.yml -f docker-compose.kafka-durable.yml up -d --no-deps kafka`. The overlay sets Kafka partition and KRaft metadata paths to the mounted volume. Use the same overlay on subsequent starts of that namespace.

For a populated broker, capture broker and topic identities, read-committed end positions, group offsets, and the epoch before a separately authorized maintenance window. Stop writers and confirm their fencing, then stop Kafka and copy the entire effective log directory, including metadata and internal offsets and transaction partitions. Verify a file checksum inventory and restore into a fresh volume. Start the restored broker in isolation with the same cluster/node configuration. Compare identities, committed visibility, offsets, transactional state and sampled changelog restoration before a cutover. Keep the original stopped container and its data for rollback. For rollback, stop the restored instance, ensure its writers are fenced, and restart only the original. Do not start both brokers on the same client endpoints. The disposable 3L-F rehearsal validated the mounted directory, cluster and topic IDs, consumer offsets, committed/aborted visibility and a compacted state topic through recreation and a checksummed restore. The retained 3L deployment was not moved.

F.3 rechecked the incumbent using read-only broker metadata and its mount inventory. The effective directory was still `/tmp/kafka-logs`. Kafka reported 1,270,633,728 partition-log bytes across 224 partitions, compared with approximately 5.49 GB at the original observation. The configured mount measured 4 KiB at the recheck. The F.3 isolated durable overlay preserved the cluster ID, sampled topic IDs, committed group offset, transaction visibility, changelog record and the digest of 32,774 committed candle observations through a process restart, container recreation, fresh-volume restore and rollback. The backup file inventory matched all 557 files before starting the restored broker. A separate stopped disposable writable-layer broker was copied to a volume and restarted. All 27 files matched the checksum inventory, and read-committed reconciliation matched the original cluster, both topic identities, and the exact keys and payloads of the 32 base candles and 436 corrections from the F.1 wire replay.

For the incumbent, require recorded owner authorization for the maintenance window, writer fencing, stopping the original broker, and cutover to the verified restored instance. Capture the exact effective directory and mount inventory before the stop. Export that entire directory from the stopped container with permissions preserved into a private backup and verify its file manifest. Restore only into a fresh volume. Use the incumbent cluster and node configuration, explicit durable log paths and separate endpoints to run the checks above. Reconcile the original source and internal offsets, and have QFAE confirm restored epoch and current eligibility before releasing writers. Preserve the original stopped container and local layer for the rollback. Reversing a cutover after new writes also requires preserving and reconciling those writes before restarting the original broker. An isolated restore does not authorize a live cutover.

### Fresh F.3B project broker

The approved offline F.3B setup created a fresh Kafka cluster in the stopped NIFTY testing project. The original storage was disposable. Use the base Compose file, the project loopback endpoint overlay, and the durable Kafka overlay when managing the fresh broker. Keep its cluster ID and named volume fixed across ordinary recreation. A different source epoch requires fresh topic pins and a reconciled initial consumer boundary. Keep the actual gateway and analytical applications stopped until the coordinated manifest and manual live-session authorization are in place.

The verified F.3B broker used /var/lib/kafka/data for the partition logs and KRaft metadata, mounted from nifty-3l-20261215_kafka-data. The loopback endpoint remains port 59092. The new cluster's synthetic transactional check preserved the topic IDs, group offset, compacted state and committed payload digest across container recreation. The aborted transaction remained invisible. The project's PostgreSQL and Redis containers also passed their existing health checks. The normalized tick topic uses the configured 16 partitions, 48-hour retention and Snappy compression. No provider session was started.

### Archive restore after an additive Iceberg schema change

Review the registered Flink checkpoint ID, verified Iceberg snapshot, committed source positions and JDBC catalogue before restart. The candle archive writer uses the table's current schema on submission and maps known fields into that order. Additional optional fields receive explicit nulls. Missing, renamed or incompatible existing fields and newly required fields fail during submission. Preserve the existing job topology, source offsets and catalogue when resuming a checkpoint.

The original F.3A.1 archive checkpoint 42 survived engine recovery. The previous writer restored it, then failed checkpointing the next committed record with a Parquet empty-page error because the archive row omitted an optional field added in Iceberg. The adjusted writer restored the same checkpoint and reconciled all three expected committed revisions across Kafka, the PostgreSQL control and Garage-backed Iceberg. A second restore from checkpoint 44 completed at checkpoint 45 and kept the same Iceberg snapshot. The aborted record remained absent and the old and new rows remained queryable.

## Kafka unavailable (publication fallback)

Ticks/candles/events spool to
`MARKETDATA_PUBLISHING_FALLBACK_SPOOL_DIR` when Kafka is unreachable. Same
recovery approach: confirm Kafka health, then confirm spool replay in logs.

## Flink job stuck / not progressing

1. Check JobManager UI (`http://localhost:8081`) for job state.
2. Check TaskManager logs for exceptions.
3. For the bounded `DatasetDerivationJob`, check the Spring-side
   `DerivationOrchestrationService`/`DerivationJobStatusPoller` logs for
   submission/poll/timeout behavior — note KI-31: there is currently **no**
   stuck-RUNNING reclaim scheduler for `TIMEFRAME_DERIVATION` jobs (unlike
   export jobs), so a genuinely stuck job may require manual intervention
   (cancel via Flink REST/UI, then re-trigger).

## Garage (object storage) unavailable

Iceberg writes/reads will fail. Confirm `garage` container health and that
`infra/garage/garage.toml` bucket/region configuration matches
`DATALAKE_S3_BUCKET`/`AWS_REGION`. See `DEPLOYMENT_TOPOLOGY.md` for the
checksum-compatibility environment variables that must be set correctly.

## Correction / stale-partition backlog growing

1. Check `StalePartitionReprocessingScheduler` logs/metrics for processing
   rate vs. incoming correction-event rate.
2. Confirm the Kafka correction-event consumer group is not lagging
   (`KAFKA_CONSUMER_LAG` — see [`MONITORING.md`](MONITORING.md)).
3. Do not manually mark partitions "reconciled" without verifying the
   generation-guard logic — doing so risks incorrectly suppressing a newer,
   genuinely outstanding correction (see Critical Invariant 9 in
   [`../13-ai-enablement/CRITICAL_INVARIANTS.md`](../13-ai-enablement/CRITICAL_INVARIANTS.md)).

## Rolling back a bad deployment

1. `docker compose stop app`
2. Redeploy the previous known-good image/build.
3. Do **not** roll back a database migration as part of this — migrations
   are additive-only (see [`../05-data-platform/MIGRATION_HISTORY.md`](../05-data-platform/MIGRATION_HISTORY.md));
   rolling back application code does not require rolling back schema.

## Destructive Iceberg maintenance (compaction / expire-snapshots)

These are **disabled by default** and must only be enabled explicitly, and
only ever tested first against isolated disposable test tables — never
production tables. See [`../02-architecture/flink-iceberg/`](../02-architecture/flink-iceberg/)
for the maintenance job details before enabling.

## Single live gateway and historical replicas

Kite login, rotation and logout go through BSS. Use the protected S1 session status to check credential usability independently of WebSocket connectivity and database readiness. Gateway replacement still requires the exact S1 database fence. If a process also left a BSS socket allocation held, clear that claim through BSS after confirming the old process and transports are fenced. [BSS socket recovery](https://github.com/vishalsgite/broker-session-service/blob/main/docs/OPERATIONS.md#socket-recovery)

After a terminal network error or close timeout the gateway stops using the affected transport and can open a replacement within its BSS allocation. If every granted slot is still charged, connectivity reports `SUSPENDED` pending peer confirmation or operator fencing. A late peer close lets the watchdog retry. Keep the old claim if closure is uncertain and the old process can still reach the broker. Check the current generation, fresh authorized subscriptions and the source coverage gap after recovery. [BSS consumer settings](CONFIGURATION_REFERENCE.md#broker-session-client)

### Diagnose custody stalls and market gaps

BSS grants a provider session and a socket allocation. MBDC separately fences the database writer, manages each transport and checks product rights. Check the same owner, grant, generation and attempt across all three boundaries. Preserve the original SQL, Kafka, spool, clock and receipt identities before intervention.

* When Dhan reports `TRANSPORT_CLOSURE_PENDING`, inspect `transportWaits` and `specialistClosurePending`. `AWAITING_GATEWAY` and `AWAITING_SESSION` resume through roster reconciliation when authority returns. `PEER_CLOSURE_REQUIRED` needs a real peer reply. `RESERVATION_UNAVAILABLE` requires checking current authority, slot charges and competing owners. Keep an uncertain charge held. A timeout, local send, transport error, client death or SQL fence cannot independently release it.
* A failed local receipt can trigger orderly retirement. Track `pendingReceipts` through replay against the original roster even while waiting for closure. After a process crash, retain the same spool, SQL roster and evidence. Confirm the former owner is stopped and externally fenced before starting a successor. Compare `dhan_acquisition.delivery`, `topic`, `acknowledged_at` and the independently consumed payload. Deduplicate by delivery. Empty local inventory alone does not prove publication or financial eligibility.
* For an [entitlement denial](CONFIGURATION_REFERENCE.md#dhan-entitlement-denial), stop affected acquisition. Neither session replacement nor connectivity restores the grant. Distinguish a provider rate response from a rights or credential failure. Historical 429 with valid `Retry-After` holds further admissions for that limiter, shared by the fixed and rolling clients in one process. Account separately for requests already in flight and other processes.
* A confirmed Dhan transport interruption sets the execution warning and scopes its additional V60 gap evidence to Dhan. Shared uncertainty, including database failures, can still block all affected providers. Verify independent Kite freshness, receipt authority and cut coverage. An active socket or a later valid offer does not repair a missing interval.
* On Kite pressure, retain the [lane diagnostics](CONFIGURATION_REFERENCE.md#kite-ordering-and-refusal-diagnostics) before they roll over. Match origin delivery keys to the actual SQL and Kafka ledgers. Separate blocked admission and routing exceptions from delayed projection. `UNAVAILABLE` means the packet had no delivery identifier. Do not infer a unique identity from token and count. Check the [trace counter](../05-data-platform/REDIS_USAGE.md) independently of quote projection. Withhold stale cache output. Preserve queue uncertainty on drain timeout and confirm shutdown before any remapping.

[Offline component and integration evidence](../verification/VYT-E2E-FINAL-FIX-01/transport.md) includes the SQL hold, issuer rotation, separate denial controls, restart boundaries and Redis outage.

### Retire an isolated Kite gateway

Confirm the exact isolated project and preserve its acceptance evidence. Compare the committed Kafka and SQL identity sets at a bounded ingress cutoff before stopping the gateway. Keep BSS, Kafka and TimescaleDB available during shutdown and the final reconciliation.

```powershell
docker container stop --signal SIGTERM --timeout=-1 <verified-gateway-container>
```

The stop waits for the application without a forced-kill timeout. Confirm the gateway exited and the SQL writer drained. Reconcile the final committed identities. Use BSS `GET /owner/v1/kite/socket-owners` to confirm the exact consumer claim is clear and `GET /owner/v1/kite/status` to read the retained generation. Keep an uncertain BSS claim fenced. The separate S1 database gateway claim remains until the fenced replacement procedure. Preserve all retained volumes and evidence. [Docker stop reference](https://docs.docker.com/reference/cli/docker/container/stop/) · [BSS-01C shutdown evidence](../08-testing/BSS_RELEASE_CLOSURE.md#isolated-gateway-retirement)

### NIFTY-first restricted gateway

Use the [cross-service controlled NIFTY checklist](https://github.com/vishalsgite/Quantitative-Financial-Analytics-Engine/blob/main/docs/09-operations/CONFIGURATION_REFERENCE.md#controlled-nifty-market-data-test) as the single session checklist. This runbook owns the MBDC-specific gateway, manual login and replacement steps.

Before starting the controlled gateway, apply the [single-underlying policy checklist](CONFIGURATION_REFERENCE.md#single-underlying-deployment) to effective configuration and the shared manifest. For a controlled test use the existing gateway artifact with the `nifty-first` Spring profile. Merge `docker-compose.nifty-first.yml` with the existing Compose file and set `MBDC_LIVE_SCOPE_MANIFEST_PATH` to the exact read-only file mounted by QFAE. Select NIFTY 50, NIFTY futures, NIFTY CE/PE and India VIX through the profile's existing adaptive policy. The planned cap is 48 instruments across two option expiries. The gateway requests FULL for the bounded pinned cohort. An ATM move does not replace membership. The gateway rejects a profile/manifest mismatch and independently configured live feeds before claiming ownership. Historical workers use their existing profile and role.

The adaptive selector computes maturity and strike candidates before matching their exact expiry, symbol, effective reference evidence and current canonical provider mapping against the pin. Unpinned targets are withheld. On reconnect, revalidate saved ACTIVE, PENDING_ADD and DISPATCHED rows against the current authorized contract identities and apply the current modes. An older omitted row cannot be retained by anti-churn. Manual requests must match an authoritative current target and use the same reconciliation path. The authenticated `GET /api/v1/subscriptions/live-scope` exposes the active gateway flag, restriction flag and SHA-256 of the pinned file.

Use manual authentication if needed for the controlled data-only test. Check readiness, the manifest hash and the actual provider subscription set, including India VIX. Run the existing reconciliation if the initial ledger is empty and run it again after a fresh spot quote provides eligible strike context. Changes inside the pinned envelope use normal reconciliation. Once the exact mapped expiry passes, the expired contracts leave selection. An expiry or strike outside the envelope is withheld until a new matching manifest is deployed. For a new manifest, coordinate QFAE's new epoch with the fenced gateway replacement below. Live takeover, actual offer-window coverage and end-to-end recovery remain separately qualified.


Use the same MBDC artifact with `MBDC_LIVE_ROLE=GATEWAY` on one live collector and
`MBDC_LIVE_ROLE=HISTORICAL` on separate historical workers. The default is
`GATEWAY`. Every deployment for the feed must point to the same authoritative
PostgreSQL database and schema. Keep Dhan and Angel One live feeds and the Rust
sidecar disabled in historical replicas. Historical API and archival processing
can run independently. The legacy recovery operations that republish to the
live Kafka topics remain gateway operations, including manual spool drain and
historical stream replay. Keep local spool volumes private to the gateway and
transfer or reconcile them explicitly during a move.

V45 creates an empty durable ownership table. The first upgraded gateway
claims it before its live connection manager begins. A second gateway fails
startup before authenticating, subscribing or consuming frames. The claim
persists after a graceful stop, failed startup or crash. Neither a stale
heartbeat nor a lost database connection authorizes a replacement.

For rolling back or replacing a gateway:

1. Stop the incumbent and disable its supervisor restart. Use the infrastructure
   to prove the old process and any sidecar exited. If termination cannot be
   established, fence the old host from the broker and publishing resources before
   continuing. An application readiness check or SQL row age is insufficient.
2. Confirm the broker session, Kafka/DB publication and spool boundary. Reconcile
   any unacknowledged sends or retained spool entries. Record any unknown market
   coverage gap with the existing recovery procedure.
3. Read owner_id, generation and claimed_at from live_gateway_ownership.
   Verify the BSS condition in step 4 before recording clearance. Use the
   [operator statement](../../src/main/resources/db/operator/fence-gateway.sql)
   under controlled privileges with the exact owner, generation and a unique
   external fencing receipt. Commit only on one affected row. Stop on any
   mismatch. A direct delete leaves the execution unresolved and blocks startup.

4. Verify the old process's BSS socket claim was released. If it remains after
   external fencing and proven socket closure, compare the exact BSS instance UUID
   and release it through the owner fence endpoint. This claim is separate from
   the S1 database gateway UUID. [BSS socket recovery](https://github.com/vishalsgite/broker-session-service/blob/main/docs/OPERATIONS.md#socket-recovery)
5. Start exactly one replacement gateway. Verify its new gateway UUID, configured
   BSS scope, and manifest before accepting socket and subscription continuity.
   Use the S1 service API bearer for `GET /api/v1/broker-session/kite/status`
   and `GET /api/v1/connectivity/status`. Historical workers can stay active
   through the gateway move using the separate zero-slot BSS consumer identity.
6. Direct owner operations to BSS. With the BSS owner bearer, use
   `GET /owner/v1/kite/status` to check session state and
   `POST /owner/v1/kite/login` to start manual login if required. Open the returned
   URL privately in a browser. Kite returns to the registered BSS
   `GET /callback/v1/kite`. Reserve `POST /owner/v1/kite/revoke` for an
   intentional owner action on the shared generation. A gateway replacement
   can reuse the existing usable generation. [BSS manual login](https://github.com/vishalsgite/broker-session-service/blob/main/docs/OPERATIONS.md#manual-login)

Before the first V45 gateway rollout, stop and externally fence any predecessor
build that lacks this guard. The same requirement applies when reverting to such
a build, since it ignores the ownership table. Keep the additive table on
rollback. This procedure trades automatic takeover for producer exclusion.

## Offline native shadow incident

On refusal, failed consumer health or quarantine, fence admissions and preserve pending files, Kafka coordinates and the original mapping. Use [the recovery procedure](../verification/VYT-E2E-DHAN-02C/11-SPOOL-AND-RECOVERY.md). Never replay shadow files into live sinks or skip a conflicting offset.

## DHAN-02C-R4.2

Check local ownership and coverage, mapping, writer and retirement progress, consumer assignment, read probe, last SQL result and offset lag separately. A failed or unknown database probe calls for schema and datasource checks before trusting a recovered path. Read access alone establishes neither write availability nor market freshness. See the [readiness contract](../verification/VYT-E2E-DHAN-02C-R4.2/17-HEALTH-AND-READINESS-CONTRACT.md).

## DHAN-02C-R5A

Follow the [R5A runbook](../verification/VYT-E2E-DHAN-02C-R5A/22-OPERATOR-RUNBOOK.md). A stop or missed observation never authorizes promotion. Keep local spool witnesses and unresolved predecessor ledger rows. Block on a missing active row paired with an open execution or on uncertain external closure.

### Investigating tick and chart field conflicts

1. Keep the consumer stopped at the first conflicting batch. Preserve the partition, offset, topic identity, delivery coordinates and the original bytes in protected storage. Compare the retained V50 delivery, V49 JSONB and mapping vintage. Check exchange and trade seconds separately. Do not repair by editing the original row or advancing the group.
2. Coordinate reader upgrades before writing sub-microsecond trade clocks. Older readers see only the SQL approximation or reject the extra JSON property. Where present, use exactLastTrade alongside receipt and effectiveExchange. Replaying legacy rounded values cannot restore original precision.
3. For a deferred candle compare the preceding volume under the same provider, capture generation, binding and IST date. Inspect late deliveries and V60 exceptions. A lower counter requires independent resolution. Do not invent a session reset or certify a candle from a cumulative difference.
4. Retain failed chart requests and response evidence with access controls. Verify authorized segment, epoch, interval, requested OI, array widths, decimal precision and duplicate names before controlled retry. Keep excess precision out of a narrower destination. A later successful request provides no proof of the earlier response.
