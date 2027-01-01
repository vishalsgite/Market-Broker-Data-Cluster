# Configuration Reference

## Optional retention

Keep `marketdata.archive.enable-chunk-drop=false` unless retention has independent
operator approval and the archived objects are protected. During the end-of-day
operation the repository must recheck the same set of dates, exact archive proofs,
row counts and serialized content under a database transaction. The target is
the verified midnight in Asia/Kolkata. A busy writer, missing proof or mismatched
content prevents retirement. The transaction timeout
`marketdata.archive.retention-timeout-seconds` defaults to 30 seconds.
Use a maintenance window. Failed verification needs review and a later safe attempt.
The offline recorder exercised the request boundary only.

## Reference acquisition and incident identity

The Kite network master is opt-in even on an empty database. Set
`marketdata.provider.kite.master-authorized-until` (environment variable
`KITE_MASTER_AUTHORIZED_UNTIL`) to the exclusive ISO instant of an independently
approved reference grant. A blank setting, an expired grant or a different
live selection forbids download. A malformed instant prevents startup.
The active local version remains readable. A request to sync without a grant
returns forbidden and creates no version. Operators must review the source,
license, exact validity and selection before each activation. A BSS generation
or a subscription manifest cannot grant reference access. Leave the setting
empty for an inactive instance. The feed and historical roles have their own
checks. Keep all provider destinations on loopback during rehearsals.

The notice producer writes one ASCII `mbdc.publisher.v1` Kafka header.
`marketdata.notice.publisher` defaults to `MBDC` and permits 1?96 letters,
digits, underscores, dots and hyphens. Restrict the dedicated topic to the
approved writer principal independently. The header is an assertion and
cannot authenticate its sender. Verify it before enabling the matching
strict receiver. Retain older records with their original provenance.
See [the upgrade sequence](../verification/VYT-E2E-FINAL-FIX-01/README.md).

## Hybrid reference selection

[Hybrid configuration](../verification/VYT-E2E-07/04-CONFIGURATION-AND-REMAINING-GAPS.md) describes the optional `hybrid-reference` profile, separate Dhan v2 topic and versioned authority rules. The profile restricts configured groups to NIFTY and India VIX. Hybrid and Dhan switches default off. The restricted QFAE manifest grants Kite only. Dual ingress also requires a separately pinned companion for that IST session. See [Phase 8 operational controls](../verification/VYT-E2E-08/04-NATIVE-AND-OPERATIONAL-READINESS.md) for the approval fields, recovery and rollback. Keep `MBDC_HYBRID_APPROVAL_FILE` and `MBDC_HYBRID_APPROVAL_SHA256` unset outside approved restricted hybrid deployments.

## Dhan acquisition

Set `DHAN_RECEIPT_DIRECTORY` to a private persistent volume retained through owner replacement. The JVM locks the `jvm-receipts` subdirectory of that path (default `data/dhan`). `DHAN_RECEIPT_BYTES` limits unretired evidence in bytes (default 268435456). An unwriteable path or damaged record blocks admission. Restore the original volume before failover. Preserve damaged evidence separately for review. The `dhanPublication` health component reports SQL availability and pending outbox work. Zero pending publications never certifies coverage.

V65 requires a fresh coordinate check for previous historical ledger completeness claims. `marketdata.historical.coverage.completeness-threshold-ratio` flags severity only. Use the existing scoped reconciliation jobs to recheck affected dates.

For the gateway, `DHAN_MASTER_RETRY_INITIAL` (PT5S), `DHAN_MASTER_RETRY_MAXIMUM` (PT2M), `DHAN_MASTER_RETRY_BURST` (5) and `DHAN_MASTER_RETRY_COOLDOWN` (PT10M) bound retries. `DHAN_MASTER_INSTALL_TIMEOUT_SECONDS` defaults to 60 for the database transaction. `DHAN_HISTORICAL_MASTER_CRON` defaults to disabled (`-`). Set an IST cron only for an authorized historical Dhan role that needs its own dated scrip capture. See [historical approvals and recovery](../verification/VYT-E2E-06/04-REMAINING-GAPS-AND-HANDOFF.md).

`MBDC_LIVE_SELECTION` defaults to KITE. Dhan uses a dedicated roster and typed topic. Keep all live switches off outside an authorized test. See the [configuration and safeguards](../verification/VYT-E2E-DHAN-03/03-CONFIGURATION-AND-ACTIVATION.md).

## VYT-E2E-02A.2d custody and coverage

No new deployment switch or migration. Preserve the gateway authority history, live scope restrictions and configuration-selected native mode. A deferred submission may wait in memory until the forced group is closed and renamed. Keep the default synchronous handoff where a volatile queue is unsuitable. Never count queue admission as a storage confirmation.

The existing live authority check samples a sticky execution gap into V54. The gateway health details include marketCoverage and unrecordedQuoteFailures. UNRESOLVED requires assessment. UNKNOWN does not certify completeness. A successor may withhold quotes on LTP-only subscriptions until a qualified independent baseline becomes available. Do not reduce TTL or clear clock rows to bypass this requirement.

## VYT-E2E-02A.2c-R1 archive ownership

V59 adds a per-row claim generation. The historical archive dispatcher uses the existing two-minute database lease, checks it before each send and conditions completion on its unexpired generation. Keep the configured publish acknowledgement deadline within the lease. A timeout or lease expiry can require redelivery. The broker does not enforce the SQL fence. Coordinate the cutover using [the recovery runbook](RUNBOOKS.md).

## VYT-E2E-02A.2c historical archive

Install V58 after V57. Retain V38, the master/contract history, the correction outbox and all manifests. Use the existing `marketdata.historical.archive.outbox` settings. The defaults are 10 maximum attempts, batches of 200, a 15000 ms sweep interval and 10 seconds for `publish-ack-timeout-seconds`. The latter also bounds acknowledgement waits on historical stream and legacy archive spool replay. An elapsed timeout leaves publication uncertain.

Fixed-contract history requires one qualified historical interval. V62 requires explicit dated chart approvals backed by archived masters. V10 alone supplies no current authorization. The configured trading calendar determines reprocessing eligibility. New Iceberg metadata fields are optional and need table schema evolution permission. No provider, product, authentication or BANKNIFTY setting is enabled by this change. Keep live acquisition and automatic failover disabled.

## R5A-R2.3 derived quote authority

Apply additive V57 during a coordinated stop. The existing queue capacity and Redis TTL still bound admission and cache life. Neither sets a recovery deadline. Repair uses canonical instrument class, delivery evidence and the pinned activation. No new provider toggle. The gateway diagnostic snapshot includes fixed quote outcome counters. A missing mapping or outstanding obligation is a reason to investigate even with zero queue depth.

## R5A-R2.2 mapping recovery

| Setting | Default | Behavior |
|---|---|---|
| `marketdata.mapping.reconcile-ms` | 30000 | Positive fixed delay in milliseconds between checks of the local resolver, pending Kite activation and Rust mirror. |
| `marketdata.mapping.max-attempts` | 3 | Positive failure ceiling for scheduled Kite installation retries. A new explicit event may retry an existing decision. |

Keep the broker, gateway and native enablement switches unchanged. The local resolver can be populated before canonical readiness. A native pin must match the committed master, mapping version and canonical identities. Use the [operating procedure](RUNBOOKS.md#r5a-r22-pending-activation).

## R5A-R2.1 quote dispatch

`marketdata.quote.max-outstanding` is a positive count, default 4096. This is the per-owner budget across active and queued cache work. The same limit separately bounds blocked token records. A key receives a single FIFO drain. A full budget can withhold a derived quote while tick custody proceeds independently. Monitor quotePending, quoteUncertain, quoteFailures and quoteStopped on gateway health. [Ordering and recovery](../verification/VYT-E2E-DHAN-02C-R5A-R2.1/05-ORDERING-ARCHITECTURE.md).

## R5A-R2 custody

The existing disabled native shadow profile accepts optional `marketdata.native-shadow.flush.admission-wait-millis` as a positive integer. Omitting it uses the configured `ack-millis` budget. It covers fair admission turn and capacity waiting on a grouped writer. It does not replace disk, IPC or shutdown timeouts. Producer permits are bounded by the existing queue setting. The deferred Dhan listener withholds new demand at saturation. No deployment sizing defaults changed.

Monitor `native.shadow.writer.waiting` (producer permits in use), `native.shadow.writer.waits` (cumulative queue waits), `native.shadow.coverage.detail.failed` and `native.shadow.coverage.uncertain`. Reserve space for [bounded refusal records](../verification/VYT-E2E-DHAN-02C-R5A-R2/06-COVERAGE-GAP-RECOVERY.md) as well as pending data. Quote eligibility requires the additive V55 migration on a coherent PostgreSQL primary and the existing Redis TTL. Redis payloads alone are ineligible. Coordinate upgrades with all writers stopped.

## Optional R5A-R1 diagnostics

The JFR event `mbdc.Path` is disabled by default. Select it explicitly in a size-limited recording. Its default duration threshold is 20 ms with stack traces off. JFR settings can override the threshold. The stage comes from a fixed enumeration. The coordinate is local to the operation. Never use it as a metric label, market timestamp, durable admission or completion signal. Nested intervals overlap. Queue time on collection describes the leading observation.

The sidecar environment variable `MBDC_TIMING_GROUPS` is optional. Leave it absent to disable timing. When supplied, a positive integer from 1 through 65535 bounds the process-wide diagnostic budget across control connections. Invalid input exits with status 2. Group timing goes to standard error and includes local coordinates and durations. Diagnostic output can block on a slow sink. Keep high-detail tracing, zero thresholds and the JDBC interception fixture confined to isolated tests. See [measurement boundaries](../verification/VYT-E2E-DHAN-02C-R5A-R1/04-CRITICAL-PATH-ANALYSIS.md). No option here changes acquisition permission.

## Deployment, subscription and flow controls

Use the [base application YAML](../../src/main/resources/application.yml), [NIFTY override](../../src/main/resources/application-nifty-first.yml) and [configuration binding](../../src/main/java/com/marketdata/config/application/ApplicationProperties.java) for current keys. The [Compose overlay](../../docker-compose.nifty-first.yml) mounts the operator-supplied manifest. These are settings, not capacity guarantees.

| Key | Base behavior and NIFTY-first override |
| --- | --- |
| `marketdata.live.role` / `MBDC_LIVE_ROLE` | Defaults to `GATEWAY`. Exactly one claims the database singleton. `HISTORICAL` and `STANDBY` have no live broker ownership. Separately configured live feeds must be off. |
| `marketdata.subscription.selection.mode` | `LEGACY` by default. `SHADOW` audits adaptive candidates without giving them subscription authority. `ADAPTIVE` dispatches the selected set and is required by the restricted profile. |
| `marketdata.subscription.selection.universe.*` | Base underlyings NIFTY/BANKNIFTY, both spot aliases and India VIX benchmarks. `nifty-first` changes the list to NIFTY and NIFTY 50/India VIX benchmarks, with futures on. It sets `restrict-live=true` and `deployment-policy=SINGLE_UNDERLYING` and reads `manifest` from `MBDC_LIVE_SCOPE_MANIFEST`. The Compose mount takes `MBDC_LIVE_SCOPE_MANIFEST_PATH`. |
| `marketdata.subscription.selection.expiry.*` | Base enables nearest, next and monthly candidates, bounded by three option and two futures expiries. The restricted profile uses nearest and next, two each, with monthly selection off. The manifest pins exact UTC expiry; the selection policy uses Asia/Kolkata session dates. |
| `marketdata.subscription.selection.strike.*` | Base adaptive policy `HYBRID` with ten baseline wings. Other enum values are `FIXED_WINGS`, `SPOT_RELATIVE` and `EXPECTED_MOVE`. The NIFTY-first controlled profile uses the bounded manifest cohort for live subscription membership. Standalone `marketdata.subscription.options.atm-wing-count=10` controls the legacy strategy. |
| `marketdata.subscription.selection.coverage.*` | Base adaptive cap 48 options per underlying and 150 total. Restricted cap 44 options and 48 total. Availability, exact expiry, liquidity tier and pinned evidence determine actual membership. |
| `marketdata.subscription.selection.anti-churn.*` | Two-minute cooldown, five-minute minimum dwell and two repeated evaluations by default. Default promotion/demotion scores are 0.75/0.45. In restricted mode out-of-scope targets never use dwell or cooldown as an exception. |
| `marketdata.subscription.selection.modes.*` | Default core benchmarks `QUOTE`, core options `FULL`, extended `QUOTE`, monitoring `LTP`, futures `FULL`. The NIFTY-first profile overrides benchmarks, core/extended options and futures to `FULL`. The pinned selector does not enroll monitoring strikes. |
| `marketdata.subscription.reconciliation-interval-ms` | Periodic lifecycle check defaults to 30,000 ms. Lifecycle scheduling also includes Asia/Kolkata warmup, intraday and close checks. The singleton gate controls writes. |
| `marketdata.provider.kite.*` | Defaults to one active WebSocket and 3,000 tokens per connection. The historical request setting is 3/s. See the BSS consumer settings below for session deadlines and socket recovery. |
| `marketdata.provider.dhan.*` and `marketdata.provider.angel-one.*` | Live feeds default off. Dhan accepts `TICKER`, `QUOTE` or `FULL`. Angel One accepts `LTP`, `QUOTE` or `SNAP_QUOTE`. Leave both feeds off for the controlled Kite deployment. Their configured socket and token limits apply to separate provider integrations. |
| `marketdata.ingestion.*` | Bounded frame inbox 65,536, one decode worker, four ordering lanes via `worker-threads`, lane capacity 4,096 and 50 ms submit timeout. Idle timeout 5 s and heartbeat audit interval 2,000 ms. Saturation rejection is measured explicitly. |
| `marketdata.health.*`, `marketdata.buffer.*` | Stale tick threshold 15 s. Reconnect backoff 500 ms–10 s and zero configured attempt cap means retry without a count limit under the existing reconnect policy. Base persistence-buffer settings are 1,000 rows and 1,000 ms flush interval. |
| Spring datasource, Redis and Kafka | Base hosts, security and connection settings are in YAML and the Compose files. Keep data on persistent volumes. Monitor inbox/lane saturation, producer acknowledgements, SQL/Redis failures, spool backlog, reconnect age, memory and storage independently. |

Historical imports use the source publication clock for corporate actions and the observation and optional announcement clocks for constituent membership. These instants must be representable in PostgreSQL whole microseconds. A finer source instant is refused. Preserve the original for resolution instead of rounding it into an earlier availability window. The optional `knownAt` on roster lookup requires recorded availability by that cutoff. Legacy date-only lookups cannot establish original knowledge.

The authenticated Dhan gateway diagnostic `GET /api/v1/subscriptions/dhan-ordinary?maxAgeMillis=<positive-integer>` requires an active gateway, current roster, ownership, session and data permission. Choose the maximum price receipt age for the instrument and session being checked. Inspect each segment and security ID with its requested mode, canonical mapping, connection attempt and original receipt. `OBSERVED` means a price packet reached accepted storage on the current attempt. It does not certify a recent trade, analytical eligibility or broker acknowledgement. `MISSING_PRICE` includes OI-only traffic and can reflect a legitimately inactive instrument. `STALE` begins at the supplied age limit. A later quarantine on the same source is a `QUARANTINE_BARRIER`. `EXTRA` marks allocations outside the desired set. Missing, duplicate and disconnected allocations are reported separately. The view is local to ordinary sockets and resets on restart.

The optional operator readback `marketdata.provider.kite.quote-snapshots-enabled` defaults to false. With an authorized live gateway, send an authenticated POST to `/api/v1/subscriptions/kite-snapshot` with a JSON array of 1 to 500 distinct active Kite tokens. The gateway checks current session, socket, subscription, mapping and scope around each [Kite quote request](https://kite.trade/docs/connect/v3/market-quotes/). Each requested exchange and symbol has a PRESENT or MISSING result. Keep original provider times separate from local receipt. This diagnostic response does not update the quote cache, repair coverage or authorize candles. Allow one request per second on the live owner. Use the default production endpoint only under a separate live authorization. Disposable fixtures set `marketdata.provider.kite.quote-base-url` to a loopback HTTP origin with the existing insecure mock switch.

The tradable Kite `LTP` frame is price-only. `QUOTE` includes quantity, cumulative volume and OHLC, with no wire trade/exchange timestamp, OI or depth in the implemented format. The FULL decoder handles variants with timestamps and depth, and reads OI only for the OI-bearing variant. Index packet types have their own fields. Treat normalized receipt fallback and missing values as such. [Kite field mapping](../03-data-providers/KITE_CONNECT_INTEGRATION.md) · [Downstream contract](../06-api-contracts/DOWNSTREAM_INTEGRATION_CONTRACT.md)

Primary configuration source: `src/main/resources/application.yml` (Spring
Boot), overridden at runtime by the environment variables set in
`docker-compose.yml`. This document summarizes the categories; always check
`application.yml` directly for the authoritative current defaults/property
names, since configuration evolves faster than documentation.

## Committed candle reconstruction

The NIFTY-first Compose overlay enables the committed tick persistence consumer and requires the normalized Kafka topic ID in MBDC_COMMITTED_TICK_TOPIC_ID. Resolve the ID from the broker selected for this epoch before starting the gateway. When provisioning fresh Kafka storage, resolve and record its new per-topic IDs, use a matching QFAE epoch, and reconcile SQL and consumer positions to that source. The [durable Kafka overlay](../../docker-compose.kafka-durable.yml) configures both log directories on the Kafka data volume. [Committed tick recovery](RUNBOOKS.md#recover-committed-live-tick-identities)

The NIFTY-first profile enables `marketdata.candle.committed-reconstruction` and polls the existing candle correction outbox every second. The reconstruction worker defaults to a one-second delay and up to 64 work rows per pass. Check oldest ready work, `last_error`, and pending or failed publication intents during controlled verification. Retain unresolved work and review the recorded scope evidence before retrying an incompatible predecessor. Keep any historical requalification in a separate namespace and dataset revision. [Reconstruction contract](../04-data-processing/CORRECTIONS_AND_RECONCILIATION.md#committed-live-candle-reconstruction)

## Single-underlying deployment

`SINGLE_UNDERLYING` is the initial deployment policy. Run one primary spot and its configured futures and options, with India VIX as market context. The packaged `nifty-first` overlay selects NIFTY for development and qualification. The default multi-underlying selector, independently configured historical ingestion and gateway ownership rules remain available.

Set `marketdata.subscription.selection.universe.deployment-policy=SINGLE_UNDERLYING`, keep `restrict-live=true` in adaptive mode and mount an identical QFAE manifest with `liveScope.deploymentPolicy=SINGLE_UNDERLYING`. The profile requires one primary plus exactly India VIX as context and FULL mode for benchmark indices, options and futures. `GENERIC` keeps the existing selector and multi-underlying behavior. Future BANKNIFTY qualification uses externally supplied underlying/spot/benchmark settings and a compatible manifest with the same artifacts.

The gateway validates provider-qualified instrument references, caps and expiry counts before accepting the pin. The pinned selector enrolls the complete capped manifest cohort with current instrument-master and canonical mapping evidence. Cold spot context defers options. Ordinary ATM changes do not replace strike membership. At expiry or loss of authoritative eligibility the corresponding subscriptions are removed, and pre-pinned replacements can be enrolled when their effective and knowledge intervals admit them. To add a strike or expiry outside that file, use a controlled release with the matching QFAE epoch. Leave the other live provider feeds and experimental sidecar disabled.

On a restricted socket replacement, stored ACTIVE, DISPATCHED and PENDING_ADD rows for that connection return to pending and lose the prior socket's mode and observation markers. Replay uses the current authorized identities and requested modes. Periodic reconciliation adds still-eligible pending records when the market context returns. DISPATCHED is command state. Verify fresh exchange-wire observations separately. [Cross-service preflight](https://github.com/vishalsgite/Quantitative-Financial-Analytics-Engine/blob/main/docs/09-operations/CONFIGURATION_REFERENCE.md#single-underlying-deployment-preflight)

Primary selection is driven by the configured spot map. `MarketContextProvider` still recognizes India VIX by the NSE index symbol, and `MarketContext` retains compatibility accessors for NIFTY and BANKNIFTY. Switching between those primaries does not require changing the VIX symbol. Generalizing the volatility benchmark is outside the approved scope.

## Datasource / persistence
`SPRING_DATASOURCE_URL`, `SPRING_DATASOURCE_USERNAME`,
`SPRING_DATASOURCE_PASSWORD` — TimescaleDB connection.
`MARKETDATA_PERSISTENCE_FALLBACK_SPOOL_DIR`,
`MARKETDATA_PERSISTENCE_EMERGENCY_SPOOL_DIR` — local disk spool directories
used when the database is unavailable (see
[`RUNBOOKS.md`](RUNBOOKS.md)).

## Redis
`SPRING_DATA_REDIS_HOST`, `SPRING_DATA_REDIS_PORT`,
`SPRING_DATA_REDIS_PASSWORD`.

## Kafka
`SPRING_KAFKA_BOOTSTRAP_SERVERS`.
`MARKETDATA_PUBLISHING_FALLBACK_SPOOL_DIR` — local spool for publication
fallback when Kafka is unavailable.
`MARKETDATA_ARCHIVE_STAGING_DIR` — staging directory for historical archive
events before Flink consumption.

## Broker session client

`KITE_API_KEY` is the public application binding S1 checks against the BSS response. BSS owns the Kite secret, registered callback and token encryption key.

| Setting | Purpose |
|---|---|
| `BSS_URL` | HTTPS BSS origin. A blank value leaves S1 waiting for BSS configuration. |
| `BSS_CONSUMER` and `BSS_CONSUMER_TOKEN` | Separate service identity and bearer. The gateway uses `mbdc`. A historical replica can use `mbdc-history`. |
| `BSS_PLATFORM_OWNER`, `BSS_KITE_ACCOUNT`, `BSS_APPLICATION` | Expected owner, Kite account and application binding. |
| `KITE_WS_CONNECTIONS` | Desired active S1 connections, default 1. BSS caps the sum of active, pending and unconfirmed sockets for the gateway process. |
| `KITE_WS_CONNECT_TIMEOUT` | Kite socket handshake timeout, default 10 seconds. |
| `BSS_REQUEST_TIMEOUT`, `BSS_POLL_INTERVAL` | Remote request budget and polling cadence, default 2 seconds each. |
| `BSS_VALIDATION_MAX_AGE`, `BSS_MAX_OUTAGE`, `BSS_EXPIRY_MARGIN` | Local limits of 3 minutes from validation, 30 seconds from last authorized BSS contact and a 15-second expiry margin. The earlier BSS deadline also applies. |
| `BSS_SOCKET_CLOSE_TIMEOUT` | Time to wait for a peer close before retiring the transport from local use, default 3 seconds. The slot remains charged pending a peer close or the fenced replacement procedure. |

For one gateway socket and one Sentinel socket, BSS can assign two slots to `mbdc` and one to `sentinel`. Keep `KITE_WS_CONNECTIONS=1` in the gateway to reserve the second slot for an unconfirmed transport. The default one-slot BSS allocation waits for confirmation if its only slot is charged. Follow the BSS procedure for changing an existing persisted allocation. [BSS configuration](https://github.com/vishalsgite/broker-session-service/blob/main/docs/CONFIGURATION.md)

The authenticated `/api/v1/broker-session/kite/status` reports local session availability. Check datasource readiness and `/api/v1/connectivity/status` separately. [BSS configuration](https://github.com/vishalsgite/broker-session-service/blob/main/docs/CONFIGURATION.md) · [Dhan and Angel One settings](../03-data-providers/)

## Security
`MARKETDATA_SECURITY_SERVICE_API_TOKEN` (env: `SERVICE1_API_TOKEN`) — shared
bearer token validated by `ServiceApiTokenFilter` for the protected REST
surface. **If unset, every protected request is rejected (KI-01)** — this is
currently a fail-closed-at-request-time rather than fail-fast-at-startup
behavior; be aware when debugging unexpected 401/403s after a fresh
deployment.

## Data lake (Flink/Iceberg/Garage)
`ICEBERG_JDBC_URI`, `ICEBERG_JDBC_USER`, `ICEBERG_JDBC_PASSWORD`,
`ICEBERG_WAREHOUSE`, `DATALAKE_S3_ENDPOINT`, `DATALAKE_S3_ACCESS_KEY_ID`,
`DATALAKE_S3_SECRET_ACCESS_KEY`, `DATALAKE_S3_BUCKET`, `AWS_REGION` (set to
`garage-local`, must match `infra/garage/garage.toml`'s configured
`s3_region` even though it isn't used for endpoint routing),
`AWS_REQUEST_CHECKSUM_CALCULATION`, `AWS_RESPONSE_CHECKSUM_VALIDATION` (both
must be `when_required` for Garage v1.0.1 compatibility — see
[`DEPLOYMENT_TOPOLOGY.md`](DEPLOYMENT_TOPOLOGY.md)).

## Observability / logging
`LOG_SERVICE` (fixed to `S1`), `LOG_FILE_DIRECTORY`, `LOG_LEVEL`,
`APP_ENVIRONMENT`. Micrometer metrics are exposed via Spring Boot Actuator —
see [`MONITORING.md`](MONITORING.md).

## Precedence
Environment variables set by `docker-compose.yml` override
`application.yml` defaults (standard Spring Boot relaxed-binding behavior).
Never hardcode a secret value in `application.yml` or any committed file —
secrets must only ever be supplied via `.env` (untracked) or a secret
manager in production.

## Experimental native shadow

Leave `marketdata.native-shadow.enabled` absent. Enabling requires an isolated roster, directory, topic and explicit limits listed in [the offline configuration contract](../verification/VYT-E2E-DHAN-02C/22-CONFIGURATION-AND-ACTIVATION-DEPENDENCIES.md). The restricted and historical role fences still apply.

## DHAN-02C-R1

The earlier live gate now requires an explicit DHAN selection, live feed switch, validated roster and exclusive gateway. See [DHAN-03](../verification/VYT-E2E-DHAN-03/03-CONFIGURATION-AND-ACTIVATION.md).

## DHAN-02C-R2

Optional native-shadow.flush settings control the bounded writer. The default uses one capture per durable file. Read the [configuration and alert limits](../verification/VYT-E2E-DHAN-02C-R2/10-BACKPRESSURE-AND-RESOURCE-BOUNDS.md) and [segment recovery contract](../verification/VYT-E2E-DHAN-02C-R2/06-DURABLE-JOURNAL-ARCHITECTURE.md) before changing a test profile. Do not enable a live feed.

## DHAN-02C-R3

The new optional `marketdata.native-shadow.flush.defer-socket` defaults to false and requires grouped custody (records greater than one). Applies only to ordinary Dhan shadow forwarding. An enabled listener resumes demand after submission. Memory-only work can be lost before durable confirmation. Never count a queue offer as durable. All prior route restrictions and activation defaults remain. Keep disabled outside disposable tests. See [alerts](../verification/VYT-E2E-DHAN-02C-R3/12-OWNERSHIP-AND-BACKPRESSURE.md) and [recovery](../verification/VYT-E2E-DHAN-02C-R3/06-MALFORMED-GROUP-ISOLATION.md). Never reopen a partially retired spool with an older reader.

## DHAN-02C-R4

No activation or default change. The shadow settings for maximum frame size, file size and flush count govern new captures. Restore pending storage against [format and quota limits](../verification/VYT-E2E-DHAN-02C-R4/05-CONFIGURATION-CHANGE-RECOVERY.md). An unresolved coverage.open marker needs [offline reconciliation](../verification/VYT-E2E-DHAN-02C-R4/08-COVERAGE-GAP-ACCOUNTING.md). A relay reporting unsettled work can still be actively draining. Check consumer assignment and SQL progress independently before any restart decision.

## DHAN-02C-R4.1

R4.1 adds no activation setting. Use a private local spool per owner and keep all tools away from its lock file while running. An existing empty legacy lock, missing witness or damaged marker requires [offline reconciliation](../verification/VYT-E2E-DHAN-02C-R4.1/06-COVERAGE-MARKER-INTEGRITY.md). Preserve the complete directory. Local UP can include work in progress. Check [consumer assignment, SQL commit and coverage separately](../verification/VYT-E2E-DHAN-02C-R4.1/16-HEALTH-AND-FRESHNESS-CONTRACT.md) before relying on any output.

## DHAN-02C-R4.2

Native preparation uses the existing acknowledgement budget for its read-only SQL transaction, rounded up to whole seconds. Datasource acquisition has a separate timeout. The benchmark enables synchronous PostgreSQL options only on a disposable server. No shadow or live setting was enabled by default.

## DHAN-02C-R5A

The database claim never expires. Configure marketdata.live.authority-check-ms (default 5000), marketdata.live.authority-budget-ms (30000) and marketdata.live.coordination-timeout-seconds (3). Positive values are required for a gateway. The local budget must exceed the check interval plus the transaction timeout. Bound datasource connection acquisition separately. On expiry admission closes until a successful registration check. This cannot confer takeover rights. STANDBY requires alternate live inputs and the sidecar disabled and never promotes itself. Restart explicitly as GATEWAY only after fenced replacement.

## VYT-E2E-09 managed sessions

Deploy a separate [BSS binding for each provider](https://github.com/vishalsgite/broker-session-service/blob/main/docs/CONFIGURATION.md#dhan-deployment). Grant gateway slots to mbdc and zero slots to mbdc-history. Keep the two sets of service bearers distinct. The following values are placeholders for an approved environment. No live feed is enabled by this example.

```properties
MBDC_LIVE_ROLE=GATEWAY
MBDC_LIVE_SELECTION=KITE
MBDC_HYBRID_ENABLED=false
KITE_API_KEY=<public-kite-app-id>
KITE_WS_CONNECTIONS=<approved-count>
BSS_URL=https://<kite-bss-host>
BSS_CONSUMER=mbdc
BSS_CONSUMER_TOKEN=<kite-consumer-bearer>
BSS_PLATFORM_OWNER=<owner>
BSS_KITE_ACCOUNT=<kite-account>
BSS_APPLICATION=<kite-binding>

DHAN_SESSION_MODE=BSS
DHAN_BSS_URL=https://<dhan-bss-host>
DHAN_BSS_CONSUMER=mbdc
DHAN_BSS_CONSUMER_TOKEN=<dhan-consumer-bearer>
DHAN_BSS_PLATFORM_OWNER=<owner>
DHAN_BSS_APPLICATION=<dhan-binding>
DHAN_CLIENT_ID=<numeric-client>
DHAN_EXPECTED_APP_ID=MANUAL
DHAN_LIVE_FEED_ENABLED=false
DHAN_MAX_WEBSOCKET_CONNECTIONS=<ordinary-count>
DHAN_MAX_TOKENS_PER_CONNECTION=<approved-count>
DHAN_SUBSCRIPTION_MODE=FULL
```

* Keep both allow-insecure-mock flags false. Install service TLS trust. Leave `DHAN_ACCESS_TOKEN` unset. Use the public Dhan app ID in place of MANUAL for app consent. Keep all app secrets, owner bearers, broker exchange, persistent tokens, encryption keys and BSS database credentials at BSS. MBDC needs consumer authorization to receive the short-lived token in memory. Disable request/header/body, HTTP-client and WebSocket URL tracing.
* For authorized dual acquisition select KITE, enable the Dhan live feed and hybrid mode together and supply the approved [hybrid rules](../verification/VYT-E2E-07/04-CONFIGURATION-AND-REMAINING-GAPS.md), `marketdata.provider.dhan.pro` roster, product, depth and receipt settings and any required restricted grant. Preserve the NIFTY deployment profile and its approved manifest. For Dhan-only operation select DHAN with its live feed enabled and hybrid disabled. For Kite-only operation leave Dhan off. This assignment grants no operational approvals.
* Count every configured ordinary transport, one 20-level channel if requested, one per 200-level instrument and one CAS channel if requested against both `marketdata.provider.dhan.pro.socket-budget` and BSS slots. The combined ceiling is five or a lower approved allocation. Each ordinary channel supports at most 5,000 instruments. The configured 20-level list is bounded at 50. Confirm cross-product and account limits, product access and permitted instruments independently. [Ordinary](https://docs.dhanhq.co/api/v2/live-market-feed), [20-level](https://docs.dhanhq.co/api/v2/20-level-market-depth), [200-level](https://docs.dhanhq.co/api/v2/full-market-depth) and [CAS](https://docs.dhanhq.co/api/v2/cas-live-feed) references were checked 2026-12-25 IST.
* A history-only worker uses `MBDC_LIVE_ROLE=HISTORICAL`, no sidecar or live feeds, hybrid off, and `DHAN_BSS_CONSUMER=mbdc-history` with its dedicated bearer. Set `HISTORICAL_PROVIDER=dhan`, `marketdata.historical.enabled=true`, `marketdata.provider.dhan.enabled=true`, `DHAN_HISTORICAL_MAX_REQUESTS_PER_SECOND` within 1?5, and verified `DHAN_TIMESTAMP_UNIT`, `DHAN_TIMESTAMP_EPOCH`, `DHAN_INTRADAY_END_BOUNDARY`, `DHAN_REQUEST_TIMEZONE`. The fixture uses SECOND, UNIX_1970, EXCLUSIVE and Asia/Kolkata. Enable `DHAN_ROLLING_OPTION_ENABLED` only for authorized relative series. Date-qualified chart approval remains mandatory for fixed candles. The default Kite selection still needs its public key. Leave Kite BSS URL and bearer unset when unused, or use its own history identity and bearer.
* Changes to binding, modes, permissions and budgets require a controlled restart. Replace a token via BSS owner login with no MBDC restart. The consumer polls every two seconds by default and honors the earliest server deadline, validation age, expiry margin and outage cutoff. `DHAN_BSS_REQUEST_TIMEOUT`, `DHAN_BSS_POLL_INTERVAL`, `DHAN_BSS_MAX_VALIDATION_AGE`, `DHAN_BSS_MAX_OUTAGE`, `DHAN_BSS_EXPIRY_MARGIN` and `DHAN_BSS_SOCKET_CLOSE_TIMEOUT` configure these limits. Retired sockets consume budget until peer closure or definitive handshake failure. If closure remains ambiguous, fence the gateway and confirm remote closure before using the owner socket fence and replacing the process. Never clear an outstanding claim on connectivity evidence alone.
* For rollback stop and fence managed Dhan consumers, withdraw the generation, verify transport closure and preserve receipt and SQL evidence. Restore Kite-only settings, or deliberately select STATIC, remove the managed endpoint and consumer bearer and supply a separately authorized static token and client ID. There is no automatic downgrade.

### Dhan entitlement denial

Feed disconnect 806 and explicit DH-902 both block Dhan Data API access without revoking the BSS login. Check `entitlement=DENIED` and the reason (806, DH-902 or unavailable denial evidence). A different session, retry or ordinary restart cannot clear a retained denial.

1. Mount persistent `marketdata.provider.dhan.pro.receipt-directory` (default `data/dhan`) across all roles using the same Dhan account. Each denial creates a forced, content-addressed file under `data-denials/<account-hash>/<digest>.denied`. The hash identifies the account, independently of the credential generation. Do not delete or replace this directory. Keep the existing single gateway custody lease. Sibling processes check the shared ledger at `marketdata.provider.dhan.pro.denial-refresh-ms` (default 2000 ms). Historical API sessions check it around requests. This is asynchronous across processes. Fence affected roles immediately on denial or if the ledger is missing, damaged, unshared or cannot be written. A local persistence failure blocks the current process but cannot protect an uncoordinated restart on an empty volume.
2. Establish product rights independently with the provider. Resolve each retained denial with an accountable owner review. Configure `marketdata.provider.dhan.pro.entitlement-reviews` as a separate absolute directory controlled only by the reviewer and mounted read-only in MBDC. Each approved `<digest>.approved` is a single UTF-8 record containing the exact denial digest, canonical lower-case review UUID and UTC approval instant separated by single spaces. The instant must fall between denial and startup. Missing evidence keeps acquisition blocked. A malformed record or unreadable ledger also blocks access. A review for one denial cannot clear a later one. Retain approval provenance outside the service.
3. After verified closure, perform a controlled cold restart with the reviews in place. No live reload restores access. Recheck credentials, allocation, product grants, date, roster and fresh inputs separately. Preserve missing intervals and unresolved coverage. No acquired Dhan observation becomes candle authority through this procedure.

### Dhan acquisition recovery

A SQL failure after the gateway has forced a frame leaves that receipt owed to its original roster. The roster worker retries the pending receipt under current ownership without requiring a replacement socket. A recovered record is historical custody evidence with the original identity and clocks. It cannot establish a current quote, restore lost coverage or establish a financial effect. Inspect `pendingReceipts`, `recoveredReceipts`, the publication health indicator, `transportWaits` and `specialistClosurePending` (source ID to channel depth). The ordinary socket manager holds one deferred continuation per attempt until the gateway verifies the prerequisites. Treat transport errors, local close attempts and timeouts as ambiguous. Leave the BSS allocation charged unless the peer closes or a definitive handshake failure resolves it. If a charge persists, isolate the gateway and follow the owner fencing procedure above. Never manually release a slot to force a retry.

### Kite ordering and refusal diagnostics

The deployed defaults under `marketdata.ingestion` use `worker-threads=4` for the FIFO lane count, `lane-queue-capacity=4096` per lane and `lane-submit-timeout=50ms` per offer. Decoding remains single-threaded. Waiting on one saturated lane can defer dispatch to other lanes. A single hot instrument still has one consumer. Raising the timeout increases this potential delay.

Routing folds the provider token bytes before taking the lane modulus. Lane count is fixed for the gateway lifetime. To change it or deploy a new distribution, drain pending work and confirm the old owner is fenced before a replacement starts. Kafka keys and instrument identities are unchanged. Inspect `IngestionPipeline.laneStatus()` locally for each lane's offers, admissions, route returns, refusals, exceptions, sampled high water, oldest pending age and maximum wait. Recent refusal details are bounded to lane capacity. Snapshot counters can change during inspection. Correlate the delivery key with durable quote evidence before inferring acceptance. A routing failure or drain timeout marks market coverage unresolved. See [trace reservation](../05-data-platform/REDIS_USAGE.md) for the separate Redis coordination budget.

## QFAE-12A private historical evidence

The optional marketdata.qualified-export runner reads one bounded approved plan at startup in a dedicated historical process. It defaults off. See [producer settings, issuer controls and recovery](../verification/VYT-E2E-QFAE-12A/README.md). Use an existing protected directory, byte and row budgets and preapproved grants. Broker and gateway configuration alone cannot enable a grant.
