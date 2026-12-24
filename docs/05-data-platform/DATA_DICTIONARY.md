# Data Dictionary — Service 1 (Market Broker Data Cluster, MBDC; formerly Market Data Service)

> Derived directly from the Flyway migration SQL in
> [`../../src/main/resources/db/migration`](../../src/main/resources/db/migration) (V1 through V29, the full
> set present in the repository at the time of writing). Column types/nullability/defaults reflect the
> **final** shape of each table after all migrations that touch it (i.e. later `ALTER TABLE` statements are
> folded in). Where a column's purpose could not be determined from the SQL/comments alone, this is stated
> explicitly rather than guessed. No JPA entities exist in this codebase; all access is hand-written JDBC.

## V64 hybrid decisions

`hybrid_reference_policy` stores the approved configuration as JSONB keyed by immutable version. `hybrid_reference_decision` stores a bigint decision ID, Kite token, canonical UUID, IST date, gateway generation, activation, policy version, recording instant, evidence JSONB and transition JSONB. The latest decision in a canonical contract and date supplies the prior bounds. Server recording time is independent of original receipt. V61 holds Dhan packet bytes and V62 retains chart authorization. See [operation](../verification/VYT-E2E-07/04-CONFIGURATION-AND-REMAINING-GAPS.md).

## Contents

1. [Calendar](#1-calendar)
2. [Ticks & candles (TimescaleDB hypertables)](#2-ticks--candles-timescaledb-hypertables)
3. [Candle corrections & outbox](#3-candle-corrections--outbox)
4. [Instrument master (provider-native, Kite-token-keyed)](#4-instrument-master-provider-native-kite-token-keyed)
5. [Canonical instrument identity & provider mappings](#5-canonical-instrument-identity--provider-mappings)
6. [Provider instrument master snapshots](#6-provider-instrument-master-snapshots)
7. [Dhan-specific historical mapping](#7-dhan-specific-historical-mapping)
8. [Auth & subscriptions](#8-auth--subscriptions)
9. [Adaptive subscription selection](#9-adaptive-subscription-selection)
10. [Recovery & reconciliation](#10-recovery--reconciliation)
11. [Historical backfill & archive](#11-historical-backfill--archive)
12. [Historical coverage ledger](#12-historical-coverage-ledger)
13. [Dataset manifest publication (outbox)](#13-dataset-manifest-publication-outbox)
14. [Research datasets, revisions & constituents](#14-research-datasets-revisions--constituents)
15. [Dataset processing jobs & stale-partition reprocessing](#15-dataset-processing-jobs--stale-partition-reprocessing)
16. [Export jobs](#16-export-jobs)

---

## 1. Calendar

### `exchange_holidays`
*Added in [V1](../../src/main/resources/db/migration/V1__initial_schema.sql).*

| Column | Type | Nullable | Default | Notes |
|---|---|---|---|---|
| `holiday_date` | DATE | NOT NULL | — | **PK** |
| `description` | VARCHAR(128) | NOT NULL | — | |
| `affected_segments` | TEXT[] | NOT NULL | — | |
| `is_clearing_only` | BOOLEAN | NOT NULL | FALSE | |

**PK:** `(holiday_date)`. No FKs, no secondary indexes.

### `special_trading_sessions`
*Added in V1; `pre_open_start`/`reason` relaxed to nullable in
[V4](../../src/main/resources/db/migration/V4__auth_subscriptions_and_calendar.sql); `session_type` added
(additive) in
[V42](../../src/main/resources/db/migration/V42__session_type_and_last_traded_timestamp.sql).*

| Column | Type | Nullable | Default | Notes |
|---|---|---|---|---|
| `session_date` | DATE | NOT NULL | — | **PK** |
| `pre_open_start` | TIME | NULL (relaxed in V4) | — | originally NOT NULL; legitimately null for an `EARLY_CLOSURE` session that relies on the standard morning open |
| `trading_start` | TIME | NOT NULL | — | |
| `trading_end` | TIME | NOT NULL | — | |
| `reason` | VARCHAR(256) | NULL (relaxed in V4) | — | originally NOT NULL |
| `affected_segments` | TEXT[] | NOT NULL | — | |
| `session_type` | VARCHAR(16) | NOT NULL | `'MUHURAT'` | added V42 (Task 2.9); distinguishes isolated Muhurat-style sessions from standard-open/shortened-close `EARLY_CLOSURE` sessions — the default is correct for every pre-existing row |

**PK:** `(session_date)`. No FKs, no secondary indexes.

---

## 2. Ticks & candles (TimescaleDB hypertables)

### `market_ticks`
*Hypertable, partitioned on `time`. Added in V1; altered in
[V2](../../src/main/resources/db/migration/V2__market_candles.sql) (price precision, compression settings),
[V9](../../src/main/resources/db/migration/V9__persist_aggregate_order_quantities.sql) (order quantities),
[V12](../../src/main/resources/db/migration/V12__tick_canonical_identity_and_retention.sql) (canonical id,
retention policy),
[V42](../../src/main/resources/db/migration/V42__session_type_and_last_traded_timestamp.sql) (last-traded
timestamp).*

| Column | Type | Nullable | Default | Notes |
|---|---|---|---|---|
| `tick_id` | UUID | NOT NULL | — | part of PK; disambiguates multiple updates within the same second |
| `time` | TIMESTAMPTZ | NOT NULL | — | hypertable partitioning column; part of PK |
| `system_ingress_time` | TIMESTAMPTZ | NOT NULL | — | when this service ingested the tick |
| `instrument_token` | BIGINT | NOT NULL | — | part of PK; raw provider token (Kite-shaped) |
| `last_price` | NUMERIC(18,6) | NOT NULL | — | widened from NUMERIC(12,4) in V2 |
| `last_traded_quantity` | INT | NULL | — | nullable from V1 (e.g. unavailable on LTP-only packets) |
| `volume_traded` | BIGINT | NULL | — | |
| `average_traded_price` | NUMERIC(18,6) | NULL | — | widened from NUMERIC(12,4) in V2 |
| `open_interest` | BIGINT | NULL | — | nullable (e.g. spot indices have no OI) |
| `open_interest_day_high` | BIGINT | NULL | — | |
| `open_interest_day_low` | BIGINT | NULL | — | |
| `exchange_timestamp` | TIMESTAMPTZ | NULL | — | |
| `last_traded_timestamp` | TIMESTAMPTZ | NULL | — | added V42 (Task 2.17); the provider's own last-traded-timestamp wire field, preserved distinctly from `exchange_timestamp` instead of being collapsed into it; populated only when the provider actually supplies it, never fabricated |
| `market_depth` | JSONB | NULL | — | order-book depth snapshot |
| `total_buy_quantity` | INTEGER | NULL | — | added in V9 |
| `total_sell_quantity` | INTEGER | NULL | — | added in V9 |
| `canonical_instrument_id` | UUID | NULL | — | added in V12; **no FK** by design (hot-path write latency), best-effort enrichment only |

**PK:** `(time, instrument_token, tick_id)`.
**Indexes:** `market_ticks_canonical_time_idx` on `(canonical_instrument_id, time DESC)` — partial, `WHERE canonical_instrument_id IS NOT NULL` (V12).
**Hypertable config:** partitioned on `time`; `timescaledb.compress_segmentby = 'instrument_token'`,
`compress_orderby = 'time DESC'` (V2); compression policy — compress chunks older than 7 days (V15); native
TimescaleDB retention policy (drop chunks older than 90 days, added V12) **removed in V30** — it dropped chunks
by age alone with no archival-verification check. Retention is now exclusively performed by the
archival-verified `HypertableLifecycleScheduler` (30-day cutoff, gated on a `VERIFIED` archive manifest,
off by default via `marketdata.archive.enable-chunk-drop`).

### `market_candles_1m`
*Hypertable, partitioned on `bucket`. Added in V1; altered in V2 (price precision, compression settings),
[V8](../../src/main/resources/db/migration/V8__adaptive_subscription_selection.sql) (data-source provenance),
[V13](../../src/main/resources/db/migration/V13__candle_canonical_identity.sql) (canonical id),
[V24](../../src/main/resources/db/migration/V24__phase52_correction_sequence_and_flink_orchestration.sql)
(`correction_sequence`).*

| Column | Type | Nullable | Default | Notes |
|---|---|---|---|---|
| `bucket` | TIMESTAMPTZ | NOT NULL | — | hypertable partitioning column; part of PK |
| `instrument_token` | BIGINT | NOT NULL | — | part of PK |
| `timeframe` | VARCHAR(8) | NOT NULL | `'1m'` | part of PK; added as a PK component in V1's own `DO $$` migration-safety block |
| `open_price` | NUMERIC(18,6) | NOT NULL | — | widened from NUMERIC(12,4) in V2 |
| `high_price` | NUMERIC(18,6) | NOT NULL | — | |
| `low_price` | NUMERIC(18,6) | NOT NULL | — | |
| `close_price` | NUMERIC(18,6) | NOT NULL | — | |
| `volume` | BIGINT | NOT NULL | — | |
| `open_interest` | BIGINT | NULL (relaxed in V8) | — | originally NOT NULL |
| `tick_count` | INT | NOT NULL | — | |
| `is_closed` | BOOLEAN | NOT NULL | TRUE | |
| `is_synthetic` | BOOLEAN | NOT NULL | FALSE | added in V1's ALTER block |
| `data_source` | VARCHAR(16) | NOT NULL | `'LIVE'` | added in V8; CHECK `IN ('LIVE','HISTORICAL')` |
| `source_provider` | VARCHAR(32) | NOT NULL | `'LIVE'` | added in V8 — note the default literal is `'LIVE'`, which reads as unclear/inconsistent for a column meant to hold a *provider* name (e.g. `KITE`/`DHAN`); not resolved further in SQL alone |
| `source_updated_at` | TIMESTAMPTZ | NULL | `NOW()` (default added in a 2nd V8 statement) | |
| `canonical_instrument_id` | UUID | NULL | — | added in V13; **no FK** by design; backfilled once for pre-existing rows via an unambiguous-mapping lookup (see V13 SQL) |
| `correction_sequence` | INT | NOT NULL | 0 | added in V24; monotonically increasing, bumped only on explicit correction, shared ordinal space with the Iceberg-side `archive_sequence` |

**PK:** `(bucket, instrument_token, timeframe)`.
**Indexes:**
- `market_candles_1m_token_bucket_idx` on `(instrument_token, bucket DESC)` (V2)
- `market_candles_1m_source_token_bucket_idx` on `(data_source, instrument_token, bucket DESC)` (V8)
- `market_candles_1m_canonical_bucket_idx` on `(canonical_instrument_id, bucket DESC)` — partial, `WHERE canonical_instrument_id IS NOT NULL` (V13)

**Constraints:** `market_candles_1m_data_source_check` — CHECK `data_source IN ('LIVE','HISTORICAL')` (V8).
**Hypertable config:** partitioned on `bucket`; `compress_segmentby = 'instrument_token'`, `compress_orderby = 'bucket DESC'` (V2); compression policy — chunks older than 30 days (V15); **no retention policy**.

---

## 3. Candle corrections & outbox

### `candle_corrections`
*Added in V2.*

| Column | Type | Nullable | Default | Notes |
|---|---|---|---|---|
| `id` | UUID | NOT NULL | — | **PK** |
| `instrument_token` | BIGINT | NOT NULL | — | CHECK `> 0` |
| `bucket_start` | TIMESTAMPTZ | NOT NULL | — | |
| `timeframe` | VARCHAR(8) | NOT NULL | — | |
| `old_close` | NUMERIC(18,6) | NOT NULL | — | |
| `new_close` | NUMERIC(18,6) | NOT NULL | — | |
| `reason` | TEXT | NULL | — | |
| `applied_at` | TIMESTAMPTZ | NOT NULL | — | |

**PK:** `(id)`. **Index:** `candle_corrections_token_bucket_idx` on `(instrument_token, bucket_start DESC)`.
Not joined by FK to `market_candles_1m` or any other table.

### `candle_correction_outbox`
*Added in [V25](../../src/main/resources/db/migration/V25__candle_correction_outbox.sql).*

| Column | Type | Nullable | Default | Notes |
|---|---|---|---|---|
| `correction_id` | UUID | NOT NULL | — | **PK**; this column's name only coincidentally resembles `candle_corrections.id` — see known-issues note below |
| `instrument_token` | BIGINT | NOT NULL | — | |
| `bucket_start_time` | TIMESTAMPTZ | NOT NULL | — | |
| `timeframe` | TEXT | NOT NULL | — | |
| `payload` | JSONB | NOT NULL | — | the event body published to Kafka |
| `status` | TEXT | NOT NULL | `'PENDING'` | CHECK `IN ('PENDING','DISPATCHING','PUBLISHED','FAILED')` |
| `attempt_count` | INT | NOT NULL | 0 | |
| `last_error` | TEXT | NULL | — | |
| `created_at` | TIMESTAMPTZ | NOT NULL | `now()` | |
| `last_attempt_at` | TIMESTAMPTZ | NULL | — | |
| `published_at` | TIMESTAMPTZ | NULL | — | |

**PK:** `(correction_id)`. **Index:** `candle_correction_outbox_pending_idx` on `(created_at)` — partial, `WHERE status IN ('PENDING','DISPATCHING')`.
Written in the same DB transaction as the correction itself (transactional-outbox pattern); dispatched asynchronously by a scheduled sweep.

---

## 4. Instrument master (provider-native, Kite-token-keyed)

### `instrument_master_versions`
*Added in V1.*

| Column | Type | Nullable | Default | Notes |
|---|---|---|---|---|
| `version_id` | UUID | NOT NULL | — | **PK** |
| `version_number` | BIGSERIAL | NOT NULL | auto-increment | unique monotonic version number |
| `source_url` | VARCHAR(256) | NOT NULL | — | |
| `total_records` | INT | NOT NULL | 0 | |
| `equity_count` | INT | NOT NULL | 0 | |
| `derivative_count` | INT | NOT NULL | 0 | |
| `checksum_sha256` | VARCHAR(256) | NOT NULL | — | |
| `status` | VARCHAR(32) | NOT NULL | — | no CHECK constraint in SQL; enumerated values not determinable from SQL alone |
| `download_duration_ms` | BIGINT | NOT NULL | 0 | |
| `parse_duration_ms` | BIGINT | NOT NULL | 0 | |
| `activated_at` | TIMESTAMPTZ | NULL | — | |
| `created_at` | TIMESTAMPTZ | NOT NULL | `NOW()` | |

**PK:** `(version_id)`. **Indexes:** `instrument_master_versions_version_number_uidx` (unique, on `version_number`,
[V3](../../src/main/resources/db/migration/V3__instrument_master.sql)); `instrument_master_versions_status_idx`
on `(status, version_number DESC)` (V3).

### `exchange_instruments`
*Added in V1.*

| Column | Type | Nullable | Default | Notes |
|---|---|---|---|---|
| `instrument_token` | BIGINT | NOT NULL | — | part of PK; raw Kite instrument token |
| `version_id` | UUID | NOT NULL | — | part of PK; **FK** → `instrument_master_versions(version_id)` ON DELETE CASCADE |
| `exchange_token` | BIGINT | NOT NULL | — | |
| `trading_symbol` | VARCHAR(64) | NOT NULL | — | |
| `name` | VARCHAR(128) | NULL | — | |
| `last_price` | NUMERIC(12,4) | NOT NULL | 0 | |
| `tick_size` | NUMERIC(8,4) | NOT NULL | 0.05 | |
| `lot_size` | INT | NOT NULL | 1 | |
| `instrument_type` | VARCHAR(16) | NOT NULL | — | |
| `segment` | VARCHAR(16) | NOT NULL | — | |
| `exchange` | VARCHAR(16) | NOT NULL | — | |
| `is_active` | BOOLEAN | NOT NULL | TRUE | |

**PK:** `(instrument_token, version_id)`. **FK:** `version_id` → `instrument_master_versions(version_id)` (CASCADE delete).
**Indexes:** `exchange_instruments_version_symbol_idx` on `(version_id, trading_symbol)` (V3);
`exchange_instruments_token_idx` on `(instrument_token)` (V3);
`exchange_indices_backfill_symbol_idx` on `(upper(trading_symbol), instrument_token, version_id)` — partial,
`WHERE instrument_type = 'INDEX'` ([V8](../../src/main/resources/db/migration/V8__adaptive_subscription_selection.sql));
`exchange_indices_backfill_name_idx` similarly on `(upper(name), ...)` (V8).

### `derivative_contracts`
*Added in V3.*

| Column | Type | Nullable | Default | Notes |
|---|---|---|---|---|
| `version_id` | UUID | NOT NULL | — | part of PK; **FK** → `instrument_master_versions(version_id)` |
| `instrument_token` | BIGINT | NOT NULL | — | part of PK; CHECK `> 0` |
| `underlying` | TEXT | NOT NULL | — | |
| `expiry_date` | DATE | NOT NULL | — | |
| `strike_price` | NUMERIC(18,6) | NULL | — | |
| `option_type` | VARCHAR(8) | NULL | — | |
| `lot_size` | INTEGER | NOT NULL | 1 | |
| `tick_size` | NUMERIC(18,6) | NOT NULL | — | |
| `contract_type` | VARCHAR(16) | NOT NULL | — | |
| `trading_symbol` | TEXT | NOT NULL | — | |
| `exchange` | VARCHAR(16) | NOT NULL | — | |

**PK:** `(version_id, instrument_token)`. **FK:** `version_id` → `instrument_master_versions(version_id)`.
**Indexes:** `derivative_contracts_version_underlying_expiry_idx` on `(version_id, underlying, expiry_date,
strike_price, option_type)` (V3); `derivative_contracts_backfill_discovery_idx` on
`(upper(underlying), expiry_date, strike_price, option_type, instrument_token, version_id)` (V8).

---

## 5. Canonical instrument identity & provider mappings

### `canonical_instruments`
*Added in [V11](../../src/main/resources/db/migration/V11__canonical_instrument_mapping.sql). Provider-agnostic
stable instrument identity, introduced because Kite's raw `instrument_token` does not generalize to Dhan/Angel One.*

| Column | Type | Nullable | Default | Notes |
|---|---|---|---|---|
| `canonical_instrument_id` | UUID | NOT NULL | — | **PK** |
| `instrument_class` | VARCHAR(16) | NOT NULL | — | CHECK `IN ('INDEX','EQUITY','FUTURE','OPTION')` |
| `underlying` | VARCHAR(64) | NULL | — | |
| `expiry_date` | DATE | NULL | — | required for FUTURE/OPTION, forbidden otherwise (CHECK) |
| `strike_price` | NUMERIC(18,6) | NULL | — | required for OPTION only (CHECK) |
| `option_type` | VARCHAR(2) | NULL | — | CHECK `IN ('CE','PE')` when present |
| `exchange` | VARCHAR(16) | NOT NULL | — | |
| `segment` | VARCHAR(16) | NOT NULL | — | |
| `lot_size` | INTEGER | NOT NULL | — | CHECK `> 0` |
| `tick_size` | NUMERIC(18,6) | NOT NULL | — | CHECK `> 0` |
| `trading_symbol` | VARCHAR(64) | NOT NULL | — | |
| `status` | VARCHAR(16) | NOT NULL | — | CHECK `IN ('ACTIVE','INACTIVE','DELISTED')` |
| `contract_valid_from` | DATE | NULL | — | |
| `contract_valid_to` | DATE | NULL | — | |
| `created_at` | TIMESTAMPTZ | NOT NULL | `NOW()` | |
| `updated_at` | TIMESTAMPTZ | NOT NULL | `NOW()` | |

**PK:** `(canonical_instrument_id)`. **Index:** `canonical_instruments_lookup_idx` on `(exchange, segment,
underlying, expiry_date, strike_price, option_type)`.
**Constraints:** `ck_canonical_instrument_class`, `ck_canonical_option_type`, `ck_canonical_status`,
`ck_canonical_lot_size`, `ck_canonical_tick_size`, `ck_canonical_contract_shape` (ties `instrument_class` to the
presence/absence of `expiry_date`/`strike_price`/`option_type`).

### `provider_instrument_mappings`
*Added in V11. Versioned, append-mostly provider-token → canonical-id mapping; rows are never deleted or
overwritten (superseding sets `effective_to` and inserts a new row).*

| Column | Type | Nullable | Default | Notes |
|---|---|---|---|---|
| `id` | BIGSERIAL | NOT NULL | auto-increment | **PK** |
| `provider` | VARCHAR(16) | NOT NULL | — | CHECK `IN ('KITE','DHAN','ANGEL_ONE')` |
| `provider_instrument_id` | VARCHAR(64) | NOT NULL | — | provider-native token, as text |
| `canonical_instrument_id` | UUID | NULL | — | **FK** → `canonical_instruments(canonical_instrument_id)`; NULL only permitted when `validation_status <> 'VALID'` |
| `exchange` | VARCHAR(16) | NOT NULL | — | |
| `segment` | VARCHAR(16) | NOT NULL | — | |
| `mapping_version` | BIGINT | NOT NULL | — | |
| `effective_from` | TIMESTAMPTZ | NOT NULL | `NOW()` | |
| `effective_to` | TIMESTAMPTZ | NULL | — | NULL = currently active |
| `mapping_source` | VARCHAR(32) | NOT NULL | — | CHECK `IN ('INSTRUMENT_MASTER_SYNC','MANUAL_OVERRIDE','PROVIDER_API')` |
| `mapping_status` | VARCHAR(16) | NOT NULL | — | CHECK `IN ('ACTIVE','SUPERSEDED','EXPIRED','REVOKED')` |
| `validation_status` | VARCHAR(24) | NOT NULL | — | CHECK `IN ('VALID','INVALID','PENDING_VALIDATION')` |
| `validation_violations` | TEXT | NULL | — | human-readable audit trail, populated only when INVALID |
| `created_at` | TIMESTAMPTZ | NOT NULL | `NOW()` | |

**PK:** `(id)`. **FK:** `canonical_instrument_id` → `canonical_instruments(canonical_instrument_id)`.
**Unique constraints:** `uq_provider_mapping_version` on `(provider, provider_instrument_id, mapping_version)`;
`uq_provider_mapping_active` — unique partial index on `(provider, provider_instrument_id)` `WHERE effective_to IS NULL`
(at most one active mapping per provider+token).
**Indexes:** `provider_instrument_mappings_canonical_idx` on `(canonical_instrument_id)`;
`provider_instrument_mappings_lookup_idx` on `(provider, provider_instrument_id, effective_from, effective_to)`.
**Constraints:** `ck_provider_mapping_canonical_required_when_valid`.

### `mapping_sync_log`
*Added in V11. Append-only, monotonic log consumed by a Java↔Rust sync protocol (full snapshot and delta reads).*

| Column | Type | Nullable | Default | Notes |
|---|---|---|---|---|
| `sync_version` | BIGSERIAL | NOT NULL | auto-increment | **PK**; itself the monotonic version number used by Rust clients |
| `provider` | VARCHAR(16) | NOT NULL | — | CHECK `IN ('KITE','DHAN','ANGEL_ONE')` |
| `provider_instrument_id` | VARCHAR(64) | NOT NULL | — | |
| `canonical_instrument_id` | UUID | NULL | — | NULL only permitted when `entry_status = 'REVOKED'` |
| `entry_status` | VARCHAR(16) | NOT NULL | — | CHECK `IN ('ACTIVE','REVOKED')` |
| `recorded_at` | TIMESTAMPTZ | NOT NULL | `NOW()` | |

**PK:** `(sync_version)`. No FK to `canonical_instruments` (append-only log, by design). No secondary indexes.

---

## 6. Provider instrument master snapshots

### `instrument_master_snapshot_runs`
*Added in [V16](../../src/main/resources/db/migration/V16__provider_instrument_master_snapshots.sql).*

| Column | Type | Nullable | Default | Notes |
|---|---|---|---|---|
| `run_id` | UUID | NOT NULL | — | **PK** |
| `provider` | VARCHAR(16) | NOT NULL | — | CHECK `IN ('KITE','DHAN','ANGEL_ONE')` |
| `snapshot_date` | DATE | NOT NULL | — | |
| `started_at` | TIMESTAMPTZ | NOT NULL | `NOW()` | |
| `completed_at` | TIMESTAMPTZ | NULL | — | |
| `run_status` | VARCHAR(16) | NOT NULL | — | CHECK `IN ('IN_PROGRESS','COMPLETED','PARTIAL','FAILED')` |
| `total_parsed` | INTEGER | NULL | — | |
| `total_persisted` | INTEGER | NULL | — | |
| `failure_reason` | TEXT | NULL | — | |
| `created_at` | TIMESTAMPTZ | NOT NULL | `NOW()` | |

**PK:** `(run_id)`. **Index:** `instrument_master_snapshot_runs_lookup_idx` on `(provider, snapshot_date DESC, run_status)`.

### `provider_instrument_master_snapshots`
*Added in V16. One row per instrument observed in a given run; deliberately not FK-linked to
`canonical_instruments`/`provider_instrument_mappings` — records what the provider's master actually contained,
independent of resolution outcome.*

| Column | Type | Nullable | Default | Notes |
|---|---|---|---|---|
| `id` | BIGSERIAL | NOT NULL | auto-increment | **PK** |
| `run_id` | UUID | NOT NULL | — | **FK** → `instrument_master_snapshot_runs(run_id)` |
| `provider` | VARCHAR(16) | NOT NULL | — | CHECK `IN ('KITE','DHAN','ANGEL_ONE')` |
| `snapshot_date` | DATE | NOT NULL | — | |
| `provider_instrument_id` | VARCHAR(64) | NOT NULL | — | kept as string to avoid precision loss for composite tokens |
| `instrument_class` | VARCHAR(16) | NOT NULL | — | CHECK `IN ('INDEX','EQUITY','FUTURE','OPTION')` |
| `underlying` | VARCHAR(64) | NULL | — | |
| `expiry_date` | DATE | NULL | — | |
| `strike_price` | NUMERIC(18,6) | NULL | — | |
| `option_type` | VARCHAR(2) | NULL | — | CHECK `IN ('CE','PE')` when present |
| `exchange` | VARCHAR(16) | NOT NULL | — | |
| `segment` | VARCHAR(16) | NOT NULL | — | |
| `lot_size` | INTEGER | NULL | — | |
| `tick_size` | NUMERIC(18,6) | NULL | — | |
| `trading_symbol` | VARCHAR(64) | NOT NULL | — | |
| `recorded_at` | TIMESTAMPTZ | NOT NULL | `NOW()` | |

**PK:** `(id)`. **FK:** `run_id` → `instrument_master_snapshot_runs(run_id)`.
**Unique constraint:** `uq_snapshot_entry_run_instrument` on `(run_id, provider_instrument_id)`.
**Indexes:** `provider_instrument_master_snapshots_pointintime_idx` on `(provider, snapshot_date,
provider_instrument_id)`; `provider_instrument_master_snapshots_run_idx` on `(run_id)`.

---

## 7. Dhan-specific historical mapping

### Historical chart authority

`kite_contract_vintage` joins each applied activation and mapping version to the recorded master terms. `dhan_chart_approval` adds a Dhan run, trading date, segment, security ID, chart family, evidence reference, approval clock and half-open effective period. See [V62](../../src/main/resources/db/migration/V62__historical_contract_authority.sql). V10 below is retained for legacy inspection.

For `instrument_contract_spec_versions`, [V63](../../src/main/resources/db/migration/V63__observed_specification_precision.sql) adds `start_delta_ns` to the stored effective start and observation time and `end_delta_ns` to the stored end. Add each signed residual to its timestamp to recover the exact new Java boundary. A zero on legacy rows supplies no extra precision.

### `dhan_historical_instrument_mappings`
*Added in [V10](../../src/main/resources/db/migration/V10__dhan_historical_instrument_mappings.sql). Pre-dates
the provider-agnostic `canonical_instruments` model (V11); maps Dhan's own identifiers directly to a Kite-shaped
`(instrument_token, version_id)` snapshot.*

| Column | Type | Nullable | Default | Notes |
|---|---|---|---|---|
| `instrument_token` | BIGINT | NOT NULL | — | **PK** |
| `version_id` | UUID | NOT NULL | — | part of composite FK target |
| `security_id` | VARCHAR(32) | NOT NULL | — | Dhan's native identifier |
| `exchange_segment` | VARCHAR(32) | NOT NULL | — | |
| `dhan_instrument` | VARCHAR(32) | NOT NULL | — | |
| `identity_exchange` | VARCHAR(16) | NOT NULL | — | |
| `identity_segment` | VARCHAR(16) | NOT NULL | — | |
| `identity_underlying` | VARCHAR(64) | NULL | — | |
| `identity_symbol` | VARCHAR(64) | NOT NULL | — | |
| `identity_instrument_type` | VARCHAR(16) | NOT NULL | — | CHECK `IN ('EQ','PREF','FUT','CE','PE','INDEX','COMMODITY')` |
| `identity_expiry` | DATE | NULL | — | required for FUT/CE/PE (CHECK) |
| `identity_strike` | NUMERIC(18,6) | NULL | — | required for CE/PE only (CHECK) |
| `identity_option_right` | VARCHAR(2) | NULL | — | CHECK `IN ('CE','PE')` when present |
| `identity_lot_size` | INT | NOT NULL | — | CHECK `>= 0` |
| `identity_tick_size` | NUMERIC(12,6) | NOT NULL | — | CHECK `> 0` |
| `created_at` | TIMESTAMPTZ | NOT NULL | `NOW()` | |

**PK:** `(instrument_token)`. **FK:** `(instrument_token, version_id)` → `exchange_instruments(instrument_token,
version_id)` ON DELETE CASCADE. **Unique constraint:** `uq_dhan_provider_contract` on `(security_id,
exchange_segment, dhan_instrument)`. **Constraints:** `ck_dhan_identity_type`, `ck_dhan_identity_option_right`,
`ck_dhan_identity_lot_size`, `ck_dhan_identity_tick_size`, `ck_dhan_identity_contract`.

---

## 8. Auth & subscriptions

### `auth_session_tokens`

Retained legacy Kite records from V4. BSS uses a new schema and the S1 runtime has no session-store callers.
*Added in [V4](../../src/main/resources/db/migration/V4__auth_subscriptions_and_calendar.sql).*

| Column | Type | Nullable | Default | Notes |
|---|---|---|---|---|
| `id` | UUID | NOT NULL | — | **PK** |
| `provider` | VARCHAR(32) | NOT NULL | — | e.g. KITE/DHAN/ANGEL_ONE (enumeration not enforced by CHECK) |
| `api_key` | TEXT | NOT NULL | — | |
| `encrypted_access_token` | TEXT | NOT NULL | — | Legacy encrypted payload retained as deployment history |
| `encrypted_public_token` | TEXT | NULL | — | |
| `user_id` | TEXT | NULL | — | |
| `user_name` | TEXT | NULL | — | |
| `created_at` | TIMESTAMPTZ | NOT NULL | — | |
| `expires_at` | TIMESTAMPTZ | NOT NULL | — | |
| `status` | VARCHAR(32) | NOT NULL | — | no CHECK; values not determinable from SQL alone |
| `is_active` | BOOLEAN | NOT NULL | FALSE | |

**PK:** `(id)`. **Index:** `auth_session_provider_active_created_idx` on `(provider, created_at DESC)` — partial, `WHERE is_active = TRUE`.

### `active_subscriptions`
*Added in V4; heavily extended in
[V8](../../src/main/resources/db/migration/V8__adaptive_subscription_selection.sql) with contract-identity and
adaptive-selection metadata.*

| Column | Type | Nullable | Default | Notes |
|---|---|---|---|---|
| `id` | UUID | NOT NULL, UNIQUE | — | not the PK (see below) |
| `instrument_token` | BIGINT | NOT NULL | — | **PK**; CHECK `> 0` |
| `trading_symbol` | TEXT | NOT NULL | — | |
| `exchange` | VARCHAR(16) | NOT NULL | — | |
| `current_mode` | VARCHAR(16) | NULL (relaxed in V8) | — | originally NOT NULL |
| `status` | VARCHAR(32) | NOT NULL | — | |
| `priority` | INTEGER | NOT NULL | — | |
| `allocated_connection_id` | TEXT | NULL | — | |
| `source_tag` | TEXT | NULL | — | |
| `subscribed_at` | TIMESTAMPTZ | NOT NULL | — | |
| `last_updated_at` | TIMESTAMPTZ | NOT NULL | — | |
| `failure_reason` | TEXT | NULL | — | |
| `desired_mode` | VARCHAR(16) | NULL | — | added in V8 |
| `contract_identity` | TEXT | NULL | — | added in V8 |
| `instrument_master_version` | UUID | NULL | — | added in V8; **FK** → `instrument_master_versions(version_id)` |
| `underlying` | TEXT | NULL | — | added in V8 |
| `expiry` | DATE | NULL | — | added in V8 |
| `strike` | NUMERIC(18,6) | NULL | — | added in V8 |
| `instrument_type` | VARCHAR(16) | NULL | — | added in V8 |
| `segment` | VARCHAR(32) | NULL | — | added in V8 |
| `lot_size` | INTEGER | NOT NULL | 0 | added in V8 |
| `tick_size` | NUMERIC(18,6) | NULL | — | added in V8 |
| `tier` | VARCHAR(32) | NULL | — | added in V8 |
| `last_data_observed_at` | TIMESTAMPTZ | NULL | — | added in V8 |
| `last_exchange_timestamp` | TIMESTAMPTZ | NULL | — | added in V8 |

**PK:** `(instrument_token)`. **FK:** `instrument_master_version` → `instrument_master_versions(version_id)`.
**Indexes:** `active_subscriptions_status_priority_idx` on `(status, priority DESC)` (V4);
`active_subscriptions_contract_identity_idx` on `(contract_identity)` (V8);
`active_subscriptions_master_version_idx` on `(instrument_master_version)` (V8).

---

## 9. Adaptive subscription selection

### `subscription_selection_runs`
*Added in V8.*

| Column | Type | Nullable | Default | Notes |
|---|---|---|---|---|
| `run_id` | UUID | NOT NULL | — | **PK** |
| `selected_at` | TIMESTAMPTZ | NOT NULL | — | |
| `selection_mode` | VARCHAR(16) | NOT NULL | — | |
| `instrument_master_version` | UUID | NULL | — | **FK** → `instrument_master_versions(version_id)` |
| `candidate_count` | INTEGER | NOT NULL | — | |
| `selected_count` | INTEGER | NOT NULL | — | |
| `rejected_count` | INTEGER | NOT NULL | — | |
| `legacy_count` | INTEGER | NOT NULL | 0 | |
| `legacy_only_count` | INTEGER | NOT NULL | 0 | |
| `adaptive_only_count` | INTEGER | NOT NULL | 0 | |
| `summary` | JSONB | NOT NULL | — | |
| `created_at` | TIMESTAMPTZ | NOT NULL | `now()` | |

**PK:** `(run_id)`. **FK:** `instrument_master_version` → `instrument_master_versions(version_id)`.
**Index:** `subscription_selection_runs_time_idx` on `(selected_at DESC)`.

### `subscription_selection_decisions`
*Added in V8. One row per candidate instrument evaluated in a given selection run.*

| Column | Type | Nullable | Default | Notes |
|---|---|---|---|---|
| `decision_id` | BIGSERIAL | NOT NULL | auto-increment | **PK** |
| `run_id` | UUID | NOT NULL | — | **FK** → `subscription_selection_runs(run_id)` |
| `selected_at` | TIMESTAMPTZ | NOT NULL | — | |
| `selection_mode` | VARCHAR(16) | NOT NULL | — | |
| `contract_identity` | TEXT | NOT NULL | — | |
| `instrument_token` | BIGINT | NULL | — | |
| `trading_symbol` | TEXT | NULL | — | |
| `exchange` | VARCHAR(16) | NULL | — | |
| `instrument_master_version` | UUID | NULL | — | **FK** → `instrument_master_versions(version_id)` |
| `underlying` | TEXT | NULL | — | |
| `expiry` | DATE | NULL | — | |
| `strike` | NUMERIC(18,6) | NULL | — | |
| `option_type` | VARCHAR(8) | NULL | — | |
| `instrument_type` | VARCHAR(16) | NULL | — | |
| `segment` | VARCHAR(32) | NULL | — | |
| `eligible` | BOOLEAN | NOT NULL | — | |
| `selected` | BOOLEAN | NOT NULL | — | |
| `reason` | TEXT | NULL | — | |
| `rejection_reason` | TEXT | NULL | — | |
| `market_regime` | VARCHAR(32) | NULL | — | |
| `coverage_group` | TEXT | NULL | — | |
| `ranking_score` | DOUBLE PRECISION | NULL | — | |
| `tier` | VARCHAR(32) | NULL | — | |
| `subscription_mode` | VARCHAR(16) | NULL | — | |
| `priority` | INTEGER | NULL | — | |
| `owning_connection` | TEXT | NULL | — | |
| `observations` | JSONB | NOT NULL | — | |

**PK:** `(decision_id)`. **FKs:** `run_id` → `subscription_selection_runs(run_id)`; `instrument_master_version` →
`instrument_master_versions(version_id)`.
**Indexes:** `subscription_selection_decisions_run_idx` on `(run_id, selected)`;
`subscription_selection_decisions_identity_time_idx` on `(contract_identity, selected_at DESC)`;
`subscription_selection_decisions_token_time_idx` on `(instrument_token, selected_at DESC)` — partial, `WHERE
instrument_token IS NOT NULL`.

---

## 10. Recovery & reconciliation

### `stream_checkpoints`
*Added in [V5](../../src/main/resources/db/migration/V5__recovery_and_reconciliation.sql).*

| Column | Type | Nullable | Default | Notes |
|---|---|---|---|---|
| `instrument_token` | BIGINT | NOT NULL | — | **PK**; CHECK `> 0` |
| `last_tick_time` | TIMESTAMPTZ | NOT NULL | — | |
| `last_candle_bucket` | TIMESTAMPTZ | NULL | — | |
| `last_cumulative_volume` | BIGINT | NOT NULL | 0 | |
| `last_open_interest` | BIGINT | NOT NULL | 0 | |
| `instance_id` | TEXT | NOT NULL | — | which service instance last wrote this checkpoint |
| `updated_at` | TIMESTAMPTZ | NOT NULL | — | |

**PK:** `(instrument_token)`. No FKs, no secondary indexes.

### `data_gap_records`
*Added in V5.*

| Column | Type | Nullable | Default | Notes |
|---|---|---|---|---|
| `gap_id` | UUID | NOT NULL | — | **PK** |
| `instrument_token` | BIGINT | NOT NULL | — | CHECK `> 0` |
| `connection_id` | TEXT | NULL | — | |
| `gap_start_time` | TIMESTAMPTZ | NOT NULL | — | |
| `gap_end_time` | TIMESTAMPTZ | NOT NULL | — | CHECK `gap_end_time >= gap_start_time` |
| `recovered_candles_count` | INTEGER | NOT NULL | 0 | |
| `recovery_source` | VARCHAR(32) | NOT NULL | — | |
| `status` | VARCHAR(32) | NOT NULL | — | |
| `error_message` | TEXT | NULL | — | |
| `detected_at` | TIMESTAMPTZ | NOT NULL | — | |
| `resolved_at` | TIMESTAMPTZ | NULL | — | |

**PK:** `(gap_id)`. **Constraint:** `data_gap_records_time_check`. **Index:**
`data_gap_records_status_detected_idx` on `(status, detected_at)`.

### `eod_reconciliation_reports`
*Added in V5.*

| Column | Type | Nullable | Default | Notes |
|---|---|---|---|---|
| `report_id` | UUID | NOT NULL, UNIQUE | — | not the PK |
| `instrument_token` | BIGINT | NOT NULL | — | part of **PK**; CHECK `> 0` |
| `trading_date` | DATE | NOT NULL | — | part of **PK** |
| `total_bars_evaluated` | INTEGER | NOT NULL | 0 | |
| `matched_bars` | INTEGER | NOT NULL | 0 | |
| `discrepancies_found` | INTEGER | NOT NULL | 0 | |
| `healed_bars` | INTEGER | NOT NULL | 0 | |
| `missing_bars_backfilled` | INTEGER | NOT NULL | 0 | |
| `status` | VARCHAR(32) | NOT NULL | — | |
| `executed_at` | TIMESTAMPTZ | NOT NULL | — | |

**PK:** `(instrument_token, trading_date)`. **Index:** `eod_reconciliation_reports_date_token_idx` on
`(trading_date, instrument_token)`.

---

## 11. Historical backfill & archive

### `historical_backfill_jobs`
*Added in [V6](../../src/main/resources/db/migration/V6__historical_backfill_and_archive.sql); extended in V8
(`is_derivative`).*

| Column | Type | Nullable | Default | Notes |
|---|---|---|---|---|
| `job_id` | UUID | NOT NULL | — | **PK** |
| `instrument_token` | BIGINT | NOT NULL | — | CHECK `> 0` |
| `trading_symbol` | TEXT | NOT NULL | — | |
| `timeframe` | VARCHAR(32) | NOT NULL | — | |
| `start_time` | TIMESTAMPTZ | NOT NULL | — | |
| `end_time` | TIMESTAMPTZ | NOT NULL | — | CHECK `end_time >= start_time` |
| `total_chunks` | INTEGER | NOT NULL | 0 | |
| `completed_chunks` | INTEGER | NOT NULL | 0 | |
| `total_candles_persisted` | BIGINT | NOT NULL | 0 | |
| `state` | VARCHAR(32) | NOT NULL | — | |
| `error_message` | TEXT | NULL | — | |
| `created_at` | TIMESTAMPTZ | NOT NULL | — | |
| `updated_at` | TIMESTAMPTZ | NOT NULL | — | |
| `is_derivative` | BOOLEAN | NOT NULL | FALSE | added in V8 |

**PK:** `(job_id)`. **Constraint:** `historical_backfill_jobs_time_check`.
**Indexes:** `historical_backfill_jobs_token_created_idx` on `(instrument_token, created_at DESC)`;
`historical_backfill_jobs_state_updated_idx` on `(state, updated_at)`.

### `historical_chunk_executions`
*Added in V6; unique index added in V8.*

| Column | Type | Nullable | Default | Notes |
|---|---|---|---|---|
| `chunk_id` | UUID | NOT NULL | — | **PK** |
| `job_id` | UUID | NOT NULL | — | **FK** → `historical_backfill_jobs(job_id)` |
| `instrument_token` | BIGINT | NOT NULL | — | CHECK `> 0` |
| `chunk_start_time` | TIMESTAMPTZ | NOT NULL | — | |
| `chunk_end_time` | TIMESTAMPTZ | NOT NULL | — | CHECK `chunk_end_time >= chunk_start_time` |
| `candles_received` | INTEGER | NOT NULL | 0 | |
| `execution_duration_ms` | BIGINT | NOT NULL | 0 | |
| `status` | VARCHAR(32) | NOT NULL | — | |
| `failure_reason` | TEXT | NULL | — | |
| `executed_at` | TIMESTAMPTZ | NOT NULL | — | |

**PK:** `(chunk_id)`. **FK:** `job_id` → `historical_backfill_jobs(job_id)`.
**Unique index:** `historical_chunk_executions_job_window_uidx` on `(job_id, chunk_start_time, chunk_end_time)` (V8).
**Index:** `historical_chunk_executions_job_idx` on `(job_id, executed_at)`.

### `archive_manifests`
*Added in V6. Links a cold-archival run to its Iceberg table name and Garage/S3 object path (the earliest
Postgres↔data-lake bridge table in the schema).*

| Column | Type | Nullable | Default | Notes |
|---|---|---|---|---|
| `manifest_id` | UUID | NOT NULL | — | **PK** |
| `trading_date` | DATE | NOT NULL | — | |
| `target_table` | VARCHAR(128) | NOT NULL | — | Iceberg table name |
| `storage_uri` | TEXT | NOT NULL | — | Garage/S3 object path |
| `record_count` | BIGINT | NOT NULL | 0 | |
| `compressed_size_bytes` | BIGINT | NOT NULL | 0 | |
| `checksum_sha256` | VARCHAR(64) | NOT NULL | — | |
| `status` | VARCHAR(32) | NOT NULL | — | |
| `error_message` | TEXT | NULL | — | |
| `started_at` | TIMESTAMPTZ | NOT NULL | — | |
| `completed_at` | TIMESTAMPTZ | NULL | — | |

**PK:** `(manifest_id)`. **Index:** `archive_manifests_verified_lookup_idx` on `(trading_date, target_table)` —
partial, `WHERE status = 'VERIFIED'`.

---

## 12. Historical coverage ledger

### `historical_coverage_ledger`
*Added in [V14](../../src/main/resources/db/migration/V14__historical_coverage_ledger.sql); extended in
[V17](../../src/main/resources/db/migration/V17__coverage_ledger_job_lineage.sql) with job-completion lineage.*

| Column | Type | Nullable | Default | Notes |
|---|---|---|---|---|
| `instrument_token` | BIGINT | NOT NULL | — | part of **PK**; CHECK `> 0` |
| `trading_symbol` | TEXT | NOT NULL | — | |
| `timeframe` | VARCHAR(8) | NOT NULL | — | part of **PK** |
| `trading_date` | DATE | NOT NULL | — | part of **PK** |
| `is_derivative` | BOOLEAN | NOT NULL | FALSE | |
| `candle_count` | INTEGER | NOT NULL | 0 | |
| `expected_candle_count` | INTEGER | NOT NULL | 0 | |
| `status` | VARCHAR(16) | NOT NULL | — | CHECK `IN ('COMPLETE','PARTIAL','MISSING')` |
| `first_candle` | TIMESTAMPTZ | NULL | — | |
| `last_candle` | TIMESTAMPTZ | NULL | — | |
| `checked_at` | TIMESTAMPTZ | NOT NULL | — | |
| `source` | VARCHAR(16) | NOT NULL | `'SCHEDULED'` | added in V17; CHECK `IN ('SCHEDULED','JOB_COMPLETION')` |
| `source_job_id` | UUID | NULL | — | added in V17; not FK-constrained in SQL (job id reference is informational) |

**PK:** `(instrument_token, timeframe, trading_date)`.
**Indexes:** `historical_coverage_ledger_gap_idx` on `(trading_date, instrument_token)` — partial, `WHERE status
<> 'COMPLETE'`; `historical_coverage_ledger_checked_at_idx` on `(checked_at)`;
`historical_coverage_ledger_source_job_idx` on `(source_job_id)` — partial, `WHERE source_job_id IS NOT NULL` (V17).

---

## 13. Dataset manifest publication (outbox)

### `dataset_manifest_publications`
*Added in [V18](../../src/main/resources/db/migration/V18__dataset_manifest_publications.sql). Outbox table for
reliable Kafka publication of dataset-manifest events, independent of the processing job's own completion state.*

| Column | Type | Nullable | Default | Notes |
|---|---|---|---|---|
| `job_id` | UUID | NOT NULL | — | part of **PK** |
| `dataset_version` | INTEGER | NOT NULL | — | part of **PK** |
| `completeness_status` | VARCHAR(16) | NOT NULL | — | part of **PK**; CHECK `IN ('COMPLETE','PARTIAL','FAILED')` |
| `dataset_id` | VARCHAR(256) | NOT NULL | — | |
| `status` | VARCHAR(16) | NOT NULL | `'PENDING'` | CHECK `IN ('PENDING','PUBLISHED','FAILED')` |
| `attempt_count` | INTEGER | NOT NULL | 1 | |
| `last_error` | TEXT | NULL | — | |
| `created_at` | TIMESTAMPTZ | NOT NULL | `now()` | |
| `updated_at` | TIMESTAMPTZ | NOT NULL | `now()` | |

**PK:** `(job_id, dataset_version, completeness_status)`. **Index:**
`dataset_manifest_publications_retryable_idx` on `(updated_at)` — partial, `WHERE status <> 'PUBLISHED'`.

---

## 14. Research datasets, revisions & constituents

### `research_datasets`
*Added in [V19](../../src/main/resources/db/migration/V19__research_datasets.sql). A durable dataset **scope**
(instrument selection + timeframe set + provider scope) — does not itself carry data content or a date range.*

| Column | Type | Nullable | Default | Notes |
|---|---|---|---|---|
| `id` | UUID | NOT NULL | — | **PK** |
| `dataset_key` | VARCHAR(256) | NOT NULL, UNIQUE | — | deterministic hash of scope, for idempotent scope creation |
| `instrument_scope` | JSONB | NOT NULL | — | e.g. `{"segment":"NFO-OPT","underlying":"NIFTY"}` |
| `timeframe_set` | VARCHAR(64)[] | NOT NULL | — | e.g. `{1m,5m,15m,1d}` |
| `provider_scope` | VARCHAR(32) | NULL | — | NULL = canonical/any provider |
| `created_at` | TIMESTAMPTZ | NOT NULL | `now()` | |
| `latest_revision_number` | INTEGER | NOT NULL | 0 | CHECK `>= 0`; maintained transactionally alongside revision inserts |

**PK:** `(id)`. **Unique constraint:** `research_datasets_dataset_key_key` on `(dataset_key)`.
**Index:** `research_datasets_scope_idx` — GIN index on `(instrument_scope)`.

### `research_dataset_revisions`
*Added in [V21](../../src/main/resources/db/migration/V21__research_dataset_revisions.sql). One row per
generation run producing a materially new content revision; immutable once `status = 'PUBLISHED'`.*

| Column | Type | Nullable | Default | Notes |
|---|---|---|---|---|
| `id` | UUID | NOT NULL | — | **PK** |
| `research_dataset_id` | UUID | NOT NULL | — | **FK** → `research_datasets(id)` |
| `revision_number` | INTEGER | NOT NULL | — | CHECK `> 0` |
| `dataset_schema_version` | INTEGER | NOT NULL | — | |
| `covered_from` | TIMESTAMPTZ | NOT NULL | — | |
| `covered_to` | TIMESTAMPTZ | NOT NULL | — | CHECK `covered_to >= covered_from` |
| `completeness_status` | VARCHAR(16) | NOT NULL | — | CHECK `IN ('COMPLETE','PARTIAL')` |
| `output_content_hash` | VARCHAR(64) | NOT NULL | — | backs the no-op-refresh rule |
| `status` | VARCHAR(16) | NOT NULL | `'PENDING'` | CHECK `IN ('PENDING','PUBLISHED','SUPERSEDED')` |
| `produced_by_job_id` | UUID | NOT NULL | — | **FK** → `dataset_processing_jobs(id)` |
| `created_at` | TIMESTAMPTZ | NOT NULL | `now()` | |
| `published_at` | TIMESTAMPTZ | NULL | — | |

**PK:** `(id)`. **FKs:** `research_dataset_id` → `research_datasets(id)`; `produced_by_job_id` →
`dataset_processing_jobs(id)`.
**Unique constraint:** `research_dataset_revisions_revision_key` on `(research_dataset_id, revision_number)`.
**Index:** `research_dataset_revisions_dataset_status_idx` on `(research_dataset_id, status)`.

### `research_dataset_constituents`
*Added in [V22](../../src/main/resources/db/migration/V22__research_dataset_constituents.sql). Per
(instrument/timeframe/date) availability within a revision.*

| Column | Type | Nullable | Default | Notes |
|---|---|---|---|---|
| `id` | BIGSERIAL | NOT NULL | auto-increment | **PK** |
| `research_dataset_revision_id` | UUID | NOT NULL | — | **FK** → `research_dataset_revisions(id)` |
| `instrument_token` | BIGINT | NOT NULL | — | CHECK `> 0` |
| `canonical_instrument_id` | UUID | NOT NULL | — | no FK constraint in SQL |
| `timeframe` | VARCHAR(8) | NOT NULL | — | |
| `trading_date` | DATE | NOT NULL | — | |
| `availability_status` | VARCHAR(32) | NOT NULL | — | CHECK `IN ('AVAILABLE','MISSING_RECOVERABLE','UNAVAILABLE_PROVIDER_LIMITATION','UNKNOWN')` |
| `source_job_id` | UUID | NULL (conditionally required) | — | **FK** → `historical_backfill_jobs(job_id)`; CHECK requires NOT NULL when `availability_status IN ('AVAILABLE','MISSING_RECOVERABLE')` |
| `superseded_by_job_id` | UUID | NULL | — | audit trail only, no FK |
| `record_count` | INTEGER | NOT NULL | 0 | CHECK `>= 0` |

**PK:** `(id)`. **FKs:** `research_dataset_revision_id` → `research_dataset_revisions(id)`; `source_job_id` →
`historical_backfill_jobs(job_id)`.
**Unique constraint:** `research_dataset_constituents_key` on `(research_dataset_revision_id, instrument_token,
timeframe, trading_date)`.
**Index:** `research_dataset_constituents_instrument_date_idx` on `(instrument_token, trading_date)`.

### `research_dataset_revision_publications`
*Added in [V28](../../src/main/resources/db/migration/V28__research_dataset_revision_publications.sql). Outbox
table mirroring `dataset_manifest_publications`, for reliable Kafka publication of revision lifecycle events.*

| Column | Type | Nullable | Default | Notes |
|---|---|---|---|---|
| `research_dataset_revision_id` | UUID | NOT NULL | — | part of **PK**; **FK** → `research_dataset_revisions(id)` |
| `event_type` | VARCHAR(32) | NOT NULL | — | part of **PK**; CHECK `IN ('REVISION_PUBLISHED','REVISION_SUPERSEDED')` |
| `status` | VARCHAR(16) | NOT NULL | `'PENDING'` | CHECK `IN ('PENDING','PUBLISHED','FAILED')` |
| `attempt_count` | INTEGER | NOT NULL | 1 | |
| `last_error` | TEXT | NULL | — | |
| `created_at` | TIMESTAMPTZ | NOT NULL | `now()` | |
| `updated_at` | TIMESTAMPTZ | NOT NULL | `now()` | |

**PK:** `(research_dataset_revision_id, event_type)`. **FK:** `research_dataset_revision_id` →
`research_dataset_revisions(id)`. **Index:** `research_dataset_revision_publications_retry_idx` on `(status,
updated_at)`.

---

## 15. Dataset processing jobs & stale-partition reprocessing

### `dataset_processing_jobs`
*Added in [V20](../../src/main/resources/db/migration/V20__dataset_processing_jobs.sql); extended in
[V24](../../src/main/resources/db/migration/V24__phase52_correction_sequence_and_flink_orchestration.sql) with
Flink orchestration tracking.*

| Column | Type | Nullable | Default | Notes |
|---|---|---|---|---|
| `id` | UUID | NOT NULL | — | **PK** |
| `job_type` | VARCHAR(32) | NOT NULL | — | CHECK `IN ('TIMEFRAME_DERIVATION','CORRECTION_RECONCILIATION','COMPACTION_EXTENSION')` |
| `research_dataset_id` | UUID | NULL | — | **FK** → `research_datasets(id)`; nullable for jobs not tied to one dataset |
| `status` | VARCHAR(16) | NOT NULL | `'RUNNING'` | CHECK `IN ('RUNNING','COMPLETED','FAILED')` |
| `idempotency_key` | VARCHAR(256) | NOT NULL, UNIQUE | — | makes job start/retry idempotent |
| `started_at` | TIMESTAMPTZ | NOT NULL | `now()` | |
| `completed_at` | TIMESTAMPTZ | NULL | — | |
| `failure_reason` | TEXT | NULL | — | |
| `flink_job_id` | VARCHAR(64) | NULL | — | added in V24; set once submitted to the Flink session cluster |
| `produced_iceberg_snapshot_id` | BIGINT | NULL | — | added in V24; verifies a COMPLETED job's claimed output against a real Iceberg snapshot |

**PK:** `(id)`. **FK:** `research_dataset_id` → `research_datasets(id)`.
**Unique constraint:** `dataset_processing_jobs_idempotency_key_key`.
**Indexes:** `dataset_processing_jobs_type_status_idx` on `(job_type, status)`;
`dataset_processing_jobs_flink_job_id_idx` on `(flink_job_id)` — partial, `WHERE flink_job_id IS NOT NULL` (V24).
**Known gap:** 90-day retention of terminal rows is documented as intended (see
`docs/archive/service-1-phase5/DATABASE_AND_KAFKA_CONTRACTS.md` §6) but **no scheduler/migration implements it** — flagged
explicitly as a tracked gap in the V20 migration's own header comment.

### `stale_candle_partitions`
*Added in [V23](../../src/main/resources/db/migration/V23__stale_candle_partitions.sql). Ledger of
(instrument/date/timeframe) candle partitions invalidated by a late correction, awaiting reprocessing.*

| Column | Type | Nullable | Default | Notes |
|---|---|---|---|---|
| `instrument_token` | BIGINT | NOT NULL | — | part of **PK**; CHECK `> 0` |
| `trading_date` | DATE | NOT NULL | — | part of **PK** |
| `timeframe` | VARCHAR(8) | NOT NULL | — | part of **PK** |
| `first_marked_at` | TIMESTAMPTZ | NOT NULL | `now()` | |
| `last_marked_at` | TIMESTAMPTZ | NOT NULL | `now()` | |
| `correction_count` | INTEGER | NOT NULL | 1 | CHECK `> 0` |
| `status` | VARCHAR(32) | NOT NULL | `'PENDING_REPROCESS'` | CHECK `IN ('PENDING_REPROCESS','REPROCESSING','RECONCILED')` |
| `generation` | BIGINT | NOT NULL | 1 | CHECK `> 0`; bumped on every genuinely-distinct correction event |
| `claimed_generation` | BIGINT | NULL | — | generation value captured when a job claims the row |
| `last_correction_event_id` | VARCHAR(128) | NULL | — | most recently applied correction's idempotency key (superseded as the sole dedup mechanism by V26's ledger table) |
| `reconciled_at` | TIMESTAMPTZ | NULL | — | |
| `reconciled_by_job_id` | UUID | NULL | — | **FK** → `dataset_processing_jobs(id)` |

**PK:** `(instrument_token, trading_date, timeframe)`. **FK:** `reconciled_by_job_id` →
`dataset_processing_jobs(id)`. **Index:** `stale_candle_partitions_status_idx` on `(status)`.

### `stale_candle_partition_correction_events`
*Added in [V26](../../src/main/resources/db/migration/V26__stale_partition_correction_event_ledger.sql). Durable
per-partition ledger of every correction-event id seen, fixing a dedup gap where V23's single
`last_correction_event_id` column failed to detect non-consecutive redelivery (A, B, A).*

| Column | Type | Nullable | Default | Notes |
|---|---|---|---|---|
| `instrument_token` | BIGINT | NOT NULL | — | part of **PK** |
| `trading_date` | DATE | NOT NULL | — | part of **PK** |
| `timeframe` | VARCHAR(8) | NOT NULL | — | part of **PK** |
| `correction_event_id` | VARCHAR(128) | NOT NULL | — | part of **PK** |
| `received_at` | TIMESTAMPTZ | NOT NULL | `now()` | |

**PK:** `(instrument_token, trading_date, timeframe, correction_event_id)`. No FK to `stale_candle_partitions`
(same composite key shape, but kept independent per the migration's own comment, in case id-generation
conventions ever change). No secondary indexes.

### `stale_partition_reprocessing_jobs`
*Added in [V27](../../src/main/resources/db/migration/V27__stale_partition_reprocessing_jobs.sql). Links a
`dataset_processing_jobs` row back to the stale-partition key + generation it was claimed at; one row per
reprocessing **attempt** (not per partition), preserving a full audit trail.*

| Column | Type | Nullable | Default | Notes |
|---|---|---|---|---|
| `processing_job_id` | UUID | NOT NULL | — | **PK**; **FK** → `dataset_processing_jobs(id)` |
| `instrument_token` | BIGINT | NOT NULL | — | CHECK `> 0` |
| `trading_date` | DATE | NOT NULL | — | |
| `timeframe` | VARCHAR(8) | NOT NULL | — | |
| `claimed_generation` | BIGINT | NOT NULL | — | |
| `created_at` | TIMESTAMPTZ | NOT NULL | `now()` | |

**PK:** `(processing_job_id)`. **FK:** `processing_job_id` → `dataset_processing_jobs(id)`.
**Index:** `stale_partition_reprocessing_jobs_partition_idx` on `(instrument_token, trading_date, timeframe)`.

---

## 16. Export jobs

### `export_jobs`
*Added in [V29](../../src/main/resources/db/migration/V29__export_jobs.sql). Tracks asynchronous Parquet export
of a published research-dataset revision slice to Garage, with a presigned download URL.*

| Column | Type | Nullable | Default | Notes |
|---|---|---|---|---|
| `id` | UUID | NOT NULL | — | **PK** |
| `research_dataset_id` | UUID | NOT NULL | — | **FK** → `research_datasets(id)` |
| `research_dataset_revision_id` | UUID | NOT NULL | — | **FK** → `research_dataset_revisions(id)` |
| `canonical_instrument_id` | UUID | NOT NULL | — | no FK constraint in SQL |
| `timeframe` | VARCHAR(16) | NOT NULL | — | |
| `from_time` | TIMESTAMPTZ | NOT NULL | — | |
| `to_time` | TIMESTAMPTZ | NOT NULL | — | |
| `status` | VARCHAR(16) | NOT NULL | `'PENDING'` | CHECK `IN ('PENDING','RUNNING','COMPLETED','FAILED')` |
| `idempotency_key` | VARCHAR(128) | NOT NULL, UNIQUE | — | SHA-256-derived when caller omits one |
| `object_key` | VARCHAR(512) | NULL | — | Garage object key of the written Parquet file |
| `resolved_snapshot_id` | BIGINT | NULL | — | pinned Iceberg snapshot id used for the export |
| `row_count` | BIGINT | NULL | — | |
| `size_bytes` | BIGINT | NULL | — | |
| `truncated` | BOOLEAN | NULL | — | |
| `download_url` | TEXT | NULL | — | presigned Garage GET URL |
| `download_url_expires_at` | TIMESTAMPTZ | NULL | — | |
| `failure_reason` | TEXT | NULL | — | |
| `created_at` | TIMESTAMPTZ | NOT NULL | `now()` | |
| `started_at` | TIMESTAMPTZ | NULL | — | |
| `completed_at` | TIMESTAMPTZ | NULL | — | |

**PK:** `(id)`. **FKs:** `research_dataset_id` → `research_datasets(id)`; `research_dataset_revision_id` →
`research_dataset_revisions(id)`.
**Unique constraint:** on `idempotency_key`.
**Indexes:** `export_jobs_status_idx` on `(status, created_at)`; `export_jobs_revision_idx` on
`(research_dataset_revision_id)`.

---

## Known unclear/unenforced items (for the known-issues register)

- `instrument_master_versions.status` and `auth_session_tokens.status` have no `CHECK` constraint in SQL; their
  valid value sets are enforced only in application code (not verifiable from migrations alone).
- `active_subscriptions.source_provider`/`market_candles_1m.source_provider` default to the literal `'LIVE'`,
  which is inconsistent with its apparent purpose of holding a provider name (`KITE`/`DHAN`/`ANGEL_ONE`); the SQL
  alone does not explain this default.
- `research_dataset_constituents.canonical_instrument_id` and `export_jobs.canonical_instrument_id` are both
  `NOT NULL` UUID columns with **no FK** to `canonical_instruments` — referential integrity for these columns is
  enforced only in application code, not the database.
- `candle_correction_outbox.correction_id`'s relationship to `candle_corrections.id` is asserted only in a
  migration comment, not a foreign key, and the comment's own cross-reference (V8) does not match the table
  that actually defines `candle_corrections.id` (V2) — see [`DATABASE_ARCHITECTURE.md`](./DATABASE_ARCHITECTURE.md#5-known-issues--open-items-for-the-known-issues-register).
