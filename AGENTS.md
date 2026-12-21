# AGENTS.md

This service is part of **Veryathis**. Develop from `C:\Users\vshls\Veryathis\Market-Broker-Data-Cluster` and publish through `origin` to [the primary GitHub repository](https://github.com/vishalsgite/Market-Broker-Data-Cluster). Keep owner-local configuration and evidence out of Git.

Primary, agent-neutral instructions for any AI coding agent working in this
repository. These instructions apply only to Service 1.

Use the [documentation index](docs/README.md) and [current release status](docs/01-overview/IMPLEMENTATION_STATUS.md#current-release-boundary) for the deployed contracts and open gates. The [single-underlying deployment policy](docs/09-operations/CONFIGURATION_REFERENCE.md#single-underlying-deployment) uses the opt-in NIFTY profile for current qualification. Keep the restricted manifest policy aligned with QFAE and preserve BANKNIFTY support, independent historical roles, and the gateway fence. Use manual authentication for owner-approved live tests.

The service's public identity is **Market Broker Data Cluster (MBDC)**
(renamed from "Market Data Service" upon final development-closure
acceptance — cosmetic rename only; see `CHANGELOG.md`). Java package
hierarchy (`com.marketdata`), database/schema names, Kafka topic names,
Redis keys, object-storage buckets, Iceberg namespaces, API paths, Docker
volume names and migration filenames are all
**unchanged** and remain the persistent integration contract.

## Read this first, every session
1. [`docs/13-ai-enablement/PROJECT_CONTEXT.md`](docs/13-ai-enablement/PROJECT_CONTEXT.md) — compact system overview.
2. [`docs/13-ai-enablement/CRITICAL_INVARIANTS.md`](docs/13-ai-enablement/CRITICAL_INVARIANTS.md) — rules you must never violate.
3. [`docs/01-overview/IMPLEMENTATION_STATUS.md`](docs/01-overview/IMPLEMENTATION_STATUS.md) — what is actually proven vs. assumed.

Then, for the specific task: [`docs/13-ai-enablement/AI_TASK_PLAYBOOK.md`](docs/13-ai-enablement/AI_TASK_PLAYBOOK.md)
and [`docs/13-ai-enablement/CODEBASE_NAVIGATION.md`](docs/13-ai-enablement/CODEBASE_NAVIGATION.md).

## Non-negotiable rules
- **Service boundaries**: never implement pricing, IV, Greeks, forecasting,
  feature engineering, or dataset/label generation (ML sense) in this
  repository — see [`docs/12-decisions/ADR-008-service-boundaries.md`](docs/12-decisions/ADR-008-service-boundaries.md).
  If a boundary change seems genuinely necessary, stop and produce a
  justification/migration/impact analysis before changing anything — do not
  change the boundary unilaterally.
- **Never fabricate or silently alter data** — see Critical Invariants 1-2.
- **Preserve provider provenance and point-in-time instrument identity** —
  Critical Invariants 3-5.
- **Database migrations are additive-only** — never edit an already-applied
  migration file; add a new one. See
  [`docs/05-data-platform/MIGRATION_HISTORY.md`](docs/05-data-platform/MIGRATION_HISTORY.md).
- **Do not claim something is "verified" or "tested" without running the
  actual test/benchmark.** Distinguish code-level verification from runtime
  verification explicitly, matching the convention in `IMPLEMENTATION_STATUS.md`.
- **Do not introduce a new observability/monitoring platform** — reuse the
  existing Micrometer infrastructure.
- **Never commit secrets.** Credentials belong only in untracked `.env` /
  secret managers.

## Before changing code
1. Inspect the actual current source — do not trust any document (including
   this one) over the real code if they conflict; fix the document instead.
2. Check [`docs/11-knowledge-base/KNOWN_ISSUES.md`](docs/11-knowledge-base/KNOWN_ISSUES.md)
   — the problem you're investigating may already be tracked with root
   cause and recommended remediation.
3. Check [`docs/13-ai-enablement/CHANGE_IMPACT_GUIDE.md`](docs/13-ai-enablement/CHANGE_IMPACT_GUIDE.md)
   for what else your change may affect.

## After changing code
1. Run the relevant tests (`mvn test` for the main module,
   `mvn -f flink-datalake/pom.xml test` for the standalone data-lake module) — see
   [`docs/08-testing/TESTING_STRATEGY.md`](docs/08-testing/TESTING_STRATEGY.md).
2. Update directly affected documentation — see
   [`docs/13-ai-enablement/DOCUMENTATION_MAINTENANCE.md`](docs/13-ai-enablement/DOCUMENTATION_MAINTENANCE.md).
3. If you discovered a new defect you are not fixing now, log it in
   `KNOWN_ISSUES.md` with a new `KI-NN` ID — do not leave it undocumented.

## Build commands

```powershell
mvn test                              # main module unit + Postgres-backed tests
mvn -f flink-datalake/pom.xml test      # standalone data-lake module
mvn -f flink-datalake/pom.xml package -DskipTests   # build the Flink job jar
docker compose up -d postgres redis kafka
```

See [`docs/09-operations/RUNBOOKS.md`](docs/09-operations/RUNBOOKS.md) for
full startup procedures.

## Tool/agent-specific notes
Other AI tool instruction files in this repo
([`CLAUDE.md`](CLAUDE.md), [`.github/copilot-instructions.md`](.github/copilot-instructions.md))
should be kept consistent with this file — update all three together when
core instructions change, rather than letting them diverge.

## Owner workflow for MBDC

Develop and publish verified changes directly on `main` at `origin`. Fetch first, reconcile
divergence and preserve owner edits. Use fast-forward-only updates for a clean local
branch behind the remote. Stop on concurrent changes, protection or authentication
failures. Never create a development branch or pull request, publish to the former
development branch, rewrite history, force-push or bypass hooks. Keep credentials and
local operational data out of Git. Inspect an explicit staging inventory, run the
applicable isolated verification gates, document residual risks and publish sanitized
review evidence under `docs/verification/`. Fetch again to verify the published commit.
This workflow grants no deployment, broker or database authorization.
