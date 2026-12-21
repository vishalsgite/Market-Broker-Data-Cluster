# CLAUDE.md

This file provides Claude-specific guidance. For complete, tool-neutral
instructions (which take precedence if anything here is inconsistent), see
[`AGENTS.md`](AGENTS.md).

## Quick orientation
- Read [`docs/13-ai-enablement/PROJECT_CONTEXT.md`](docs/13-ai-enablement/PROJECT_CONTEXT.md)
  before making changes.
- Read [`docs/13-ai-enablement/CRITICAL_INVARIANTS.md`](docs/13-ai-enablement/CRITICAL_INVARIANTS.md)
  — treat these as hard constraints, not suggestions.
- Use [`docs/13-ai-enablement/CODEBASE_NAVIGATION.md`](docs/13-ai-enablement/CODEBASE_NAVIGATION.md)
  as a task-to-file lookup table rather than exploring blindly.

## Working style expected in this repository
- Ground every factual claim about the system in actually-inspected source,
  config, or test/runtime evidence — never in assumption or prior
  documentation alone.
- Prefer the smallest correct change; this is a production financial-data
  system, not a greenfield project — see
  [`docs/13-ai-enablement/AI_TASK_PLAYBOOK.md`](docs/13-ai-enablement/AI_TASK_PLAYBOOK.md)
  for task-type-specific guidance.
- Service boundaries are enforced, not advisory — see
  [`docs/12-decisions/ADR-008-service-boundaries.md`](docs/12-decisions/ADR-008-service-boundaries.md).

## Full instruction set
See [`AGENTS.md`](AGENTS.md) for the complete rule set (non-negotiable
rules, before/after-change checklists, build commands).

This service is part of **Veryathis**. Develop from `C:\Users\vshls\Veryathis\Market-Broker-Data-Cluster` and publish through `origin` to [the primary GitHub repository](https://github.com/vishalsgite/Market-Broker-Data-Cluster). Keep owner-local configuration and evidence out of Git.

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
