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
