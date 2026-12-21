# GitHub Copilot Instructions

This file configures GitHub Copilot (chat, code review, and coding-agent
contexts) for this repository. For complete, tool-neutral instructions
(which take precedence if anything here is inconsistent), see
[`../AGENTS.md`](../AGENTS.md).

## Before making any change
1. Read [`../docs/13-ai-enablement/PROJECT_CONTEXT.md`](../docs/13-ai-enablement/PROJECT_CONTEXT.md).
2. Read [`../docs/13-ai-enablement/CRITICAL_INVARIANTS.md`](../docs/13-ai-enablement/CRITICAL_INVARIANTS.md)
   and treat every item as a hard constraint.
3. Use [`../docs/13-ai-enablement/CODEBASE_NAVIGATION.md`](../docs/13-ai-enablement/CODEBASE_NAVIGATION.md)
   to find the right subsystem for the task.

## Hard constraints for this repository
- Service 1 only: never add pricing, Greeks, IV, forecasting, or feature
  engineering logic here (ADR-008).
- Database migrations are additive-only.
- Never fabricate, silently default, or silently reclassify market data.
- Never expose or commit credentials/secrets.
- Preserve provider provenance and point-in-time instrument identity
  resolution in any change touching ingestion/identity/persistence.

## Expected workflow for code changes
1. Inspect actual current source/config/tests before changing anything.
2. Check [`../docs/11-knowledge-base/KNOWN_ISSUES.md`](../docs/11-knowledge-base/KNOWN_ISSUES.md)
   for already-tracked context.
3. Make the change; run the relevant Maven test module(s).
4. Update directly affected documentation per
   [`../docs/13-ai-enablement/DOCUMENTATION_MAINTENANCE.md`](../docs/13-ai-enablement/DOCUMENTATION_MAINTENANCE.md).

## Full instruction set
See [`../AGENTS.md`](../AGENTS.md).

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
