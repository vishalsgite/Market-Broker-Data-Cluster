# MBDC handover

Use the [December 16 qualification](../01-overview/NIFTY_F4_F4R_QUALIFICATION.md) before the historical December 15 advice below. The owner froze MBDC development. Offline upstream-contract work can use entitled or synthetic inputs at verified retained coordinates. The affected December 16 Kafka epoch and the current QFAE private outputs have no new authoritative live release.

MBDC owns provider connectivity, canonical instruments, live and historical normalization, candles, corrections and delivery. The current qualification scope is NIFTY 50, its configured futures and options, and India VIX. NIFTY and BANKNIFTY use the same implementation. BANKNIFTY activation is deferred. QFAE and the initial Service 3 integration are NIFTY-first, with separate authority gates.

Start with the [current release status](../01-overview/IMPLEMENTATION_STATUS.md) and [repository instructions](../../AGENTS.md). For the next controlled session use the [shared operator runbook](https://github.com/vishalsgite/Quantitative-Financial-Analytics-Engine/blob/main/docs/09-operations/CONFIGURATION_REFERENCE.md#controlled-nifty-market-data-test). Keep the controlled scope pinned with the same policy and manifest bytes in both services. Provider login remains manual and owner-authorized. When launching a JAR directly, bind the operator-supplied token with the same Spring property used by Compose. A successful socket handshake starts the liveness timer without counting as a market observation. Keep credentials, live manifests and raw data outside Git.

- **Startup.** Follow [configuration](../09-operations/CONFIGURATION_REFERENCE.md#single-underlying-deployment). Both a stored active master and a cold Kite CSV download load the resolver during bootstrap. Startup notifications reach the canonical mapping listener after Spring registers listeners. Mapping work remains asynchronous. Confirm persisted canonical coverage before preparing the shared manifest.
- **Data path.** Trace `WebSocketFrameListener`, `MarketDataIngestionService`, `IngestionWorker`, `KiteBinaryPacketDecoder`, `MarketDataNormalizationServiceImpl`, the Kafka publisher and TimescaleDB writer. Subscription command state and qualified exchange-wire observations are separate. The [downstream integration contract](../06-api-contracts/DOWNSTREAM_INTEGRATION_CONTRACT.md) owns compatibility and correction evidence.
- **Recovery.** Use the [gateway fencing procedure](../09-operations/RUNBOOKS.md#single-live-gateway-and-historical-replicas). Verify the former gateway is fenced before a replacement claim. Keep existing Kafka offsets, database state and spool paths. Verify fresh eligible results in QFAE as well as revived connections.
- **Verification.** Java 21 and Maven are the standard. Run focused tests after a targeted change. Run main and Flink tests sequentially for release qualification, with disposable infrastructure. On Windows copy the built JAR before starting a fixture process to keep the Maven output unlocked.
- **Resume.** Use the published revisions, Git status and the active QFAE execution-tracker entry. Retain prior test counts and fixture boundaries. Continue from the first unverified obligation.

The 15 December live run verified pinned FULL delivery, normalized-tick persistence and same-gateway reconnection. Before repeating live qualification, use the [3L execution evidence](https://github.com/vishalsgite/Quantitative-Financial-Analytics-Engine/blob/main/docs/11-roadmap/EXECUTION_TRACKER.md#prompt-102b2b3l-live-qualification) and confirm the Kafka data path. Preserve the existing broker container and its observations. The confirmed candle correction gap blocks complete qualification.

Prior implementation reports and datasets remain [archived](../archive/README.md). Live and historical ownership stay independent.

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
