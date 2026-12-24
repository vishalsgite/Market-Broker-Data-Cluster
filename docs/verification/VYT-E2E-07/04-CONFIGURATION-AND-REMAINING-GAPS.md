# Operator and consumer handoff

## One gateway, no default activation

Use V64 with the [Phase 6 history prerequisites](../VYT-E2E-06/04-REMAINING-GAPS-AND-HANDOFF.md). Defaults retain Kite. Dhan alone still uses its [dedicated gateway configuration](../VYT-E2E-DHAN-03/03-CONFIGURATION-AND-ACTIVATION.md). No broker or entitlement was activated in this phase.

1. For a separately approved dual installation, use the [hybrid-reference candidate profile](../../../src/main/resources/application-hybrid-reference.yml). It selects the NIFTY universe and configures six reference rules. It grants no permission to start a feed. Keep one GATEWAY and the existing distributed registration. Use the approved single-underlying manifest deployment unchanged where required. That restricted manifest only authorizes Kite. Combining it with Dhan remains a startup error. Never turn off the fence to pass startup.
2. Keep `MBDC_LIVE_SELECTION=KITE`, native forwarding and other live providers off. Provision the Kite API key and a usable BSS account, owner, application and consumer grant with a socket allocation. Configure the existing service API bearer through secrets. Provide `DHAN_CLIENT_ID` and `DHAN_ACCESS_TOKEN` separately. Replace rejected static credentials under operator control. Dhan does not borrow a Kite session.
3. Set `marketdata.provider.dhan.pro` per the linked [roster example](../VYT-E2E-DHAN-03/03-CONFIGURATION-AND-ACTIVATION.md). Supply exact Dhan spot and context aliases, constituent version and symbols, futures and expiry counts, ATM wings, product list and dedicated symbol priorities. Confirm listing equivalence, aliases, units, clocks and entitlements before approving the policy. Use FULL for five levels and ticker for indices through the existing split. Provision the existing observation topic and `DHAN_WIDE_DEPTH_TOPIC` (default `mbdc.dhan.observations.v2`). Wide ordinary packets use schema 2 and `side-u32` exclusively. Consumers needing all observations must subscribe to both and retain delivery IDs. Normal schema 1 stays on the original topic.
4. Set distinct `MBDC_HYBRID_POLICY` and non-secret `MBDC_HYBRID_APPROVAL` evidence references. Change the version for any change of grant or roster. Set `MBDC_HYBRID_FRESHNESS` and `MBDC_HYBRID_DELAY` after review. In a higher-priority configuration **replace the complete rules list** to change roles. Each group appears once. One possible futures entry is `{group: FUTURE, price: KITE, volume: KITE, oi: DHAN, day: KITE, depth: ASSIGNED, freshness: PT15S, price-fallback: true}`. Omitted optional fields grant nothing. Use KITE5 or DHAN5 for one ordinary book, ASSIGNED for configured Dhan 20/200 symbols, NONE otherwise. Spot and context have no depth or auto-switch. The evidence reference records an operator decision. It cannot attest a provider account.
5. Only under separate live approval set both `DHAN_LIVE_FEED_ENABLED=true` and `MBDC_HYBRID_ENABLED=true`. Check the owner, mapping activation, Dhan roster, per-source coverage and current subscription health separately. Stop on disagreement about terms, missing authority, stale sides or unexplained counter decreases. Keep all raw evidence. Disable hybrid and Dhan together on rollback, preserve V64 and outstanding outbox rows, and fence the old owner before any replacement.

## Authenticated consumption

All paths below are under `/api/v1/hybrid`. POST `/current/{kiteToken}?canonical={kiteUUID}` records a decision on demand. Check currentPriceEligible, individual selected groups, their expiresAt, withheld reasons and comparison. No decision is a trade. Switching is evaluated on reads. Use GET `/decisions/{id}` for the original recorded selection and policy, always outside current eligibility. GET `/dhan/{dhanUUID}/{product}?after=0&limit=100` pages Dhan acquisition evidence by admission. GET `/context/{product}` takes the same cursor for NEWS or MOVERS. GET `/fixed/{token}?canonical={uuid}&interval=MINUTE&start={UTC-instant}&requireOi=true` reads retained fixed-source buckets. An optional replay event UUID pins the original provider. No endpoint promises client access to the complete exchange tape.

- [QFAE decoder](https://github.com/vishalsgite/Quantitative-Financial-Analytics-Engine/blob/7031f001a1f75923cbd139f1b599b1cdd34fff54/src/main/java/com/qfae/ingestion/shadow/MbdcObservationDecoder.java) expects the existing metadata/payload envelope. Keep the legacy stream. Adoption of references or chains requires separate schemas, eligibility, time and unit handling. QFAE owns independent valuation.
- [GMIE broker input](https://github.com/vishalsgite/global-market-intelligence-engine/blob/ef9d56e7c8077eb0b8c906c9539cf8ec5ccd2365/src/main/java/com/zerored/gmie/integration/MbdcBrokerInput.java) requires its own grant, provider scope, validation and cursor handling. Headlines and company evidence need GMIE interpretation.
- [Sentinel](https://github.com/vishalsgite/nifty50-sentinel/blob/525390de12d909c1f88e024b095fd174f7618986/src/main/java/com/zerored/sentinel/market/MarketData.java) retains membership and listing authority. Do not infer historical membership from a configured roster. [BSS](https://github.com/vishalsgite/broker-session-service/blob/0e650e4fbe1fa72a6f28433f3ee3e44f31c89f40/src/main/java/com/marketdata/bss/SessionController.java) remains the Kite session authority. These repositories were inspected read-only.

## Fixed charts and batch approvals

V64 operators can prepare multiple dates from sealed Dhan runs. For each candidate require exactly one proven binding and an independent evidence reference. Keep activation, instrument_token, dhan_run, exchange_segment, security_id, dhan_instrument, valid_from and valid_to. Narrow boundaries to the proven interval, use explicit ISO offsets with at most six fractional digits and supply evidence_ref. Combine approved instructions into a JSON array. Use bound parameters.

```sql
SELECT * FROM prepare_dhan_charts(:sealed_run);
SELECT import_dhan_charts(:instructions::jsonb);
-- Authorized operator only, after dry-run review
SELECT import_dhan_charts(:instructions::jsonb, true);
```

Public execution of import is revoked. Retain input, operator approval, returned row diagnostics and the sealed records. Dry run and any rejection roll back the entire batch. Use bounded batches since approval writers serialize. This removes manual row insertion. It grants no blanket approval.

DhanHistoricalClient.fetchDaily requires local midnight boundaries in the approved request zone. A daily archive bucket spans the civil date under the current contract. A session-only mapping can cover a contained intraday request. It cannot justify midnight or an intervening gap. Split requests only at proven boundaries. No inferred coverage of expired fixed options, exchange holidays or missing dates.

## Remaining gates

Confirm actual feed entitlements, exchange and class availability, production master aliases, supported packet shapes and day-close units, LTT interpretation, real sequence and side replacement semantics, account budgets, chain and CAS payloads, reconnect behaviour and credential rotation. Require a dual-qualified restricted manifest and consumer adoption before such a deployment. Historical assignments still need retained masters and external evidence. KI-106 pre-commit gaps, KI-104 native Kafka timing and earlier unresolved incidents remain open. Neither broker comparison nor replay certifies continuity. No downstream, crash-window, sustained throughput or live acceptance is claimed.
