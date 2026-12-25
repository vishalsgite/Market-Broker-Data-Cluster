# VYT-E2E-09 | Broker session integration

**Offline scope** | PASS for the exercised integration. Live rollout and general production readiness remain unqualified. Only synthetic credentials, isolated endpoints and disposable stores were used.

The reviewed MBDC baseline was `c37a91daa90e9f35d00cd30fa8476e89d3523938` with 1,182 inputs and [Phase 8 R1](../VYT-E2E-08-R1/01-IMPLEMENTATION-AND-VERDICT.md) hash `6c9c14f93d9316bd000a2aec854086541fbc53f9824f1cabe4eafa36d20b0f21`. BSS started at `0e650e4fbe1fa72a6f28433f3ee3e44f31c89f40`. Compatible application commits are [BSS](https://github.com/vishalsgite/broker-session-service/commit/02c7921f427627d200899819b64c7b5059586708) and [MBDC](https://github.com/vishalsgite/Market-Broker-Data-Cluster/commit/fb1bf416c297cde3eeb837dbbd7eb052e786e3d8).

## Authority and rollout

Deploy [BSS V2](https://github.com/vishalsgite/broker-session-service/blob/main/docs/VERIFICATION.md) first. Kite keeps its v1 contract. Run the same jar separately for Dhan. Pin distinct provider, account, application, bearer, PostgreSQL schema and allocation. Enable [MBDC managed mode](../../09-operations/CONFIGURATION_REFERENCE.md#vyt-e2e-09-managed-sessions) only after validating scope and allocation. No MBDC migration, Kafka schema change or change to analytical eligibility.

* `DhanAuthServiceImpl` follows an independent `HttpBrokerSessionClient`. No managed-to-static fallback. Expiry, validation age, outage bounds and withdrawal limit use. Polling means changes propagate after detection, without an atomic cross-service cutover.
* `DhanGateway`, `DhanWebSocketConnectionManager`, `DhanSpecialists` and `DhanRest` fence retired work. Keep old transports charged until confirmed closure. Rebuild the roster under the new grant with fresh spot evidence. The SQL ROSTER record links the session UUID and generation to the master retained in receipt and delivery evidence. Recovery does not require replacing an old delivery's identity.
* Fixed and rolling clients use `DhanHistoricalSession` to pin one grant across a request. Discard retired responses and retry the logical request. Historical authority still requires the dated master and mapping evidence. Authentication restores no missing trades.

## Reproduction

Use JDK 21, the cached dependencies and disposable Docker infrastructure from the prior gated run. Build BSS with `mvn -o -B clean verify`. Copy its packaged jar to a fresh isolated path. In MBDC run the following with the absolute jar path. The additional property enables the packaged tests, including both processes in the hybrid case.

```powershell
mvn -o "-DargLine=-Dapi.version=1.44 -Djava.net.preferIPv4Stack=true -Duser.timezone=UTC" `
  "-Dmbdc.recovery.kafka-test=true" "-Disolated.test.infrastructure=true" `
  "-Dphase9.bss=C:/fixture/bss.jar" clean verify
```

The clean verify process exited 0. All 1,378 tests in 224 suites passed with zero errors, skips or empty suites. Comparison by class, method and occurrence found every prior 1,373 test occurrence and five additions. These are the two ManagedSessionsTest cases below, the managed rotation and history cases and `DhanAuthServiceImplTest.managedBindingsRejectStaticFallbackAndUnapprovedTransports`. The existing hybrid test ran with both BSS processes.

Using the [Phase 8 fingerprint procedure](../VYT-E2E-08/01-IMPLEMENTATION-AND-VERDICT.md), 1,185 build inputs matched the committed implementation and the packaged rehearsal, SHA-256 `56216e6ae7d662f36fb18ed3eaf886fd7f29e12b7c389dc6dc6cda04bea04c93`. Test inventory SHA-256 `90b49850da18da67bf122ebe70dcc9cbe4283d297899a2b4f8afde932ff401df`. Focused repeats are excluded. Retained separately from Phase 8 R1 are 127 Rust and 115 Flink passes. All 41 Rust and 60 Flink inputs matched. No native, archive, IPC or broker observation wire contract changed.

## What ran

| Production boundary and fixture | Observations |
|---|---|
| `ManagedSessionsTest.manualGenerationScopeAndRestart` and `authorizedConsent` | Packaged BSS and PostgreSQL. Client mismatch, expiry, rejection, unknown outcome, wrong role and history socket denial. Outage initially used the bounded cache then withheld. Restart preserved the UUID. Generation 2 advanced the revision and survived a generation 1 report. Local withdrawal stopped use. |
| `DhanAcquisitionTest.managedSessionChangesWhileObservationsAwaitPublication` | Before rotation the SQL outbox held unpublished observations. After rotation two dispatches gave 27 distinct committed records matching SQL by delivery ID and JSON, no duplicates and zero pending. Delayed HTTP success and 401 plus old feed and specialist callbacks were fenced. No 999 overwrite. FULL prices 100.25 and 112.50, LTQ 2, ATP 99.5, volume 21000, zero OI. Chain CE and PE deltas 0.53 and ?0.43 with raw response linkage. New roster and session, four restored channels and reconnect after peer close. |
| `HybridGatewayTest.simultaneousFeedsPublishSeparateReferenceEvidence` | Spring MBDC, two separate packaged BSS processes, real TimescaleDB, Redis and Kafka, synthetic broker transports. At the final checkpoint all 8 Kite and 19 Dhan IDs matched SQL and 27 distinct committed topic, partition and offset coordinates. Three Dhan v2 records retained fifth bid quantity 4294967295. Earlier 19, 22 and 23 record checks are subsets. Future trade withheld, valid 102, delayed trade retained 102, equal-time replacement 103, receipt-based OI independent. Six original Kite candles and no Dhan analytical promotion. Dhan withdrawal preserved Kite price. |
| `DhanHistoricalClientTest.managedHistoryPinsOneGenerationAcrossFixedAndRollingRequests` | Loopback fixed intraday, daily and relative rolling requests. Rotation rejected a retired result. Re-fetch preserved close 11 and OI 123, rolling zero OI and IV 12.34. No live socket allocation. |

The two delivery fixtures have independent populations. Retries and repeated consumer scans do not add business effects. Interrupted coverage remains unresolved, including the prior 236 coordinates and separate three memory obligations. No inference of continuous market coverage, real broker acceptance or downstream consumption.

Focused development exposed missing history transport context, misclassification of terminal authentication failure and a test timeout shorter than fixture setup. Corrected the context and rejection handling, separated the outage test from the long rotation setup, fixed a test compilation import and reran the affected tests.

## Remaining qualification

Test operator consent and profile identity, actual validity format, Dhan Pro products, combined socket entitlements, TLS and redaction in the approved environment. Exercise real disconnect, reconnect and remote closure before granting production authority. Confirm retained master material and existing external consumer contracts separately. The Sentinel fixture exercises a contract only. No QFAE, GMIE or Sentinel deployment was tested.
