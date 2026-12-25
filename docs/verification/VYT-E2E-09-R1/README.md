# VYT-E2E-09-R1 | Dhan retirement and data entitlement

**PASS for the tested offline scope.** [MBDC implementation](https://github.com/vishalsgite/Market-Broker-Data-Cluster/commit/c17a374220f51c7de539cb2ab8f561373aece918) follows [Phase 9](../VYT-E2E-09/README.md) at `812c2b42c6646de65969a845731a2d03779de322`. The 1,185 baseline inputs matched SHA-256 `56216e6ae7d662f36fb18ed3eaf886fd7f29e12b7c389dc6dc6cda04bea04c93`. [BSS](https://github.com/vishalsgite/broker-session-service/commit/bda411d2091f7c61105bc6b8afad8f5b60342911) stayed unchanged. The isolated fixture reused its packaged application, SHA-256 `fc681132e75a2a24919fc014e9e5cdd50c97ca21ced283303753bb1c72611068`.

## Peer close and ownership

[DhanRetirementTest](../../../src/test/java/com/marketdata/connectivity/websocket/DhanRetirementTest.java) connects the production Java 21 WebSocket client to a loopback peer. A controlled BSS grant and gateway isolate the actual listener and one-slot DhanAuthServiceImpl. Each peer writes its queued frames and close together. The test fails if the permit has not drained after 3.7 seconds, even if a subsequent diagnostic receive request releases it.

| Traffic before peer close | Unchanged production | Corrected |
|---|---|---|
| Direct, binary | 2/2 drained | 2/2 |
| Ping, Pong, Text | 0/3, one extra request released each | 3/3 |
| Fragmented text and binary with controls, mixed queue, delayed close, provider 800 followed by controls | 0/4 | 4/4 |
| Superseded handshake with direct close or text then close | 0/2 | 2/2 |

[DhanWebSocketFrameListener](../../../src/main/java/com/marketdata/connectivity/websocket/DhanWebSocketFrameListener.java) replaces the one [receive credit](https://docs.oracle.com/en/java/javase/21/docs/api/java.net.http/java/net/http/WebSocket.html) consumed by each retired callback. It bypasses heartbeat and financial handling. JavaNetDhanWebSocketClient also used to abort a superseded managed handshake before confirmation. It now refuses installation and lets the listener finish closure. A 250 ms close timeout left the slot charged. All 11 corrected cases drained without help and allowed the next reservation.

The separate [DhanAcquisitionTest](../../../src/test/java/com/marketdata/dhan/DhanAcquisitionTest.java) uses packaged BSS, PostgreSQL, Kafka and simulated broker callbacks. In `managedSessionChangesWhileObservationsAwaitPublication`, generation 2 waited in TRANSPORT_CLOSURE_PENDING. Ordinary, 200-level, 20-level and CAS each replenished three credits for Ping, Pong and Text. Duplicate closes did not drain the allocation early. Only four distinct confirmations freed four slots. The next gateway cycle installed a new master and four approved transports without restart. A further manual reconnect waited for its own confirmation. Market coverage remained unresolved.

## Binary feed disconnect

The pre-fix binary parser test classified 806 as authentication failure. A separate pre-fix run had 11 failures in 13 cases including the nine transport failures above. STATIC ordinary and managed 20-level both reported `rejected=806 usable=false`. After correction those cases and managed ordinary reported `rejected=0 usable=true`. The affected Data API remained blocked.

| Reason | Action |
|---|---|
| 800, unknown control 999 | Existing transient or unclassified retry handling |
| 804, 805 | Suspend for instrument or connection limits |
| 806 | Suspend account data access in the receiving MBDC process. Keep the BSS generation ACTIVE |
| 807, 808 through 810 | Reject only the current credential for expiry, invalid credential or identity |

The [Dhan annexure](https://docs.dhanhq.co/api/v2/annexure), [vendor error reference](https://github.com/dhan-oss/dhanhq-skills/blob/main/skills/dhanhq/references/error-codes.md), [ordinary SDK](https://github.com/dhan-oss/DhanHQ-py/blob/main/src/dhanhq/marketfeed.py) and [depth SDK](https://github.com/dhan-oss/DhanHQ-py/blob/main/src/dhanhq/fulldepth.py) were reviewed on 2026-12-25 IST. Differences in the wording for 808/809 do not change the rejection decision.

DhanFeedDisconnect, DhanWebSocketConnectionManager and DhanSpecialists distinguish entitlement from login. DhanAuthServiceImpl records 806 only for the active session. Code 807 stopped credential use until generation 2. Stale denials had no effect. After a current 806 even generation 3, master refresh and forced reconnect could not restore data access. DhanRest and DhanHistoricalSession block data requests, including fixed and rolling history. [Operator recovery](../../09-operations/CONFIGURATION_REFERENCE.md#dhan-entitlement-denial) requires external entitlement confirmation and a controlled restart. This process-local block does not propagate to separately deployed consumers.

## Rotation reconciliation

[DhanRotationInputs](../../../src/test/java/com/marketdata/dhan/DhanRotationInputs.java) specifies the request set, symbols, products, payloads, ranks and expected delivery suffixes. It captures runtime UUIDs and exact receipt times before SQL, checks socket source identity, and uses the pinned roster for canonical IDs and versions. Two SQL roster records tie the distinct masters to the original BSS sessions. SQL and committed Kafka delivery sets must each match fixture expectations.

| Population | Observed |
|---|---|
| Accepted inputs | 4 binary frames + 20 valid REST responses. The latter retain 20 private originals and produce 23 Kafka records |
| Publishable | 25 durable generation 1 records pending at rotation, then 2 new generation 2 records |
| Two dispatch passes | All 25 previously pending records published, 27 unique committed records, 0 pending, missing, unexpected, unequal or duplicate |
| Excluded | 4 quarantined REST responses, 5 retired binary callbacks and 2 delayed HTTP responses (200 and 401) |
| Separate denial controls | 3 acquisition scenarios with one 806 evidence row each. No new denied market rows. No pending acknowledgements |

Both FULLs retained LTQ 2, ATP 99.5, volume 21,000, explicit OI 0 and five ranks on each side. Price changed from 100.25 to 112.50 and a retired 999 could not replace it. All 200 bid and 20 ask ranks, CE/PE identity, sparse call, IV and provider Greeks including deltas 0.53 and -0.43 were checked. No Dhan analytical promotion.

Separately, HybridGatewayTest reconciled 8 Kite and 19 Dhan committed deliveries with six initial Kite archive intents and zero Dhan. After 806, Kite price remained selected and Dhan OI became unavailable. The later disconnect acknowledgment was checked separately from those 27 consumer reads.

## Reproduction and release boundary

Use JDK 21, cached Maven dependencies, isolated Docker infrastructure and the packaged Phase 9 BSS jar. Use a clean test environment with synthetic identities only.

```powershell
mvn -o "-DargLine=-Dapi.version=1.44 -Djava.net.preferIPv4Stack=true -Duser.timezone=UTC" `
  "-Dmbdc.recovery.kafka-test=true" "-Disolated.test.infrastructure=true" `
  "-Dphase9.bss=<absolute-path-to-bss.jar>" clean verify
```

The focused run of DhanRetirementTest, the three acquisition scenarios and HybridGatewayTest passed 16/16. The subsequent clean verify passed **1,392 tests in 225 suites** with zero failures, errors, skips or empty suites. Phase 9 had 1,378 occurrences. Exactly 1,377 retained their Surefire names. The same HybridGatewayTest method gained an injected DhanAuthService parameter and additional assertions. All prior checks remain. The 14 additions comprise 12 retirement and reason tests plus staticOrdinaryEntitlementDenial and managedDepthEntitlementDenial. Focused runs are excluded from this count.

* [Build fingerprint procedure](../VYT-E2E-08/01-IMPLEMENTATION-AND-VERDICT.md) yielded `5f8bd1c43ab645c9d8bb2b7a9087a2ebc194933db988a98e21cad6b86fdfda77` for 1,187 inputs in both runs. Sorted class, test name and occurrence count (tab-separated, LF) yielded SHA-256 `ad1ebbe14993b55d6138749b8105a2bc78e13e4321c2ed676ebf61d5a68cb854`.
* Retained only from Phase 9 and earlier qualification are 127 Rust and 115 Flink passes. All 41 and 60 inputs respectively matched. No native, wire or archive contracts changed. [Standalone BSS tests and upgrade](https://github.com/vishalsgite/broker-session-service/blob/bda411d2091f7c61105bc6b8afad8f5b60342911/docs/VERIFICATION.md) were also retained. MBDC ran the packaged BSS integration afresh.

Controlled live qualification still requires independent acceptance, owner authorization, manual login, proven product entitlement, approved account limits and real peer closure checks. Never release ambiguous transports based on timeout. Authentication and resubscription cannot repair missing observations.
