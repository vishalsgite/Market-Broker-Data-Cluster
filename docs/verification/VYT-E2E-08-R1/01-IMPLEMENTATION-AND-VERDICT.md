# VYT-E2E-08-R1 | Dhan price eligibility and financial field readback

**PASS for the targeted offline correction. PARTIAL for standalone qualification.** The gateway retained the packets but withheld valid prices. Selected Dhan references still confer no trade, candle or general analytics grant. [Field checks](02-FINANCIAL-FIELDS.csv) record the values and boundaries exercised.

Reviewed [Phase 8](../VYT-E2E-08/01-IMPLEMENTATION-AND-VERDICT.md) publication `4856e79b06573e9e2cb6005bdd5d0e62c84992c9` and parent `36fb55fecd7dd5bdb6259c6dc61fe523b7840ccf` were on main. Local and fetched main matched with a clean tree. [R1 implementation](https://github.com/vishalsgite/Market-Broker-Data-Cluster/commit/83dfcaf71ef4c79680285cb6b287184bd75b6f19) changes two production classes and four test files. No migration, policy, wire schema or configuration change.

## E08-R1-01

The database kept the greatest last trade plus the latest receipt per shape. Java chose the greatest trade before checking whether it could have been observed at its own receipt. An impossible high timestamp occupied the price slot even after another FULL packet arrived. It could also push the valid price out of the query result when a delayed FULL followed.

* [HybridSources.dhan](../../../src/main/java/com/marketdata/dhan/HybridSources.java) ranks credible last trades before retaining the price candidate. Dhan sends whole seconds. Comparing those seconds to the original capture seconds avoids rounding the receipt up at the PostgreSQL microsecond boundary. The most recent receipt per shape and the quarantine, connection, subscription, owner and mapping filters remain in force.
* [HybridSelection.find](../../../src/main/java/com/marketdata/dhan/HybridSelection.java) checks knowledge and the original receipt before taking the Dhan price maximum. A tied impossible time cannot win. A credible trade still faces the existing freshness, position, financial validity and state checks. Receipt-only OI, volume, day and book selection remain separate. Raw bytes and earlier decisions stay unchanged.

| Reproduction | Reviewed code | Corrected |
|---|---|---|
| A, FULL 100 at +1 with last trade +3 | +2 withheld with CLOCK_UNAVAILABLE_OR_STALE, +3 returned 103 | +2 returned 102, +3 returned 103 |
| B, FULL 100 at +1 with last trade +61 | 59 of 60 valid prices withheld, ending at 161 | 60 of 60 selected with correct delivery, ending at 161 |
| Spring current reference with prior 100.50, impossible 100, valid 102, delayed 98, same-trade-time 103 | Valid, delayed and equal-time reads all withheld | Prior frame 5 retained, then 102, 102, 103. Replay preserved 102 |
| Fresh reader after a receipt one nanosecond before its alleged trade, then a delayed packet | **Java fix alone with old SQL** selected frame 67 at 97 | Both fixes selected frame 64 at 164 with no prior decision state |

[HybridSelectionTest](../../../src/test/java/com/marketdata/dhan/HybridSelectionTest.java) and [DhanAcquisitionTest.retainedFullPriceUsesOriginalReceiptAfterReaderRestart](../../../src/test/java/com/marketdata/dhan/DhanAcquisitionTest.java) each reproduced A and B on unchanged production. The latter runs B shifted by three seconds, with one synthetic same-session mapping, socket, owner, 15-second rule and 67 FULL packets through gateway receipt, JVM decoding, durable custody, PostgreSQL and a recreated reader. All 67 have typed rows. The Spring call-option test uses its existing two-minute rule. A missing clock cannot create a price. Passing wall time cannot repair the invalid observation. Zero OI survives and an OI update cannot extend price expiry. With trade ages 0, 5, 14, 15, 16 and 60 seconds, fresh OI stayed at 5000000 and expired on its own receipt clock.

## Independent fixture checks

The CSV uses the following paths. Each count belongs to its own fixture.

* K and H use [HybridGatewayTest](../../../src/test/java/com/marketdata/HybridGatewayTest.java) with simulated transports, production mapping, Redis, TimescaleDB and Kafka. K checks Kite normalization, retained wire data, SQL by delivery and typed committed payloads. H checks Dhan SQL evidence, committed values and selected references. Cumulative read_committed checkpoints covered 19, 22, 23 and 27 deliveries. The last checkpoint matched 8 Kite, 16 Dhan v1 including six specialist sides, and 3 Dhan v2 by identity and distinct topic/partition/offset. Six Kite archive intents, zero Dhan. The futures candle retained three Kite contributions, OHLC 100.25 throughout, volume 0 and OI 5000000.
* D, R and C use [DhanAcquisitionTest.configuredSocketToSqlKafkaAndRestArchive](../../../src/test/java/com/marketdata/dhan/DhanAcquisitionTest.java). D matches ordinary wire bytes, typed journal components and SQL. R joins a loopback REST response to the stored chain legs by source, master and receipt, then reads each by canonical contract. C samples contextual fields. All 41 published deliveries matched 41 unique committed records and SQL JSONB. Chain legs had zero trade components. The raw response and coverage records serve separate purposes.
* [DhanCustodyTest](../../../src/test/java/com/marketdata/dhan/DhanCustodyTest.java) and the takeover fixture check forced receipt replay after SQL rollback and Kafka send timeout. Recovered FULL and REFERENCE fields matched. The existing fixture received 1000 offers, completed 350 in its window and 1000 after drain. Three recovered packets brought the total to 1003 committed delivery IDs, 1004 typed components and zero pending. In these assertions no required field was lost, misassigned or counted twice.

Public references checked 24 December 2026. [Kite layout](https://kite.trade/docs/connect/v3/websocket/), [close definition](https://kite.trade/docs/connect/v3/market-quotes/) and [SDK](https://github.com/zerodha/pykiteconnect/blob/master/kiteconnect/ticker.py) inform the Kite scaling and ordering checks. The [Dhan SDK](https://github.com/dhan-oss/DhanHQ-py/blob/main/src/dhanhq/marketfeed.py) puts sell before buy. The [Dhan chain example](https://github.com/dhan-oss/dhanhq-skills/blob/main/skills/dhanhq/references/option-chain.md) shows strike keys, nested Greeks and bid/ask fields. Optional prior fields including `previous_volume` were tested when supplied. Their availability, provider units and live semantics remain unverified.

## Reproduce offline

Use Windows, JDK 21.0.9, Maven 3.9.12, cached dependencies, disposable local test containers and loopback fixtures without broker settings.

```powershell
mvn -o "-DargLine=-Dapi.version=1.44 -Djava.net.preferIPv4Stack=true -Duser.timezone=UTC" "-Dmbdc.recovery.kafka-test=true" "-Disolated.test.infrastructure=true" clean verify
```

The clean run exited 0 after 32 min 35 s. Both gates were enabled. All 1373 Java tests passed in 223 nonempty suites. Zero failures, errors, skips or missing occurrences. All 1368 Phase 8 class and test identities with multiplicity survived. Four selector cases and one retained-reader case were added. Focused reruns are excluded from these counts. Regression checks include `equalCountsCannotHideMissingMinute`, `tenMinuteWindowsStartAtSessionOpen`, fallback and restoration, custody interruption and `RestrictedDhanGrantTest`.

[Phase 8 fingerprint rules](../VYT-E2E-08/01-IMPLEMENTATION-AND-VERDICT.md) give the following SHA-256 digests.

| Inventory | Digest |
|---|---|
| Reviewed 1182 inputs | `669de945fcf30f8bf1195d48ad1b34911910019f3038e8dae4a043713cff5c6c` |
| Tested 1182 inputs | `6c9c14f93d9316bd000a2aec854086541fbc53f9824f1cabe4eafa36d20b0f21` |
| Java occurrences | `7d53d609bf6695fd1300b7486b1f09aba65759bc0b8c4d11ec6105bb22cf1247` |

Retained separately, 127 Rust passes from Phase 8 and [115 Flink passes](../VYT-E2E-02A.2e/tests.csv). Rechecked all 41 Rust and 60 Flink inputs. No changes to shared IPC, message, archive or Iceberg contracts. Neither suite was rerun.

The first baseline run failed with three assertions and a helper error on a missing price. A separate database probe recorded the same suppression after fixing its fixture access and allowing distinct stale and impossible-clock reasons. During field verification a JSON tree stripped decimal scale (99.00 became 99), then an integer assertion truncated 100.50 to 100. Direct typed deserialization and an exact prior price and frame check resolved both test issues. No production conversion changed.

## Handoff

Proceed to isolated BSS integration after review. Preserve separate account, provider and session generations, handle expiry, rejection, rotation and revocation, and fence old callbacks. Controlled live testing still needs owner approval, authenticated sessions, paid entitlements, restricted manifests, retained storage and checks of actual clocks, packet variants, depth, IV units, prior fields, quotas and reconnect behaviour. [Phase 8 limitations](../VYT-E2E-08/05-REMAINING-GAPS-AND-BSS-HANDOFF.md) continue, including pre-force loss windows, historical vintages, independent coverage evidence and downstream adoption. Native stays shadow-only. No live broker or downstream integration was exercised.
