# Execution ledger

## Spring dual feed

[HybridGatewayTest.simultaneousFeedsPublishSeparateReferenceEvidence](../../../src/test/java/com/marketdata/HybridGatewayTest.java) uses simulated sessions and transports with real decoders, mapping listener, ownership, TimescaleDB, Redis, Kafka and committed candle reconstruction. Consumer isolation is read_committed. Each pass seeks to the beginning, captures end offsets and exhausts every partition. The checkpoints overlap.

| Checkpoint | Kite normalized | Dhan v1 | Dhan v2 | Total consumer matches |
|---|---:|---:|---:|---:|
| Before fallback | 6 | 12 | 1 | 19 |
| Including fallback and both restoration deliveries | 8 | 12 | 2 | 22 |
| Additional FULL with an older trade | 8 | 12 | 3 | 23 |

The original 22 comprised eight Kite packets, eight ordinary Dhan updates and six dedicated book sides. All 14 Dhan sends were acknowledged. The original 19 comparisons left three untested. The new test matches exact SQL delivery sets, Kite canonical token and nested wire provenance, Dhan canonical key, schema and entire JSONB evidence. Independent expectations check price, OI, day OI range, volume, positions, component and ranks. Wide fifth bid 4294967295 survives v2. For each of the 20 and 200 tiers the bid side contracts to two ranks without a stale tail. The disposable aliases fixture.dhan and fixture.wide exercise the configurable routes for mbdc.dhan.observations.v1 and mbdc.dhan.observations.v2.

Actual topic/partition/offset and delivery coordinates from the 22-record checkpoint follow. Generated source UUIDs vary on rerun.

```text
fixture.dhan/0/0 v1:DHAN:f8c808b0-97fe-4c8d-95b1-807dc29f647f:1:0:0
fixture.dhan/0/1 v1:DHAN:f8c808b0-97fe-4c8d-95b1-807dc29f647f:2:0:0
fixture.dhan/0/10 ccc5a83c-4668-43bf-8c86-a475893257bc/2/0
fixture.dhan/0/11 ccc5a83c-4668-43bf-8c86-a475893257bc/3/0
fixture.dhan/0/2 v1:DHAN:f8c808b0-97fe-4c8d-95b1-807dc29f647f:3:0:0
fixture.dhan/0/3 v1:DHAN:f8c808b0-97fe-4c8d-95b1-807dc29f647f:5:0:0
fixture.dhan/0/4 v1:DHAN:f8c808b0-97fe-4c8d-95b1-807dc29f647f:6:0:0
fixture.dhan/0/5 c0e80eaf-8c65-452c-9a7e-f46d3325319a/1/0
fixture.dhan/0/6 c0e80eaf-8c65-452c-9a7e-f46d3325319a/2/0
fixture.dhan/0/7 c0e80eaf-8c65-452c-9a7e-f46d3325319a/3/0
fixture.dhan/0/8 v1:DHAN:f8c808b0-97fe-4c8d-95b1-807dc29f647f:7:0:0
fixture.dhan/0/9 ccc5a83c-4668-43bf-8c86-a475893257bc/1/0
fixture.wide/0/0 v1:DHAN:f8c808b0-97fe-4c8d-95b1-807dc29f647f:4:0:0
fixture.wide/0/1 v1:DHAN:f8c808b0-97fe-4c8d-95b1-807dc29f647f:8:0:0
marketdata.ticks.normalized/1/0 v1:KITE:5ea9459b-d631-4fe7-be0e-052ae5491c32:6:0:0
marketdata.ticks.normalized/13/0 v1:KITE:5ea9459b-d631-4fe7-be0e-052ae5491c32:6:1:0
marketdata.ticks.normalized/13/1 v1:KITE:5ea9459b-d631-4fe7-be0e-052ae5491c32:6:2:0
marketdata.ticks.normalized/15/0 v1:KITE:5ea9459b-d631-4fe7-be0e-052ae5491c32:6:4:0
marketdata.ticks.normalized/4/0 v1:KITE:5ea9459b-d631-4fe7-be0e-052ae5491c32:6:5:0
marketdata.ticks.normalized/5/0 v1:KITE:5ea9459b-d631-4fe7-be0e-052ae5491c32:6:3:0
marketdata.ticks.normalized/5/1 v1:KITE:5ea9459b-d631-4fe7-be0e-052ae5491c32:7:0:0
marketdata.ticks.normalized/5/2 v1:KITE:5ea9459b-d631-4fe7-be0e-052ae5491c32:8:0:0
```

The six initial pairs produce six selected prices and six comparison values. Five agree. The call selects Dhan 100.50 against Kite 100.25. The future selects one Kite counter 1000000 and one Dhan snapshot 5000000. OI_ONLY zero preserves price. Fallback selects Dhan 101.25 with volume unavailable. Kite recovery waits, starts a new baseline and restores. A final delayed 99 trade leaves Kite 100.25 and Dhan comparison 101.25 intact while Dhan OI 5100000 and ordinary book use receipt freshness. Replay by decision ID returns the recorded OI.

Six Kite initial archive intents, zero Dhan candle intents. One future minute has three Kite contributions, OHLC all 100.25, volume delta 0 and OI 5000000. All Dhan sends remain ineligible for the legacy analytical stream. No observed missing or extra delivery, wrong asserted value, pending Dhan publication or duplicate candle effect in this fixture. Separate independent `InMemoryCandleAggregatorTest` checks 100, 105, 98, 102 as four contributions, cumulative 100, 115, 115, 145 giving 45 and final OI zero. Archive revisions and historical corrections use separate regression fixtures.

`ArchiveReplayTest` reopened 7500 revisions from 10000 submissions (seed 20261224), checked 36 cutoff results and emitted ledger digest `e1a548948b6e03c6e2611f10938cb065b5e6a00aaa3581afafd7500ab28e9dca`. `ArchiveVintageTest` retained CE 70/0.05 and PE 65/0.10 terms and denied mixed and reused-token requests. `HistoricalArchiveOutboxPostgresTest` covers independent claim fencing. `CandleCoverageTest` retains incident scope through restart. `GatewayGenerationTest` covers contending owners, abrupt process death and fenced rotations. `QuoteRecoveryTest` separately checks interrupted mapping, partial-after-owner-loss withholding and stale repair races.

In a separate `CommittedTickPersistenceTest` run, both JDBC batch rewrite modes preserved two rows with receipt 2026-12-15T04:30:00.250000789Z and trade 2026-12-15T04:29:58.123456789Z. SQL precision alone cannot carry that distinction without the companion evidence.

## Dhan custody, opening and offered work

[DhanAcquisitionTest](../../../src/test/java/com/marketdata/dhan/DhanAcquisitionTest.java) invokes [DhanCustodyTest](../../../src/test/java/com/marketdata/dhan/DhanCustodyTest.java). These are separate runs with real PostgreSQL and Kafka. Counts do not measure market capacity.

```text
E08 OPENING spotSeed=1 frames=8 packets=104 instruments=13 committed=105
E08 LOAD offered=1000 received=1000 window=400 drain=1000 restart=3 committed=1003 typed=1004 pending=0
```

- Opening uses a spot seed and eight 13-packet listener callbacks. All 105 typed and committed observations match the expected positions, NSE segments, prices, expiry, strike, side and applicable OI for spot, VIX, equity, two futures and eight options. Two segment identities share security ID 11.
- The one-second offered window schedules 20 frames of 50 OI_ONLY updates on one derivative. 400 completed through gateway return inside the window. 600 completed later. All 1000 reached the application, forced local custody and SQL. Publication was drained separately. No price or candle was expected from OI_ONLY.
- A three-packet FULL, OI and REFERENCE frame hits a real SQL check violation. SQL retains zero partial effects. The old owner is fenced. The successor reopens the same directory, checks the original roster, recovers the original bytes and processes the same receipt again to simulate uncertain retirement. There are 1003 original deliveries and 1004 typed components after the reference split. Coverage stays UNRESOLVED.
- Injected Kafka send timeout leaves 1003 outstanding. After retry, 1003 unique committed events are read and compared by offset, delivery, identity and values. No missing required event, unexpected duplicate, incorrect asserted field or pending send. No measured broker outage duration or sustained-rate assertion.

## Boundaries and failure scope

| Route | Earliest retained evidence and recovery |
|---|---|
| Dhan ordinary, dedicated sides and REST | In-memory transport, assembly and classification precede the file force. DhanCustody writes a sequence and checksum named receipt. DhanStore commits the original master, gateway, source identity, clocks, bytes, typed observations and publication intent in one owner-pinned transaction. Retire only after success. Exact replay is idempotent. Conflicting delivery is quarantined. Raw RESPONSE, ROSTER and QUARANTINE have no Kafka intent. |
| Kite JVM | Frame assembly and pending work can be volatile before Kafka confirmation or forced recovery storage. Existing TickCustody, delivery identity, execution and quote barriers preserve the supported retry and withholding contract. |
| Native | Shadow forwarding has a pre-spool window. Forced groups survive restart. Unconfirmed retirement permits physical replay. The SQL inbox distinguishes repeated delivery. |
| Historical | Original acquisition and mapping evidence, historical SQL and archive intent govern replay. Missing broker history, unapproved dates and failed requests require reconciliation. No live-tick repair is inferred. |

Child JVM halts after force before SQL callback and during recovery preserve the receipt for the next open. Bounded denial, directory and damaged-file tests exercise refusal and a surviving neighbour. This does not simulate physical power loss. Inspect custody counts, original files, roster binding, SQL availability, pending sends, quarantine and market coverage separately. Never clear a receipt by hand to restore health.

## Development attempts

Pre-fix OI tests failed twice in eight cases. PostgreSQL coordinate and ten-minute rollup probes also failed on the old code. Native transport completed with 45 missing timestamps. During development the Windows path fixture, conflicting delivery disposition, receipt ordering, oversized option fixture and Spring transactional health proxy required correction. The final burst uses one higher wing within the unchanged socket limit. First clean verification stopped after V65 exposed missing V14/V17 prerequisites in reduced migration fixtures. Those fixtures now install the actual legacy ledger before later migrations. See the [verdict](01-IMPLEMENTATION-AND-VERDICT.md) for the final clean run. Focused counts are excluded from totals.
