# VYT-E2E-02A.2e field preservation

**PARTIAL for Service 1. Production BLOCKED.** The tested financial fields and delivery identities matched. **FAIL for the native Kafka creation-time gate (KI-104).** The native producer supplies no record timestamp. All 45 physical shadow records had the -1 sentinel. The direct Java path retained positive transport timestamps. Real provider equivalence, complete upstream coverage, legacy storage and adoption by downstream readers remain open. No change to provider activation, supported instruments, deployments or external services.

## Baseline and changes

Local main and the fetched main agreed at [c81b55f11c59ed01f9927b6ff0f0054a9cc52fd4](https://github.com/vishalsgite/Market-Broker-Data-Cluster/commit/c81b55f11c59ed01f9927b6ff0f0054a9cc52fd4). No pending owner changes or divergence. The earlier package verified 1,151 inputs, 1,563 test occurrences and 286 decisions. The [new code commit](https://github.com/vishalsgite/Market-Broker-Data-Cluster/commit/ae37e8fb52cf95882b2706c2399c4e157e24f612) has the same input count with [a new manifest](inputs.sha256). The earlier packages are unchanged.

* Java committed consumption rejects ambiguous JSON, nonintegral quantities, malformed canonical UUIDs and the tested wire-clock contradictions. V49 JSONB preserves exact trade instants when SQL rounding would merge them. Reusing V49 and V50 required no migration. Historical quotes without evidence remain limited by their original precision.
* Dhan chart parsing now retains exact decimal values and detects duplicate names. Shared historical candle validation rejects prices outside the lossless PostgreSQL domain. An unexplained cumulative volume decrease defers committed minute reconstruction and blocks the qualified reader.
* The disabled Rust legacy path keeps the signed index word, optional extension and separate provider trade clock. Deduplication now includes binding, OHLC, receipt and reference evidence. The legacy path remains unsuitable for deciding packet identity. IPC v3 remains shadow-only.

[Counterexamples](counterexamples.csv) distinguish unchanged-code failures, adapter failures, and earlier characterizations. [Scope](scope.csv) separates production and test hunks in mixed Rust files. Eight Java production paths changed (+100/-23) and seven Rust production paths changed (+78/-33). Five Java test paths (+141/-1) and ten Rust test paths (+170/-32) include strengthened assertions and the child exit barrier. No Flink implementation change.

## Linked observations

| Boundary | Result | Limit |
| --- | --- | --- |
| [Kite Java](reconciliation.csv) | 26 distinct captures, 29 accepted physical records, 26 SQL deliveries, 26 cold Redis reads, 26 GZIP records and 26 replayed ticks in a fresh JVM | The probe supplies a fixed binding. Redis is a separate projection. The pinned replay sender is intercepted. |
| Changed delivery | The 30th Kafka record reused an identity with altered OI. End offset 30, committed offset 29. The 26 original rows remained and OI stayed 503. | One deliberately unresolved input. No offset skip. |
| [Candle and archive](logs/linked.txt) | Seven selected trades, including a preceding baseline. Five contributions gave high 105. Late 115 and its retry yielded one correction to 100/115/100/104, six contributions, volume 12 and OI 505. Three SQL archive intents re-emitted out of order produced four Iceberg rows. One corrected minute selected. | Re-emission of the actual records through a test sender. Without an independent V60 receipt neither historical view qualified. |
| [Native shadow](native.csv) | 26 identical Kite captures, one extended frame, one nine-packet Dhan frame. 45 physical records after replay, 36 unique V53 entries and 36 V51 components. One reference became two components. One oversized depth quantity remained raw only. | Separate topic, binding and role. No live publication, quote or candle inferred from the shadow. |
| [Mutation checks](mutations.csv) | 28/28 detected. Identity, clocks, signed word, counter, price, rank and multiplicity are compared separately. | Option expiry, strike, side and eligibility mutations are reference controls. They cannot prove an integrated option feed. |

The independent ledger found zero unexplained missing deliveries, extras or financial mismatches within these identities. The unavailable transport clock remains an explicit limitation. These counts describe different populations. Physical redelivery is observable, and a current quote alone cannot certify a time interval. See the [contract](02-FIELD-CONTRACT.md), [source register](sources.csv), [field matrix](fields.csv) and [downstream review](consumers.csv).

## Regression and handoff

[Test inventory](tests.csv) matches all 1,563 inherited occurrences and adds six Java and four Rust cases. The final 1,332 main, 115 Flink and 126 Rust occurrences were all executed. None missing, skipped, failed, errored or reused from previous releases. The four documentation targets, publish_demo unit target and Kite library unit target again had zero Rust cases. [Attempts](attempts.csv) includes the failing red tests, corrected test assertions and the child lease error before the successful clean retry. [Prior workload comparison](replay.csv) covers 10,000 Kite packets and the 7,500 distinct archive revisions from 10,000 submissions.

[Requirements](requirements.csv) preserves 286 decisions and adds 23 scoped assessments. G04, G16, KI-70, KI-71, KI-72, KI-98 and KI-104 remain open at platform level. [Reproduction and remaining work](03-REPRODUCTION-AND-GAPS.md) describes the verifier modes and the outstanding independent acceptance gates. This package authorizes no activation.
