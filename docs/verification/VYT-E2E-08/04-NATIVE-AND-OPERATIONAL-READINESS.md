# Operating limits and restart checks

## Native shadow

Only the JVM owns the operational financial route. Neither the sidecar, its native inbox nor the dedicated Dhan topics can double the Kite candle stream. Rust IPC v3 remains shadow evidence. No change to the standalone legacy publisher, message schema or analytical grants.

The former [kafka 0.10 Record](https://docs.rs/kafka/0.10.0/kafka/producer/struct.Record.html) lacks an explicit timestamp. In `rust/sidecar/src/{evidence,shadow_producer}.rs` the shadow route uses [rskafka 0.6 Record](https://docs.rs/rskafka/0.6.0/rskafka/record/struct.Record.html). Each physical record takes UTC creation time at send preparation. Payload, key hash and economic clocks remain separate. Every target partition must confirm all offsets by deadline. Timeout or partial acknowledgement leaves the group replayable. Kafka metadata has millisecond precision. LogAppendTime brokers can replace the creation clock. Never substitute either value for source time, original receipt or knowledge.

| Independent linked shadow replay | Phase 7 | Phase 8 |
|---|---:|---:|
| Frames / unique evidence / sends | 28 / 36 / 45 | 28 / 36 / 45 |
| Repeated deliveries / offsets | 9 / 0..44 | 9 / 0..44 |
| CreateTime missing / present | 45 / 0 | 0 / 45 |
| Financial and lineage checks matched | 36 | 36 |

After correction the observed creation timestamps ranged from 1798126629990 to 1798126632389 ms. Original observation payloads matched across runs. Shapes were 16 FULL, 14 INDEX, 2 QUOTE, 2 LAST_PRICE, 1 REFERENCE and 1 OI_ONLY. There were 35 observed packets and one DEPTH_WIDTH disposition. The reference split gave 36 typed observations. Wide Dhan quantities remain available in raw native evidence only. JVM schema 2 represents the unsigned side.

Reproduce on a disposable Kafka installation with the [existing probe](../VYT-E2E-02A.2e/probes/ShadowFields.java), [linked vectors](../VYT-E2E-02A.2e/logs/linked.txt) and [oracle](../VYT-E2E-02A.2e/oracle.py). Build `cargo build --locked --offline -p sidecar` under rust. Compile the probe with the Maven test classpath, run `com.marketdata.rustsidecar.nativefeed.ShadowFields` from the repository root with a new scratch directory and the linked input file. Compare its S records using native_check. For the new run only, replace the old incident assertion `int(stamp)==-1` with `int(stamp)>0` in an isolated copy and run require_native_timestamps. Prior evidence stays unchanged.

Permanent controls in `NativeContractTest` cover lost replies, restarts, six actual producer timestamps for three replayed identities, committed offsets, SQL readback and a 4294967295 depth disposition. The shadow path still needs production network, replica, retention and timestamp-policy qualification before operational reliance.

## Restricted dual admission

The original single-underlying Kite grant remains necessary. Kite remains the default, hybrid and Dhan live stay off. Unchanged [policy and session settings](../VYT-E2E-07/04-CONFIGURATION-AND-REMAINING-GAPS.md) require the following additional control for a restricted dual deployment.

1. Obtain a separate owner-approved, immutable UTF-8 JSON document conforming to `RestrictedDhanGrant.Approval`. Configure its external path in `MBDC_HYBRID_APPROVAL_FILE` and the independently approved lowercase SHA-256 of its exact bytes in `MBDC_HYBRID_APPROVAL_SHA256`. Never store credentials in the grant. There is no operational approval in this repository.
2. Set schema 1, provider DHAN, kiteManifest equal to the deployed manifest digest, kiteScopeSha256 over UTF-8 `owner/account/application/consumer` and clientSha256 over the UTF-8 Dhan client ID. Use ISO instants in [validFrom, validUntil) within one IST date, ending at or before the next midnight.
3. Pin the complete bound `HybridPolicy` as policy, `DhanSettings` as products, mode, ordinarySockets, perSocket, wideTopic and the full instruments array. Each contract requires segment, securityId, canonical, version, symbol, instrumentClass, underlying, expiry, strike, optionType, lotSize and tickSize with applicable nulls. Use authoritative NSE roster bindings. Reapprove changed terms, deployment or policy. Never derive approval solely from a downloaded roster.
4. Keep one lease holder, current BSS scope, valid Dhan credentials and an exclusive retained custody directory. Verify separate SQL, outbox, ownership, socket, mapping, approval and coverage status. A passing startup check cannot attest entitlements or continuity.
5. On mismatch, preserve outstanding receipts and outbox evidence. Fence the old owner. Recover under the original routes and retained roster with authorized settings. To roll back to approved Kite only, stop hybrid and Dhan together, remove both companion settings and restore the original Kite grant. Do not bypass the restricted manifest or erase authority history.

`RestrictedDhanGrantTest` exercises synthetic pins, a prevalidated Kite guard, account and configuration checks, dated roster binding and PostgreSQL ownership. `RestrictedLiveUniverseTest` exercises the underlying manifest separately. These tests do not exercise an operator-issued dual grant with two real sessions.
