# Verification and handoff

Baseline `ba08d3bafa95f1934b3fe90c7528d90a7470bbd0`. [Implementation](https://github.com/vishalsgite/Market-Broker-Data-Cluster/commit/59a772b4605d900b2d6b26a559b0bf621c04f4dd). Overrides and all external provider credentials were excluded from the Maven environment. Java 21.0.9 and Maven 3.9.12 on Windows. Use disposable Docker, the cached TimescaleDB PG16 and Redis 7 images, embedded PostgreSQL and local Kafka. No production services or market sessions.

## Execution

The final clean run exited 0 in 25:32 with 219 suites and 1,339 test occurrences. No errors, failures, skips or empty suites. All 1,332 inherited main occurrences matched. Seven new cases ran across four test files. Classes named for Dhan or RollingOption accounted for 129 tests.

- 1,161 build inputs, SHA-256 `c45d00c68eb6e8041e256fe9fffe7197cf22204226b371dd3d0a05b9e5fe9bb6`.
- Case counts, SHA-256 `3a2b33d4badca5715681beafd1ed502f9353c6196a443bccaf3838ca7d92c17c`. Hash the sorted UTF-8 lines of fully qualified classname, case name and occurrence count, separated by tabs with LF endings.
- Retained separately from 02A.2e, 126 Rust and 115 Flink occurrences. All 40 Rust and 60 Flink inputs match the prior input manifest. There is no native wire, rolling event or data lake schema change. The Java native contract tests ran again. The new feed uses its own topic and SQL contract.
- Changes from baseline include 31 production Java files (+1,533/-124), V61 (+40), application.yml (+2/-1) and four tests (+600/-7). No Rust changes.

```powershell
mvn -o "-DargLine=-Dapi.version=1.44 -Djava.net.preferIPv4Stack=true -Duser.timezone=UTC" "-Dmbdc.recovery.kafka-test=true" "-Disolated.test.infrastructure=true" clean verify
```

For the scoped run insert `"-Dtest=Dhan*Test,RollingOption*Test,WebSocketLivenessHealthIndicatorTest,JavaNetDhanWebSocketClientTest,ProviderFreshnessHealthIndicatorTest,ReviewDeliveryTest,R2ReviewTest,MarketDataPublishingServiceImplTest,PersistenceEventListenerTest"` before `clean verify`. Compare fresh Surefire cases by class, name and multiplicity with [02A.2e](../VYT-E2E-02A.2e/tests.csv). For inputs, sort by repo-relative path. Hash each LF-normalized file. Hash the concatenation of its hex digest, two spaces, path and LF for every entry. Include the Maven wrapper, POMs, src, rust and flink-datalake/src.

## Direct checks

- DhanStartupTest boots MBDC through the real application-ready event with no Kite key or BSS URL, an isolated HTTP client, disposable TimescaleDB, Redis and Kafka. Flyway applies 61 migrations. The gateway requests index ticker mode, accepts a price of 25000.25 with LTT absent and rejects a legacy live tick. No Dhan writes to Redis are asserted.
- DhanAcquisitionTest replaces socket I/O and the master download. Spring creates the receiver, auth, journal and connection manager. PostgreSQL executes real mapping, ownership, observation and V61 SQL. A fragmented four-packet frame, repeated OI, conflicting OI at one identity, unallocated symbol and truncated input verify separation, idempotence and quarantine. Two 100.25 snapshots form one ineligible LTT minute. Five-level ranks, OI zero vs absent, two reference components, last-trade-only time, ATM exit and re-entry without price reuse, socket replacement, 807 rejection and the old gateway fence are asserted.
- The same test binds loopback HTTP for all nine REST products through the real parser and store. Two legs are saved and two missing legs reported. A wrong CE security ID, nonnumeric price and HTTP 401 fail. CAS signed imbalance -30, index price, the twentieth ask and the two-hundredth bid survive. A partial two-rank ask stays partial. Stale sides expire. Embedded Kafka receives the acknowledged delivery set, including a FULL event compared directly with PostgreSQL. The test also exercises a second outbox drain.
- A direct pre-change adapter probe rejected the vendor `ce` envelope with a missing timestamp-array error. One 60-day request was submitted. The same two probes pass with side extraction and two 30-day windows. DhanRollingOptionClientTest covers wrong-side refusal, zero, date limits, unsupported rounding and inclusive dates. RollingOptionIngestionPostgresTest follows a CALL response into the worker, V40 and archive intent with close 126.25, IV 18.1234 and absent strike.
- The example YAML was bound against the actual application properties with synthetic overrides. Default Kite returned DISABLED for Dhan. Dhan returned READY_FOR_CONTROLLED_TEST with entitlement UNVERIFIED.

## Development attempts

A constructor overload made a legacy constructor reference ambiguous at test compilation. Using the existing zero-argument constructor with Spring selection resolved it. A later 18-case run had one error when a replay fixture changed the socket identity. The corrected fixture reuses the source and checks rejection of superseded callbacks. Focused passes during development were 2, 155, 40 and 20. They overlap the final inventory.

The first full run executed 1,334 tests with one error in ReviewDeliveryTest.foreignProviderCannotAcquireLiveAlias. The new legacy source accessor had bypassed the current-provider check. It returned null on the original mock. Live persistence and publication now guard the selected provider, while pinned replay retains Kite provenance. The original test passes unchanged. An intermediate scoped run executed 161 tests with only the new DhanStartupTest in error. Its loopback Kite endpoints required the existing mock-only environment flag. The corrected test then passed standalone.

## Open gates

Real wire packets and credentials, exchange entitlements, subscription acknowledgements, shared account budgets, real rate-limit behaviour, session boundaries, complete historical coverage and retention remain unverified. The SDK's optional ordinary depth and the CAS alternate index representation need live capture. Ordinary five-level quantities beyond the signed Java depth domain quarantine the packet with its original bytes. The dedicated depth adapters retain unsigned quantities. Additional vendor metadata stays in the original JSON without interpretation.

There is no provider delivery sequence proving gap-free capture. A pre-commit loss remains possible. Verify actual consumer offsets and deduplication before analytics use. Native KI-104 remains independent. The application has no Dhan BSS refresh, shared restricted manifest, trusted Dhan tick-derived archive or external consumer qualification. Fixed historical chart intervals are 1, 5, 15, 60 minutes and daily. A 25-minute rolling request does not enable a 25-minute fixed timeframe. No expired fixed-contract, historical tick, full-book or historical Greek reconstruction is asserted. Existing historical incidents retain their previous dispositions.
