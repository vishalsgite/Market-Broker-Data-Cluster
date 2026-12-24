# Hybrid evidence and regression

## One dual-gateway run

[HybridGatewayTest.simultaneousFeedsPublishSeparateReferenceEvidence](../../../src/test/java/com/marketdata/HybridGatewayTest.java) boots Spring, runs migrations through V64 and uses disposable TimescaleDB/PostgreSQL, Redis and embedded Kafka. The test supplies synthetic broker transports, a simulated session, active Kite assignments and controlled connection state. It drives the real Kite binary ingress and Dhan frame listeners. The mapping listener, validators, SQL, publishers, quote cache, REST decisions and committed candle reconstruction execute in the application. Synthetic masters contain 30,007 Kite and six Dhan entries.

| Population | Expected and observed |
|---|---|
| Six contracts | NIFTY spot, India VIX, constituent, future, call, put |
| Original deliveries | 22. Eight Kite packets retained, eight Dhan ordinary and six Dhan dedicated sides retained. All 14 Dhan deliveries acknowledged and excluded from legacy analytics |
| Kafka consumer before disconnect | 19. Six normalized Kite contracts checked by token, canonical ID and values. Thirteen distinct Dhan deliveries compared against SQL by ID and JSON, including one wide schema 2. The final three use SQL and applicable producer acknowledgement checks only |
| First six price pairs | Six selections, six alternative witnesses. Five equal prices, one different call snapshot. Selected prices in group order 25000, 15, 100.25, 100.25, 100.50, 100.25. Kite supplies five, Dhan the call against Kite 100.25 |
| Future | Both report 1,000,000 cumulative volume and 5,000,000 OI. One Kite counter and one Dhan snapshot selected. OI-only zero preserves price. Replaying the first decision returns the original OI |
| Books | Five-level bid rank five retains 4294967295. Dedicated 20 and 200 bids arrive alone, asks follow, bids contract to two ranks with no old tail |
| Transition | Withheld primary during outage, one approved Dhan price at 101.25 without a volume substitution, one Kite restoration after a new baseline. Two identical returning packets keep distinct delivery positions |
| Archive | Six Kite initial intents, zero Dhan candle intents. One futures minute with three observations, all OHLC 100.25, incremental volume zero and OI 5,000,000 |

No required source delivery filtered, missing, pending or quarantined in this valid fixture. Zero observed financial mismatches or duplicate business effects at the asserted boundaries. No claim of exchange completeness or every-field equality. Repeated reads and transitions are outside the initial six price pairs.

## Additional coverage

- Configuration, association and fields (1?24) use DhanStartupTest, LiveGatewayOwnershipPostgresTest, HybridSelectionTest and ArchiveVintageTest. Negative checks include unsupported index books, duplicate grants, incompatible terms and a wrong UUID. Only current qualified socket evidence participates.
- Multiplicity, depth and recovery (25?50) also use DhanAcquisitionTest, CommittedTickPersistenceTest, QuoteOrderingTest, QuoteRecoveryTest and GatewayGenerationTest. Separate controls cover retry, ownership and provider replacement. Replay of immutable decisions and a changed gateway are tested separately from full process restart.
- History (51?60) includes ArchiveVintageTest.bulkApprovalValidatesEveryRowWithoutLeakingPartialChanges, ArchiveReplayTest, DhanHistoricalClientTest, DhanRollingOptionClientTest and KiteHistoricalClientImplTest. Repeating each provider twice leaves two distinct intents. Kite close 102 with zero OI and Dhan 103 with missing OI remain separate. Selection returns one event. A Dhan replay requiring OI is withheld.

## Reproduce on isolated fixtures

```powershell
mvn -o "-DargLine=-Dapi.version=1.44 -Djava.net.preferIPv4Stack=true -Duser.timezone=UTC" "-Dmbdc.recovery.kafka-test=true" "-Disolated.test.infrastructure=true" clean verify
```

**PASS** on Windows with both integration gates. Maven exited 0 after 31 min 52 s. Fresh Surefire XML reconciles 1,355 passes in 221 suites with zero failures, errors, skips or empty suites. Compared by class, test name and multiplicity against the 1,347 Phase 6 cases across 219 suites, all retained. Added six HybridSelectionTest cases, one HybridGatewayTest and one ArchiveVintageTest case. The sorted class, name and count inventory (tab-separated with LF) hashes to `58540f19d87073a087ec24bc1fea0f58273fdc540f7e2fdceb7d7d4ec2ffd6ba`.

[Phase 6 input baseline and retained sources](../VYT-E2E-06/03-RECOVERY-AND-REGRESSION-RESULTS.md). Build input SHA-256 `c193701ae1b209ad5225ea200e026f1da70b17dbf36559559261dbac1adbaa0d` covers 1,175 LF-normalized Java, Rust, Flink, test, configuration and build inputs. Hash sorted lines of file SHA-256, two spaces, repository path and LF. Unchanged 40 Rust and 60 Flink inputs retain 126 and 115 prior occurrences respectively. No IPC or lake schema change. Neither suite was re-executed.

Development failures, excluded from the final count, exposed a JDBC overload error, mapping lock contention and one-shot mock stream, recovery stuck awaiting another packet, a fixture without committed reconstruction and a changing retry reason. Fixed the overload, busy-lock handling and retry evidence, allowed still-fresh restoration after the delay and enabled reconstruction. A reduced roster was used during diagnosis. The full roster case then passed and the retry reason fix passed six focused selector tests before the clean run.
