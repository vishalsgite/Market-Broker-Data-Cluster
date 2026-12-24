# Execution and recovery evidence

## Independent reproductions

On unchanged DHAN-03 production classes, DhanAcquisitionTest installed four simulated sockets, failed the next download, restored the source and drained 60 real scheduler submissions. Downloads after restoration **0**, prior roster retained **false**, available **false**. One explicit refresh restored it. This was an offline control-flow failure, with no evidence of a real broker incident.

On the implementation the same shape retained the valid session, made **one** automatic download on cycle 60 and restored four sockets. The test advanced an injected clock through the deadline after 59 earlier cycles. The independent repeated-fault sequence placed three attempts at offsets 20, 21 and 23 s, suppressed a queued refresh at 32 and admitted another attempt at 33. Production defaults use exponential delay, a maximum delay and a cooldown after each bounded burst. Recovery continues while authorized. Invalid references wait for a new candidate.

A failed live subscription send retired ambiguous allocations. The next master restored the ordinary and three specialist sockets. The fixture verified the subscription payloads, an SQL REST price of 25000.15, a fresh spot before one new call subscription and unresolved coverage. It checked rollback of a changed mapping when an option pair was incomplete, blocked a previous-day cohort and stopped retries after fencing. Socket sends do not prove exchange acceptance.

The original V41 repository separately returned **65 / 0.10** in both single and batch queries one nanosecond before a change from **75 / 0.05**. After V63 both returned the earlier terms and switched exactly at the boundary. The upgrade test also recovered 04:00:00.123456231 UTC exactly. A different specification inside the same microsecond was rejected.

## Verification

Windows, Java 21, Maven 3.9.12, local Docker, disposable PostgreSQL 14 and TimescaleDB on PostgreSQL 16, isolated Redis and Kafka. Broker credentials and traffic were excluded. From the implementation root, use a preloaded local dependency and image cache and an isolated process environment.

```powershell
mvn -o "-DargLine=-Dapi.version=1.44 -Djava.net.preferIPv4Stack=true -Duser.timezone=UTC" "-Dmbdc.recovery.kafka-test=true" "-Disolated.test.infrastructure=true" clean verify
```

For a focused run replace `clean verify` with `"-Dtest=DhanAcquisitionTest,ArchiveVintageTest,JdbcInstrumentContractSpecHistoryRepositoryPostgresTest,MasterOverlapTest,DhanInstrumentMappingSyncServiceSnapshotTest" test`.

| Attempt | Actual result |
|---|---|
| Original gateway probe | 1 expected regression failure |
| Recovery and startup | 4 passed |
| Initial vintage suite | 92 run, 1 error from the old manifest mock |
| Expanded focus | 177 run, 4 errors from two missing Spring test dependencies and two baselined schemas missing V11 |
| Corrected fixtures and original specification reader | 35 run, 1 cutoff regression failure |
| Updated clocks and upgrade | 18 passed |
| Final focused checks | 9 passed |
| Clean gated verification | Exit 0 in 27 min 24 s. 1,347 passed across 219 suites. Zero failures, errors, skips or empty suites. |

The chart mocks now use the range-aware overload. Isolated migration tests install the real skipped V11 dependency and the specification schema used by the current repository. Original business assertions remain. Development reruns are excluded from the final count.

Compared class, method and occurrence from fresh Surefire reports with DHAN-03. All 1,339 previous occurrences returned and eight were added. Sorted class, tab, name, tab, multiplicity and LF gives SHA-256 `fa10f7ff58d00a8b053a31230c28e89ea80191f34eeb0d7e7eb0b4c157901b42`.

The build input manifest uses sorted repository paths under src, rust, flink-datalake/src and .mvn plus both Maven POMs. Each line contains the LF-normalized file SHA-256, two spaces, path and LF. Baseline 1,161 inputs `c45d00c68eb6e8041e256fe9fffe7197cf22204226b371dd3d0a05b9e5fe9bb6`. Final 1,164 inputs `81ed614923e41b43fc9e254e4228200c7b314a1b4e74ee8902cc48e0b85af054`.

Fresh application evidence includes Flyway through V63, the 30,001-entry asynchronous roster, all ten R22 mapping comparisons, the 1,024-entry interrupted cohort, 10,000 replay submissions and 7,500 unique revisions. The quote regression retained price 103, prior OI 1000, volume 200, OHLC 101/106/92/100 and floor 10:00:02 IST. The V62 chart test approved separate CE and PE keys, rejected mismatched terms and rolled back a conflicting approval. Its NSE_EQ fixture shared security number 111 with an NSE_FNO option. It preserved zero volume, absent OI and close 102.25, replayed into one SQL archive intent and refused another fetch after reassignment.

Rust and Flink were retained separately from DHAN-03 and 02A.2e. All 40 Rust and 60 Flink inputs match. No native wire, Kafka archive schema, rolling payload or Iceberg contract changed. Retained occurrences are 126 Rust and 115 Flink. No fresh execution is claimed for either module.
