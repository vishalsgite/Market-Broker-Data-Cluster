# VYT-E2E-02A ? MBDC offline verification

## Instrument master

Run MasterIntegrityTest, MasterActivationPostgresTest, InstrumentMasterStartupTest and MarketDataQualityStateConcurrencyTest. The first uses generated Kite-format rows, including a full minimum roster. The PostgreSQL test builds only relevant migration DDL in an embedded database, recreates the service and resolver, injects a failing insert, checks rollback and exercises selected canonical mappings at a token reassignment boundary. A valid restart reuses the stored active version. A malformed active master fails startup. For cold startup use a fixture provider only.

Do not fill in missing increments. The common tick domain is NUMERIC(8,4) and strike is NUMERIC(18,6). A previously accepted master with fabricated but plausible values requires source comparison. Strict header, segment and identity checks apply to the complete download. Before live rollout validate a rights-cleared full provider roster, including unrelated segments, and check for unqualified symbol collisions. Cross-venue lookups without a unique answer return empty. Retain the original activation time on rollback. The rows alone cannot reconstruct every historical activation interval.

## Kite frames

Run KiteBinaryPacketDecoderTest, IngestionWorkerBatchIsolationTest and WebSocketFrameListenerTest. The malformed two-packet message 000200080000000100000064 must yield zero ticks. Its one-packet control must yield one. Complete unknown packet shapes at least eight bytes long are skipped individually. A one-byte message is reserved for heartbeat.

Check marketdata.ingestion.packets.corrupt and marketdata.ingestion.packets.corrupt.reasons for structural rejections. Reasons are INVALID_SLICE, INVALID_PACKET_COUNT, MISSING_PACKET_LENGTH, INVALID_PACKET_LENGTH, TRUNCATED_PACKET and TRAILING_BYTES. The separate marketdata.ingestion.packets.unsupported counter counts individual complete unsupported packets. Oversized transport messages retain their connectivity rejection path. No raw capture or new quarantine store is implied.

## Reproduction

From the module root, with the Maven cache populated and isolated disposable test resources available, use PowerShell.

~~~powershell
mvn -o "-DargLine=-Dapi.version=1.44 -Djava.net.preferIPv4Stack=true -Duser.timezone=UTC" "-Dtest=MasterIntegrityTest,MasterActivationPostgresTest,InstrumentMasterStartupTest,MarketDataQualityStateConcurrencyTest,KiteBinaryPacketDecoderTest,IngestionWorkerBatchIsolationTest,WebSocketFrameListenerTest" test
~~~

The Docker API setting is specific to the tested host. Keep live provider profiles disabled. These tests do not start the application against the operational environment. See [open issues](../11-knowledge-base/KNOWN_ISSUES.md) for replay and field-level obligations.

## Run 1 R1 independent checks

The full offline verification includes both gated integration tests when explicitly selected.

~~~powershell
mvn -o "-DargLine=-Dapi.version=1.44 -Djava.net.preferIPv4Stack=true -Duser.timezone=UTC" "-Dmbdc.recovery.kafka-test=true" "-Disolated.test.infrastructure=true" verify
~~~

Run with local Docker, cached dependencies and images, and a process environment without broker or production settings. The startup test now provisions disposable TimescaleDB and Redis containers instead of using supplied database endpoints. Embedded Kafka, the HISTORICAL role, disabled external feeds, loopback endpoints and a synthetic primary master provider isolate startup. A mock removes only the asynchronous mapping listener from that path. It checks the active roster, resolver, stored option, database column precision, Redis, Kafka availability and absence of gateway ownership. This does not exercise production account activation.

IngestionWorkerBatchIsolationTest also constructs a 208-byte LTP, LTP, FULL frame independently. It verifies all 207 non-empty proper slices, immediate recovery, ordinary ingress and the Java forwarding gate. The single-byte heartbeat is excluded from corruption counts. The forwarding bridge is mocked. No Rust execution is implied.

## Run 1 R2 identity and snapshot verification

MasterIdentitySnapshotTest reproduces the mixed-case listing and derivative collisions, controls for equivalent decimal representations, and the exposed expiry-list mutation. The coordinated reader test uses withCurrentInstrument for a consistent multi-query view during replacement. Individual lookups read one published version each. A prepared installation is single-use and rejects replacement after another generation wins. Production startup, daily activation and rollback remain serialized by InstrumentMasterServiceImpl.

MasterIdentity.text applies Java trim and Locale.ROOT uppercasing to comparison keys. Raw spelling stays in the parsed provider record. Listing uniqueness uses venue and symbol. Contract uniqueness uses venue, underlying, expiry, numeric strike and side. Futures use null strike and side. A venue-free scalar lookup returns empty on ambiguous matches. Collections retain the qualifying instruments. The JDBC spelling filter must include non-ASCII and control characters for final Java comparison before choosing latest matching versions. MasterActivationPostgresTest checks both mixed spelling and Unicode expansion against the in-memory view, rejection of an invalid candidate and a legacy rollback, fresh startup, and version-qualified token reuse.

Use the R1 Maven command above. The legacy canonical ID encoding stays unchanged. Before deployment compare prior IDs from any non-root casing environment and confirm matching historical mappings. Never rewrite past IDs to normalize spelling.

## 02A.2b Java observation checks

Run KiteObservationTest for signed change, every word mutation, immutable ranks, receipt skew and mode changes. RustFrameForwardingBridgeTest uses a simulated IPC failure to check Java fallback. CommittedTickPersistenceTest uses an embedded transactional Kafka broker and PostgreSQL for exact identity, SQL, local gzip and replay. The gated application test exercises cold Redis reads and a one-nanosecond update. Use both integration gates in the command above.

The optional wireObservation is described in the downstream contract. Preserve the original tick fingerprint and stop for conflicting evidence. Keep KI-69 through KI-72 open until the separate obligations are qualified.
