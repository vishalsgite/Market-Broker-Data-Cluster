# FINAL-FIX-01 transport and custody controls

These are offline component and integration witnesses for the coordinated candidate. The transport-only comparison used the MBDC baseline `6bc1fb9537c72c5a9665abd0a3ebd56eb7ed47cb` plus the same new fixture on both sides. Later controls below use the shared application packages and separate paired fixtures. Counts below are test occurrences, including controls repeated when hardening the specialist channels. They do not count as additional scenario IDs.

## Dhan SQL interruption, recovery and slot safety

The pressure fixture ran a packaged synthetic BSS, MBDC Spring components, a JDK WebSocket against two independent loopback peers, embedded PostgreSQL and one embedded Kafka broker. The provider mapping inputs were synthetic. The first peer delayed its closure reply on a fixture barrier. Only one managed ordinary connection was available. After both initial subscriptions we held a PostgreSQL SHARE lock on `dhan_acquisition` for five seconds and delivered a single frame of twelve price-less OI updates. The transaction failed after local force. No new price was inferred from OI.

* Before the correction, PostgreSQL canceled the insert. Retirement scheduled reconnect attempt one and the connection entered RECONNECTING. The pending receipt still had no resolution at the 15-second assertion limit.
* The callback had thrown past the JDK listener. Local transport failure cannot establish peer closure. The roster worker also made recovery of the sealed frame wait for drained transport charges. Separately a retry consumed while the gateway was unavailable could return without either a connection or a continuation.
* With the correction, the listener reported SQLSTATE 57014 and requested orderly closure. It kept receiving solely to observe peer closure. The owner recovered the twelve records on the original master while the charge was still held, before any replacement connection. After the actual peer reply, both subscriptions resumed under a replacement roster and a fresh FULL arrived. All thirteen original and new delivery identities matched SQL content and independent read-committed Kafka payloads. Each carried `analyticsEligible=false`. Market coverage remained unresolved. This deliberately short test used a one-second initial roster retry after releasing the SQL lock on both builds.
* The focused pressure and authority group passed 56/56. Later handshake, manager and specialist hardening passed 35/35 including repeated controls. JDK loopback tests cover grant loss mid-upgrade, retirement traffic and delayed closure. The specialist test injects write failures on quarantine, disconnect and 806 packets using doubles. It requires closure demand and prevents a new channel before peer proof. It is not evidence of a licensed specialist feed.
* Reconnect continuations are attempt-fenced and run on existing roster reconciliation. A timed-out handshake, transport error or locally completed close never frees a slot by itself. See [operations](../../09-operations/CONFIGURATION_REFERENCE.md#dhan-acquisition-recovery) for unresolved charges and the independent cold-review protocol. 806 and DH-902 stop that Dhan account. Tests cover separate account scope, restarted consumers, stale reviews and a subsequent independent denial. They do not prove real product rights.

The supplied four immutable historical files contain 12, 25, 35 and 50 distinct deliveries (L03, L06, L09 and L12). Filename digests and 122 unique member identities were checked. Original compatible roster and authorization SQL state was unavailable for replay. Fresh test results cannot resolve those historical identities. Preserve the earlier 236 inferred coordinates, three volatile obligations and socket writes without application proof separately. Do not infer tick or depth restoration from chart bars. L09 has no retrospectively proven SQL exception.

## Kite routing, trace coordination and native retirement

The restricted seven-token fixture placed all tokens on lane two of four with the old low-bit modulus. Folding token bytes gives lane counts of 2, 1, 2 and 2. Ordering tests exercise FIFO, an independently blocked token, a full lane, a routing exception and bounded delivery diagnostics. Changing the distribution requires a drained, fenced replacement. No single key is parallelized. The router reports route returns separately from refusals, exceptions and outstanding work. Only the custody and projection ledgers can prove durable completion.

The previous synchronous 1024-ID Redis reservation failed on the routing path once remaining trace IDs ran out. With one warm-up ID and 3100 healthy IDs, exactly 995 remained. Stopping the Lettuce client caused 2105 failures on the next 3100 attempts. The corrected allocator prefetches a single bounded Redis range and preserves the persistent counter. The lifecycle checks used disposable PostgreSQL and Redis. The server fault changed only the private container listener, reset the client and proved that the counter was inaccessible. Each arm used a managed FULL write and read. The following totals are allocator-loop elapsed times and exclude the quote operation and connection restoration.

| Build | Arm | Requests | Failures | Elapsed ms | Fresh FULL read |
|---|---|---:|---:|---:|---|
| Frozen | Healthy | 3100 | 0 | 33.6502 | Yes |
| Frozen | Client stopped | 3100 | 2105 | 33.9781 | Withheld |
| Candidate | Healthy | 3100 | 0 | 20.3801 | Yes |
| Candidate | Client stopped | 3100 | 0 | 15.3569 | Withheld |
| Candidate | Server unreachable | 3100 | 0 | 10.7013 | Withheld |

The frozen test stopped at its first failing assertion. Both candidate restoration checks required a fresh FULL after connectivity returned. The 9301 distinct candidate trace IDs, including warm-up, fit within a single initial range. Separate exhaustion and concurrency tests verified failed prefetch, rejected range reuse and two allocators. Cold starts and longer outages still require available Redis and a preserved counter. These timings establish neither matched financial throughput nor the cause of each of the old 23665 missing L12 inputs. Historical exception and rejection counts agree with the deficit, but lack the complete identity proof needed for attribution.

The cache, ordering and native group passed 42/42. A controlled native spool timeout after 409.7 ms retained two pending records and the lease. A competing open remained fenced and recovery consumed the retained records exactly once in this fixture. That check does not diagnose the timing of the earlier SUP-CLOSE-01 incidents. No native production change was justified by this control.

## Dhan coverage and historical rate controls

The transport correction retains the coarse V54 execution warning. Known Dhan-only interruptions also record Dhan-scoped V60 evidence. A transport gap alone cannot establish a gap on the independent Kite socket. Ambiguous failures such as shared SQL issues retain owner-wide scope. The PostgreSQL control exercised repeated registration and the independent shared interruption case.

A separate local fixed-history HTTP test received 429 with one second of Retry-After. On the frozen client the next request reached the server after 226.3784 ms. On the candidate it reached the server after 1065.3224 ms while the same historical session remained active. The first attempt at this comparison incorrectly required a live credential predicate for the historical fixture. The two reported runs instead verify the same active historical session before and after the retry. The candidate history and scoped-gap group passed 65/65 including rolling-option, entitlement, specialist and connection controls repeated from earlier groups.

The fixed-contract and rolling-option clients share one in-process historical limiter. A valid 429 delay now extends a common monotonic hold. Waiting callers recheck that hold before admission. Already admitted requests cannot be recalled. A delay greater than the available waiting budget causes explicit capacity rejection and preserves the hold for subsequent calls. A malformed or expired date falls back to the existing bounded retry policy. The hold does not imply a session expiry or grant, does not modify the independent persistent option-chain cadence and does not coordinate multiple historical processes.

## Coordinated application and authority checks

The remaining witnesses used actual MBDC classes extracted from Spring Boot packages and isolated loopback providers. Each row describes the boundary observed. Multiple rows can exercise the same scenario. Counts are individual assertions. No entitlement, live testing or downstream numerical readiness follows from this table.

| Control | Checks | Observed result | Limit |
|---|---:|---|---|
| Competing acquisition, fixed charts and chain | 68 | LOAD-05, IX-PAIR-11 and IX-SCALE-15/16 matched 8 Kite and 19 Dhan deliveries with SQL and independent Kafka observation, plus four chain records. The six-request history pressure case stayed within five per second. Retry after 1001.0894 ms. Review retained 100.25 before correction and 100.30 after. | Chart and chain acquisition exercised their production clients directly. No claim about automatic job scheduling. |
| Commercial denial across roles | 12 | A live 806 stopped acquisition. The separate historical JVM and a cold G2 client both withheld chart requests. A subsequent cold start read an independent review tied to the exact denial and allowed new calls. | Synthetic reviewer, local ledger, isolated gateway and roster collaborators. |
| Historical field decisions | 30 | Six fields, five decision variations, 360 SQL decision rows and 90 immutable heads across two writer lifetimes. Independent provider, account, product and contract controls. | Producer evidence. A later grant cannot alter a previously known decision. |
| Ordinary and specialist disconnects | 249 | Independent Kite remained healthy during Dhan controls. A separate 15105 ms Kite silence preceded the 806. A G1 DH-902 blocked further dispatch after G2. Ordinary and depth20 subscription limits held. | Transport collaborators isolated. No attribution of the historical stall to 806. |
| Restart after SQL insert | 22 | Two controlled child process exits, first on input and then on replay, before commit. A fenced third owner recovered one OI-only delivery with unchanged original clocks including 987654321 nanoseconds, one SQL row, one typed observation and one committed record. | Only after proven child exit and exact SQL fencing. The charge for the expired process stayed unresolved. The first fixture attempt stopped on peer reset in teardown. |
| Two packaged session issuers | 57 | Both consumers rejected wrong scopes and stale revision extensions. Rotation between status and G1 credential read returned 409, followed by a fresh G2 read. Peer subscriptions reflected a roster change during reconnect. | Synthetic status variants. An independent consumer stub received only a heartbeat. |
| Four-channel handover | 56 | After proof of closure the ordinary, depth20, depth200 and CAS subscriptions resumed under G2. Typed FULL retained zero OI and QUOTE had no OI. Both signed chain deltas and all 220 specialist levels matched. Operator withdrawal stopped G2 delivery. SQL backlog moved from 4 to 13 to zero. The independent reader matched all 13 identities and payloads. | Confirmed fixture writes alone cannot establish retired callback receipt. An intentionally unsent price remained absent and coverage unresolved. Only shared capture time was available on the chain. |

The handover used a synthetic master, approved test sessions, a JDK WebSocket transport, loopback REST, PostgreSQL and Kafka. Application notification of local withdrawal appeared after 258.896 ms. All four peers had drained by 473.712 ms. These are individual observed intervals with explicit polling and barriers. They establish no recovery SLA. Dhan acquisition remained analytically ineligible.

The coordinated evidence directory retains independent scripts and original trial namespaces under `evidence/transport`. Use the paired build inputs, isolated resources, and reproduction commands in `transport-supplement.md` for the above controlled fixtures. See the [operations runbook](../../09-operations/RUNBOOKS.md#diagnose-custody-stalls-and-market-gaps) for release and fencing hazards.

## Reproduction

Use Java 21, the offline Maven cache, isolated test infrastructure, a local Redis test image and an independently packaged BSS. Set the PowerShell variable `$jar` to that executable JAR. No live profile is required. The baseline pressure comparison needs the same fixture methods and loopback peer on the baseline source. Remove only the new calendar attestation stub when using the pre-attestation repository. The baseline cache comparison uses the identical RedisTraceCustodyTest.

```powershell
mvn -o -B test "-Dphase9.bss=$jar" "-Dtest=DhanAcquisitionTest#sealedFrameRecoversBeforePeerCloseAndSubscriptionsResume,DhanWebSocketConnectionManagerTest,DhanDenialsTest,DhanRetirementTest,DhanWebSocketFrameListenerTest,DhanAuthServiceImplTest,DhanEntitlementTest,JavaNetDhanWebSocketClientTest,ReconnectManagerTest,DhanSpecialistRecoveryTest"
mvn -o -B test "-Dtest=RedisTraceCustodyTest,TraceReservationTest,InstrumentPartitionRouterOrderingTest,IngestionWorkerBatchIsolationTest,RedisQuoteCacheWriterTest,ReplayTimingTest,AuthorityReviewTest,QuoteRecoveryTest#failedFullCannotBeRepairedByPriceOrQuote"
mvn -o -B test "-Dtest=DhanHistoricalClientTest,DhanRequestRateLimiterTest,DhanRollingOptionClientTest,DhanEntitlementTest,DhanSpecialistRecoveryTest,GatewayGenerationTest#dhanTransportGapRetainsOwnerWarningWithoutInventingAKiteInterruption,DhanWebSocketFrameListenerTest"
```

The pressure control and the trace comparison use different populations. Keep these separate from the main workload and endurance results.
