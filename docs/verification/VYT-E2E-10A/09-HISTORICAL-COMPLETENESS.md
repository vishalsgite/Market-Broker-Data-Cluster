# Historical qualification

## Request and coverage boundaries

The red control admitted a successful Kite response after session rotation, defaulted absent requested OI to zero, truncated fractional counts and encoded a date using the host calendar. Java 21 loopback tests now reject retired responses, invalid counts and missing requested OI, retain zero and encode exchange-local times in IST. The former gap between chunks lost an adjacent Dhan minute and invalidated a daily boundary. The transport and worker now enforce contiguous half-open windows.

HistoricalCoverageGapDetectionServiceTest.exactScheduledCoordinateSet checked the following independent expected coordinates. The 375 count applies only to regular eligible 09:15 to 15:30 IST minute windows in this fixture.

| Case | Expected | Seen | Missing | Repeated | Result |
| --- | ---: | ---: | ---: | ---: | --- |
| Full | 375 | 375 | 0 | 0 | COMPLETE |
| One interior gap | 375 | 374 | 1 | 0 | PARTIAL |
| Hidden gap | 375 | 375 | 1 | 1 | PARTIAL |
| Duplicate edge | 375 | 376 | 0 | 1 | PARTIAL |
| First or last missing, tested separately | 375 | 374 | 1 | 0 | PARTIAL |
| Disjoint gaps | 375 | 372 | 3 | 0 | PARTIAL |
| Empty | 375 | 0 | 375 | 0 | MISSING |
| Holiday | 0 | 0 | 0 | 0 | No ledger write |
| Short | 105 | 105 | 0 | 0 | COMPLETE |
| Special | 60 | 60 | 0 | 0 | COMPLETE |
| Delayed coordinate before and after | 375 | 374 then 375 | 1 then 0 | 0 | PARTIAL then COMPLETE |

DatasetManifestService formerly returned COMPLETE for a successful chunk missing one required minute. Production evaluation now checks the job's archived coordinates, including equivalent origin links, against the clipped session. A gap or failed evaluation yields PARTIAL. Unobserved intervals are unresolved. Silence cannot establish the absence of trades. No synthetic fills are used.

Ordered and shuffled eligible candles independently give OHLC 100, 105, 98, 102, volume 45 from counters 100, 115, 115, 145 and closing OI 490. A B A C with C financially equal to A yields cumulative effects 1, 2, 2, 3.

BackfillReplay halted a child JVM after two committed bars on disposable PostgreSQL. The successor fetched only the remaining window. A repeat job linked the same four logical archive intents. Two overlapping jobs on another contract retained 100, 105, 98, 102 and quarantined a delayed 107. A third synthetic response omitted 09:16 IST. All three supplied bars reached the four-slot grid and only 09:16 was missing. Two independently exhausted 429 and timeout windows did not prevent the next instrument from completing.

## Archive and revisions

LedgerBridge checked a fixed Dhan bar for token 50002 at close 102.25, zero volume and absent OI, and a separate rolling CE ATM record at close 126.25 and IV 18.1234. Each topic retained one committed record at offset zero, read twice. RollingRead passed those bytes to the Flink decoder and row converter, then used a fixture Iceberg append and pinned query. The separate gated Flink run exercised real checkpoints, restart and committed versus aborted revisions.

HIS-30 remains blocked for an approved fixed-chart amendment. A changed ordinary bar conflicts with the retained 102. A separate explicit sequence 1 stores 105 and its own knowledge clock. GET /api/v1/hybrid/fixed/{token}/evidence accepts provider, canonical, interval, start and optionally revision or conflictId. It returns the original and matching candidate separately, preserving detection time and any existing knowledge time, with analytics disabled. Ordinary fixed replay remains revision zero and withholds a conflict. Distinct live-origin corrections replay 100, 102, 101 at their original cutoffs.

Broker evidence establishing amendment identity and availability is required before implementing a promotion and approved sequence workflow. Overnight authority still requires the full dated mapping. Neither rolling options nor continuous futures can fill a missing exact contract. Exchange halt evidence remains unqualified under TIME-14.

## Additional failure injections

- The Kite duplicate control on the reviewed source sent two conflicting 09:15 values without a preceding exclusive-edge assertion. It returned normally. The updated client rejects the response.
- A full-width 09:16:01 UTC minute passed the former backfill write gate. With the configured dated session, the updated worker records MISALIGNED before the batch reaches storage. A retry at 09:16:00 UTC persists both valid coordinates. The guard applies to misaligned intraday starts within a known session. The separate coverage check still governs dates outside it, shortened final intervals and daily provider conventions.
- BulkInterrupted paused approval 112 after 111 became visible inside the transaction. An outside reader saw none. Cancelling the statement with SQLSTATE 57014 rolled back both. A fresh request inserted two and its retry reported two duplicates. Crossing the approval boundary remained denied.
- CorporateAndCandle ran two overlapping backfills over four coordinates. The original live close 108.25, volume 45 and OI 490 remained unchanged. The independent historical close 100, volume 100 and OI 0 remained in the archive intent. Two service-generated synthetic minutes had zero ticks and were ineligible. The real observations replaced them. No automatic imputation was enabled.
- A child process stopped at exit 89 before the finalizing transaction committed. One reconstruction obligation survived. Recovery from the five committed rows including the baseline produced one new minute with four contributions, OHLC 100/105/98/102, volume 45 and closing OI 503. Replaying the inputs produced no extra revision.
- A partially covered master minute keeps its durable reconstruction key with NO_CONTINUOUS_MAPPING. It cannot produce a base candle, block later qualified work or acquire an earlier master by fallback. The separate DAY-MAPPING probe later supplied matching coverage and produced each target exactly once. See the [before and after check](04-BEFORE-AFTER-REMEDIATION.md).
