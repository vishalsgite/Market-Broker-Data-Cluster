# Failure evidence and retest

The [register](03-DEFECT-REGISTER.csv) records the first incorrect stage, stimulus, outcome, production path and named regression for each change. A catalog case can exercise several changes. Conversely, one change can resolve multiple cases. The supplemental faults F22 and F26 have their own entries.

| Boundary | Original observation | Retest |
|---|---|---|
| BSS and MBDC authorization | A repeated identity member could be accepted. A contended validation read the earlier joined session, producing eight revalidations. | The malformed result is withheld. The same 20 concurrent requests cause one revalidation. History-only Kite can poll with zero sockets while Dhan owns live data. |
| Roster and session | Equivalent numeric strikes lost a PE or an outer wing. Dispatch was insufficient to link a live quote. A reallocation inherited a receipt clock. | Numeric pairing, current owner, socket, master and mode are checked. The real six-member dispatch produced an authorized reference. Repeating the allocation retains the later receipt, while a new allocation starts without it. |
| Historical intake | A response outlived its grant, missing OI became zero, fractional counts were truncated and the outbound date depended on machine settings. Window boundaries could skip or admit the wrong coordinate. | Deny the retired response and invalid values. Keep explicit zero, IST representation and contiguous half-open coordinates. |
| Historical claims | A successful chunk with 374 of 375 required coordinates could yield COMPLETE. Membership had no point-in-time withdrawal clock. | The gap forces PARTIAL. V66 supports knowledge-qualified membership. An unexplained changed chart remains a conflict. The new reader exposes both pieces of evidence. |
| Broker products | DH-902 could reject a credential. A 45-second delay allowed a new request after three seconds. Invalid option chain prices passed. | Deny Data API use in the process, retain the credential, persist the longer delay and quarantine malformed chains. Opt-in quote and coverage readbacks now expose absence. |
| Time precision | A split and membership were visible one nanosecond early. Storage rounded down a finer dividend publication. A minute began one second after its grid coordinate. | Reject unrepresentable source clocks, floor read cutoffs and check alignment against the dated session before the write. Both reference-data and candle defects have permanent post-fix regressions. |
| Failure handling | Immediate Kafka send failure could miss the emergency spool. Concurrent alert attempts yielded 101 notifications for 100 keys. Closing one failed transport could prevent the next peer seeing a close. | Immediate and deferred failures reach the same spool path. Both unavailable is explicit. Exactly 100 notifications in the contention case. The second peer sees one disconnect request and a close. |

## Attempt history

Original red controls, scratch compiles and final reports are separate in the local audit workspace. For example, `preAuth`, `preStrikes`, `subBefore`, `shutdown2`, `bss/beforeKite-reports`, `bss/origBurst`, `wire/before.log` and the historical probes preserve the prior behavior. Reproduce using the named regression against its reviewed parent with only the applicable test ported, then against the implementation revision. New APIs and the V66 extension require the implementation for compilation.

A synthetic reader initially inherited the parent application event path. Closing that reader shut down live test transports. The isolated reader now inherits beans and settings without propagating a shutdown event to the parent. An independent two-peer shutdown test reproduced the production defect separately. Other harness issues included database startup ordering, fixture clocks, CLI arguments and a release assertion that ran before the peer observed closure. These attempts remain in local evidence. They do not count as catalog production failures.

HIS-30 remains limited to diagnostic evidence. The original archive and its conflict must remain separate until the amendment has an independent basis for admission.

## Clock and ownership fixture controls

The second clean attempt reported UNKNOWN_PROVIDER in CandleCoverageTest.rollupRequiresEveryMinute. The fixture used the JVM wall clock immediately after PostgreSQL stamped its proof. In 5,000 local samples, 4,179 PostgreSQL timestamps were ahead of the next JVM reading, by up to 3.7181 ms. The failed assertion did not retain both timestamps. Eight direct repeats withheld the rollup one nanosecond before the final SQL clock and authorized it at that clock. The test now verifies both boundaries and waits for the local clock to reach the recorded instant before checking the existing wall-clock assertion. No trading-time policy changed.

QuoteOrderingTest.allSchedulesAndBothRoutes also returned no current quote after ten schedules. The standalone fixture does not run the periodic registration job. Logs show the claim at 14:49:10.154 UTC and the failed transaction at 14:49:40.006 UTC against the 30-second coordination budget which starts before claim completion. The fixture now confirms its real claim before each ordering. All twelve schedules passed in the focused run. No ownership or timeout value was changed.

## Additional candidate checks

The next clean attempt, stable10, passed both checks above. It finished with 1,480 of 1,484 passed, two assertion failures, two errors and zero skips. XML reports and the original streams remain in the local audit directory. No production changes followed.

- QuoteRecoveryTest.abruptOwnerLossCannotAuthorizePartialAfterExpiry reached exit 87 for the first crash. The next child ended at its initial quote read with NoSuchElementException and exit 1 before the intended halt. The original stream cannot distinguish peer warmup from an ownership refusal. The test now requires a Redis PONG before owner registration and asserts live authority, one queued job and initial OI 500 before injecting the fault. All three child halts must still report 87.
- DhanAcquisitionTest.retainedFullPriceUsesOriginalReceiptAfterReaderRestart lost its roster. The fixture registered at 16:06:44.287 UTC and disconnected at 16:07:13.947. Its 30 s budget starts before claim completion. This isolated context had no scheduled recheck. The test now reconfirms the same generation through PostgreSQL during the 65 reads. All 67 original acquisition and typed records and the original price assertions are still required.
- DhanProductTest.concurrentLiveChainAndFixedHistoryKeepSeparateResults expected a second reservation to be denied after waiting up to 12 s to start two HTTP requests. PostgreSQL allowed it. The slot lasts three seconds. Immediate repeat denial is now checked before the rendezvous and the stored deadline must be unchanged while the two requests are in flight. The fixture still reconciles all 1,200 inputs.
- DhanWireTest.auctionAndIndexArriveTogetherAsSeparateProviderReferences exceeded the PostgreSQL transaction deadline at DhanStore.install. No wire assertion had run. This test and all deadlines stayed unchanged.

The four-case readyPeer rerun passed all four in 121.281 seconds. These are fixture and execution findings, outside the production-defect counts. The focused rerun does not enter the clean-suite totals.

## Additional candle queue defect

The first packaged incident rehearsal logged repeated scheduled IllegalStateException events after a minute boundary. Its redacted output did not identify a complete stack. An independent, deterministic PostgreSQL test used the actual reconstruction, queue, candle store and archive publisher with controlled mapping responses. In deferRed, a tick at 04:30:05 UTC had a pinned canonical identity but incomplete coverage over the whole first minute. A second tick at 04:32:05 had fully resolved coverage. HistoricalArchiveEventPublisher.requireIdentity raised NO_CONTINUOUS_MAPPING. The transaction restored the earliest ready item on every failure. No later candle was reachable through the normal ordered sweep.

The correction checks archive identity before any candle mutation. Only a specific identity gap takes the existing durable deferral path. The original archive check still runs at write time. Database and publication failures continue to abort the transaction. In deferGreen the later minute closed at 105 with volume 45 from 145 minus 100. The first job retained the precise reason. Reopening the worker did not repeat the later intent. After authoritative coverage was supplied, a new sweep left two unique minute effects, two archive calls, zero duplicate corrections and no pending job. Eight tests passed. The interval, eligibility and economic clocks were unchanged.

The complete corrected build, settled10, passed 1,485 of 1,485 including this test. The database test uses controlled interval coverage and a recording archive repository. Application-level archive publication and replay have separate witnesses.
