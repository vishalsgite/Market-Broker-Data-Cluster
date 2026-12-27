# Dual-provider day and recovery rehearsals

The opening fixture specifies the full expected multiset before transmission. Two independently bound packaged BSS processes provide grants to the MBDC Spring Boot application context. A routing substitute directs the actual WebSocket clients to private peers. Instrument and session responses are synthetic. The application uses real TimescaleDB, Redis, an isolated Kafka broker, the source stores and a separate read_committed consumer.

## Rehearsals

| Run | Declared inputs | Evidence |
|---|---|---|
| MarketDayIT base | Three six-member Kite frames. Dhan G1 six ordinary and two specialist, G2 two ordinary. | 18 Kite and 10 Dhan. All 28 unique deliveries, zero pending. Kite pins installed by fixture. |
| Boundary | Replace seeded pins with six real manual FULL dispatches. Add a Dhan master change, fresh spot and future at 101.75. | 30 unique. Eight pending across policy change. Two pending across the Dhan session change. Post-assertion teardown exposed M7. |
| Paired schedule | Repeat the 30 positions and send a matched pair each minute from 09:15 through 15:29 IST. | 393 Kite, 387 Dhan. Expected 766 distinct field combinations with multiplicity, 780 unique delivery IDs. All read back at the committed offsets, zero pending. |

MarketDayIT activates the dated resolver before allowing use. The opening spans NIFTY, India VIX, an equity, a future and a CE/PE pair. It includes a 20-level ask and a 200-level bid. The first price and volume come from Kite. Dhan supplies OI. A new policy creates a separate volume baseline. A fresh reader replays the earlier decision without making it current. An incompatible change under an unchanged version is rejected.

Both BSS processes restart separately over retained state. Kite stays usable across the Dhan restart. The boundary fixture swaps Dhan masters, then replaces both grants separately. The two G1 additions and the two new G2 observations cross the Dhan publication boundary without relabelling. The input manifest fixes source, native ID, product, prices, tier, cumulative count and multiplicity. Actual source delivery keys are checked for uniqueness and the retained wire and event evidence is compared across committed reads. The Dhan archive contribution count must be zero.

Each virtual minute adds 45 to the independent provider counters from 1,000,000, with prices 100.25 and 100.50. The counter identifies the minute. Both sources arrive through real sockets with real receipt clocks. At close the cache and selected counter are 1,016,875. The selected reference price is Kite 100.25 with Dhan OI 5,000,000. The counter is never the sum of the brokers.

## Additional days and limits

- The Shift fixture separately checks pre-open, a blocked SQL writer and reconnection at minute 150, close, CAS and a next-expiry subscription. Its 375 Kite records stop at raw ingress. Its 378 Dhan deliveries continue to SQL and committed Kafka.
- The independent two-session candle fixture exercises 750 actual minute coordinates and a new-session counter reset with 3,000 contributions. MarketDayIT accelerates the sender schedule only. It does not move the host clock or claim 375 exchange-timed candles from the accelerated arrivals.
- Opening burst, concurrent fixed history and chain, expiry and ATM changes, rotation under load, historical corrections, server restarts, forced process exits and post-close recovery are distinct runs in [06](06-END-TO-END-RECONCILIATION.csv), [07](07-BROKER-SESSION-QUALIFICATION.md), [09](09-HISTORICAL-COMPLETENESS.md), [11](11-FAILURE-RECOVERY-QUALIFICATION.md) and [13](13-SUSTAINED-LOAD-RESULTS.md). No cross-run sums or continuous wall-time session claims apply. Post-close restart preserves both earlier gaps. No live broker or downstream deployment was used.

## Interruption controls and fixture repairs

These are independent runs with their own disposable databases. They are outside the successful cohort. A failure to inject or restore an outage is an incomplete rehearsal.

1. packagedDay confirmed the blocked SQL writer. The broker override targeted the ordinary topic. The fixture actually uses unsigned 4,294,967,295 at future bid rank five and publishes its FULL evidence on the wide topic. A retry was never observed. This attempt also triggered the independent [DAY-MAPPING investigation](04-BEFORE-AFTER-REMEDIATION.md).
2. packagedWide verified 225 pending wide rows. packagedIsr confirmed the single broker's loaded minimum ISR configuration of two. Dispatch nevertheless acknowledged the rows and left zero pending. Neither attempt proved interruption.
3. A scratch compile without Java parameter names could not distinguish two clock beans. After preserving parameter names, stopDay2 shut down the real embedded broker and interrupted the Redis client. While dispatch was in progress, 225 rows remained pending. The embedded broker on port zero selected a different port at restart. The clients stayed on the original endpoint. All 225 timed out without confirmed delivery. The test stopped before a same-store recovery check. Those attempted publications remain unconfirmed in that aborted fixture. No later clean fixture can retroactively supply them.
4. The reusable driver now reserves a fresh loopback port number for each run and passes that number to both starts of its embedded broker. It asserts pending publication during the outage, committed readback after restoration and continued delivery for the remaining 150 paired slots. The separate packaged recovery run restarts the Redis server.

## Final package rehearsal PASS

The initial endpoint-preserving check, stopDay3, confirmed the 780 deliveries. Its cutoff still had seven unclassified candle jobs. That run does not establish candle completeness. The releaseDay run used the final jar pair from [16](16-TEST-AND-SOURCE-INVENTORY.md) and a separate fully covered opening minute. The fixture aligned to the next minute after installation as HybridGatewayTest does. Before each transmission it recorded that packet's intended token and actual source minute. After the final dispatch it waited for closure, asserted no outstanding reconstruction jobs and compared the exact committed candle population.

The final run took 394.738 seconds including startup. It executed two BSS restarts, two credential rotations, six FULL dispatches and a Dhan master change. SQL confirmed a blocked Dhan writer at slot 150. At slot 225 the broker had stopped during dispatch, Redis client access was unavailable and the original wide-depth outbox was pending. Broker startup reused the original listener port. At that point the 225 rows drained. The final 150 per provider were then admitted and published. All source delivery identities were unique. The comparison reached every committed end offset with no extra delivery. The log had no scheduled errors.

| Boundary | Kite | Dhan | Outstanding |
|---|---:|---:|---|
| After opening and rotation | 18 | 12 | 0 |
| Slot 225, broker stopped | 243 | 12 acknowledged | 225 durable Dhan |
| After broker restart | 243 | 237 acknowledged | 0 |
| Close, SQL and committed consumer | 393 | 387 | 0 |
| Finalized minute contributions | 393 | 0 | 0 jobs |

The transmitted clocks all fell in one real minute, Unix minute 29973321. Six separate Kite instruments contributed 378 future updates and three each for tokens 257, 513, 769, 1282 and 1538. All OHLC values matched the independent price for each contract. The future had OI 5,000,000 and volume increment 16,875. All six base archive intents were Kite. The accelerated schedule represents 375 matched slot pairs. The separate independent calendar suite checks 375 distinct eligible exchange minutes. No live authority follows from the virtual schedule.

Local raw releaseDay.log SHA-256 `832a7a67d7bfe9063d5d16f57bbb4e33e964bf9189e8e579a9b3c6321d56ae04`. The fixture uses [the outage variant](rehearsal/outage.py) and the packaged-class runner. Only the selected application classes, fixture endpoints and real disposable dependencies were used.
