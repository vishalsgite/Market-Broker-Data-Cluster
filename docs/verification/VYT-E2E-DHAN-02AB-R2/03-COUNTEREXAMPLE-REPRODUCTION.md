# Independent reproduction

The same permanent R2ReviewTest methods ran before production edits and after fixes. The initial 13 cases had eight assertion failures and one error. The last focused run also includes an old-projection check and the other suites. Compare [before](results/Spre.txt) with [after](results/Sendfocus.txt).

* R2-01. The real decoder, normalizer, quality window, service, publisher and circuit breaker ran with controlled Kafka outcomes and a disposable disk. OPEN accepted locally once with zero send and zero fallback. A synchronous throw made one send and no fallback or local event. Both retries failed quality. Exceptional futures already spooled once. Acknowledged sends did not spool.
* R2-02. The decoder delivered three 184-byte packets with volumes 100, 120, 140 at second 59 followed by 150 at second 61. Both ingress delays were 25 ms. Validation ran in capture order, aggregation in each listed order. Four permutations and the repeated terminal packet produced inflated successor deltas. The actual aggregator accepts a missing predecessor only through late handling after the minute rolls. The permutation test demonstrates the defect at the aggregation boundary. It does not prove a specific production scheduling interleaving.
* R2-03. Four venue and segment pairs resolved from a canonical L1 fixture. After the change only NFO and NFO-OPT together resolved. No live call site of getBoundQuote was found. This is a reachable internal API defect.
* R2-04. A qualified price with a null cutoff threw NullPointerException. The typed API now returns false. Live candle aggregation independently checks its configured clock policy.

The separate Spring test used synthetic inputs, an isolated master and disposable resources. It checks real routing, liquidity, candles and cache on A?B?A. The fault timings are component injections. No market session or broker behaviour was inferred.
