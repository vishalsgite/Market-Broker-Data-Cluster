# Unchanged production and corrected production

The first five AuthorityReviewTest methods ran against the reviewed implementation with isolated service dependencies. All five failed their safety assertions. The stale socket and unvalidated control defects were reachable at listener dispatch. The forged acknowledgement used a controlled sender and an actual disk record. The binding test used the real projection. None establishes real broker activity.

~~~text
Before
CHECK forged accepted=true result=NSE/Scalar[number=777.77]
CHECK authority original=NSE/Scalar[number=120.01] scale=NSE/Scalar[number=12001] venue=BSE/Scalar[number=120.01]
CHECK owner forwarded=1 activity=2 reasons=[807] closed=1
CHECK malformed=[-1, 807]
CHECK diagnostics leaks=3
After
CHECK forged accepted=false result=withheld
CHECK authority original=NSE/Scalar[number=120.01] scale=withheld venue=withheld
CHECK owner forwarded=0 activity=0 reasons=[] closed=0
CHECK malformed=[]
CHECK diagnostics leaks=0
~~~

The results count listener callbacks and synthetic marker occurrences. The manager test separately checks credential events. Additional cases exercise replacement barriers, stale handshakes, changed settings on reopen, every truncated control prefix, unknown reasons and changed fields. A focused rerun exposed an exception-type regression for forged Kafka evidence. The inbox now preserves its IllegalStateException boundary. The initial candle fixture used the next minute's wall clock before opening the first minute. Final tests supply each tick's original cutoff and do not simulate reopening finalized buckets.
