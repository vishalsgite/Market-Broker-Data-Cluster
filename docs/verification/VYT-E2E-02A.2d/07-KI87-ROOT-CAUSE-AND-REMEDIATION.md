# KI-87 remains partially qualified

## Reachable on the original implementation

A disposable owner with a real V56 activation publishes FULL 101, OI 500 and cumulative volume 100. It enqueues FULL 102 with OI 1000, volume 200 and a 10:00:02 IST exchange clock. A child JVM loses the mapping table after enqueue, preventing both qualification and durable V57 recording. A separate child stops before the worker runs. Each exits 87 without shutdown cleanup. The retained PostgreSQL and Redis resources are reused. A fenced successor offers LTP 103. No V57 failure row exists.

With an unexpired head, the old owner or source change guard already rejected the LTP. **The exact stale 500 and 100 combination was not reproduced.** After forcing both SQL expiries, evicting fixture aliases and changing owner again, every public read returned 103 with no prior fields. No obligation was visible to the worker. The in-process gap was gone, the prior head query excluded expired rows and the old rotation check required a head. This is incomplete eligibility through expiry. The control uses explicit expiry rather than waiting on TTL.

## Correction

The existing synchronous V54 claim inserts an execution and advances high_water before live admission. On a later managed gateway, an absent valid head now requires an independent capability-complete baseline, even after expiry. A complete live index requires its genuine wire clock and OHLC, no synthetic derivative quantities. Equities need volume, derivatives also need OI. The usual activation, ownership, ordering, V57 and Redis proofs still apply. A new baseline does not inherit prior fields across owners. Redis expiry still controls availability. Advancing a persisted canonical clock no longer discards its economic or receipt bounds when the visibility TTL expires. Clockless partial input may consequently remain unavailable until a valid baseline.

The child tests use the managed cache API with a controlled executor. The post-fix matrix adds death immediately after the actual Redis command before the SQL head commits. All four reads withhold 103 both with and without expired evidence. A complete 105 with OI 2500 restores a new current quote with no inherited history. The R2.3 application path separately exercises the failure after validation and preserves the canonical admission binding. It is not the same process kill.

## V57

Previously an ignored update still returned true. Equal receipt time allowed a lower delivery to displace a higher one. Now a same-source position must increase lexicographically by frame, packet and component. Changing source requires a strictly later receipt to replace the position. Both updates exclude an older gateway. Receipt and economic floors advance independently under the pinned transaction. A delayed earlier delivery may strengthen a floor without replacing the position. A dominated retry returns false and cannot increment incidents. This conservative result is observable as UNRECORDED on the writer path. It is not a count of missing ticks.

The FOR UPDATE read and repaired update share a transaction. The additional incidents comparison rejects a stale repair token. The concurrent test checks receipt +2.000000002 seconds, position 2/1/2, floor +5 seconds, no stale repair, no partial or regressive publication and head-linked completion at 106. Repaired means this projection can resume. It says nothing about prior raw custody.

The execution is a coarse witness. If all per-delivery recording failed it cannot recover an unknown stronger exchange floor or enumerate missing data. The design assumes the V54 authority history survives. Loss of the authority database, restoration of an old snapshot, independent-host split authority and provider-side gaps are outside these tests. Do not qualify KI-87 globally or treat the first valid replacement as recovery of the original 102.
