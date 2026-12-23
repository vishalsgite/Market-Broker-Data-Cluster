# Remaining gaps

## Correctness, coverage and authority

* **KI-76 PARTIALLY VERIFIED.** The tests exercise actual force and rename, queue boundaries, file mutation, restart and broker recovery. A memory submission does not carry a durable promise. A refusal can leave a real coverage hole. Preserve the recorded gap even after the local queue becomes empty. A physical power failure during a write and host loss of private storage are unverified. The actual battery interruption occurred outside the active offer processes.
* **KI-77 PARTIALLY VERIFIED historically. R1 repeatability FAILED.** On an externally powered sustained run, the writer stopped advancing for longer than the bounded queue could absorb. Exact trace in report 07. Do not assume that a refused provider frame will be available again. Keep failed coverage explicit. No acknowledged loss was established. Full reconciliation of that attempt remains UNVERIFIED. The failure-path exporter in this package cannot reconstruct historical SQL observations.
* **External effects BLOCKED.** With revocation after local acceptance, 48 local updates coexisted with only 24 authorized Redis writes. The check precedes an external command. No proof of atomic cross-destination revocation, broker socket closure or independent-host takeover. The R5A activation restrictions remain. Do not use L1, a lag sample or a completed ownership transaction as proof of fresh eligible data.
* The previous 78 scope decisions in report 21 are preserved verbatim. No upgrade of distributed fencing, archived authority, topic incarnation, retention, broker completeness or live feed capacity follows from this test. The isolated broker has no replicated durability. No production PostgreSQL migration, provider connection or downstream change occurred.

## Deferred performance findings

Opening failed five individual p99 gates. Mixed 1,000/s failed one p99 and growth gate. Hot concentration failed one p99 and had another 120-miss trial. Shared clusters include passing trials. The two exported durable 900 s p99s satisfied 100 ms but one run exceeded both tail objectives. See preferred.csv for every evaluated target. Only the individual tested distributions are supported. A passing high rate does not certify every lower rate or every power condition. No hardware ceiling or defensible production headroom was established.

The historical 240/s trigger is unresolved. Deliberate barriers show overlapping signatures. The current opening still includes first consumer, serialization, database and replay costs. We observed file-handle open as the largest part of read time. Neither the Windows kernel cause of a delay nor a causal power effect was isolated. No sample was dropped for thermal, AC, antivirus or scheduler variability. The exact OS contribution and commit visibility between observer queries remain unknown.

No further dedicated latency work is scheduled by this package. Record new correctness failures against the existing custody, continuity and authority gates. Do not widen queues, suppress adverse attempts, infer missing observations from aggregates or promote shadow data.
