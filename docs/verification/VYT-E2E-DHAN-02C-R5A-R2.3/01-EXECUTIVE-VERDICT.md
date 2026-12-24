# R5A-R2.3 | Scoped result

Three reproducible failures in R2.2 were corrected on the tested paths. The admitted canonical identity now survives the outage after validation. The 103 quote retains 1000 OI, 200 volume and 101/106/92/100 OHLC from frame 2, while the current fields stay absent. The 10:00:02 IST floor rejects 99 and a newer 105 succeeds. Authoritative index and equity baselines no longer need impossible fields. A new master, token or process source needs independent proof. Acknowledged recovery of an independent contract never settles the old contract's raw obligations.

| Dimension | Verdict | Boundary |
|---|---|---|
| Mapping failure containment | PASS | Tested post-validation outage and worker faults |
| Financial field accuracy | PASS | Inspected prices, quantity presence, prior provenance, timestamps and clocks |
| Processing correctness | PASS | Explicit decisions in the tested direct, ingress and managed routes |
| Instrument-aware repair | PASS | Synthetic supported projections, including zero quantities |
| Ownership and generation | PASS | Managed gateway and pinned activation only |
| Historical identity | PARTIAL | Tested activation vintage, rollback and token reassignment only |
| Data completeness | PARTIAL | Corrected route reconciles three ticks. Original incident gaps remain |
| Durability | PARTIAL | V57 marker and context restart, no proof for a crash before persistence |
| Regression | PASS | 1,276 fresh Java cases, 103 Flink and 122 Rust retained, 1,501 total |
| Overall qualification | PARTIAL | Unexercised boundary combinations are explicit in 14 and 19 |
| Production | BLOCKED | Historical obligations, deployment gates and live authority remain open |

The main suite ran clean with both gates. No missing previous identities or skipped tests. The 12,000-transition model is distinct from the real integration cases. Results, original red fixtures, attempt dispositions and the offline verifier accompany this report. No new live capability is enabled.
