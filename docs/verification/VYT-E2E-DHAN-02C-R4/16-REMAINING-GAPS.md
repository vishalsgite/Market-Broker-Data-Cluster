# Release restrictions

The [traceability register](15-REQUIREMENT-TRACEABILITY.csv) carries forward all prior gates. [R3 residual risks](../VYT-E2E-DHAN-02C-R3/21-REMAINING-GAPS.md) remain applicable except for the tested local recovery improvements.

* KI-76 remains open. An unconfirmed memory offer can disappear, an acquisition refusal is missing coverage, and disk or host failure can destroy a marker. No exact count is recoverable from an owner interval. The original binding must still exist. The producer can redeliver after an ambiguous outcome.
* No distributed epoch, shared-volume fencing, topic UUID continuity, retention guarantee, offset reset safety or production archive reconciliation was established. The replay order covers the locally pending snapshot. Late arrivals still need downstream temporal authority.
* KI-77 failed the final sustained latency comparison and remains open operationally. A single producer, one broker, one partition, synthetic prices and loopback PostgreSQL do not qualify a market opening, hardware outage or full deployment. The maximum tail and startup variability need further investigation.
* Existing downstream precision, provider semantics, live entitlement, original master availability, legacy identity, full archive, cold reader and independent historical role restrictions remain unchanged. Production acquisition remains blocked. Native shadow remains opt-in. No new instrument, live provider, activation flag, service dependency or schema change.
