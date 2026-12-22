# Proposed review handoff

1. Establish a durable external record of acquisition epochs with provider, roster, connection and fenced generation. Test overlapping hosts, stale replacement and lost authority during every commit boundary. Keep replay of legitimate previously admitted work independent from new admission authority.
2. Bind custody to original topic identity, partition lineage, broker offsets and retention history. Exercise topic recreation, compaction, retention loss and cross-host restarts before claiming continuous coverage.
3. Retain immutable interpretation snapshots and validate full historical reinstatement. Require point-in-time proof before promoting any withheld observation.
4. Stress startup with delayed broker metadata, unavailable SQL and simultaneous replay under real deployment limits. Measure per-event tails at opening and investigate isolated 240/s outliers. Separate readiness to acquire from settlement and from coverage assurance.
5. Qualify the target filesystem, supervisor termination budgets and hardware power loss. Reconcile explicit shutdown timeouts and operator gap disposition before production use.

These are open proposals for independent review. R5 has not started.
