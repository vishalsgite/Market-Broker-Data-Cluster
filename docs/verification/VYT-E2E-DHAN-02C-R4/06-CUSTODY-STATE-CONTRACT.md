# Observable states

| Stage | Meaning | Recovery |
|---|---|---|
| Socket and fragments | Current generation checks, original receipt, assembly | Incomplete callbacks have no custody |
| Capture and offer | Provider, generation, frame, session, master and economic digest bound | Refusal is missing coverage |
| Submitted, dequeued, collecting | A future is outstanding. Demand may continue in opt-in mode | Memory can disappear |
| Serialized, writing, forced | Temporary evidence may exist | Hold for diagnosis. No automatic replay |
| Renamed | Immutable ready file is restart-discoverable | Index rebuilt under the directory lock |
| Indexed, future completed | Positive local admission only after force, rename and indexing | Exact original coordinates |
| Submitted over IPC | Per-frame and per-packet outcome unresolved | Retain originals |
| Broker acknowledged | All required outcomes semantically reconciled | Advance cursor or retire. Physical duplication still possible |
| SQL committed | NativeInbox atomically records evidence and typed components | Reconcile exact duplicates using original identity and first knowledge time |
| Offset committed | Bounded poll completed | Restart depends on broker continuity and retention |

Local retirement follows validated publication and may precede SQL. The local directory is never the SQL consumer checkpoint. Memory pressure has explicit refusal. There is no weaker fallback to an unforced file. The default synchronous route remains available. The deferred route bounds queue and group sizes and wait, but an operating system stall can exceed a collection interval.
