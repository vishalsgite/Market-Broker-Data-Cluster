# Ordered publication

The per-token acceptance point remains the bounded append inside QuoteOrder. No external operation runs inside its bookkeeping monitor. TickCustody binds the exact payload reference to its reserved envelope. The ignored admission proof is local to process memory. A qualified live master and ID must still match before validation. A proved retry uses original custody without re-emitting the candle or quote event. Unidentified legacy events retain lookup semantics.

| Decision | Consequence |
|---|---|
| COMMITTED | The Redis command confirmed selection and the SQL transaction returned with same gateway and mapping authority. Only then can the L1 head change. |
| DUPLICATE | Same head delivery and same captured fields. No new effect, no gap clearance. A changed payload is IDENTITY_CONFLICT. |
| STALE | Proven older clock, position, retired activation or selection. Preserve the head. No gap clearance. |
| MAPPING_PENDING, MAPPING_ABSENT | Unfinished activation or no qualifying evidence, including missing historical or supplied ID. Withhold. |
| MAPPING_UNAVAILABLE, DEPENDENCY_UNAVAILABLE, RETRYABLE | Query aborted, database dependency failed or transient service error. Withhold and count. |
| INVALID, IDENTITY_CONFLICT, CAPABILITY_UNKNOWN | Invalid material shape, inconsistent identity or unsupported contract. Withhold. |
| AUTHORITY_REVOKED, INDETERMINATE, UNEXPECTED | No permission or proof of completion. Withhold even when Redis may have changed. |
| UNRESOLVED_PREDECESSOR, OVERLOAD, INTERRUPTED | Partial repair, refusal or interruption. Preserve barrier. |
| FILTERED, QUARANTINED | Reserved typed contract for exclusions. Upstream quality disposition remains separate. These codes do not prove dead-letter storage. |
| UNRECORDED, RECOVERED, MASTER_RECOVERY, SOURCE_RECOVERY | Diagnostic counters for failed durable recording and successful local barrier repair. Not additional deliveries. |

A failed material managed update opens an owner-local barrier. When possible a second pinned transaction records maximum receipt and exchange floors plus a delivery bound and reason by confirmed historical canonical ID in V57. Failed Redis operations roll back the selection and V56 clock. V55 protects eligibility even if the network lost a reply. Reads require authority, current mapping, matching aliases, valid receipt and no unresolved obligation. Cache expiry is not repair. A complete successor starts without historical field carry. Recovery closes the aggregate under the same transaction as the successor. Another identity may establish an independent baseline while the previous contract stays pending. V57 retains incident counts, not a tick journal.

The marker is not atomic with memory submission or an unsuccessful transaction. Loss before durable recording, including a simultaneous database outage, cannot be reconstructed from cache state. Use the original custody evidence and fail closed operationally. A process-local source incarnation is the only automatic cross-source candidate. No UUID ranking or arbitrary provider reincarnation. For externally issued generations without an authority proof, keep unavailable. See the runbook.
