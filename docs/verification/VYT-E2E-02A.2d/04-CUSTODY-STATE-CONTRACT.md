# What each transition proves

| State | Owner and evidence | Failure and permitted action |
| --- | --- | --- |
| Fragment observed | Listener and current transport attempt, RAM only | Never combine attempts. Mark an interrupted assembly uncertain. |
| Frame complete | Owned slice, origin and receipt, still volatile | Structural failure has no inferred financial count. Unknown upstream gaps stay unknown. |
| Identified | Delivery provider, generation, frame, packet and component, with original binding | Keep coordinates and bytes on retries. Equal prices do not imply a duplicate. |
| Waiting or queued | Java ring, TickCustody, deferred writer or bridge, bounded memory | Queue success is not durability. Refusal or unexpected exit leaves explicit uncertainty. |
| Refused | Overflow counter, V54 execution or native refusal detail | Keep the interval open. A detail failure disables native admission. Exact retries share one coordinate. |
| Durable native admission | Valid envelope, write, force, close, atomic rename, index and successful completion | Before acknowledgement inspect ready files independently. Writing remnants stay isolated. Do not infer directory persistence through physical power loss. |
| Publication pending or unknown | Sealed frame or fallback spool, or unresolved memory ticket | Replay the original delivery. No fresh identity to mask ambiguity. |
| Physical publication | Broker acknowledgement with packet-specific receipt | A lost response may cause another physical record. Retirement requires verified semantics, binding and order. |
| Consumer received | Poll and uncommitted offset | On error stop or retry from the committed offset. |
| SQL committed | Raw evidence plus typed journal transaction or committed tick and applicable rebuild intent | Replay idempotently by delivery. Preserve incompatible evidence for investigation. Commit offsets only afterwards. |
| Business projection | Eligible ordered quote, candle contribution or authoritative archive version | Independent clocks and duplicate controls. Never infer predecessor completeness from cache availability. |
| Replay or quarantine | Ready file, cursor, poisoned member, unavailable binding, database intent | Reopen under lease. Acknowledge only matching members. Keep failed or uncertain evidence. |
| Retired | Verified prefix plus successful cursor move or delete | A crash after external confirmation can replay the same logical observation. |
| Coverage unresolved | Pre-admission gateway_execution, native epoch, explicit details where available | Neither reconnect nor repair nor a zero pending count clears the interval. Record independent disposition only under the existing operator procedure. |

The gateway claim is forced before ACTIVE. It is independent of subsequent quote failures. It does not list packets. Volatile work can disappear before receiving a durable identity record. Provider delivery before callback, network loss, disconnect and lost volatile frames cannot be enumerated without independent source evidence. A reconstruction can be correct for the committed set even if acquisition is incomplete.
