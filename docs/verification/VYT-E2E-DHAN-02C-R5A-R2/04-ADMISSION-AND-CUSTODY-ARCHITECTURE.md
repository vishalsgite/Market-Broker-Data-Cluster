# Responsibility and evidence

| Stage | Boundary | Proof and unresolved outcomes |
|---|---|---|
| Provider and transport | DhanWebSocketFrameListener | Provider availability remains UNKNOWN. Attempt and socket identity own fragments. Unexpected end, truncated message, feed disconnect and oversize leave local uncertainty on the configured shadow route. Stale callbacks cannot authorize a replacement. |
| Complete message | RustFrameForwardingBridge and NativeRelay | Record one capture, receipt, monotonic position, hashed connection, provider, mapping and session. Structural framing selects grouped or isolated custody. Economic validation follows durable admission. |
| Waiting or queued | NativeGroupWriter | Bounded submitter slots and timed fair turn, followed by bounded FIFO. A queued request is unconfirmed. No new capture on wake. |
| Durable local custody | NativeSpool | Check current owner and group limits, encode the original frame, force the file, close and atomically rename. Update the pending index. Complete the future only after this boundary. Existing identical work is idempotent. |
| Replay and quarantine | NativeSpool.stepGroup | Oldest eligible prefix, sealed bytes, digest, original binding and cursor checks. Unavailable work remains outstanding. Corrupt storage is isolated. |
| Publication and confirmation | sidecar and Kafka | Recheck batch authority, correlate packet receipts, verify every decoded field against wire bytes. Unknown response leaves replay eligible with original identity. |
| Local retirement | NativeSpool | Confirmed packet attributable to original capture permits cursor advance or file removal. Count each completed retirement. SQL can still lag. |
| Consumer and typed journal | NativeInbox and ObservationJournal | Generation pin, mapping verification, native delivery conflict check, typed children and original knowledge cut in one SQL transaction. First evidence wins identical replay. Conflicts fail the transaction. Commit offsets only after successful work. |
| Refusal, unknown, unrecoverable | CoverageEpoch | Explicit failure and unresolved evidence outlive healthy drain. Only evidence of exact recovery can justify reconciliation. No automatic inference about provider ticks. |

One transport frame can contain many packets. The capture generation and gateway generation have independent lifetimes. A packet can emit zero typed effects for control messages, one for a market observation or two for a Dhan reference. Shadow SQL is the terminal business boundary. The separate Java quote, candle and normalized-event tests exercise their own input contracts. Nothing here routes shadow traffic to the live reducer or downstream systems.
