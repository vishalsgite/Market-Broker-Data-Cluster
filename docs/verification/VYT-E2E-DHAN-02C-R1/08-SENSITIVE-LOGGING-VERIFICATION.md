# R1-05 | Verified for exercised sinks

Untrusted WebSocket text, close details and exception messages were reaching diagnostic paths. The listener now reports counts, flags and classifications. Failed handshakes expose a bounded error without the original private exception chain. The changed bridge, spool and sidecar boundaries avoid interpolating arbitrary causes.

AuthorityReviewTest captures actual logger events with a synthetic per-run marker. DhanWebSocketConnectionManagerTest checks the handshake failure chain. Only counts are retained. The exercised WebSocket sinks went from three marker hits to zero. Code review of adjacent diagnostics does not prove redaction by every external log sink, tracing agent or runtime crash handler.
