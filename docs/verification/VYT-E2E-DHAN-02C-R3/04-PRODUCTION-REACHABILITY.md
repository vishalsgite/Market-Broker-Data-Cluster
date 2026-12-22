# Which calls expose each behavior

| ID | Route and scope of proof |
|---|---|
| R3-01 | Delivery.accept allocates a process-wide sequence before admission. Independent sockets have independent monitors. A descheduled caller can reach a queue after a later caller. Singleton and grouped writers also compete for the same spool lock. Controlled groups establish reachable durable states. OrderProof establishes that this state affected real IPC, broker, SQL and as-of results. It does not establish incidence under a live provider. |
| R3-02 | NativeGroupWriter and direct admission used a Java framing predicate missing the zero-count rule. Rust split returned COUNT before publish. observeGroup treats this as unconfirmed. Ordinary Kite WebSocketFrameListener calls KiteFrameParser.validate first, excluding the specific zero-count input. The spool API and populated older groups remain exposed. |
| R3-03 | DhanWebSocketFrameListener runs current-attempt checks, fragment assembly, then first-byte control dispatch. RustFrameForwardingBridge and NativeRelay only receive eligible shadow work. The listener tests exercise the branch directly. Actual provider combinations are unknown. |
| R3-04 | OpenLoop is a probe only. Its modulo pattern made the published comparison unsuitable for transitions. No deployed feed scheduling uses that generator. |
| R3-05 | The real Dhan listener requests one additional fragment after dispatch. The old grouped bridge joined the persistence future under the connection monitor. In a one-socket run it could never supply its own second waiter. The corrected path exposes an opt-in pending state. Ordinary Kite remains synchronous. |

No native evidence becomes live pricing, liquidity, volume or Redis authority. The committed native listener persists V53 evidence and V51 shadow projections. Existing Kite execution, control handling, Redis cold-read and Flink tests have separate scopes.
