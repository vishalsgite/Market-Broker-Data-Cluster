# Native shadow and retained Java paths

Stage | Evidence and transform | Custody and recovery | Control or check
---|---|---|---
WebSocketFrameListener and DhanWebSocketFrameListener | Binary fragments assembled into complete messages. Kite structural preflight and existing session gate. Disconnect handling remains local | No protection before successful sync. Invalid Kite takes the Java validation path | Existing size limits, socket and ownership checks, realIngress fixture
RustFrameForwardingBridge | One receipt, monotonic sample and Delivery capture. Connection alias digested. Provider explicit | Java live Kite enqueued once even if shadow refuses. Dhan refusal counted. Legacy managed replay fenced for these providers | Optional NativeRelay. Existing Java R2 tests cover live path
NativeRelay and NativeSpool | Capture and exact base64 frame sorted by generation and padded counter | Forced pending file before IPC, one replay worker, full record on failure | Capacity, reserve, batch, backoff and role. NativeContractTest
RustSidecarLifecycleManager and RustSidecarClient | NDJSON handshake and Observe with correlated request | No handoff on timeout, malformed reply or readiness loss | Handshake and mapping sync required
sidecar main and evidence::Route | Structural preflight, mapping version, token lookup, per-packet integer words and exact slices. See 06 | No economic dedup here. Unmapped or invalid evidence remains attributable | oracle.py, legacy_controls and Rust unit tests
Kafka producer | One JSON per packet, configured shadow topic. Canonical key or delivery fallback | RequiredAcks All per send, uncertain result retains entire frame | BrokerFixture and NativeContractTest
NativeConfiguration and NativeInbox | read_committed consumer. Topic, key, roster, schema and delivery checks. V53 plus ObservationJournal.append in one database transaction | Offset after DB, conflict stops container. Exact retry compares jsonb | NativeContractTest and ReductionProbe
NativeWire.Packet.project and TemporalMarketState | Price scale from binding, Dhan binary32, separate clocks, one or two SHADOW components. No component for controls | V51 asOf and restore retain original clocks. No synthetic price, trade or live callback | T1?T7 probe
Redis, candles, liquidity, archival | Existing Java live R2 adapters, committed recovery, public Flink contracts unchanged | Shadow is deliberately excluded. No implicit failover, aggregation or shadow archive writer | R2 regression gates, no native public consumption claim
