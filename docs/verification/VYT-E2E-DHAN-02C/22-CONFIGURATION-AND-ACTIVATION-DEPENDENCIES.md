# Offline configuration boundary

Defaults stay off. The restricted deployment and historical role reject sidecar activation. Do not override these fences to run probes. ContextProbe shows an isolated Spring graph with synthetic ownership, disposable broker and explicit mapping. It does not exercise live credentials or the entire deployment profile.

The existing marketdata.rust-sidecar settings supply enabled, binary path, numeric loopback bind address, port, Kafka bootstrap, default topic, heartbeat, restart and connect timeout. IPC v3 requires paired binaries. Java strips inherited MBDC_SHADOW_ environment overrides and supplies brokers, topic and acknowledgement timeout to the managed process only through the enabled configuration.

The additional marketdata.native-shadow prefix binds these inputs when enabled is true.

- directory for exclusive private spool storage. topic and group must be distinct, dedicated and preprovisioned. The configuration rejects overlap with known Java topic properties and the sidecar default. Broker ACLs, group isolation and topic continuity need independent validation.
- master UUID, positive mapping version and bindings list. Each binding has provider, security, Dhan segment-code where applicable, canonical UUID, venue, segment and price-scale. Dhan uses zero scale for bit decoding. Kite requires the approved decimal exponent. Never infer a venue from a token. No automatic promotion or entitlement detection. The fixture explicitly supplies Dhan composite keys. Production sync must independently prove equivalent generation and composite keys.
- max-frame-bytes, max-file-bytes, max-pending, max-bytes, reserve-bytes, batch, replay-per-second, retry-millis, max-retry-millis, drain-millis, ack-millis. The spool caps bytes and records including torn files. One record per file. Rate is an upper bound in frames. Validate timeout ordering and disk reserve under real load. No sanctioned production sizing is set.

Monitor the NativeRelay and nativeConsumerHealth indicators plus native.shadow counters for frames, spool result, publication result, SQL result, retry and shutdown. Inspect pending, bytes, oldest.ms and quarantine gauges. Treat refusal or quarantine as incidents. Alert separately on no forward progress, offset lag, readiness loss and expected generation mismatch. Existing heartbeat batch counters are legacy. V3 has no fully independent per-class latency, state-only, restart or conflict telemetry. External exports and alert delivery need qualification.
