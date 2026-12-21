package com.marketdata.rustsidecar.protocol;

import com.fasterxml.jackson.annotation.JsonProperty;
import com.fasterxml.jackson.annotation.JsonSubTypes;
import com.fasterxml.jackson.annotation.JsonTypeInfo;

import java.util.List;

/**
 * Control-plane messages Java sends to the Rust sidecar, one JSON object per line
 * (NDJSON) over the TCP loopback control channel. Field names and the {@code type}
 * discriminator MUST exactly match {@code rust/sidecar/src/protocol.rs}'s
 * {@code ControlMessage} enum (serde external tagging) — this is the single source
 * of truth for the wire format, duplicated here deliberately (not shared via codegen)
 * because the two languages have independent build pipelines.
 */
@JsonTypeInfo(use = JsonTypeInfo.Id.NAME, include = JsonTypeInfo.As.PROPERTY, property = "type")
@JsonSubTypes({
        @JsonSubTypes.Type(value = ControlMessage.ObserveGroup.class, name = "ObserveGroup"),
        @JsonSubTypes.Type(value = ControlMessage.Observe.class, name = "Observe"),
        @JsonSubTypes.Type(value = ControlMessage.Handshake.class, name = "Handshake"),
        @JsonSubTypes.Type(value = ControlMessage.MappingSnapshot.class, name = "MappingSnapshot"),
        @JsonSubTypes.Type(value = ControlMessage.MappingDelta.class, name = "MappingDelta"),
        @JsonSubTypes.Type(value = ControlMessage.ProcessRawFrames.class, name = "ProcessRawFrames"),
        @JsonSubTypes.Type(value = ControlMessage.GenerateSyntheticLoad.class, name = "GenerateSyntheticLoad"),
        @JsonSubTypes.Type(value = ControlMessage.Ping.class, name = "Ping"),
        @JsonSubTypes.Type(value = ControlMessage.Shutdown.class, name = "Shutdown"),
})
public sealed interface ControlMessage {

    /**
     * Must exactly match {@code rust::sidecar::protocol::PROTOCOL_VERSION}.
     * Version 3 requires packet outcomes for Kite and Dhan.
     */
    int PROTOCOL_VERSION = 3;

    record ObserveGroup(@JsonProperty("request_id") String requestId,
                        java.util.List<com.marketdata.rustsidecar.nativefeed.NativeWire.Frame> frames)
            implements ControlMessage {}

    record Observe(@JsonProperty("request_id") String requestId,
                   com.marketdata.rustsidecar.nativefeed.NativeWire.Capture capture,
                   String payload) implements ControlMessage {}

    record Handshake(
            @JsonProperty("protocol_version") int protocolVersion,
            @JsonProperty("client") String client
    ) implements ControlMessage {}

    /**
     * Atomically replaces the ENTIRE mapping table and advances the sidecar's
     * mapper to {@code snapshotVersion}. Used for the initial load right after
     * handshake and for recovery after any detected drift (e.g. a rejected
     * delta) — mandate Section 4: "Initial full mapping snapshot", "Atomic
     * snapshot replacement". {@code requestId} is echoed back on the resulting
     * {@code MappingSnapshotAck} for dispatcher correlation (Phase 2).
     */
    record MappingSnapshot(
            @JsonProperty("request_id") String requestId,
            @JsonProperty("snapshot_version") long snapshotVersion,
            @JsonProperty("entries") List<MappingEntry> entries
    ) implements ControlMessage {}

    /**
     * Applies an incremental update on top of the sidecar's current mapper state,
     * but only if it is currently at exactly {@code baseVersion}; otherwise the
     * whole delta is rejected (nothing mutated) and the sidecar reports
     * {@code MappingDeltaRejected} with its real current version so the caller can
     * fall back to pushing a full {@code MappingSnapshot} — mandate Section 4:
     * "Incremental mapping updates", "Failed synchronization retry". {@code requestId}
     * is echoed back on the resulting ack/rejection for dispatcher correlation.
     */
    record MappingDelta(
            @JsonProperty("request_id") String requestId,
            @JsonProperty("base_version") long baseVersion,
            @JsonProperty("new_version") long newVersion,
            @JsonProperty("entries") List<MappingEntry> entries
    ) implements ControlMessage {}

    record MappingEntry(
            @JsonProperty("provider") String provider,
            @JsonProperty("provider_instrument_token") long providerInstrumentToken,
            @JsonProperty("canonical_instrument_id") String canonicalInstrumentId,
            @JsonProperty("status") MappingEntryStatus status
    ) {
        /** Convenience constructor defaulting a new entry to ACTIVE. */
        public MappingEntry(String provider, long providerInstrumentToken, String canonicalInstrumentId) {
            this(provider, providerInstrumentToken, canonicalInstrumentId, MappingEntryStatus.ACTIVE);
        }
    }

    /**
     * Status of one mapping entry within a snapshot/delta; mirrors
     * {@code rust::MappingEntryStatus} (serde {@code SCREAMING_SNAKE_CASE}, which
     * for these single-word variants is identical to the Java enum constant name).
     */
    enum MappingEntryStatus {
        ACTIVE,
        REVOKED
    }

    /**
     * Production data path (mandate Section 9.2): {@code framesBase64} carries actual
     * raw provider WebSocket frame bytes, base64-encoded, forwarded verbatim by the
     * Java provider adapter that owns the live socket connection. Rust decodes,
     * validates, deduplicates and publishes them — it never originates market data.
     *
     * <p>{@code requestId} (Phase 2 mandate Section 3: "Request correlation ID") is
     * generated per-call by {@link com.marketdata.rustsidecar.client.RustSidecarClient}
     * and echoed back verbatim on the corresponding {@code BatchResult}, allowing a
     * correlation-keyed dispatcher to route the response to the exact waiting caller
     * even with multiple requests pipelined concurrently, and ensuring periodic
     * {@code Heartbeat} messages (which never carry a matching {@code requestId}) can
     * never be mistaken for a real response.</p>
     *
     * <p>{@code provider} (Phase 5: multi-broker dispatch) identifies which decoder
     * every frame in this batch must be run through (e.g. {@code "kite"},
     * {@code "dhan"}). All frames in one message come from the same provider — the
     * caller ({@link com.marketdata.connectivity.rust.RustFrameForwardingBridge})
     * groups queued frames by provider before building a batch, so one message never
     * mixes providers.</p>
     */
    record ProcessRawFrames(
            @JsonProperty("request_id") String requestId,
            @JsonProperty("provider") String provider,
            @JsonProperty("frames_base64") List<String> framesBase64,
            @JsonProperty("kafka_brokers") String kafkaBrokers,
            @JsonProperty("topic") String topic
    ) implements ControlMessage {}

    /**
     * TEST/BENCHMARK ONLY. Asks the sidecar to synthesize {@code count} Kite LTP
     * packets and push them through the real pipeline against a real Kafka broker,
     * purely to exercise the IPC + pipeline + Kafka path end-to-end without a live
     * provider connection. Must never be sent from production ingestion code — see
     * {@code rust/sidecar/src/protocol.rs} for the corresponding doc comment.
     */
    record GenerateSyntheticLoad(
            @JsonProperty("request_id") String requestId,
            @JsonProperty("count") int count,
            @JsonProperty("kafka_brokers") String kafkaBrokers,
            @JsonProperty("topic") String topic
    ) implements ControlMessage {}

    /** {@code requestId} is echoed back on the resulting {@code Heartbeat} as {@code inReplyToRequestId}. */
    record Ping(@JsonProperty("request_id") String requestId) implements ControlMessage {}

    record Shutdown() implements ControlMessage {}
}
