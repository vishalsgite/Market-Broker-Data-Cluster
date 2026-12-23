package com.marketdata.rustsidecar.protocol;

import com.fasterxml.jackson.annotation.JsonProperty;
import com.fasterxml.jackson.annotation.JsonSubTypes;
import com.fasterxml.jackson.annotation.JsonTypeInfo;

/**
 * Messages the Rust sidecar sends back to Java. Mirrors
 * {@code rust/sidecar/src/protocol.rs}'s {@code SidecarMessage} enum field-for-field.
 */
@JsonTypeInfo(use = JsonTypeInfo.Id.NAME, include = JsonTypeInfo.As.PROPERTY, property = "type")
@JsonSubTypes({
        @JsonSubTypes.Type(value = SidecarMessage.ObservedGroup.class, name = "ObservedGroup"),
        @JsonSubTypes.Type(value = SidecarMessage.Observed.class, name = "Observed"),
        @JsonSubTypes.Type(value = SidecarMessage.HandshakeAck.class, name = "HandshakeAck"),
        @JsonSubTypes.Type(value = SidecarMessage.HandshakeRejected.class, name = "HandshakeRejected"),
        @JsonSubTypes.Type(value = SidecarMessage.MappingSnapshotAck.class, name = "MappingSnapshotAck"),
        @JsonSubTypes.Type(value = SidecarMessage.MappingDeltaAck.class, name = "MappingDeltaAck"),
        @JsonSubTypes.Type(value = SidecarMessage.MappingDeltaRejected.class, name = "MappingDeltaRejected"),
        @JsonSubTypes.Type(value = SidecarMessage.Heartbeat.class, name = "Heartbeat"),
        @JsonSubTypes.Type(value = SidecarMessage.BatchResult.class, name = "BatchResult"),
        @JsonSubTypes.Type(value = SidecarMessage.Overloaded.class, name = "Overloaded"),
        @JsonSubTypes.Type(value = SidecarMessage.Error.class, name = "Error"),
        @JsonSubTypes.Type(value = SidecarMessage.ShuttingDown.class, name = "ShuttingDown"),
})
public sealed interface SidecarMessage {

    /**
     * Extracts the correlation id for dispatcher routing (Phase 2 mandate Section 3:
     * "Response correlation ID", "dedicated response dispatcher"). Returns {@code null}
     * for message types that carry no correlation id at all ({@code HandshakeAck},
     * {@code HandshakeRejected}, {@code ShuttingDown}) and for an ambient (non-reply)
     * {@code Heartbeat} or a connection-level {@code Error} (no associated request)
     * — callers MUST treat a {@code null} result as "not a response to any pending
     * request" and route it to an unsolicited/health callback instead of completing
     * a pending-request future.
     *
     * <p>{@code Error.requestId()} is {@code Some} whenever the Rust sidecar rejects a
     * specific correlated request (e.g. the B2 unknown-provider-id rejection of a
     * {@code ProcessRawFrames} batch, which never receives a {@code BatchResult}) —
     * returning it here lets the pending-request future complete immediately with a
     * descriptive failure instead of timing out.
     */
    default String correlationId() {
        return switch (this) {
            case MappingSnapshotAck a -> a.requestId();
            case MappingDeltaAck a -> a.requestId();
            case MappingDeltaRejected a -> a.requestId();
            case Heartbeat h -> h.inReplyToRequestId();
            case ObservedGroup g -> g.requestId();
            case Observed o -> o.requestId();
            case BatchResult b -> b.requestId();
            case Overloaded o -> o.requestId();
            case Error e -> e.requestId();
            case HandshakeAck ignored -> null;
            case HandshakeRejected ignored -> null;
            case ShuttingDown ignored -> null;
        };
    }

    record ObservedGroup(@JsonProperty("request_id") String requestId,
                         java.util.List<java.util.List<Outcome>> frames,
                         @JsonProperty("native_micros") long nativeMicros,
                         @JsonProperty("completed_micros") long completedMicros) implements SidecarMessage {}

    record Outcome(com.marketdata.rustsidecar.nativefeed.NativeWire.Packet evidence, String status) {}

    record Observed(@JsonProperty("request_id") String requestId, java.util.List<Outcome> results,
                    @JsonProperty("native_micros") long nativeMicros,
                    @JsonProperty("completed_micros") long completedMicros) implements SidecarMessage {
        public Observed { results = java.util.List.copyOf(results); }
    }

    record HandshakeAck(
            @JsonProperty("protocol_version") int protocolVersion,
            @JsonProperty("pid") long pid,
            @JsonProperty("server") String server
    ) implements SidecarMessage {}

    record HandshakeRejected(@JsonProperty("reason") String reason) implements SidecarMessage {}

    /** Full snapshot applied; the sidecar's mapper is now at {@code snapshotVersion}. */
    record MappingSnapshotAck(
            @JsonProperty("request_id") String requestId,
            @JsonProperty("snapshot_version") long snapshotVersion,
            @JsonProperty("accepted_entries") int acceptedEntries,
            @JsonProperty("verified") boolean verified
    ) implements SidecarMessage {}

    /** Incremental delta applied; the sidecar's mapper is now at {@code newVersion}. */
    record MappingDeltaAck(
            @JsonProperty("request_id") String requestId,
            @JsonProperty("new_version") long newVersion,
            @JsonProperty("accepted_entries") int acceptedEntries,
            @JsonProperty("verified") boolean verified
    ) implements SidecarMessage {}

    /**
     * Delta rejected because the sidecar's actual current version did not match
     * the delta's declared base version. The caller must respond by pushing a
     * full {@code MappingSnapshot} built from {@code currentVersion} onward.
     */
    record MappingDeltaRejected(
            @JsonProperty("request_id") String requestId,
            @JsonProperty("reason") String reason,
            @JsonProperty("current_version") long currentVersion
    ) implements SidecarMessage {}

    /**
     * Periodic, unsolicited status snapshot. {@code inReplyToRequestId} is {@code null}
     * for the ambient periodic stream and non-null only when sent in direct reply to
     * an explicit {@code Ping}. A dispatcher MUST route a {@code Heartbeat} with a
     * {@code null} {@code inReplyToRequestId} to a dedicated health-monitoring
     * callback, never into the pending-request correlation table — this is the fix
     * for the confirmed Phase 1/2 defect where an ambient heartbeat could be consumed
     * from the shared inbox in place of an actual response to a concurrently
     * outstanding request (Phase 2 mandate Section 3).
     */
    record Heartbeat(
            @JsonProperty("in_reply_to_request_id") String inReplyToRequestId,
            @JsonProperty("uptime_ms") long uptimeMs,
            @JsonProperty("packets_decoded") long packetsDecoded,
            @JsonProperty("events_normalized") long eventsNormalized,
            @JsonProperty("rejected_unmapped") long rejectedUnmapped,
            @JsonProperty("rejected_invalid") long rejectedInvalid,
            @JsonProperty("duplicate") long duplicate,
            @JsonProperty("published") long published,
            @JsonProperty("publish_errors") long publishErrors
    ) implements SidecarMessage {}

    /** Response to {@code ProcessRawFrames}/{@code GenerateSyntheticLoad}, correlated by {@code requestId}. */
    record BatchResult(
            @JsonProperty("request_id") String requestId,
            @JsonProperty("requested") int requested,
            @JsonProperty("published") long published,
            @JsonProperty("duplicates") long duplicates,
            @JsonProperty("rejected") long rejected,
            @JsonProperty("publish_errors") long publishErrors,
            @JsonProperty("kafka_connect_error") String kafkaConnectError
    ) implements SidecarMessage {}

    /**
     * Rejected before any processing began because the sidecar's bounded in-flight
     * request table was full (Phase 2 mandate Section 3: "Bounded message queues",
     * "Explicit overflow handling"). Callers must treat this as an explicit
     * backpressure signal distinct from a processing failure.
     */
    record Overloaded(
            @JsonProperty("request_id") String requestId,
            @JsonProperty("reason") String reason
    ) implements SidecarMessage {}

    /**
     * Generic protocol-level rejection. {@code requestId} is non-null whenever the
     * error is a reply to a specific correlated request (B2 remediation: e.g. an
     * unknown-provider-id {@code ProcessRawFrames} rejection, which the sidecar sends
     * instead of a {@code BatchResult}) so the dispatcher can complete the exact
     * pending caller instead of leaving it to time out; it is {@code null} for
     * connection-level errors with no associated request (e.g. unparseable NDJSON
     * line, a message received before {@code Handshake}).
     */
    record Error(
            @JsonProperty("request_id") String requestId,
            @JsonProperty("message") String message
    ) implements SidecarMessage {}

    record ShuttingDown() implements SidecarMessage {}
}
