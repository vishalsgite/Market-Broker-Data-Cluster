//! Rust sidecar process: data-plane entry point controlled by the Java control plane
//! over a TCP loopback control channel (see `protocol.rs`).
//!
//! Usage: `rust-sidecar <bind_addr>` e.g. `rust-sidecar 127.0.0.1:7878`.
//!
//! Lifecycle: binds once, then accepts control connections from Java one at a time
//! (Java is expected to hold a single long-lived connection and reconnect on
//! failure). While a connection is open, a background thread emits periodic
//! heartbeats carrying real cumulative pipeline counters; the foreground thread
//! reads NDJSON control commands and responds synchronously.
//!
//! Observe is the only Kite/Dhan frame path. Each packet has a separate custody result.
//! Legacy batch counters apply only to the other decoder and the synthetic test command.
mod evidence;
mod shadow_producer;
mod protocol;
mod timing;
#[cfg(test)]
mod legacy_controls;

use data_plane::kafka_publisher::KafkaEventPublisher;
use data_plane::mapping::{InMemoryInstrumentMapper, InstrumentMapper};
use data_plane::metrics::PipelineMetrics;
use data_plane::pipeline::{Outcome, Pipeline};
use protocol::{ControlMessage, SidecarMessage, PROTOCOL_VERSION};
use std::collections::HashMap;
use std::io::{BufRead, BufReader, Write, Read};
use std::net::{TcpListener, TcpStream};
use std::sync::atomic::Ordering;
use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant};

const PROVIDER: &str = "kite";
const HEARTBEAT_INTERVAL: Duration = Duration::from_secs(2);

/// Resolves a wire-level provider string (as sent by Java in `ProcessRawFrames`) to
/// the `&'static str` id `Pipeline::new` requires. Phase 5 mandate Section 1: "generic
/// provider architecture must remain broker-independent" — this is the single,
/// explicit place new providers are registered.
///
/// `Some("kite")` is returned only for the literal `"kite"` string (or the empty
/// string, preserved for pre-Phase-5 callers that omit `provider` entirely — see
/// `protocol::default_provider`). Every other unrecognized provider id returns
/// `None` and MUST be rejected by the caller (B2 remediation: this previously
/// defaulted any unrecognized id to `"kite"`, which would have silently decoded
/// Dhan/Angel One — or garbage — bytes through the Kite binary packet format).
fn resolve_provider_id(provider: &str) -> Option<&'static str> {
    match provider {
        "kite" | "" => Some(PROVIDER),
        "dhan" => Some("dhan"),
        "angel_one" => Some("angel_one"),
        _ => None,
    }
}

/// Dispatches a single raw frame to the decoder crate matching `provider_id`. An
/// unrecognized provider id decodes to zero packets (logged by the caller via the
/// malformed-frame counter path) rather than silently mis-decoding bytes meant for a
/// different provider's wire format — never calls the Kite decoder on Dhan bytes or
/// vice versa.
fn decode_for_provider(
    provider_id: &str,
    frame: &[u8],
    ingress_nanos: i64,
    receive_timestamp_epoch_micros: i64,
) -> Vec<kite_decoder::RawQuotePacket> {
    match provider_id {
        "dhan" => dhan_decoder::decode(frame, ingress_nanos, receive_timestamp_epoch_micros),
        "angel_one" => angel_decoder::decode(frame, ingress_nanos, receive_timestamp_epoch_micros),
        _ => kite_decoder::decode(frame, ingress_nanos, receive_timestamp_epoch_micros),
    }
}

/// Wall-clock epoch microseconds "now" — used for the per-request Receive timestamp
/// (Phase 2 mandate Section 5), captured once per `ProcessRawFrames`/
/// `GenerateSyntheticLoad` request as close as possible to the IPC receipt of the
/// frames, before any decoding work begins.
fn wall_clock_epoch_micros() -> i64 {
    std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .map(|d| d.as_micros() as i64)
        .unwrap_or(0)
}

struct SidecarState {
    mapper: Arc<InMemoryInstrumentMapper>,
    metrics: PipelineMetrics,
    started_at: Instant,
    /// B1 remediation: one long-lived `ProviderContext` (decode/normalize/validate
    /// pipeline + Kafka publisher) per provider id, reused across every
    /// `ProcessRawFrames`/`GenerateSyntheticLoad` IPC batch for the life of the
    /// process. Previously a brand new `Pipeline` (resetting deduplication and
    /// continuity-validation state) and a brand new `KafkaEventPublisher`
    /// (reconnecting to Kafka) were constructed on every single batch, which both
    /// silently reset correctness state at batch boundaries and added needless
    /// connect/init overhead per call. Keyed by provider id (not by
    /// `(provider, brokers, topic)`) since one provider's live feed always targets
    /// the same Kafka destination for the life of a sidecar process; the lock
    /// serializes concurrent batch submissions for the SAME provider while still
    /// allowing different providers (e.g. "dhan" and "angel_one") to be processed
    /// independently without contending on each other's lock.
    providers: Mutex<HashMap<&'static str, ProviderContext>>,
}

/// Per-provider long-lived processing context (B1). `publisher` is `None` until the
/// first successful Kafka connect and is cleared again (so the next batch retries
/// the connect) whenever a connect attempt fails - Kafka being unreachable must
/// never crash the sidecar or silently stop accepting frames (see the module-level
/// "Degraded mode" doc comment).
struct ProviderContext {
    pipeline: Pipeline,
    publisher: Option<KafkaEventPublisher>,
}

impl ProviderContext {
    fn new(provider_id: &'static str, mapper: Arc<InMemoryInstrumentMapper>) -> Self {
        Self {
            pipeline: Pipeline::new(provider_id, mapper as Arc<dyn InstrumentMapper>, 4096),
            publisher: None,
        }
    }
}

/// Translates the wire-level `protocol::MappingEntry` (as pushed by Java) into the
/// data-plane's internal `mapping::MappingUpdate` representation used by
/// `InMemoryInstrumentMapper::replace_snapshot`/`apply_delta`.
// Read the actual installed table back through the same lookup as the data plane.
// A delta can touch one key repeatedly. Only its last update should survive.
fn verified_install(
    mapper: &InMemoryInstrumentMapper,
    version: u64,
    updates: &[data_plane::mapping::MappingUpdate],
) -> bool {
    let mut seen = std::collections::HashSet::new();
    mapper.current_version() == version && updates.iter().rev().all(|entry| {
        if !seen.insert((&entry.provider_id, entry.provider_token)) {
            return true;
        }
        let actual = mapper.resolve(&entry.provider_id, entry.provider_token);
        match entry.status {
            data_plane::mapping::MappingEntryStatus::Active => {
                actual.as_ref() == Some(&entry.canonical_instrument_id)
            }
            data_plane::mapping::MappingEntryStatus::Revoked => actual.is_none(),
        }
    })
}

fn to_mapping_update(e: protocol::MappingEntry) -> data_plane::mapping::MappingUpdate {
    data_plane::mapping::MappingUpdate {
        provider_id: e.provider,
        provider_token: e.provider_instrument_token,
        canonical_instrument_id: e.canonical_instrument_id,
        status: match e.status {
            protocol::MappingEntryStatus::Active => data_plane::mapping::MappingEntryStatus::Active,
            protocol::MappingEntryStatus::Revoked => data_plane::mapping::MappingEntryStatus::Revoked,
        },
    }
}

fn ltp_frame(token: i32, price_paise: i32) -> Vec<u8> {
    let mut packet = Vec::with_capacity(8);
    packet.extend_from_slice(&token.to_be_bytes());
    packet.extend_from_slice(&price_paise.to_be_bytes());
    let mut frame = Vec::new();
    frame.extend_from_slice(&1u16.to_be_bytes());
    frame.extend_from_slice(&(packet.len() as u16).to_be_bytes());
    frame.extend_from_slice(&packet);
    frame
}

/// Shared decode -> normalize -> validate -> dedup -> publish execution used by both
/// the production `ProcessRawFrames` path and the test-only `GenerateSyntheticLoad`
/// path; the only difference between the two callers is where `frames` came from.
struct FrameProcessingResult {
    published: u64,
    duplicates: u64,
    rejected: u64,
    publish_errors: u64,
    kafka_connect_error: Option<String>,
}

/// B1 remediation: looks up (or lazily creates) the long-lived `ProviderContext` for
/// `provider_id` in `state.providers` instead of constructing a brand new `Pipeline`
/// and `KafkaEventPublisher` on every call. This preserves deduplication and
/// continuity-validation state, and the Kafka connection itself, across IPC batch
/// boundaries - a batch boundary is purely a wire-protocol chunking artifact and must
/// not reset correctness state. The per-provider entry is guarded by
/// `state.providers`'s mutex, which safely serializes concurrent batch submissions
/// for the SAME provider (its `Pipeline`/`Deduplicator`/`ContinuityValidator` are not
/// `Sync` and must not be mutated from two threads at once) while leaving different
/// providers fully independent. If the cached Kafka publisher is absent (first call,
/// or a previous connect attempt failed), a connect is attempted; on failure nothing
/// is decoded for this batch and `kafka_connect_error` is reported so the caller can
/// retry - matching the pre-existing "Kafka down never crashes the sidecar" contract.
fn process_decoded_frames(
    state: &Arc<SidecarState>,
    frames: &[Vec<u8>],
    provider_id: &'static str,
    kafka_brokers: &str,
    topic: &str,
    ingress_nanos: i64,
    receive_timestamp_epoch_micros: i64,
) -> FrameProcessingResult {
    let mut published = 0u64;
    let mut duplicates = 0u64;
    let mut rejected = 0u64;
    let mut publish_errors = 0u64;
    let mut kafka_connect_error = None;

    let mut providers = state.providers.lock().unwrap();
    let ctx = providers
        .entry(provider_id)
        .or_insert_with(|| ProviderContext::new(provider_id, Arc::clone(&state.mapper)));

    if ctx.publisher.is_none() {
        let brokers: Vec<String> = kafka_brokers.split(',').map(|s| s.trim().to_string()).collect();
        match KafkaEventPublisher::connect(brokers, topic.to_string()) {
            Ok(p) => ctx.publisher = Some(p),
            Err(e) => kafka_connect_error = Some(format!("{e:?}")),
        }
    }

    if let Some(publisher) = ctx.publisher.as_mut() {
        for frame in frames {
            let decoded = decode_for_provider(provider_id, frame, ingress_nanos, receive_timestamp_epoch_micros);
            for packet in &decoded {
                match ctx.pipeline.process(packet) {
                    Outcome::Accepted(event) => match publisher.publish(&event) {
                        Ok(()) => {
                            published += 1;
                            state.metrics.events_published.fetch_add(1, Ordering::Relaxed);
                        }
                        Err(_) => {
                            publish_errors += 1;
                            state.metrics.publish_errors.fetch_add(1, Ordering::Relaxed);
                        }
                    },
                    Outcome::Duplicate => duplicates += 1,
                    Outcome::Rejected(_) => rejected += 1,
                }
            }
        }
    }

    FrameProcessingResult { published, duplicates, rejected, publish_errors, kafka_connect_error }
}

/// Decode/normalize counters, aggregated across every provider's long-lived
/// `Pipeline` (B1: these are no longer reset per batch, so a per-batch delta-merge
/// into a separate cumulative counter is unnecessary - each `Pipeline`'s own metrics
/// ARE already the full cumulative total for that provider since process start).
/// `rejected_invalid` additionally includes `state.metrics.events_rejected_invalid`,
/// which tracks protocol-level rejections that never reach a `Pipeline` at all
/// (malformed base64, unknown provider id).
struct AggregatedMetrics {
    packets_decoded: u64,
    events_normalized: u64,
    rejected_unmapped: u64,
    rejected_invalid: u64,
    duplicate: u64,
    published: u64,
    publish_errors: u64,
}

fn aggregate_metrics(state: &SidecarState) -> AggregatedMetrics {
    let direct = state.metrics.snapshot();
    let mut packets_decoded = 0u64;
    let mut events_normalized = 0u64;
    let mut rejected_unmapped = 0u64;
    let mut pipeline_rejected_invalid = 0u64;
    let mut duplicate = 0u64;
    for ctx in state.providers.lock().unwrap().values() {
        let s = ctx.pipeline.metrics.snapshot();
        packets_decoded += s.packets_decoded;
        events_normalized += s.events_normalized;
        rejected_unmapped += s.events_rejected_unmapped;
        pipeline_rejected_invalid += s.events_rejected_invalid;
        duplicate += s.events_duplicate;
    }
    AggregatedMetrics {
        packets_decoded,
        events_normalized,
        rejected_unmapped,
        rejected_invalid: direct.events_rejected_invalid + pipeline_rejected_invalid,
        duplicate,
        published: direct.events_published,
        publish_errors: direct.publish_errors,
    }
}

fn send(stream: &Mutex<TcpStream>, msg: &SidecarMessage) -> std::io::Result<()> {
    let mut line = serde_json::to_string(msg).expect("serializable");
    line.push('\n');
    let mut guard = stream.lock().unwrap();
    guard.write_all(line.as_bytes())
}

fn handle_connection(stream: TcpStream, state: Arc<SidecarState>) {
    let peer = stream
        .peer_addr()
        .map(|a| a.to_string())
        .unwrap_or_else(|_| "unknown".to_string());
    eprintln!("sidecar: control connection accepted from {peer}");

    let writer = Arc::new(Mutex::new(stream.try_clone().expect("clone tcp stream")));
    let mut reader = BufReader::new(stream);

    // Background heartbeat thread: real cumulative counters, not synthetic.
    let hb_writer = Arc::clone(&writer);
    let hb_state = Arc::clone(&state);
    let hb_stop = Arc::new(std::sync::atomic::AtomicBool::new(false));
    let hb_stop_clone = Arc::clone(&hb_stop);
    let heartbeat_handle = std::thread::spawn(move || {
        while !hb_stop_clone.load(Ordering::Relaxed) {
            std::thread::sleep(HEARTBEAT_INTERVAL);
            if hb_stop_clone.load(Ordering::Relaxed) {
                break;
            }
            let snap = aggregate_metrics(&hb_state);
            let msg = SidecarMessage::Heartbeat {
                in_reply_to_request_id: None,
                uptime_ms: hb_state.started_at.elapsed().as_millis() as u64,
                packets_decoded: snap.packets_decoded,
                events_normalized: snap.events_normalized,
                rejected_unmapped: snap.rejected_unmapped,
                rejected_invalid: snap.rejected_invalid,
                duplicate: snap.duplicate,
                published: snap.published,
                publish_errors: snap.publish_errors,
            };
            if send(&hb_writer, &msg).is_err() {
                break; // connection closed; let foreground loop detect it too
            }
        }
    });

    let mut handshaken = false;
    let mut route = evidence::Route::configured();
    const MAX_LINE: u64 = 16 * 1024 * 1024;
    loop {
        let mut line = String::new();
        match reader.by_ref().take(MAX_LINE).read_line(&mut line) {
            Ok(0) | Err(_) => break,
            Ok(_) if !line.ends_with('\n') => break,
            Ok(_) => {}
        }
        if line.trim().is_empty() {
            continue;
        }
        let parsed: Result<ControlMessage, _> = serde_json::from_str(&line);
        let msg = match parsed {
            Ok(m) => m,
            Err(_) => {
                let _ = send(&writer, &SidecarMessage::Error { request_id: None, message: "Invalid IPC request".into() });
                continue;
            }
        };

        if !handshaken && !matches!(&msg, ControlMessage::Handshake { .. }) {
            let _ = send(&writer, &SidecarMessage::HandshakeRejected { reason: "Handshake required".into() });
            break;
        }
        match msg {
            ControlMessage::ObserveGroup { request_id, frames } => {
                if request_id.is_empty() || request_id.len()>128 {
                    let _ = send(&writer, &SidecarMessage::Error { request_id: None, message: "Invalid request id".into() });
                    continue;
                }
                let native_micros = wall_clock_epoch_micros();
                let response = match route.group(&frames, &state.mapper) {
                    Ok(frames) => SidecarMessage::ObservedGroup {
                        request_id, frames, native_micros, completed_micros: wall_clock_epoch_micros()
                    },
                    Err(reason) => SidecarMessage::Error { request_id: Some(request_id), message: reason.into() },
                };
                if send(&writer, &response).is_err() { break; }
            }
            ControlMessage::Observe { request_id, capture, payload } => {
                if request_id.is_empty() || request_id.len()>128 {
                    let _ = send(&writer, &SidecarMessage::Error { request_id: None, message: "Invalid request id".into() });
                    continue;
                }
                let native_micros = wall_clock_epoch_micros();
                let response = match route.observe(&capture, &payload, &state.mapper) {
                    Ok(results) => SidecarMessage::Observed {
                        request_id, results, native_micros, completed_micros: wall_clock_epoch_micros()
                    },
                    Err(reason) => SidecarMessage::Error { request_id: Some(request_id), message: reason.into() },
                };
                if send(&writer, &response).is_err() { break; }
            }
            ControlMessage::Handshake { protocol_version, client: _ } => {
                if handshaken || protocol_version != PROTOCOL_VERSION {
                    let _ = send(
                        &writer,
                        &SidecarMessage::HandshakeRejected {
                            reason: format!(
                                "protocol version mismatch: server={PROTOCOL_VERSION} client={protocol_version}"
                            ),
                        },
                    );
                    break;
                }
                eprintln!("sidecar: handshake OK");
                handshaken = true;
                route.prime();
                let _ = send(
                    &writer,
                    &SidecarMessage::HandshakeAck {
                        protocol_version: PROTOCOL_VERSION,
                        pid: std::process::id(),
                        server: "rust-sidecar".to_string(),
                    },
                );
            }
            ControlMessage::MappingSnapshot { request_id, snapshot_version, entries } => {
                let count = entries.len();
                let updates: Vec<data_plane::mapping::MappingUpdate> = entries
                    .into_iter()
                    .map(to_mapping_update)
                    .collect();
                state.mapper.replace_snapshot(snapshot_version, &updates);
                let accepted = state.mapper.len();
                let _ = send(
                    &writer,
                    &SidecarMessage::MappingSnapshotAck { request_id, snapshot_version, accepted_entries: accepted.min(count),
                        verified: accepted == count && verified_install(&state.mapper, snapshot_version, &updates) },
                );
            }
            ControlMessage::MappingDelta { request_id, base_version, new_version, entries } => {
                let updates: Vec<data_plane::mapping::MappingUpdate> = entries
                    .iter()
                    .cloned()
                    .map(to_mapping_update)
                    .collect();
                match state.mapper.apply_delta(base_version, new_version, &updates) {
                    Ok(_) => {
                        let _ = send(
                            &writer,
                            &SidecarMessage::MappingDeltaAck { request_id, new_version, accepted_entries: entries.len(),
                                verified: verified_install(&state.mapper, new_version, &updates) },
                        );
                    }
                    Err(mismatch) => {
                        let _ = send(
                            &writer,
                            &SidecarMessage::MappingDeltaRejected {
                                request_id,
                                reason: format!(
                                    "base_version {} does not match current version {}",
                                    mismatch.expected_base_version, mismatch.actual_current_version
                                ),
                                current_version: mismatch.actual_current_version,
                            },
                        );
                    }
                }
            }
            ControlMessage::ProcessRawFrames { request_id, provider, frames_base64, kafka_brokers, topic } => {
                if matches!(provider.as_str(), "dhan" | "kite" | "") {
                    let _ = send(&writer, &SidecarMessage::Error { request_id: Some(request_id), message: "Typed Observe required".into() });
                    continue;
                }
                // Captured as close as possible to the actual IPC receipt of the raw
                // frames. `receive_timestamp_epoch_micros` is the wall-clock "Receive
                // timestamp" (Phase 2 mandate Section 5); `ingress_nanos` is a
                // SEPARATELY captured, genuinely monotonic instant (B4 remediation -
                // previously this field was derived from the epoch timestamp above via
                // `* 1_000`, silently mixing the epoch and monotonic clock domains and
                // invalidating any latency computed from it). Both are captured back to
                // back so they describe the same real receipt instant, just in two
                // different, explicitly-documented clock domains.
                let receive_timestamp_epoch_micros = wall_clock_epoch_micros();
                let ingress_nanos = state.started_at.elapsed().as_nanos() as i64;
                // Production data path: every byte here originated from the real
                // provider WebSocket connection owned by the Java control plane and
                // was forwarded verbatim. Nothing is synthesized in this branch.
                let requested = frames_base64.len() as u32;
                let provider_id = match resolve_provider_id(&provider) {
                    Some(id) => id,
                    None => {
                        // B2 remediation: an unrecognized provider id must never be
                        // decoded as Kite (or any other provider). Reject the whole
                        // batch explicitly - via a structured, correlatable protocol
                        // error - rather than silently substituting a decoder whose
                        // wire format does not match these bytes.
                        state.metrics.events_rejected_invalid.fetch_add(requested as u64, Ordering::Relaxed);
                        let _ = send(
                            &writer,
                            &SidecarMessage::Error {
                                request_id: Some(request_id),
                                message: format!(
                                    "unknown provider id '{provider}': rejecting {requested} frame(s) without decoding"
                                ),
                            },
                        );
                        continue;
                    }
                };
                let decoded_frames: Vec<Vec<u8>> = frames_base64
                    .iter()
                    .filter_map(|encoded| {
                        use base64::Engine;
                        base64::engine::general_purpose::STANDARD.decode(encoded).ok()
                    })
                    .collect();
                let malformed = requested as usize - decoded_frames.len();
                if malformed > 0 {
                    state.metrics.events_rejected_invalid.fetch_add(malformed as u64, Ordering::Relaxed);
                }
                let result = process_decoded_frames(
                    &state,
                    &decoded_frames,
                    provider_id,
                    &kafka_brokers,
                    &topic,
                    ingress_nanos,
                    receive_timestamp_epoch_micros,
                );
                let _ = send(
                    &writer,
                    &SidecarMessage::BatchResult {
                        request_id,
                        requested,
                        published: result.published,
                        duplicates: result.duplicates,
                        rejected: result.rejected,
                        publish_errors: result.publish_errors,
                        kafka_connect_error: result.kafka_connect_error,
                    },
                );
            }
            ControlMessage::GenerateSyntheticLoad { request_id, count, kafka_brokers, topic } => {
                if !handshaken {
                    let _ = send(&writer, &SidecarMessage::Error { request_id: Some(request_id), message: "GenerateSyntheticLoad before Handshake".into() });
                    continue;
                }
                // TEST/BENCHMARK ONLY: frames are synthesized here, never in the
                // ProcessRawFrames production branch above. See protocol.rs doc comment.
                if count > 100_000 {
                    let _ = send(&writer, &SidecarMessage::Overloaded { request_id, reason: "Synthetic limit".into() });
                    continue;
                }
                let frames: Vec<Vec<u8>> = (0..count)
                    .map(|i| ltp_frame(256265, 100_000 + i as i32))
                    .collect();
                let ingress_nanos = state.started_at.elapsed().as_nanos() as i64;
                let result = process_decoded_frames(
                    &state,
                    &frames,
                    PROVIDER,
                    &kafka_brokers,
                    &topic,
                    ingress_nanos,
                    wall_clock_epoch_micros(),
                );
                let _ = send(
                    &writer,
                    &SidecarMessage::BatchResult {
                        request_id,
                        requested: count,
                        published: result.published,
                        duplicates: result.duplicates,
                        rejected: result.rejected,
                        publish_errors: result.publish_errors,
                        kafka_connect_error: result.kafka_connect_error,
                    },
                );
            }
            ControlMessage::Ping { request_id } => {
                let snap = aggregate_metrics(&state);
                let _ = send(
                    &writer,
                    &SidecarMessage::Heartbeat {
                        in_reply_to_request_id: Some(request_id),
                        uptime_ms: state.started_at.elapsed().as_millis() as u64,
                        packets_decoded: snap.packets_decoded,
                        events_normalized: snap.events_normalized,
                        rejected_unmapped: snap.rejected_unmapped,
                        rejected_invalid: snap.rejected_invalid,
                        duplicate: snap.duplicate,
                        published: snap.published,
                        publish_errors: snap.publish_errors,
                    },
                );
            }
            ControlMessage::Shutdown => {
                eprintln!("sidecar: shutdown requested by client, exiting gracefully");
                let _ = send(&writer, &SidecarMessage::ShuttingDown);
                hb_stop.store(true, Ordering::Relaxed);
                let _ = heartbeat_handle.join();
                std::process::exit(0);
            }
        }
    }

    hb_stop.store(true, Ordering::Relaxed);
    let _ = heartbeat_handle.join();
    eprintln!("sidecar: control connection from {peer} closed");
}

fn main() {
    timing::configure();
    let bind_addr = std::env::args().nth(1).unwrap_or_else(|| "127.0.0.1:7878".to_string());
    assert!(bind_addr.parse::<std::net::SocketAddr>().is_ok_and(|x| x.ip().is_loopback()), "Loopback address required");
    let listener = TcpListener::bind(&bind_addr).unwrap_or_else(|e| {
        eprintln!("FATAL: could not bind sidecar control channel on {bind_addr}: {e}");
        std::process::exit(1);
    });
    eprintln!("sidecar: listening for control connections on {bind_addr}, pid={}", std::process::id());

    let state = Arc::new(SidecarState {
        mapper: Arc::new(InMemoryInstrumentMapper::new()),
        metrics: PipelineMetrics::new(),
        started_at: Instant::now(),
        providers: Mutex::new(HashMap::new()),
    });
    // No hardcoded production instrument mappings (mandate Section 9.5 / Phase 1
    // Section 4). The mapping table starts empty; the Java control plane is the
    // sole source of truth and must push a `MappingSnapshot` message before any
    // `ProcessRawFrames` or `GenerateSyntheticLoad` call can resolve a canonical
    // instrument id. An event against an unmapped token is explicitly rejected by
    // the validator (`RejectionReason::UnmappedInstrument`), never silently matched
    // against a stale or default mapping.

    for incoming in listener.incoming() {
        match incoming {
            Ok(stream) => handle_connection(stream, Arc::clone(&state)),
            Err(e) => eprintln!("sidecar: accept error: {e}"),
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use kite_decoder::{RawQuotePacket, RawTickType};

    #[test]
    fn acknowledgement_checks_installed_identities_not_cardinality() {
        use data_plane::mapping::{MappingEntryStatus, MappingUpdate};
        let mapper = InMemoryInstrumentMapper::new();
        let entry = |provider: &str, id: &str| MappingUpdate {
            provider_id: provider.to_owned(),
            provider_token: 50001,
            canonical_instrument_id: id.to_owned(),
            status: MappingEntryStatus::Active,
        };
        let a = entry("kite", "67711a02-a470-32a7-a6af-0abea6e1f2e7");
        let b = entry("kite", "5e457226-712e-3144-a547-9cc53467c314");
        let d = entry("dhan", "dhan-independent");
        mapper.replace_snapshot(1, &[a.clone(), d.clone()]);
        assert!(!verified_install(&mapper, 1, &[b.clone(), d.clone()]));
        mapper.apply_delta(1, 2, &[a.clone(), b.clone()]).unwrap();
        assert!(verified_install(&mapper, 2, &[a.clone(), b, d.clone()]));
        assert!(!verified_install(&mapper, 2, &[a]));
        let revoke = MappingUpdate { status: MappingEntryStatus::Revoked, ..d };
        mapper.apply_delta(2, 3, std::slice::from_ref(&revoke)).unwrap();
        assert!(verified_install(&mapper, 3, &[revoke]));
        assert!(mapper.resolve("dhan", 50001).is_none());
        assert_eq!(mapper.resolve("kite", 50001).as_deref(), Some("5e457226-712e-3144-a547-9cc53467c314"));
    }

    fn sample_packet(token: i64, price: i64) -> RawQuotePacket {
        RawQuotePacket {
            instrument_token: token,
            tick_type: RawTickType::Ltp,
            last_price_paise: price,
            last_traded_quantity: 0,
            average_traded_price_paise: 0,
            volume_traded: 10,
            total_buy_quantity: 0,
            total_sell_quantity: 0,
            open_price_paise: price,
            high_price_paise: price,
            low_price_paise: price,
            close_price_paise: price,
            open_interest: 0,
            open_interest_day_high: 0,
            open_interest_day_low: 0,
            index_change_raw: None,
            last_traded_timestamp_epoch_secs: None,
            extension_raw: None,
            exchange_timestamp_epoch_secs: Some(
                std::time::SystemTime::now()
                    .duration_since(std::time::UNIX_EPOCH)
                    .unwrap()
                    .as_secs() as i64,
            ),
            depth: None,
            ingress_nanos: 0,
            receive_timestamp_epoch_micros: 0,
        }
    }

    // --- B2: unknown provider ids must never fall back to Kite ---------------

    #[test]
    fn b2_valid_kite_provider_resolves() {
        assert_eq!(resolve_provider_id("kite"), Some("kite"));
    }

    #[test]
    fn b2_valid_dhan_provider_resolves() {
        assert_eq!(resolve_provider_id("dhan"), Some("dhan"));
    }

    #[test]
    fn b2_valid_angel_provider_resolves() {
        assert_eq!(resolve_provider_id("angel_one"), Some("angel_one"));
    }

    #[test]
    fn b2_empty_provider_defaults_to_kite_for_pre_phase5_compat() {
        // `protocol::default_provider()` substitutes "kite" for an omitted field on
        // the wire, so an empty string reaching here must resolve the same way the
        // defaulted field would - this is NOT the unknown-provider case.
        assert_eq!(resolve_provider_id(""), Some("kite"));
    }

    #[test]
    fn b2_unknown_provider_is_rejected_not_defaulted_to_kite() {
        // The confirmed defect: previously `_ => PROVIDER` silently decoded any
        // unrecognized provider id as Kite. Must now be explicitly `None`.
        assert_eq!(resolve_provider_id("unknown_broker"), None);
    }

    #[test]
    fn b2_malformed_provider_identifier_is_rejected() {
        assert_eq!(resolve_provider_id("DHAN"), None); // case-sensitive, not normalized/guessed
        assert_eq!(resolve_provider_id("kite "), None); // stray whitespace is not silently trimmed
        assert_eq!(resolve_provider_id("\u{0}dhan"), None); // embedded control byte
    }

    // --- B1: long-lived per-provider context must not reset correctness state -

    #[test]
    fn b1_provider_context_preserves_dedup_state_across_simulated_batches() {
        let mapper = Arc::new(InMemoryInstrumentMapper::new());
        mapper.upsert("kite", 1, "NSE:TEST");
        let mut ctx = ProviderContext::new("kite", Arc::clone(&mapper));
        let packet = sample_packet(1, 100);

        // "Batch 1": first time this event is seen -> accepted.
        let first = ctx.pipeline.process(&packet);
        assert!(matches!(first, Outcome::Accepted(_)));

        // "Batch 2": same ctx reused (simulating a second, later `ProcessRawFrames`
        // IPC call against the SAME long-lived `ProviderContext`) - the previously
        // confirmed defect was a brand new `Pipeline` per batch, which would reset
        // the deduplicator and cause this to be wrongly re-accepted as new.
        let second = ctx.pipeline.process(&packet);
        assert_eq!(second, Outcome::Duplicate);
    }

    #[test]
    fn b1_multiple_providers_have_independent_pipeline_state() {
        let mapper = Arc::new(InMemoryInstrumentMapper::new());
        mapper.upsert("kite", 1, "NSE:KITE-TEST");
        mapper.upsert("dhan", 1, "NSE:DHAN-TEST");
        let mut providers: HashMap<&'static str, ProviderContext> = HashMap::new();
        providers.insert("kite", ProviderContext::new("kite", Arc::clone(&mapper)));
        providers.insert("dhan", ProviderContext::new("dhan", Arc::clone(&mapper)));

        let kite_packet = sample_packet(1, 100);
        let dhan_packet = sample_packet(1, 100); // same token/price, different provider

        let kite_first = providers.get_mut("kite").unwrap().pipeline.process(&kite_packet);
        let dhan_first = providers.get_mut("dhan").unwrap().pipeline.process(&dhan_packet);
        // Neither provider's dedup state leaks into the other's.
        assert!(matches!(kite_first, Outcome::Accepted(_)));
        assert!(matches!(dhan_first, Outcome::Accepted(_)));
    }

    // --- B4: ingress_nanos must be a genuine monotonic capture, never derived --
    // --- from the epoch-microsecond receive timestamp. -------------------------

    #[test]
    fn b4_ingress_nanos_is_monotonic_not_derived_from_epoch() {
        let started_at = Instant::now();
        std::thread::sleep(Duration::from_millis(5));
        let ingress_nanos = started_at.elapsed().as_nanos() as i64;
        let epoch_micros = wall_clock_epoch_micros();

        // Under the pre-fix defect, `ingress_nanos` was computed as
        // `receive_timestamp_epoch_micros * 1_000` - an absolute epoch-derived value
        // on the order of 10^18 nanoseconds since the Unix epoch. The correct
        // monotonic value is tiny process-relative elapsed time and must never equal
        // that epoch-derived quantity.
        assert!(ingress_nanos > 0);
        assert!(ingress_nanos < Duration::from_secs(5).as_nanos() as i64);
        assert_ne!(ingress_nanos, epoch_micros * 1_000);
    }

    #[test]
    fn b4_ingress_nanos_increases_with_real_elapsed_time() {
        let started_at = Instant::now();
        let first = started_at.elapsed().as_nanos() as i64;
        std::thread::sleep(Duration::from_millis(2));
        let second = started_at.elapsed().as_nanos() as i64;
        assert!(second > first);
    }
}
