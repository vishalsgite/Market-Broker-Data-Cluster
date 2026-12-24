//! Canonical, provider-neutral market event — the output of the Rust data plane.
//!
//! IMPORTANT per the S1 mapping-accuracy mandate: `canonical_instrument_id` is never
//! derived from the provider's instrument token directly. It is resolved through an
//! `InstrumentMapper` (see `mapping.rs`). If no mapping exists, the field is `None`
//! and the validator rejects the event rather than fabricating an identity.

use kite_decoder::{RawDepthLevel, RawMarketDepth, RawQuotePacket};
use serde::Serialize;

/// Mirrors `kite_decoder::RawDepthLevel` in the canonical, provider-neutral schema so
/// downstream consumers never need a provider-specific type on the hot path.
#[derive(Debug, Clone, Serialize, PartialEq)]
pub struct CanonicalDepthLevel {
    pub quantity: i32,
    pub price_paise: i64,
    pub orders: i32,
}

impl From<&RawDepthLevel> for CanonicalDepthLevel {
    fn from(level: &RawDepthLevel) -> Self {
        CanonicalDepthLevel {
            quantity: level.quantity,
            price_paise: level.price_in_paise,
            orders: level.orders,
        }
    }
}

/// Full five-level market depth, both sides. `None` on the event means the packet's
/// tick type carries no depth information (e.g. LTP/QUOTE), not that depth was
/// discarded.
#[derive(Debug, Clone, Serialize, PartialEq)]
pub struct CanonicalMarketDepth {
    pub buy_levels: Vec<CanonicalDepthLevel>,
    pub sell_levels: Vec<CanonicalDepthLevel>,
}

impl From<&RawMarketDepth> for CanonicalMarketDepth {
    fn from(depth: &RawMarketDepth) -> Self {
        CanonicalMarketDepth {
            buy_levels: depth.buy_levels.iter().map(CanonicalDepthLevel::from).collect(),
            sell_levels: depth.sell_levels.iter().map(CanonicalDepthLevel::from).collect(),
        }
    }
}

#[derive(Debug, Clone, Serialize, PartialEq)]
pub struct CanonicalEvent {
    /// Resolved canonical instrument identity (NOT the provider token). `None` means
    /// mapping was not found — this is a validation failure, not a fabricated value.
    pub canonical_instrument_id: Option<String>,
    pub provider_id: &'static str,
    pub provider_instrument_token: i64,
    pub event_type: &'static str,
    pub last_price_paise: i64,
    pub last_traded_quantity: i32,
    pub average_traded_price_paise: i64,
    pub volume_traded: i64,
    pub total_buy_quantity: i32,
    pub total_sell_quantity: i32,
    pub open_price_paise: i64,
    pub high_price_paise: i64,
    pub low_price_paise: i64,
    pub close_price_paise: i64,
    pub open_interest: i64,
    pub open_interest_day_high: i64,
    pub open_interest_day_low: i64,
    /// Signed index word, without a guessed price or percent conversion.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub index_change_raw: Option<i32>,
    /// Provider last trade time, independent of exchange time.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub last_traded_timestamp_epoch_secs: Option<i64>,
    /// Signed extension only for a 188-byte Kite packet.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub extension_raw: Option<i32>,
    /// Exchange-reported timestamp, epoch seconds. `None` when the provider supplied
    /// no usable timestamp (never coerced to epoch-zero).
    pub exchange_timestamp_epoch_secs: Option<i64>,
    /// Full market depth (bid/ask, 5 levels each side) when the tick type provides
    /// it. Never silently dropped: `None` means genuinely absent for this tick type.
    pub depth: Option<CanonicalMarketDepth>,
    /// Monotonic ingress instant captured by the decoder (nanoseconds), used only for
    /// internal latency measurement - never shipped as a substitute for exchange time.
    pub ingress_nanos: i64,
    /// Wall-clock epoch microseconds captured when the raw frame carrying this packet
    /// was received by the sidecar, before decoding began (Phase 2 mandate Section 5:
    /// "Receive timestamp"). Always present — unlike `exchange_timestamp_epoch_secs`,
    /// which depends on the provider actually supplying one.
    pub receive_timestamp_epoch_micros: i64,
    /// Which of exchange, trade-only or receive-only timing is available.
    pub timestamp_provenance: &'static str,
    pub schema_version: u32,
}

const SCHEMA_VERSION: u32 = 3;

fn event_type_label(tick_type: kite_decoder::RawTickType) -> &'static str {
    use kite_decoder::RawTickType::*;
    match tick_type {
        IndexQuote => "INDEX_QUOTE",
        Ltp => "LTP",
        Quote => "QUOTE",
        Full68 => "FULL",
        FullOi => "FULL_OI",
        Unknown => "UNKNOWN",
    }
}

/// Normalizes a decoded Kite packet into a canonical event. Instrument-identity
/// resolution is delegated to `mapper` so this function never invents an identity.
///
/// Schema version 3 (bumped from 2): adds `receive_timestamp_epoch_micros` and
/// `timestamp_provenance` (Phase 2 mandate Section 5) - previously only a monotonic,
/// internal-only `ingress_nanos` was carried, with no wall-clock receive time and no
/// explicit signal distinguishing "the provider told us when this happened" from "we
/// only know when we received it".
pub fn normalize(
    packet: &RawQuotePacket,
    provider_id: &'static str,
    mapper: &dyn crate::mapping::InstrumentMapper,
) -> CanonicalEvent {
    let timestamp_provenance = if packet.exchange_timestamp_epoch_secs.is_some() {
        "PROVIDER_EXCHANGE_TIMESTAMP"
    } else if packet.last_traded_timestamp_epoch_secs.is_some() {
        "PROVIDER_LAST_TRADE_TIMESTAMP"
    } else {
        "RECEIVE_TIMESTAMP_ONLY"
    };
    CanonicalEvent {
        canonical_instrument_id: mapper.resolve(provider_id, packet.instrument_token),
        provider_id,
        provider_instrument_token: packet.instrument_token,
        event_type: event_type_label(packet.tick_type),
        last_price_paise: packet.last_price_paise,
        last_traded_quantity: packet.last_traded_quantity,
        average_traded_price_paise: packet.average_traded_price_paise,
        volume_traded: packet.volume_traded,
        total_buy_quantity: packet.total_buy_quantity,
        total_sell_quantity: packet.total_sell_quantity,
        open_price_paise: packet.open_price_paise,
        high_price_paise: packet.high_price_paise,
        low_price_paise: packet.low_price_paise,
        close_price_paise: packet.close_price_paise,
        open_interest: packet.open_interest,
        open_interest_day_high: packet.open_interest_day_high,
        open_interest_day_low: packet.open_interest_day_low,
        index_change_raw: packet.index_change_raw,
        last_traded_timestamp_epoch_secs: packet.last_traded_timestamp_epoch_secs,
        extension_raw: packet.extension_raw,
        exchange_timestamp_epoch_secs: packet.exchange_timestamp_epoch_secs,
        depth: packet.depth.as_ref().map(CanonicalMarketDepth::from),
        ingress_nanos: packet.ingress_nanos,
        receive_timestamp_epoch_micros: packet.receive_timestamp_epoch_micros,
        timestamp_provenance,
        schema_version: SCHEMA_VERSION,
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::mapping::InMemoryInstrumentMapper;
    use kite_decoder::{RawQuotePacket, RawTickType};

    fn ltp_packet() -> RawQuotePacket {
        RawQuotePacket {
            instrument_token: 256265,
            tick_type: RawTickType::Ltp,
            last_price_paise: 1_234_500,
            last_traded_quantity: 0,
            average_traded_price_paise: 0,
            volume_traded: 0,
            total_buy_quantity: 0,
            total_sell_quantity: 0,
            open_price_paise: 0,
            high_price_paise: 0,
            low_price_paise: 0,
            close_price_paise: 0,
            open_interest: 0,
            open_interest_day_high: 0,
            open_interest_day_low: 0,
            index_change_raw: None,
            last_traded_timestamp_epoch_secs: None,
            extension_raw: None,
            exchange_timestamp_epoch_secs: None,
            depth: None,
            ingress_nanos: 42,
            receive_timestamp_epoch_micros: 1_700_000_000_000_000,
        }
    }

    /// D4 (Java/Rust schema-compatibility audit): `canonical.rs` previously had no
    /// `#[cfg(test)]` module of its own -- it was only exercised indirectly through
    /// `dedup.rs`/`pipeline.rs` tests. This pins the exact JSON field names on the
    /// wire so a future accidental rename (e.g. via an IDE refactor) is caught here
    /// instead of silently reaching Kafka under a new field name. This is NOT a
    /// cross-language parity test against the Java `MarketEventEnvelope` -- the two
    /// are intentionally different schemas published to different topics (see
    /// `kafka_publisher.rs` module doc and `docs/S1_PHASE_2_KITE_LIVE_PIPELINE.md`
    /// section 5) -- it only guards this crate's own public JSON contract.
    #[test]
    fn normalize_produces_the_documented_json_field_names() {
        let mapper = InMemoryInstrumentMapper::new();
        mapper.upsert("kite", 256265, "NSE:NIFTY50-INDEX");
        let event = normalize(&ltp_packet(), "kite", &mapper);

        let json = serde_json::to_value(&event).expect("CanonicalEvent must serialize to JSON");
        let obj = json.as_object().expect("CanonicalEvent serializes to a JSON object");

        for field in [
            "canonical_instrument_id",
            "provider_id",
            "provider_instrument_token",
            "event_type",
            "last_price_paise",
            "last_traded_quantity",
            "average_traded_price_paise",
            "volume_traded",
            "total_buy_quantity",
            "total_sell_quantity",
            "open_price_paise",
            "high_price_paise",
            "low_price_paise",
            "close_price_paise",
            "open_interest",
            "open_interest_day_high",
            "open_interest_day_low",
            "exchange_timestamp_epoch_secs",
            "depth",
            "ingress_nanos",
            "receive_timestamp_epoch_micros",
            "timestamp_provenance",
            "schema_version",
        ] {
            assert!(obj.contains_key(field), "expected JSON field '{field}' to be present, got: {obj:?}");
        }

        assert_eq!(obj["canonical_instrument_id"], serde_json::json!("NSE:NIFTY50-INDEX"));
        assert_eq!(obj["provider_id"], serde_json::json!("kite"));
        assert_eq!(obj["event_type"], serde_json::json!("LTP"));
        assert_eq!(obj["timestamp_provenance"], serde_json::json!("RECEIVE_TIMESTAMP_ONLY"));
        assert_eq!(obj["schema_version"], serde_json::json!(SCHEMA_VERSION));
    }

    /// An unmapped token must never fabricate a canonical id: `canonical_instrument_id`
    /// is `null` on the wire, matching `validation::validate`'s expectation that this
    /// is the signal used to reject the event rather than publish a guessed identity.
    #[test]
    fn normalize_leaves_canonical_instrument_id_null_when_unmapped() {
        let mapper = InMemoryInstrumentMapper::new();
        let event = normalize(&ltp_packet(), "kite", &mapper);

        let json = serde_json::to_value(&event).expect("CanonicalEvent must serialize to JSON");
        assert_eq!(json["canonical_instrument_id"], serde_json::Value::Null);
    }
}

