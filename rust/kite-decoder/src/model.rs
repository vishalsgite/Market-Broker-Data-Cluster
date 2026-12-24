//! Provider-neutral note: this module decodes ONLY Kite's documented binary wire
//! format (Kite Connect v3). It must never be reused for another provider's packets —
//! per the S1 provider architecture mandate, every provider gets its own independent
//! decoder based on its own verified protocol.

/// Mirrors `com.marketdata.ingestion.model.RawTickType`.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum RawTickType {
    IndexQuote,
    Ltp,
    Quote,
    Full68,
    FullOi,
    Unknown,
}

impl RawTickType {
    /// Mirrors `RawTickType.fromLength(int)` exactly.
    pub fn from_length(length: usize) -> RawTickType {
        match length {
            8 => RawTickType::Ltp,
            28 | 32 => RawTickType::IndexQuote,
            44 => RawTickType::Quote,
            184 => RawTickType::Full68,
            188 => RawTickType::FullOi,
            _ => RawTickType::Unknown,
        }
    }
}

/// Mirrors `com.marketdata.ingestion.model.RawDepthLevel`.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default)]
pub struct RawDepthLevel {
    pub quantity: i32,
    pub price_in_paise: i64,
    pub orders: i32,
}

/// Mirrors `com.marketdata.ingestion.model.RawMarketDepth` (always exactly 5+5 levels,
/// matching Kite's fixed 10-entry depth block).
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct RawMarketDepth {
    pub buy_levels: [RawDepthLevel; 5],
    pub sell_levels: [RawDepthLevel; 5],
}

/// Mirrors `com.marketdata.ingestion.model.RawQuotePacket`. Price fields are paise
/// (integer, no floating point) exactly as the Java decoder produces them — scale and
/// precision are preserved, never converted here.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct RawQuotePacket {
    pub instrument_token: i64,
    pub tick_type: RawTickType,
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
    pub index_change_raw: Option<i32>,
    /// Provider last trade time, independent of exchange time.
    pub last_traded_timestamp_epoch_secs: Option<i64>,
    /// Signed extension only for a 188-byte Kite packet.
    pub extension_raw: Option<i32>,
    /// Epoch seconds, mirroring `Instant.ofEpochSecond(...)` in the Java decoder.
    pub exchange_timestamp_epoch_secs: Option<i64>,
    pub depth: Option<RawMarketDepth>,
    /// Monotonic capture instant (nanoseconds since an arbitrary, process-local
    /// epoch) - internal latency measurement only, never shipped as the event's
    /// timestamp of record.
    pub ingress_nanos: i64,
    /// Wall-clock epoch microseconds captured by the sidecar at the moment the raw
    /// WebSocket frame containing this packet was received, BEFORE decoding began.
    /// This is the "Receive timestamp" required by the Phase 2 mandate (Section 5),
    /// distinct from `exchange_timestamp_epoch_secs` (the provider's own reported
    /// time, when present) - the two together let a downstream consumer compute
    /// exchange-to-receive latency without conflating "when the exchange says this
    /// happened" with "when our process first saw the bytes".
    pub receive_timestamp_epoch_micros: i64,
}
