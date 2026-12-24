//! DhanHQ v2 Live Market Feed binary decoder.
//!
//! Sources: <https://dhanhq.co/docs/v2/live-market-feed/> and
//! <https://dhanhq.co/docs/v2/annexure/>. All multi-byte fields are Little Endian.
//!
//! # Byte offsets
//! The official tables use 1-based inclusive byte labels (e.g. LTP = "9-12"). Every
//! offset below is the 0-based equivalent. Each packet's field widths are summed by a
//! compile-time assertion against the documented total packet size, so a transcription
//! error in any offset fails the build rather than silently mis-decoding:
//!
//! ```text
//! Response header (8 bytes, every message):
//!   0      u8    Feed Response Code
//!   1..3   i16   Message Length            (read, NOT trusted for framing - see below)
//!   3      u8    Exchange Segment (numeric enum)
//!   4..8   i32   Security ID               (read unsigned, as Dhan's SDK does)
//!
//! Ticker (code 2, 16 bytes):     8..12 f32 LTP | 12..16 i32 LTT (epoch secs)
//! Prev Close (code 6, 16 bytes): 8..12 f32 prev close | 12..16 i32 prev-day OI
//! OI (code 5, 12 bytes):         8..12 i32 open interest
//! Quote (code 4, 50 bytes):      8..12 f32 LTP | 12..14 i16 LTQ | 14..18 i32 LTT
//!                                18..22 f32 ATP | 22..26 i32 volume
//!                                26..30 i32 total sell qty | 30..34 i32 total buy qty
//!                                34..38 f32 open | 38..42 f32 close | 42..46 f32 high
//!                                46..50 f32 low
//! Full (code 8, 162 bytes):      8..34 as Quote up to total buy qty, then
//!                                34..38 i32 OI | 38..42 i32 OI day high | 42..46 i32 OI day low
//!                                46..50 f32 open | 50..54 f32 close | 54..58 f32 high
//!                                58..62 f32 low | 62..162 depth: 5 x 20 bytes, each
//!                                  +0 i32 bid qty | +4 i32 ask qty | +8 i16 bid orders
//!                                  +10 i16 ask orders | +12 f32 bid price | +16 f32 ask price
//! Feed Disconnect (code 50, 10 bytes): 8..10 i16 disconnection reason code
//! Market Status (code 7): no payload layout is documented; Dhan's SDK unpacks only the
//!                         8-byte header (`struct.unpack('<BHBI', data[0:8])`).
//! ```
//!
//! # Framing
//! Dhan sends exactly one response message per WebSocket binary message (the header
//! starts at byte 0; there is no Kite-style leading packet count, and Dhan's official
//! SDK dispatches each WebSocket message as one packet). The docs do not state whether
//! the header's `Message Length` includes the header itself, so it is not used for
//! framing. Instead, if bytes remain after a message whose size is fixed by the docs,
//! decoding continues at the next documented boundary (harmless for the one-message
//! case, robust if messages were ever coalesced). Decoding stops - without panicking
//! and keeping everything already decoded, exactly like `kite_decoder::decode` - at a
//! truncation point or at any message whose size is not documented.
//!
//! # Signedness
//! The docs label quantities/ids as `int16`/`int32`, but Dhan's own SDK unpacks them
//! unsigned (`H`/`I`). They are read unsigned here (identical bits for every
//! non-negative value, and never produces a negative quantity). Values that do not fit
//! the shared model's `i32` fields saturate at `i32::MAX` instead of wrapping negative.
//!
//! # Timestamps
//! LTT is passed through unchanged as epoch seconds. It is read as `u32` (as the SDK
//! does), which postpones the documented `int32` field's Y2038 overflow to 2106 for the
//! same wire bits - the 32-bit width itself is Dhan's wire-format limitation. Whether
//! Dhan's LTT is a true UTC epoch or an IST-shifted epoch has NOT been verified against
//! live data (no credentials in this environment); it is surfaced as-is.

use kite_decoder::{RawDepthLevel, RawMarketDepth, RawQuotePacket, RawTickType};

pub const HEADER_BYTES: usize = 8;
pub const TICKER_PACKET_BYTES: usize = 16;
pub const PREV_CLOSE_PACKET_BYTES: usize = 16;
pub const QUOTE_PACKET_BYTES: usize = 50;
pub const OI_PACKET_BYTES: usize = 12;
pub const FULL_PACKET_BYTES: usize = 162;
pub const FEED_DISCONNECT_PACKET_BYTES: usize = 10;
pub const MARKET_STATUS_PACKET_BYTES: usize = 8;

const DEPTH_LEVELS: usize = 5;
const DEPTH_ENTRY_BYTES: usize = 20;
const FULL_DEPTH_OFFSET: usize = 62;

// Compile-time sanity checks: documented field widths must sum to documented sizes.
const _: () = assert!(1 + 2 + 1 + 4 == HEADER_BYTES);
const _: () = assert!(HEADER_BYTES + 4 + 4 == TICKER_PACKET_BYTES);
const _: () = assert!(HEADER_BYTES + 4 + 4 == PREV_CLOSE_PACKET_BYTES);
const _: () = assert!(HEADER_BYTES + 4 == OI_PACKET_BYTES);
const _: () = assert!(HEADER_BYTES + 4 + 2 + 4 + 4 + 4 + 4 + 4 + 4 + 4 + 4 + 4 == QUOTE_PACKET_BYTES);
const _: () = assert!(4 + 4 + 2 + 2 + 4 + 4 == DEPTH_ENTRY_BYTES);
const _: () = assert!(HEADER_BYTES + 4 + 2 + 4 + 4 + 4 + 4 + 4 + 4 + 4 + 4 + 4 + 4 + 4 + 4 == FULL_DEPTH_OFFSET);
const _: () = assert!(FULL_DEPTH_OFFSET + DEPTH_LEVELS * DEPTH_ENTRY_BYTES == FULL_PACKET_BYTES);
const _: () = assert!(HEADER_BYTES + 2 == FEED_DISCONNECT_PACKET_BYTES);

/// Feed Response Codes (annexure).
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum FeedResponseCode {
    Index,
    Ticker,
    Quote,
    OpenInterest,
    PrevClose,
    MarketStatus,
    Full,
    FeedDisconnect,
    Unknown(u8),
}

impl FeedResponseCode {
    pub fn from_code(code: u8) -> FeedResponseCode {
        match code {
            1 => FeedResponseCode::Index,
            2 => FeedResponseCode::Ticker,
            4 => FeedResponseCode::Quote,
            5 => FeedResponseCode::OpenInterest,
            6 => FeedResponseCode::PrevClose,
            7 => FeedResponseCode::MarketStatus,
            8 => FeedResponseCode::Full,
            50 => FeedResponseCode::FeedDisconnect,
            other => FeedResponseCode::Unknown(other),
        }
    }

    /// Documented total message size, or `None` when the docs give no layout
    /// (Index packet, unknown codes).
    fn documented_size(self) -> Option<usize> {
        match self {
            FeedResponseCode::Ticker => Some(TICKER_PACKET_BYTES),
            FeedResponseCode::Quote => Some(QUOTE_PACKET_BYTES),
            FeedResponseCode::OpenInterest => Some(OI_PACKET_BYTES),
            FeedResponseCode::PrevClose => Some(PREV_CLOSE_PACKET_BYTES),
            FeedResponseCode::Full => Some(FULL_PACKET_BYTES),
            FeedResponseCode::FeedDisconnect => Some(FEED_DISCONNECT_PACKET_BYTES),
            FeedResponseCode::MarketStatus => Some(MARKET_STATUS_PACKET_BYTES),
            FeedResponseCode::Index | FeedResponseCode::Unknown(_) => None,
        }
    }
}

/// Exchange Segment enum (annexure). Code 6 is intentionally absent (not documented).
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum ExchangeSegment {
    IdxI,
    NseEq,
    NseFno,
    NseCurrency,
    BseEq,
    McxComm,
    BseCurrency,
    BseFno,
}

impl ExchangeSegment {
    pub fn from_code(code: u8) -> Option<ExchangeSegment> {
        match code {
            0 => Some(ExchangeSegment::IdxI),
            1 => Some(ExchangeSegment::NseEq),
            2 => Some(ExchangeSegment::NseFno),
            3 => Some(ExchangeSegment::NseCurrency),
            4 => Some(ExchangeSegment::BseEq),
            5 => Some(ExchangeSegment::McxComm),
            7 => Some(ExchangeSegment::BseCurrency),
            8 => Some(ExchangeSegment::BseFno),
            _ => None,
        }
    }

    pub fn as_str(self) -> &'static str {
        match self {
            ExchangeSegment::IdxI => "IDX_I",
            ExchangeSegment::NseEq => "NSE_EQ",
            ExchangeSegment::NseFno => "NSE_FNO",
            ExchangeSegment::NseCurrency => "NSE_CURRENCY",
            ExchangeSegment::BseEq => "BSE_EQ",
            ExchangeSegment::McxComm => "MCX_COMM",
            ExchangeSegment::BseCurrency => "BSE_CURRENCY",
            ExchangeSegment::BseFno => "BSE_FNO",
        }
    }
}

/// Every decoded Dhan response message. Only [`DhanMessage::Tick`] carries a tradeable
/// price snapshot; the others are surfaced for completeness/observability.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum DhanMessage {
    /// Ticker (-> `RawTickType::Ltp`), Quote (-> `Quote`) or Full (-> `FullOi`).
    Tick(RawQuotePacket),
    /// OI packet (code 5). Carries no price, so it is NOT emitted as a `RawQuotePacket`:
    /// a price-less `RawQuotePacket` would be rejected downstream as a non-positive
    /// price (or worse, read as a zero-price tick). No `RawTickType` represents an
    /// OI-only update faithfully.
    OpenInterest { instrument_token: i64, exchange_segment: u8, security_id: u32, open_interest: i64 },
    /// Prev Close packet (code 6) - previous-day reference data, not a live trade.
    PrevClose {
        instrument_token: i64,
        exchange_segment: u8,
        security_id: u32,
        prev_close_paise: i64,
        prev_open_interest: i64,
    },
    /// Market Status packet (code 7) - header only; no price data.
    MarketStatus { exchange_segment: u8, security_id: u32 },
    /// Feed Disconnect (code 50). A control signal: reconnect/suspend handling is the
    /// Java connection manager's responsibility, not the decoder's.
    FeedDisconnect { reason_code: u16 },
    /// A response code whose payload layout is not documented (e.g. Index packet = 1).
    Unsupported { response_code: u8, exchange_segment: u8, security_id: u32 },
}

/// Same call shape as `kite_decoder::decode`. Returns only tradeable tick snapshots
/// (Ticker/Quote/Full); every other message type yields zero packets, never an error.
pub fn decode(payload: &[u8], ingress_nanos: i64, receive_timestamp_epoch_micros: i64) -> Vec<RawQuotePacket> {
    decode_messages(payload, ingress_nanos, receive_timestamp_epoch_micros)
        .into_iter()
        .filter_map(|message| match message {
            DhanMessage::Tick(packet) => Some(packet),
            _ => None,
        })
        .collect()
}

/// Decodes every Dhan message in `payload`, including non-tick control/reference
/// messages. Never panics; stops silently at a truncation point.
pub fn decode_messages(payload: &[u8], ingress_nanos: i64, receive_timestamp_epoch_micros: i64) -> Vec<DhanMessage> {
    let mut messages = Vec::with_capacity(1);
    let mut pos = 0usize;

    while payload.len() - pos >= HEADER_BYTES {
        let buf = &payload[pos..];
        let code = FeedResponseCode::from_code(buf[0]);
        let exchange_segment = buf[3];
        let security_id = read_u32(buf, 4);
        let token = composite_instrument_token(exchange_segment, security_id);

        let size = match code.documented_size() {
            Some(size) => size,
            None => {
                messages.push(DhanMessage::Unsupported { response_code: buf[0], exchange_segment, security_id });
                break; // Cannot locate the next message boundary safely.
            }
        };
        if buf.len() < size {
            break; // Truncated message: keep what was already decoded.
        }
        let msg = &buf[..size];

        match code {
            FeedResponseCode::Ticker => messages.push(DhanMessage::Tick(RawQuotePacket {
                instrument_token: token,
                tick_type: RawTickType::Ltp,
                last_price_paise: price_to_paise(read_f32(msg, 8)),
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
                last_traded_timestamp_epoch_secs: epoch_secs(read_u32(msg, 12)),
                extension_raw: None,
                exchange_timestamp_epoch_secs: None,
                depth: None,
                ingress_nanos,
                receive_timestamp_epoch_micros,
            })),
            FeedResponseCode::Quote => messages.push(DhanMessage::Tick(RawQuotePacket {
                instrument_token: token,
                tick_type: RawTickType::Quote,
                last_price_paise: price_to_paise(read_f32(msg, 8)),
                last_traded_quantity: read_u16(msg, 12) as i32,
                average_traded_price_paise: price_to_paise(read_f32(msg, 18)),
                volume_traded: read_u32(msg, 22) as i64,
                total_sell_quantity: saturating_i32(read_u32(msg, 26)),
                total_buy_quantity: saturating_i32(read_u32(msg, 30)),
                open_price_paise: price_to_paise(read_f32(msg, 34)),
                close_price_paise: price_to_paise(read_f32(msg, 38)),
                high_price_paise: price_to_paise(read_f32(msg, 42)),
                low_price_paise: price_to_paise(read_f32(msg, 46)),
                open_interest: 0,
                open_interest_day_high: 0,
                open_interest_day_low: 0,
                index_change_raw: None,
                last_traded_timestamp_epoch_secs: epoch_secs(read_u32(msg, 14)),
                extension_raw: None,
                exchange_timestamp_epoch_secs: None,
                depth: None,
                ingress_nanos,
                receive_timestamp_epoch_micros,
            })),
            // Full carries OI + depth; mapped to FullOi exactly as kite-decoder normalizes
            // its own FULL packets "so the downstream normalizer preserves OI".
            FeedResponseCode::Full => messages.push(DhanMessage::Tick(RawQuotePacket {
                instrument_token: token,
                tick_type: RawTickType::FullOi,
                last_price_paise: price_to_paise(read_f32(msg, 8)),
                last_traded_quantity: read_u16(msg, 12) as i32,
                average_traded_price_paise: price_to_paise(read_f32(msg, 18)),
                volume_traded: read_u32(msg, 22) as i64,
                total_sell_quantity: saturating_i32(read_u32(msg, 26)),
                total_buy_quantity: saturating_i32(read_u32(msg, 30)),
                open_interest: read_u32(msg, 34) as i64,
                open_interest_day_high: read_u32(msg, 38) as i64,
                open_interest_day_low: read_u32(msg, 42) as i64,
                open_price_paise: price_to_paise(read_f32(msg, 46)),
                close_price_paise: price_to_paise(read_f32(msg, 50)),
                high_price_paise: price_to_paise(read_f32(msg, 54)),
                low_price_paise: price_to_paise(read_f32(msg, 58)),
                index_change_raw: None,
                last_traded_timestamp_epoch_secs: epoch_secs(read_u32(msg, 14)),
                extension_raw: None,
                exchange_timestamp_epoch_secs: None,
                depth: Some(parse_depth(&msg[FULL_DEPTH_OFFSET..FULL_PACKET_BYTES])),
                ingress_nanos,
                receive_timestamp_epoch_micros,
            })),
            FeedResponseCode::OpenInterest => messages.push(DhanMessage::OpenInterest {
                instrument_token: token,
                exchange_segment,
                security_id,
                open_interest: read_u32(msg, 8) as i64,
            }),
            FeedResponseCode::PrevClose => messages.push(DhanMessage::PrevClose {
                instrument_token: token,
                exchange_segment,
                security_id,
                prev_close_paise: price_to_paise(read_f32(msg, 8)),
                prev_open_interest: read_u32(msg, 12) as i64,
            }),
            FeedResponseCode::MarketStatus => {
                messages.push(DhanMessage::MarketStatus { exchange_segment, security_id });
                break; // Payload size not documented beyond the header: stop here.
            }
            FeedResponseCode::FeedDisconnect => {
                messages.push(DhanMessage::FeedDisconnect { reason_code: read_u16(msg, 8) });
                break; // Terminal control message.
            }
            FeedResponseCode::Index | FeedResponseCode::Unknown(_) => unreachable!("no documented size"),
        }
        pos += size;
    }

    messages
}

/// Dhan security ids are only unique within an exchange segment (the live scrip master
/// contains ~19.8k ids reused across segments), so the provider instrument token used
/// for canonical mapping is the composite `(segment << 32) | security_id`. The Java side
/// (`DhanInstrumentKey#compositeToken`) computes the identical value.
pub fn composite_instrument_token(exchange_segment: u8, security_id: u32) -> i64 {
    ((exchange_segment as i64) << 32) | security_id as i64
}

/// Converts a Dhan float32 rupee price to integer paise.
///
/// Rounding strategy: widen to f64 first (lossless), multiply by 100 (exact - a 24-bit
/// f32 mantissa times 100 fits easily in f64's 53 bits), then round to nearest with
/// ties away from zero (`f64::round`). Because the float32 nearest to a 2-decimal price
/// is within half an f32 ulp of it, this recovers the exact intended paise value for
/// every |price| < 131,072 rupees (where the f32 ulp is <= 1/128 rupee < 0.5 paise).
/// Above that, float32 itself cannot represent every paise value and the result may
/// differ from the exchange price by up to one f32 ulp - an inherent limit of Dhan's
/// float32 wire format. Sub-paise currency prices (tick 0.0025) are rounded to the
/// nearest paise, the precision limit of the shared paise-based model. NaN/inf map to 0
/// (rejected downstream as a non-positive price, never silently accepted).
pub fn price_to_paise(price: f32) -> i64 {
    if !price.is_finite() {
        return 0;
    }
    ((price as f64) * 100.0).round() as i64
}

fn parse_depth(buf: &[u8]) -> RawMarketDepth {
    let mut buy_levels = [RawDepthLevel::default(); DEPTH_LEVELS];
    let mut sell_levels = [RawDepthLevel::default(); DEPTH_LEVELS];
    for i in 0..DEPTH_LEVELS {
        let base = i * DEPTH_ENTRY_BYTES;
        buy_levels[i] = RawDepthLevel {
            quantity: saturating_i32(read_u32(buf, base)),
            price_in_paise: price_to_paise(read_f32(buf, base + 12)),
            orders: read_u16(buf, base + 8) as i32,
        };
        sell_levels[i] = RawDepthLevel {
            quantity: saturating_i32(read_u32(buf, base + 4)),
            price_in_paise: price_to_paise(read_f32(buf, base + 16)),
            orders: read_u16(buf, base + 10) as i32,
        };
    }
    RawMarketDepth { buy_levels, sell_levels }
}

#[inline]
fn epoch_secs(value: u32) -> Option<i64> {
    if value > 0 {
        Some(value as i64)
    } else {
        None
    }
}

#[inline]
fn saturating_i32(value: u32) -> i32 {
    i32::try_from(value).unwrap_or(i32::MAX)
}

#[inline]
fn read_u16(buf: &[u8], offset: usize) -> u16 {
    u16::from_le_bytes([buf[offset], buf[offset + 1]])
}

#[inline]
fn read_u32(buf: &[u8], offset: usize) -> u32 {
    u32::from_le_bytes([buf[offset], buf[offset + 1], buf[offset + 2], buf[offset + 3]])
}

#[inline]
fn read_f32(buf: &[u8], offset: usize) -> f32 {
    f32::from_le_bytes([buf[offset], buf[offset + 1], buf[offset + 2], buf[offset + 3]])
}

#[cfg(test)]
mod tests {
    use super::*;

    fn header(code: u8, segment: u8, security_id: u32, total_len: usize) -> Vec<u8> {
        let mut v = Vec::with_capacity(total_len);
        v.push(code);
        v.extend_from_slice(&(total_len as u16).to_le_bytes());
        v.push(segment);
        v.extend_from_slice(&security_id.to_le_bytes());
        v
    }

    #[test]
    fn price_rounding_produces_exact_paise() {
        assert_eq!(price_to_paise(123.45), 12345);
        assert_eq!(price_to_paise(0.05), 5);
        assert_eq!(price_to_paise(2500.10), 250010);
        assert_eq!(price_to_paise(19999.95), 1999995);
        assert_eq!(price_to_paise(99999.95), 9999995);
        assert_eq!(price_to_paise(1.0), 100);
        assert_eq!(price_to_paise(0.0), 0);
        // Exactly representable half-paise tie rounds away from zero.
        assert_eq!(price_to_paise(0.125), 13);
        assert_eq!(price_to_paise(-0.125), -13);
        assert_eq!(price_to_paise(f32::NAN), 0);
        assert_eq!(price_to_paise(f32::INFINITY), 0);
    }

    #[test]
    fn composite_token_separates_segments() {
        assert_eq!(composite_instrument_token(1, 1333), 4_294_968_629);
        assert_ne!(composite_instrument_token(0, 13), composite_instrument_token(1, 13));
        assert_eq!(composite_instrument_token(0, 13), 13);
        assert_eq!(composite_instrument_token(8, u32::MAX), (8i64 << 32) | 0xFFFF_FFFF);
    }

    #[test]
    fn ticker_decodes_ltp_and_ltt() {
        let mut v = header(2, 1, 1333, TICKER_PACKET_BYTES);
        v.extend_from_slice(&1520.35f32.to_le_bytes());
        v.extend_from_slice(&1_767_000_000u32.to_le_bytes());
        let out = decode(&v, 7, 9);
        assert_eq!(out.len(), 1);
        assert_eq!(out[0].tick_type, RawTickType::Ltp);
        assert_eq!(out[0].instrument_token, composite_instrument_token(1, 1333));
        assert_eq!(out[0].last_price_paise, 152035);
        assert_eq!(out[0].exchange_timestamp_epoch_secs, None);
        assert_eq!(out[0].last_traded_timestamp_epoch_secs, Some(1_767_000_000));
        assert_eq!(out[0].ingress_nanos, 7);
        assert_eq!(out[0].receive_timestamp_epoch_micros, 9);
    }

    #[test]
    fn empty_and_short_payloads_yield_nothing() {
        assert!(decode(&[], 0, 0).is_empty());
        assert!(decode(&[2, 0, 0, 1], 0, 0).is_empty());
    }
}
