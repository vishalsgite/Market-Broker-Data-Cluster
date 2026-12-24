//! Angel One SmartAPI WebSocket Streaming 2.0 binary decoder.
//!
//! Sources (see crate docs for full provenance):
//! - Official "WebSocket Streaming 2.0" page of the SmartAPI developer portal,
//!   "Response Contract for LTP, Quote and Snap Quote mode" + "Section-2) Best Five Data".
//! - Angel One's official Python SDK, `angel-one/smartapi-python`,
//!   `SmartApi/smartWebSocketV2.py` (`_parse_binary_data`, `_parse_best_5_buy_and_sell_data`).
//!
//! All multi-byte fields are Little Endian.
//!
//! # Byte offsets
//! The official table gives 0-based "Field Start Position (Index in Byte Array)" values
//! and sizes, transcribed verbatim below. Each packet's field widths are summed by a
//! compile-time assertion against the documented total packet size, so a transcription
//! error fails the build rather than silently mis-decoding:
//!
//! ```text
//! Common prefix (every mode):
//!   0        u8      Subscription Mode (1 LTP, 2 Quote, 3 Snap Quote)
//!   1        u8      Exchange Type (1 nse_cm, 2 nse_fo, 3 bse_cm, 4 bse_fo, 5 mcx_fo,
//!                    7 ncx_fo, 13 cde_fo - 7 and 13 from the official SDK constants)
//!   2..27    [u8;25] Token, ASCII, NUL-terminated
//!   27..35   i64     Sequence Number (not available for index feed - ignored)
//!   35..43   i64     Exchange Timestamp, epoch milliseconds
//!   43..51   i64     Last Traded Price           -> LTP packet ends: 51 bytes
//! Quote (mode 2) adds:
//!   51..59   i64     Last traded quantity
//!   59..67   i64     Average traded price
//!   67..75   i64     Volume traded for the day
//!   75..83   f64     Total buy quantity
//!   83..91   f64     Total sell quantity
//!   91..99   i64     Open | 99..107 i64 High | 107..115 i64 Low
//!   115..123 i64     Close                        -> Quote packet ends: 123 bytes
//! Snap Quote (mode 3) adds:
//!   123..131 i64     Last traded timestamp (unit undocumented - not used)
//!   131..139 i64     Open Interest
//!   139..147 f64     OI change % ("dummy field, contains garbage value" - not used)
//!   147..347 10 x 20 Best Five Data entries, each:
//!                    +0 i16 buy/sell flag (1 buy, 0 sell) | +2 i64 quantity
//!                    +10 i64 price | +18 i16 number of orders
//!   347..355 i64     Upper circuit | 355..363 i64 Lower circuit
//!   363..371 i64     52-week high  | 371..379 i64 52-week low -> 379 bytes
//! ```
//!
//! # Prices
//! Official note: "All prices are in paise. For currencies, the int 32 price values
//! should be divided by 10000000.0 to obtain four decimal places. For everything else,
//! the price values should be divided by 100." The field is labelled `int32` but its
//! size is 8 bytes and the official SDK unpacks it as `q` (int64), so it is read as i64.
//! Non-currency prices are therefore already integer paise and pass through unchanged.
//! Currency (`cde_fo`, exchange type 13) prices are in units of 1e-7 rupee and are
//! rounded to the nearest paise (1e-5 raw units), the precision limit of the shared
//! paise-based model.
//!
//! # Not decoded (deliberately)
//! - DEPTH mode (4, "20-level depth"): absent from the official Response Contract (which
//!   documents modes 1-3 only); its layout exists only in the SDK, carries no LTP and
//!   has 20 levels where the shared model holds 5. Yields zero packets.
//! - Tokens that are not pure ASCII digits (the live instrument master has ~2k NCDEX
//!   rows with alphanumeric tokens): they cannot form the numeric composite instrument
//!   token, so they are surfaced as [`AngelPacket::NonNumericToken`] and never emitted
//!   as a `RawQuotePacket`.
//! - Error responses: the official docs define them as JSON text frames
//!   (`{"correlationID","errorCode","errorMessage"}`, codes E1001/E1002). Text frames
//!   never reach this decoder. No binary error/control packet is documented.
//!
//! # Framing
//! The SDK parses each WebSocket binary message as exactly one packet. If bytes remain
//! after a packet whose size is fixed by its mode, decoding continues at the next
//! boundary (harmless for the one-packet case). Decoding stops - without panicking and
//! keeping everything already decoded - at a truncation point or at any packet whose
//! size is not documented.

use kite_decoder::{RawDepthLevel, RawMarketDepth, RawQuotePacket, RawTickType};

pub const TOKEN_FIELD_BYTES: usize = 25;
pub const LTP_PACKET_BYTES: usize = 51;
pub const QUOTE_PACKET_BYTES: usize = 123;
pub const SNAP_QUOTE_PACKET_BYTES: usize = 379;
pub const BEST_FIVE_ENTRY_BYTES: usize = 20;

const TOKEN_OFFSET: usize = 2;
const SEQUENCE_OFFSET: usize = 27;
const EXCHANGE_TIMESTAMP_OFFSET: usize = 35;
const LTP_OFFSET: usize = 43;
const BEST_FIVE_ENTRIES: usize = 10;
const BEST_FIVE_OFFSET: usize = 147;
const UPPER_CIRCUIT_OFFSET: usize = 347;
const DEPTH_LEVELS: usize = 5;
/// Currency prices are in 1e-7 rupee; one paise = 1e-2 rupee = 1e5 raw units.
const CURRENCY_RAW_UNITS_PER_PAISE: i64 = 100_000;

// Compile-time sanity checks: documented field widths must sum to documented sizes.
const _: () = assert!(1 + 1 == TOKEN_OFFSET);
const _: () = assert!(TOKEN_OFFSET + TOKEN_FIELD_BYTES == SEQUENCE_OFFSET);
const _: () = assert!(SEQUENCE_OFFSET + 8 == EXCHANGE_TIMESTAMP_OFFSET);
const _: () = assert!(EXCHANGE_TIMESTAMP_OFFSET + 8 == LTP_OFFSET);
const _: () = assert!(LTP_OFFSET + 8 == LTP_PACKET_BYTES);
// ltq, atp, volume, total buy (f64), total sell (f64), open, high, low, close
const _: () = assert!(LTP_PACKET_BYTES + 9 * 8 == QUOTE_PACKET_BYTES);
// last traded timestamp, open interest, OI change %
const _: () = assert!(QUOTE_PACKET_BYTES + 3 * 8 == BEST_FIVE_OFFSET);
const _: () = assert!(2 + 8 + 8 + 2 == BEST_FIVE_ENTRY_BYTES);
const _: () = assert!(BEST_FIVE_OFFSET + BEST_FIVE_ENTRIES * BEST_FIVE_ENTRY_BYTES == UPPER_CIRCUIT_OFFSET);
// upper circuit, lower circuit, 52w high, 52w low
const _: () = assert!(UPPER_CIRCUIT_OFFSET + 4 * 8 == SNAP_QUOTE_PACKET_BYTES);

/// Subscription mode (byte 0).
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum SubscriptionMode {
    Ltp,
    Quote,
    SnapQuote,
    /// SDK-only 20-level depth mode; not decoded (see module docs).
    Depth,
    Unknown(u8),
}

impl SubscriptionMode {
    pub fn from_code(code: u8) -> SubscriptionMode {
        match code {
            1 => SubscriptionMode::Ltp,
            2 => SubscriptionMode::Quote,
            3 => SubscriptionMode::SnapQuote,
            4 => SubscriptionMode::Depth,
            other => SubscriptionMode::Unknown(other),
        }
    }

    fn documented_size(self) -> Option<usize> {
        match self {
            SubscriptionMode::Ltp => Some(LTP_PACKET_BYTES),
            SubscriptionMode::Quote => Some(QUOTE_PACKET_BYTES),
            SubscriptionMode::SnapQuote => Some(SNAP_QUOTE_PACKET_BYTES),
            SubscriptionMode::Depth | SubscriptionMode::Unknown(_) => None,
        }
    }
}

/// Exchange type (byte 1). 1-5 are in the official docs; 7 (ncx_fo) and 13 (cde_fo)
/// are from the official SDK's constants and subscribe docstring.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum ExchangeType {
    NseCm,
    NseFo,
    BseCm,
    BseFo,
    McxFo,
    NcxFo,
    CdeFo,
}

impl ExchangeType {
    pub fn from_code(code: u8) -> Option<ExchangeType> {
        match code {
            1 => Some(ExchangeType::NseCm),
            2 => Some(ExchangeType::NseFo),
            3 => Some(ExchangeType::BseCm),
            4 => Some(ExchangeType::BseFo),
            5 => Some(ExchangeType::McxFo),
            7 => Some(ExchangeType::NcxFo),
            13 => Some(ExchangeType::CdeFo),
            _ => None,
        }
    }

    pub fn code(self) -> u8 {
        match self {
            ExchangeType::NseCm => 1,
            ExchangeType::NseFo => 2,
            ExchangeType::BseCm => 3,
            ExchangeType::BseFo => 4,
            ExchangeType::McxFo => 5,
            ExchangeType::NcxFo => 7,
            ExchangeType::CdeFo => 13,
        }
    }

    /// Currency derivatives use the 1e-7 rupee price scale.
    pub fn is_currency(self) -> bool {
        matches!(self, ExchangeType::CdeFo)
    }
}

/// Every decoded Angel One binary packet. Only [`AngelPacket::Tick`] carries a
/// tradeable price snapshot.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum AngelPacket {
    /// LTP (-> `RawTickType::Ltp`), Quote (-> `Quote`) or Snap Quote (-> `FullOi`).
    Tick { sequence_number: i64, packet: RawQuotePacket },
    /// A documented packet whose token is not a pure-digit value fitting u32, so no
    /// composite instrument token can be formed.
    NonNumericToken { mode: u8, exchange_type: u8, token: String },
    /// A packet whose mode (DEPTH/unknown) or exchange type is not documented.
    Unsupported { mode: u8, exchange_type: u8 },
}

/// Same call shape as `kite_decoder::decode` / `dhan_decoder::decode`. Returns only
/// tradeable tick snapshots; every other packet yields zero packets, never an error.
pub fn decode(payload: &[u8], ingress_nanos: i64, receive_timestamp_epoch_micros: i64) -> Vec<RawQuotePacket> {
    decode_packets(payload, ingress_nanos, receive_timestamp_epoch_micros)
        .into_iter()
        .filter_map(|p| match p {
            AngelPacket::Tick { packet, .. } => Some(packet),
            _ => None,
        })
        .collect()
}

/// Decodes every Angel One packet in `payload`. Never panics; stops silently at a
/// truncation point or an undocumented packet.
pub fn decode_packets(payload: &[u8], ingress_nanos: i64, receive_timestamp_epoch_micros: i64) -> Vec<AngelPacket> {
    let mut packets = Vec::with_capacity(1);
    let mut pos = 0usize;

    while payload.len() - pos >= TOKEN_OFFSET {
        let buf = &payload[pos..];
        let mode_code = buf[0];
        let exchange_code = buf[1];
        let mode = SubscriptionMode::from_code(mode_code);
        let (size, exchange) = match (mode.documented_size(), ExchangeType::from_code(exchange_code)) {
            (Some(size), Some(exchange)) => (size, exchange),
            _ => {
                packets.push(AngelPacket::Unsupported { mode: mode_code, exchange_type: exchange_code });
                break; // Cannot locate the next packet boundary safely.
            }
        };
        if buf.len() < size {
            break; // Truncated packet: keep what was already decoded.
        }
        let msg = &buf[..size];
        pos += size;

        let token_text = token_string(&msg[TOKEN_OFFSET..SEQUENCE_OFFSET]);
        let token = match parse_numeric_token(&token_text) {
            Some(token) => token,
            None => {
                packets.push(AngelPacket::NonNumericToken { mode: mode_code, exchange_type: exchange_code, token: token_text });
                continue;
            }
        };

        let price = |offset: usize| price_to_paise(read_i64(msg, offset), exchange);
        let mut packet = RawQuotePacket {
            instrument_token: composite_instrument_token(exchange_code, token),
            tick_type: RawTickType::Ltp,
            last_price_paise: price(LTP_OFFSET),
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
            exchange_timestamp_epoch_secs: epoch_millis_to_secs(read_i64(msg, EXCHANGE_TIMESTAMP_OFFSET)),
            depth: None,
            ingress_nanos,
            receive_timestamp_epoch_micros,
        };

        if matches!(mode, SubscriptionMode::Quote | SubscriptionMode::SnapQuote) {
            packet.tick_type = RawTickType::Quote;
            packet.last_traded_quantity = saturating_i32(read_i64(msg, 51));
            packet.average_traded_price_paise = price(59);
            packet.volume_traded = read_i64(msg, 67).max(0);
            packet.total_buy_quantity = quantity_from_f64(read_f64(msg, 75));
            packet.total_sell_quantity = quantity_from_f64(read_f64(msg, 83));
            packet.open_price_paise = price(91);
            packet.high_price_paise = price(99);
            packet.low_price_paise = price(107);
            packet.close_price_paise = price(115);
        }
        if mode == SubscriptionMode::SnapQuote {
            // Snap Quote carries OI + 5-level depth; mapped to FullOi exactly as
            // kite-decoder/dhan-decoder normalize their own OI+depth packets.
            packet.tick_type = RawTickType::FullOi;
            packet.open_interest = read_i64(msg, 131).max(0);
            packet.depth = Some(parse_best_five(&msg[BEST_FIVE_OFFSET..UPPER_CIRCUIT_OFFSET], exchange));
        }

        packets.push(AngelPacket::Tick { sequence_number: read_i64(msg, SEQUENCE_OFFSET), packet });
    }

    packets
}

/// Angel One tokens are only unique within an exchange type (the live instrument master
/// reuses ~13.9k token strings across exchange segments), so the provider instrument
/// token used for canonical mapping is the composite `(exchange_type << 32) | token`.
/// The Java side (`AngelOneInstrumentKey#compositeToken`) computes the identical value.
pub fn composite_instrument_token(exchange_type: u8, token: u32) -> i64 {
    ((exchange_type as i64) << 32) | token as i64
}

/// Converts an Angel One raw int64 price to integer paise for `exchange`: identity for
/// everything except currency (cde_fo), whose 1e-7 rupee values are rounded to the
/// nearest paise (ties away from zero).
pub fn price_to_paise(raw: i64, exchange: ExchangeType) -> i64 {
    if !exchange.is_currency() {
        return raw;
    }
    let quotient = raw / CURRENCY_RAW_UNITS_PER_PAISE;
    let remainder = raw % CURRENCY_RAW_UNITS_PER_PAISE;
    if remainder.unsigned_abs() * 2 >= CURRENCY_RAW_UNITS_PER_PAISE as u64 {
        quotient + raw.signum()
    } else {
        quotient
    }
}

/// Splits the 10 Best Five entries by their buy/sell flag (official docs: 1 = buy,
/// 0 = sell) into the shared 5+5 model, in wire order. Entries with any other flag
/// value are ignored.
///
/// Note: the official SDK's internal lists are named the other way round
/// (flag 0 -> "best_5_buy_data") but it swaps them again when building its output
/// (`parsed_data["best_5_buy_data"] = ...["best_5_sell_data"]`), so its published
/// result also maps flag 1 to buy - consistent with the docs.
fn parse_best_five(buf: &[u8], exchange: ExchangeType) -> RawMarketDepth {
    let mut buy_levels = [RawDepthLevel::default(); DEPTH_LEVELS];
    let mut sell_levels = [RawDepthLevel::default(); DEPTH_LEVELS];
    let (mut buys, mut sells) = (0usize, 0usize);
    for i in 0..BEST_FIVE_ENTRIES {
        let base = i * BEST_FIVE_ENTRY_BYTES;
        let level = RawDepthLevel {
            quantity: saturating_i32(read_i64(buf, base + 2)),
            price_in_paise: price_to_paise(read_i64(buf, base + 10), exchange),
            orders: read_i16(buf, base + 18).max(0) as i32,
        };
        match read_i16(buf, base) {
            1 if buys < DEPTH_LEVELS => {
                buy_levels[buys] = level;
                buys += 1;
            }
            0 if sells < DEPTH_LEVELS => {
                sell_levels[sells] = level;
                sells += 1;
            }
            _ => {}
        }
    }
    RawMarketDepth { buy_levels, sell_levels }
}

fn token_string(field: &[u8]) -> String {
    let end = field.iter().position(|&b| b == 0).unwrap_or(field.len());
    String::from_utf8_lossy(&field[..end]).into_owned()
}

fn parse_numeric_token(token: &str) -> Option<u32> {
    if token.is_empty() || token.len() > 10 || !token.bytes().all(|b| b.is_ascii_digit()) {
        return None;
    }
    token.parse::<u64>().ok().and_then(|v| u32::try_from(v).ok())
}

#[inline]
fn epoch_millis_to_secs(millis: i64) -> Option<i64> {
    if millis > 0 {
        Some(millis / 1000)
    } else {
        None
    }
}

#[inline]
fn saturating_i32(value: i64) -> i32 {
    value.clamp(0, i32::MAX as i64) as i32
}

#[inline]
fn quantity_from_f64(value: f64) -> i32 {
    if !value.is_finite() || value <= 0.0 {
        return 0;
    }
    // `as` saturates at i32::MAX for out-of-range finite values.
    value.round() as i32
}

#[inline]
fn read_i16(buf: &[u8], offset: usize) -> i16 {
    i16::from_le_bytes([buf[offset], buf[offset + 1]])
}

#[inline]
fn read_i64(buf: &[u8], offset: usize) -> i64 {
    let mut bytes = [0u8; 8];
    bytes.copy_from_slice(&buf[offset..offset + 8]);
    i64::from_le_bytes(bytes)
}

#[inline]
fn read_f64(buf: &[u8], offset: usize) -> f64 {
    let mut bytes = [0u8; 8];
    bytes.copy_from_slice(&buf[offset..offset + 8]);
    f64::from_le_bytes(bytes)
}

#[cfg(test)]
mod tests {
    use super::*;

    fn ltp(exchange: u8, token: &str, ltp_raw: i64) -> Vec<u8> {
        let mut v = vec![1u8, exchange];
        let mut field = [0u8; TOKEN_FIELD_BYTES];
        field[..token.len()].copy_from_slice(token.as_bytes());
        v.extend_from_slice(&field);
        v.extend_from_slice(&42i64.to_le_bytes());
        v.extend_from_slice(&1_767_000_000_123i64.to_le_bytes());
        v.extend_from_slice(&ltp_raw.to_le_bytes());
        assert_eq!(v.len(), LTP_PACKET_BYTES);
        v
    }

    #[test]
    fn currency_rounding_produces_nearest_paise() {
        assert_eq!(price_to_paise(845_025_000, ExchangeType::CdeFo), 8450); // 84.5025 -> 84.50
        assert_eq!(price_to_paise(845_075_000, ExchangeType::CdeFo), 8451); // 84.5075 -> 84.51
        assert_eq!(price_to_paise(845_050_000, ExchangeType::CdeFo), 8451); // tie away from zero
        assert_eq!(price_to_paise(-845_050_000, ExchangeType::CdeFo), -8451);
        assert_eq!(price_to_paise(152_035, ExchangeType::NseCm), 152_035);
    }

    #[test]
    fn composite_token_separates_exchange_types() {
        assert_eq!(composite_instrument_token(1, 2885), (1i64 << 32) | 2885);
        assert_ne!(composite_instrument_token(1, 2885), composite_instrument_token(3, 2885));
        assert_eq!(composite_instrument_token(13, u32::MAX), (13i64 << 32) | 0xFFFF_FFFF);
    }

    #[test]
    fn ltp_decodes_and_converts_millis() {
        let out = decode(&ltp(1, "2885", 152_035), 7, 9);
        assert_eq!(out.len(), 1);
        assert_eq!(out[0].tick_type, RawTickType::Ltp);
        assert_eq!(out[0].instrument_token, composite_instrument_token(1, 2885));
        assert_eq!(out[0].last_price_paise, 152_035);
        assert_eq!(out[0].exchange_timestamp_epoch_secs, Some(1_767_000_000));
        assert_eq!(out[0].ingress_nanos, 7);
        assert_eq!(out[0].receive_timestamp_epoch_micros, 9);
    }

    #[test]
    fn token_parsing_rejects_non_digits_and_overflow() {
        assert_eq!(parse_numeric_token("99926000"), Some(99_926_000));
        assert_eq!(parse_numeric_token("CASTOR19MAR2027"), None);
        assert_eq!(parse_numeric_token(""), None);
        assert_eq!(parse_numeric_token("4294967296"), None);
    }

    #[test]
    fn empty_and_short_payloads_yield_nothing() {
        assert!(decode(&[], 0, 0).is_empty());
        assert!(decode(&[1], 0, 0).is_empty());
        assert!(decode(&ltp(1, "2885", 1)[..50], 0, 0).is_empty());
    }
}
