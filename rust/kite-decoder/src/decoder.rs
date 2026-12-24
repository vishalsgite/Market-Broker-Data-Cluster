//! Byte-for-byte port of `com.marketdata.ingestion.parser.KiteBinaryPacketDecoder`.
//!
//! Every offset, field width, and fallback rule below is copied verbatim from the
//! Java implementation's documented Kite Connect v3 wire layout. This file does not
//! invent or guess any packet structure; it is a mechanical translation, verified by
//! porting the Java decoder's own unit-test fixtures as Rust golden tests (see
//! `tests/parity.rs`).

use crate::model::{RawDepthLevel, RawMarketDepth, RawQuotePacket, RawTickType};

const LTP_PACKET_BYTES: usize = 8;
const INDEX_FULL_BYTES: usize = 32;

/// Decodes one WebSocket binary frame (already stripped of any outer transport
/// framing) into zero or more `RawQuotePacket`s, exactly as
/// `KiteBinaryPacketDecoder.decode(RawPacketEnvelope)` does.
///
/// `ingress_nanos` is carried through unchanged into every decoded packet, mirroring
/// `envelope.ingressNanos()` in the Java version. `receive_timestamp_epoch_micros` is
/// the wall-clock epoch time (microseconds) the caller captured when the raw frame
/// was first received, before decoding began (Phase 2 mandate Section 5: "Receive
/// timestamp") - also carried through unchanged into every packet decoded from it.
pub fn decode(payload: &[u8], ingress_nanos: i64, receive_timestamp_epoch_micros: i64) -> Vec<RawQuotePacket> {
    if payload.is_empty() {
        return Vec::new();
    }
    if payload.len() < 2 {
        // Mirrors the Java heartbeat/corrupt-frame special case: a lone 1-byte
        // payload is a heartbeat and is silently ignored (not an error).
        return Vec::new();
    }

    let packet_count = read_u16(payload, 0) as usize;
    if packet_count == 0 {
        return Vec::new();
    }

    let mut decoded = Vec::with_capacity(packet_count);
    let mut pos: usize = 2;

    for _ in 0..packet_count {
        if payload.len() - pos < 2 {
            break; // Truncated frame: packet-length header missing.
        }
        let packet_length = read_u16(payload, pos) as usize;
        pos += 2;

        if packet_length < LTP_PACKET_BYTES || payload.len() - pos < packet_length {
            break; // Buffer underflow or an invalid declared length.
        }

        let slice = &payload[pos..pos + packet_length];
        if let Some(packet) = parse_single_packet(slice, ingress_nanos, receive_timestamp_epoch_micros) {
            decoded.push(packet);
        }
        pos += packet_length;
    }

    decoded
}

fn parse_single_packet(buf: &[u8], ingress_nanos: i64, receive_timestamp_epoch_micros: i64) -> Option<RawQuotePacket> {
    let instrument_token = read_u32(buf, 0) as i64;
    let rest = &buf[4..];
    let tick_type = RawTickType::from_length(buf.len());

    match tick_type {
        RawTickType::Ltp => Some(parse_ltp(rest, instrument_token, ingress_nanos, receive_timestamp_epoch_micros)),
        RawTickType::IndexQuote => Some(parse_index_quote(rest, instrument_token, buf.len(), ingress_nanos, receive_timestamp_epoch_micros)),
        RawTickType::Quote => Some(parse_quote(rest, instrument_token, ingress_nanos, receive_timestamp_epoch_micros)),
        RawTickType::Full68 | RawTickType::FullOi => {
            Some(parse_full(rest, instrument_token, buf.len(), ingress_nanos, receive_timestamp_epoch_micros))
        }
        RawTickType::Unknown => {
            if buf.len() == INDEX_FULL_BYTES {
                Some(parse_index_quote(rest, instrument_token, buf.len(), ingress_nanos, receive_timestamp_epoch_micros))
            } else {
                None
            }
        }
    }
}

fn parse_ltp(rest: &[u8], token: i64, ingress_nanos: i64, receive_timestamp_epoch_micros: i64) -> RawQuotePacket {
    let ltp_paise = read_u32(rest, 0) as i64;
    RawQuotePacket {
        instrument_token: token,
        tick_type: RawTickType::Ltp,
        last_price_paise: ltp_paise,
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
        ingress_nanos,
        receive_timestamp_epoch_micros,
    }
}

fn parse_index_quote(rest: &[u8], token: i64, length: usize, ingress_nanos: i64, receive_timestamp_epoch_micros: i64) -> RawQuotePacket {
    let ltp_paise = read_u32(rest, 0) as i64;
    let high_paise = read_u32(rest, 4) as i64;
    let low_paise = read_u32(rest, 8) as i64;
    let open_paise = read_u32(rest, 12) as i64;
    let close_paise = read_u32(rest, 16) as i64;

    let exchange_timestamp_epoch_secs = if length >= INDEX_FULL_BYTES {
        let exchange_secs = read_u32(rest, 24) as i64;
        if exchange_secs > 0 {
            Some(exchange_secs)
        } else {
            None
        }
    } else {
        None
    };

    RawQuotePacket {
        instrument_token: token,
        tick_type: RawTickType::IndexQuote,
        last_price_paise: ltp_paise,
        last_traded_quantity: 0,
        average_traded_price_paise: 0,
        volume_traded: 0,
        total_buy_quantity: 0,
        total_sell_quantity: 0,
        open_price_paise: open_paise,
        high_price_paise: high_paise,
        low_price_paise: low_paise,
        close_price_paise: close_paise,
        open_interest: 0,
        open_interest_day_high: 0,
        open_interest_day_low: 0,
        index_change_raw: Some(read_i32(rest, 20)),
        last_traded_timestamp_epoch_secs: None,
        extension_raw: None,
        exchange_timestamp_epoch_secs,
        depth: None,
        ingress_nanos,
        receive_timestamp_epoch_micros,
    }
}

fn parse_quote(rest: &[u8], token: i64, ingress_nanos: i64, receive_timestamp_epoch_micros: i64) -> RawQuotePacket {
    let ltp_paise = read_u32(rest, 0) as i64;
    let last_qty = read_i32(rest, 4);
    let avg_price_paise = read_u32(rest, 8) as i64;
    let volume = read_u32(rest, 12) as i64;
    let total_buy_qty = read_i32(rest, 16);
    let total_sell_qty = read_i32(rest, 20);
    let open_paise = read_u32(rest, 24) as i64;
    let high_paise = read_u32(rest, 28) as i64;
    let low_paise = read_u32(rest, 32) as i64;
    let close_paise = read_u32(rest, 36) as i64;

    RawQuotePacket {
        instrument_token: token,
        tick_type: RawTickType::Quote,
        last_price_paise: ltp_paise,
        last_traded_quantity: last_qty,
        average_traded_price_paise: avg_price_paise,
        volume_traded: volume,
        total_buy_quantity: total_buy_qty,
        total_sell_quantity: total_sell_qty,
        open_price_paise: open_paise,
        high_price_paise: high_paise,
        low_price_paise: low_paise,
        close_price_paise: close_paise,
        open_interest: 0,
        open_interest_day_high: 0,
        open_interest_day_low: 0,
        index_change_raw: None,
        last_traded_timestamp_epoch_secs: None,
        extension_raw: None,
        exchange_timestamp_epoch_secs: None,
        depth: None,
        ingress_nanos,
        receive_timestamp_epoch_micros,
    }
}

/// Authoritative Kite Connect v3 binary wire layout for the tradable FULL packet
/// (184 / 188 bytes), copied from `KiteBinaryPacketDecoder.parseFullPacket`:
///
/// ```text
/// Bytes 0..3    : instrumentToken (already read by the caller)
/// Bytes 4..7    : lastPrice (paise)
/// Bytes 8..11   : lastTradedQuantity
/// Bytes 12..15  : averageTradedPrice (paise)
/// Bytes 16..19  : volumeTraded
/// Bytes 20..23  : totalBuyQuantity
/// Bytes 24..27  : totalSellQuantity
/// Bytes 28..31  : openPrice (paise)
/// Bytes 32..35  : highPrice (paise)
/// Bytes 36..39  : lowPrice (paise)
/// Bytes 40..43  : closePrice (paise)
/// Bytes 44..47  : lastTradedTimestamp (epoch seconds)
/// Bytes 48..51  : openInterest
/// Bytes 52..55  : openInterestDayHigh
/// Bytes 56..59  : openInterestDayLow
/// Bytes 60..63  : exchangeTimestamp (epoch seconds)
/// Bytes 64..183 : 10 market-depth entries (5 bids, 5 asks) * 12 bytes each
/// (Optional bytes 184..187: 4 trailing extension bytes on the 188-byte frame)
/// ```
fn parse_full(rest: &[u8], token: i64, packet_length: usize, ingress_nanos: i64, receive_timestamp_epoch_micros: i64) -> RawQuotePacket {
    let ltp_paise = read_u32(rest, 0) as i64;
    let last_qty = read_i32(rest, 4);
    let avg_price_paise = read_u32(rest, 8) as i64;
    let volume = read_u32(rest, 12) as i64;
    let total_buy_qty = read_i32(rest, 16);
    let total_sell_qty = read_i32(rest, 20);
    let open_paise = read_u32(rest, 24) as i64;
    let high_paise = read_u32(rest, 28) as i64;
    let low_paise = read_u32(rest, 32) as i64;
    let close_paise = read_u32(rest, 36) as i64;

    let last_traded_secs = read_u32(rest, 40) as i64;

    let oi = read_u32(rest, 44) as i64;
    let oi_high = read_u32(rest, 48) as i64;
    let oi_low = read_u32(rest, 52) as i64;

    let exchange_secs = read_u32(rest, 56) as i64;
    let exchange_timestamp_epoch_secs = (exchange_secs > 0).then_some(exchange_secs);

    let depth = Some(parse_market_depth(&rest[60..180]));


    // Java always normalizes both the 184-byte and 188-byte FULL variants to
    // RawTickType::FullOi "so downstream normalizer preserves OI" -- replicated
    // verbatim here, not reinterpreted.
    RawQuotePacket {
        instrument_token: token,
        tick_type: RawTickType::FullOi,
        last_price_paise: ltp_paise,
        last_traded_quantity: last_qty,
        average_traded_price_paise: avg_price_paise,
        volume_traded: volume,
        total_buy_quantity: total_buy_qty,
        total_sell_quantity: total_sell_qty,
        open_price_paise: open_paise,
        high_price_paise: high_paise,
        low_price_paise: low_paise,
        close_price_paise: close_paise,
        open_interest: oi,
        open_interest_day_high: oi_high,
        open_interest_day_low: oi_low,
        index_change_raw: None,
        last_traded_timestamp_epoch_secs: (last_traded_secs > 0).then_some(last_traded_secs),
        extension_raw: (packet_length == 188).then(|| read_i32(rest, 180)),
        exchange_timestamp_epoch_secs,
        depth,
        ingress_nanos,
        receive_timestamp_epoch_micros,
    }
}

fn parse_market_depth(buf: &[u8]) -> RawMarketDepth {
    debug_assert_eq!(buf.len(), 120, "market depth block must be exactly 120 bytes");

    let mut buy_levels = [RawDepthLevel::default(); 5];
    let mut sell_levels = [RawDepthLevel::default(); 5];

    for i in 0..5 {
        let base = i * 12;
        buy_levels[i] = RawDepthLevel {
            quantity: read_i32(buf, base),
            price_in_paise: read_u32(buf, base + 4) as i64,
            orders: read_u16(buf, base + 8) as i32,
            // bytes [base+10..base+12] are 2-byte alignment padding, consumed
            // implicitly (not read), matching the Java decoder.
        };
    }
    for i in 0..5 {
        let base = 60 + i * 12;
        sell_levels[i] = RawDepthLevel {
            quantity: read_i32(buf, base),
            price_in_paise: read_u32(buf, base + 4) as i64,
            orders: read_u16(buf, base + 8) as i32,
        };
    }

    RawMarketDepth { buy_levels, sell_levels }
}

#[inline]
fn read_u16(buf: &[u8], offset: usize) -> u16 {
    u16::from_be_bytes([buf[offset], buf[offset + 1]])
}

#[inline]
fn read_u32(buf: &[u8], offset: usize) -> u32 {
    u32::from_be_bytes([buf[offset], buf[offset + 1], buf[offset + 2], buf[offset + 3]])
}

#[inline]
fn read_i32(buf: &[u8], offset: usize) -> i32 {
    read_u32(buf, offset) as i32
}
