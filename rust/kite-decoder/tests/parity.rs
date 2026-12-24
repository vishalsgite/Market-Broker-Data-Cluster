//! Parity tests: every fixture and expected value here is ported directly from
//! `KiteBinaryPacketDecoderTest.java` (the existing, already-passing Java test suite).
//! Each Rust test constructs the identical byte layout the Java test constructs and
//! asserts the identical decoded field values, proving the Rust decoder agrees with
//! the Java decoder on the same inputs.

use kite_decoder::{decode, RawTickType};

fn frame(packets: &[&[u8]]) -> Vec<u8> {
    let mut total = 2usize;
    for p in packets {
        total += 2 + p.len();
    }
    let mut out = Vec::with_capacity(total);
    out.extend_from_slice(&(packets.len() as u16).to_be_bytes());
    for p in packets {
        out.extend_from_slice(&(p.len() as u16).to_be_bytes());
        out.extend_from_slice(p);
    }
    out
}

fn single_packet(packet: &[u8]) -> Vec<u8> {
    frame(&[packet])
}

fn ltp_packet(price_paise: i32, token: i32) -> Vec<u8> {
    let mut v = Vec::with_capacity(8);
    v.extend_from_slice(&token.to_be_bytes());
    v.extend_from_slice(&price_paise.to_be_bytes());
    v
}

fn put_i32(v: &mut Vec<u8>, x: i32) {
    v.extend_from_slice(&x.to_be_bytes());
}
fn put_u16(v: &mut Vec<u8>, x: u16) {
    v.extend_from_slice(&x.to_be_bytes());
}

fn full_packet(exchange_seconds: i64) -> Vec<u8> {
    let mut v = Vec::with_capacity(184);
    put_i32(&mut v, 789); // instrument token
    put_i32(&mut v, 12345); // ltp
    put_i32(&mut v, 12); // lastQty
    put_i32(&mut v, 12000); // avgPrice
    put_i32(&mut v, 750); // volume
    put_i32(&mut v, 400); // totalBuyQty
    put_i32(&mut v, 350); // totalSellQty
    put_i32(&mut v, 11000); // open
    put_i32(&mut v, 13000); // high
    put_i32(&mut v, 10000); // low
    put_i32(&mut v, 10500); // close
    put_i32(&mut v, 1_766_999_900); // lastTradedTimestamp
    put_i32(&mut v, 900); // oi
    put_i32(&mut v, 1000); // oiHigh
    put_i32(&mut v, 800); // oiLow
    put_i32(&mut v, exchange_seconds as i32); // exchangeTimestamp
    for i in 0..10i32 {
        let qty = if i < 5 { 12 + i } else { 20 + i };
        put_i32(&mut v, qty);
        put_i32(&mut v, 12300 + i);
        put_u16(&mut v, (2 + i) as u16);
        put_u16(&mut v, 0);
    }
    assert_eq!(v.len(), 184);
    v
}

#[test]
fn decodes_ltp_packet() {
    let decoded = decode(&single_packet(&ltp_packet(12345, 98765)), 0, 0);
    let packet = &decoded[0];

    assert_eq!(packet.instrument_token, 98765);
    assert_eq!(packet.tick_type, RawTickType::Ltp);
    assert_eq!(packet.last_price_paise, 12345);
    assert_eq!(packet.exchange_timestamp_epoch_secs, None);
}

#[test]
fn decodes_quote_packet() {
    let mut p = Vec::with_capacity(44);
    put_i32(&mut p, 123); // token
    put_i32(&mut p, 45678); // ltp
    put_i32(&mut p, 10); // lastQty
    put_i32(&mut p, 45000); // avgPrice
    put_i32(&mut p, 800); // volume
    put_i32(&mut p, 300); // totalBuyQty
    put_i32(&mut p, 250); // totalSellQty
    put_i32(&mut p, 40000); // open
    put_i32(&mut p, 50000); // high
    put_i32(&mut p, 39000); // low
    put_i32(&mut p, 41000); // close
    assert_eq!(p.len(), 44);

    let decoded = decode(&single_packet(&p), 0, 0);
    let packet = &decoded[0];

    assert_eq!(packet.tick_type, RawTickType::Quote);
    assert_eq!(packet.last_price_paise, 45678);
    assert_eq!(packet.last_traded_quantity, 10);
    assert_eq!(packet.volume_traded, 800);
    assert_eq!(packet.high_price_paise, 50000);
}

#[test]
fn decodes_full_packet_and_depth() {
    let exchange_seconds: i64 = 1_767_000_000;
    let decoded = decode(&single_packet(&full_packet(exchange_seconds)), 0, 0);
    let packet = &decoded[0];

    assert_eq!(packet.tick_type, RawTickType::FullOi);
    assert_eq!(packet.last_price_paise, 12345);
    assert_eq!(packet.volume_traded, 750);
    assert_eq!(packet.open_interest, 900);
    assert_eq!(packet.exchange_timestamp_epoch_secs, Some(exchange_seconds));

    let depth = packet.depth.expect("depth must be present on a FULL packet");
    assert_eq!(depth.buy_levels.len(), 5);
    assert_eq!(depth.buy_levels[0].quantity, 12);
    assert_eq!(depth.buy_levels[0].price_in_paise, 12300);
    assert_eq!(depth.buy_levels[0].orders, 2);
}

#[test]
fn decodes_index_quote_with_exchange_timestamp() {
    let exchange_seconds: i64 = 1_767_000_100;
    let mut p = Vec::with_capacity(32);
    put_i32(&mut p, 456); // token
    put_i32(&mut p, 10000); // ltp
    put_i32(&mut p, 11000); // high
    put_i32(&mut p, 9000); // low
    put_i32(&mut p, 9500); // open
    put_i32(&mut p, 9700); // close
    put_i32(&mut p, 200); // change
    put_i32(&mut p, exchange_seconds as i32); // exchangeTimestamp
    assert_eq!(p.len(), 32);

    let decoded = decode(&single_packet(&p), 0, 0);
    let packet = &decoded[0];

    assert_eq!(packet.tick_type, RawTickType::IndexQuote);
    assert_eq!(packet.high_price_paise, 11000);
    assert_eq!(packet.exchange_timestamp_epoch_secs, Some(exchange_seconds));
}

#[test]
fn decodes_multiple_packets_from_one_frame() {
    let decoded = decode(&frame(&[&ltp_packet(100, 1), &ltp_packet(200, 2)]), 0, 0);

    assert_eq!(decoded.len(), 2);
    assert_eq!(decoded[0].instrument_token, 1);
    assert_eq!(decoded[1].instrument_token, 2);
}

#[test]
fn ignores_one_byte_heartbeat_payload() {
    let decoded = decode(&[0u8], 0, 0);
    assert!(decoded.is_empty());
}

#[test]
fn ignores_malformed_truncated_packet() {
    let truncated: [u8; 6] = [0, 1, 0, 8, 0, 0];
    let decoded = decode(&truncated, 0, 0);
    assert!(decoded.is_empty());
}

// --- Additional robustness tests beyond the original Java suite (defensive parity
// cases explicitly requested: invalid/truncated/unknown-token/incorrect-timestamp) ---

#[test]
fn empty_payload_decodes_to_nothing() {
    let decoded = decode(&[], 0, 0);
    assert!(decoded.is_empty());
}

#[test]
fn zero_declared_packet_count_decodes_to_nothing() {
    let decoded = decode(&[0u8, 0u8], 0, 0);
    assert!(decoded.is_empty());
}

#[test]
fn unknown_packet_length_is_skipped_not_fabricated() {
    // A 12-byte sub-packet does not match any known Kite tick-type length; the
    // decoder must skip it (advance past it) rather than invent field values.
    let mut unknown = Vec::new();
    put_i32(&mut unknown, 999);
    put_i32(&mut unknown, 1);
    put_i32(&mut unknown, 2);
    assert_eq!(unknown.len(), 12);

    let decoded = decode(&single_packet(&unknown), 0, 0);
    assert!(decoded.is_empty(), "an unrecognized packet length must not be fabricated into a tick");
}

#[test]
fn zero_exchange_and_traded_timestamp_yields_no_timestamp() {
    let mut bytes = full_packet(0);
    let decoded = decode(&single_packet(&bytes), 0, 0);
    assert_eq!(decoded[0].exchange_timestamp_epoch_secs, None);
    assert_eq!(decoded[0].last_traded_timestamp_epoch_secs, Some(1_766_999_900));
    bytes[44..48].fill(0);
    let missing = decode(&single_packet(&bytes), 0, 0);
    assert_eq!(missing[0].last_traded_timestamp_epoch_secs, None);
    assert_eq!(missing[0].exchange_timestamp_epoch_secs, None);
}

#[test]
fn negative_ltp_packet_token_round_trips_as_unsigned() {
    // Instrument tokens are transmitted as unsigned 32-bit integers; a value with the
    // high bit set must decode as the correct large positive i64, not a negative number.
    let decoded = decode(&single_packet(&ltp_packet(1, -1)), 0, 0);
    assert_eq!(decoded[0].instrument_token, 0xFFFF_FFFFu32 as i64);
}
