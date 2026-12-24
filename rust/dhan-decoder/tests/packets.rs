//! Byte-exact integration tests for the documented DhanHQ v2 Live Market Feed packets
//! (<https://dhanhq.co/docs/v2/live-market-feed/>). Every fixture is built field by
//! field in Little Endian at the documented 0-based offsets.

use dhan_decoder::{
    composite_instrument_token, decode, decode_messages, DhanMessage, RawTickType, FULL_PACKET_BYTES,
    OI_PACKET_BYTES, PREV_CLOSE_PACKET_BYTES, QUOTE_PACKET_BYTES, TICKER_PACKET_BYTES,
};

fn header(code: u8, segment: u8, security_id: u32, total_len: usize) -> Vec<u8> {
    let mut v = Vec::with_capacity(total_len);
    v.push(code);
    v.extend_from_slice(&(total_len as u16).to_le_bytes());
    v.push(segment);
    v.extend_from_slice(&security_id.to_le_bytes());
    v
}

fn f(v: &mut Vec<u8>, x: f32) {
    v.extend_from_slice(&x.to_le_bytes());
}
fn i(v: &mut Vec<u8>, x: u32) {
    v.extend_from_slice(&x.to_le_bytes());
}
fn s(v: &mut Vec<u8>, x: u16) {
    v.extend_from_slice(&x.to_le_bytes());
}

fn ticker(segment: u8, security_id: u32, ltp: f32, ltt: u32) -> Vec<u8> {
    let mut v = header(2, segment, security_id, TICKER_PACKET_BYTES);
    f(&mut v, ltp);
    i(&mut v, ltt);
    assert_eq!(v.len(), TICKER_PACKET_BYTES);
    v
}

fn quote() -> Vec<u8> {
    let mut v = header(4, 2, 35001, QUOTE_PACKET_BYTES);
    f(&mut v, 245.65); // 8..12 LTP
    s(&mut v, 75); // 12..14 LTQ
    i(&mut v, 1_767_000_100); // 14..18 LTT
    f(&mut v, 244.10); // 18..22 ATP
    i(&mut v, 1_234_500); // 22..26 volume
    i(&mut v, 40_000); // 26..30 total sell qty
    i(&mut v, 55_000); // 30..34 total buy qty
    f(&mut v, 240.00); // 34..38 open
    f(&mut v, 0.0); // 38..42 close (only post market close)
    f(&mut v, 250.50); // 42..46 high
    f(&mut v, 238.05); // 46..50 low
    assert_eq!(v.len(), QUOTE_PACKET_BYTES);
    v
}

fn full() -> Vec<u8> {
    let mut v = header(8, 2, 52175, FULL_PACKET_BYTES);
    f(&mut v, 24_510.35); // 8..12 LTP
    s(&mut v, 25); // 12..14 LTQ
    i(&mut v, 1_767_000_200); // 14..18 LTT
    f(&mut v, 24_480.20); // 18..22 ATP
    i(&mut v, 9_876_543); // 22..26 volume
    i(&mut v, 111_000); // 26..30 total sell qty
    i(&mut v, 222_000); // 30..34 total buy qty
    i(&mut v, 5_500_000); // 34..38 OI
    i(&mut v, 5_600_000); // 38..42 OI day high
    i(&mut v, 5_400_000); // 42..46 OI day low
    f(&mut v, 24_400.00); // 46..50 open
    f(&mut v, 24_390.15); // 50..54 close
    f(&mut v, 24_550.80); // 54..58 high
    f(&mut v, 24_350.25); // 58..62 low
    assert_eq!(v.len(), 62);
    for level in 0..5u32 {
        i(&mut v, 100 + level); // bid qty
        i(&mut v, 200 + level); // ask qty
        s(&mut v, (3 + level) as u16); // bid orders
        s(&mut v, (7 + level) as u16); // ask orders
        f(&mut v, 24_510.00 - level as f32 * 0.05); // bid price
        f(&mut v, 24_510.40 + level as f32 * 0.05); // ask price
    }
    assert_eq!(v.len(), FULL_PACKET_BYTES);
    v
}

#[test]
fn ticker_packet() {
    let out = decode(&ticker(1, 1333, 1520.35, 1_767_000_000), 11, 22);
    assert_eq!(out.len(), 1);
    let p = &out[0];
    assert_eq!(p.tick_type, RawTickType::Ltp);
    assert_eq!(p.instrument_token, composite_instrument_token(1, 1333));
    assert_eq!(p.last_price_paise, 152_035);
    assert_eq!(p.exchange_timestamp_epoch_secs, None);
    assert_eq!(p.last_traded_timestamp_epoch_secs, Some(1_767_000_000));
    assert!(p.depth.is_none());
}

#[test]
fn quote_packet() {
    let out = decode(&quote(), 1, 2);
    assert_eq!(out.len(), 1);
    let p = &out[0];
    assert_eq!(p.tick_type, RawTickType::Quote);
    assert_eq!(p.instrument_token, composite_instrument_token(2, 35001));
    assert_eq!(p.last_price_paise, 24_565);
    assert_eq!(p.last_traded_quantity, 75);
    assert_eq!(p.exchange_timestamp_epoch_secs, None);
    assert_eq!(p.last_traded_timestamp_epoch_secs, Some(1_767_000_100));
    assert_eq!(p.average_traded_price_paise, 24_410);
    assert_eq!(p.volume_traded, 1_234_500);
    assert_eq!(p.total_sell_quantity, 40_000);
    assert_eq!(p.total_buy_quantity, 55_000);
    assert_eq!(p.open_price_paise, 24_000);
    assert_eq!(p.close_price_paise, 0);
    assert_eq!(p.high_price_paise, 25_050);
    assert_eq!(p.low_price_paise, 23_805);
    assert_eq!(p.open_interest, 0);
    assert!(p.depth.is_none());
}

#[test]
fn full_packet_with_depth() {
    let out = decode(&full(), 1, 2);
    assert_eq!(out.len(), 1);
    let p = &out[0];
    assert_eq!(p.tick_type, RawTickType::FullOi);
    assert_eq!(p.instrument_token, composite_instrument_token(2, 52175));
    assert_eq!(p.last_price_paise, 2_451_035);
    assert_eq!(p.last_traded_quantity, 25);
    assert_eq!(p.exchange_timestamp_epoch_secs, None);
    assert_eq!(p.last_traded_timestamp_epoch_secs, Some(1_767_000_200));
    assert_eq!(p.average_traded_price_paise, 2_448_020);
    assert_eq!(p.volume_traded, 9_876_543);
    assert_eq!(p.total_sell_quantity, 111_000);
    assert_eq!(p.total_buy_quantity, 222_000);
    assert_eq!(p.open_interest, 5_500_000);
    assert_eq!(p.open_interest_day_high, 5_600_000);
    assert_eq!(p.open_interest_day_low, 5_400_000);
    assert_eq!(p.open_price_paise, 2_440_000);
    assert_eq!(p.close_price_paise, 2_439_015);
    assert_eq!(p.high_price_paise, 2_455_080);
    assert_eq!(p.low_price_paise, 2_435_025);
    let depth = p.depth.expect("full packet carries depth");
    for level in 0..5usize {
        assert_eq!(depth.buy_levels[level].quantity, 100 + level as i32);
        assert_eq!(depth.sell_levels[level].quantity, 200 + level as i32);
        assert_eq!(depth.buy_levels[level].orders, 3 + level as i32);
        assert_eq!(depth.sell_levels[level].orders, 7 + level as i32);
        assert_eq!(depth.buy_levels[level].price_in_paise, 2_451_000 - 5 * level as i64);
        assert_eq!(depth.sell_levels[level].price_in_paise, 2_451_040 + 5 * level as i64);
    }
}

#[test]
fn prev_close_packet_is_not_a_tick() {
    let mut v = header(6, 1, 1333, PREV_CLOSE_PACKET_BYTES);
    f(&mut v, 1510.75);
    i(&mut v, 0);
    assert!(decode(&v, 0, 0).is_empty());
    assert_eq!(
        decode_messages(&v, 0, 0),
        vec![DhanMessage::PrevClose {
            instrument_token: composite_instrument_token(1, 1333),
            exchange_segment: 1,
            security_id: 1333,
            prev_close_paise: 151_075,
            prev_open_interest: 0,
        }]
    );
}

#[test]
fn oi_packet_is_not_a_tick() {
    let mut v = header(5, 2, 35001, OI_PACKET_BYTES);
    i(&mut v, 7_250_000);
    assert!(decode(&v, 0, 0).is_empty());
    assert_eq!(
        decode_messages(&v, 0, 0),
        vec![DhanMessage::OpenInterest {
            instrument_token: composite_instrument_token(2, 35001),
            exchange_segment: 2,
            security_id: 35001,
            open_interest: 7_250_000,
        }]
    );
}

#[test]
fn market_status_yields_zero_ticks() {
    let v = header(7, 0, 0, 8);
    assert!(decode(&v, 0, 0).is_empty());
    assert_eq!(decode_messages(&v, 0, 0), vec![DhanMessage::MarketStatus { exchange_segment: 0, security_id: 0 }]);
}

#[test]
fn feed_disconnect_yields_zero_ticks_and_reason() {
    let mut v = header(50, 0, 0, 10);
    s(&mut v, 807);
    assert!(decode(&v, 0, 0).is_empty());
    assert_eq!(decode_messages(&v, 0, 0), vec![DhanMessage::FeedDisconnect { reason_code: 807 }]);
}

#[test]
fn index_and_unknown_codes_are_unsupported_not_errors() {
    let mut v = header(1, 0, 13, 16);
    v.extend_from_slice(&[0u8; 8]);
    assert!(decode(&v, 0, 0).is_empty());
    assert_eq!(
        decode_messages(&v, 0, 0),
        vec![DhanMessage::Unsupported { response_code: 1, exchange_segment: 0, security_id: 13 }]
    );
    let unknown = header(99, 1, 5, 8);
    assert!(decode(&unknown, 0, 0).is_empty());
}

#[test]
fn truncated_messages_never_panic() {
    let q = quote();
    for len in 0..q.len() {
        assert!(decode(&q[..len], 0, 0).is_empty(), "len {len}");
    }
    let fp = full();
    for len in 0..fp.len() {
        assert!(decode(&fp[..len], 0, 0).is_empty(), "len {len}");
    }
    let mut disconnect = header(50, 0, 0, 10);
    disconnect.push(0x27); // only one of the two reason bytes
    assert!(decode_messages(&disconnect, 0, 0).is_empty());
}

#[test]
fn coalesced_messages_decode_in_order_and_stop_at_truncation() {
    let mut frame = ticker(1, 1333, 100.05, 1);
    frame.extend_from_slice(&quote());
    frame.extend_from_slice(&ticker(4, 500325, 2900.40, 2));
    frame.extend_from_slice(&quote()[..20]); // truncated trailing message
    let out = decode(&frame, 0, 0);
    assert_eq!(out.len(), 3);
    assert_eq!(out[0].last_price_paise, 10_005);
    assert_eq!(out[1].tick_type, RawTickType::Quote);
    assert_eq!(out[2].instrument_token, composite_instrument_token(4, 500325));
    assert_eq!(out[2].last_price_paise, 290_040);
}

#[test]
fn garbage_input_never_panics() {
    let mut seed: u32 = 0x1234_5678;
    for _ in 0..2_000 {
        seed = seed.wrapping_mul(1_664_525).wrapping_add(1_013_904_223);
        let len = (seed % 400) as usize;
        let bytes: Vec<u8> = (0..len)
            .map(|k| {
                seed = seed.wrapping_mul(1_664_525).wrapping_add(1_013_904_223u32.wrapping_add(k as u32));
                (seed >> 24) as u8
            })
            .collect();
        let _ = decode(&bytes, 0, 0);
        let _ = decode_messages(&bytes, 0, 0);
    }
}
