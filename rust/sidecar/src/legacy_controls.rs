//! Executable characterization only. These v2 projections are unsafe for typed admission.
use super::*;
use data_plane::validation::{validate, ContinuityValidator};

fn message(code: u8, len: usize) -> Vec<u8> {
    let mut v = vec![0; len];
    v[0] = code;
    v[1..3].copy_from_slice(&(len as u16).to_le_bytes());
    v[3] = 2;
    v[4] = 1;
    v
}
fn word(v: &mut [u8], i: usize, value: u32) {
    v[i..i + 4].copy_from_slice(&value.to_le_bytes());
}
fn project(v: &[u8]) -> kite_decoder::RawQuotePacket {
    decode_for_provider("dhan", v, 1, 2).remove(0)
}
#[test]
fn legacy_state_and_domain() {
    for (kind, size) in [(5, 12), (6, 16), (7, 8), (50, 10)] {
        let v = message(kind, size);
        let n = dhan_decoder::decode_messages(&v, 1, 2).len();
        let forwarded = decode_for_provider("dhan", &v, 1, 2).len();
        println!("BASE code={kind} rich={n} projected={forwarded}");
        assert_eq!((n, forwarded), (1, 0));
    }
    let mut v = message(4, 50);
    word(&mut v, 8, f32::NAN.to_bits());
    word(&mut v, 26, u32::MAX);
    let p = project(&v);
    println!(
        "BASE nan={} sell={} missing_clock={:?}",
        p.last_price_paise, p.total_sell_quantity, p.exchange_timestamp_epoch_secs
    );
    assert_eq!((p.last_price_paise, p.total_sell_quantity), (0, i32::MAX));
}
#[test]
fn legacy_clock_and_continuity() {
    let mut v = message(4, 50);
    word(&mut v, 8, 100f32.to_bits());
    word(&mut v, 14, 1);
    let p = project(&v);
    let mapper = InMemoryInstrumentMapper::new();
    mapper.upsert("dhan", p.instrument_token, "mapped");
    let mut e = data_plane::canonical::normalize(&p, "dhan", &mapper);
    println!(
        "BASE ltt_to_exchange={:?} quality={:?}",
        e.exchange_timestamp_epoch_secs,
        validate(&e)
    );
    assert!(validate(&e).is_err());
    e.exchange_timestamp_epoch_secs = None;
    let mut dedup = data_plane::dedup::Deduplicator::new(8);
    assert!(!dedup.is_duplicate(1, &e));
    e.open_price_paise = 10000;
    assert!(dedup.is_duplicate(1, &e));
    e.high_price_paise = 10300;
    e.low_price_paise = 9500;
    println!(
        "BASE open_mutation=duplicate missing_close={:?}",
        validate(&e)
    );
    assert!(validate(&e).is_err());
    let mut full = message(8, 162);
    word(&mut full, 34, 100001);
    word(&mut full, 22, 150);
    let mut quote = message(4, 50);
    word(&mut quote, 22, 150);
    let mut validator = ContinuityValidator::new();
    let mut check = |x: &[u8]| {
        validator.validate(&data_plane::canonical::normalize(
            &project(x),
            "dhan",
            &mapper,
        ))
    };
    assert!(check(&full).is_ok());
    println!(
        "BASE partial={:?} ticker={:?}",
        check(&quote),
        check(&message(2, 16))
    );
}
#[test]
fn legacy_kite() {
    let mut v = vec![0; 36];
    v[1] = 1;
    v[3] = 32;
    v[7] = 1;
    v[11] = 10;
    v[31] = 11;
    let first = decode_for_provider("kite", &v, 0, 1);
    v[31] = 12;
    assert_eq!(first, decode_for_provider("kite", &v, 0, 1));
    v[1] = 2;
    let partial = decode_for_provider("kite", &v, 0, 1).len();
    let mut b = vec![0; 188];
    b[1] = 1;
    b[3] = 184;
    b[7] = 1;
    b[51] = 3;
    let clock = decode_for_provider("kite", &b, 0, 1)[0].exchange_timestamp_epoch_secs;
    println!("BASE index_change_equal=true truncated_count={partial} ltt_as_exchange={clock:?}");
    assert_eq!(clock, Some(3));
}
#[test]
fn legacy_spool_corruption() {
    let dir = std::env::temp_dir().join(format!(
        "legacy-{}-{}",
        std::process::id(),
        wall_clock_epoch_micros()
    ));
    std::fs::create_dir(&dir).unwrap();
    let file = dir.join("one.spool");
    std::fs::write(
        &file,
        b"{bad\n{\"topic\":\"t\",\"key\":\"k\",\"payload\":{\"x\":1}}\n",
    )
    .unwrap();
    let stats = data_plane::spool::DiskSpool::new(dir.clone())
        .replay(|_| true)
        .unwrap();
    println!(
        "BASE corrupt_replayed={} remaining={}",
        stats.records_replayed, stats.records_remaining
    );
    assert!(file.exists());
    std::fs::remove_file(file).unwrap();
    std::fs::remove_dir(dir).unwrap();
}
