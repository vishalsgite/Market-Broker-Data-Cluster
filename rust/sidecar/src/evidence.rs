//! IPC v3. All numeric words are integral wire evidence, including binary32 bits.
//! Projection to financial units and temporal state has one owner, the Java journal.
use base64::{engine::general_purpose::STANDARD, Engine};
use data_plane::mapping::{InMemoryInstrumentMapper, InstrumentMapper};
use serde::{Deserialize, Serialize};
use serde_json::{json, Map, Value};
use std::time::Duration;

#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Capture {
    pub provider: String,
    pub generation: String,
    pub frame: i64,
    pub connection: String,
    pub session: String,
    pub master: String,
    pub mapping: u64,
    pub receipt_seconds: i64,
    pub receipt_nanos: u32,
    pub monotonic: i64,
    #[serde(default, skip_serializing_if = "String::is_empty")]
    pub authority: String,
    pub schema: u32,
    pub topic: String,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Input {
    capture: Capture,
    payload: String,
}

fn word(b: &[u8], at: usize, little: bool) -> u32 {
    // The dispatch table checks the entire layout before any field access.
    let bytes = b[at..at + 4].try_into().unwrap();
    if little {
        u32::from_le_bytes(bytes)
    } else {
        u32::from_be_bytes(bytes)
    }
}
fn half(b: &[u8], at: usize, little: bool) -> u16 {
    let bytes = [b[at], b[at + 1]];
    if little {
        u16::from_le_bytes(bytes)
    } else {
        u16::from_be_bytes(bytes)
    }
}

#[derive(Debug, Serialize)]
struct Packet<'a> {
    schema: u32,
    capture: &'a Capture,
    packet: usize,
    delivery: String,
    security: u32,
    segment: Option<u8>,
    canonical: Option<String>,
    kind: &'static str,
    code: Option<u8>,
    length: usize,
    raw: String,
    fields: Map<String, Value>,
    quality: &'static str,
}

fn split(data: &[u8], dhan: bool, limit: usize) -> Result<Vec<&[u8]>, &'static str> {
    if data.is_empty() {
        return Err("EMPTY");
    }
    if !dhan && data.len() == 1 {
        return Ok(vec![]);
    }
    let count = if dhan {
        0
    } else {
        half(data, 0, false) as usize
    };
    if !dhan && (count == 0 || count > limit) {
        return Err("COUNT");
    }
    let mut offset = if dhan { 0 } else { 2 };
    let mut packets = Vec::new();
    while offset < data.len() {
        if packets.len() == limit {
            return Err("CAPACITY");
        }
        let rest = &data[offset..];
        if rest.len() < if dhan { 8 } else { 2 } {
            return Err("TRUNCATED_HEADER");
        }
        let n = half(rest, usize::from(dhan), dhan) as usize;
        if !dhan {
            offset += 2
        }
        if n < 8 || n > data.len() - offset {
            return Err("LENGTH");
        }
        packets.push(&data[offset..offset + n]);
        offset += n;
    }
    if !dhan && packets.len() != count {
        return Err("COUNT");
    }
    Ok(packets)
}

fn packet<'a>(
    c: &'a Capture,
    ordinal: usize,
    b: &[u8],
    mapper: &InMemoryInstrumentMapper,
) -> Packet<'a> {
    let dhan = c.provider == "DHAN";
    let security = word(b, if dhan { 4 } else { 0 }, dhan);
    let token = if dhan {
        dhan_decoder::composite_instrument_token(b[3], security)
    } else {
        i64::from(security)
    };
    let canonical = mapper.resolve(&c.provider.to_ascii_lowercase(), token);
    let mut p = Packet {
        schema: 3,
        capture: c,
        packet: ordinal,
        delivery: format!(
            "v1:{}:{}:{}:{}:0",
            c.provider, c.generation, c.frame, ordinal
        ),
        security,
        segment: dhan.then_some(b[3]),
        canonical,
        kind: "UNSUPPORTED",
        code: dhan.then_some(b[0]),
        length: b.len(),
        raw: STANDARD.encode(b),
        fields: Map::new(),
        quality: "OBSERVED",
    };
    let mut layout: Vec<(&str, usize)> = Vec::new();
    if dhan {
        let (kind, n) = match b[0] {
            2 => ("LAST_PRICE", 16),
            4 => ("QUOTE", 50),
            5 => ("OI_ONLY", 12),
            6 => ("REFERENCE", 16),
            7 => ("STATUS", 8),
            8 => ("FULL", 162),
            50 => ("DISCONNECT", 10),
            _ => {
                p.quality = "UNSUPPORTED";
                return p;
            }
        };
        if b.len() != n {
            p.quality = "INVALID_LENGTH";
            return p;
        }
        p.kind = kind;
        match b[0] {
            2 => layout.extend([("PRICE", 8), ("last_trade", 12)]),
            4 | 8 => {
                layout.extend([
                    ("PRICE", 8),
                    ("last_trade", 14),
                    ("AVERAGE", 18),
                    ("VOLUME", 22),
                    ("SELL_TOTAL", 26),
                    ("BUY_TOTAL", 30),
                ]);
                p.fields
                    .insert("LAST_QUANTITY".into(), json!(half(b, 12, true)));
                if n == 162 {
                    layout.extend([("OI", 34), ("OI_HIGH", 38), ("OI_LOW", 42)])
                }
                let o = n.min(62) - 16;
                layout.extend([
                    ("OPEN", o),
                    ("DAY_CLOSE", o + 4),
                    ("HIGH", o + 8),
                    ("LOW", o + 12),
                ]);
            }
            5 => layout.push(("OI", 8)),
            6 => layout.extend([("PRIOR_CLOSE", 8), ("PRIOR_OI", 12)]),
            50 => {
                p.fields.insert("reason".into(), json!(half(b, 8, true)));
            }
            _ => {}
        }
    } else {
        match b.len() {
            8 => p.kind = "LAST_PRICE",
            28 | 32 => {
                p.kind = "INDEX";
                layout.extend([("HIGH", 8), ("LOW", 12), ("OPEN", 16), ("PRIOR_CLOSE", 20)]);
                p.fields.insert(
                    "INDEX_CHANGE".into(),
                    json!(i32::from_be_bytes(b[24..28].try_into().unwrap())),
                );
                if b.len() == 32 {
                    layout.push(("exchange", 28))
                }
            }
            44 | 184 | 188 => {
                p.kind = "QUOTE";
                layout.extend([
                    ("LAST_QUANTITY", 8),
                    ("AVERAGE", 12),
                    ("VOLUME", 16),
                    ("BUY_TOTAL", 20),
                    ("SELL_TOTAL", 24),
                    ("OPEN", 28),
                    ("HIGH", 32),
                    ("LOW", 36),
                    ("PRIOR_CLOSE", 40),
                ]);
                if b.len() >= 184 {
                    p.kind = "FULL";
                    layout.extend([
                        ("last_trade", 44),
                        ("OI", 48),
                        ("OI_HIGH", 52),
                        ("OI_LOW", 56),
                        ("exchange", 60),
                    ]);
                }
                if b.len() == 188 {
                    p.fields.insert(
                        "extension".into(),
                        json!(i32::from_be_bytes(b[184..188].try_into().unwrap())),
                    );
                }
            }
            _ => {
                p.quality = "UNSUPPORTED";
                return p;
            }
        }
        layout.push(("PRICE", 4));
    }
    for (name, at) in layout {
        let raw = word(b, at, dhan);
        if dhan
            && matches!(
                name,
                "PRICE" | "OPEN" | "LOW" | "HIGH" | "AVERAGE" | "DAY_CLOSE" | "PRIOR_CLOSE"
            )
        {
            let price = f32::from_bits(raw);
            if !price.is_finite() || price < 0.0 {
                p.quality = "INVALID_NUMBER"
            }
        }
        p.fields.insert(name.into(), json!(raw));
    }
    if p.kind == "FULL" {
        for side in 0..2 {
            let mut levels = vec![];
            for i in 0..5 {
                let (qty, price, orders) = if dhan {
                    let at = 62 + i * 20;
                    (
                        word(b, at + 4 * side, true),
                        word(b, at + 12 + 4 * side, true),
                        half(b, at + 8 + 2 * side, true),
                    )
                } else {
                    let at = 64 + (5 * side + i) * 12;
                    (
                        word(b, at, false),
                        word(b, at + 4, false),
                        half(b, at + 8, false),
                    )
                };
                if dhan && (!f32::from_bits(price).is_finite() || f32::from_bits(price) < 0.0) {
                    p.quality = "INVALID_NUMBER"
                }
                if qty > i32::MAX as u32 {
                    p.quality = "DEPTH_WIDTH"
                }
                levels.push(json!([qty, price, orders]));
            }
            p.fields.insert(
                if side == 0 { "BIDS" } else { "ASKS" }.into(),
                Value::Array(levels),
            );
        }
    }
    if matches!(p.kind, "STATUS" | "DISCONNECT") {
        p.canonical = None;
    } else if security == 0 || p.canonical.is_none() {
        p.quality = "UNMAPPED";
    }
    p
}

fn uuid(value: &str) -> bool {
    value.len() == 36
        && value.bytes().enumerate().all(|(i, b)| {
            if matches!(i, 8 | 13 | 18 | 23) {
                b == b'-'
            } else {
                b.is_ascii_hexdigit() && !b.is_ascii_uppercase()
            }
        })
}

pub struct Route {
    destination: Option<(String, String, u64)>,
    producer: Option<kafka::producer::Producer>,
    bootstrap: Option<std::thread::JoinHandle<Option<kafka::producer::Producer>>>,
}
impl Route {
    pub fn configured() -> Self {
        let destination = std::env::var("MBDC_SHADOW_BROKERS")
            .ok()
            .and_then(|brokers| {
                Some((
                    brokers,
                    std::env::var("MBDC_SHADOW_TOPIC").ok()?,
                    std::env::var("MBDC_SHADOW_ACK_MS").ok()?.parse().ok()?,
                ))
            });
        Self {
            destination,
            producer: None,
            bootstrap: None,
        }
    }

    fn connect(hosts: &str, timeout: u64) -> Option<kafka::producer::Producer> {
        kafka::producer::Producer::from_hosts(hosts.split(',').map(str::to_owned).collect())
            .with_required_acks(kafka::client::RequiredAcks::All)
            .with_ack_timeout(Duration::from_millis(timeout))
            .create()
            .ok()
    }

    // Overlap cold metadata discovery with roster and consumer setup. No records
    // are sent here. Keep at most one speculative connector across IPC reconnects.
    pub fn prime(&mut self) {
        use std::sync::atomic::{AtomicBool, Ordering};
        static CONNECTING: AtomicBool = AtomicBool::new(false);
        let Some((hosts, _, timeout)) = self.destination.clone() else {
            return;
        };
        if timeout == 0 || self.bootstrap.is_some() || CONNECTING.swap(true, Ordering::AcqRel) {
            return;
        }
        self.bootstrap = std::thread::Builder::new()
            .name("shadow-metadata".into())
            .spawn(move || {
                let result = Self::connect(&hosts, timeout);
                CONNECTING.store(false, Ordering::Release);
                result
            })
            .ok();
        if self.bootstrap.is_none() {
            CONNECTING.store(false, Ordering::Release);
        }
    }

    fn publish(
        &mut self,
        topic: &str,
        data: &[(String, Vec<u8>)],
        timing: Option<&mut crate::timing::Group>,
    ) -> &'static str {
        let Some((hosts, expected, timeout)) = &self.destination else {
            return "DECODED";
        };
        if expected != topic || *timeout == 0 {
            return "REFUSED";
        }
        if self.producer.is_none() {
            let result = match self.bootstrap.take() {
                Some(task) => task.join().ok().flatten(),
                None => Self::connect(hosts, *timeout),
            };
            let Some(producer) = result else {
                return "RETRYABLE";
            };
            self.producer = Some(producer);
        }
        if data.is_empty() {
            return "DECODED";
        }
        let producer = self.producer.as_mut().unwrap();
        let Some(count) = producer
            .client()
            .topics()
            .partitions(topic)
            .map(|p| p.len() as u32)
        else {
            self.producer = None;
            return "RETRYABLE";
        };
        if count == 0 {
            self.producer = None;
            return "RETRYABLE";
        }
        // Match kafka 0.10 DefaultPartitioner for non-empty keys. Require a positive
        // confirmation for each partition sent, even on a nominally successful call.
        let mut awaiting = std::collections::BTreeSet::new();
        let records: Vec<_> = data
            .iter()
            .map(|(key, bytes)| {
                use std::hash::Hasher;
                let mut h = kafka::producer::DefaultHasher::default();
                h.write(key.as_bytes());
                let partition = ((h.finish() as u32) % count) as i32;
                awaiting.insert(partition);
                kafka::producer::Record::from_key_value(topic, key.as_bytes(), bytes.as_slice())
                    .with_partition(partition)
            })
            .collect();
        if let Some(interval) = timing {
            interval.sending();
        }
        if producer.send_all(&records).is_ok_and(|confirmations| {
            confirmations.into_iter().all(|confirm| {
                confirm.topic == topic
                    && confirm
                        .partition_confirms
                        .into_iter()
                        .all(|p| p.offset.is_ok_and(|n| n >= 0) && awaiting.remove(&p.partition))
            }) && awaiting.is_empty()
        }) {
            "ACKNOWLEDGED"
        } else {
            self.producer = None;
            "ACK_UNKNOWN"
        }
    }

    pub fn observe(
        &mut self,
        c: &Capture,
        payload: &str,
        mapper: &InMemoryInstrumentMapper,
    ) -> Result<Vec<Value>, &'static str> {
        let mut data = Vec::new();
        let mut timing = crate::timing::Group::start();
        let mut result = self.prepare(c, payload, mapper, &mut data)?;
        if let Some(interval) = &mut timing {
            interval.prepared();
        }
        let status = self.publish(&c.topic, &data, timing.as_mut());
        if let Some(interval) = timing {
            interval.finish(c.frame, 1, status == "ACKNOWLEDGED");
        }
        for outcome in &mut result {
            outcome["status"] = json!(status);
        }
        Ok(result)
    }

    pub fn group(
        &mut self,
        frames: &[Input],
        mapper: &InMemoryInstrumentMapper,
    ) -> Result<Vec<Vec<Value>>, &'static str> {
        if frames.is_empty() || frames.len() > 64 {
            return Err("GROUP_LIMIT");
        }
        let first = &frames[0].capture;
        let mut timing = crate::timing::Group::start();
        let mut data = Vec::new();
        let mut results = Vec::with_capacity(frames.len());
        for f in frames {
            if f.capture.topic != first.topic
                || f.capture.authority != first.authority
                || f.capture.master != first.master
            {
                return Err("AUTHORITY_REQUIRED");
            }
            results.push(self.prepare(&f.capture, &f.payload, mapper, &mut data)?);
            if data.len() > MAX_PACKETS {
                return Err("GROUP_LIMIT");
            }
        }
        if data.iter().map(|(_, v)| v.len()).sum::<usize>() > MAX_FRAME / 2 {
            return Err("GROUP_LIMIT");
        }
        if let Some(interval) = &mut timing {
            interval.prepared();
        }
        let status = self.publish(&first.topic, &data, timing.as_mut());
        if let Some(interval) = timing {
            interval.finish(first.frame, frames.len(), status == "ACKNOWLEDGED");
        }
        for result in results.iter_mut().flatten() {
            result["status"] = json!(status);
        }
        Ok(results)
    }

    fn prepare(
        &self,
        c: &Capture,
        payload: &str,
        mapper: &InMemoryInstrumentMapper,
        data: &mut Vec<(String, Vec<u8>)>,
    ) -> Result<Vec<Value>, &'static str> {
        if self.destination.is_some()
            && (c.authority.len() != 64 || !c.authority.bytes().all(|x| x.is_ascii_hexdigit()))
        {
            return Err("AUTHORITY_REQUIRED");
        }
        if c.schema != 3
            || !matches!(c.provider.as_str(), "KITE" | "DHAN")
            || c.frame <= 0
            || c.receipt_nanos >= 1_000_000_000
            || c.receipt_seconds <= 0
            || c.mapping == 0
            || c.connection.len() != 64
            || !c.connection.bytes().all(|x| x.is_ascii_hexdigit())
            || c.session.len() != 10
            || !uuid(&c.generation)
            || !uuid(&c.master)
            || c.topic.is_empty()
            || c.topic.len() > 249
        {
            return Err("INVALID_ORIGIN");
        }
        if mapper.current_version() != c.mapping {
            return Err("MAPPING_FENCE");
        }
        let bytes = STANDARD.decode(payload).map_err(|_| "BASE64")?;
        if bytes.len() > MAX_FRAME {
            return Err("CAPACITY");
        }
        let packets = split(&bytes, c.provider == "DHAN", MAX_PACKETS)?;
        let mut results = Vec::with_capacity(packets.len());
        for (i, b) in packets.into_iter().enumerate() {
            let p = packet(c, i, b, mapper);
            let key = p.canonical.as_deref().unwrap_or(&p.delivery);
            let evidence = serde_json::to_vec(&p).map_err(|_| "ENCODING")?;
            data.push((key.to_owned(), evidence));
            results.push(json!({"evidence":p}));
        }
        Ok(results)
    }
}
// Hard protocol ceilings. Deployment limits may be smaller.
pub const MAX_FRAME: usize = 1024 * 1024;
pub const MAX_PACKETS: usize = 4096;

#[cfg(test)]
mod tests {
    use super::*;
    #[test]
    fn every_short_prefix_is_incomplete_except_heartbeat() {
        let mut all = vec![0, 3];
        for size in [8u16, 8, 184] {
            all.extend_from_slice(&size.to_be_bytes());
            all.resize(all.len() + size as usize, 0);
        }
        assert_eq!(all.len(), 208);
        for end in 1..208 {
            assert_eq!(split(&all[..end], false, 3).is_ok(), end == 1);
        }
        assert_eq!(split(&all, false, 3).unwrap().len(), 3);
        assert_eq!(split(&all, false, 2), Err("COUNT"));
        all.push(0);
        assert!(split(&all, false, 4).is_err());
    }

    #[test]
    fn scope_and_version_are_mandatory() {
        let mut c = fixture_capture();
        let mapper = InMemoryInstrumentMapper::new();
        let mut route = Route {
            destination: None,
            producer: None,
            bootstrap: None,
        };
        let raw = STANDARD.encode([5, 12, 0, 2, 1, 0, 0, 0, 0, 0, 0, 0]);
        assert_eq!(route.observe(&c, &raw, &mapper), Err("MAPPING_FENCE"));
        mapper.replace_snapshot(1, &[]);
        let packet = route.observe(&c, &raw, &mapper).unwrap();
        assert_eq!(packet[0]["status"], "DECODED");
        assert_eq!(packet[0]["evidence"]["quality"], "UNMAPPED");
        assert_eq!(packet[0]["evidence"]["fields"], json!({"OI":0}));
        c.generation = "x".repeat(36);
        assert_eq!(route.observe(&c, &raw, &mapper), Err("INVALID_ORIGIN"));
    }

    #[test]
    fn grouped_outcomes_keep_positions_and_fail_before_publication() {
        let c = Capture {
            provider: "DHAN".into(),
            generation: "00000000-0000-0000-0000-000000000001".into(),
            session: "2025-06-15".into(),
            connection: "a".repeat(64),
            master: "00000000-0000-0000-0000-000000000002".into(),
            mapping: 1,
            frame: 1,
            receipt_seconds: 1750000000,
            receipt_nanos: 123456789,
            monotonic: -100,
            authority: "a".repeat(64),
            schema: 3,
            topic: "test".into(),
        };

        let mapper = InMemoryInstrumentMapper::new();
        mapper.replace_snapshot(1, &[]);
        let mut route = Route {
            destination: None,
            producer: None,
            bootstrap: None,
        };
        let first = Input {
            capture: c,
            payload: STANDARD.encode([5, 12, 0, 2, 1, 0, 0, 0, 1, 0, 0, 0]),
        };
        let mut second = first.clone();
        second.capture.frame = 2;
        let ok = route
            .group(&[first.clone(), second.clone()], &mapper)
            .unwrap();
        assert_eq!(ok[0][0]["status"], "DECODED");
        assert_ne!(
            ok[0][0]["evidence"]["delivery"],
            ok[1][0]["evidence"]["delivery"]
        );
        second.capture.authority = "b".repeat(64);
        assert_eq!(
            route.group(&[first.clone(), second], &mapper),
            Err("AUTHORITY_REQUIRED")
        );
        assert_eq!(
            route.group(&vec![first.clone(); 65], &mapper),
            Err("GROUP_LIMIT")
        );
        let mut bad = first.clone();
        bad.payload = STANDARD.encode([5, 12]);
        assert_eq!(route.group(&[first, bad], &mapper), Err("TRUNCATED_HEADER"));
    }

    fn fixture_capture() -> Capture {
        Capture {
            provider: "DHAN".into(),
            generation: "00000000-0000-0000-0000-000000000001".into(),
            session: "2025-06-15".into(),
            connection: "a".repeat(64),
            master: "00000000-0000-0000-0000-000000000002".into(),
            mapping: 1,
            frame: 1,
            receipt_seconds: 1750000000,
            receipt_nanos: 123456789,
            monotonic: -100,
            authority: "a".repeat(64),
            schema: 3,
            topic: "test".into(),
        }
    }

    #[test]
    fn typed_index_and_book_evidence_roundtrips() {
        let mapper = InMemoryInstrumentMapper::new();
        let mut capture = fixture_capture();
        let token = dhan_decoder::composite_instrument_token(2, 1);
        mapper.upsert("dhan", token, "future");
        let mut full = [0u8; 162];
        full[..5].copy_from_slice(&[8, 162, 0, 2, 1]);
        full[14..18].copy_from_slice(&1_767_000_000u32.to_le_bytes());
        full[22..26].copy_from_slice(&u32::MAX.to_le_bytes());
        for i in 0..5 {
            let offset = 62 + i * 20;
            for side in 0..2 {
                let n = (i + side * 5) as u32;
                let q = offset + side * 4;
                let p = q + 12;
                let o = offset + 8 + side * 2;
                full[q..q + 4].copy_from_slice(&(100 + n).to_le_bytes());
                full[p..p + 4].copy_from_slice(&(25000.15 + n as f32).to_le_bytes());
                full[o..o + 2].copy_from_slice(&(1 + n as u16).to_le_bytes());
            }
        }
        let decoded = packet(&capture, 0, &full, &mapper);
        assert_eq!(decoded.quality, "OBSERVED");
        assert_eq!(decoded.fields["last_trade"], 1_767_000_000);
        assert!(!decoded.fields.contains_key("exchange"));
        assert_eq!(decoded.fields["VOLUME"], 4_294_967_295u32);
        assert_eq!(decoded.fields["OI"], 0);
        for n in 0..10 {
            let side = if n < 5 { "BIDS" } else { "ASKS" };
            assert_eq!(decoded.fields[side][n % 5],
                json!([100 + n, (25000.15 + n as f32).to_bits(), 1 + n]));
        }
        full[146] += 1;
        let changed = packet(&capture, 0, &full, &mapper);
        assert_ne!(changed.fields["ASKS"][4], decoded.fields["ASKS"][4]);
        assert_eq!(changed.fields["BIDS"], decoded.fields["BIDS"]);
        assert_ne!(changed.raw, decoded.raw);

        capture.provider = "KITE".into();
        mapper.upsert("kite", 9, "index");
        for width in [28, 32] {
            for raw in [11_i32, 12, -77, 0, 77, i32::MIN, i32::MAX] {
                let mut index = vec![0; width];
                index[3] = 9;
                index[24..28].copy_from_slice(&raw.to_be_bytes());
                let p = packet(&capture, 1, &index, &mapper);
                assert_eq!(p.fields["INDEX_CHANGE"], raw);
                assert_eq!(p.fields.contains_key("exchange"), width == 32);
                assert!(!p.fields.contains_key("OI"));
                assert_eq!(STANDARD.decode(p.raw).unwrap(), index);
            }
        }
    }
}
