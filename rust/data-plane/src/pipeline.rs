//! Ties decoding, normalization, mapping, validation and deduplication together.
//! Kafka publishing is deliberately a separate step the caller invokes explicitly
//! (see `src/bin/publish_demo.rs`) rather than being embedded here, so this module
//! can be exercised in tests with zero network/broker dependency.

use crate::canonical::{self, CanonicalEvent};
use crate::dedup::Deduplicator;
use crate::mapping::InstrumentMapper;
use crate::metrics::PipelineMetrics;
use crate::validation::{self, ContinuityValidator, RejectionReason};
use kite_decoder::RawQuotePacket;
use std::sync::Arc;

/// B1 remediation: `mapper` is an owned `Arc` (not a borrow tied to some caller
/// stack frame) specifically so a `Pipeline` can be stored long-lived inside shared
/// state (e.g. `SidecarState.providers` in `rust/sidecar/src/main.rs`) and reused
/// across many IPC batches instead of being reconstructed - and its deduplication
/// and continuity-validation state along with it discarded - on every single
/// `ProcessRawFrames` call.
pub struct Pipeline {
    provider_id: &'static str,
    mapper: Arc<dyn InstrumentMapper>,
    dedup: Deduplicator,
    continuity: ContinuityValidator,
    pub metrics: PipelineMetrics,
}

#[derive(Debug, Clone, PartialEq)]
pub enum Outcome {
    Accepted(CanonicalEvent),
    Duplicate,
    Rejected(RejectionReason),
}

impl Pipeline {
    pub fn new(provider_id: &'static str, mapper: Arc<dyn InstrumentMapper>, dedup_capacity: usize) -> Self {
        Self {
            provider_id,
            mapper,
            dedup: Deduplicator::new(dedup_capacity),
            continuity: ContinuityValidator::new(),
            metrics: PipelineMetrics::new(),
        }
    }

    /// Processes one already-decoded raw packet through normalize -> validate -> dedup.
    pub fn process(&mut self, packet: &RawQuotePacket) -> Outcome {
        self.metrics
            .packets_decoded
            .fetch_add(1, std::sync::atomic::Ordering::Relaxed);

        let event = canonical::normalize(packet, self.provider_id, self.mapper.as_ref());
        self.metrics
            .events_normalized
            .fetch_add(1, std::sync::atomic::Ordering::Relaxed);

        if let Err(reason) = validation::validate(&event) {
            match reason {
                RejectionReason::UnmappedInstrument => {
                    self.metrics
                        .events_rejected_unmapped
                        .fetch_add(1, std::sync::atomic::Ordering::Relaxed);
                }
                _ => {
                    self.metrics
                        .events_rejected_invalid
                        .fetch_add(1, std::sync::atomic::Ordering::Relaxed);
                }
            }
            return Outcome::Rejected(reason);
        }

        // Continuity checks (volume monotonicity, OI collapse) require per-instrument
        // history and are therefore evaluated separately from the stateless checks
        // above. A rejection here is equally real and must not be silently dropped.
        if let Err(reason) = self.continuity.validate(&event) {
            self.metrics
                .events_rejected_invalid
                .fetch_add(1, std::sync::atomic::Ordering::Relaxed);
            return Outcome::Rejected(reason);
        }

        if self.dedup.is_duplicate(event.provider_instrument_token, &event) {
            self.metrics
                .events_duplicate
                .fetch_add(1, std::sync::atomic::Ordering::Relaxed);
            return Outcome::Duplicate;
        }

        Outcome::Accepted(event)
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::mapping::InMemoryInstrumentMapper;
    use kite_decoder::{RawQuotePacket, RawTickType};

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
            // Must be "now", not a fixed historical constant: `validation::validate`
            // enforces timestamp freshness (future-drift / staleness), and a packet
            // timestamped in the past relative to the real test-execution time would
            // otherwise be spuriously rejected as stale.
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

    #[test]
    fn unmapped_instrument_is_rejected_not_fabricated() {
        let mapper = Arc::new(InMemoryInstrumentMapper::new());
        let mut pipeline = Pipeline::new("kite", mapper, 1024);
        let outcome = pipeline.process(&sample_packet(1, 100));
        assert_eq!(outcome, Outcome::Rejected(RejectionReason::UnmappedInstrument));
        assert_eq!(pipeline.metrics.snapshot().events_rejected_unmapped, 1);
    }

    #[test]
    fn mapped_valid_event_is_accepted() {
        let mapper = InMemoryInstrumentMapper::new();
        mapper.upsert("kite", 1, "NSE:TEST");
        let mut pipeline = Pipeline::new("kite", Arc::new(mapper), 1024);
        let outcome = pipeline.process(&sample_packet(1, 100));
        match outcome {
            Outcome::Accepted(event) => {
                assert_eq!(event.canonical_instrument_id, Some("NSE:TEST".to_string()));
            }
            other => panic!("expected Accepted, got {other:?}"),
        }
        assert_eq!(pipeline.metrics.snapshot().events_normalized, 1);
    }

    #[test]
    fn repeated_identical_packet_is_deduplicated() {
        let mapper = InMemoryInstrumentMapper::new();
        mapper.upsert("kite", 1, "NSE:TEST");
        let mut pipeline = Pipeline::new("kite", Arc::new(mapper), 1024);
        assert!(matches!(pipeline.process(&sample_packet(1, 100)), Outcome::Accepted(_)));
        assert_eq!(pipeline.process(&sample_packet(1, 100)), Outcome::Duplicate);
        assert_eq!(pipeline.metrics.snapshot().events_duplicate, 1);
    }

    #[test]
    fn non_positive_price_is_rejected() {
        let mapper = InMemoryInstrumentMapper::new();
        mapper.upsert("kite", 1, "NSE:TEST");
        let mut pipeline = Pipeline::new("kite", Arc::new(mapper), 1024);
        let outcome = pipeline.process(&sample_packet(1, 0));
        assert_eq!(
            outcome,
            Outcome::Rejected(RejectionReason::NonPositivePrice)
        );
        assert_eq!(pipeline.metrics.snapshot().events_rejected_invalid, 1);
    }
}
