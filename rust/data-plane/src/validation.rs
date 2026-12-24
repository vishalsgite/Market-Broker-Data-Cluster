//! Data-quality validation — rejects (does not silently drop) events that fail
//! correctness checks. Every rejection carries a reason so nothing is lost silently.
//!
//! # Java/Rust validation parity (mandate Section 8)
//!
//! This module mirrors the rule set implemented on the Java side in
//! `com.marketdata.quality.rule` (`PriceBoundsRule`, `SpreadIntegrityRule`,
//! `MonotonicVolumeRule`, `TimestampFreshnessRule`, `OpenInterestSanityRule`), so
//! that an event that would be accepted/rejected by Java is also accepted/rejected
//! by Rust, for the same documented reason. Differences from the Java thresholds are
//! called out explicitly in comments; there must be no undocumented divergence.
//!
//! Stateless checks (price bounds, OHLC consistency, depth validity, ATP spread,
//! timestamp freshness) are exposed via the free function [`validate`]. Checks that
//! require per-instrument history (monotonic volume, open-interest collapse — the
//! Java `MonotonicVolumeRule`/`OpenInterestSanityRule` equivalents) require state
//! across events and are exposed via [`ContinuityValidator`], which the pipeline
//! invokes in addition to the stateless checks.
//!
//! Event-type-specific behavior: OHLC/spread/depth checks only apply when the
//! underlying tick type actually carries that data (Kite's `LTP` tick type carries
//! no OHLC/depth, so those fields are legitimately zero/absent and must not be
//! misclassified as corrupt). FULL/QUOTE packets carry OHLC; only FULL carries
//! depth.

use crate::canonical::CanonicalEvent;
use std::collections::HashMap;
use std::time::{Duration, SystemTime, UNIX_EPOCH};

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum RejectionReason {
    UnmappedInstrument,
    NonPositivePrice,
    /// Mirrors Java `PriceBoundsRule`'s `PRICE_OUT_OF_CIRCUIT_BOUNDS`: an absurd
    /// upper ceiling (1 crore / share) that indicates a corrupt packet rather than a
    /// legitimate price, independent of any per-instrument circuit filter.
    PriceOutOfBounds,
    NegativeVolume,
    UnknownEventType,
    /// High/low/open/close relationship is internally inconsistent (e.g. high < low).
    /// Only evaluated when the tick type actually carries OHLC (non-zero high/low).
    OhlcInconsistent,
    /// A depth level has a negative quantity/order count, or the best bid is at or
    /// above the best ask (a crossed book), which never happens in a valid order book.
    InvalidDepth,
    /// Mirrors Java `SpreadIntegrityRule`: LTP has drifted more than 50% from the
    /// day's average traded price, a strong signal of a corrupt or mis-scaled price.
    ExcessiveAtpDivergence,
    /// Mirrors Java `TimestampFreshnessRule`'s future-drift check.
    FutureTimestamp,
    /// Mirrors Java `TimestampFreshnessRule`'s staleness check.
    StaleTimestamp,
    /// Mirrors Java `MonotonicVolumeRule`: cumulative traded volume must never
    /// decrease intraday for the same instrument.
    VolumeDecreased,
    /// Mirrors Java `OpenInterestSanityRule`: an actively-traded contract (previous
    /// OI > 100,000) cannot plausibly collapse to exactly zero OI mid-day.
    OpenInterestCollapse,
}

pub type ValidationResult = Result<(), RejectionReason>;

const PRICE_UPPER_CEILING_PAISE: i64 = 10_000_000 * 100; // Rs. 1,00,00,000 per share, in paise — mirrors Java's UPPER_HARD_CEILING.
const MAX_FUTURE_DRIFT: Duration = Duration::from_millis(1_500);
const MAX_STALENESS: Duration = Duration::from_millis(10_000);
const ATP_MAX_DIVERGENCE_RATIO: f64 = 0.50;
const OI_COLLAPSE_PREV_THRESHOLD: i64 = 100_000;

/// Stateless validation: everything that can be decided from a single event in
/// isolation. Callers must route rejected events to a DLQ path, never drop them
/// silently (per mandate section 18.1).
pub fn validate(event: &CanonicalEvent) -> ValidationResult {
    if event.canonical_instrument_id.is_none() {
        return Err(RejectionReason::UnmappedInstrument);
    }
    if event.event_type == "UNKNOWN" {
        return Err(RejectionReason::UnknownEventType);
    }
    // LTP/QUOTE/FULL ticks always carry a traded price > 0 in Kite's spec; a
    // non-positive price indicates either a corrupt packet or a provider anomaly.
    if event.last_price_paise <= 0 {
        return Err(RejectionReason::NonPositivePrice);
    }
    if event.last_price_paise > PRICE_UPPER_CEILING_PAISE {
        return Err(RejectionReason::PriceOutOfBounds);
    }
    if event.volume_traded < 0 {
        return Err(RejectionReason::NegativeVolume);
    }

    // OHLC consistency — only meaningful when the tick type actually carries OHLC.
    // Kite's LTP tick type legitimately reports 0 for open/high/low/close, which must
    // not be misclassified as "inconsistent".
    if event.high_price_paise > 0 && event.low_price_paise > 0 {
        let (o, h, l, c) = (
            event.open_price_paise,
            event.high_price_paise,
            event.low_price_paise,
            event.close_price_paise,
        );
        if h < l || h < o || h < c || l > o || l > c {
            return Err(RejectionReason::OhlcInconsistent);
        }
    }

    if let Some(depth) = &event.depth {
        for level in depth.buy_levels.iter().chain(depth.sell_levels.iter()) {
            if level.quantity < 0 || level.orders < 0 || level.price_paise < 0 {
                return Err(RejectionReason::InvalidDepth);
            }
        }
        if let (Some(best_bid), Some(best_ask)) =
            (depth.buy_levels.first(), depth.sell_levels.first())
        {
            if best_bid.price_paise > 0 && best_ask.price_paise > 0 && best_bid.price_paise >= best_ask.price_paise {
                return Err(RejectionReason::InvalidDepth);
            }
        }
    }

    // Spread/ATP divergence — mirrors Java `SpreadIntegrityRule`; only evaluated
    // when an average traded price is actually published (non-zero).
    if event.average_traded_price_paise > 0 {
        let diff = (event.last_price_paise - event.average_traded_price_paise).unsigned_abs() as f64;
        let max_allowed = event.average_traded_price_paise as f64 * ATP_MAX_DIVERGENCE_RATIO;
        if diff > max_allowed {
            return Err(RejectionReason::ExcessiveAtpDivergence);
        }
    }

    if let Some(exchange_secs) = event.exchange_timestamp_epoch_secs.or(event.last_traded_timestamp_epoch_secs) {
        if let Ok(now) = SystemTime::now().duration_since(UNIX_EPOCH) {
            let now_secs = now.as_secs() as i64;
            let future_drift_secs = MAX_FUTURE_DRIFT.as_secs() as i64 + 1; // round up to whole seconds since exchange ts has second granularity
            let staleness_secs = MAX_STALENESS.as_secs() as i64;
            if exchange_secs > now_secs + future_drift_secs {
                return Err(RejectionReason::FutureTimestamp);
            }
            if exchange_secs < now_secs - staleness_secs {
                return Err(RejectionReason::StaleTimestamp);
            }
        }
    }

    Ok(())
}

/// Per-instrument state needed for continuity checks (volume monotonicity, OI
/// collapse) that cannot be decided from a single event in isolation. Mirrors Java's
/// `TickSanityState`. Bounded by the number of distinct instruments actually seen;
/// callers that need a hard memory ceiling should wrap this with the same
/// capacity/eviction pattern as `Deduplicator`.
#[derive(Default)]
pub struct ContinuityValidator {
    last_volume: HashMap<i64, i64>,
    last_open_interest: HashMap<i64, i64>,
}

impl ContinuityValidator {
    pub fn new() -> Self {
        Self::default()
    }

    /// Validates continuity against the previously observed state for this
    /// instrument, then records the current event's state for the next call. An
    /// event that fails a continuity check is NOT recorded as the new baseline
    /// (mirrors Java semantics: a rejected tick does not become the new reference
    /// point for subsequent comparisons).
    pub fn validate(&mut self, event: &CanonicalEvent) -> ValidationResult {
        let token = event.provider_instrument_token;

        if let Some(&prev_volume) = self.last_volume.get(&token) {
            if prev_volume > 0 && event.volume_traded < prev_volume {
                return Err(RejectionReason::VolumeDecreased);
            }
        }

        if let Some(&prev_oi) = self.last_open_interest.get(&token) {
            if prev_oi > OI_COLLAPSE_PREV_THRESHOLD && event.open_interest == 0 {
                return Err(RejectionReason::OpenInterestCollapse);
            }
        }

        self.last_volume.insert(token, event.volume_traded);
        self.last_open_interest.insert(token, event.open_interest);
        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::canonical::{CanonicalDepthLevel, CanonicalMarketDepth};

    fn base_event() -> CanonicalEvent {
        CanonicalEvent {
            canonical_instrument_id: Some("NSE:TEST".to_string()),
            provider_id: "kite",
            provider_instrument_token: 1,
            event_type: "LTP",
            last_price_paise: 10000,
            last_traded_quantity: 0,
            average_traded_price_paise: 0,
            volume_traded: 10,
            total_buy_quantity: 0,
            total_sell_quantity: 0,
            open_interest: 0,
            open_interest_day_high: 0,
            open_interest_day_low: 0,
            open_price_paise: 0,
            high_price_paise: 0,
            low_price_paise: 0,
            close_price_paise: 0,
            index_change_raw: None,
            last_traded_timestamp_epoch_secs: None,
            extension_raw: None,
            exchange_timestamp_epoch_secs: Some(
                SystemTime::now()
                    .duration_since(UNIX_EPOCH)
                    .unwrap()
                    .as_secs() as i64,
            ),
            depth: None,
            ingress_nanos: 0,
            receive_timestamp_epoch_micros: 0,
            timestamp_provenance: "PROVIDER_EXCHANGE_TIMESTAMP",
            schema_version: 3,
        }
    }

    #[test]
    fn valid_event_passes() {
        assert_eq!(validate(&base_event()), Ok(()));
    }

    #[test]
    fn unmapped_instrument_is_rejected() {
        let mut e = base_event();
        e.canonical_instrument_id = None;
        assert_eq!(validate(&e), Err(RejectionReason::UnmappedInstrument));
    }

    #[test]
    fn zero_price_is_rejected() {
        let mut e = base_event();
        e.last_price_paise = 0;
        assert_eq!(validate(&e), Err(RejectionReason::NonPositivePrice));
    }

    #[test]
    fn negative_volume_is_rejected() {
        let mut e = base_event();
        e.volume_traded = -1;
        assert_eq!(validate(&e), Err(RejectionReason::NegativeVolume));
    }

    #[test]
    fn unknown_event_type_is_rejected() {
        let mut e = base_event();
        e.event_type = "UNKNOWN";
        assert_eq!(validate(&e), Err(RejectionReason::UnknownEventType));
    }

    #[test]
    fn absurd_price_ceiling_is_rejected() {
        let mut e = base_event();
        e.last_price_paise = PRICE_UPPER_CEILING_PAISE + 1;
        assert_eq!(validate(&e), Err(RejectionReason::PriceOutOfBounds));
    }

    #[test]
    fn ltp_tick_with_zero_ohlc_is_not_misclassified_as_inconsistent() {
        // Kite's LTP tick type legitimately carries zero OHLC; must pass.
        let e = base_event();
        assert_eq!(e.high_price_paise, 0);
        assert_eq!(validate(&e), Ok(()));
    }

    #[test]
    fn full_tick_with_high_below_low_is_rejected() {
        let mut e = base_event();
        e.event_type = "FULL";
        e.open_price_paise = 10000;
        e.high_price_paise = 9000; // high below low -> inconsistent
        e.low_price_paise = 9500;
        e.close_price_paise = 9400;
        assert_eq!(validate(&e), Err(RejectionReason::OhlcInconsistent));
    }

    #[test]
    fn full_tick_with_consistent_ohlc_passes() {
        let mut e = base_event();
        e.event_type = "FULL";
        e.open_price_paise = 9900;
        e.high_price_paise = 10100;
        e.low_price_paise = 9800;
        e.close_price_paise = 10000;
        assert_eq!(validate(&e), Ok(()));
    }

    #[test]
    fn crossed_depth_book_is_rejected() {
        let mut e = base_event();
        e.event_type = "FULL";
        e.depth = Some(CanonicalMarketDepth {
            buy_levels: vec![CanonicalDepthLevel { quantity: 10, price_paise: 10100, orders: 1 }],
            sell_levels: vec![CanonicalDepthLevel { quantity: 10, price_paise: 10000, orders: 1 }],
        });
        assert_eq!(validate(&e), Err(RejectionReason::InvalidDepth));
    }

    #[test]
    fn negative_depth_quantity_is_rejected() {
        let mut e = base_event();
        e.event_type = "FULL";
        e.depth = Some(CanonicalMarketDepth {
            buy_levels: vec![CanonicalDepthLevel { quantity: -1, price_paise: 9900, orders: 1 }],
            sell_levels: vec![CanonicalDepthLevel { quantity: 10, price_paise: 10000, orders: 1 }],
        });
        assert_eq!(validate(&e), Err(RejectionReason::InvalidDepth));
    }

    #[test]
    fn valid_depth_passes() {
        let mut e = base_event();
        e.event_type = "FULL";
        e.depth = Some(CanonicalMarketDepth {
            buy_levels: vec![CanonicalDepthLevel { quantity: 10, price_paise: 9900, orders: 1 }],
            sell_levels: vec![CanonicalDepthLevel { quantity: 10, price_paise: 10000, orders: 1 }],
        });
        assert_eq!(validate(&e), Ok(()));
    }

    #[test]
    fn excessive_atp_divergence_is_rejected() {
        let mut e = base_event();
        e.average_traded_price_paise = 10000;
        e.last_price_paise = 20100; // > 50% above ATP
        assert_eq!(validate(&e), Err(RejectionReason::ExcessiveAtpDivergence));
    }

    #[test]
    fn modest_atp_divergence_passes() {
        let mut e = base_event();
        e.average_traded_price_paise = 10000;
        e.last_price_paise = 10500; // 5% above ATP
        assert_eq!(validate(&e), Ok(()));
    }

    #[test]
    fn future_timestamp_beyond_drift_is_rejected() {
        let mut e = base_event();
        let now_secs = SystemTime::now().duration_since(UNIX_EPOCH).unwrap().as_secs() as i64;
        e.exchange_timestamp_epoch_secs = Some(now_secs + 60);
        assert_eq!(validate(&e), Err(RejectionReason::FutureTimestamp));
    }

    #[test]
    fn stale_timestamp_beyond_threshold_is_rejected() {
        let mut e = base_event();
        let now_secs = SystemTime::now().duration_since(UNIX_EPOCH).unwrap().as_secs() as i64;
        e.exchange_timestamp_epoch_secs = Some(now_secs - 60);
        assert_eq!(validate(&e), Err(RejectionReason::StaleTimestamp));
    }

    #[test]
    fn missing_timestamp_is_not_treated_as_stale() {
        let mut e = base_event();
        e.exchange_timestamp_epoch_secs = None;
        assert_eq!(validate(&e), Ok(()));
    }

    // --- ContinuityValidator (stateful) ---

    #[test]
    fn volume_decrease_is_rejected() {
        let mut cv = ContinuityValidator::new();
        let mut first = base_event();
        first.volume_traded = 1000;
        assert_eq!(cv.validate(&first), Ok(()));

        let mut second = base_event();
        second.volume_traded = 999;
        assert_eq!(cv.validate(&second), Err(RejectionReason::VolumeDecreased));
    }

    #[test]
    fn volume_increase_or_equal_passes() {
        let mut cv = ContinuityValidator::new();
        let mut first = base_event();
        first.volume_traded = 1000;
        assert_eq!(cv.validate(&first), Ok(()));

        let mut second = base_event();
        second.volume_traded = 1000;
        assert_eq!(cv.validate(&second), Ok(()));

        let mut third = base_event();
        third.volume_traded = 1500;
        assert_eq!(cv.validate(&third), Ok(()));
    }

    #[test]
    fn open_interest_collapse_from_active_contract_is_rejected() {
        let mut cv = ContinuityValidator::new();
        let mut first = base_event();
        first.open_interest = 200_000;
        assert_eq!(cv.validate(&first), Ok(()));

        let mut second = base_event();
        second.open_interest = 0;
        assert_eq!(cv.validate(&second), Err(RejectionReason::OpenInterestCollapse));
    }

    #[test]
    fn open_interest_collapse_from_small_contract_is_not_flagged() {
        // Previous OI below the 100,000 threshold -> a drop to 0 is plausible, not
        // an anomaly (mirrors Java OpenInterestSanityRule's `prevOi > 100000` guard).
        let mut cv = ContinuityValidator::new();
        let mut first = base_event();
        first.open_interest = 500;
        assert_eq!(cv.validate(&first), Ok(()));

        let mut second = base_event();
        second.open_interest = 0;
        assert_eq!(cv.validate(&second), Ok(()));
    }

    #[test]
    fn rejected_event_does_not_become_new_baseline() {
        let mut cv = ContinuityValidator::new();
        let mut first = base_event();
        first.volume_traded = 1000;
        assert_eq!(cv.validate(&first), Ok(()));

        let mut bad = base_event();
        bad.volume_traded = 500; // rejected
        assert_eq!(cv.validate(&bad), Err(RejectionReason::VolumeDecreased));

        // Baseline should still be 1000, not 500: a volume of 999 should still be
        // rejected (999 < 1000), proving the rejected event was not recorded.
        let mut next = base_event();
        next.volume_traded = 999;
        assert_eq!(cv.validate(&next), Err(RejectionReason::VolumeDecreased));
    }
}
