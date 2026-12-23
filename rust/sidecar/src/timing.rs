//! Opt-in monotonic diagnostics for the native shadow path. The process-wide
//! budget survives a control connection restart. No frames, keys or routes.
use std::sync::atomic::{AtomicU16, Ordering};
use std::time::Instant;

static REMAINING: AtomicU16 = AtomicU16::new(0);

fn parse(value: &str) -> Result<u16, &'static str> {
    value
        .parse()
        .ok()
        .filter(|n| *n > 0)
        .ok_or("MBDC_TIMING_GROUPS requires a positive 16-bit count")
}

pub fn configure() {
    if let Some(limit) = std::env::var_os("MBDC_TIMING_GROUPS") {
        match parse(&limit.to_string_lossy()) {
            Ok(n) => REMAINING.store(n, Ordering::Relaxed),
            Err(message) => {
                eprintln!("{message}");
                std::process::exit(2);
            }
        }
    }
}

fn reserve(budget: &AtomicU16) -> bool {
    let mut left = budget.load(Ordering::Relaxed);
    while left > 0 {
        match budget.compare_exchange_weak(left, left - 1, Ordering::Relaxed, Ordering::Relaxed) {
            Ok(_) => return true,
            Err(current) => left = current,
        }
    }
    false
}

pub struct Group {
    start: Instant,
    prepared: u128,
    send: Option<u128>,
}

impl Group {
    pub fn start() -> Option<Self> {
        reserve(&REMAINING).then(|| Self {
            start: Instant::now(),
            prepared: 0,
            send: None,
        })
    }

    pub fn prepared(&mut self) {
        self.prepared = self.start.elapsed().as_nanos();
    }

    pub fn sending(&mut self) {
        self.send = Some(self.start.elapsed().as_nanos());
    }

    pub fn finish(self, first: i64, frames: usize, ack: bool) {
        use std::io::Write;
        let end = self.start.elapsed().as_nanos();
        let _ = writeln!(
            std::io::stderr().lock(),
            "GROUP_NS {first} {frames} {} {} {end} {}",
            self.prepared,
            self.send.unwrap_or(0),
            u8::from(ack)
        );
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn diagnostic_budget_is_finite_and_does_not_wrap() {
        for v in ["", "0", "65536", "-1", "1.2"] {
            assert!(parse(v).is_err());
        }
        let budget = AtomicU16::new(parse("2").unwrap());
        assert!(reserve(&budget));
        assert!(reserve(&budget));
        assert!(!reserve(&budget));
        assert!(!reserve(&budget));
    }
}
