use std::hash::{BuildHasher, Hasher};
use std::time::Duration;

/// Where a connection stands; watch it with [`Client::watch_state`](crate::Client::watch_state).
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
#[non_exhaustive]
pub enum ConnectionState {
    Open,
    /// The connection dropped; `attempt` counts from 1 and starts over after
    /// each successful reconnect.
    Reconnecting {
        attempt: u32,
    },
    /// Ended for good: [`Client::close_status`](crate::Client::close_status) says how.
    Closed,
}

/// Reconnects after an unexpected close; pass it to
/// [`ClientBuilder::reconnect`](crate::ClientBuilder::reconnect).
///
/// The delay before attempt `n` is `initial_delay * 2^(n - 1)`, capped at
/// `max_delay`, then shortened at random by up to the `jitter` fraction.
#[derive(Debug, Clone, PartialEq)]
#[must_use = "a policy does nothing until given to a builder"]
pub struct Reconnect {
    initial_delay: Duration,
    max_delay: Duration,
    max_attempts: Option<u32>,
    jitter: f64,
}

impl Default for Reconnect {
    fn default() -> Self {
        Self::new()
    }
}

impl Reconnect {
    /// Starts at 1 second, doubles up to 30 seconds, gives up after 10
    /// failed attempts in a row, with half of each delay random.
    pub fn new() -> Self {
        Self {
            initial_delay: Duration::from_secs(1),
            max_delay: Duration::from_secs(30),
            max_attempts: Some(10),
            jitter: 0.5,
        }
    }

    pub fn initial_delay(mut self, delay: Duration) -> Self {
        self.initial_delay = delay;
        self
    }

    pub fn max_delay(mut self, delay: Duration) -> Self {
        self.max_delay = delay;
        self
    }

    /// How many attempts in a row may fail before the client closes.
    pub fn max_attempts(mut self, attempts: u32) -> Self {
        self.max_attempts = Some(attempts);
        self
    }

    /// Never gives up.
    pub fn unlimited(mut self) -> Self {
        self.max_attempts = None;
        self
    }

    /// The random share of each delay, from 0 (none) to 1 (anywhere between
    /// zero and the full delay).
    pub fn jitter(mut self, fraction: f64) -> Self {
        self.jitter = fraction.clamp(0.0, 1.0);
        self
    }

    pub(crate) fn allows(&self, attempt: u32) -> bool {
        self.max_attempts.is_none_or(|max| attempt <= max)
    }

    /// `random` is in `0..1`.
    pub(crate) fn delay(&self, attempt: u32, random: f64) -> Duration {
        let doubled = self
            .initial_delay
            .saturating_mul(2u32.saturating_pow(attempt.saturating_sub(1)));
        doubled.min(self.max_delay).mul_f64(1.0 - self.jitter * random)
    }
}

/// A number in `0..1`. The standard library seeds every `RandomState`
/// differently, which is random enough to spread reconnects apart.
pub(crate) fn random() -> f64 {
    let bits = std::collections::hash_map::RandomState::new()
        .build_hasher()
        .finish();
    (bits >> 11) as f64 / (1u64 << 53) as f64
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn delays_double_up_to_the_cap() {
        let policy = Reconnect::new()
            .initial_delay(Duration::from_millis(100))
            .max_delay(Duration::from_millis(350))
            .jitter(0.0);
        let delays: Vec<u128> = (1..=4).map(|n| policy.delay(n, 0.9).as_millis()).collect();
        assert_eq!(delays, [100, 200, 350, 350]);
        assert_eq!(policy.delay(u32::MAX, 0.0).as_millis(), 350);
    }

    #[test]
    fn jitter_shortens_a_delay_by_at_most_its_fraction() {
        let policy = Reconnect::new().initial_delay(Duration::from_millis(100));
        assert_eq!(policy.delay(1, 0.0).as_millis(), 100);
        assert_eq!(policy.delay(1, 1.0).as_millis(), 50);
        assert_eq!(policy.clone().jitter(7.0).delay(1, 1.0).as_millis(), 0);
        for _ in 0..100 {
            let random = random();
            assert!((0.0..1.0).contains(&random));
        }
    }

    #[test]
    fn attempts_are_limited_unless_unlimited() {
        let policy = Reconnect::new().max_attempts(2);
        assert!(policy.allows(2) && !policy.allows(3));
        assert!(policy.unlimited().allows(u32::MAX));
    }
}
