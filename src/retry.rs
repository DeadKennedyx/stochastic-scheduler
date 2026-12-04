use crate::{clock::millis, Error, Result};
use std::time::Duration;

/// Retry jitter mode.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Jitter {
    /// Use the capped exponential backoff directly.
    None,
    /// Uniformly sample whole milliseconds from zero through the current backoff.
    Full,
}
/// Per-job configuration, stored with the original submission.
#[derive(Clone, Copy)]
pub struct RetryPolicy {
    pub(crate) attempts: u32,
    pub(crate) base: i64,
    pub(crate) cap: i64,
    pub(crate) jitter: Jitter,
}
impl RetryPolicy {
    /// Maximum attempts includes the initial attempt. The cap must cover the initial delay.
    pub fn new(attempts: u32, initial: Duration, cap: Duration, jitter: Jitter) -> Result<Self> {
        let base = millis(initial)?;
        let cap = millis(cap)?;
        if attempts == 0 || cap < base {
            return Err(Error::Configuration);
        }
        Ok(Self {
            attempts,
            base,
            cap,
            jitter,
        })
    }
    /// Number of claims allowed, including interrupted attempts.
    pub fn max_attempts(self) -> u32 {
        self.attempts
    }
    /// Initial backoff for storage and inspection.
    pub fn initial_delay(self) -> Duration {
        Duration::from_millis(self.base as u64)
    }
    /// Maximum retry delay.
    pub fn max_delay(self) -> Duration {
        Duration::from_millis(self.cap as u64)
    }
    /// Jitter mode used with this retry policy.
    pub fn jitter(self) -> Jitter {
        self.jitter
    }
    /// Delay after the given one-based failed attempt.
    pub fn delay(self, attempt: u32) -> Result<Duration> {
        if attempt == 0 {
            return Err(Error::Configuration);
        }
        let bound =
            ((u128::from(self.base as u64) << (attempt - 1).min(63)).min(self.cap as u128)) as u64;
        let value = if self.jitter == Jitter::Full && bound > 0 {
            let span = bound + 1;
            let discard = span.wrapping_neg() % span;
            loop {
                let n = getrandom::u64().map_err(|_| Error::Entropy)?;
                if n >= discard {
                    break n % span;
                }
            }
        } else {
            bound
        };
        Ok(Duration::from_millis(value))
    }
}
impl Default for RetryPolicy {
    fn default() -> Self {
        Self {
            attempts: 1,
            base: 0,
            cap: 0,
            jitter: Jitter::None,
        }
    }
}

/// Truncated exponential waiting time, sampled to whole milliseconds within inclusive bounds.
#[derive(Clone, Copy)]
pub struct RandomDelay {
    min: u64,
    max: u64,
    scale: u64,
}
impl RandomDelay {
    /// Scale is the mean of the underlying unbounded exponential distribution.
    pub fn new(min: Duration, max: Duration, scale: Duration) -> Result<Self> {
        let (min, max, scale) = (
            millis(min)? as u64,
            millis(max)? as u64,
            millis(scale)? as u64,
        );
        if min > max || scale == 0 {
            return Err(Error::Configuration);
        }
        Ok(Self { min, max, scale })
    }
    /// Draw a fresh wait using the OS random source. Equal bounds give a fixed delay.
    pub fn sample(self) -> Result<Duration> {
        if self.min == self.max {
            return Ok(Duration::from_millis(self.min));
        }
        let bits = getrandom::u64().map_err(|_| Error::Entropy)?;
        Ok(self.quantile((bits >> 11) as f64 / ((1u64 << 53) as f64)))
    }
    fn quantile(self, u: f64) -> Duration {
        let width = self.max - self.min;
        let scale = self.scale as f64;
        let mass = -(-((width + 1) as f64) / scale).exp_m1();
        let offset = (-scale * (-u * mass).ln_1p()) as u64;
        Duration::from_millis(self.min + offset.min(width))
    }
}
#[cfg(test)]
mod tests {
    use super::*;
    #[test]
    fn bounded_exponential_quantiles() {
        let hour = Duration::from_secs(3600);
        let d = RandomDelay::new(hour * 18, hour * 336, hour * 48).unwrap();
        assert_eq!(d.quantile(0.0), hour * 18);
        let median = d.quantile(0.5);
        assert!(median > hour * 50 && median < hour * 52);
        assert!(d.quantile(1.0 - f64::EPSILON) <= hour * 336);
        assert!(RandomDelay::new(hour, Duration::ZERO, hour).is_err());
        assert!(RandomDelay::new(hour, hour, Duration::ZERO).is_err());
    }
    #[test]
    fn retry_bounds_and_saturation() {
        let ms = Duration::from_millis;
        let p = RetryPolicy::new(5, ms(10), ms(30), Jitter::None).unwrap();
        assert_eq!(
            [1, 2, 3, u32::MAX].map(|n| p.delay(n).unwrap()),
            [ms(10), ms(20), ms(30), ms(30)]
        );
        let j = RetryPolicy::new(5, ms(10), ms(30), Jitter::Full).unwrap();
        for _ in 0..64 {
            assert!(j.delay(2).unwrap() <= ms(20));
        }
        assert!(p.delay(0).is_err());
    }
}
