use crate::{Error, Result};
use std::time::{Duration, SystemTime, UNIX_EPOCH};

/// Unix milliseconds on the UTC timeline, including dates before 1970.
#[derive(Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub struct Timestamp(i64);
impl Timestamp {
    /// Construct an absolute UTC instant from Unix milliseconds.
    pub const fn from_millis(ms: i64) -> Self {
        Self(ms)
    }
    /// Milliseconds since the Unix epoch.
    pub const fn as_millis(self) -> i64 {
        self.0
    }
    /// Add a whole-millisecond duration with overflow checking.
    pub fn checked_add(self, duration: Duration) -> Result<Self> {
        self.0
            .checked_add(millis(duration)?)
            .map(Self)
            .ok_or(Error::TimeRange)
    }
}
/// Source of UTC time. Implementations must be safe to call on blocking storage threads.
pub trait Clock: Send + Sync + 'static {
    /// Read the current UTC instant.
    fn now(&self) -> Timestamp;
}
/// A timestamp can also serve as a fixed clock in deterministic tests.
impl Clock for Timestamp {
    fn now(&self) -> Timestamp {
        *self
    }
}
/// Wall clock supplied by the operating system.
#[derive(Default)]
pub struct SystemClock;
impl Clock for SystemClock {
    fn now(&self) -> Timestamp {
        let ms = match SystemTime::now().duration_since(UNIX_EPOCH) {
            Ok(d) => d.as_millis() as i128,
            Err(e) => -(e.duration().as_nanos().div_ceil(1_000_000) as i128),
        };
        Timestamp(ms.clamp(i64::MIN.into(), i64::MAX.into()) as i64)
    }
}
pub(crate) fn millis(d: Duration) -> Result<i64> {
    if !d.subsec_nanos().is_multiple_of(1_000_000) {
        return Err(Error::Configuration);
    }
    i64::try_from(d.as_millis()).map_err(|_| Error::Configuration)
}
