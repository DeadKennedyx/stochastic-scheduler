//! Durable storage contract and encrypted SQLite implementation.
mod private_file;
mod sqlite;
use crate::Clock;
use crate::{Claim, JobId, JobStatus, NewJob, Result, Settlement, Timestamp, Token};
pub use sqlite::SqliteStore;
use std::time::Duration;

/// Blocking operations, executed by the scheduler on Tokio's blocking pool.
/// Mutations must be atomic across all workers. Implementations must reject stale
/// tokens, enforce their scope and preserve submission keys until terminal retention
/// expires. Read the clock after acquiring the write lock. Expired jobs must never
/// reach a handler. Logical expiry and key reuse must agree across concurrent callers.
pub trait Storage: Send + Sync + 'static {
    /// Insert or return the existing job for this submission key.
    fn insert(&self, job: NewJob, clock: &dyn Clock) -> Result<JobId>;
    /// Fetch metadata.
    fn status(&self, id: JobId, clock: &dyn Clock) -> Result<JobStatus>;
    /// Cancel a pending or running job. Repeated cancellation is idempotent.
    fn cancel(&self, id: JobId, clock: &dyn Clock) -> Result<()>;
    /// Delete terminal metadata and release its submission key. Reject live jobs.
    fn forget(&self, id: JobId, clock: &dyn Clock) -> Result<()>;
    /// Replace the due time of a pending job.
    fn reschedule(&self, id: JobId, due: Timestamp, clock: &dyn Clock) -> Result<()>;
    /// Remove expired terminal records in this scope, including their submission keys.
    fn purge_expired(&self, clock: &dyn Clock) -> Result<usize>;
    /// Recover expired leases and atomically claim one eligible job.
    fn claim(&self, clock: &dyn Clock, lease: Duration) -> Result<Option<Claim>>;
    /// Extend a live lease, using the current attempt as an ownership fence.
    fn renew(&self, token: Token, clock: &dyn Clock, lease: Duration) -> Result<()>;
    /// Apply an outcome only for a live, current attempt.
    fn settle(&self, token: Token, clock: &dyn Clock, outcome: Settlement) -> Result<()>;
}
