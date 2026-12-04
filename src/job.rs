use crate::{RetryPolicy, State, Timestamp};
use zeroize::Zeroize;
/// Stable database-local identifier. Persists across retries and restarts.
#[derive(Clone, Copy, PartialEq, Eq, Hash)]
pub struct JobId(pub i64);
/// Snapshot of a job. Inspect fields explicitly to avoid accidental diagnostic logging.
#[derive(Clone, Copy)]
pub struct JobStatus {
    /// Stable job identifier.
    pub id: JobId,
    /// Persisted lifecycle state.
    pub state: State,
    /// Earliest permitted execution time of the current attempt.
    pub due: Timestamp,
    /// Number of attempts claimed so far.
    pub attempts: u32,
}
/// User handler input. Use the stable job ID for idempotent external effects.
pub struct Execution<P> {
    /// Same on every delivery of this job.
    pub id: JobId,
    /// One-based claim number.
    pub attempt: u32,
    /// Deserialized application payload.
    pub payload: P,
}
/// Handler decision, separate from storage or runtime errors.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Outcome {
    /// Mark completed.
    Complete,
    /// Retry according to the persisted policy; fail when exhausted.
    Retry,
    /// Mark failed immediately.
    Fail,
}
/// Serialized insertion request for storage implementors.
pub struct NewJob {
    /// Application bytes in the scheduler's JSON encoding.
    pub payload: Vec<u8>,
    /// Earliest execution time.
    pub due: Timestamp,
    /// Optional stable submission key; the first insertion wins.
    pub key: Option<String>,
    /// Durable attempt policy.
    pub retry: RetryPolicy,
}
impl Drop for NewJob {
    fn drop(&mut self) {
        self.payload.zeroize();
        self.key.zeroize();
    }
}
/// Ownership fence, unique for this job and attempt.
#[derive(Clone, Copy)]
pub struct Token {
    /// Job identifier.
    pub id: JobId,
    /// Attempt number incremented atomically on claim.
    pub attempt: u32,
}
/// Job granted to a worker.
pub struct Claim {
    /// Required to renew or settle the lease.
    pub token: Token,
    /// Encoded application value.
    pub payload: Vec<u8>,
    /// Original retry settings.
    pub retry: RetryPolicy,
}
impl Drop for Claim {
    fn drop(&mut self) {
        self.payload.zeroize();
    }
}
/// Atomic result of an execution attempt.
#[derive(Clone, Copy)]
pub enum Settlement {
    /// Terminal success.
    Complete,
    /// Terminal failure.
    Fail,
    /// Return to pending at the supplied instant (within the attempt budget).
    RetryAt(Timestamp),
}
