//! Durable scheduling with local encrypted SQLite storage, UTC millisecond timestamps
//! and application-supplied asynchronous handlers. See the README for delivery guarantees.
#![doc = concat!("\n# Example\n\n```rust\n", include_str!("../examples/basic.rs"), "\n```")]
#![forbid(unsafe_code)]
#![deny(missing_docs)]

mod clock;
mod error;
mod job;
mod retry;
mod scheduler;
mod state;
pub mod storage;

pub use clock::{Clock, SystemClock, Timestamp};
pub use error::{Error, Result};
pub use job::{
    Claim, Execution, JobId, JobPolicy, JobStatus, NewJob, Outcome, OverduePolicy, Settlement,
    Token,
};
pub use retry::{Jitter, RandomDelay, RetryPolicy};
pub use scheduler::Scheduler;
pub use state::State;
