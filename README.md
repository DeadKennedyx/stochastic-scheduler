# stochastic-scheduler

A Rust library for durable, delayed jobs. An application chooses what a job does. The scheduler chooses when to offer it to a handler, records its outcome, and recovers interrupted attempts. Version 0.1.0 runs on Tokio and stores jobs in a local SQLCipher database.

## Use it

After unpacking the source beside your application, add the following dependency.

```toml
[dependencies]
stochastic-scheduler = { path = "../stochastic-scheduler" }
```

For a persistent queue, call `SqliteStore::open(path, &key)` with a 32-byte random key managed by the application. Opening a store is synchronous and may wait for another connection. Open it during startup or on a blocking thread. Wrap the store in `Arc` and pass it to `Scheduler::new`. The scheduled payload may be any compatible Serde value. Use one payload type, or a versioned enum, for workers sharing a database.

```rust
use std::time::Duration;
use stochastic_scheduler::{Execution, Outcome, RandomDelay, Result, RetryPolicy, Scheduler};

async fn queue_follow_up(scheduler: &Scheduler, submission_key: &str) -> Result<()> {
    let hour = Duration::from_secs(3600);
    let wait = RandomDelay::new(hour * 18, hour * 336, hour * 48)?;
    scheduler.schedule_random(wait, &"follow-up", Some(submission_key), RetryPolicy::default()).await?;
    Ok(())
}

async fn handle(job: Execution<String>) -> Outcome {
    // Use job.id with your application's durable record of completed effects.
    match job.payload.as_str() {
        "follow-up" => Outcome::Complete,
        _ => Outcome::Fail,
    }
}
```

The minimum wait in this example is 18 hours, the maximum is 14 days, and the exponential scale is 48 hours. This is an exponential waiting time conditioned to fall inside the window, rounded down to whole milliseconds. Shorter waits are more likely. The scale describes the underlying exponential distribution. The final, bounded distribution has a different mean. OS randomness supplies each draw. Bounds come from the caller and can also specify a fixed delay.

For a sequence where the second stage must wait for the first, submit the follow-up **after the first effect is durably confirmed**, using a stable submission key for that logical follow-up. An application can repeat this submission after a crash. The first committed timestamp wins. Creating a child and acknowledging its parent are separate transactions. Two independent timers created at intake do not establish this ordering. These are earliest execution times in application software. They cannot enforce an external or cryptographic time lock.

Run the self-contained example with `cargo run --example basic`. It uses a temporary in-memory queue and produces no output.

## Public API

| Interface | Purpose |
| --- | --- |
| `schedule` / `schedule_random` | Submit for a UTC instant or a sampled delay. Return a stable, database-local `JobId`. |
| `status`, `cancel`, `reschedule`, `forget` | Inspect committed state, cancel work, change a pending deadline, or remove a terminal record. |
| `run_one` | Execute one eligible job or return immediately when none is due. Useful for deterministic tests. |
| `run(handler, shutdown)` | Poll and execute with one active handler. Clone the scheduler and run several workers for a chosen concurrency limit. |
| `RetryPolicy`, `Jitter`, `RandomDelay` | Configure a maximum claim count, capped exponential retry backoff, uniform full jitter, and bounded initial delays. |
| `Timestamp`, `Clock`, `SystemClock` | Absolute signed Unix milliseconds and an injectable UTC time source. |
| `Storage`, `SqliteStore` | Synchronous transaction contract and encrypted SQLite implementation. The async facade moves backend work to Tokio's blocking pool. |
| `Execution<P>`, `Outcome`, `Error` | Typed payload and stable effect key for handlers, explicit outcomes, and redacted scheduler failures. |

Supply a Tokio `watch::Receiver<bool>` to each worker. Sending `true` or dropping the last sender stops the worker after any claim already in progress finishes. Idle workers wake on shutdown. A nonreturning handler can hold graceful shutdown open. Abruptly aborting the worker instead leaves its claim to expire. Worker errors propagate to the caller for supervision.

## Lifecycle and delivery

| Current state | Permitted operation | Result |
| --- | --- | --- |
| Pending | Claim when due / cancel / reschedule | Running / Cancelled / Pending at new UTC time |
| Running | Acknowledge success / permanent failure / cancel | Completed / Failed / Cancelled |
| Running | Retryable failure | Pending at new time, or Failed when the attempt budget is spent |
| Running with expired lease | Next worker poll | Immediately eligible for a new attempt, or Failed when exhausted |
| Completed, Failed, Cancelled | Forget | Row and submission key removed |
| Cancelled | Cancel again | Idempotent success |

Pending jobs survive clean or abrupt restarts. A claim commits its attempt number and lease before dispatch. Each claim, including a crashed claim, consumes an attempt. A live worker extends its lease every third of the lease duration while awaiting its handler. Recovery and the next claim use one immediate SQLite transaction. The attempt number fences all renewals and acknowledgements. Starting another process leaves unexpired leases alone. Claims are ordered by due time, then ID. The default lease is 30 seconds and the default idle poll is 250 ms. Inject a clock and change both with `Scheduler::with_clock`.

**A job can run more than once.** A process can complete an external effect and crash before committing the acknowledgement. Use the stable job ID with a durable application-level idempotency record or a destination that accepts idempotency keys. Namespace IDs if effects span multiple queues. A lease protects queue state. A suspended or non-cooperative handler may still finish an external effect after a replacement starts. Cancellation stops future claims and invalidates the current claim. External side effects already in progress may complete. Budget exhaustion can leave a job Failed even if a process crashed before the handler started. There is no guarantee of successful or exactly-once effects.

A retry uses `min(cap, initial × 2^(attempt−1))`. Full jitter draws a whole-millisecond delay uniformly from zero up to that limit. Ordinary retries use the stored policy. Crash recovery retries immediately following lease expiry. The default policy allows one attempt. A payload decode failure marks the claimed job Failed and returns a typed payload error. A handler panic unwinds the worker and leaves its lease recoverable.

## Data handling

- The default backend encrypts database pages, including due times, states, keys and payloads. File-backed queues require a key, and a wrong key fails closed. The key is passed through the native SQLCipher key API. The temporary raw-key encoding and scheduler-owned encoded payload buffers are zeroized when dropped. Keep the persistent key separately from the database and preserve it across restarts.
- SQLite uses full synchronous commits, an in-memory temporary store and secure deletion. Terminal transitions clear payloads in the same transaction. The ID, submission key, timing and retry metadata remain available for deduplication until `forget`. Forgetting permits that submission key to be reused. Backups or snapshots may retain earlier records.
- Scheduler errors and diagnostics omit payloads, keys, timestamps and identifiers. The library has no wallet or blockchain code, external APIs, network client or telemetry. Its execution does not log jobs. Opening this backend sets the process-wide SQLCipher log level to NONE, which also affects other connections using the same native library. Payloads and decrypted pages exist in a live process. Encryption protects stored contents. Observers may still see file size, access times, host activity and external handler actions. No application anonymity guarantee follows from this library.
- UTC time comes from the host. Clock corrections, host suspension, downtime, storage contention and worker capacity affect dispatch and lease expiry. Overdue jobs run at the next eligible poll. All processes sharing a file must agree on UTC. Use reliable local filesystem locking. Job IDs are identifiers and confer no authorization.
- Encrypted SQLite is a native dependency and serializes writes. The library suits a local queue. A custom backend must independently preserve atomic claiming, fencing, deduplication and its privacy guarantees. Schema version 1 rejects unrelated or unknown databases. Backups must represent a consistent SQLite snapshot.

## Build, test and license

Use stable Rust and a C compiler for bundled SQLCipher. On Linux, install a supported system OpenSSL development package (for example `libssl-dev`) and its runtime library. On Windows MSVC, install the Visual Studio C++ Build Tools and an OpenSSL 3 SDK. Set `OPENSSL_DIR` to its prefix with `include` and `lib/libcrypto.lib`, and put its `bin` directory on PATH for tests and execution. The verified Windows build used OpenSSL 3.5.10 LTS. On Apple targets the upstream backend can use CommonCrypto. The host application or operating system owns cryptographic library updates. Build dependencies are fetched during setup. A populated Cargo cache and installed native SDK support offline builds.

```sh
cargo fmt --check
cargo clippy --all-targets --all-features -- -D warnings
cargo test --all-features
cargo doc --no-deps
```

Tokio provides async timers, shutdown signalling and the blocking pool. Rusqlite supplies SQLite transactions and bundled SQLCipher. Serde and serde_json encode typed payloads. Getrandom supplies OS entropy for delays and jitter. Zeroize clears temporary key material. Tempfile isolates test databases. The lockfile pins the versions used to verify this repository. A consuming application's lockfile determines its final dependency graph.

The crate is offered under MIT or Apache-2.0. Its Rust source forbids unsafe code. Native SQLite, SQLCipher and cryptographic dependencies contain C and FFI. Their licenses and redistribution notices apply independently. See [third-party notices](THIRD-PARTY.md).
