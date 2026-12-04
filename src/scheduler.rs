use crate::{
    clock::millis, storage::Storage, Clock, Error, Execution, JobId, JobStatus, NewJob, Outcome,
    RandomDelay, Result, RetryPolicy, Settlement, SystemClock, Timestamp,
};
use serde::{de::DeserializeOwned, Serialize};
use std::{future::Future, sync::Arc, time::Duration};
use tokio::sync::watch;

/// Asynchronous scheduling facade. Clones share a backend and clock.
#[derive(Clone)]
pub struct Scheduler {
    storage: Arc<dyn Storage>,
    clock: Arc<dyn Clock>,
    lease: Duration,
    poll: Duration,
}
impl Scheduler {
    /// Use system UTC time, a 30-second lease and a 250-millisecond idle poll.
    pub fn new(storage: Arc<dyn Storage>) -> Self {
        Self {
            storage,
            clock: Arc::new(SystemClock),
            lease: Duration::from_secs(30),
            poll: Duration::from_millis(250),
        }
    }
    /// Configure a clock, lease (at least 3 ms) and positive whole-millisecond polling interval.
    pub fn with_clock(
        storage: Arc<dyn Storage>,
        clock: Arc<dyn Clock>,
        lease: Duration,
        poll: Duration,
    ) -> Result<Self> {
        if millis(lease)? < 3 || millis(poll)? == 0 {
            return Err(Error::Configuration);
        }
        Ok(Self {
            storage,
            clock,
            lease,
            poll,
        })
    }

    async fn db<R: Send + 'static>(
        &self,
        op: impl FnOnce(&dyn Storage, &dyn Clock) -> Result<R> + Send + 'static,
    ) -> Result<R> {
        let (store, clock) = (self.storage.clone(), self.clock.clone());
        tokio::task::spawn_blocking(move || op(store.as_ref(), clock.as_ref()))
            .await
            .map_err(|_| Error::Runtime)?
    }

    /// Persist a typed payload for the specified UTC instant. Past dates are immediately eligible.
    /// Reusing a nonempty submission key returns the first job, even after it is terminal.
    pub async fn schedule<P: Serialize>(
        &self,
        due: Timestamp,
        payload: &P,
        key: Option<&str>,
        retry: RetryPolicy,
    ) -> Result<JobId> {
        if key == Some("") {
            return Err(Error::Configuration);
        }
        let job = NewJob {
            payload: serde_json::to_vec(payload).map_err(|_| Error::Payload)?,
            due,
            key: key.map(str::to_owned),
            retry,
        };
        self.db(move |store, _| store.insert(job)).await
    }

    /// Draw a bounded exponential delay relative to now and persist the resulting absolute time.
    /// A duplicate submission retains its first committed time.
    pub async fn schedule_random<P: Serialize>(
        &self,
        delay: RandomDelay,
        payload: &P,
        key: Option<&str>,
        retry: RetryPolicy,
    ) -> Result<JobId> {
        let due = self.clock.now().checked_add(delay.sample()?)?;
        self.schedule(due, payload, key, retry).await
    }
    /// Read committed state and attempt count.
    pub async fn status(&self, id: JobId) -> Result<JobStatus> {
        self.db(move |s, _| s.status(id)).await
    }
    /// Cancel pending or running work. Side effects already started cannot be undone.
    pub async fn cancel(&self, id: JobId) -> Result<()> {
        self.db(move |s, _| s.cancel(id)).await
    }
    /// Delete a terminal job and its idempotency record after the caller's deduplication window.
    pub async fn forget(&self, id: JobId) -> Result<()> {
        self.db(move |s, _| s.forget(id)).await
    }
    /// Change the due time of a pending job.
    pub async fn reschedule(&self, id: JobId, due: Timestamp) -> Result<()> {
        self.db(move |s, _| s.reschedule(id, due)).await
    }
    /// Claim and execute at most one due job. Returns false when none is ready.
    /// A handler must tolerate repeated delivery. A panic or dropped worker leaves
    /// the committed claim to expire. Worker futures must yield to permit heartbeats.
    pub async fn run_one<P, F, Fut>(&self, handler: F) -> Result<bool>
    where
        P: DeserializeOwned,
        F: FnOnce(Execution<P>) -> Fut,
        Fut: Future<Output = Outcome>,
    {
        let lease = self.lease;
        let Some(claim) = self.db(move |s, c| s.claim(c, lease)).await? else {
            return Ok(false);
        };
        let token = claim.token;
        let retry = claim.retry;
        let payload = match serde_json::from_slice(&claim.payload) {
            Ok(p) => p,
            Err(_) => {
                self.db(move |s, c| s.settle(token, c, Settlement::Fail))
                    .await?;
                return Err(Error::Payload);
            }
        };
        drop(claim);
        let task = handler(Execution {
            id: token.id,
            attempt: token.attempt,
            payload,
        });
        tokio::pin!(task);
        let tick = lease / 3;
        let outcome = loop {
            tokio::select! {
                result = &mut task => break result,
                _ = tokio::time::sleep(tick) => {
                    self.db(move |s,c| s.renew(token,c,lease)).await?;
                }
            }
        };
        self.db(move |s, c| {
            let now = c.now();
            let settlement = match outcome {
                Outcome::Complete => Settlement::Complete,
                Outcome::Fail => Settlement::Fail,
                Outcome::Retry if token.attempt >= retry.max_attempts() => Settlement::Fail,
                Outcome::Retry => {
                    Settlement::RetryAt(now.checked_add(retry.delay(token.attempt)?)?)
                }
            };
            s.settle(token, c, settlement)
        })
        .await?;
        Ok(true)
    }

    /// Run one worker until shutdown is set to true or all senders are dropped.
    /// Finish a claim in progress (including its regular heartbeats), then stop.
    /// Run several worker futures for bounded concurrency. Storage errors propagate.
    pub async fn run<P, F, Fut>(
        &self,
        handler: F,
        mut shutdown: watch::Receiver<bool>,
    ) -> Result<()>
    where
        P: DeserializeOwned,
        F: Fn(Execution<P>) -> Fut,
        Fut: Future<Output = Outcome>,
    {
        loop {
            if *shutdown.borrow_and_update() || shutdown.has_changed().is_err() {
                return Ok(());
            }
            match self.run_one(&handler).await {
                Ok(true) | Err(Error::LostLease) => continue,
                Ok(false) => {}
                Err(e) => return Err(e),
            }
            tokio::select! {
                _ = tokio::time::sleep(self.poll) => {}
                changed = shutdown.changed() => if changed.is_err() { return Ok(()); }
            }
        }
    }
}
