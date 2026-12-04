use std::{sync::Arc, time::Duration};
use stochastic_scheduler::{
    storage::SqliteStore, Clock, Execution, Outcome, RandomDelay, RetryPolicy, Scheduler, State,
    SystemClock,
};
use zeroize::Zeroizing;

#[tokio::main(flavor = "current_thread")]
async fn main() -> Result<(), Box<dyn std::error::Error>> {
    // Ephemeral queue for this example. Persistent files require a key kept across restarts.
    let mut key = Zeroizing::new([0u8; 32]);
    getrandom::fill(&mut *key).map_err(|_| stochastic_scheduler::Error::Entropy)?;
    let store = SqliteStore::open(":memory:", &key)?;
    // A service obtains this stable, opaque owner ID from its authenticated session.
    let example_owner = [7u8; 16];
    let scheduler = Scheduler::new(Arc::new(store.for_owner(example_owner)));
    let id = scheduler
        .schedule(
            SystemClock.now(),
            &"prepare",
            Some("example:first"),
            RetryPolicy::default(),
        )
        .await?;
    scheduler
        .run_one(|job: Execution<String>| async move {
            assert!(job.payload == "prepare");
            Outcome::Complete
        })
        .await?;
    assert_eq!(scheduler.status(id).await?.state, State::Completed);

    let hour = Duration::from_secs(3600);
    let delay = RandomDelay::new(hour * 18, hour * 336, hour * 48)?;
    scheduler
        .schedule_random(
            delay,
            &"follow-up",
            Some("example:second"),
            RetryPolicy::default(),
        )
        .await?;
    Ok(())
}
