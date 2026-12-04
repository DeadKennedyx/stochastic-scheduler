mod support;
use std::{
    sync::{
        atomic::{AtomicI64, Ordering},
        Arc,
    },
    time::Duration,
};
use stochastic_scheduler::{
    storage::{SqliteStore, Storage},
    Clock, Error, Execution, Jitter, JobId, Outcome, RandomDelay, RetryPolicy, Scheduler,
    Settlement, State, Timestamp,
};
use tokio::sync::{oneshot, watch, Barrier, Notify};

struct Manual(AtomicI64);
impl Manual {
    fn new() -> Arc<Self> {
        Arc::new(Self(AtomicI64::new(1000)))
    }
    fn set(&self, n: i64) {
        self.0.store(n, Ordering::SeqCst);
    }
}
impl Clock for Manual {
    fn now(&self) -> Timestamp {
        at(self.0.load(Ordering::SeqCst))
    }
}
fn at(t: i64) -> Timestamp {
    Timestamp::from_millis(t)
}
fn ms(t: u64) -> Duration {
    Duration::from_millis(t)
}
fn scheduler(store: Arc<SqliteStore>, clock: Arc<Manual>) -> Scheduler {
    Scheduler::with_clock(store, clock, ms(90), ms(5)).unwrap()
}
fn memory() -> (Scheduler, Arc<Manual>) {
    let clock = Manual::new();
    let store = Arc::new(SqliteStore::open(":memory:", &[37; 32]).unwrap());
    (scheduler(store, clock.clone()), clock)
}
fn policy(tries: u32) -> RetryPolicy {
    RetryPolicy::new(tries, ms(10), ms(40), Jitter::None).unwrap()
}
async fn ok(_: Execution<String>) -> Outcome {
    Outcome::Complete
}

#[tokio::test]
async fn respects_utc_deadlines_and_rescheduling() {
    let (s, clock) = memory();
    let id = s
        .schedule(at(1100), &"data", None, policy(1))
        .await
        .unwrap();
    s.reschedule(id, at(1200)).await.unwrap();
    clock.set(1199);
    assert!(!s.run_one(ok).await.unwrap());
    clock.set(1200);
    assert!(s.run_one(ok).await.unwrap());
    let done = s.status(id).await.unwrap();
    assert_eq!((done.state, done.attempts), (State::Completed, 1));
    assert_eq!(s.cancel(id).await, Err(Error::InvalidTransition));
    assert_eq!(s.reschedule(id, at(0)).await, Err(Error::InvalidTransition));
    assert_eq!(s.cancel(JobId(-1)).await, Err(Error::NotFound));
}

#[tokio::test]
async fn bounded_random_dates_persist_across_reopen_and_repeated_keys() {
    let dir = support::private_dir();
    let path = dir.path().join("q.db");
    let clock = Manual::new();
    let key = [42; 32];
    let (id, chosen) = {
        let s = scheduler(
            Arc::new(SqliteStore::open(&path, &key).unwrap()),
            clock.clone(),
        );
        let h = Duration::from_secs(3600);
        let d = RandomDelay::new(h * 18, h * 336, h * 48).unwrap();
        let id = s
            .schedule_random(
                d,
                &"example-private-payload",
                Some("example-private-key"),
                policy(1),
            )
            .await
            .unwrap();
        let due = s.status(id).await.unwrap().due;
        assert!(
            due >= at(1000).checked_add(h * 18).unwrap()
                && due <= at(1000).checked_add(h * 336).unwrap()
        );
        (id, due)
    };
    let file = std::fs::read(&path).unwrap();
    assert!(file.len() > 1024);
    for marker in [
        "SQLite format 3",
        "example-private-payload",
        "example-private-key",
        "CREATE TABLE jobs",
    ] {
        assert!(!file.windows(marker.len()).any(|w| w == marker.as_bytes()));
    }
    assert!(SqliteStore::open(&path, &[43; 32]).is_err());
    let s = scheduler(
        Arc::new(SqliteStore::open(&path, &key).unwrap()),
        clock.clone(),
    );
    assert!(s.status(id).await.unwrap().due == chosen);
    let dup = s
        .schedule(
            at(1000),
            &"replacement",
            Some("example-private-key"),
            policy(5),
        )
        .await
        .unwrap();
    assert!(id == dup);
    assert!(!s.run_one(ok).await.unwrap());
    clock.set(chosen.as_millis());
    assert!(s
        .run_one(|job: Execution<String>| async move {
            assert!(job.payload == "example-private-payload");
            Outcome::Complete
        })
        .await
        .unwrap());
    assert!(
        id == s
            .schedule(at(1000), &"extra", Some("example-private-key"), policy(1))
            .await
            .unwrap()
    );
    assert!(!s.run_one(ok).await.unwrap());
}

#[tokio::test]
async fn expired_claim_recovers_after_restart_and_fences_old_worker() {
    let dir = support::private_dir();
    let path = dir.path().join("q.db");
    let clock = Manual::new();
    let (id, stale) = {
        let store = Arc::new(SqliteStore::open(&path, &[5; 32]).unwrap());
        let s = scheduler(store.clone(), clock.clone());
        let id = s.schedule(at(900), &"unit", None, policy(2)).await.unwrap();
        let claim = store.claim(&at(1000), ms(90)).unwrap().unwrap();
        (id, claim.token) // process stops without an acknowledgement
    };
    let store = Arc::new(SqliteStore::open(&path, &[5; 32]).unwrap());
    let s = scheduler(store.clone(), clock.clone());
    clock.set(1089);
    assert!(!s.run_one(ok).await.unwrap());
    clock.set(1090);
    let new = store.claim(clock.as_ref(), ms(90)).unwrap().unwrap();
    assert!(new.token.id == id && new.token.attempt == 2);
    assert_eq!(
        store.renew(stale, clock.as_ref(), ms(90)),
        Err(Error::LostLease)
    );
    assert_eq!(
        store.settle(stale, clock.as_ref(), Settlement::Complete),
        Err(Error::LostLease)
    );
    clock.set(1180); // a second crash spends the last attempt
    assert!(!s.run_one(ok).await.unwrap());
    assert_eq!(s.status(id).await.unwrap().state, State::Failed);
}

#[tokio::test]
async fn retry_backoff_and_terminal_failure() {
    let (s, clock) = memory();
    let id = s.schedule(at(1000), &"x", None, policy(3)).await.unwrap();
    for (when, due) in [(1000, 1010), (1010, 1030)] {
        clock.set(when);
        assert!(s
            .run_one(|_: Execution<String>| async { Outcome::Retry })
            .await
            .unwrap());
        let meta = s.status(id).await.unwrap();
        assert_eq!(meta.state, State::Pending);
        assert_eq!(meta.due.as_millis(), due);
        clock.set(due - 1);
        assert!(!s.run_one(ok).await.unwrap());
    }
    clock.set(1030);
    assert!(s
        .run_one(|_: Execution<String>| async { Outcome::Retry })
        .await
        .unwrap());
    assert_eq!(s.status(id).await.unwrap().state, State::Failed);
    assert!(!s.run_one(ok).await.unwrap());
    let other = s.schedule(at(0), &true, None, policy(2)).await.unwrap();
    assert_eq!(s.run_one(ok).await, Err(Error::Payload));
    assert_eq!(s.status(other).await.unwrap().state, State::Failed);
}

#[tokio::test]
async fn cancellation_fences_a_running_handler_and_is_idempotent() {
    let clock = Manual::new();
    let store = Arc::new(SqliteStore::open(":memory:", &[1; 32]).unwrap());
    let s = scheduler(store.clone(), clock);
    let a = s.schedule(at(0), &"a", None, policy(2)).await.unwrap();
    s.cancel(a).await.unwrap();
    s.cancel(a).await.unwrap();
    assert_eq!(s.reschedule(a, at(0)).await, Err(Error::InvalidTransition));
    let b = s.schedule(at(0), &"b", None, policy(2)).await.unwrap();
    let token = store.claim(&at(1000), ms(90)).unwrap().unwrap().token;
    assert_eq!(
        s.reschedule(b, at(1100)).await,
        Err(Error::InvalidTransition)
    );
    s.cancel(b).await.unwrap();
    assert_eq!(
        store.settle(token, &at(1001), Settlement::Complete),
        Err(Error::LostLease)
    );
    assert!(!s.run_one(ok).await.unwrap());
}

#[tokio::test]
async fn independent_connections_deduplicate_and_execute_concurrently() {
    let dir = support::private_dir();
    let path = dir.path().join("shared.db");
    let clock = Manual::new();
    let a = scheduler(
        Arc::new(SqliteStore::open(&path, &[8; 32]).unwrap()),
        clock.clone(),
    );
    let b = scheduler(Arc::new(SqliteStore::open(&path, &[8; 32]).unwrap()), clock);
    let (x, y) = tokio::join!(
        a.schedule(at(0), &"x", Some("same"), policy(1)),
        b.schedule(at(0), &"x", Some("same"), policy(1))
    );
    let first = x.unwrap();
    assert!(first == y.unwrap());
    let second = a.schedule(at(0), &"y", None, policy(1)).await.unwrap();
    assert!(first != second);
    let barrier = Barrier::new(2);
    let handler = |_: Execution<String>| async {
        barrier.wait().await;
        Outcome::Complete
    };
    let (x, y) = tokio::time::timeout(Duration::from_secs(10), async {
        tokio::join!(a.run_one(handler), b.run_one(handler))
    })
    .await
    .expect("both workers should reach the handler");
    assert!(x.unwrap() && y.unwrap());
    assert_eq!(a.status(first).await.unwrap().attempts, 1);
    assert_eq!(a.status(second).await.unwrap().state, State::Completed);
}

#[tokio::test(start_paused = true)]
async fn shutdown_drains_active_work_and_leaves_next_job_pending() {
    let (s, _) = memory();
    let first = s.schedule(at(0), &"first", None, policy(1)).await.unwrap();
    let next = s.schedule(at(0), &"next", None, policy(1)).await.unwrap();
    let (stop, rx) = watch::channel(false);
    let entered = Arc::new(Notify::new());
    let release = Arc::new(Notify::new());
    let worker = tokio::spawn({
        let (s, entered, release) = (s.clone(), entered.clone(), release.clone());
        async move {
            s.run(
                move |_: Execution<String>| {
                    let (entered, release) = (entered.clone(), release.clone());
                    async move {
                        entered.notify_one();
                        release.notified().await;
                        Outcome::Complete
                    }
                },
                rx,
            )
            .await
        }
    });
    entered.notified().await;
    stop.send(true).unwrap();
    assert!(!worker.is_finished());
    release.notify_one();
    worker.await.unwrap().unwrap();
    assert_eq!(s.status(first).await.unwrap().state, State::Completed);
    assert_eq!(s.status(next).await.unwrap().state, State::Pending);
}

#[tokio::test]
async fn interrupted_handler_can_redeliver_same_effect_key() {
    let (s, clock) = memory();
    let id = s.schedule(at(0), &"x", None, policy(2)).await.unwrap();
    let (effect_sent, effect_observed) = oneshot::channel();
    let worker = tokio::spawn({
        let s = s.clone();
        async move {
            s.run_one(|job: Execution<String>| async move {
                effect_sent.send(job.id.0).unwrap();
                std::future::pending::<Outcome>().await
            })
            .await
        }
    });
    assert_eq!(effect_observed.await.unwrap(), id.0);
    worker.abort();
    assert!(worker.await.unwrap_err().is_cancelled());
    clock.set(1090);
    assert!(s
        .run_one(|job: Execution<String>| async move {
            assert!(job.id == id && job.attempt == 2);
            Outcome::Complete
        })
        .await
        .unwrap());
}

#[test]
fn storage_open_failure_and_time_overflow_are_typed() {
    let dir = support::private_dir();
    let invalid = dir.path().join("directory");
    std::fs::create_dir(&invalid).unwrap();
    assert!(matches!(
        SqliteStore::open(&invalid, &[1; 32]),
        Err(Error::Storage)
    ));
    assert!(matches!(
        at(i64::MAX).checked_add(ms(1)),
        Err(Error::TimeRange)
    ));
    assert!(matches!(
        at(0).checked_add(Duration::from_nanos(1)),
        Err(Error::Configuration)
    ));
}

#[test]
fn legal_lifecycle_edges_are_explicit() {
    use State::*;
    for a in [Pending, Running, Completed, Failed, Cancelled] {
        for b in [Pending, Running, Completed, Failed, Cancelled] {
            let allowed = [
                (Pending, Running),
                (Pending, Failed),
                (Pending, Cancelled),
                (Running, Pending),
                (Running, Completed),
                (Running, Failed),
                (Running, Cancelled),
            ];
            assert_eq!(a.permits(b), allowed.contains(&(a, b)));
        }
    }
}

#[tokio::test(start_paused = true)]
async fn heartbeat_keeps_long_handler_owned_past_initial_lease() {
    struct VirtualClock(tokio::time::Instant);
    impl Clock for VirtualClock {
        fn now(&self) -> Timestamp {
            at(self.0.elapsed().as_millis() as i64)
        }
    }
    let store = Arc::new(SqliteStore::open(":memory:", &[9; 32]).unwrap());
    let s = Scheduler::with_clock(
        store,
        Arc::new(VirtualClock(tokio::time::Instant::now())),
        ms(90),
        ms(5),
    )
    .unwrap();
    let id = s.schedule(at(0), &"slow", None, policy(2)).await.unwrap();
    assert!(s
        .run_one(|_: Execution<String>| async {
            tokio::time::sleep(ms(450)).await;
            Outcome::Complete
        })
        .await
        .unwrap());
    let status = s.status(id).await.unwrap();
    assert_eq!((status.state, status.attempts), (State::Completed, 1));
}

#[tokio::test]
async fn forgetting_a_terminal_job_releases_only_its_deduplication_record() {
    let (s, _) = memory();
    let id = s
        .schedule(at(0), &"first", Some("opaque"), policy(1))
        .await
        .unwrap();
    assert_eq!(s.forget(id).await, Err(Error::InvalidTransition));
    assert!(s.run_one(ok).await.unwrap());
    s.forget(id).await.unwrap();
    assert!(matches!(s.status(id).await, Err(Error::NotFound)));
    let next = s
        .schedule(at(0), &"second", Some("opaque"), policy(1))
        .await
        .unwrap();
    assert!(next != id);
}
