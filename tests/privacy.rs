mod support;
use std::{sync::Arc, time::Duration};
use stochastic_scheduler::{
    storage::{SqliteStore, Storage},
    Error, Execution, JobId, JobPolicy, Outcome, OverduePolicy, RetryPolicy, Scheduler, Settlement,
    State, Timestamp,
};

fn ms(n: u64) -> Duration {
    Duration::from_millis(n)
}
fn at(t: i64) -> Timestamp {
    Timestamp::from_millis(t)
}
fn worker(store: Arc<SqliteStore>, now: i64) -> Scheduler {
    Scheduler::with_clock(store, Arc::new(at(now)), ms(30), ms(5)).unwrap()
}
async fn complete(_: Execution<u8>) -> Outcome {
    Outcome::Complete
}

#[test]
fn live_connections_check_their_own_key_and_reject_uri_filenames() {
    let dir = support::private_dir();
    let path = dir.path().join("queue.db");
    let live = SqliteStore::open(&path, &[21; 32]).unwrap();
    assert!(matches!(
        SqliteStore::open(&path, &[22; 32]),
        Err(Error::Storage)
    ));
    assert!(SqliteStore::open(&path, &[21; 32]).is_ok());
    assert!(matches!(
        SqliteStore::open("file:queue.db?cache=shared", &[21; 32]),
        Err(Error::Configuration)
    ));
    drop(live);
}

#[cfg(unix)]
#[test]
fn files_are_private_from_creation_and_unsafe_paths_are_rejected() {
    use std::{
        fs,
        os::unix::fs::{symlink, PermissionsExt},
    };
    let dir = support::private_dir();
    let path = dir.path().join("queue.db");
    drop(SqliteStore::open(&path, &[21; 32]).unwrap());
    assert_eq!(
        fs::metadata(&path).unwrap().permissions().mode() & 0o777,
        0o600
    );
    let link = dir.path().join("alias");
    symlink(&path, &link).unwrap();
    assert!(matches!(
        SqliteStore::open(&link, &[21; 32]),
        Err(Error::Permissions)
    ));
    let sidecar = dir.path().join("queue.db-journal");
    fs::write(&sidecar, []).unwrap();
    fs::set_permissions(&sidecar, fs::Permissions::from_mode(0o644)).unwrap();
    assert!(matches!(
        SqliteStore::open(&path, &[21; 32]),
        Err(Error::Permissions)
    ));
    fs::remove_file(sidecar).unwrap();
    fs::set_permissions(&path, fs::Permissions::from_mode(0o644)).unwrap();
    assert!(matches!(
        SqliteStore::open(&path, &[21; 32]),
        Err(Error::Permissions)
    ));
    fs::set_permissions(dir.path(), fs::Permissions::from_mode(0o755)).unwrap();
    let new = dir.path().join("new.db");
    assert!(matches!(
        SqliteStore::open(&new, &[21; 32]),
        Err(Error::Permissions)
    ));
    assert!(!new.exists());
}

#[cfg(windows)]
#[test]
fn windows_rejects_broad_file_and_directory_acls() {
    let dir = support::private_dir();
    let path = dir.path().join("queue.db");
    drop(SqliteStore::open(&path, &[21; 32]).unwrap());
    support::set_test_acl(&path, "(A;;FR;;;WD)");
    assert!(matches!(
        SqliteStore::open(&path, &[21; 32]),
        Err(Error::Permissions)
    ));
    support::set_test_acl(dir.path(), "(A;OICI;FR;;;WD)");
    let new = dir.path().join("new.db");
    assert!(matches!(
        SqliteStore::open(&new, &[21; 32]),
        Err(Error::Permissions)
    ));
    assert!(!new.exists());
}

#[tokio::test]
async fn owner_isolation_covers_deduplication_management_and_claim_tokens() {
    let root = Arc::new(SqliteStore::open(":memory:", &[33; 32]).unwrap());
    let sa = Arc::new(root.for_owner([1; 16]));
    let sb = Arc::new(root.for_owner([2; 16]));
    let a = worker(sa.clone(), 0);
    let b = worker(sb.clone(), 0);
    let retry = RetryPolicy::default();
    let x = a
        .schedule(at(0), &1u8, Some("checkout"), retry)
        .await
        .unwrap();
    let y = b
        .schedule(at(0), &2u8, Some("checkout"), retry)
        .await
        .unwrap();
    assert!(x != y && x.0 < 0 && y.0 < 0);
    assert!(
        a.schedule(at(50), &3u8, Some("checkout"), retry)
            .await
            .unwrap()
            == x
    );
    assert!(matches!(b.status(x).await, Err(Error::NotFound)));
    assert_eq!(b.cancel(x).await, Err(Error::NotFound));
    assert_eq!(b.reschedule(x, at(9)).await, Err(Error::NotFound));
    assert_eq!(b.forget(x).await, Err(Error::NotFound));
    assert!(!worker(root, 0).run_one(complete).await.unwrap());
    let claim = sa.claim(&at(0), ms(10)).unwrap().unwrap();
    assert_eq!(sb.renew(claim.token, &at(1), ms(10)), Err(Error::LostLease));
    assert_eq!(
        sb.settle(claim.token, &at(1), Settlement::Complete),
        Err(Error::LostLease)
    );
    sa.settle(claim.token, &at(1), Settlement::Complete)
        .unwrap();
    assert!(b
        .run_one(|j: Execution<u8>| async move {
            assert!(j.id == y && j.payload == 2);
            Outcome::Complete
        })
        .await
        .unwrap());
    assert_eq!(b.forget(x).await, Err(Error::NotFound));
}

#[tokio::test]
async fn restart_expires_only_stale_jobs_and_respects_persisted_catch_up() {
    let dir = support::private_dir();
    let path = dir.path().join("queue.db");
    let retry = RetryPolicy::default();
    let (stale, boundary, catch_up) = {
        let s = worker(Arc::new(SqliteStore::open(&path, &[3; 32]).unwrap()), 0);
        let stale = s.schedule(at(0), &0u8, None, retry).await.unwrap();
        let boundary = s.schedule(at(1), &1u8, None, retry).await.unwrap();
        let catch_up = s
            .with_job_policy(JobPolicy::new(OverduePolicy::CatchUp, ms(500)).unwrap())
            .schedule(at(0), &2u8, None, retry)
            .await
            .unwrap();
        (stale, boundary, catch_up)
    };
    let s = worker(
        Arc::new(SqliteStore::open(&path, &[3; 32]).unwrap()),
        300_001,
    );
    for expected in [catch_up, boundary] {
        assert!(s
            .run_one(|j: Execution<u8>| async move {
                assert!(j.id == expected);
                Outcome::Complete
            })
            .await
            .unwrap());
    }
    assert!(!s.run_one(complete).await.unwrap());
    let info = s.status(stale).await.unwrap();
    assert_eq!((info.state, info.attempts), (State::Failed, 0));
}

#[tokio::test]
async fn stale_recovery_preserves_the_deadline_and_leaves_live_leases_alone() {
    let store = Arc::new(SqliteStore::open(":memory:", &[4; 32]).unwrap());
    let s = worker(store.clone(), 0)
        .with_job_policy(JobPolicy::new(OverduePolicy::ExpireAfter(ms(5)), ms(100)).unwrap());
    let retry = RetryPolicy::new(2, ms(1), ms(1), stochastic_scheduler::Jitter::None).unwrap();
    let id = s.schedule(at(0), &1u8, None, retry).await.unwrap();
    let claim = store.claim(&at(0), ms(10)).unwrap().unwrap();
    assert!(store.claim(&at(6), ms(10)).unwrap().is_none());
    assert_eq!(s.status(id).await.unwrap().state, State::Running);
    assert!(store.claim(&at(10), ms(10)).unwrap().is_none());
    assert_eq!(
        store.settle(claim.token, &at(10), Settlement::Complete),
        Err(Error::LostLease)
    );
    let info = s.status(id).await.unwrap();
    assert_eq!((info.state, info.attempts), (State::Failed, 1));
}

#[tokio::test]
async fn terminal_retention_releases_keys_at_the_boundary_and_purges_per_owner() {
    let root = SqliteStore::open(":memory:", &[7; 32]).unwrap();
    let make = |owner, t| {
        worker(Arc::new(root.for_owner([owner; 16])), t)
            .with_job_policy(JobPolicy::new(OverduePolicy::CatchUp, ms(10)).unwrap())
    };
    let retry = RetryPolicy::default();
    let a = make(1, 0);
    let b = make(2, 0);
    let x = a.schedule(at(0), &1u8, Some("key"), retry).await.unwrap();
    let y = b.schedule(at(0), &2u8, Some("key"), retry).await.unwrap();
    a.cancel(x).await.unwrap();
    b.run_one(complete).await.unwrap();
    assert!(
        make(1, 9)
            .schedule(at(4), &3u8, Some("key"), retry)
            .await
            .unwrap()
            == x
    );
    assert!(matches!(make(1, 10).status(x).await, Err(Error::NotFound)));
    assert_eq!(make(2, 10).purge_expired().await.unwrap(), 1);
    assert_eq!(make(1, 10).purge_expired().await.unwrap(), 1);
    assert_eq!(make(2, 10).purge_expired().await.unwrap(), 0);
    assert!(matches!(b.status(y).await, Err(Error::NotFound)));
    let replacement = make(1, 10)
        .schedule(at(10), &3u8, Some("key"), retry)
        .await
        .unwrap();
    assert!(replacement != x);
    make(1, 10).cancel(replacement).await.unwrap();
    assert!(
        make(1, 20)
            .schedule(at(20), &4u8, Some("key"), retry)
            .await
            .unwrap()
            != replacement
    );
}

#[tokio::test]
async fn idle_poll_collects_expired_records_for_an_inactive_owner() {
    let root = Arc::new(SqliteStore::open(":memory:", &[4; 32]).unwrap());
    let inactive = Arc::new(root.for_owner([9; 16]));
    let s = worker(inactive.clone(), 10)
        .with_job_policy(JobPolicy::new(OverduePolicy::CatchUp, ms(1)).unwrap());
    let id = s
        .schedule(at(10), &1u8, Some("key"), RetryPolicy::default())
        .await
        .unwrap();
    s.run_one(complete).await.unwrap();
    assert_eq!(s.status(id).await.unwrap().state, State::Completed);
    assert!(!worker(root, 11).run_one(complete).await.unwrap());
    assert_eq!(worker(inactive, 11).purge_expired().await.unwrap(), 0);
}

#[tokio::test]
async fn v1_upgrade_preserves_numeric_ids_keys_payloads_and_inflight_attempts() {
    let dir = support::private_dir();
    let path = dir.path().join("v1.db");
    // Precreate a private file before putting the original schema into it.
    let f = tempfile::NamedTempFile::new_in(dir.path()).unwrap();
    f.persist(&path).unwrap();
    {
        let conn = rusqlite::Connection::open(&path).unwrap();
        conn.key(Some("main"), format!("x'{}'", "13".repeat(32)), false)
            .unwrap();
        conn.execute_batch(include_str!("support/schema_v1.sql"))
            .unwrap();
        conn.execute_batch("PRAGMA application_id=0x53534348; PRAGMA user_version=1;
            INSERT INTO jobs(id,submission_key,payload,due,state,attempts,max_attempts,base_ms,cap_ms,jitter,lease_until)
            VALUES(1,'pending',x'31',5,0,0,2,0,0,0,NULL),(20,'leased',x'32',0,1,1,2,0,0,0,10),
            (2147483657,'done',NULL,0,2,1,1,0,0,0,NULL);").unwrap();
    }
    let store = Arc::new(SqliteStore::open(&path, &[0x13; 32]).unwrap());
    let s = worker(store.clone(), 5);
    assert!(
        s.schedule(at(0), &9u8, Some("pending"), RetryPolicy::default())
            .await
            .unwrap()
            == JobId(1)
    );
    assert_eq!(
        s.status(JobId(2147483657)).await.unwrap().state,
        State::Completed
    );
    assert!(matches!(
        worker(Arc::new(store.for_owner([0; 16])), 5)
            .status(JobId(1))
            .await,
        Err(Error::NotFound)
    ));
    assert!(s
        .run_one(|j: Execution<u8>| async move {
            assert!(j.id == JobId(1) && j.payload == 1);
            Outcome::Complete
        })
        .await
        .unwrap());
    let recovered = store.claim(&at(10), ms(20)).unwrap().unwrap();
    assert!(recovered.token.id == JobId(20) && recovered.token.attempt == 2);
}
