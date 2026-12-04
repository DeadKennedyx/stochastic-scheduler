use super::Storage;
use crate::Clock;
use crate::{
    Claim, Error, Jitter, JobId, JobPolicy, JobStatus, NewJob, Result, RetryPolicy, Settlement,
    State, SystemClock, Timestamp, Token,
};
use rusqlite::{params, Connection, OpenFlags, OptionalExtension, TransactionBehavior};
use std::{
    path::Path,
    sync::{Arc, Mutex, MutexGuard},
    time::Duration,
};
use zeroize::Zeroizing;

const APP_ID: i64 = 0x53534348;
const SCHEMA: &str = "
CREATE TABLE jobs (
 id BLOB NOT NULL UNIQUE CHECK(length(id)=16),
 owner BLOB NOT NULL CHECK(length(owner) IN (0,16)),
 submission_key TEXT,
 payload BLOB,
 due INTEGER NOT NULL,
 state INTEGER NOT NULL DEFAULT 0 CHECK(state BETWEEN 0 AND 4),
 attempts INTEGER NOT NULL DEFAULT 0 CHECK(attempts >= 0 AND attempts <= max_attempts),
 max_attempts INTEGER NOT NULL CHECK(max_attempts > 0),
 base_ms INTEGER NOT NULL CHECK(base_ms >= 0),
 cap_ms INTEGER NOT NULL CHECK(cap_ms >= base_ms),
 jitter INTEGER NOT NULL CHECK(jitter IN (0,1)),
 lease_until INTEGER,
 grace_ms INTEGER CHECK(grace_ms >= 0),
 keep_ms INTEGER NOT NULL CHECK(keep_ms >= 0),
 expires_at INTEGER,
 UNIQUE(owner,submission_key),
 CHECK ((state IN (2,3,4)) = (expires_at IS NOT NULL)),
 CHECK ((state = 1) = (lease_until IS NOT NULL)),
 CHECK ((state IN (0,1)) = (payload IS NOT NULL))
) STRICT;
CREATE INDEX due_jobs ON jobs(owner,due) WHERE state=0;
CREATE INDEX expired_jobs ON jobs(owner,lease_until) WHERE state=1;
CREATE INDEX retained_jobs ON jobs(expires_at) WHERE expires_at IS NOT NULL;";

/// File-backed SQLCipher store. Each handle owns one connection. Multiple handles
/// or worker processes can share a file on a local filesystem with SQLite locking.
pub struct SqliteStore {
    conn: Arc<Mutex<Connection>>,
    owner: Option<[u8; 16]>,
}

impl SqliteStore {
    /// Open or create an encrypted queue using a high-entropy, application-managed 32-byte key.
    /// Blocking initialization. Use the same key after a restart. A wrong key is an error.
    pub fn open(path: impl AsRef<Path>, key: &[u8; 32]) -> Result<Self> {
        let path = super::private_file::prepare(path.as_ref())?;
        let mut flags = OpenFlags::SQLITE_OPEN_READ_WRITE
            | OpenFlags::SQLITE_OPEN_PRIVATE_CACHE
            | OpenFlags::SQLITE_OPEN_NOFOLLOW;
        if path.as_os_str() == ":memory:" {
            flags |= OpenFlags::SQLITE_OPEN_CREATE;
        }
        let mut conn = Connection::open_with_flags(path, flags)?;
        // SQLCipher's raw-key API accepts exactly x'<64 hex digits>'. Never put the key in SQL.
        let mut encoded = Zeroizing::new([0u8; 67]);
        encoded[..2].copy_from_slice(b"x'");
        const HEX: &[u8; 16] = b"0123456789abcdef";
        for (pair, &byte) in encoded[2..66].as_chunks_mut::<2>().0.iter_mut().zip(key) {
            pair.copy_from_slice(&[HEX[(byte >> 4) as usize], HEX[(byte & 15) as usize]]);
        }
        encoded[66] = b'\'';
        conn.key(Some("main"), &encoded[..], false)?;
        drop(encoded);
        conn.execute_batch("PRAGMA cipher_log_level=NONE; PRAGMA temp_store=MEMORY; PRAGMA secure_delete=ON; PRAGMA synchronous=FULL;")?;
        let encrypted: String = conn.query_row("PRAGMA cipher_status", [], |r| r.get(0))?;
        if encrypted != "1" {
            return Err(Error::Storage);
        }
        conn.busy_timeout(Duration::from_secs(5))?;
        let tx = conn.transaction_with_behavior(TransactionBehavior::Immediate)?;
        let app: i64 = tx.query_row("PRAGMA application_id", [], |r| r.get(0))?;
        let schema: i64 = tx.query_row("PRAGMA user_version", [], |r| r.get(0))?;
        match (app, schema) {
            (APP_ID, 2) => {}
            (APP_ID, 1) => {
                tx.execute_batch("ALTER TABLE jobs RENAME TO jobs_v1; DROP INDEX due_jobs; DROP INDEX expired_jobs;")?;
                tx.execute_batch(SCHEMA)?;
                let policy = JobPolicy::default();
                tx.execute("INSERT INTO jobs(id,owner,submission_key,payload,due,state,attempts,max_attempts,
                    base_ms,cap_ms,jitter,lease_until,grace_ms,keep_ms,expires_at)
                    SELECT unhex(printf('%032x',id)),x'',submission_key,payload,due,state,attempts,max_attempts,
                    base_ms,cap_ms,jitter,lease_until,?1,?2,CASE WHEN state IN (2,3,4) THEN ?3 END
                    FROM jobs_v1 ORDER BY id",
                    params![policy.grace, policy.retention, SystemClock.now().as_millis().saturating_add(policy.retention)])?;
                tx.execute_batch("DROP TABLE jobs_v1; PRAGMA user_version=2;")?;
            }
            (0, 0) => {
                let objects: i64 =
                    tx.query_row("SELECT count(*) FROM sqlite_master", [], |r| r.get(0))?;
                if objects != 0 {
                    return Err(Error::Schema);
                }
                tx.execute_batch(SCHEMA)?;
                tx.pragma_update(None, "application_id", APP_ID)?;
                tx.pragma_update(None, "user_version", 2)?;
            }
            _ => return Err(Error::Schema),
        }
        tx.commit()?;
        Ok(Self {
            conn: Arc::new(Mutex::new(conn)),
            owner: None,
        })
    }

    /// Bind all submission, management, and worker operations to an application-authenticated
    /// owner. The unscoped handle has a separate namespace, including jobs migrated from v1.
    pub fn for_owner(&self, owner: [u8; 16]) -> Self {
        Self {
            conn: self.conn.clone(),
            owner: Some(owner),
        }
    }
    fn scope(&self) -> &[u8] {
        self.owner.as_ref().map_or(&[], |o| o.as_slice())
    }

    fn lock(&self) -> Result<MutexGuard<'_, Connection>> {
        self.conn.lock().map_err(|_| Error::Storage)
    }

    fn lookup(&self, conn: &Connection, id: JobId, now: Timestamp) -> Result<JobStatus> {
        let (state, due, attempts) = conn
            .query_row(
                "SELECT state,due,attempts FROM jobs WHERE id=?1 AND owner=?2 AND (expires_at IS NULL OR expires_at>?3)",
                params![id.0.to_be_bytes(),self.scope(),now.as_millis()],
                |r| Ok((r.get::<_, u8>(0)?, r.get::<_, i64>(1)?, r.get::<_, u32>(2)?)),
            )
            .optional()?
            .ok_or(Error::NotFound)?;
        Ok(JobStatus {
            id,
            state: State::decode(state)?,
            due: Timestamp::from_millis(due),
            attempts,
        })
    }
    fn collect_expired(conn: &Connection, now: Timestamp) -> Result<()> {
        // Any active worker can collect expired data for inactive owners. Never expose
        // the number removed across scopes to the caller.
        conn.execute("DELETE FROM jobs WHERE expires_at<=?1", [now.as_millis()])?;
        Ok(())
    }
}

impl Storage for SqliteStore {
    fn insert(&self, job: NewJob, clock: &dyn Clock) -> Result<JobId> {
        let mut conn = self.lock()?;
        let tx = conn.transaction_with_behavior(TransactionBehavior::Immediate)?;
        Self::collect_expired(&tx, clock.now())?;
        if let Some(ref key) = job.key {
            if let Some(id) = tx
                .query_row(
                    "SELECT id FROM jobs WHERE owner=?1 AND submission_key=?2",
                    params![self.scope(), key],
                    |r| r.get::<_, [u8; 16]>(0),
                )
                .optional()?
            {
                tx.commit()?;
                return Ok(JobId(i128::from_be_bytes(id)));
            }
        }
        let p = job.retry;
        let id = loop {
            let mut id = [0; 16];
            getrandom::fill(&mut id).map_err(|_| Error::Entropy)?;
            // Reserve positive v1 integer IDs even after their records are forgotten.
            id[0] |= 0x80;
            let inserted = tx.execute(
                "INSERT INTO jobs(submission_key,payload,due,max_attempts,base_ms,cap_ms,
                    jitter,id,owner,grace_ms,keep_ms)
                 VALUES(?1,?2,?3,?4,?5,?6,?7,?8,?9,?10,?11) ON CONFLICT(id) DO NOTHING",
                params![
                    job.key,
                    job.payload,
                    job.due.as_millis(),
                    p.attempts,
                    p.base,
                    p.cap,
                    p.jitter == Jitter::Full,
                    id,
                    self.scope(),
                    job.policy.grace,
                    job.policy.retention
                ],
            )?;
            if inserted == 1 {
                break JobId(i128::from_be_bytes(id));
            }
        };
        tx.commit()?;
        Ok(id)
    }
    fn status(&self, id: JobId, clock: &dyn Clock) -> Result<JobStatus> {
        let conn = self.lock()?;
        self.lookup(&conn, id, clock.now())
    }
    fn cancel(&self, id: JobId, clock: &dyn Clock) -> Result<()> {
        let mut conn = self.lock()?;
        let tx = conn.transaction_with_behavior(TransactionBehavior::Immediate)?;
        let now = clock.now();
        let state = self.lookup(&tx, id, now)?.state;
        if state != State::Cancelled {
            if !state.permits(State::Cancelled) {
                return Err(Error::InvalidTransition);
            }
            tx.execute(
                "UPDATE jobs SET state=4,lease_until=NULL,payload=NULL,expires_at=CAST(?2+keep_ms AS INTEGER) WHERE id=?1 AND owner=?3",
                params![id.0.to_be_bytes(),now.as_millis(),self.scope()],
            )?;
        }
        tx.commit()?;
        Ok(())
    }
    fn forget(&self, id: JobId, clock: &dyn Clock) -> Result<()> {
        let mut conn = self.lock()?;
        let tx = conn.transaction_with_behavior(TransactionBehavior::Immediate)?;
        if matches!(
            self.lookup(&tx, id, clock.now())?.state,
            State::Pending | State::Running
        ) {
            return Err(Error::InvalidTransition);
        }
        tx.execute(
            "DELETE FROM jobs WHERE id=?1 AND owner=?2",
            params![id.0.to_be_bytes(), self.scope()],
        )?;
        tx.commit()?;
        Ok(())
    }
    fn reschedule(&self, id: JobId, due: Timestamp, clock: &dyn Clock) -> Result<()> {
        let mut conn = self.lock()?;
        let tx = conn.transaction_with_behavior(TransactionBehavior::Immediate)?;
        if self.lookup(&tx, id, clock.now())?.state != State::Pending {
            return Err(Error::InvalidTransition);
        }
        tx.execute(
            "UPDATE jobs SET due=?1 WHERE id=?2 AND owner=?3",
            params![due.as_millis(), id.0.to_be_bytes(), self.scope()],
        )?;
        tx.commit()?;
        Ok(())
    }
    fn purge_expired(&self, clock: &dyn Clock) -> Result<usize> {
        let mut conn = self.lock()?;
        let tx = conn.transaction_with_behavior(TransactionBehavior::Immediate)?;
        let n = tx.execute(
            "DELETE FROM jobs WHERE owner=?1 AND expires_at<=?2",
            params![self.scope(), clock.now().as_millis()],
        )?;
        tx.commit()?;
        Ok(n)
    }
    fn claim(&self, clock: &dyn Clock, lease: Duration) -> Result<Option<Claim>> {
        if lease.is_zero() {
            return Err(Error::Configuration);
        }
        let mut conn = self.lock()?;
        let tx = conn.transaction_with_behavior(TransactionBehavior::Immediate)?;
        let now = clock.now();
        let until = now.checked_add(lease)?;
        Self::collect_expired(&tx, now)?;
        // A crash consumes its claim. Preserve unexpired leases owned by other processes.
        tx.execute(
            "UPDATE jobs SET state=3,lease_until=NULL,payload=NULL,expires_at=CAST(?1+keep_ms AS INTEGER)
            WHERE owner=?2 AND ((state=0 AND due<?1) OR (state=1 AND lease_until<=?1))
            AND ((state=1 AND attempts>=max_attempts) OR due < ?1-grace_ms)",
            params![now.as_millis(),self.scope()],
        )?;
        tx.execute(
            "UPDATE jobs SET state=0,lease_until=NULL WHERE owner=?2 AND state=1 AND lease_until<=?1",
            params![now.as_millis(),self.scope()],
        )?;
        let claim = tx
            .query_row(
                "UPDATE jobs SET state=1,attempts=attempts+1,lease_until=?2
            WHERE rowid=(SELECT rowid FROM jobs WHERE owner=?3 AND state=0 AND due<=?1 ORDER BY due,rowid LIMIT 1)
            RETURNING id,attempts,payload,max_attempts,base_ms,cap_ms,jitter",
                params![now.as_millis(), until.as_millis(),self.scope()],
                |r| {
                    Ok(Claim {
                        token: Token {
                            id: JobId(i128::from_be_bytes(r.get(0)?)),
                            attempt: r.get(1)?,
                        },
                        payload: r.get(2)?,
                        retry: RetryPolicy {
                            attempts: r.get(3)?,
                            base: r.get(4)?,
                            cap: r.get(5)?,
                            jitter: if r.get::<_, bool>(6)? {
                                Jitter::Full
                            } else {
                                Jitter::None
                            },
                        },
                    })
                },
            )
            .optional()?;
        tx.commit()?;
        Ok(claim)
    }
    fn renew(&self, token: Token, clock: &dyn Clock, lease: Duration) -> Result<()> {
        if lease.is_zero() {
            return Err(Error::Configuration);
        }
        let mut conn = self.lock()?;
        let tx = conn.transaction_with_behavior(TransactionBehavior::Immediate)?;
        let now = clock.now();
        let until = now.checked_add(lease)?;
        let rows = tx.execute(
            "UPDATE jobs SET lease_until=max(lease_until,?1)
            WHERE id=?2 AND attempts=?3 AND state=1 AND lease_until>?4 AND owner=?5",
            params![
                until.as_millis(),
                token.id.0.to_be_bytes(),
                token.attempt,
                now.as_millis(),
                self.scope()
            ],
        )?;
        if rows == 0 {
            return Err(Error::LostLease);
        }
        tx.commit()?;
        Ok(())
    }
    fn settle(&self, token: Token, clock: &dyn Clock, outcome: Settlement) -> Result<()> {
        let (state, due) = match outcome {
            Settlement::Complete => (State::Completed, None),
            Settlement::Fail => (State::Failed, None),
            Settlement::RetryAt(due) => (State::Pending, Some(due.as_millis())),
        };
        let mut conn = self.lock()?;
        let tx = conn.transaction_with_behavior(TransactionBehavior::Immediate)?;
        let now = clock.now();
        let rows = tx.execute(
            "UPDATE jobs SET
            state=CASE WHEN ?1=0 AND attempts>=max_attempts THEN 3 ELSE ?1 END,
            due=coalesce(?2,due), lease_until=NULL,
            expires_at=CASE WHEN ?1=0 AND attempts<max_attempts THEN NULL ELSE CAST(?5+keep_ms AS INTEGER) END,
            payload=CASE WHEN ?1=0 AND attempts<max_attempts THEN payload ELSE NULL END
            WHERE id=?3 AND attempts=?4 AND state=1 AND lease_until>?5 AND owner=?6",
            params![state as u8, due, token.id.0.to_be_bytes(), token.attempt, now.as_millis(),self.scope()],
        )?;
        if rows == 0 {
            return Err(Error::LostLease);
        }
        tx.commit()?;
        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    mod support {
        include!("../../tests/support/mod.rs");
    }

    #[test]
    fn refuses_existing_plaintext_store() {
        let dir = support::private_dir();
        let path = dir.path().join("plain.db");
        super::super::private_file::prepare(&path).unwrap();
        let plain = Connection::open(&path).unwrap();
        plain
            .execute_batch("CREATE TABLE unrelated (data BLOB)")
            .unwrap();
        drop(plain);
        let original = std::fs::read(&path).unwrap();
        assert!(original.starts_with(b"SQLite format 3"));
        assert!(matches!(
            SqliteStore::open(&path, &[2; 32]),
            Err(Error::Storage)
        ));
        assert!(original == std::fs::read(&path).unwrap());
    }

    #[test]
    fn a_failed_reclaim_rolls_back_recovery_and_attempt_count() {
        let store = SqliteStore::open(":memory:", &[7; 32]).unwrap();
        let at = Timestamp::from_millis;
        let id = store
            .insert(
                NewJob {
                    payload: vec![1],
                    due: at(0),
                    key: None,
                    retry: RetryPolicy::new(2, Duration::ZERO, Duration::ZERO, Jitter::None)
                        .unwrap(),
                    policy: JobPolicy::default(),
                },
                &at(0),
            )
            .unwrap();
        store
            .claim(&at(0), Duration::from_millis(10))
            .unwrap()
            .unwrap();
        store
            .lock()
            .unwrap()
            .execute_batch(
                "CREATE TEMP TRIGGER fail_claim
            BEFORE UPDATE ON jobs WHEN NEW.state=1
            BEGIN SELECT RAISE(ABORT,'synthetic storage failure'); END;",
            )
            .unwrap();
        assert!(matches!(
            store.claim(&at(10), Duration::from_millis(10)),
            Err(Error::Storage)
        ));
        let status = store.status(id, &at(10)).unwrap();
        assert_eq!((status.state, status.attempts), (State::Running, 1));
        store
            .lock()
            .unwrap()
            .execute_batch("DROP TRIGGER fail_claim")
            .unwrap();
        let next = store
            .claim(&at(10), Duration::from_millis(10))
            .unwrap()
            .unwrap();
        assert_eq!(next.token.attempt, 2);
    }
}
