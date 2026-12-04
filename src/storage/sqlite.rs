use super::Storage;
use crate::Clock;
use crate::{
    Claim, Error, Jitter, JobId, JobStatus, NewJob, Result, RetryPolicy, Settlement, State,
    Timestamp, Token,
};
use rusqlite::{params, Connection, OpenFlags, OptionalExtension, TransactionBehavior};
use std::{
    path::Path,
    sync::{Mutex, MutexGuard},
    time::Duration,
};
use zeroize::Zeroizing;

const APP_ID: i64 = 0x53534348;
const SCHEMA: &str = "
CREATE TABLE jobs (
 id INTEGER PRIMARY KEY AUTOINCREMENT,
 submission_key TEXT UNIQUE,
 payload BLOB,
 due INTEGER NOT NULL,
 state INTEGER NOT NULL DEFAULT 0 CHECK(state BETWEEN 0 AND 4),
 attempts INTEGER NOT NULL DEFAULT 0 CHECK(attempts >= 0 AND attempts <= max_attempts),
 max_attempts INTEGER NOT NULL CHECK(max_attempts > 0),
 base_ms INTEGER NOT NULL CHECK(base_ms >= 0),
 cap_ms INTEGER NOT NULL CHECK(cap_ms >= base_ms),
 jitter INTEGER NOT NULL CHECK(jitter IN (0,1)),
 lease_until INTEGER,
 CHECK ((state = 1) = (lease_until IS NOT NULL)),
 CHECK ((state IN (0,1)) = (payload IS NOT NULL))
) STRICT;
CREATE INDEX due_jobs ON jobs(due,id) WHERE state=0;
CREATE INDEX expired_jobs ON jobs(lease_until) WHERE state=1;";

/// File-backed SQLCipher store. Each handle owns one connection. Multiple handles
/// or worker processes can share a file on a local filesystem with SQLite locking.
pub struct SqliteStore {
    conn: Mutex<Connection>,
}

impl SqliteStore {
    /// Open or create an encrypted queue using a high-entropy, application-managed 32-byte key.
    /// Blocking initialization. Use the same key after a restart. A wrong key is an error.
    pub fn open(path: impl AsRef<Path>, key: &[u8; 32]) -> Result<Self> {
        let mut conn = Connection::open_with_flags(
            path,
            OpenFlags::SQLITE_OPEN_READ_WRITE | OpenFlags::SQLITE_OPEN_CREATE,
        )?;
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
        let version: String = conn.query_row("PRAGMA cipher_version", [], |r| r.get(0))?;
        if version.is_empty() {
            return Err(Error::Storage);
        }
        conn.busy_timeout(Duration::from_secs(5))?;
        let tx = conn.transaction_with_behavior(TransactionBehavior::Immediate)?;
        let app: i64 = tx.query_row("PRAGMA application_id", [], |r| r.get(0))?;
        let schema: i64 = tx.query_row("PRAGMA user_version", [], |r| r.get(0))?;
        match (app, schema) {
            (APP_ID, 1) => {}
            (0, 0) => {
                let objects: i64 =
                    tx.query_row("SELECT count(*) FROM sqlite_master", [], |r| r.get(0))?;
                if objects != 0 {
                    return Err(Error::Schema);
                }
                tx.execute_batch(SCHEMA)?;
                tx.pragma_update(None, "application_id", APP_ID)?;
                tx.pragma_update(None, "user_version", 1)?;
            }
            _ => return Err(Error::Schema),
        }
        tx.commit()?;
        Ok(Self {
            conn: Mutex::new(conn),
        })
    }

    fn lock(&self) -> Result<MutexGuard<'_, Connection>> {
        self.conn.lock().map_err(|_| Error::Storage)
    }

    fn lookup(conn: &Connection, id: JobId) -> Result<JobStatus> {
        let (state, due, attempts) = conn
            .query_row(
                "SELECT state,due,attempts FROM jobs WHERE id=?1",
                [id.0],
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
}

impl Storage for SqliteStore {
    fn insert(&self, job: NewJob) -> Result<JobId> {
        let mut conn = self.lock()?;
        let tx = conn.transaction_with_behavior(TransactionBehavior::Immediate)?;
        let p = job.retry;
        let n = tx.execute(
            "INSERT INTO jobs(submission_key,payload,due,max_attempts,base_ms,cap_ms,jitter)
            VALUES(?1,?2,?3,?4,?5,?6,?7) ON CONFLICT(submission_key) DO NOTHING",
            params![
                job.key,
                job.payload,
                job.due.as_millis(),
                p.attempts,
                p.base,
                p.cap,
                p.jitter == Jitter::Full
            ],
        )?;
        let id = if n == 1 {
            tx.last_insert_rowid()
        } else {
            tx.query_row(
                "SELECT id FROM jobs WHERE submission_key=?1",
                [job.key.as_deref()],
                |r| r.get(0),
            )?
        };
        tx.commit()?;
        Ok(JobId(id))
    }
    fn status(&self, id: JobId) -> Result<JobStatus> {
        let conn = self.lock()?;
        Self::lookup(&conn, id)
    }
    fn cancel(&self, id: JobId) -> Result<()> {
        let mut conn = self.lock()?;
        let tx = conn.transaction_with_behavior(TransactionBehavior::Immediate)?;
        let state = Self::lookup(&tx, id)?.state;
        if state != State::Cancelled {
            if !state.permits(State::Cancelled) {
                return Err(Error::InvalidTransition);
            }
            tx.execute(
                "UPDATE jobs SET state=4,lease_until=NULL,payload=NULL WHERE id=?1",
                [id.0],
            )?;
        }
        tx.commit()?;
        Ok(())
    }
    fn forget(&self, id: JobId) -> Result<()> {
        let mut conn = self.lock()?;
        let tx = conn.transaction_with_behavior(TransactionBehavior::Immediate)?;
        if matches!(
            Self::lookup(&tx, id)?.state,
            State::Pending | State::Running
        ) {
            return Err(Error::InvalidTransition);
        }
        tx.execute("DELETE FROM jobs WHERE id=?1", [id.0])?;
        tx.commit()?;
        Ok(())
    }
    fn reschedule(&self, id: JobId, due: Timestamp) -> Result<()> {
        let mut conn = self.lock()?;
        let tx = conn.transaction_with_behavior(TransactionBehavior::Immediate)?;
        if Self::lookup(&tx, id)?.state != State::Pending {
            return Err(Error::InvalidTransition);
        }
        tx.execute(
            "UPDATE jobs SET due=?1 WHERE id=?2",
            params![due.as_millis(), id.0],
        )?;
        tx.commit()?;
        Ok(())
    }
    fn claim(&self, clock: &dyn Clock, lease: Duration) -> Result<Option<Claim>> {
        if lease.is_zero() {
            return Err(Error::Configuration);
        }
        let mut conn = self.lock()?;
        let tx = conn.transaction_with_behavior(TransactionBehavior::Immediate)?;
        let now = clock.now();
        let until = now.checked_add(lease)?;
        // A crash consumes its claim. Preserve unexpired leases owned by other processes.
        tx.execute(
            "UPDATE jobs SET state=3,lease_until=NULL,payload=NULL
            WHERE state=1 AND lease_until<=?1 AND attempts>=max_attempts",
            [now.as_millis()],
        )?;
        tx.execute(
            "UPDATE jobs SET state=0,lease_until=NULL,due=?1
            WHERE state=1 AND lease_until<=?1",
            [now.as_millis()],
        )?;
        let claim = tx
            .query_row(
                "UPDATE jobs SET state=1,attempts=attempts+1,lease_until=?2
            WHERE id=(SELECT id FROM jobs WHERE state=0 AND due<=?1 ORDER BY due,id LIMIT 1)
            RETURNING id,attempts,payload,max_attempts,base_ms,cap_ms,jitter",
                params![now.as_millis(), until.as_millis()],
                |r| {
                    Ok(Claim {
                        token: Token {
                            id: JobId(r.get(0)?),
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
            WHERE id=?2 AND attempts=?3 AND state=1 AND lease_until>?4",
            params![
                until.as_millis(),
                token.id.0,
                token.attempt,
                now.as_millis()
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
            payload=CASE WHEN ?1=0 AND attempts<max_attempts THEN payload ELSE NULL END
            WHERE id=?3 AND attempts=?4 AND state=1 AND lease_until>?5",
            params![state as u8, due, token.id.0, token.attempt, now.as_millis()],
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

    #[test]
    fn refuses_existing_plaintext_store() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("plain.db");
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
            .insert(NewJob {
                payload: vec![1],
                due: at(0),
                key: None,
                retry: RetryPolicy::new(2, Duration::ZERO, Duration::ZERO, Jitter::None).unwrap(),
            })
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
        let status = store.status(id).unwrap();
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
