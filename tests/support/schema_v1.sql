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
CREATE INDEX expired_jobs ON jobs(lease_until) WHERE state=1;
