-- Phase 0: durable bounded fanout and historical episode reconciliation.
CREATE TABLE worker_fanout (
 job_id INTEGER PRIMARY KEY REFERENCES evaluation_jobs(id),
 cutoff TEXT NOT NULL,
 high_job_id INTEGER NOT NULL CHECK(high_job_id >= job_id),
 after_goal_id TEXT NOT NULL DEFAULT '',
 batch_no INTEGER NOT NULL DEFAULT 0 CHECK(batch_no>=0),
 status TEXT NOT NULL DEFAULT 'pending' CHECK(status IN ('pending','running','succeeded','failed')),
 fence INTEGER NOT NULL DEFAULT 0 CHECK(fence>=0),
 lease_until TEXT,
 next_at TEXT NOT NULL,
 failures INTEGER NOT NULL DEFAULT 0 CHECK(failures>=0),
 reason TEXT,
 CHECK((status='running')=(lease_until IS NOT NULL))
) STRICT;
CREATE INDEX worker_fanout_ready ON worker_fanout(status,next_at,lease_until,job_id);
CREATE TABLE worker_fanout_items (
 job_id INTEGER NOT NULL REFERENCES worker_fanout(job_id),
 goal_id TEXT NOT NULL,
 outcome TEXT NOT NULL,
 evidence_ref TEXT NOT NULL CHECK(json_valid(evidence_ref)),
 PRIMARY KEY(job_id,goal_id)
) STRICT;
CREATE TABLE worker_episode_reconciliations (
 incident_id INTEGER NOT NULL REFERENCES worker_incidents(id),
 recovery_revision INTEGER NOT NULL,
 job_id INTEGER NOT NULL REFERENCES evaluation_jobs(id),
 evidence TEXT NOT NULL CHECK(json_valid(evidence)),
 reconciled_at TEXT NOT NULL,
 PRIMARY KEY(incident_id,recovery_revision)
) STRICT;
CREATE TABLE worker_job_faults (
 job_id INTEGER NOT NULL REFERENCES evaluation_jobs(id),
 failure_no INTEGER NOT NULL,
 reason TEXT NOT NULL,
 failed_at TEXT NOT NULL,
 PRIMARY KEY(job_id,failure_no)
) STRICT;
CREATE TABLE worker_deadline_faults (
 job_id INTEGER PRIMARY KEY REFERENCES worker_deadlines(job_id),
 failures INTEGER NOT NULL CHECK(failures>0),
 reason TEXT NOT NULL,
 retry_at TEXT NOT NULL,
 failed_at TEXT NOT NULL,
 resolved_at TEXT
) STRICT;
CREATE TABLE worker_episode_faults (
 incident_id INTEGER PRIMARY KEY REFERENCES worker_incidents(id),
 failures INTEGER NOT NULL CHECK(failures>0),
 reason TEXT NOT NULL,
 retry_at TEXT NOT NULL,
 failed_at TEXT NOT NULL,
 resolved_at TEXT
) STRICT;
CREATE TABLE worker_fanout_retries (
 job_id INTEGER NOT NULL REFERENCES worker_fanout(job_id),
 previous_fence INTEGER NOT NULL,
 actor TEXT NOT NULL,
 requested_at TEXT NOT NULL,
 PRIMARY KEY(job_id,previous_fence)
) STRICT;
PRAGMA user_version=5;
