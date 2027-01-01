CREATE TABLE worker_decisions (
 job_id INTEGER PRIMARY KEY REFERENCES evaluation_jobs(id),
 outcome TEXT NOT NULL CHECK(outcome IN ('committed','superseded')),
 evidence TEXT NOT NULL CHECK(json_valid(evidence)),
 decided_at TEXT NOT NULL
) STRICT;
CREATE INDEX worker_jobs_claim ON evaluation_jobs(status,lease_until,created_at,id);
CREATE TABLE worker_incidents (
 id INTEGER PRIMARY KEY AUTOINCREMENT,
 project_id TEXT NOT NULL REFERENCES projects(id),
 goal_id TEXT NOT NULL,
 artifact TEXT NOT NULL,
 start_revision INTEGER NOT NULL,
 latest_revision INTEGER NOT NULL,
 state TEXT NOT NULL CHECK(state IN ('active','resolved','closed_scope')),
 evidence TEXT NOT NULL CHECK(json_valid(evidence)),
 updated_at TEXT NOT NULL
) STRICT;
CREATE UNIQUE INDEX worker_one_active ON worker_incidents(project_id,goal_id) WHERE state='active';
CREATE TABLE worker_outbox (
 id INTEGER PRIMARY KEY AUTOINCREMENT,
 incident_id INTEGER NOT NULL REFERENCES worker_incidents(id),
 job_id INTEGER NOT NULL REFERENCES evaluation_jobs(id),
 kind TEXT NOT NULL CHECK(kind IN ('alert','resolved','closed_scope')),
 created_at TEXT NOT NULL,
 attempts INTEGER NOT NULL DEFAULT 0 CHECK(attempts>=0),
 opened INTEGER NOT NULL DEFAULT 0 CHECK(opened IN (0,1)),
 UNIQUE(incident_id,kind)
) STRICT;
PRAGMA user_version=2;

