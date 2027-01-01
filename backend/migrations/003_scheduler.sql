-- Durable clock-triggered checks are distinct from event evaluations.
-- The original goal job is an evidence reference, not a new ingested event.
ALTER TABLE evaluation_jobs ADD COLUMN retry_at TEXT;
ALTER TABLE evaluation_jobs ADD COLUMN resource_deferrals INTEGER NOT NULL DEFAULT 0 CHECK(resource_deferrals>=0 AND resource_deferrals<=attempts);
CREATE TABLE worker_deadlines (
 job_id INTEGER PRIMARY KEY REFERENCES evaluation_jobs(id),
 due_at TEXT NOT NULL,
 evaluated_at TEXT,
 outcome TEXT CHECK(outcome IN ('committed','superseded')),
 evidence TEXT CHECK(evidence IS NULL OR json_valid(evidence)),
 CHECK((evaluated_at IS NULL AND outcome IS NULL AND evidence IS NULL) OR
       (evaluated_at IS NOT NULL AND outcome IS NOT NULL AND evidence IS NOT NULL))
) STRICT;
CREATE INDEX worker_deadlines_due ON worker_deadlines(due_at,job_id) WHERE evaluated_at IS NULL;
PRAGMA user_version=3;
