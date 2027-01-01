-- Local-only sink. A committed receipt means available in inbox, not OS push,
-- user-facing notification delivery, or user acknowledgement.
CREATE TABLE local_delivery_receipts (
 outbox_id INTEGER PRIMARY KEY REFERENCES worker_outbox(id),
 outcome TEXT NOT NULL CHECK(outcome IN ('published','suppressed')),
 verified_at TEXT NOT NULL,
 evidence TEXT NOT NULL CHECK(json_valid(evidence))
) STRICT;
CREATE TABLE local_inbox (
 incident_id INTEGER PRIMARY KEY REFERENCES worker_incidents(id),
 outbox_id INTEGER UNIQUE NOT NULL REFERENCES worker_outbox(id),
 published_at TEXT NOT NULL,
 opened_at TEXT
) STRICT;
PRAGMA user_version=4;
