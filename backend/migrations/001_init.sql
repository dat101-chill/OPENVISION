CREATE TABLE sources (
 id TEXT PRIMARY KEY,
 label TEXT NOT NULL
) STRICT;
CREATE TABLE projects (id TEXT PRIMARY KEY) STRICT;
CREATE TABLE source_mappings (
 source_id TEXT NOT NULL REFERENCES sources(id),
 project_ref TEXT NOT NULL,
 project_id TEXT NOT NULL REFERENCES projects(id),
 kind TEXT NOT NULL CHECK(kind IN ('goal','build')),
 PRIMARY KEY(source_id,project_ref,kind),
 UNIQUE(project_id,kind)
) STRICT;
CREATE TABLE events (
 source_id TEXT NOT NULL REFERENCES sources(id),
 event_id TEXT NOT NULL,
 project_ref TEXT NOT NULL,
 project_id TEXT NOT NULL REFERENCES projects(id),
 kind TEXT NOT NULL CHECK(kind IN ('goal','build')),
 entity_id TEXT NOT NULL,
 revision INTEGER NOT NULL CHECK(revision > 0),
 occurred_at TEXT NOT NULL,
 observed_at TEXT NOT NULL,
 payload TEXT NOT NULL CHECK(json_valid(payload)),
 PRIMARY KEY(source_id,event_id),
 UNIQUE(source_id,project_id,kind,entity_id,revision),
 FOREIGN KEY(source_id,project_ref,kind) REFERENCES source_mappings(source_id,project_ref,kind)
) STRICT;
CREATE INDEX events_state ON events(project_id,kind,entity_id,revision DESC);
CREATE INDEX events_observed ON events(project_id,observed_at);
CREATE TABLE evaluation_jobs (
 id INTEGER PRIMARY KEY AUTOINCREMENT,
 source_id TEXT NOT NULL,
 event_id TEXT NOT NULL,
 status TEXT NOT NULL DEFAULT 'pending' CHECK(status IN ('pending','running','succeeded','failed')),
 attempts INTEGER NOT NULL DEFAULT 0 CHECK(attempts>=0),
 created_at TEXT NOT NULL,
 lease_until TEXT,
 UNIQUE(source_id,event_id),
 FOREIGN KEY(source_id,event_id) REFERENCES events(source_id,event_id)
) STRICT;
CREATE TABLE audit_log (
 id INTEGER PRIMARY KEY AUTOINCREMENT,
 actor TEXT NOT NULL,
 event_type TEXT NOT NULL,
 source_id TEXT NOT NULL,
 event_id TEXT NOT NULL,
 project_id TEXT NOT NULL,
 at TEXT NOT NULL,
 FOREIGN KEY(source_id,event_id) REFERENCES events(source_id,event_id)
) STRICT;
PRAGMA user_version=1;
