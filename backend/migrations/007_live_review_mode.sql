-- Preserve all v7 configurations; the mode remains immutable. No existing
-- project is enabled or switched to live as part of migration.
DROP TRIGGER review_runtime_immutable;
ALTER TABLE review_config RENAME TO review_config_v7;
CREATE TABLE review_config (
 legacy_shared INTEGER NOT NULL DEFAULT 0 CHECK(legacy_shared IN (0,1)),
 project_id TEXT PRIMARY KEY REFERENCES projects(id), enabled INTEGER NOT NULL CHECK(enabled IN (0,1)),
 backfill_cursor TEXT NOT NULL DEFAULT '', backfill_done INTEGER NOT NULL DEFAULT 0 CHECK(backfill_done IN (0,1)),
 runtime_mode TEXT NOT NULL DEFAULT 'stub' CHECK(runtime_mode IN ('stub','fake','live-4b'))
) STRICT;
INSERT INTO review_config(legacy_shared,project_id,enabled,backfill_cursor,backfill_done,runtime_mode)
 SELECT legacy_shared,project_id,enabled,backfill_cursor,backfill_done,runtime_mode FROM review_config_v7;
DROP TABLE review_config_v7;
CREATE TRIGGER review_runtime_immutable BEFORE UPDATE OF runtime_mode ON review_config
 WHEN NEW.runtime_mode!=OLD.runtime_mode BEGIN SELECT RAISE(ABORT,'runtime_mode_immutable'); END;
PRAGMA user_version=8;
