-- Existing v6 projects remain stub-only. A fresh lab binds its runtime permanently.
ALTER TABLE review_config ADD COLUMN runtime_mode TEXT NOT NULL DEFAULT 'stub'
 CHECK(runtime_mode IN ('stub','fake'));
CREATE TRIGGER review_runtime_immutable BEFORE UPDATE OF runtime_mode ON review_config
 WHEN NEW.runtime_mode!=OLD.runtime_mode BEGIN SELECT RAISE(ABORT,'runtime_mode_immutable'); END;
PRAGMA user_version=7;
