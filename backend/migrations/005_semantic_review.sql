-- Phase 1A. No activation or owner grants during upgrade. Seed explicitly in the lab.
CREATE TABLE review_config (
 legacy_shared INTEGER NOT NULL DEFAULT 0 CHECK(legacy_shared IN (0,1)),
 project_id TEXT PRIMARY KEY REFERENCES projects(id), enabled INTEGER NOT NULL CHECK(enabled IN (0,1)),
 backfill_cursor TEXT NOT NULL DEFAULT '', backfill_done INTEGER NOT NULL DEFAULT 0 CHECK(backfill_done IN (0,1))
) STRICT;
CREATE TABLE owner_bindings (
 project_id TEXT NOT NULL REFERENCES projects(id), goal_id TEXT NOT NULL DEFAULT '',
 subject_id TEXT NOT NULL, owner_epoch INTEGER NOT NULL CHECK(owner_epoch>0),
 enabled INTEGER NOT NULL CHECK(enabled IN (0,1)), updated_at TEXT NOT NULL,
 PRIMARY KEY(project_id,goal_id)
) STRICT;
CREATE TABLE project_grants (
 project_id TEXT NOT NULL REFERENCES projects(id), grantee TEXT NOT NULL,
 capability TEXT NOT NULL, resource TEXT NOT NULL, enabled INTEGER NOT NULL CHECK(enabled IN (0,1)),
 epoch INTEGER NOT NULL CHECK(epoch>0), updated_at TEXT NOT NULL,
 PRIMARY KEY(project_id,grantee,capability,resource)
) STRICT;
-- Epoch must increase even revoke+regrant of the same named capability. Retain tombstones.
CREATE TRIGGER owner_epoch_guard BEFORE UPDATE ON owner_bindings WHEN NEW.owner_epoch!=OLD.owner_epoch+1 OR NEW.project_id!=OLD.project_id OR NEW.goal_id!=OLD.goal_id BEGIN SELECT RAISE(ABORT,'owner_epoch_or_identity'); END;
CREATE TRIGGER owner_delete_guard BEFORE DELETE ON owner_bindings BEGIN SELECT RAISE(ABORT,'disable_owner_instead'); END;
CREATE TRIGGER grant_epoch_guard BEFORE UPDATE ON project_grants WHEN NEW.epoch!=OLD.epoch+1 OR NEW.project_id!=OLD.project_id OR NEW.grantee!=OLD.grantee OR NEW.capability!=OLD.capability OR NEW.resource!=OLD.resource BEGIN SELECT RAISE(ABORT,'grant_epoch_or_identity'); END;
CREATE TRIGGER grant_delete_guard BEFORE DELETE ON project_grants BEGIN SELECT RAISE(ABORT,'revoke_grant_instead'); END;
CREATE TABLE semantic_reviews (
 id INTEGER PRIMARY KEY AUTOINCREMENT,
 origin_job_id INTEGER NOT NULL REFERENCES evaluation_jobs(id),
 trigger_kind TEXT NOT NULL CHECK(trigger_kind IN ('event','timer','backfill','owner')),
 project_id TEXT NOT NULL REFERENCES projects(id), goal_id TEXT NOT NULL,
 goal_revision INTEGER NOT NULL CHECK(goal_revision>0), subject_id TEXT NOT NULL,
 owner_epoch INTEGER NOT NULL CHECK(owner_epoch>0), service_id TEXT NOT NULL CHECK(service_id!=subject_id),
 grant_vector TEXT NOT NULL CHECK(json_valid(grant_vector) AND json_type(grant_vector)='array'),
 generation INTEGER NOT NULL DEFAULT 0 CHECK(generation>=0),
 snapshot_hash TEXT NOT NULL CHECK(length(snapshot_hash)=64 AND snapshot_hash NOT GLOB '*[^0-9a-f]*'),
 facts_hash TEXT NOT NULL CHECK(length(facts_hash)=64 AND facts_hash NOT GLOB '*[^0-9a-f]*'),
 policy_version TEXT NOT NULL, pipeline_version TEXT NOT NULL,
 evidence_refs TEXT NOT NULL CHECK(json_valid(evidence_refs) AND json_type(evidence_refs)='array'),
 stage TEXT NOT NULL DEFAULT 'fast' CHECK(stage IN ('fast','review')),
 status TEXT NOT NULL CHECK(status IN ('waiting_capacity','pending','running','completed','clarify','superseded','cancelled','expired','quarantined')),
 version INTEGER NOT NULL DEFAULT 1 CHECK(version>0), request_id TEXT UNIQUE,
 fence INTEGER NOT NULL DEFAULT 0 CHECK(fence>=0), lease_owner TEXT, lease_until TEXT,
 failures INTEGER NOT NULL DEFAULT 0 CHECK(failures BETWEEN 0 AND 3),
 deferrals INTEGER NOT NULL DEFAULT 0 CHECK(deferrals BETWEEN 0 AND 5), retry_at TEXT,
 created_at TEXT NOT NULL, expires_at TEXT NOT NULL CHECK(expires_at>created_at), cancelled_at TEXT,
 reason TEXT,
 CHECK((status='running' AND request_id IS NOT NULL AND lease_owner IS NOT NULL AND lease_until IS NOT NULL AND retry_at IS NULL) OR (status!='running' AND request_id IS NULL AND lease_owner IS NULL AND lease_until IS NULL)),
 CHECK((status IN ('waiting_capacity','pending') AND retry_at IS NOT NULL) OR (status NOT IN ('waiting_capacity','pending') AND retry_at IS NULL)),
 CHECK((status='cancelled')=(cancelled_at IS NOT NULL)),
 UNIQUE(project_id,goal_id,goal_revision,subject_id,snapshot_hash,policy_version,pipeline_version,generation)
) STRICT;
CREATE UNIQUE INDEX review_one_live ON semantic_reviews(project_id,goal_id,subject_id,pipeline_version) WHERE status IN ('waiting_capacity','pending','running');
CREATE INDEX review_cards_by_owner ON semantic_reviews(project_id,subject_id,id);
CREATE INDEX review_facts ON semantic_reviews(project_id,goal_id,subject_id,facts_hash);
CREATE INDEX review_ready ON semantic_reviews(project_id,status,retry_at,id);
CREATE INDEX review_reap ON semantic_reviews(lease_until,id) WHERE status='running';
CREATE INDEX review_expiry ON semantic_reviews(expires_at,id) WHERE status IN ('waiting_capacity','pending','running');
CREATE TRIGGER review_origin_scope BEFORE INSERT ON semantic_reviews WHEN NOT EXISTS(SELECT 1 FROM evaluation_jobs j JOIN events e USING(source_id,event_id) WHERE j.id=NEW.origin_job_id AND e.project_id=NEW.project_id) BEGIN SELECT RAISE(ABORT,'origin_project_mismatch'); END;
-- Counter limit as defense-in-depth. When full, the application must create a waiting row.
CREATE TRIGGER review_capacity_insert BEFORE INSERT ON semantic_reviews WHEN NEW.status IN ('pending','running') AND ((SELECT COUNT(*) FROM semantic_reviews WHERE status IN ('pending','running') AND project_id=NEW.project_id)>=128 OR (SELECT COUNT(*) FROM semantic_reviews WHERE status IN ('pending','running'))>=256) BEGIN SELECT RAISE(ABORT,'review_capacity'); END;
CREATE TRIGGER review_capacity_update BEFORE UPDATE OF status ON semantic_reviews WHEN NEW.status IN ('pending','running') AND OLD.status NOT IN ('pending','running') AND ((SELECT COUNT(*) FROM semantic_reviews WHERE status IN ('pending','running') AND project_id=NEW.project_id)>=128 OR (SELECT COUNT(*) FROM semantic_reviews WHERE status IN ('pending','running'))>=256) BEGIN SELECT RAISE(ABORT,'review_capacity'); END;
-- Identity is immutable for each review. Version/fence changes and transition legality
-- still require application CAS and audit; these SQL guards are not an authority check.
CREATE TRIGGER review_identity_guard BEFORE UPDATE ON semantic_reviews WHEN NEW.id!=OLD.id OR NEW.project_id!=OLD.project_id OR NEW.goal_id!=OLD.goal_id OR NEW.goal_revision!=OLD.goal_revision OR NEW.subject_id!=OLD.subject_id OR NEW.owner_epoch!=OLD.owner_epoch OR NEW.service_id!=OLD.service_id OR NEW.grant_vector!=OLD.grant_vector OR NEW.generation!=OLD.generation OR NEW.snapshot_hash!=OLD.snapshot_hash OR NEW.facts_hash!=OLD.facts_hash OR NEW.policy_version!=OLD.policy_version OR NEW.pipeline_version!=OLD.pipeline_version OR NEW.evidence_refs!=OLD.evidence_refs OR NEW.origin_job_id!=OLD.origin_job_id OR NEW.trigger_kind!=OLD.trigger_kind OR NEW.created_at!=OLD.created_at OR NEW.expires_at!=OLD.expires_at OR NEW.version!=OLD.version+1 OR NEW.fence<OLD.fence BEGIN SELECT RAISE(ABORT,'review_identity_or_version'); END;
CREATE TRIGGER review_terminal_guard BEFORE UPDATE ON semantic_reviews WHEN OLD.status IN ('completed','clarify','superseded','cancelled','expired','quarantined') BEGIN SELECT RAISE(ABORT,'terminal_review_immutable'); END;
-- Never reuse a request identity across cancelled/expired leases or stages.
CREATE TABLE review_request_ledger (
 review_id INTEGER NOT NULL REFERENCES semantic_reviews(id), fence INTEGER NOT NULL CHECK(fence>0),
 stage TEXT NOT NULL CHECK(stage IN ('fast','review')), request_id TEXT NOT NULL UNIQUE,
 created_at TEXT NOT NULL, PRIMARY KEY(review_id,fence,stage), UNIQUE(review_id,fence,stage,request_id)
) STRICT;
CREATE TABLE semantic_results (
 review_id INTEGER NOT NULL REFERENCES semantic_reviews(id),stage TEXT NOT NULL CHECK(stage IN ('fast','review')),
 fence INTEGER NOT NULL CHECK(fence>0),request_id TEXT NOT NULL UNIQUE,model TEXT NOT NULL,quant TEXT NOT NULL,prompt_hash TEXT NOT NULL,
 candidate TEXT,cited_refs TEXT NOT NULL CHECK(json_valid(cited_refs) AND json_type(cited_refs)='array'),
 proof TEXT NOT NULL CHECK(proof IN ('verified','rejected','unknown')),reason TEXT NOT NULL,
 elapsed_ms INTEGER NOT NULL CHECK(elapsed_ms>=0),verified_at TEXT NOT NULL,
 CHECK(proof!='verified' OR candidate IS NOT NULL),PRIMARY KEY(review_id,stage),
 FOREIGN KEY(review_id,fence,stage,request_id) REFERENCES review_request_ledger(review_id,fence,stage,request_id)
) STRICT;
CREATE TABLE workflow_audit (
 id INTEGER PRIMARY KEY AUTOINCREMENT,trace_id TEXT NOT NULL,project_id TEXT NOT NULL REFERENCES projects(id),subject_id TEXT,actor TEXT NOT NULL,service_id TEXT,owner_epoch INTEGER,generation INTEGER,
 object_kind TEXT NOT NULL,object_id INTEGER, fence INTEGER,from_status TEXT,to_status TEXT,reason_code TEXT NOT NULL,at TEXT NOT NULL,version INTEGER,evidence_ref TEXT CHECK(evidence_ref IS NULL OR json_valid(evidence_ref))
) STRICT;
CREATE TABLE request_receipts (
 project_id TEXT NOT NULL REFERENCES projects(id),actor TEXT NOT NULL,operation TEXT NOT NULL,idempotency_key TEXT NOT NULL,
 body_digest TEXT NOT NULL CHECK(length(body_digest)=64 AND body_digest NOT GLOB '*[^0-9a-f]*'),
 resource_id INTEGER NOT NULL,result_code INTEGER NOT NULL,at TEXT NOT NULL,
 PRIMARY KEY(project_id,actor,operation,idempotency_key)
) STRICT;
CREATE TABLE review_cancel_markers (
 project_id TEXT NOT NULL REFERENCES projects(id),subject_id TEXT NOT NULL,goal_id TEXT NOT NULL,facts_hash TEXT NOT NULL,
 last_cancelled_review INTEGER NOT NULL REFERENCES semantic_reviews(id),at TEXT NOT NULL,
 PRIMARY KEY(project_id,subject_id,goal_id,facts_hash)
) STRICT;
-- Live admission overflow has a terminal clarify card, never an unbounded waiting list.
CREATE TRIGGER review_wait_limit BEFORE INSERT ON semantic_reviews
 WHEN NEW.status='waiting_capacity' AND (
 (SELECT COUNT(*) FROM semantic_reviews WHERE status='waiting_capacity' AND project_id=NEW.project_id)>=256 OR
 (SELECT COUNT(*) FROM semantic_reviews WHERE status='waiting_capacity')>=512)
 BEGIN SELECT RAISE(ABORT,'review_wait_limit'); END;
CREATE TRIGGER review_transitions BEFORE UPDATE ON semantic_reviews
 WHEN NOT (
   (OLD.status='waiting_capacity' AND NEW.status IN ('waiting_capacity','pending')) OR
   (OLD.status='pending' AND NEW.status='running' AND NEW.fence=OLD.fence+1) OR
   (OLD.status='running' AND NEW.status IN ('pending','completed','clarify','quarantined')) OR
   (NEW.status IN ('expired','superseded','cancelled','quarantined') AND NEW.fence>OLD.fence)
 )
 BEGIN SELECT RAISE(ABORT,'illegal_review_transition'); END;
CREATE TABLE review_schedule(singleton INTEGER PRIMARY KEY CHECK(singleton=1),last_project_id TEXT,last_claim_project TEXT) STRICT;
INSERT INTO review_schedule(singleton,last_project_id) VALUES(1,NULL);
PRAGMA user_version=6;
