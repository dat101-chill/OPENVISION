//! Phase 1A. The deterministic decision and admission share one write transaction.
//! Only IDs, hashes and source references survive. No prompt or model text in this queue.
use super::*;
use crate::verifier::{AuthorityStamp, ReviewSnapshot};
use authority::{POLICY, SERVICE};
use chrono::TimeDelta;
use sha2::{Digest, Sha256};
#[path = "review_commands.rs"]
mod review_commands;
#[path = "review_leases.rs"]
mod review_leases;
pub use review_leases::{ReviewDelay, ReviewLease};

type ResultOf<T> = Result<T, StoreError>;
const BATCH: usize = 16;

fn add(now: DateTime<Utc>, seconds: i64) -> ResultOf<DateTime<Utc>> {
    now.checked_add_signed(TimeDelta::seconds(seconds))
        .ok_or_else(|| StoreError::Invalid("review time".into()))
}
fn digest(bytes: &[u8]) -> String {
    Sha256::digest(bytes)
        .iter()
        .map(|b| format!("{b:02x}"))
        .collect()
}
fn enabled(c: &Connection, p: &str) -> ResultOf<bool> {
    Ok(c.query_row(
        "SELECT EXISTS(SELECT 1 FROM review_config WHERE project_id=?1 AND enabled=1)",
        [p],
        |r| r.get(0),
    )?)
}
fn service(scope: &Scope) -> ResultOf<()> {
    if scope.actor() != SERVICE || !scope.has_read() {
        return Err(StoreError::Forbidden);
    }
    Ok(())
}
/// The synthetic ledger is authoritative. Do not accept an old cutoff as
/// current after the host clock steps backwards over an observed event.
pub(super) fn clock_behind(c: &Connection, p: &str, now: DateTime<Utc>) -> ResultOf<bool> {
    Ok(c.query_row(
        "SELECT EXISTS(SELECT 1 FROM events WHERE project_id=?1 AND observed_at>?2)",
        params![p, iso(now)],
        |r| r.get(0),
    )?)
}
fn changed(n: usize) -> ResultOf<()> {
    if n == 1 {
        Ok(())
    } else {
        Err(StoreError::Conflict)
    }
}

fn audit(
    c: &Connection,
    id: i64,
    actor: &str,
    from: Option<&str>,
    why: &str,
    now: DateTime<Utc>,
) -> ResultOf<()> {
    changed(c.execute("INSERT INTO workflow_audit(trace_id,project_id,subject_id,actor,service_id,owner_epoch,generation,
      object_kind,object_id,fence,from_status,to_status,reason_code,at,version)
      SELECT 'review-'||id,project_id,subject_id,?2,service_id,owner_epoch,generation,'review',id,fence,?3,status,?4,?5,version
      FROM semantic_reviews WHERE id=?1",params![id,actor,from,why,iso(now)])?)
}

fn skip(c: &Connection, job: i64, project: &str, why: &str, now: DateTime<Utc>) -> ResultOf<()> {
    c.execute("INSERT INTO workflow_audit(trace_id,project_id,actor,service_id,object_kind,object_id,reason_code,at)
        VALUES('job-'||?1,?2,?3,?3,'review_gate',?1,?4,?5)", params![job,project,SERVICE,why,iso(now)])?;
    Ok(())
}

struct Row {
    id: i64,
    project: String,
    goal: String,
    subject: String,
    version: i64,
    generation: i64,
    status: String,
    hash: String,
    facts: String,
    expires: DateTime<Utc>,
    created: DateTime<Utc>,
    origin: i64,
    owner_epoch: i64,
    vector: String,
    service: String,
    policy: String,
    pipeline: String,
    refs: String,
    fence: i64,
    failures: i64,
    deferrals: i64,
}
impl Row {
    fn load(c: &Connection, id: i64) -> ResultOf<Self> {
        let mut stmt = c.prepare_cached("SELECT * FROM semantic_reviews WHERE id=?1")?;
        let mut rows = stmt.query([id])?;
        let r = rows.next()?.ok_or(StoreError::NotFound)?;
        Ok(Self {
            id,
            project: r.get("project_id")?,
            goal: r.get("goal_id")?,
            subject: r.get("subject_id")?,
            version: r.get("version")?,
            generation: r.get("generation")?,
            status: r.get("status")?,
            hash: r.get("snapshot_hash")?,
            facts: r.get("facts_hash")?,
            expires: dt(&r.get::<_, String>("expires_at")?)?,
            created: dt(&r.get::<_, String>("created_at")?)?,
            origin: r.get("origin_job_id")?,
            owner_epoch: r.get("owner_epoch")?,
            vector: r.get("grant_vector")?,
            service: r.get("service_id")?,
            policy: r.get("policy_version")?,
            pipeline: r.get("pipeline_version")?,
            refs: r.get("evidence_refs")?,
            fence: r.get("fence")?,
            failures: r.get("failures")?,
            deferrals: r.get("deferrals")?,
        })
    }

    // Compare persisted authority before retrieval, including regrants under the same name.
    fn stamp(&self, c: &Connection) -> ResultOf<AuthorityStamp> {
        let a = authority::resolve(c, &self.project, &self.goal)?;
        if a.subject() != self.subject
            || self.service != SERVICE
            || self.owner_epoch != a.owner_epoch() as i64
            || self.vector != serde_json::to_string(a.grants())?
        {
            return Err(StoreError::Forbidden);
        }
        Ok(a)
    }
    fn current(
        &self,
        c: &Connection,
        now: DateTime<Utc>,
    ) -> ResultOf<(AuthorityStamp, ReviewSnapshot)> {
        let a = self.stamp(c)?;
        if clock_behind(c, &self.project, now)? {
            return Err(StoreError::Conflict);
        }
        let s = authority::snapshot_in(c, &self.project, &self.goal, now, a.clone())?;
        if self.created > now
            || self.policy != POLICY
            || self.pipeline != authority::runtime_mode(c, &self.project)?.pipeline()
            || self.hash != s.hash()
            || self.facts != s.facts_hash()
            || self.refs != serde_json::to_string(s.refs())?
        {
            return Err(StoreError::Conflict);
        }
        Ok((a, s))
    }

    fn stop(
        &self,
        c: &Connection,
        status: &str,
        why: &str,
        actor: &str,
        now: DateTime<Utc>,
    ) -> ResultOf<()> {
        changed(c.execute(
            "UPDATE semantic_reviews SET status=?1,reason=?2,version=version+1,fence=fence+1,
            lease_owner=NULL,lease_until=NULL,request_id=NULL,retry_at=NULL,
            cancelled_at=CASE WHEN ?1='cancelled' THEN ?3 END
            WHERE id=?4 AND version=?5 AND status=?6 AND fence=?7",
            params![
                status,
                why,
                iso(now),
                self.id,
                self.version,
                self.status,
                self.fence
            ],
        )?)?;
        audit(c, self.id, actor, Some(&self.status), why, now)
    }
}

struct Need<'a> {
    project: &'a str,
    goal: &'a str,
    origin: i64,
    trigger: &'a str,
    stamp: &'a AuthorityStamp,
    snapshot: &'a ReviewSnapshot,
}
impl Need<'_> {
    fn insert(&self, c: &Connection, generation: i64, now: DateTime<Utc>) -> ResultOf<i64> {
        let p = self.project;
        // A new grant vector invalidates authority, not the age of the need.
        // Only an explicit owner retry may buy a fresh budget for the same facts.
        let prior: Option<(i64, String, i64, i64)> = if generation == 0 {
            c.query_row(
                "SELECT id,expires_at,failures,deferrals FROM semantic_reviews
               WHERE project_id=?1 AND goal_id=?2 AND subject_id=?3 AND facts_hash=?4
               ORDER BY id DESC LIMIT 1",
                params![
                    p,
                    self.goal,
                    self.stamp.subject(),
                    self.snapshot.facts_hash()
                ],
                |r| Ok((r.get(0)?, r.get(1)?, r.get(2)?, r.get(3)?)),
            )
            .optional()?
        } else {
            None
        };
        let (expires, failures, deferrals) = match prior {
            Some((id, ts, failures, deferrals)) => {
                let expiry = dt(&ts)?;
                if now >= expiry || failures >= 3 || deferrals >= 5 {
                    skip(c, self.origin, p, "automatic_budget_exhausted", now)?;
                    return Ok(id);
                }
                (expiry, failures, deferrals)
            }
            None => (add(now, 900)?, 0, 0),
        };
        // Do not leapfrog older, admissible waiters on a newly freed host slot.
        let (project,host,wait,all_wait,older):(i64,i64,i64,i64,bool)=c.query_row(
          "WITH active AS (SELECT project_id FROM semantic_reviews WHERE status IN ('pending','running')),
                waiting AS (SELECT project_id FROM semantic_reviews WHERE status='waiting_capacity')
           SELECT (SELECT count(*) FROM active WHERE project_id=?1),(SELECT count(*) FROM active),
                  (SELECT count(*) FROM waiting WHERE project_id=?1),(SELECT count(*) FROM waiting),
                  EXISTS(SELECT 1 FROM waiting w WHERE (SELECT count(*) FROM active a WHERE a.project_id=w.project_id)<128)",
          [p],|r| Ok((r.get(0)?,r.get(1)?,r.get(2)?,r.get(3)?,r.get(4)?)))?;
        let (status, why) = if project < 128 && host < 256 && !older {
            ("pending", "review_requested")
        } else if wait < 256 && all_wait < 512 {
            ("waiting_capacity", "review_saturated")
        } else {
            ("clarify", "waiting_limit_reached")
        };
        let retry = match status {
            "pending" => Some(iso(now)),
            "waiting_capacity" => Some(iso(add(now, 30)?.min(expires))),
            _ => None,
        };
        let s = self.snapshot;
        let a = self.stamp;
        c.execute("INSERT INTO semantic_reviews(origin_job_id,trigger_kind,project_id,goal_id,goal_revision,subject_id,
           owner_epoch,service_id,grant_vector,generation,snapshot_hash,facts_hash,policy_version,pipeline_version,
           evidence_refs,status,retry_at,created_at,expires_at,reason,failures,deferrals)
           VALUES(?1,?2,?3,?4,?5,?6,?7,?8,?9,?10,?11,?12,?13,?14,?15,?16,?17,?18,?19,?20,?21,?22)",
           params![self.origin,self.trigger,p,self.goal,s.refs()[0].revision as i64,a.subject(),a.owner_epoch() as i64,
           SERVICE,serde_json::to_string(a.grants())?,generation,s.hash(),s.facts_hash(),POLICY,authority::runtime_mode(c,p)?.pipeline(),
           serde_json::to_string(s.refs())?,status,retry,iso(now),iso(expires),why,failures,deferrals])?;
        let id = c.last_insert_rowid();
        audit(
            c,
            id,
            if self.trigger == "owner" {
                a.subject()
            } else {
                SERVICE
            },
            None,
            why,
            now,
        )?;
        Ok(id)
    }
}

fn supersede(
    c: &Connection,
    p: &str,
    g: &str,
    keep: Option<&str>,
    now: DateTime<Utc>,
) -> ResultOf<()> {
    let mut stmt = c.prepare_cached(
        "SELECT id FROM semantic_reviews WHERE project_id=?1 AND goal_id=?2
         AND status IN ('pending','running','waiting_capacity') AND snapshot_hash IS NOT ?3",
    )?;
    let ids = stmt
        .query_map(params![p, g, keep], |r| r.get(0))?
        .collect::<Result<Vec<i64>, _>>()?;
    for id in ids {
        let row = Row::load(c, id)?;
        if row.expires <= now {
            row.stop(c, "expired", "review_expired", SERVICE, now)?;
        } else {
            row.stop(c, "superseded", "snapshot_changed_or_stale", SERVICE, now)?;
        }
    }
    Ok(())
}

/// Called within the admin transaction. Release only invalidated live leases,
/// including waiting work. The set is capped at 128 active + 256 waiting per project.
pub(super) fn invalidate_grants(c: &Connection, p: &str, now: DateTime<Utc>) -> ResultOf<()> {
    let mut q = c.prepare(
        "SELECT id FROM semantic_reviews WHERE project_id=?1
        AND status IN ('pending','running','waiting_capacity')",
    )?;
    let ids = q
        .query_map([p], |r| r.get(0))?
        .collect::<Result<Vec<i64>, _>>()?;
    for id in ids {
        let row = Row::load(c, id)?;
        if row.expires <= now {
            row.stop(c, "expired", "review_expired", SERVICE, now)?;
        } else {
            match row.stamp(c) {
                Err(StoreError::Forbidden) => {
                    row.stop(c, "superseded", "authority_changed", SERVICE, now)?
                }
                Err(e) => return Err(e),
                Ok(_) => {}
            }
        }
    }
    Ok(())
}

pub(super) fn evaluate(
    c: &Connection,
    job: i64,
    p: &str,
    g: &str,
    trigger: &str,
    now: DateTime<Utc>,
) -> ResultOf<()> {
    if !enabled(c, p)? {
        return Ok(());
    }
    if clock_behind(c, p, now)? {
        c.execute(
            "UPDATE review_config SET backfill_cursor='',backfill_done=0 WHERE project_id=?1",
            [p],
        )?;
        return skip(c, job, p, "clock_behind_ledger", now);
    }
    let stamp = match authority::resolve(c, p, g) {
        Ok(a) => a,
        Err(StoreError::Forbidden) => {
            supersede(c, p, g, None, now)?;
            return skip(c, job, p, "authority_unavailable", now);
        }
        Err(e) => return Err(e),
    };
    let ctx = DataStore::context_in(c, p, g, now)?;
    let Payload::Goal {
        note,
        candidates,
        required_artifact,
        ..
    } = &ctx.goal.payload
    else {
        return Err(StoreError::Conflict);
    };
    if required_artifact.is_some()
        || !ctx.candidate_builds.iter().any(|b| {
            matches!(
                b.payload,
                Payload::Build {
                    status: BuildStatus::Failed
                }
            )
        })
    {
        return supersede(c, p, g, None, now);
    }
    let reason =
        if note.len() > 600 || candidates.len() > 8 || candidates.iter().any(|a| a.len() > 64) {
            Some("context_too_large")
        } else if note.trim().is_empty() {
            Some("empty_note")
        } else if !ctx.missing_candidates.is_empty() {
            Some("missing_build")
        } else {
            None
        };
    if let Some(reason) = reason {
        supersede(c, p, g, None, now)?;
        return skip(c, job, p, reason, now);
    }
    let snap = authority::snapshot_in(c, p, g, now, stamp.clone())?;
    supersede(c, p, g, Some(snap.hash()), now)?;
    let seen:bool=c.query_row("SELECT EXISTS(SELECT 1 FROM semantic_reviews WHERE project_id=?1 AND goal_id=?2 AND subject_id=?3
       AND (snapshot_hash=?4 OR (facts_hash=?5 AND status IN ('expired','quarantined')))) OR EXISTS(
       SELECT 1 FROM review_cancel_markers WHERE project_id=?1 AND goal_id=?2 AND subject_id=?3 AND facts_hash=?5)",
       params![p,g,stamp.subject(),snap.hash(),snap.facts_hash()],|r|r.get(0))?;
    if !seen {
        Need {
            project: p,
            goal: g,
            origin: job,
            trigger,
            stamp: &stamp,
            snapshot: &snap,
        }
        .insert(c, 0, now)?;
    }
    Ok(())
}
