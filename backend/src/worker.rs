//! Internal durable worker. No network, notification delivery, or autonomous write tools.
use super::*;
use chrono::TimeDelta;
use serde::{Deserialize, Serialize};
use serde_json::{Value, json};
use std::collections::HashSet;
const MAX_TRIES: i64 = 3;
const LEAD_MINUTES: i64 = 20;

#[derive(Debug, Clone, PartialEq, Eq, Serialize)]
pub struct WorkerGoal {
    pub goal: Fact,
    pub builds: Vec<Fact>,
    pub missing: Vec<String>,
}
#[derive(Debug, Clone, PartialEq, Eq, Serialize)]
struct Snapshot {
    trigger: Fact,
    trigger_current: bool,
    overflow: bool,
    goals: Vec<WorkerGoal>,
}
#[derive(Debug, Clone)]
pub struct JobLease {
    id: i64,
    attempt: i64,
    claimed_at: DateTime<Utc>,
    expires_at: DateTime<Utc>,
    snapshot: Snapshot,
}
impl JobLease {
    pub fn id(&self) -> i64 {
        self.id
    }
    pub fn remaining_ms(&self, now: DateTime<Utc>) -> u64 {
        (self.expires_at - now).num_milliseconds().max(0) as u64
    }
    pub fn goals(&self) -> &[WorkerGoal] {
        &self.snapshot.goals
    }
    pub fn project(&self) -> &str {
        &self.snapshot.trigger.project_id
    }
    pub fn trigger_current(&self) -> bool {
        self.snapshot.trigger_current
    }
}
#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Proposal {
    pub goal_id: String,
    pub candidate: Option<String>,
}
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum FinishResult {
    Committed,
    Superseded,
    LostLease,
    DeferredFault,
}
#[derive(Debug, Clone, Serialize)]
pub struct OutboxEntry {
    pub id: i64,
    pub incident_id: i64,
    pub kind: String,
    pub attempts: i64,
    pub opened: bool,
}
#[derive(Debug, Clone, Serialize)]
pub struct InboxEntry {
    pub incident_id: i64,
    pub outbox_id: i64,
    pub published_kind: String,
    pub live_state: String,
    pub published_at: String,
    pub opened_at: Option<String>,
    pub goal_id: String,
    pub artifact: String,
}
#[derive(Debug, Clone, Serialize)]
pub struct IncidentCard {
    pub id: i64,
    pub project_id: String,
    pub goal_id: String,
    pub artifact: String,
    pub state: String,
    pub evidence: Value,
}

pub(super) fn schedule_deadline(
    c: &Connection,
    job_id: i64,
    deadline: DateTime<Utc>,
) -> Result<(), StoreError> {
    let due = deadline
        .checked_sub_signed(TimeDelta::minutes(LEAD_MINUTES))
        .ok_or(StoreError::Invalid("deadline range".into()))?;
    // Round up to stored microsecond precision, not down.
    let due = if due.timestamp_subsec_nanos() % 1000 != 0 {
        due.checked_add_signed(TimeDelta::nanoseconds(
            (1000 - due.timestamp_subsec_nanos() % 1000) as i64,
        ))
        .ok_or(StoreError::Invalid("deadline range".into()))?
    } else {
        due
    };
    c.execute(
        "INSERT INTO worker_deadlines(job_id,due_at) VALUES(?1,?2)",
        params![job_id, iso(due)],
    )?;
    Ok(())
}

pub(super) fn backfill_deadlines(c: &Connection) -> Result<(), StoreError> {
    let rows = {
        let mut st=c.prepare("SELECT j.id,e.payload FROM evaluation_jobs j JOIN events e USING(source_id,event_id) WHERE e.kind='goal'")?;
        let it = st.query_map([], |r| Ok((r.get::<_, i64>(0)?, r.get::<_, String>(1)?)))?;
        it.collect::<Result<Vec<_>, _>>()?
    };
    for (id, raw) in rows {
        let Payload::Goal { deadline, .. } = serde_json::from_str::<Payload>(&raw)? else {
            return Err(StoreError::Invalid("invalid stored goal".into()));
        };
        schedule_deadline(c, id, deadline)?;
    }
    Ok(())
}

fn latest(
    c: &Connection,
    p: &str,
    k: &str,
    id: &str,
    ts: &str,
) -> Result<Option<Fact>, StoreError> {
    let x:Option<RowData>=c.query_row(&format!("SELECT {COLUMNS} FROM events WHERE project_id=?1 AND kind=?2 AND entity_id=?3 AND observed_at<=?4 AND occurred_at<=?4 ORDER BY revision DESC LIMIT 1"),params![p,k,id,ts],row).optional()?;
    x.as_ref().map(fact).transpose()
}
fn snapshot(c: &Connection, id: i64, now: DateTime<Utc>) -> Result<Snapshot, StoreError> {
    let ts = iso(now);
    let raw:RowData=c.query_row(&format!("SELECT {COLUMNS} FROM events WHERE (source_id,event_id)=(SELECT source_id,event_id FROM evaluation_jobs WHERE id=?1)"),[id],row)?;
    let trigger = fact(&raw)?;
    let trigger_current = latest(
        c,
        &trigger.project_id,
        trigger.payload.kind().name(),
        &trigger.entity_id,
        &ts,
    )?
    .as_ref()
        == Some(&trigger);
    // An old PASS is not current state, but may split an active failure episode.
    let historical_pass = matches!(
        trigger.payload,
        Payload::Build {
            status: BuildStatus::Passed
        }
    );
    if !trigger_current && !historical_pass {
        return Ok(Snapshot {
            trigger,
            trigger_current,
            overflow: false,
            goals: vec![],
        });
    }
    let all = if trigger.payload.kind() == Kind::Goal {
        vec![trigger.clone()]
    } else {
        let high: i64 = c.query_row("SELECT MAX(id) FROM evaluation_jobs", [], |r| r.get(0))?;
        fanout_members(c, &trigger, &ts, high, "")?
    };
    if all.len() > 64 {
        return Ok(Snapshot {
            trigger,
            trigger_current,
            overflow: true,
            goals: vec![],
        });
    }
    let goals = all
        .into_iter()
        .map(|g| goal_snapshot(c, g, &ts))
        .collect::<Result<Vec<_>, _>>()?;
    Ok(Snapshot {
        trigger,
        trigger_current,
        overflow: false,
        goals,
    })
}
// Membership is frozen by both time and the ingestion job high-water mark.
// Rank before candidate filtering so removed mappings cannot resurrect old goals.
fn fanout_members(
    c: &Connection,
    trigger: &Fact,
    cutoff: &str,
    high: i64,
    after: &str,
) -> Result<Vec<Fact>, StoreError> {
    let sql = format!(
        "WITH ranked AS (SELECT e.*, ROW_NUMBER() OVER(PARTITION BY e.entity_id ORDER BY e.revision DESC) rn FROM events e JOIN evaluation_jobs j USING(source_id,event_id) WHERE e.project_id=?1 AND e.kind='goal' AND e.occurred_at<=?2 AND e.observed_at<=?2 AND j.id<=?3 AND e.entity_id COLLATE BINARY>?4) SELECT {COLUMNS} FROM ranked WHERE rn=1 AND EXISTS(SELECT 1 FROM json_each(ranked.payload,'$.candidates') WHERE value=?5) ORDER BY entity_id COLLATE BINARY LIMIT 65"
    );
    let mut st = c.prepare(&sql)?;
    let rows = st.query_map(
        params![trigger.project_id, cutoff, high, after, trigger.entity_id],
        row,
    )?;
    rows.map(|r| fact(&r?)).collect()
}
fn goal_snapshot(c: &Connection, g: Fact, ts: &str) -> Result<WorkerGoal, StoreError> {
    let Payload::Goal { candidates, .. } = &g.payload else {
        return Err(StoreError::Invalid("invalid goal".into()));
    };
    let mut builds = Vec::new();
    let mut missing = Vec::new();
    for a in candidates {
        match latest(c, &g.project_id, "build", a, ts)? {
            Some(f) => builds.push(f),
            None => missing.push(a.clone()),
        }
    }
    Ok(WorkerGoal {
        goal: g,
        builds,
        missing,
    })
}
fn schedule_fanout(c: &Connection, id: i64, ts: &str) -> Result<(), StoreError> {
    let high: i64 = c.query_row("SELECT MAX(id) FROM evaluation_jobs", [], |r| r.get(0))?;
    c.execute(
        "INSERT INTO worker_fanout(job_id,cutoff,high_job_id,next_at) VALUES(?1,?2,?3,?2)",
        params![id, ts, high],
    )?;
    // The parent is excluded from ordinary claim/reap from this transaction onward.
    c.execute(
        "UPDATE evaluation_jobs SET status='pending',lease_until=NULL,retry_at=NULL WHERE id=?1",
        [id],
    )?;
    Ok(())
}
fn job_fault_class(e: &StoreError) -> Option<&'static str> {
    match e {
        StoreError::Invalid(_) => Some("invalid_stored_job"),
        StoreError::Json(_) => Some("invalid_stored_json"),
        StoreError::Time(_) => Some("invalid_stored_timestamp"),
        _ => None,
    }
}
#[derive(Debug, Clone)]
pub struct FanoutLease {
    job_id: i64,
    project: String,
    cutoff: String,
    high: i64,
    after: String,
    fence: i64,
    claimed_at: DateTime<Utc>,
    expires_at: DateTime<Utc>,
}
impl FanoutLease {
    pub fn job_id(&self) -> i64 {
        self.job_id
    }
}
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum FanoutResult {
    Advanced { processed: usize, done: bool },
    LostLease,
    DeferredFault,
}

fn require_worker(c: &Connection, scope: &Scope, project: &str) -> Result<(), StoreError> {
    require(scope, project)?;
    if !scope.is_worker() && authority::configured(c, project)? {
        return Err(StoreError::Forbidden);
    }
    Ok(())
}
fn require(scope: &Scope, project: &str) -> Result<(), StoreError> {
    if !scope.can_read(project) {
        return Err(StoreError::Forbidden);
    }
    valid_id(project)
}
#[derive(Debug, Clone, PartialEq, Eq, Serialize)]
pub struct WorkerFaultSummary {
    pub event_jobs: i64,
    pub fanouts: i64,
    pub deadlines: i64,
    pub episodes: i64,
}
impl WorkerFaultSummary {
    pub fn degraded(&self) -> bool {
        self.event_jobs + self.fanouts + self.deadlines + self.episodes > 0
    }
}
impl DataStore {
    /// A job is fenced by its monotonic attempt number, never by an untrusted model.
    /// Claim and snapshot are one immediate transaction. Dropping the lease leaves
    /// it recoverable after expiry. No model inference inside this transaction.
    pub fn claim_worker_job(
        &mut self,
        scope: &Scope,
        project: &str,
        now: DateTime<Utc>,
        lease_seconds: i64,
    ) -> Result<Option<JobLease>, StoreError> {
        require_worker(&self.conn, scope, project)?;
        if !(5..=300).contains(&lease_seconds) {
            return Err(StoreError::Invalid("lease duration 5..300s".into()));
        }
        let ts = iso(now);
        let until = iso(now
            .checked_add_signed(TimeDelta::seconds(lease_seconds))
            .ok_or(StoreError::Invalid("lease time".into()))?);
        let available: bool = self.conn.query_row("SELECT EXISTS(SELECT 1 FROM evaluation_jobs j JOIN events e USING(source_id,event_id) WHERE e.project_id=?1 AND j.created_at<=?2 AND NOT EXISTS(SELECT 1 FROM worker_fanout f WHERE f.job_id=j.id) AND ((j.status='pending' AND j.attempts-j.resource_deferrals<?3 AND (j.retry_at IS NULL OR j.retry_at<=?2)) OR (j.status='running' AND j.lease_until<=?2)))",params![project,ts,MAX_TRIES],|r|r.get(0))?;
        if !available {
            return Ok(None);
        }
        let tx = self
            .conn
            .transaction_with_behavior(TransactionBehavior::Immediate)?;
        require_worker(&tx, scope, project)?;
        tx.execute("UPDATE evaluation_jobs SET status='failed',lease_until=NULL WHERE status='running' AND lease_until<=?1 AND attempts-resource_deferrals>=?2 AND NOT EXISTS(SELECT 1 FROM worker_fanout f WHERE f.job_id=evaluation_jobs.id) AND EXISTS(SELECT 1 FROM events e WHERE e.source_id=evaluation_jobs.source_id AND e.event_id=evaluation_jobs.event_id AND e.project_id=?3)",params![ts,MAX_TRIES,project])?;
        for _ in 0..16 {
            let got:Option<(i64,i64)>=tx.query_row("SELECT j.id,j.attempts FROM evaluation_jobs j JOIN events e USING(source_id,event_id) WHERE e.project_id=?1 AND j.created_at<=?2 AND NOT EXISTS(SELECT 1 FROM worker_fanout f WHERE f.job_id=j.id) AND j.attempts-j.resource_deferrals<?3 AND ((j.status='pending' AND (j.retry_at IS NULL OR j.retry_at<=?2)) OR (j.status='running' AND j.lease_until<=?2)) ORDER BY j.id LIMIT 1",params![project,ts,MAX_TRIES],|r|Ok((r.get(0)?,r.get(1)?))).optional()?;
            let Some((id, attempt)) = got else {
                tx.commit()?;
                return Ok(None);
            };
            let snap = match snapshot(&tx, id, now) {
                Ok(s) => s,
                Err(e) => {
                    let Some(reason) = job_fault_class(&e) else {
                        return Err(e);
                    };
                    let failures: i64 = tx.query_row(
                        "SELECT attempts-resource_deferrals FROM evaluation_jobs WHERE id=?1",
                        [id],
                        |r| r.get(0),
                    )?;
                    tx.execute("INSERT INTO worker_job_faults(job_id,failure_no,reason,failed_at) VALUES(?1,?2,?3,?4)",params![id,attempt+1,reason,ts])?;
                    tx.execute("UPDATE evaluation_jobs SET attempts=attempts+1,status=?2,lease_until=NULL,retry_at=?3 WHERE id=?1",params![id,if failures+1>=MAX_TRIES{"failed"}else{"pending"},iso(now+TimeDelta::seconds(30))])?;
                    continue;
                }
            };
            if snap.overflow {
                schedule_fanout(&tx, id, &ts)?;
                continue;
            }

            tx.execute("UPDATE evaluation_jobs SET status='running',attempts=attempts+1,lease_until=?2,retry_at=NULL WHERE id=?1",params![id,until])?;
            tx.commit()?;
            return Ok(Some(JobLease {
                id,
                attempt: attempt + 1,
                claimed_at: now,
                expires_at: dt(&until)?,
                snapshot: snap,
            }));
        }
        tx.commit()?;
        Ok(None)
    }
    /// Internal, project-scoped operational status; no event payloads or secrets.
    pub fn worker_fault_summary(
        &self,
        scope: &Scope,
        project: &str,
    ) -> Result<WorkerFaultSummary, StoreError> {
        require_worker(&self.conn, scope, project)?;
        let (event_jobs,fanouts,deadlines,episodes)=self.conn.query_row("SELECT (SELECT COUNT(*) FROM evaluation_jobs j JOIN events e USING(source_id,event_id) WHERE e.project_id=?1 AND NOT EXISTS(SELECT 1 FROM worker_fanout f WHERE f.job_id=j.id) AND (j.status='failed' OR (j.status='pending' AND EXISTS(SELECT 1 FROM worker_job_faults f WHERE f.job_id=j.id)))), (SELECT COUNT(*) FROM worker_fanout f JOIN evaluation_jobs j ON j.id=f.job_id JOIN events e USING(source_id,event_id) WHERE e.project_id=?1 AND f.status!='succeeded' AND f.failures>0), (SELECT COUNT(*) FROM worker_deadline_faults f JOIN evaluation_jobs j ON j.id=f.job_id JOIN events e USING(source_id,event_id) WHERE e.project_id=?1 AND f.resolved_at IS NULL), (SELECT COUNT(*) FROM worker_episode_faults f JOIN worker_incidents i ON i.id=f.incident_id WHERE i.project_id=?1 AND f.resolved_at IS NULL)",[project],|r|Ok((r.get(0)?,r.get(1)?,r.get(2)?,r.get(3)?)))?;
        Ok(WorkerFaultSummary {
            event_jobs,
            fanouts,
            deadlines,
            episodes,
        })
    }
    /// Explicit local operator retry of an isolated continuation, after correcting its
    /// cause. No HTTP route; keep cursor, completed items and monotonic fence intact.
    pub fn retry_quarantined_fanout(
        &mut self,
        scope: &Scope,
        project: &str,
        job_id: i64,
        now: DateTime<Utc>,
    ) -> Result<bool, StoreError> {
        require_worker(&self.conn, scope, project)?;
        let ts = iso(now);
        let tx = self
            .conn
            .transaction_with_behavior(TransactionBehavior::Immediate)?;
        require_worker(&tx, scope, project)?;
        let prior:Option<i64>=tx.query_row("SELECT f.fence FROM worker_fanout f JOIN evaluation_jobs j ON j.id=f.job_id JOIN events e USING(source_id,event_id) WHERE f.job_id=?1 AND e.project_id=?2 AND f.status='failed' AND j.status='failed'",params![job_id,project],|r|r.get(0)).optional()?;
        let Some(fence) = prior else {
            tx.commit()?;
            return Ok(false);
        };
        tx.execute(
            "INSERT INTO worker_fanout_retries VALUES(?1,?2,?3,?4)",
            params![job_id, fence, scope.actor(), ts],
        )?;
        tx.execute("UPDATE worker_fanout SET status='pending',failures=0,lease_until=NULL,next_at=?2,reason='operator_retry' WHERE job_id=?1",params![job_id,ts])?;
        tx.execute("UPDATE evaluation_jobs SET status='pending',lease_until=NULL,retry_at=NULL WHERE id=?1",[job_id])?;
        tx.commit()?;
        Ok(true)
    }

    /// Claim one continuation, independent of normal event leases. The parent stays pending.
    pub fn claim_fanout_batch(
        &mut self,
        scope: &Scope,
        project: &str,
        now: DateTime<Utc>,
        lease_seconds: i64,
    ) -> Result<Option<FanoutLease>, StoreError> {
        require_worker(&self.conn, scope, project)?;
        if !(5..=300).contains(&lease_seconds) {
            return Err(StoreError::Invalid("fanout lease bounds".into()));
        }
        let ts = iso(now);
        let until = iso(now
            .checked_add_signed(TimeDelta::seconds(lease_seconds))
            .ok_or(StoreError::Invalid("fanout lease time".into()))?);
        let ready:bool=self.conn.query_row("SELECT EXISTS(SELECT 1 FROM worker_fanout f JOIN evaluation_jobs j ON j.id=f.job_id JOIN events e USING(source_id,event_id) WHERE e.project_id=?1 AND ((f.status='pending' AND f.next_at<=?2) OR (f.status='running' AND f.lease_until<=?2)))",params![project,ts],|r|r.get(0))?;
        if !ready {
            return Ok(None);
        }
        let tx = self
            .conn
            .transaction_with_behavior(TransactionBehavior::Immediate)?;
        require_worker(&tx, scope, project)?;
        // Expired in-flight batches consume failure budget, not successful batches.
        let expired = {
            let mut st=tx.prepare("SELECT f.job_id FROM worker_fanout f JOIN evaluation_jobs j ON j.id=f.job_id JOIN events e USING(source_id,event_id) WHERE e.project_id=?1 AND f.status='running' AND f.lease_until<=?2 ORDER BY f.lease_until,f.job_id LIMIT 64")?;
            let it = st.query_map(params![project, ts], |r| r.get::<_, i64>(0))?;
            it.collect::<Result<Vec<_>, _>>()?
        };
        for id in expired {
            tx.execute("UPDATE worker_fanout SET failures=failures+1,status=CASE WHEN failures+1>=3 THEN 'failed' ELSE 'pending' END,lease_until=NULL,next_at=?1,reason='lease_expired' WHERE job_id=?2",params![ts,id])?;
            tx.execute("UPDATE evaluation_jobs SET status='failed',lease_until=NULL WHERE id=?1 AND EXISTS(SELECT 1 FROM worker_fanout f WHERE f.job_id=?1 AND f.status='failed')",[id])?;
        }
        let row:Option<(i64,String,i64,String,i64)>=tx.query_row("SELECT f.job_id,f.cutoff,f.high_job_id,f.after_goal_id,f.fence FROM worker_fanout f JOIN evaluation_jobs j ON j.id=f.job_id JOIN events e USING(source_id,event_id) WHERE e.project_id=?1 AND f.status='pending' AND f.next_at<=?2 ORDER BY f.next_at,f.batch_no,f.job_id LIMIT 1",params![project,ts],|r|Ok((r.get(0)?,r.get(1)?,r.get(2)?,r.get(3)?,r.get(4)?))).optional()?;
        let Some((id, cutoff, high, after, fence)) = row else {
            tx.commit()?;
            return Ok(None);
        };
        tx.execute("UPDATE worker_fanout SET fence=fence+1,status='running',lease_until=?2 WHERE job_id=?1",params![id,until])?;
        tx.commit()?;
        Ok(Some(FanoutLease {
            job_id: id,
            project: project.into(),
            cutoff,
            high,
            after,
            fence: fence + 1,
            claimed_at: now,
            expires_at: dt(&until)?,
        }))
    }
    /// Process a single bounded membership page. Facts are refreshed at commit time,
    /// and membership, item rows, incidents/outbox and cursor commit together.
    pub fn advance_fanout_batch(
        &mut self,
        scope: &Scope,
        lease: &FanoutLease,
        now: DateTime<Utc>,
    ) -> Result<FanoutResult, StoreError> {
        require_worker(&self.conn, scope, &lease.project)?;
        if now < lease.claimed_at {
            return Err(StoreError::Invalid("fanout commit predates claim".into()));
        }
        if now >= lease.expires_at {
            return Ok(FanoutResult::LostLease);
        }
        let started = std::time::Instant::now();
        let elapsed_now = || {
            now.checked_add_signed(
                TimeDelta::from_std(started.elapsed())
                    .map_err(|_| StoreError::Invalid("fanout elapsed time".into()))?,
            )
            .ok_or(StoreError::Invalid("fanout elapsed time".into()))
        };
        let tx = self
            .conn
            .transaction_with_behavior(TransactionBehavior::Immediate)?;
        require_worker(&tx, scope, &lease.project)?;
        let effective_now = elapsed_now()?;
        if effective_now >= lease.expires_at {
            return Ok(FanoutResult::LostLease);
        }
        let ts = iso(effective_now);
        let valid:bool=tx.query_row("SELECT EXISTS(SELECT 1 FROM worker_fanout f JOIN evaluation_jobs j ON j.id=f.job_id JOIN events e USING(source_id,event_id) WHERE f.job_id=?1 AND f.status='running' AND f.fence=?2 AND f.after_goal_id=?3 AND f.lease_until>?4 AND e.project_id=?5 AND f.cutoff=?6 AND f.high_job_id=?7)",params![lease.job_id,lease.fence,lease.after,ts,lease.project,lease.cutoff,lease.high],|r|r.get(0))?;
        if !valid {
            tx.commit()?;
            return Ok(FanoutResult::LostLease);
        }
        let process = (|| -> Result<(usize, bool, String), StoreError> {
            let raw:RowData=tx.query_row(&format!("SELECT {COLUMNS} FROM events WHERE (source_id,event_id)=(SELECT source_id,event_id FROM evaluation_jobs WHERE id=?1)"),[lease.job_id],row)?;
            let trigger = fact(&raw)?;
            let members = fanout_members(&tx, &trigger, &lease.cutoff, lease.high, &lease.after)?;
            let done = members.len() <= 64;
            let mut after = lease.after.clone();
            let count = members.len().min(64);
            for member in members.into_iter().take(64) {
                after = member.entity_id.clone();
                let current = latest(&tx, &lease.project, "goal", &after, &ts)?;
                let (outcome, evidence) = match current {
                    Some(g) if matches!(&g.payload,Payload::Goal{candidates,..} if candidates.contains(&trigger.entity_id)) =>
                    {
                        let snap = goal_snapshot(&tx, g, &ts)?;
                        let result =
                            apply_goal(&tx, lease.job_id, &snap, effective_now, "event", None)?;
                        let outcome = result["outcome"]
                            .as_str()
                            .ok_or(StoreError::Invalid("missing fanout outcome".into()))?
                            .to_owned();
                        (
                            outcome,
                            json!({"membership_event":member.event_id,"goal_event":snap.goal.event_id,"goal_revision":snap.goal.revision,"builds":snap.builds.iter().map(|f|json!({"event_id":f.event_id,"revision":f.revision,"entity_id":f.entity_id})).collect::<Vec<_>>(),"incident_id":result.get("incident_id")}),
                        )
                    }
                    other => (
                        "out_of_scope".into(),
                        json!({"membership_event":member.event_id,"current_goal":other.map(|g|g.event_id)}),
                    ),
                };
                tx.execute("INSERT INTO worker_fanout_items(job_id,goal_id,outcome,evidence_ref) VALUES(?1,?2,?3,?4)",params![lease.job_id,after,outcome,serde_json::to_string(&evidence)?])?;
            }
            if done {
                let total: i64 = tx.query_row(
                    "SELECT COUNT(*) FROM worker_fanout_items WHERE job_id=?1",
                    [lease.job_id],
                    |r| r.get(0),
                )?;
                let is_current = latest(
                    &tx,
                    &trigger.project_id,
                    trigger.payload.kind().name(),
                    &trigger.entity_id,
                    &ts,
                )?
                .as_ref()
                    == Some(&trigger);
                tx.execute("INSERT INTO worker_decisions VALUES(?1,?2,?3,?4)",params![lease.job_id,if is_current{"committed"}else{"superseded"},serde_json::to_string(&json!({"fanout":true,"processed":total,"cutoff":lease.cutoff,"high_job_id":lease.high,"trigger":trigger}))?,ts])?;
                tx.execute("UPDATE evaluation_jobs SET status='succeeded',lease_until=NULL,retry_at=NULL WHERE id=?1",[lease.job_id])?;
            }
            tx.execute("UPDATE worker_fanout SET after_goal_id=?2,batch_no=batch_no+1,status=?3,lease_until=NULL,next_at=?4,failures=0,reason=NULL WHERE job_id=?1",params![lease.job_id,after,if done{"succeeded"}else{"pending"},iso(now)])?;
            Ok((count, done, after))
        })();
        match process {
            Ok((count, done, _)) => {
                if elapsed_now()? >= lease.expires_at {
                    tx.rollback()?;
                    return Ok(FanoutResult::LostLease);
                }
                tx.commit()?;
                Ok(FanoutResult::Advanced {
                    processed: count,
                    done,
                })
            }
            Err(e) => {
                // Never commit a partial page. A job-local malformed fact can be isolated;
                // database-wide errors remain visible as degraded rather than being hidden.
                tx.rollback()?;
                let Some(reason) = job_fault_class(&e) else {
                    return Err(e);
                };
                let tx = self
                    .conn
                    .transaction_with_behavior(TransactionBehavior::Immediate)?;
                let changed=tx.execute("UPDATE worker_fanout SET failures=failures+1,status=CASE WHEN failures+1>=3 THEN 'failed' ELSE 'pending' END,lease_until=NULL,next_at=?2,reason=?3 WHERE job_id=?1 AND status='running' AND fence=?4 AND after_goal_id=?5 AND lease_until>?6",params![lease.job_id,iso(effective_now+TimeDelta::seconds(30)),reason,lease.fence,lease.after,ts])?;
                if changed == 1 {
                    tx.execute("UPDATE evaluation_jobs SET status='failed' WHERE id=?1 AND EXISTS(SELECT 1 FROM worker_fanout f WHERE f.job_id=?1 AND f.status='failed')",[lease.job_id])?;
                }
                tx.commit()?;
                Ok(if changed == 1 {
                    FanoutResult::DeferredFault
                } else {
                    FanoutResult::LostLease
                })
            }
        }
    }

    /// Release a resource-blocked attempt without exhausting the crash/failure budget.
    /// Monotonic attempt remains a fencing token; stale owners cannot requeue a job.
    pub fn defer_worker_job(
        &mut self,
        scope: &Scope,
        lease: &JobLease,
        now: DateTime<Utc>,
        delay_seconds: i64,
    ) -> Result<bool, StoreError> {
        require_worker(&self.conn, scope, lease.project())?;
        if now < lease.claimed_at || !(5..=300).contains(&delay_seconds) {
            return Err(StoreError::Invalid("deferral time".into()));
        }
        let ts = iso(now);
        let retry = iso(now
            .checked_add_signed(TimeDelta::seconds(delay_seconds))
            .ok_or(StoreError::Invalid("retry time".into()))?);
        let tx = self
            .conn
            .transaction_with_behavior(TransactionBehavior::Immediate)?;
        require_worker(&tx, scope, lease.project())?;
        let changed=tx.execute("UPDATE evaluation_jobs SET status='pending',lease_until=NULL,retry_at=?1,resource_deferrals=resource_deferrals+1 WHERE id=?2 AND attempts=?3 AND status='running' AND lease_until>?4 AND source_id=?5 AND event_id=?6 AND EXISTS(SELECT 1 FROM events e WHERE e.source_id=evaluation_jobs.source_id AND e.event_id=evaluation_jobs.event_id AND e.project_id=?7)",
            params![retry,lease.id,lease.attempt,ts,lease.snapshot.trigger.source_id,lease.snapshot.trigger.event_id,lease.project()])?;
        tx.commit()?;
        Ok(changed == 1)
    }

    /// Time-triggered, deterministic evaluation; no new external event or LLM.
    /// Check and outcome (including incident/outbox) commit atomically.
    pub fn run_due_deadlines(
        &mut self,
        scope: &Scope,
        project: &str,
        now: DateTime<Utc>,
        limit: usize,
    ) -> Result<usize, StoreError> {
        require_worker(&self.conn, scope, project)?;
        if !(1..=64).contains(&limit) {
            return Err(StoreError::Invalid("deadline batch bounds".into()));
        }
        let ts = iso(now);
        let query = "SELECT d.job_id FROM worker_deadlines d JOIN evaluation_jobs j ON j.id=d.job_id JOIN events e ON e.source_id=j.source_id AND e.event_id=j.event_id WHERE d.evaluated_at IS NULL AND NOT EXISTS(SELECT 1 FROM worker_deadline_faults f WHERE f.job_id=d.job_id AND f.resolved_at IS NULL AND (f.failures>=3 OR f.retry_at>?1)) AND d.due_at<=?1 AND e.project_id=?2 AND e.observed_at<=?1 AND e.occurred_at<=?1 ORDER BY d.due_at,d.job_id LIMIT ?3";
        // Avoid an immediate write lock during idle ticks.
        let has: Option<i64> = self
            .conn
            .query_row(query, params![ts, project, 1], |r| r.get(0))
            .optional()?;
        if has.is_none() {
            return Ok(0);
        }
        let mut tx = self
            .conn
            .transaction_with_behavior(TransactionBehavior::Immediate)?;
        require_worker(&tx, scope, project)?;
        let ids = {
            let mut st = tx.prepare(query)?;
            let rows = st.query_map(params![ts, project, limit as i64], |r| r.get::<_, i64>(0))?;
            rows.collect::<Result<Vec<_>, _>>()?
        };
        let mut completed = 0;
        for id in &ids {
            let sp = tx.savepoint()?;
            let result = (|| -> Result<(), StoreError> {
                let snap = snapshot(&sp, *id, now)?;
                let (outcome, evidence) = if !snap.trigger_current {
                    (
                        "superseded",
                        json!({"reason":"obsolete_goal_revision","trigger":snap.trigger}),
                    )
                } else {
                    let mut results = Vec::new();
                    for goal in &snap.goals {
                        results.push(apply_goal(&sp, *id, goal, now, "timer", None)?);
                    }
                    (
                        "committed",
                        json!({"trigger":snap.trigger,"results":results}),
                    )
                };
                sp.execute("UPDATE worker_deadlines SET evaluated_at=?1,outcome=?2,evidence=?3 WHERE job_id=?4 AND evaluated_at IS NULL",params![ts,outcome,serde_json::to_string(&evidence)?,id])?;
                Ok(())
            })();
            match result {
                Ok(()) => {
                    sp.commit()?;
                    tx.execute(
                        "UPDATE worker_deadline_faults SET resolved_at=?2 WHERE job_id=?1",
                        params![id, ts],
                    )?;
                    completed += 1;
                }
                Err(e) => {
                    sp.finish()?;
                    let Some(reason) = job_fault_class(&e) else {
                        return Err(e);
                    };
                    tx.execute("INSERT INTO worker_deadline_faults(job_id,failures,reason,retry_at,failed_at) VALUES(?1,1,?2,?3,?4) ON CONFLICT(job_id) DO UPDATE SET failures=failures+1,reason=excluded.reason,retry_at=excluded.retry_at,failed_at=excluded.failed_at,resolved_at=NULL",params![id,reason,iso(now+TimeDelta::seconds(30)),ts])?;
                }
            }
        }
        tx.commit()?;
        Ok(completed)
    }
    pub fn finish_worker_job(
        &mut self,
        scope: &Scope,
        lease: &JobLease,
        now: DateTime<Utc>,
        proposals: &[Proposal],
    ) -> Result<FinishResult, StoreError> {
        require_worker(&self.conn, scope, lease.project())?;
        if now < lease.claimed_at {
            return Err(StoreError::Invalid("commit predates claim".into()));
        }
        if proposals.len() > lease.goals().len() {
            return Err(StoreError::Invalid("proposal count".into()));
        }
        let mut seen = HashSet::new();
        for p in proposals {
            let g = lease
                .goals()
                .iter()
                .find(|g| g.goal.entity_id == p.goal_id)
                .ok_or(StoreError::Invalid("unknown goal proposal".into()))?;
            let Payload::Goal { candidates, .. } = &g.goal.payload else {
                unreachable!()
            };
            if !seen.insert(&p.goal_id)
                || p.candidate
                    .as_ref()
                    .is_some_and(|a| !candidates.contains(a))
            {
                return Err(StoreError::Invalid("invalid candidate proposal".into()));
            }
        }
        let ts = iso(now);
        let mut tx = self
            .conn
            .transaction_with_behavior(TransactionBehavior::Immediate)?;
        require_worker(&tx, scope, lease.project())?;
        let valid:bool=tx.query_row("SELECT EXISTS(SELECT 1 FROM evaluation_jobs j JOIN events e USING(source_id,event_id) WHERE j.id=?1 AND j.attempts=?2 AND j.status='running' AND j.lease_until>?3 AND e.project_id=?4 AND j.source_id=?5 AND j.event_id=?6)",params![lease.id,lease.attempt,ts,lease.project(),lease.snapshot.trigger.source_id,lease.snapshot.trigger.event_id],|r|r.get(0))?;
        if !valid {
            tx.commit()?;
            return Ok(FinishResult::LostLease);
        }
        let sp = tx.savepoint()?;
        let result = (|| -> Result<FinishResult, StoreError> {
            let fresh = snapshot(&sp, lease.id, now)?;
            if fresh.overflow {
                schedule_fanout(&sp, lease.id, &ts)?;
                return Ok(FinishResult::Superseded);
            }
            let stale = !fresh.trigger_current || fresh != lease.snapshot;
            let outcomes = if stale {
                let mut reconciled = Vec::new();
                if !fresh.trigger_current
                    && matches!(
                        fresh.trigger.payload,
                        Payload::Build {
                            status: BuildStatus::Passed
                        }
                    )
                {
                    // Re-read current facts in the transaction; never promote the old PASS
                    // to current state or reuse an inference from the obsolete snapshot.
                    for g in &fresh.goals {
                        if matches!(&g.goal.payload, Payload::Goal { required_artifact: Some(a), .. } if a == &fresh.trigger.entity_id)
                            || matches!(
                                &g.goal.payload,
                                Payload::Goal {
                                    required_artifact: None,
                                    ..
                                }
                            )
                        {
                            reconciled.push(apply_goal(&sp, lease.id, g, now, "event", None)?);
                        }
                    }
                }
                json!({"reason":"snapshot_changed","claimed":lease.snapshot,"current":fresh,"historical_reconciliation":reconciled})
            } else {
                let mut results = Vec::new();
                for g in &fresh.goals {
                    results.push(apply_goal(
                        &sp,
                        lease.id,
                        g,
                        now,
                        "event",
                        proposals.iter().find(|p| p.goal_id == g.goal.entity_id),
                    )?);
                }
                json!({"trigger":fresh.trigger,"results":results})
            };
            let status = if stale { "superseded" } else { "committed" };
            sp.execute(
                "INSERT INTO worker_decisions VALUES(?1,?2,?3,?4)",
                params![lease.id, status, serde_json::to_string(&outcomes)?, ts],
            )?;
            sp.execute(
                "UPDATE evaluation_jobs SET status='succeeded',lease_until=NULL WHERE id=?1",
                [lease.id],
            )?;
            Ok(if stale {
                FinishResult::Superseded
            } else {
                FinishResult::Committed
            })
        })();
        match result {
            Ok(outcome) => {
                sp.commit()?;
                tx.commit()?;
                Ok(outcome)
            }
            Err(e) => {
                sp.finish()?;
                let Some(reason) = job_fault_class(&e) else {
                    return Err(e);
                };
                let failures: i64 = tx.query_row(
                    "SELECT attempts-resource_deferrals FROM evaluation_jobs WHERE id=?1",
                    [lease.id],
                    |r| r.get(0),
                )?;
                tx.execute("INSERT INTO worker_job_faults(job_id,failure_no,reason,failed_at) VALUES(?1,?2,?3,?4)",params![lease.id,lease.attempt,reason,ts])?;
                tx.execute(
                    "UPDATE evaluation_jobs SET status=?2,lease_until=NULL,retry_at=?3 WHERE id=?1",
                    params![
                        lease.id,
                        if failures >= MAX_TRIES {
                            "failed"
                        } else {
                            "pending"
                        },
                        iso(now + TimeDelta::seconds(30))
                    ],
                )?;
                tx.commit()?;
                Ok(FinishResult::DeferredFault)
            }
        }
    }
    /// Repair historical contradictions left by older binaries even when all event
    /// jobs and timers were already consumed. Each successful repair removes the
    /// contradiction from the next bounded query; no artificial event is created.
    pub fn reconcile_active_episodes(
        &mut self,
        scope: &Scope,
        project: &str,
        now: DateTime<Utc>,
        limit: usize,
    ) -> Result<usize, StoreError> {
        require_worker(&self.conn, scope, project)?;
        if !(1..=64).contains(&limit) {
            return Err(StoreError::Invalid("reconciliation batch bounds".into()));
        }
        let ts = iso(now);
        let query = "SELECT i.id,i.goal_id,i.artifact FROM worker_incidents i WHERE i.project_id=?1 AND i.state='active' AND NOT EXISTS(SELECT 1 FROM worker_episode_faults f WHERE f.incident_id=i.id AND f.resolved_at IS NULL AND (f.failures>=3 OR f.retry_at>?2)) AND EXISTS(SELECT 1 FROM events e WHERE e.project_id=i.project_id AND e.kind='build' AND e.entity_id=i.artifact AND e.revision>i.start_revision AND e.revision<=i.latest_revision AND e.observed_at<=?2 AND e.occurred_at<=?2 AND json_extract(e.payload,'$.status')='passed') ORDER BY i.id LIMIT ?3";
        // Keep the idle path read-only.
        let has: Option<i64> = self
            .conn
            .query_row(query, params![project, ts, 1], |r| r.get(0))
            .optional()?;
        if has.is_none() {
            return Ok(0);
        }
        let mut tx = self
            .conn
            .transaction_with_behavior(TransactionBehavior::Immediate)?;
        require_worker(&tx, scope, project)?;
        let rows = {
            let mut st = tx.prepare(query)?;
            let it = st.query_map(params![project, ts, limit as i64], |r| {
                Ok((
                    r.get::<_, i64>(0)?,
                    r.get::<_, String>(1)?,
                    r.get::<_, String>(2)?,
                ))
            })?;
            it.collect::<Result<Vec<_>, _>>()?
        };
        let mut completed = 0;
        for (iid, gid, artifact) in &rows {
            let sp = tx.savepoint()?;
            let result = (|| -> Result<(), StoreError> {
                let g = latest(&sp, project, "goal", gid, &ts)?
                    .ok_or(StoreError::Invalid("reconciliation missing goal".into()))?;
                let b = latest(&sp, project, "build", artifact, &ts)?
                    .ok_or(StoreError::Invalid("reconciliation missing build".into()))?;
                let job: i64 = sp.query_row(
                    "SELECT id FROM evaluation_jobs WHERE source_id=?1 AND event_id=?2",
                    params![b.source_id, b.event_id],
                    |r| r.get(0),
                )?;
                let snap = goal_snapshot(&sp, g, &ts)?;
                apply_goal(&sp, job, &snap, now, "backfill", None)?;
                Ok(())
            })();
            match result {
                Ok(()) => {
                    sp.commit()?;
                    tx.execute(
                        "UPDATE worker_episode_faults SET resolved_at=?2 WHERE incident_id=?1",
                        params![iid, ts],
                    )?;
                    completed += 1;
                }
                Err(e) => {
                    sp.finish()?;
                    let Some(reason) = job_fault_class(&e) else {
                        return Err(e);
                    };
                    tx.execute("INSERT INTO worker_episode_faults(incident_id,failures,reason,retry_at,failed_at) VALUES(?1,1,?2,?3,?4) ON CONFLICT(incident_id) DO UPDATE SET failures=failures+1,reason=excluded.reason,retry_at=excluded.retry_at,failed_at=excluded.failed_at,resolved_at=NULL",params![iid,reason,iso(now+TimeDelta::seconds(30)),ts])?;
                }
            }
        }
        tx.commit()?;
        Ok(completed)
    }

    /// Transactional local inbox sink. Never claims a toast, external send, or user read.
    pub fn publish_local_inbox(
        &mut self,
        scope: &Scope,
        project: &str,
        now: DateTime<Utc>,
        limit: usize,
    ) -> Result<usize, StoreError> {
        require_worker(&self.conn, scope, project)?;
        if !(1..=64).contains(&limit) {
            return Err(StoreError::Invalid("inbox batch bounds".into()));
        }
        self.reconcile_active_episodes(scope, project, now, limit)?;
        let ts = iso(now);
        let query = "SELECT o.id,o.incident_id,o.kind,i.state,i.goal_id,i.artifact,i.start_revision FROM worker_outbox o JOIN worker_incidents i ON i.id=o.incident_id LEFT JOIN local_delivery_receipts r ON r.outbox_id=o.id WHERE i.project_id=?1 AND r.outbox_id IS NULL AND o.created_at<=?2 AND NOT (o.kind='alert' AND i.state='active' AND EXISTS(SELECT 1 FROM worker_episode_faults f WHERE f.incident_id=i.id AND f.resolved_at IS NULL)) ORDER BY o.id LIMIT ?3";
        let has: Option<i64> = self
            .conn
            .query_row(query, params![project, ts, 1], |r| r.get(0))
            .optional()?;
        if has.is_none() {
            return Ok(0);
        }
        let tx = self
            .conn
            .transaction_with_behavior(TransactionBehavior::Immediate)?;
        require_worker(&tx, scope, project)?;
        let rows = {
            let mut st = tx.prepare(query)?;
            let it = st.query_map(params![project, ts, limit as i64], |r| {
                Ok((
                    r.get::<_, i64>(0)?,
                    r.get::<_, i64>(1)?,
                    r.get::<_, String>(2)?,
                    r.get::<_, String>(3)?,
                    r.get::<_, String>(4)?,
                    r.get::<_, String>(5)?,
                    r.get::<_, i64>(6)?,
                ))
            })?;
            it.collect::<Result<Vec<_>, _>>()?
        };
        let mut completed = 0;
        for (oid, iid, kind, state, gid, artifact, start) in &rows {
            let already: bool = tx.query_row(
                "SELECT EXISTS(SELECT 1 FROM local_inbox WHERE incident_id=?1)",
                [iid],
                |r| r.get(0),
            )?;
            let (allowed, proof) = if kind == "alert" {
                // Recheck authoritative goal/build at publication, not a stale generated summary.
                let goal = latest(&tx, project, "goal", gid, &ts)?;
                let build = latest(&tx, project, "build", artifact, &ts)?;
                let valid_goal=goal.as_ref().is_some_and(|g|matches!(&g.payload,Payload::Goal{required_artifact:Some(a),deadline,..} if a==artifact && *deadline-now<=TimeDelta::minutes(LEAD_MINUTES)));
                let valid_build = build.as_ref().is_some_and(|b| {
                    matches!(
                        b.payload,
                        Payload::Build {
                            status: BuildStatus::Failed
                        }
                    )
                });
                // A recovery after the episode began invalidates its queued alert,
                // even if a later failure is already present; that needs a new episode.
                let recovered:bool=tx.query_row("SELECT EXISTS(SELECT 1 FROM events WHERE project_id=?1 AND kind='build' AND entity_id=?2 AND revision>?3 AND observed_at<=?4 AND occurred_at<=?4 AND json_extract(payload,'$.status')='passed')",params![project,artifact,start,ts],|r|r.get(0))?;
                (
                    state == "active" && valid_goal && valid_build && !recovered,
                    json!({"incident_state":state,"goal":goal,"build":build,"recovery_after_start":recovered}),
                )
            } else {
                // Don't surface a resolution for an alert never published to this inbox.
                (
                    already && kind == state,
                    json!({"incident_state":state,"previously_published":already}),
                )
            };
            // A still-active incident may be waiting for the authoritative change
            // to be evaluated. Do not irreversibly discard its outbox item while
            // the worker is behind: a goal could move out and back into scope.
            if kind == "alert" && state == "active" && !allowed {
                continue;
            }
            if allowed {
                tx.execute("INSERT INTO local_inbox(incident_id,outbox_id,published_at,opened_at) VALUES(?1,?2,?3,NULL) ON CONFLICT(incident_id) DO UPDATE SET outbox_id=excluded.outbox_id,published_at=excluded.published_at,opened_at=NULL WHERE excluded.outbox_id>local_inbox.outbox_id",params![iid,oid,ts])?;
            }
            tx.execute("INSERT INTO local_delivery_receipts(outbox_id,outcome,verified_at,evidence) VALUES(?1,?2,?3,?4)",params![oid,if allowed{"published"}else{"suppressed"},ts,serde_json::to_string(&proof)?])?;
            completed += 1;
        }
        tx.commit()?;
        Ok(completed)
    }
    pub fn local_inbox_page(
        &self,
        scope: &Scope,
        project: &str,
        after: i64,
        limit: i64,
    ) -> Result<Vec<InboxEntry>, StoreError> {
        require(scope, project)?;
        if after < 0 || !(1..=100).contains(&limit) {
            return Err(StoreError::Invalid("inbox page bounds".into()));
        }
        let tx = self.conn.unchecked_transaction()?;
        authority::project_access(&tx, scope, project)?;
        let mut st=tx.prepare("SELECT n.incident_id,n.outbox_id,o.kind,i.state,n.published_at,n.opened_at,i.goal_id,i.artifact FROM local_inbox n JOIN worker_incidents i ON i.id=n.incident_id JOIN worker_outbox o ON o.id=n.outbox_id WHERE i.project_id=?1 AND n.outbox_id>?2 ORDER BY n.outbox_id LIMIT ?3")?;
        let rows = st.query_map(params![project, after, limit], |r| {
            Ok(InboxEntry {
                incident_id: r.get(0)?,
                outbox_id: r.get(1)?,
                published_kind: r.get(2)?,
                live_state: r.get(3)?,
                published_at: r.get(4)?,
                opened_at: r.get(5)?,
                goal_id: r.get(6)?,
                artifact: r.get(7)?,
            })
        })?;
        Ok(rows.collect::<Result<Vec<_>, _>>()?)
    }
    /// An explicitly opened *version* only. Reading a card does not acknowledge it.
    pub fn acknowledge_local_inbox(
        &mut self,
        scope: &Scope,
        project: &str,
        incident: i64,
        expected_outbox: i64,
        now: DateTime<Utc>,
    ) -> Result<(), StoreError> {
        require(scope, project)?;
        if !scope.can_ack_inbox() {
            return Err(StoreError::Forbidden);
        }
        let ts = iso(now);
        let tx = self
            .conn
            .transaction_with_behavior(TransactionBehavior::Immediate)?;
        authority::project_access(&tx, scope, project)?;
        let current:Option<(i64,String)>=tx.query_row("SELECT n.outbox_id,n.published_at FROM local_inbox n JOIN worker_incidents i ON i.id=n.incident_id WHERE i.project_id=?1 AND n.incident_id=?2",params![project,incident],|r|Ok((r.get(0)?,r.get(1)?))).optional()?;
        let (actual, published) = current.ok_or(StoreError::NotFound)?;
        if actual != expected_outbox {
            return Err(StoreError::Conflict);
        }
        if ts < published {
            return Err(StoreError::Invalid("ack predates publication".into()));
        }
        tx.execute("UPDATE local_inbox SET opened_at=COALESCE(opened_at,?1) WHERE incident_id=?2 AND outbox_id=?3",params![ts,incident,actual])?;
        tx.execute("UPDATE worker_outbox SET opened=1 WHERE id=?1", [actual])?;
        tx.commit()?;
        Ok(())
    }

    pub fn worker_outbox(
        &self,
        scope: &Scope,
        project: &str,
    ) -> Result<Vec<OutboxEntry>, StoreError> {
        require(scope, project)?;
        let tx = self.conn.unchecked_transaction()?;
        authority::project_access(&tx, scope, project)?;
        let mut st=tx.prepare("SELECT o.id,o.incident_id,o.kind,o.attempts,o.opened FROM worker_outbox o JOIN worker_incidents i ON i.id=o.incident_id WHERE i.project_id=?1 ORDER BY o.id")?;
        let rows = st.query_map([project], |r| {
            Ok(OutboxEntry {
                id: r.get(0)?,
                incident_id: r.get(1)?,
                kind: r.get(2)?,
                attempts: r.get(3)?,
                opened: r.get(4)?,
            })
        })?;
        Ok(rows.collect::<Result<Vec<_>, _>>()?)
    }
    /// Bounded, read-only listing; the public API does not mark cards opened.
    pub fn worker_outbox_page(
        &self,
        scope: &Scope,
        project: &str,
        after: i64,
        limit: i64,
    ) -> Result<Vec<OutboxEntry>, StoreError> {
        require(scope, project)?;
        if after < 0 || !(1..=100).contains(&limit) {
            return Err(StoreError::Invalid("outbox page bounds".into()));
        }
        let tx = self.conn.unchecked_transaction()?;
        authority::project_access(&tx, scope, project)?;
        let mut st=tx.prepare("SELECT o.id,o.incident_id,o.kind,o.attempts,o.opened FROM worker_outbox o JOIN worker_incidents i ON i.id=o.incident_id WHERE i.project_id=?1 AND o.id>?2 ORDER BY o.id LIMIT ?3")?;
        let rows = st.query_map(params![project, after, limit], |r| {
            Ok(OutboxEntry {
                id: r.get(0)?,
                incident_id: r.get(1)?,
                kind: r.get(2)?,
                attempts: r.get(3)?,
                opened: r.get(4)?,
            })
        })?;
        Ok(rows.collect::<Result<Vec<_>, _>>()?)
    }
    pub fn worker_card(
        &self,
        scope: &Scope,
        project: &str,
        id: i64,
    ) -> Result<IncidentCard, StoreError> {
        require(scope, project)?;
        let tx = self.conn.unchecked_transaction()?;
        authority::project_access(&tx, scope, project)?;
        card(&tx, project, id)
    }
    pub fn record_worker_attempt(&mut self, scope: &Scope, id: i64) -> Result<(), StoreError> {
        let tx = self
            .conn
            .transaction_with_behavior(TransactionBehavior::Immediate)?;
        let project = card_project(&tx, id)?;
        require_worker(&tx, scope, &project)?;
        tx.execute(
            "UPDATE worker_outbox SET attempts=attempts+1 WHERE id=?1",
            [id],
        )?;
        tx.commit()?;
        Ok(())
    }
    pub fn open_worker_card(&mut self, scope: &Scope, id: i64) -> Result<IncidentCard, StoreError> {
        let tx = self
            .conn
            .transaction_with_behavior(TransactionBehavior::Immediate)?;
        let project = card_project(&tx, id)?;
        require(scope, &project)?;
        authority::project_access(&tx, scope, &project)?;
        let card = card(&tx, &project, id)?;
        tx.execute("UPDATE worker_outbox SET opened=1 WHERE id=?1", [id])?;
        tx.commit()?;
        Ok(card)
    }
}
fn card_project(c: &Connection, id: i64) -> Result<String, StoreError> {
    Ok(c.query_row("SELECT i.project_id FROM worker_outbox o JOIN worker_incidents i ON i.id=o.incident_id WHERE o.id=?1",[id],|r|r.get(0)).optional()?.ok_or(StoreError::NotFound)?)
}
fn card(c: &Connection, project: &str, id: i64) -> Result<IncidentCard, StoreError> {
    let r:Option<(i64,String,String,String,String,String)>=c.query_row("SELECT i.id,i.project_id,i.goal_id,i.artifact,i.state,i.evidence FROM worker_outbox o JOIN worker_incidents i ON i.id=o.incident_id WHERE o.id=?1 AND i.project_id=?2",params![id,project],|r|Ok((r.get(0)?,r.get(1)?,r.get(2)?,r.get(3)?,r.get(4)?,r.get(5)?))).optional()?;
    let (id, project_id, goal_id, artifact, state, evidence) = r.ok_or(StoreError::NotFound)?;
    Ok(IncidentCard {
        id,
        project_id,
        goal_id,
        artifact,
        state,
        evidence: serde_json::from_str(&evidence)?,
    })
}
fn close_incident(
    c: &Connection,
    id: i64,
    job: i64,
    state: &str,
    revision: i64,
    evidence: &str,
    ts: &str,
) -> Result<(), StoreError> {
    c.execute("UPDATE worker_episode_faults SET resolved_at=?2 WHERE incident_id=?1 AND resolved_at IS NULL",params![id,ts])?;
    c.execute("UPDATE worker_incidents SET state=?2,latest_revision=?3,evidence=?4,updated_at=?5 WHERE id=?1",params![id,state,revision,evidence,ts])?;
    c.execute(
        "INSERT INTO worker_outbox(incident_id,job_id,kind,created_at) VALUES(?1,?2,?3,?4)",
        params![id, job, state, ts],
    )?;
    Ok(())
}
fn apply_goal(
    c: &Connection,
    job: i64,
    g: &WorkerGoal,
    now: DateTime<Utc>,
    trigger: &str,
    proposal: Option<&Proposal>,
) -> Result<Value, StoreError> {
    let Payload::Goal {
        deadline,
        required_artifact,
        ..
    } = &g.goal.payload
    else {
        unreachable!()
    };
    let p = &g.goal.project_id;
    let gid = &g.goal.entity_id;
    semantic_review::evaluate(c, job, p, gid, trigger, now)?;
    let ts = iso(now);
    let mut active:Option<(i64,String,i64,i64)>=c.query_row("SELECT id,artifact,latest_revision,start_revision FROM worker_incidents WHERE project_id=?1 AND goal_id=?2 AND state='active'",params![p,gid],|r|Ok((r.get(0)?,r.get(1)?,r.get(2)?,r.get(3)?))).optional()?;
    let evidence = json!({"goal":g.goal,"builds":g.builds,"missing":g.missing});
    let saved = serde_json::to_string(&evidence)?;
    // The model's semantic candidate is diagnostic only. Explicit source data is the
    // independent proof in this pilot. Missing/ambiguous mapping never opens an alert.
    if let Some((id, ref a, rev, _)) = active {
        if required_artifact.as_ref() != Some(a) {
            close_incident(c, id, job, "closed_scope", rev, &saved, &ts)?;
            active = None;
        }
    }
    let Some(artifact) = required_artifact else {
        return Ok(json!({"goal":gid,"outcome":"clarify","proposal":proposal,"evidence":evidence}));
    };
    let Some(b) = g.builds.iter().find(|b| b.entity_id == *artifact) else {
        return Ok(json!({"goal":gid,"outcome":"missing","evidence":evidence}));
    };
    let Payload::Build { status } = b.payload else {
        unreachable!()
    };
    let rev = b.revision as i64;
    if status == BuildStatus::Passed {
        if let Some((id, _, _, _)) = active {
            close_incident(c, id, job, "resolved", rev, &saved, &ts)?
        }
        return Ok(json!({"goal":gid,"outcome":"passed","evidence":evidence}));
    }
    // Reconcile against the episode start, not the last failed revision seen.
    // The latest visible PASS can arrive after several newer FAILs have been processed.
    let mut episode_start = rev;
    if let Some((id, ref active_artifact, _, start_rev)) = active {
        let recover:Option<RowData>=c.query_row(&format!("SELECT {COLUMNS} FROM events WHERE project_id=?1 AND kind='build' AND entity_id=?2 AND revision>?3 AND revision<?4 AND observed_at<=?5 AND occurred_at<=?5 AND json_extract(payload,'$.status')='passed' ORDER BY revision DESC LIMIT 1"),params![p,artifact,start_rev,rev,ts],row).optional()?;
        if let Some(r) = recover {
            let f = fact(&r)?;
            let restart:i64=c.query_row("SELECT MIN(revision) FROM events WHERE project_id=?1 AND kind='build' AND entity_id=?2 AND revision>?3 AND revision<=?4 AND observed_at<=?5 AND occurred_at<=?5 AND json_extract(payload,'$.status')='failed'",params![p,artifact,f.revision as i64,rev,ts],|r|r.get(0))?;
            episode_start = restart;
            // The receipt, not incident.latest_revision, identifies what was actually seen.
            let receipt:Option<(String,String)>=c.query_row("SELECT r.outcome,r.evidence FROM worker_outbox o JOIN local_delivery_receipts r ON r.outbox_id=o.id WHERE o.incident_id=?1 AND o.kind='alert'",[id],|r|Ok((r.get(0)?,r.get(1)?))).optional()?;
            let published_revision = match receipt {
                Some((outcome, raw)) if outcome == "published" => {
                    let proof: Value = serde_json::from_str(&raw)?;
                    let published: Fact =
                        serde_json::from_value(proof.get("build").cloned().unwrap_or(Value::Null))?;
                    if published.project_id != *p
                        || published.entity_id != *artifact
                        || !matches!(
                            published.payload,
                            Payload::Build {
                                status: BuildStatus::Failed
                            }
                        )
                        || published.revision > rev as u64
                        || published.revision < start_rev as u64
                    {
                        return Err(StoreError::Invalid(
                            "invalid published episode proof".into(),
                        ));
                    }
                    let recorded:Option<RowData>=c.query_row(&format!("SELECT {COLUMNS} FROM events WHERE source_id=?1 AND event_id=?2 AND project_id=?3 AND observed_at<=?4 AND occurred_at<=?4"),params![published.source_id,published.event_id,p,ts],row).optional()?;
                    if recorded.as_ref().map(fact).transpose()?.as_ref() != Some(&published) {
                        return Err(StoreError::Invalid(
                            "published build proof not in ledger".into(),
                        ));
                    }
                    Some(published.revision)
                }
                _ => None,
            };
            let e = serde_json::to_string(
                &json!({"goal":g.goal,"recovered":f,"previous_start_revision":start_rev,"new_start_revision":restart,"current_build":b,"published_revision":published_revision}),
            )?;
            c.execute("INSERT INTO worker_episode_reconciliations VALUES(?1,?2,?3,?4,?5) ON CONFLICT(incident_id,recovery_revision) DO NOTHING",params![id,f.revision as i64,job,e,ts])?;
            c.execute("UPDATE worker_episode_faults SET resolved_at=?2 WHERE incident_id=?1 AND resolved_at IS NULL",params![id,ts])?;
            if published_revision.is_some_and(|r| r > f.revision) {
                // Already published the current episode: preserve card and acknowledgement.
                c.execute("UPDATE worker_incidents SET start_revision=?2,latest_revision=?3,evidence=?4,updated_at=?5 WHERE id=?1",params![id,restart,rev,e,ts])?;
                active = Some((id, active_artifact.clone(), rev, restart));
                // Keep the reconciliation evidence instead of overwriting it below.
                if *deadline - now <= TimeDelta::minutes(LEAD_MINUTES) {
                    return Ok(
                        json!({"goal":gid,"outcome":"reconciled_published","incident_id":id,"evidence":serde_json::from_str::<Value>(&e)?}),
                    );
                }
            } else {
                close_incident(c, id, job, "resolved", f.revision as i64, &e, &ts)?;
                active = None;
            }
        }
    }
    // A postponed deadline no longer warrants an active interruption.
    // The next durable timer for that goal revision will re-evaluate it.
    if let Some((id, _, _, _)) = active.as_ref() {
        if *deadline - now > TimeDelta::minutes(LEAD_MINUTES) {
            close_incident(c, *id, job, "closed_scope", rev, &saved, &ts)?;
            return Ok(
                json!({"goal":gid,"outcome":"digest","reason":"deadline_outside_window","evidence":evidence}),
            );
        }
    }
    if let Some((id, _, _, _)) = active {
        c.execute(
            "UPDATE worker_incidents SET latest_revision=?2,evidence=?3,updated_at=?4 WHERE id=?1",
            params![id, rev, saved, ts],
        )?;
        return Ok(json!({"goal":gid,"outcome":"already_alerted","evidence":evidence}));
    }
    if *deadline - now > TimeDelta::minutes(LEAD_MINUTES) {
        return Ok(json!({"goal":gid,"outcome":"digest","evidence":evidence}));
    }
    c.execute("INSERT INTO worker_incidents(project_id,goal_id,artifact,start_revision,latest_revision,state,evidence,updated_at) VALUES(?1,?2,?3,?4,?5,'active',?6,?7)",params![p,gid,artifact,episode_start,rev,saved,ts])?;
    let id = c.last_insert_rowid();
    c.execute(
        "INSERT INTO worker_outbox(incident_id,job_id,kind,created_at) VALUES(?1,?2,'alert',?3)",
        params![id, job, ts],
    )?;
    Ok(json!({"goal":gid,"outcome":"alert","incident_id":id,"evidence":evidence}))
}
