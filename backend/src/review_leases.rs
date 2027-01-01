//! The service identity is trusted by the local caller. The instance name only
//! owns a lease. All clocks are read inside the transaction, never from HTTP.
use super::*;
use crate::verifier::{Disposition, LinkProof, verify_link};
use crate::worker_runner::InferenceInput;

pub struct ReviewLease {
    id: i64,
    project: String,
    instance: String,
    fence: i64,
    version: i64,
    generation: i64,
    request: String,
    original: ReviewSnapshot,
    until: DateTime<Utc>,
}
impl ReviewLease {
    pub fn project(&self) -> &str {
        &self.project
    }
    pub fn request_id(&self) -> &str {
        &self.request
    }
    pub fn id(&self) -> i64 {
        self.id
    }
    pub(crate) fn generation(&self) -> i64 {
        self.generation
    }
    pub(crate) fn fence(&self) -> i64 {
        self.fence
    }
    pub(crate) fn snapshot_hash(&self) -> &str {
        self.original.hash()
    }
    pub(crate) fn until(&self) -> DateTime<Utc> {
        self.until
    }
    fn owns(&self, c: &Connection, scope: &Scope, now: DateTime<Utc>) -> ResultOf<bool> {
        service(scope)?;
        if !scope.can_read(&self.project) {
            return Err(StoreError::Forbidden);
        }
        if now < self.original.as_of() || now >= self.until {
            return Ok(false);
        }
        Ok(c.query_row(
            "SELECT EXISTS(SELECT 1 FROM semantic_reviews
           WHERE id=?1 AND project_id=?2 AND service_id=?3 AND lease_owner=?4 AND generation=?5
             AND version=?6 AND fence=?7 AND stage='fast' AND request_id=?8 AND status='running'
             AND lease_until>?9 AND expires_at>?9 AND snapshot_hash=?10)",
            params![
                self.id,
                self.project,
                SERVICE,
                self.instance,
                self.generation,
                self.version,
                self.fence,
                self.request,
                iso(now),
                self.original.hash()
            ],
            |r| r.get(0),
        )?)
    }
}

#[derive(Clone, Copy)]
pub enum ReviewDelay {
    Resource,
    Timeout,
    Crash,
}

impl Row {
    // An authority change makes the old job unusable, even on a same-name regrant.
    // An authorized rescan will handle the new binding. For changed facts, admit
    // current work now, without waiting for a deadline tick.
    fn revalidate(&self, c: &Connection, now: DateTime<Utc>) -> ResultOf<Option<ReviewSnapshot>> {
        if self.expires <= now {
            self.stop(c, "expired", "review_expired", SERVICE, now)?;
            return Ok(None);
        }
        if clock_behind(c, &self.project, now)? {
            return Ok(None);
        }
        match self.current(c, now) {
            Ok((_, s)) => Ok(Some(s)),
            Err(StoreError::Time(_) | StoreError::Json(_)) => {
                self.stop(c, "quarantined", "invalid_review_data", SERVICE, now)?;
                Ok(None)
            }
            Err(StoreError::Forbidden) => {
                self.stop(c, "superseded", "authority_changed", SERVICE, now)?;
                Ok(None)
            }
            Err(StoreError::Conflict | StoreError::Invalid(_) | StoreError::NotFound) => {
                self.stop(c, "superseded", "snapshot_changed_or_stale", SERVICE, now)?;
                if self.created <= now {
                    let origin:Option<i64>=c.query_row("SELECT j.id FROM events e JOIN evaluation_jobs j USING(source_id,event_id)
                        WHERE e.project_id=?1 AND e.kind='goal' AND e.entity_id=?2 AND e.observed_at<=?3 AND e.occurred_at<=?3
                        ORDER BY e.revision DESC LIMIT 1",params![self.project,self.goal,iso(now)],|r|r.get(0)).optional()?;
                    if let Some(job) = origin {
                        evaluate(c, job, &self.project, &self.goal, "backfill", now)?;
                    }
                }
                Ok(None)
            }
            Err(e) => Err(e),
        }
    }

    fn delay(&self, c: &Connection, why: ReviewDelay, now: DateTime<Utc>) -> ResultOf<()> {
        let resource = matches!(why, ReviewDelay::Resource);
        let errors = self.failures + i64::from(!resource);
        let defers = self.deferrals + i64::from(resource);
        let (status, reason, seconds) = if errors >= 3 {
            ("quarantined", "failure_limit", 0)
        } else if defers >= 5 {
            ("clarify", "resource_limit", 0)
        } else if resource {
            (
                "pending",
                "resource_wait",
                [30, 60, 120, 240][self.deferrals as usize],
            )
        } else {
            // Stable jitter in [0,2] so a crash wave doesn't retry in lockstep.
            let jitter = (self.id % 3 + self.fence % 3) % 3;
            (
                "pending",
                if matches!(why, ReviewDelay::Crash) {
                    "lease_expired"
                } else {
                    "runtime_timeout"
                },
                if errors == 1 { 5 + jitter } else { 15 + jitter },
            )
        };
        let retry = if status == "pending" {
            Some(iso(add(now, seconds)?.min(self.expires)))
        } else {
            None
        };
        changed(c.execute(
            "UPDATE semantic_reviews SET status=?1,reason=?2,failures=?3,deferrals=?4,retry_at=?5,
            request_id=NULL,lease_owner=NULL,lease_until=NULL,version=version+1
            WHERE id=?6 AND version=?7 AND fence=?8 AND status='running'",
            params![
                status,
                reason,
                errors,
                defers,
                retry,
                self.id,
                self.version,
                self.fence
            ],
        )?)?;
        audit(c, self.id, SERVICE, Some("running"), reason, now)
    }
}

fn recover(c: &Connection, projects: &str, now: DateTime<Utc>) -> ResultOf<()> {
    let mut q=c.prepare_cached("SELECT id FROM semantic_reviews
       WHERE project_id IN (SELECT value FROM json_each(?1)) AND status IN ('pending','running','waiting_capacity')
       AND (expires_at<=?2 OR (status='running' AND lease_until<=?2))
       ORDER BY expires_at,id LIMIT ?3")?;
    let ids = q
        .query_map(params![projects, iso(now), BATCH as i64], |r| r.get(0))?
        .collect::<Result<Vec<i64>, _>>()?;
    for id in ids {
        let row = Row::load(c, id)?;
        if row.revalidate(c, now)?.is_some() {
            row.delay(c, ReviewDelay::Crash, now)?;
        }
    }
    Ok(())
}

// Wake old waiters immediately if capacity became available. No sleeping inside SQLite.
// When all slots are full, refresh only the bounded batch that has reached retry_at.
fn promote(c: &Connection, projects: &str, now: DateTime<Utc>) -> ResultOf<()> {
    let mut pick=c.prepare_cached(
        "WITH active AS (SELECT project_id FROM semantic_reviews WHERE status IN ('pending','running')),
           counts AS (SELECT project_id,count(*) n FROM active GROUP BY project_id)
         SELECT w.id,((SELECT count(*) FROM active)<256 AND COALESCE(a.n,0)<128) AS free
         FROM semantic_reviews w LEFT JOIN counts a USING(project_id), review_schedule s
         WHERE w.status='waiting_capacity' AND w.expires_at>?2 AND w.created_at<=?2
         AND w.project_id IN (SELECT value FROM json_each(?1)) AND (free OR w.retry_at<=?2)
         ORDER BY free DESC,(w.project_id>coalesce(s.last_project_id,'')) DESC,w.project_id,w.created_at,w.id LIMIT 1")?;
    for _ in 0..BATCH {
        let Some((id, free)) = pick
            .query_row(params![projects, iso(now)], |r| {
                Ok((r.get::<_, i64>(0)?, r.get::<_, bool>(1)?))
            })
            .optional()?
        else {
            break;
        };
        let row = Row::load(c, id)?;
        if row.revalidate(c, now)?.is_none() {
            continue;
        }
        let (status, reason, retry) = if free {
            ("pending", "capacity_available", now)
        } else {
            (
                "waiting_capacity",
                "review_saturated",
                add(now, 30)?.min(row.expires),
            )
        };
        changed(c.execute(
            "UPDATE semantic_reviews SET status=?1,reason=?2,retry_at=?3,version=version+1
            WHERE id=?4 AND status='waiting_capacity' AND version=?5",
            params![status, reason, iso(retry), id, row.version],
        )?)?;
        if free {
            c.execute(
                "UPDATE review_schedule SET last_project_id=?1 WHERE singleton=1",
                [&row.project],
            )?;
        }
        audit(c, id, SERVICE, Some("waiting_capacity"), reason, now)?;
    }
    Ok(())
}

impl DataStore {
    pub fn has_review_config(&self, p: &str) -> ResultOf<bool> {
        authority::configured(&self.conn, p)
    }
    pub fn reviews_enabled(&self, p: &str) -> ResultOf<bool> {
        enabled(&self.conn, p)
    }

    /// Page over identifiers only. Evidence is retrieved after the per-goal ACL check.
    pub fn backfill_reviews(
        &mut self,
        scope: &Scope,
        p: &str,
        clock: impl Fn() -> DateTime<Utc>,
    ) -> ResultOf<usize> {
        service(scope)?;
        if !scope.can_read(p) {
            return Err(StoreError::Forbidden);
        }
        let mut tx = self
            .conn
            .transaction_with_behavior(TransactionBehavior::Immediate)?;
        let now = clock();
        let cursor: Option<String> = tx
            .query_row(
                "SELECT backfill_cursor FROM review_config
            WHERE project_id=?1 AND enabled=1 AND backfill_done=0",
                [p],
                |r| r.get(0),
            )
            .optional()?;
        let Some(cursor) = cursor else { return Ok(0) };
        authority::require(&tx, p, SERVICE, "review.run")?;
        for (_, source, _) in authority::mapped_sources(&tx, p)? {
            let permitted: bool = tx.query_row(
                "SELECT EXISTS(SELECT 1 FROM project_grants WHERE project_id=?1
                 AND grantee=?2 AND capability='source.process' AND resource=?3 AND enabled=1)",
                params![p, SERVICE, source],
                |r| r.get(0),
            )?;
            if !permitted {
                return Err(StoreError::Forbidden);
            }
        }
        if clock_behind(&tx, p, now)? {
            return Ok(0);
        }
        let goals = {
            let mut q=tx.prepare("SELECT e.entity_id,j.id FROM events e JOIN evaluation_jobs j USING(source_id,event_id)
               WHERE e.project_id=?1 AND e.kind='goal' AND j.status='succeeded' AND e.entity_id>?2 AND e.observed_at<=?3 AND e.occurred_at<=?3
               AND e.revision=(SELECT max(b.revision) FROM events b WHERE b.project_id=?1 AND b.kind='goal'
                 AND b.entity_id=e.entity_id AND b.observed_at<=?3 AND b.occurred_at<=?3)
               ORDER BY e.entity_id LIMIT ?4")?;
            q.query_map(params![p, cursor, iso(now), BATCH as i64], |r| {
                Ok((r.get::<_, String>(0)?, r.get::<_, i64>(1)?))
            })?
            .collect::<Result<Vec<_>, _>>()?
        };
        for (g, id) in &goals {
            let sp = tx.savepoint()?;
            match evaluate(&sp, *id, p, g, "backfill", now) {
                Ok(()) => sp.commit()?,
                Err(StoreError::Json(_) | StoreError::Time(_) | StoreError::Invalid(_)) => {
                    sp.finish()?;
                    skip(&tx, *id, p, "invalid_review_data", now)?;
                }
                Err(e) => return Err(e),
            }
        }
        let last = goals.last().map(|x| &x.0).unwrap_or(&cursor);
        changed(tx.execute("UPDATE review_config SET backfill_cursor=?1,backfill_done=?2 WHERE project_id=?3 AND backfill_cursor=?4",
            params![last,goals.len()<BATCH,p,cursor])?)?;
        tx.commit()?;
        Ok(goals.len())
    }

    pub fn review_tick(
        &mut self,
        scope: &Scope,
        clock: impl Fn() -> DateTime<Utc>,
    ) -> ResultOf<()> {
        service(scope)?;
        let projects = serde_json::to_string(scope.projects())?;
        let tx = self
            .conn
            .transaction_with_behavior(TransactionBehavior::Immediate)?;
        let now = clock();
        recover(&tx, &projects, now)?;
        promote(&tx, &projects, now)?;
        tx.commit()?;
        Ok(())
    }

    pub fn claim_review(
        &mut self,
        scope: &Scope,
        instance: &str,
        clock: impl Fn() -> DateTime<Utc>,
    ) -> ResultOf<Option<ReviewLease>> {
        self.claim_review_inner(scope, instance, clock, None)
    }

    pub(crate) fn claim_review_for_mode(
        &mut self,
        scope: &Scope,
        instance: &str,
        clock: impl Fn() -> DateTime<Utc>,
        mode: authority::ReviewMode,
    ) -> ResultOf<Option<ReviewLease>> {
        self.claim_review_inner(scope, instance, clock, Some(mode))
    }

    fn claim_review_inner(
        &mut self,
        scope: &Scope,
        instance: &str,
        clock: impl Fn() -> DateTime<Utc>,
        mode: Option<authority::ReviewMode>,
    ) -> ResultOf<Option<ReviewLease>> {
        service(scope)?;
        valid_id(instance)?;
        if instance == SERVICE {
            return Err(StoreError::Forbidden);
        }
        self.review_tick(scope, &clock)?;
        let projects = serde_json::to_string(scope.projects())?;
        let tx = self
            .conn
            .transaction_with_behavior(TransactionBehavior::Immediate)?;
        for _ in 0..BATCH {
            let now = clock();
            let next=tx.query_row("SELECT r.id FROM semantic_reviews r JOIN review_config cfg ON cfg.project_id=r.project_id, review_schedule s
              WHERE r.project_id IN (SELECT value FROM json_each(?1)) AND r.stage='fast' AND r.status='pending'
                AND r.retry_at<=?2 AND r.expires_at>?2 AND r.created_at<=?2 AND (?3 IS NULL OR cfg.runtime_mode=?3)
              ORDER BY (r.project_id>COALESCE(s.last_claim_project,'')) DESC,r.project_id,r.retry_at,r.id LIMIT 1",
              params![projects,iso(now),mode.map(|m|m.label())],|r|r.get::<_,i64>(0)).optional()?;
            let Some(id) = next else { break };
            let row = Row::load(&tx, id)?;
            if instance == row.subject {
                return Err(StoreError::Forbidden);
            }
            let Some(original) = row.revalidate(&tx, now)? else {
                continue;
            };
            let fence = row.fence.checked_add(1).ok_or(StoreError::Conflict)?;
            let request = format!("review-{id}-fast-{fence}");
            let until = add(now, 60)?.min(row.expires);
            changed(tx.execute("UPDATE semantic_reviews SET status='running',version=version+1,request_id=?1,
              lease_owner=?2,lease_until=?3,retry_at=NULL,fence=?4,reason='claimed'
              WHERE id=?5 AND version=?6 AND status='pending' AND retry_at<=?7 AND expires_at>?7 AND fence=?8",
              params![request,instance,iso(until),fence,id,row.version,iso(now),row.fence])?)?;
            tx.execute("INSERT INTO review_request_ledger(review_id,fence,stage,request_id,created_at) VALUES(?1,?2,'fast',?3,?4)",
                params![id,fence,request,iso(now)])?;
            tx.execute(
                "UPDATE review_schedule SET last_claim_project=?1 WHERE singleton=1",
                [&row.project],
            )?;
            audit(&tx, id, instance, Some("pending"), "claimed", now)?;
            tx.commit()?;
            return Ok(Some(ReviewLease {
                id,
                project: row.project,
                instance: instance.into(),
                fence,
                version: row.version + 1,
                generation: row.generation,
                request,
                original,
                until,
            }));
        }
        tx.commit()?;
        Ok(None)
    }

    /// Only the trusted worker gets the bounded note. No transaction outlives this call.
    pub fn review_input(
        &self,
        scope: &Scope,
        j: &ReviewLease,
        clock: impl Fn() -> DateTime<Utc>,
    ) -> ResultOf<Option<InferenceInput>> {
        let tx = self.conn.unchecked_transaction()?;
        let now = clock();
        if !j.owns(&tx, scope, now)? {
            return Ok(None);
        }
        let row = Row::load(&tx, j.id)?;
        match row.current(&tx, now) {
            Err(
                StoreError::Forbidden
                | StoreError::Conflict
                | StoreError::NotFound
                | StoreError::Invalid(_)
                | StoreError::Time(_)
                | StoreError::Json(_),
            ) => return Ok(None),
            other => {
                other?;
            }
        }
        let ctx = Self::context_in(&tx, &row.project, &row.goal, now)?;
        let Payload::Goal {
            note,
            mut candidates,
            required_artifact: None,
            ..
        } = ctx.goal.payload
        else {
            return Ok(None);
        };
        candidates.sort();
        tx.commit()?;
        Ok(Some(InferenceInput {
            goal_id: row.goal,
            note,
            candidates,
            draft: None,
        }))
    }

    pub fn defer_review(
        &mut self,
        scope: &Scope,
        j: &ReviewLease,
        why: ReviewDelay,
        clock: impl Fn() -> DateTime<Utc>,
    ) -> ResultOf<bool> {
        let tx = self
            .conn
            .transaction_with_behavior(TransactionBehavior::Immediate)?;
        let now = clock();
        if !j.owns(&tx, scope, now)? {
            return Ok(false);
        }
        let row = Row::load(&tx, j.id)?;
        let valid = row.revalidate(&tx, now)?.is_some();
        if valid {
            let at = clock();
            if at < now || !j.owns(&tx, scope, at)? {
                return Ok(false);
            }
            row.delay(&tx, why, at)?;
        }
        tx.commit()?;
        Ok(valid)
    }

    /// The supervisor polls this without holding a read transaction over I/O.
    pub(crate) fn review_is_current(
        &self,
        scope: &Scope,
        j: &ReviewLease,
        now: DateTime<Utc>,
    ) -> ResultOf<bool> {
        let tx = self.conn.unchecked_transaction()?;
        if !j.owns(&tx, scope, now)? {
            return Ok(false);
        }
        match Row::load(&tx, j.id)?.current(&tx, now) {
            Ok(_) => Ok(true),
            Err(
                StoreError::Forbidden
                | StoreError::Conflict
                | StoreError::NotFound
                | StoreError::Invalid(_)
                | StoreError::Time(_)
                | StoreError::Json(_),
            ) => Ok(false),
            Err(e) => Err(e),
        }
    }

    /// Fixed terminal fault codes only. No raw child output persisted.
    pub(crate) fn finish_runtime_fault(
        &mut self,
        scope: &Scope,
        j: &ReviewLease,
        context_limit: bool,
        clock: impl Fn() -> DateTime<Utc>,
    ) -> ResultOf<bool> {
        let tx = self
            .conn
            .transaction_with_behavior(TransactionBehavior::Immediate)?;
        let now = clock();
        if !j.owns(&tx, scope, now)? {
            return Ok(false);
        }
        let row = Row::load(&tx, j.id)?;
        if row.revalidate(&tx, now)?.is_none() {
            tx.commit()?;
            return Ok(false);
        }
        if context_limit {
            // This terminal transition originates from a verified running lease.
            changed(tx.execute(
                "UPDATE semantic_reviews SET status='clarify',reason='context_too_large',
                version=version+1,request_id=NULL,lease_owner=NULL,lease_until=NULL,retry_at=NULL
                WHERE id=?1 AND version=?2 AND fence=?3 AND status='running'",
                params![j.id, j.version, j.fence],
            )?)?;
            audit(
                &tx,
                j.id,
                SERVICE,
                Some("running"),
                "context_too_large",
                now,
            )?;
        } else {
            row.stop(&tx, "quarantined", "invalid_runtime_reply", SERVICE, now)?;
        }
        tx.commit()?;
        Ok(true)
    }

    // The public stub completion cannot write runtime provenance.
    pub fn complete_review(
        &mut self,
        scope: &Scope,
        j: &ReviewLease,
        request: &str,
        raw: &[u8],
        elapsed_ms: i64,
        clock: impl Fn() -> DateTime<Utc>,
    ) -> ResultOf<bool> {
        Ok(self
            .complete_as(
                scope,
                j,
                request,
                raw,
                elapsed_ms,
                authority::ReviewMode::Stub,
                clock,
            )?
            .is_some())
    }

    pub(crate) fn complete_as(
        &mut self,
        scope: &Scope,
        j: &ReviewLease,
        request: &str,
        raw: &[u8],
        elapsed_ms: i64,
        mode: authority::ReviewMode,
        clock: impl Fn() -> DateTime<Utc>,
    ) -> ResultOf<Option<Disposition>> {
        if request != j.request || elapsed_ms < 0 {
            return Ok(None);
        }
        let tx = self
            .conn
            .transaction_with_behavior(TransactionBehavior::Immediate)?;
        let now = clock();
        if !j.owns(&tx, scope, now)? {
            return Ok(None);
        }
        let row = Row::load(&tx, j.id)?;
        if authority::runtime_mode(&tx, &row.project)? != mode {
            return Err(StoreError::Forbidden);
        }
        let Some(snapshot) = row.revalidate(&tx, now)? else {
            tx.commit()?;
            return Ok(None);
        };
        let at = clock();
        if at < now || !j.owns(&tx, scope, at)? {
            return Ok(None);
        }
        let verdict = verify_link(&j.original, Some(&snapshot), raw, at, row.expires);
        let status = match verdict.disposition {
            Disposition::Rejected => "quarantined",
            Disposition::Clarify | Disposition::Unverified => "clarify",
            Disposition::VerifiedLink => "completed",
            _ => return Ok(None),
        };
        let proof = match verdict.proof {
            LinkProof::Verified => "verified",
            LinkProof::Unknown => "unknown",
            LinkProof::Rejected => "rejected",
        };
        let refs = verdict.refs.iter().map(|r| &r.short_id).collect::<Vec<_>>();
        let prompt_hash = digest(&serde_json::to_vec(&(mode.pipeline(), snapshot.hash()))?);
        let (model, quant) = mode.provenance();
        tx.execute("INSERT INTO semantic_results(review_id,stage,fence,request_id,model,quant,prompt_hash,
          candidate,cited_refs,proof,reason,elapsed_ms,verified_at) VALUES(?1,'fast',?2,?3,?4,?5,?6,?7,?8,?9,?10,?11,?12)",
            params![j.id,j.fence,request,model,quant,prompt_hash,verdict.candidate,serde_json::to_string(&refs)?,proof,verdict.reason,elapsed_ms,iso(at)])?;
        let commit = clock();
        if commit < at || !j.owns(&tx, scope, commit)? {
            return Ok(None);
        }
        changed(tx.execute("UPDATE semantic_reviews SET status=?1,version=version+1,request_id=NULL,
            lease_owner=NULL,lease_until=NULL,reason=?2 WHERE id=?3 AND version=?4 AND fence=?5 AND generation=?6
            AND status='running' AND lease_owner=?7 AND request_id=?8 AND lease_until>?9 AND expires_at>?9",
            params![status,verdict.reason,j.id,j.version,j.fence,j.generation,j.instance,request,iso(commit)])?)?;
        audit(
            &tx,
            j.id,
            &j.instance,
            Some("running"),
            verdict.reason,
            commit,
        )?;
        tx.commit()?;
        Ok(Some(verdict.disposition))
    }
}
