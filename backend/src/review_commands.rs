//! Internal lifecycle only. No action, alert, or grant is created by either command.
use super::*;

#[derive(Clone, Copy, serde::Serialize)]
enum Operation<'a> {
    Cancel(&'a str),
    Retry(i64),
}

struct Command<'a> {
    project: &'a str,
    id: i64,
    version: i64,
    key: &'a str,
    operation: Operation<'a>,
}

impl DataStore {
    // HTTP passes None so the clock is sampled only after BEGIN IMMEDIATE.
    // A fixed timestamp is supported for deterministic, trusted lab tests.
    pub fn cancel_review(
        &mut self,
        scope: &Scope,
        project: &str,
        id: i64,
        expected_version: i64,
        reason: &str,
        key: &str,
        now: impl Into<Option<DateTime<Utc>>>,
    ) -> ResultOf<i64> {
        Command {
            project,
            id,
            version: expected_version,
            key,
            operation: Operation::Cancel(reason),
        }
        .run(self, scope, now.into())
    }

    pub fn retry_review(
        &mut self,
        scope: &Scope,
        project: &str,
        id: i64,
        expected_version: i64,
        expected_generation: i64,
        key: &str,
        now: impl Into<Option<DateTime<Utc>>>,
    ) -> ResultOf<i64> {
        Command {
            project,
            id,
            version: expected_version,
            key,
            operation: Operation::Retry(expected_generation),
        }
        .run(self, scope, now.into())
    }
}

impl Command<'_> {
    fn run(self, db: &mut DataStore, scope: &Scope, now: Option<DateTime<Utc>>) -> ResultOf<i64> {
        if !scope.can_read(self.project) {
            return Err(StoreError::Forbidden);
        }
        valid_id(self.project)?;
        valid_id(self.key)?;
        if self.version <= 0 || self.id <= 0 {
            return Err(StoreError::Invalid("invalid review id or version".into()));
        }
        let capability = match self.operation {
            Operation::Cancel("user_request" | "not_needed") => "review.cancel",
            Operation::Retry(generation) if generation >= 0 => "review.retry",
            _ => {
                return Err(StoreError::Invalid(
                    "invalid review reason or generation".into(),
                ));
            }
        };
        let tx = db
            .conn
            .transaction_with_behavior(TransactionBehavior::Immediate)?;
        let now = now.unwrap_or_else(Utc::now);
        let actor = scope.actor();
        authority::authorize_project(&tx, self.project, actor)?;
        authority::require(&tx, self.project, actor, capability)?;
        // Scope the lookup itself, including errors and retries of old receipts.
        let scoped_id: i64 = tx
            .query_row(
                "SELECT id FROM semantic_reviews WHERE id=?1 AND project_id=?2 AND subject_id=?3",
                params![self.id, self.project, actor],
                |r| r.get(0),
            )
            .optional()?
            .ok_or(StoreError::NotFound)?;
        let review = Row::load(&tx, scoped_id)?;
        let (stamp, snapshot) = match review.current(&tx, now) {
            Err(StoreError::Invalid(_) | StoreError::NotFound) => return Err(StoreError::Conflict),
            other => other?,
        };
        // Do not persist caller-supplied keys in clear text. The digest includes
        // the target, even when the same principal addresses two of their cards.
        let key = digest(self.key.as_bytes());
        let body = digest(&serde_json::to_vec(&(
            self.id,
            self.version,
            self.operation,
        ))?);
        let prior: Option<(String, i64)> = tx
            .query_row(
                "SELECT body_digest,resource_id FROM request_receipts
             WHERE project_id=?1 AND actor=?2 AND operation=?3 AND idempotency_key=?4",
                params![self.project, actor, capability, key],
                |r| Ok((r.get(0)?, r.get(1)?)),
            )
            .optional()?;
        if let Some((saved, id)) = prior {
            if saved != body {
                return Err(StoreError::Conflict);
            }
            tx.commit()?;
            return Ok(id);
        }
        if review.version != self.version {
            return Err(StoreError::Conflict);
        }
        let id = match self.operation {
            Operation::Cancel(reason) => {
                if review.expires <= now
                    || !matches!(
                        review.status.as_str(),
                        "pending" | "waiting_capacity" | "running"
                    )
                {
                    return Err(StoreError::Conflict);
                }
                review.stop(&tx, "cancelled", reason, actor, now)?;
                tx.execute(
                    "INSERT INTO review_cancel_markers(project_id,subject_id,goal_id,facts_hash,last_cancelled_review,at)
                     VALUES(?1,?2,?3,?4,?5,?6)
                     ON CONFLICT(project_id,subject_id,goal_id,facts_hash)
                     DO UPDATE SET last_cancelled_review=excluded.last_cancelled_review,at=excluded.at",
                    params![self.project,actor,review.goal,review.facts,self.id,iso(now)]
                )?;
                self.id
            }
            Operation::Retry(expected) => {
                if review.generation != expected
                    || !matches!(review.status.as_str(), "cancelled" | "expired" | "clarify")
                {
                    return Err(StoreError::Conflict);
                }
                // The terminal source row stays immutable. Serialize the
                // generation check and insertion under the same writer lock.
                let newer: bool = tx.query_row(
                    "SELECT EXISTS(SELECT 1 FROM semantic_reviews WHERE project_id=?1 AND goal_id=?2
                     AND subject_id=?3 AND snapshot_hash=?4 AND generation>?5)",
                    params![self.project,review.goal,actor,review.hash,expected], |r| r.get(0)
                )?;
                if newer {
                    return Err(StoreError::Conflict);
                }
                let generation = expected.checked_add(1).ok_or(StoreError::Conflict)?;
                Need {
                    project: self.project,
                    goal: &review.goal,
                    origin: review.origin,
                    trigger: "owner",
                    stamp: &stamp,
                    snapshot: &snapshot,
                }
                .insert(&tx, generation, now)?
            }
        };
        tx.execute(
            "INSERT INTO request_receipts(project_id,actor,operation,idempotency_key,body_digest,resource_id,result_code,at)
             VALUES(?1,?2,?3,?4,?5,?6,200,?7)",
            params![self.project,actor,capability,key,body,id,iso(now)],
        )?;
        tx.commit()?;
        Ok(id)
    }
}
