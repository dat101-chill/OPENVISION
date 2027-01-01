//! Local, trusted review configuration. No admin methods are HTTP handlers.
//! The service, subject, and grant epochs are derived independently of ingress
//! credentials, lease ownership, event payloads, and inference responses.
use super::*;
use crate::verifier::{AuthorityStamp, GrantEpoch, ReviewSnapshot};
use std::collections::BTreeSet;

pub const SERVICE: &str = "demo-review-service";
pub const POLICY: &str = "semantic-link-v1";
pub const PIPELINE: &str = "stub-v1.schema-v2.no-coach";

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum ReviewMode {
    Stub,
    Fake,
    Live4B,
}
impl ReviewMode {
    pub fn label(self) -> &'static str {
        match self {
            Self::Stub => "stub",
            Self::Fake => "fake",
            Self::Live4B => "live-4b",
        }
    }
    pub(super) fn pipeline(self) -> &'static str {
        match self {
            Self::Stub => PIPELINE,
            Self::Fake => "fake-v2.schema-v2.no-coach",
            Self::Live4B => "qwen3-vl-4b-q4.link-v2.schema-v2.no-coach",
        }
    }
    pub(super) fn provenance(self) -> (&'static str, &'static str) {
        match self {
            Self::Stub => ("stub", "none"),
            Self::Fake => ("fake-v2", "none"),
            Self::Live4B => ("Qwen3-VL-4B-Instruct", "Q4_K_M"),
        }
    }
}
pub(super) fn runtime_mode(c: &Connection, project: &str) -> Result<ReviewMode, StoreError> {
    let m: String = c
        .query_row(
            "SELECT runtime_mode FROM review_config WHERE project_id=?1",
            [project],
            |r| r.get(0),
        )
        .optional()?
        .ok_or(StoreError::Forbidden)?;
    match m.as_str() {
        "stub" => Ok(ReviewMode::Stub),
        "fake" => Ok(ReviewMode::Fake),
        "live-4b" => Ok(ReviewMode::Live4B),
        _ => Err(StoreError::Forbidden),
    }
}

type Mapping = (String, String, String);

pub(super) fn mapped_sources(c: &Connection, project: &str) -> Result<Vec<Mapping>, StoreError> {
    let mut st = c.prepare_cached(
        "SELECT kind,source_id,project_ref FROM source_mappings
         WHERE project_id=?1 AND kind IN ('goal','build') ORDER BY kind",
    )?;
    let rows = st.query_map([project], |r| Ok((r.get(0)?, r.get(1)?, r.get(2)?)))?;
    let mappings = rows.collect::<Result<Vec<Mapping>, _>>()?;
    if mappings.len() != 2 {
        return Err(StoreError::Forbidden);
    }
    Ok(mappings)
}

fn source_ids(c: &Connection, project: &str) -> Result<BTreeSet<String>, StoreError> {
    Ok(mapped_sources(c, project)?
        .into_iter()
        .map(|(_, id, _)| id)
        .collect())
}

pub(super) fn configured(c: &Connection, project: &str) -> Result<bool, StoreError> {
    Ok(c.query_row(
        "SELECT EXISTS(SELECT 1 FROM review_config WHERE project_id=?1)",
        [project],
        |r| r.get(0),
    )?)
}

fn checked_epoch(value: i64) -> Result<u64, StoreError> {
    u64::try_from(value)
        .ok()
        .filter(|v| *v > 0)
        .ok_or(StoreError::Forbidden)
}

fn epoch(
    c: &Connection,
    project: &str,
    principal: &str,
    capability: &str,
    resource: &str,
) -> Result<GrantEpoch, StoreError> {
    let value = c
        .prepare_cached(
            "SELECT epoch FROM project_grants
         WHERE project_id=?1 AND grantee=?2 AND capability=?3 AND resource=?4 AND enabled=1",
        )?
        .query_row(params![project, principal, capability, resource], |r| {
            r.get(0)
        })
        .optional()?
        .ok_or(StoreError::Forbidden)?;
    Ok(GrantEpoch::new(
        principal,
        capability,
        resource,
        checked_epoch(value)?,
    ))
}

/// Additional project permission for an already authenticated actor.
pub fn require(
    c: &Connection,
    project: &str,
    subject: &str,
    capability: &str,
) -> Result<(), StoreError> {
    epoch(c, project, subject, capability, "project").map(|_| ())
}

/// The existing incident/inbox format has no per-recipient key. A mixed or
/// disabled binding must block the whole shared view, even after AI is off.
/// Legacy history has no owner epoch, so it stays closed after a handover.
/// Revoking the service's review.run does not disable the deterministic path.
pub fn project_access(c: &Connection, scope: &Scope, project: &str) -> Result<(), StoreError> {
    if !scope.can_read(project) {
        return Err(StoreError::Forbidden);
    }
    if !configured(c, project)? {
        return Ok(());
    }
    let exclusive: bool = c.query_row(
        "SELECT EXISTS(SELECT 1 FROM review_config WHERE project_id=?1 AND legacy_shared=0)
         AND EXISTS(SELECT 1 FROM owner_bindings WHERE project_id=?1 AND goal_id='')
         AND NOT EXISTS(SELECT 1 FROM owner_bindings
                        WHERE project_id=?1 AND (enabled=0 OR subject_id!=?2))",
        params![project, scope.actor()],
        |r| r.get(0),
    )?;
    if !exclusive || scope.actor() == SERVICE {
        return Err(StoreError::Forbidden);
    }
    for source in source_ids(c, project)? {
        epoch(c, project, scope.actor(), "source.process", &source)?;
    }
    Ok(())
}

/// Scope a card list before pagination. Check each goal binding separately.
pub fn authorize_project(
    c: &Connection,
    project: &str,
    subject: &str,
) -> Result<Vec<GrantEpoch>, StoreError> {
    let enabled: bool = c.query_row(
        "SELECT EXISTS(SELECT 1 FROM review_config WHERE project_id=?1 AND enabled=1)",
        [project],
        |r| r.get(0),
    )?;
    if !enabled || subject == SERVICE {
        return Err(StoreError::Forbidden);
    }
    let mut grants = vec![
        epoch(c, project, subject, "review.read", "project")?,
        epoch(c, project, SERVICE, "review.run", "project")?,
    ];
    for source in source_ids(c, project)? {
        for actor in [subject, SERVICE] {
            grants.push(epoch(c, project, actor, "source.process", &source)?);
        }
    }
    grants.sort();
    Ok(grants)
}

/// Resolve in the caller's current read or write transaction. Never filter out
/// a disabled exact binding before selecting it, or it would fall back to default.
pub fn resolve(c: &Connection, project: &str, goal: &str) -> Result<AuthorityStamp, StoreError> {
    valid_id(project)?;
    valid_id(goal)?;
    let (subject, owner_epoch, enabled): (String, i64, bool) = c
        .query_row(
            "SELECT subject_id,owner_epoch,enabled FROM owner_bindings
         WHERE project_id=?1 AND goal_id IN ('',?2) ORDER BY goal_id DESC LIMIT 1",
            params![project, goal],
            |r| Ok((r.get(0)?, r.get(1)?, r.get(2)?)),
        )
        .optional()?
        .ok_or(StoreError::Forbidden)?;
    if !enabled {
        return Err(StoreError::Forbidden);
    }
    let grants = authorize_project(c, project, &subject)?;
    AuthorityStamp::new(
        project,
        &subject,
        SERVICE,
        checked_epoch(owner_epoch)?,
        grants,
    )
}

/// Recheck the stamp before touching the ledger. The queue already holds a
/// transaction. Standalone callers get the same consistent read boundary.
pub fn snapshot_in(
    c: &Connection,
    project: &str,
    goal: &str,
    cutoff: DateTime<Utc>,
    authority: AuthorityStamp,
) -> Result<ReviewSnapshot, StoreError> {
    let read = |tx: &Connection| {
        if resolve(tx, project, goal)? != authority {
            return Err(StoreError::Forbidden);
        }
        DataStore::snapshot_from_ledger(
            tx,
            project,
            goal,
            cutoff,
            SERVICE,
            authority,
            (POLICY, runtime_mode(tx, project)?.pipeline(), true),
        )
    };
    if c.is_autocommit() {
        let tx = c.unchecked_transaction()?;
        let result = read(&tx)?;
        tx.commit()?;
        Ok(result)
    } else {
        read(c)
    }
}

fn invalidate(
    tx: &Connection,
    project: &str,
    target: &str,
    reason: &str,
    at: DateTime<Utc>,
) -> Result<(), StoreError> {
    if tx.execute(
        "UPDATE review_config SET backfill_cursor='',backfill_done=0 WHERE project_id=?1",
        [project],
    )? != 1
    {
        return Err(StoreError::Forbidden);
    }
    tx.execute(
        "INSERT INTO workflow_audit(trace_id,project_id,subject_id,actor,service_id,object_kind,reason_code,at)
         VALUES ('admin-'||?5,?1,NULLIF(?2,?3),'local-review-admin',?3,'authority',?4,?5)",
        params![project, target, SERVICE, reason, iso(at)],
    )?;
    super::semantic_review::invalidate_grants(tx, project, at)?;
    Ok(())
}

fn check_subject(owner: &str) -> Result<(), StoreError> {
    valid_id(owner)?;
    if owner == SERVICE {
        return Err(StoreError::Forbidden);
    }
    Ok(())
}

impl DataStore {
    /// Trusted demo provisioning only. Restarting must never restore revoked
    /// grants, change a binding, or toggle a disabled project back on.
    pub fn enable_reviews(
        &mut self,
        project: &str,
        owner: &str,
        now: DateTime<Utc>,
    ) -> Result<(), StoreError> {
        self.enable_reviews_with_runtime(project, owner, now, ReviewMode::Stub)
    }

    pub fn review_mode(&self, project: &str) -> Result<ReviewMode, StoreError> {
        runtime_mode(&self.conn, project)
    }

    pub fn enable_reviews_with_runtime(
        &mut self,
        project: &str,
        owner: &str,
        now: DateTime<Utc>,
        mode: ReviewMode,
    ) -> Result<(), StoreError> {
        valid_id(project)?;
        check_subject(owner)?;
        let tx = self
            .conn
            .transaction_with_behavior(TransactionBehavior::Immediate)?;
        if !configured(&tx, project)? {
            let sources = source_ids(&tx, project)?;
            let at = iso(now);
            tx.execute(
                "INSERT INTO review_config(project_id,enabled,runtime_mode) VALUES (?1,1,?2)",
                params![project, mode.label()],
            )?;
            tx.execute(
                "INSERT INTO owner_bindings(project_id,goal_id,subject_id,owner_epoch,enabled,updated_at)
                 VALUES (?1,'',?2,1,1,?3)",
                params![project, owner, at],
            )?;
            let grant = |who: &str, capability: &str, resource: &str| {
                tx.execute(
                    "INSERT INTO project_grants(project_id,grantee,capability,resource,enabled,epoch,updated_at)
                     VALUES (?1,?2,?3,?4,1,1,?5)",
                    params![project, who, capability, resource, at],
                )
            };
            for capability in ["review.read", "review.cancel", "review.retry"] {
                grant(owner, capability, "project")?;
            }
            grant(SERVICE, "review.run", "project")?;
            for source in sources {
                grant(owner, "source.process", &source)?;
                grant(SERVICE, "source.process", &source)?;
            }
        } else if runtime_mode(&tx, project)? != mode {
            return Err(StoreError::Conflict);
        }
        tx.commit()?;
        Ok(())
    }

    /// Toggling AI must invalidate outstanding stamps even after a rapid
    /// disable/re-enable, without restoring the service's actual permission.
    pub fn set_reviews_enabled(
        &mut self,
        project: &str,
        enabled: bool,
        now: DateTime<Utc>,
    ) -> Result<(), StoreError> {
        valid_id(project)?;
        let tx = self
            .conn
            .transaction_with_behavior(TransactionBehavior::Immediate)?;
        if enabled && !configured(&tx, project)? {
            return Err(StoreError::Forbidden);
        }
        if tx.execute(
            "UPDATE review_config SET enabled=?2 WHERE project_id=?1 AND enabled!=?2",
            params![project, enabled],
        )? == 1
        {
            if tx.execute(
                "UPDATE project_grants SET epoch=epoch+1,updated_at=?3
                 WHERE project_id=?1 AND grantee=?2 AND capability='review.run' AND resource='project'",
                params![project, SERVICE, iso(now)],
            )? != 1 {
                return Err(StoreError::Forbidden);
            }
            invalidate(
                &tx,
                project,
                SERVICE,
                if enabled {
                    "reviews_enabled"
                } else {
                    "reviews_disabled"
                },
                now,
            )?;
        }
        tx.commit()?;
        Ok(())
    }

    pub fn review_authority(
        &self,
        project: &str,
        goal: &str,
    ) -> Result<AuthorityStamp, StoreError> {
        let tx = self.conn.unchecked_transaction()?;
        let result = resolve(&tx, project, goal)?;
        tx.commit()?;
        Ok(result)
    }

    /// Empty goal denotes the project default. The first exact binding starts
    /// above the default epoch, even if both name the same owner.
    pub fn bind_review_owner(
        &mut self,
        project: &str,
        goal: &str,
        subject: &str,
        enabled: bool,
        now: DateTime<Utc>,
    ) -> Result<(), StoreError> {
        valid_id(project)?;
        if !goal.is_empty() {
            valid_id(goal)?;
        }
        check_subject(subject)?;
        let tx = self
            .conn
            .transaction_with_behavior(TransactionBehavior::Immediate)?;
        // Compare with the prior binding before the upsert erases it. This flag
        // is deliberately persistent even if a project later has one owner again.
        tx.execute(
            "UPDATE review_config SET legacy_shared=1 WHERE project_id=?1 AND legacy_shared=0
             AND EXISTS(SELECT 1 FROM owner_bindings WHERE project_id=?1 AND subject_id!=?2)",
            params![project, subject],
        )?;
        let changed = tx.execute(
            "INSERT INTO owner_bindings(project_id,goal_id,subject_id,owner_epoch,enabled,updated_at)
             VALUES (?1,?2,?3,1+(SELECT owner_epoch FROM owner_bindings WHERE project_id=?1 AND goal_id=''),?4,?5)
             ON CONFLICT(project_id,goal_id) DO UPDATE
             SET subject_id=excluded.subject_id,owner_epoch=owner_epoch+1,enabled=excluded.enabled,updated_at=excluded.updated_at
             WHERE subject_id!=excluded.subject_id OR enabled!=excluded.enabled",
            params![project, goal, subject, enabled, iso(now)],
        )?;
        if changed == 1 {
            invalidate(
                &tx,
                project,
                subject,
                if enabled {
                    "owner_bound"
                } else {
                    "owner_disabled"
                },
                now,
            )?;
        }
        tx.commit()?;
        Ok(())
    }

    pub fn set_review_grant(
        &mut self,
        project: &str,
        grantee: &str,
        capability: &str,
        resource: &str,
        enabled: bool,
        now: DateTime<Utc>,
    ) -> Result<(), StoreError> {
        valid_id(project)?;
        valid_id(grantee)?;
        let tx = self
            .conn
            .transaction_with_behavior(TransactionBehavior::Immediate)?;
        let allowed = match capability {
            "source.process" => source_ids(&tx, project)?.contains(resource),
            "review.read" | "review.cancel" | "review.retry" => {
                grantee != SERVICE && resource == "project"
            }
            "review.run" => grantee == SERVICE && resource == "project",
            _ => false,
        };
        if !allowed {
            return Err(StoreError::Forbidden);
        }
        let changed = tx.execute(
            "INSERT INTO project_grants(project_id,grantee,capability,resource,enabled,epoch,updated_at)
             VALUES (?1,?2,?3,?4,?5,1,?6)
             ON CONFLICT(project_id,grantee,capability,resource) DO UPDATE
             SET enabled=excluded.enabled,epoch=epoch+1,updated_at=excluded.updated_at
             WHERE enabled!=excluded.enabled",
            params![project, grantee, capability, resource, enabled, iso(now)],
        )?;
        if changed == 1 {
            invalidate(
                &tx,
                project,
                grantee,
                if enabled {
                    "grant_enabled"
                } else {
                    "grant_revoked"
                },
                now,
            )?;
        }
        tx.commit()?;
        Ok(())
    }
}
