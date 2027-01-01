//! Subject-specific views. Resolve grants and re-read facts in the same SQLite
//! read transaction. The stored prompt, note and model output are never served.
use super::*;
use crate::verifier::EvidenceRef;
use serde::Serialize;

#[derive(Serialize)]
pub(crate) struct ReviewCard {
    id: i64,
    goal_id: String,
    goal_revision: i64,
    version: i64,
    generation: i64,
    status: String,
    verdict: Option<&'static str>,
    candidate: Option<String>,
    refs: Vec<EvidenceRef>,
    reason: Option<String>,
    created_at: String,
    visible_at: String,
    verified_at: Option<String>,
    as_of: DateTime<Utc>,
    stale: bool,
}

// Filter eligibility before LIMIT so a page cannot disclose the number of
// hidden reviews or end early on an obsolete owner/grant epoch. An existing
// disabled per-goal binding masks the default, just as in authority::resolve.
const PAGE: &str = "
    SELECT r.id, r.goal_id, r.goal_revision, r.version, r.generation, r.status,
           r.snapshot_hash, r.created_at, r.expires_at, COALESCE(s.reason,r.reason) reason,
           s.candidate, s.cited_refs, s.proof, s.verified_at
      FROM semantic_reviews r
      JOIN owner_bindings o ON o.project_id=r.project_id
       AND o.goal_id=COALESCE((SELECT b.goal_id FROM owner_bindings b
                WHERE b.project_id=r.project_id AND b.goal_id=r.goal_id),'')
       AND o.enabled=1 AND o.subject_id=r.subject_id AND o.owner_epoch=r.owner_epoch
      LEFT JOIN semantic_results s ON s.review_id=r.id AND s.stage=r.stage
     WHERE r.project_id=?1 AND r.subject_id=?2 AND r.grant_vector=?3 AND r.service_id=?4
       AND r.id>?5 AND r.id<=?6
     ORDER BY r.id LIMIT ?7";

impl DataStore {
    pub(crate) fn review_page(
        &self,
        scope: &Scope,
        project: &str,
        after: i64,
        limit: i64,
    ) -> Result<Vec<ReviewCard>, StoreError> {
        if after < 0 || !(1..=100).contains(&limit) {
            return Err(StoreError::Invalid("invalid review page".into()));
        }
        self.review_range(scope, project, after, i64::MAX, limit)
    }

    pub(crate) fn review_card(
        &self,
        scope: &Scope,
        project: &str,
        id: i64,
    ) -> Result<ReviewCard, StoreError> {
        if id <= 0 {
            return Err(StoreError::Invalid("invalid review id".into()));
        }
        self.review_range(scope, project, id - 1, id, 1)?
            .pop()
            .ok_or(StoreError::NotFound)
    }

    fn review_range(
        &self,
        scope: &Scope,
        project: &str,
        after: i64,
        through: i64,
        limit: i64,
    ) -> Result<Vec<ReviewCard>, StoreError> {
        if !scope.can_read(project) {
            return Err(StoreError::Forbidden);
        }
        valid_id(project)?;
        let tx = self.conn.unchecked_transaction()?;
        let grants = authority::authorize_project(&tx, project, scope.actor())?;
        let now = Utc::now();
        let mut cards = Vec::new();
        {
            let mut st = tx.prepare(PAGE)?;
            let mut rows = st.query(params![
                project,
                scope.actor(),
                serde_json::to_string(&grants)?,
                authority::SERVICE,
                after,
                through,
                limit
            ])?;
            while let Some(r) = rows.next()? {
                cards.push(current_card(&tx, scope, project, now, r)?);
            }
        }
        tx.commit()?;
        Ok(cards)
    }
}

fn current_card(
    c: &Connection,
    scope: &Scope,
    project: &str,
    now: DateTime<Utc>,
    row: &rusqlite::Row<'_>,
) -> Result<ReviewCard, StoreError> {
    let goal_id: String = row.get("goal_id")?;
    let stamp = authority::resolve(c, project, &goal_id)?;
    if stamp.subject() != scope.actor() {
        return Err(StoreError::Forbidden);
    }
    let snapshot = match authority::snapshot_in(c, project, &goal_id, now, stamp) {
        Ok(s) => Some(s),
        Err(
            StoreError::NotFound
            | StoreError::Invalid(_)
            | StoreError::Json(_)
            | StoreError::Time(_),
        ) => None,
        Err(e) => return Err(e),
    };
    let hash: String = row.get("snapshot_hash")?;
    let status: String = row.get("status")?;
    let created_at: String = row.get("created_at")?;
    let expires_at: String = row.get("expires_at")?;
    let pending = matches!(status.as_str(), "waiting_capacity" | "pending" | "running");
    let expired = pending && now >= dt(&expires_at)?;
    let stale = status == "superseded"
        || semantic_review::clock_behind(c, project, now)?
        || expired
        || now < dt(&created_at)?
        || snapshot.as_ref().is_none_or(|s| s.hash() != hash);
    let mut card = ReviewCard {
        id: row.get("id")?,
        goal_id,
        goal_revision: row.get("goal_revision")?,
        version: row.get("version")?,
        generation: row.get("generation")?,
        status,
        verdict: None,
        candidate: None,
        refs: Vec::new(),
        reason: row.get("reason")?,
        visible_at: created_at.clone(),
        created_at,
        verified_at: row.get("verified_at")?,
        as_of: now,
        stale,
    };
    if stale {
        card.verdict = Some("clarify");
        card.reason = Some(
            if expired {
                "review_expired"
            } else {
                "snapshot_changed_or_stale"
            }
            .into(),
        );
        return Ok(card);
    }
    let Some(snapshot) = snapshot else {
        return Ok(card);
    };
    // Rebuild references from the current, authorized ledger. Only the verified
    // short IDs are persisted as citations. The stub never creates an action.
    let cited: Option<String> = row.get("cited_refs")?;
    if let Some(raw) = cited {
        for id in serde_json::from_str::<Vec<String>>(&raw)? {
            let Some(reference) = snapshot.refs().iter().find(|r| r.short_id == id) else {
                return Err(StoreError::Conflict);
            };
            card.refs.push(reference.clone());
        }
    } else if card.status != "cancelled" {
        card.refs = snapshot.refs().to_vec();
    }
    let proof: Option<String> = row.get("proof")?;
    let suggestion: Option<String> = row.get("candidate")?;
    if matches!(card.status.as_str(), "clarify" | "completed")
        && proof.as_deref() == Some("unknown")
        && let Some(id) = suggestion
        && card.refs.iter().any(|r| r.kind == "goal")
        && card
            .refs
            .iter()
            .any(|r| r.kind == "build" && r.entity_id == id)
    {
        card.candidate = Some(id);
        card.verdict = Some("unverified");
    } else if !pending && card.status != "cancelled" {
        card.verdict = Some("clarify");
    }
    Ok(card)
}
