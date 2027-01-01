use crate::domain::*;
use chrono::{DateTime, SecondsFormat, Utc};
use rusqlite::{Connection, OptionalExtension, TransactionBehavior, params};
use std::{path::Path, time::Duration};

#[derive(Debug, thiserror::Error)]
pub enum StoreError {
    #[error("permission denied")]
    Forbidden,
    #[error("conflicting event or mapping")]
    Conflict,
    #[error("invalid input: {0}")]
    Invalid(String),
    #[error("not found")]
    NotFound,
    #[error("storage failure")]
    Db(#[from] rusqlite::Error),
    #[error("stored data invalid")]
    Json(#[from] serde_json::Error),
    #[error("stored timestamp invalid")]
    Time(#[from] chrono::ParseError),
    #[error("unsupported database version")]
    Version,
}
pub struct DataStore {
    conn: Connection,
}
fn iso(t: DateTime<Utc>) -> String {
    t.to_rfc3339_opts(SecondsFormat::Micros, true)
}
fn dt(s: &str) -> Result<DateTime<Utc>, StoreError> {
    Ok(DateTime::parse_from_rfc3339(s)?.with_timezone(&Utc))
}
type RowData = (
    String,
    String,
    String,
    String,
    String,
    String,
    i64,
    String,
    String,
    String,
);
fn row(r: &rusqlite::Row<'_>) -> rusqlite::Result<RowData> {
    Ok((
        r.get(0)?,
        r.get(1)?,
        r.get(2)?,
        r.get(3)?,
        r.get(4)?,
        r.get(5)?,
        r.get(6)?,
        r.get(7)?,
        r.get(8)?,
        r.get(9)?,
    ))
}
fn fact(r: &RowData) -> Result<Fact, StoreError> {
    Ok(Fact {
        source_id: r.0.clone(),
        event_id: r.1.clone(),
        project_id: r.3.clone(),
        entity_id: r.5.clone(),
        revision: r
            .6
            .try_into()
            .map_err(|_| StoreError::Invalid("invalid stored revision".into()))?,
        occurred_at: dt(&r.7)?,
        observed_at: dt(&r.8)?,
        payload: serde_json::from_str(&r.9)?,
    })
}
const COLUMNS: &str = "source_id,event_id,project_ref,project_id,kind,entity_id,revision,occurred_at,observed_at,payload";
impl DataStore {
    pub fn memory() -> Result<Self, StoreError> {
        Self::from_conn(Connection::open_in_memory()?)
    }
    pub fn open(path: impl AsRef<Path>) -> Result<Self, StoreError> {
        Self::from_conn(Connection::open(path)?)
    }
    fn from_conn(mut conn: Connection) -> Result<Self, StoreError> {
        conn.busy_timeout(Duration::from_secs(5))?;
        conn.execute_batch("PRAGMA foreign_keys=ON; PRAGMA journal_mode=WAL;")?;
        let tx = conn.transaction_with_behavior(TransactionBehavior::Immediate)?;
        let v: i64 = tx.query_row("PRAGMA user_version", [], |r| r.get(0))?;
        if !(0..=8).contains(&v) {
            return Err(StoreError::Version);
        }
        if v == 0 {
            tx.execute_batch(include_str!("../migrations/001_init.sql"))?;
        }
        if v <= 1 {
            tx.execute_batch(include_str!("../migrations/002_worker.sql"))?;
        }
        if v <= 2 {
            tx.execute_batch(include_str!("../migrations/003_scheduler.sql"))?;
            worker::backfill_deadlines(&tx)?;
        }
        if v <= 3 {
            tx.execute_batch(include_str!("../migrations/004_local_inbox.sql"))?;
        }
        if v <= 4 {
            tx.execute_batch(include_str!("../migrations/004b_worker_fanout.sql"))?;
        }
        if v <= 5 {
            tx.execute_batch(include_str!("../migrations/005_semantic_review.sql"))?;
        }
        if v <= 6 {
            tx.execute_batch(include_str!("../migrations/006_review_runtime.sql"))?;
        }
        if v <= 7 {
            tx.execute_batch(include_str!("../migrations/007_live_review_mode.sql"))?;
        }
        tx.commit()?;
        Ok(Self { conn })
    }
    pub fn register_source(&mut self, id: &str, label: &str) -> Result<(), StoreError> {
        valid_id(id)?;
        if label.trim().is_empty() || label.len() > 256 {
            return Err(StoreError::Invalid("source label".into()));
        }
        self.conn.execute(
            "INSERT OR IGNORE INTO sources(id,label) VALUES(?1,?2)",
            params![id, label],
        )?;
        Ok(())
    }
    pub fn map_project(
        &mut self,
        source: &str,
        reference: &str,
        project: &str,
        kind: Kind,
    ) -> Result<(), StoreError> {
        for id in [source, reference, project] {
            valid_id(id)?
        }
        let k = kind.name();
        let tx = self
            .conn
            .transaction_with_behavior(TransactionBehavior::Immediate)?;
        let existing:Option<String>=tx.query_row("SELECT project_id FROM source_mappings WHERE source_id=?1 AND project_ref=?2 AND kind=?3",params![source,reference,k],|r|r.get(0)).optional()?;
        if let Some(p) = existing {
            if p == project {
                tx.commit()?;
                return Ok(());
            }
            return Err(StoreError::Conflict);
        }
        let authority: bool = tx.query_row(
            "SELECT EXISTS(SELECT 1 FROM source_mappings WHERE project_id=?1 AND kind=?2)",
            params![project, k],
            |r| r.get(0),
        )?;
        if authority {
            return Err(StoreError::Conflict);
        }
        let known: bool = tx.query_row(
            "SELECT EXISTS(SELECT 1 FROM sources WHERE id=?1)",
            [source],
            |r| r.get(0),
        )?;
        if !known {
            return Err(StoreError::Invalid("unregistered source".into()));
        }
        tx.execute("INSERT OR IGNORE INTO projects(id) VALUES(?1)", [project])?;
        tx.execute(
            "INSERT INTO source_mappings VALUES(?1,?2,?3,?4)",
            params![source, reference, project, k],
        )?;
        tx.commit()?;
        Ok(())
    }
    pub fn ingest(
        &mut self,
        scope: &Scope,
        e: &EventInput,
        observed: DateTime<Utc>,
    ) -> Result<IngestResult, StoreError> {
        if !scope.can_ingest(&e.source_id) {
            return Err(StoreError::Forbidden);
        }
        e.validate(observed)?;
        let kind = e.payload.kind().name();
        let occurred = iso(e.occurred_at);
        let observed = iso(observed);
        let payload = serde_json::to_string(&e.payload)?;
        let revision = e.revision as i64;
        let tx = self
            .conn
            .transaction_with_behavior(TransactionBehavior::Immediate)?;
        let project:Option<String>=tx.query_row("SELECT project_id FROM source_mappings WHERE source_id=?1 AND project_ref=?2 AND kind=?3",params![e.source_id,e.project_ref,kind],|r|r.get(0)).optional()?;
        let project = project
            .filter(|p| scope.can_read(p))
            .ok_or(StoreError::Forbidden)?;
        let old: Option<RowData> = tx
            .query_row(
                &format!("SELECT {COLUMNS} FROM events WHERE source_id=?1 AND event_id=?2"),
                params![e.source_id, e.event_id],
                row,
            )
            .optional()?;
        if let Some(old) = old {
            if old.2 != e.project_ref
                || old.3 != project
                || old.4 != kind
                || old.5 != e.entity_id
                || old.6 != revision
                || old.7 != occurred
                || old.9 != payload
            {
                return Err(StoreError::Conflict);
            }
            let f = fact(&old)?;
            tx.commit()?;
            return Ok(IngestResult {
                inserted: false,
                fact: f,
            });
        }
        let collision:bool=tx.query_row("SELECT EXISTS(SELECT 1 FROM events WHERE source_id=?1 AND project_id=?2 AND kind=?3 AND entity_id=?4 AND revision=?5)",params![e.source_id,project,kind,e.entity_id,revision],|r|r.get(0))?;
        if collision {
            return Err(StoreError::Conflict);
        }
        tx.execute(
            "INSERT INTO events VALUES(?1,?2,?3,?4,?5,?6,?7,?8,?9,?10)",
            params![
                e.source_id,
                e.event_id,
                e.project_ref,
                project,
                kind,
                e.entity_id,
                revision,
                occurred,
                observed,
                payload
            ],
        )?;
        tx.execute(
            "INSERT INTO evaluation_jobs(source_id,event_id,created_at) VALUES(?1,?2,?3)",
            params![e.source_id, e.event_id, observed],
        )?;
        if let Payload::Goal { deadline, .. } = &e.payload {
            worker::schedule_deadline(&tx, tx.last_insert_rowid(), *deadline)?;
        }
        tx.execute("INSERT INTO audit_log(actor,event_type,source_id,event_id,project_id,at) VALUES(?1,'ingested',?2,?3,?4,?5)",params![scope.actor(),e.source_id,e.event_id,project,observed])?;
        let inserted = Fact {
            source_id: e.source_id.clone(),
            event_id: e.event_id.clone(),
            project_id: project,
            entity_id: e.entity_id.clone(),
            revision: e.revision,
            occurred_at: e.occurred_at,
            observed_at: dt(&observed)?,
            payload: e.payload.clone(),
        };
        tx.commit()?;
        Ok(IngestResult {
            inserted: true,
            fact: inserted,
        })
    }
    pub fn state(
        &self,
        scope: &Scope,
        project: &str,
        cutoff: DateTime<Utc>,
    ) -> Result<Vec<Fact>, StoreError> {
        if !scope.can_read(project) {
            return Err(StoreError::Forbidden);
        }
        valid_id(project)?;
        let ts = iso(cutoff);
        let sql = format!(
            "WITH ranked AS (SELECT {COLUMNS}, ROW_NUMBER() OVER(PARTITION BY kind,entity_id ORDER BY revision DESC) AS rn FROM events WHERE project_id=?1 AND observed_at<=?2 AND occurred_at<=?2) SELECT {COLUMNS} FROM ranked WHERE rn=1 ORDER BY kind,entity_id"
        );
        let tx = self.conn.unchecked_transaction()?;
        authority::project_access(&tx, scope, project)?;
        let mut st = tx.prepare(&sql)?;
        let iter = st.query_map(params![project, ts], row)?;
        iter.map(|r| fact(&r?)).collect()
    }
    /// Fetch only one goal and its <=16 candidate artifacts, not the full project.
    /// A read transaction pins the SQLite snapshot across all bounded lookups.
    pub fn context(
        &self,
        scope: &Scope,
        project: &str,
        goal_id: &str,
        cutoff: DateTime<Utc>,
    ) -> Result<GoalContext, StoreError> {
        if !scope.can_read(project) {
            return Err(StoreError::Forbidden);
        }
        valid_id(project)?;
        valid_id(goal_id)?;
        let tx = self.conn.unchecked_transaction()?;
        authority::project_access(&tx, scope, project)?;
        let ctx = Self::context_in(&tx, project, goal_id, cutoff)?;
        tx.commit()?;
        Ok(ctx)
    }
    fn context_in(
        c: &Connection,
        project: &str,
        goal_id: &str,
        cutoff: DateTime<Utc>,
    ) -> Result<GoalContext, StoreError> {
        let ts = iso(cutoff);
        let sql = format!(
            "SELECT {COLUMNS} FROM events WHERE project_id=?1 AND kind=?2 AND entity_id=?3 AND observed_at<=?4 AND occurred_at<=?4 ORDER BY revision DESC LIMIT 1"
        );
        let pick = |kind: &str, id: &str| -> Result<Option<Fact>, StoreError> {
            let raw: Option<RowData> = c
                .query_row(&sql, params![project, kind, id, ts], row)
                .optional()?;
            raw.as_ref().map(fact).transpose()
        };
        let goal = pick("goal", goal_id)?.ok_or(StoreError::NotFound)?;
        let Payload::Goal { candidates, .. } = &goal.payload else {
            return Err(StoreError::Invalid("stored goal variant mismatch".into()));
        };
        let mut candidate_builds = Vec::with_capacity(candidates.len());
        let mut missing_candidates = Vec::new();
        for c in candidates {
            match pick("build", c)? {
                Some(f) => candidate_builds.push(f),
                None => missing_candidates.push(c.clone()),
            }
        }
        Ok(GoalContext {
            goal,
            candidate_builds,
            missing_candidates,
            as_of: cutoff,
        })
    }

    /// Verifier fixture only. A project with persisted configuration always checks
    /// the live stamp, even on this test path. Never exposed through HTTP.
    pub fn review_snapshot_for_lab(
        &self,
        scope: &Scope,
        project: &str,
        goal_id: &str,
        cutoff: DateTime<Utc>,
        authority: crate::verifier::AuthorityStamp,
        policy_version: &str,
        pipeline_version: &str,
        fresh: bool,
    ) -> Result<crate::verifier::ReviewSnapshot, StoreError> {
        if !scope.can_read(project) {
            return Err(StoreError::Forbidden);
        }
        valid_id(project)?;
        valid_id(goal_id)?;
        let tx = self.conn.unchecked_transaction()?;
        if authority::configured(&tx, project)?
            && authority::resolve(&tx, project, goal_id)? != authority
        {
            return Err(StoreError::Forbidden);
        }
        let result = Self::snapshot_from_ledger(
            &tx,
            project,
            goal_id,
            cutoff,
            scope.actor(),
            authority,
            (policy_version, pipeline_version, fresh),
        )?;
        tx.commit()?;
        Ok(result)
    }

    fn snapshot_from_ledger(
        tx: &Connection,
        project: &str,
        goal_id: &str,
        cutoff: DateTime<Utc>,
        service: &str,
        authority: crate::verifier::AuthorityStamp,
        (policy_version, pipeline_version, fresh): (&str, &str, bool),
    ) -> Result<crate::verifier::ReviewSnapshot, StoreError> {
        // Check both mapped sources, including a source with no candidate build yet,
        // before reading event payloads. This read also pins the snapshot.
        let mapped = authority::mapped_sources(tx, project)?;
        if !authority.permits_scoped_service(
            project,
            service,
            &mapped
                .iter()
                .map(|(_, source, _)| source.as_str())
                .collect(),
        ) {
            return Err(StoreError::Forbidden);
        }
        let context = Self::context_in(tx, project, goal_id, cutoff)?;
        let Payload::Goal { candidates, .. } = &context.goal.payload else {
            return Err(StoreError::Invalid("stored goal variant mismatch".into()));
        };
        if candidates.len() > 8 {
            return Err(StoreError::Invalid("review context too large".into()));
        }
        let ts = iso(cutoff);
        let mut history = Vec::new();
        for id in candidates {
            let raw:Option<RowData>=tx.query_row(&format!("SELECT {COLUMNS} FROM events WHERE project_id=?1 AND kind='build' AND entity_id=?2 AND occurred_at<=?3 AND observed_at<=?3 AND json_extract(payload,'$.status')='passed' ORDER BY revision DESC LIMIT 1"),params![project,id,ts],row).optional()?;
            history.push(crate::verifier::RecoveryMark::new(
                id,
                raw.as_ref().map(fact).transpose()?,
            ));
        }
        crate::verifier::ReviewSnapshot::new(
            context,
            authority,
            history,
            policy_version,
            pipeline_version,
            fresh,
        )?
        .with_mapped_sources(&mapped)
    }
    pub fn counts(&self) -> Result<(i64, i64), StoreError> {
        let a = self
            .conn
            .query_row("SELECT count(*) FROM events", [], |r| r.get(0))?;
        let b = self
            .conn
            .query_row("SELECT count(*) FROM evaluation_jobs", [], |r| r.get(0))?;
        Ok((a, b))
    }
}

#[path = "worker.rs"]
pub mod worker;

#[path = "authority.rs"]
pub mod authority;

#[path = "semantic_review.rs"]
pub mod semantic_review;

#[path = "review_cards.rs"]
mod review_cards;
