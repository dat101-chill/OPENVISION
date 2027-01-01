use crate::StoreError;
use chrono::{DateTime, Utc};
use serde::{Deserialize, Serialize};
use std::collections::HashSet;

#[derive(Debug, Clone, Copy, Serialize, Deserialize, PartialEq, Eq)]
#[serde(rename_all = "snake_case")]
pub enum Kind {
    Goal,
    Build,
}
impl Kind {
    pub fn name(self) -> &'static str {
        match self {
            Self::Goal => "goal",
            Self::Build => "build",
        }
    }
}
#[derive(Debug, Clone, Copy, Serialize, Deserialize, PartialEq, Eq)]
#[serde(rename_all = "snake_case")]
pub enum BuildStatus {
    Failed,
    Passed,
}
#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq)]
#[serde(tag = "kind", rename_all = "snake_case", deny_unknown_fields)]
pub enum Payload {
    Goal {
        deadline: DateTime<Utc>,
        note: String,
        candidates: Vec<String>,
        required_artifact: Option<String>,
    },
    Build {
        status: BuildStatus,
    },
}
impl Payload {
    pub fn kind(&self) -> Kind {
        match self {
            Self::Goal { .. } => Kind::Goal,
            Self::Build { .. } => Kind::Build,
        }
    }
    fn validate(&self) -> Result<(), StoreError> {
        if let Self::Goal {
            note,
            candidates,
            required_artifact,
            ..
        } = self
        {
            if note.len() > 8192 || candidates.is_empty() || candidates.len() > 16 {
                return Err(StoreError::Invalid("goal note/candidates limit".into()));
            }
            for c in candidates {
                valid_id(c)?;
            }
            let unique: HashSet<_> = candidates.iter().collect();
            if unique.len() != candidates.len()
                || required_artifact
                    .as_ref()
                    .is_some_and(|x| !candidates.contains(x))
            {
                return Err(StoreError::Invalid("invalid candidate mapping".into()));
            }
        }
        Ok(())
    }
}
pub fn valid_id(s: &str) -> Result<(), StoreError> {
    if s.is_empty()
        || s.len() > 128
        || !s
            .bytes()
            .all(|b| b.is_ascii_alphanumeric() || b"_.-".contains(&b))
    {
        return Err(StoreError::Invalid("invalid identifier".into()));
    }
    Ok(())
}
#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct EventInput {
    pub source_id: String,
    pub event_id: String,
    pub project_ref: String,
    pub entity_id: String,
    pub revision: u64,
    pub occurred_at: DateTime<Utc>,
    pub payload: Payload,
}
impl EventInput {
    pub fn validate(&self, observed_at: DateTime<Utc>) -> Result<(), StoreError> {
        for s in [
            &self.source_id,
            &self.event_id,
            &self.project_ref,
            &self.entity_id,
        ] {
            valid_id(s)?
        }
        if self.revision == 0 || self.revision > i64::MAX as u64 {
            return Err(StoreError::Invalid("invalid revision".into()));
        }
        if self.occurred_at > observed_at {
            return Err(StoreError::Invalid(
                "occurrence is ahead of server observation".into(),
            ));
        }
        self.payload.validate()
    }
}
#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq)]
pub struct Fact {
    pub source_id: String,
    pub event_id: String,
    pub project_id: String,
    pub entity_id: String,
    pub revision: u64,
    pub occurred_at: DateTime<Utc>,
    pub observed_at: DateTime<Utc>,
    pub payload: Payload,
}
#[derive(Debug, Clone, Serialize)]
pub struct IngestResult {
    pub inserted: bool,
    pub fact: Fact,
}
#[derive(Debug, Clone, Serialize)]
pub struct GoalContext {
    pub goal: Fact,
    pub candidate_builds: Vec<Fact>,
    pub missing_candidates: Vec<String>,
    pub as_of: DateTime<Utc>,
}
#[derive(Debug, Clone)]
pub struct Scope {
    actor: String,
    sources: HashSet<String>,
    projects: HashSet<String>,
    inbox_ack: bool,
    worker: bool,
}
impl Scope {
    pub fn new<const N: usize, const M: usize>(
        actor: &str,
        sources: [&str; N],
        projects: [&str; M],
    ) -> Self {
        Self {
            actor: actor.into(),
            sources: sources.into_iter().map(str::to_owned).collect(),
            projects: projects.into_iter().map(str::to_owned).collect(),
            inbox_ack: false,
            worker: false,
        }
    }
    /// Single-owner demo permission. A general reader cannot acknowledge a shared inbox.
    pub fn with_inbox_ack(mut self) -> Self {
        self.inbox_ack = true;
        self
    }
    pub fn can_ack_inbox(&self) -> bool {
        self.inbox_ack
    }
    /// Trusted local deterministic worker only. Never granted by bearer input.
    pub fn with_worker(mut self) -> Self {
        self.worker = true;
        self
    }
    pub(crate) fn is_worker(&self) -> bool {
        self.worker
    }
    pub fn actor(&self) -> &str {
        &self.actor
    }
    pub fn has_read(&self) -> bool {
        !self.projects.is_empty()
    }
    pub fn has_ingest(&self) -> bool {
        !self.sources.is_empty()
    }
    pub fn can_ingest(&self, source: &str) -> bool {
        self.sources.contains(source)
    }
    pub fn can_read(&self, project: &str) -> bool {
        self.projects.contains(project)
    }
    pub(crate) fn projects(&self) -> &HashSet<String> {
        &self.projects
    }
}
