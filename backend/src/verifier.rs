//! Phase 1A contract slice. Pure validation over scoped, authoritative snapshots.
//! This module does not read the DB, issue grants, run a model, publish alerts,
//! or execute actions. Its caller must obtain both snapshots from a trusted
//! authority/repository transaction; no HTTP/model payload may construct authority.
use crate::{BuildStatus, Fact, GoalContext, Kind, Payload, StoreError, valid_id};
use chrono::{DateTime, Utc};
use serde::{Deserialize, Serialize};
use sha2::{Digest, Sha256};
use std::collections::{BTreeMap, BTreeSet};

fn invalid(s: &str) -> StoreError {
    StoreError::Invalid(s.into())
}
fn digest<T: Serialize>(x: &T) -> Result<String, StoreError> {
    Ok(Sha256::digest(serde_json::to_vec(x)?)
        .iter()
        .map(|b| format!("{b:02x}"))
        .collect::<String>())
}

#[derive(Debug, Clone, PartialEq, Eq, PartialOrd, Ord, Serialize)]
pub struct GrantEpoch {
    pub grantee: String,
    pub capability: String,
    pub resource: String,
    pub epoch: u64,
}
impl GrantEpoch {
    pub fn new(grantee: &str, capability: &str, resource: &str, epoch: u64) -> Self {
        Self {
            grantee: grantee.into(),
            capability: capability.into(),
            resource: resource.into(),
            epoch,
        }
    }
}
#[derive(Debug, Clone, PartialEq, Eq, Serialize)]
pub struct AuthorityStamp {
    project: String,
    subject: String,
    service: String,
    owner_epoch: u64,
    grants: Vec<GrantEpoch>,
}
impl AuthorityStamp {
    /// Use the trusted grant repository or a local verifier test fixture.
    pub fn new(
        project: &str,
        subject: &str,
        service: &str,
        owner_epoch: u64,
        mut grants: Vec<GrantEpoch>,
    ) -> Result<Self, StoreError> {
        for id in [project, subject, service] {
            valid_id(id)?;
        }
        if subject == service
            || owner_epoch == 0
            || owner_epoch > i64::MAX as u64
            || grants.is_empty()
            || grants.len() > 64
        {
            return Err(invalid("invalid review authority shape"));
        }
        let mut keys = BTreeSet::new();
        for x in &grants {
            for id in [&x.grantee, &x.capability, &x.resource] {
                valid_id(id)?;
            }
            if x.epoch == 0
                || x.epoch > i64::MAX as u64
                || !keys.insert((&x.grantee, &x.capability, &x.resource))
            {
                return Err(invalid("duplicate or invalid grant epoch"));
            }
        }
        grants.sort();
        Ok(Self {
            project: project.into(),
            subject: subject.into(),
            service: service.into(),
            owner_epoch,
            grants,
        })
    }
    pub fn subject(&self) -> &str {
        &self.subject
    }
    pub fn owner_epoch(&self) -> u64 {
        self.owner_epoch
    }
    pub fn grants(&self) -> &[GrantEpoch] {
        &self.grants
    }
    fn has(&self, grantee: &str, capability: &str, resource: &str) -> bool {
        self.grants
            .iter()
            .any(|x| x.grantee == grantee && x.capability == capability && x.resource == resource)
    }
    pub(crate) fn permits_scoped_service(
        &self,
        project: &str,
        actor: &str,
        sources: &BTreeSet<&str>,
    ) -> bool {
        self.project == project && self.service == actor && self.permits_sources(sources)
    }
    fn permits_sources(&self, sources: &BTreeSet<&str>) -> bool {
        self.has(&self.subject, "review.read", "project")
            && self.has(&self.service, "review.run", "project")
            && sources.iter().all(|s| {
                self.has(&self.subject, "source.process", s)
                    && self.has(&self.service, "source.process", s)
            })
    }
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize)]
pub struct EvidenceRef {
    pub short_id: String,
    pub project: String,
    pub source_id: String,
    pub event_id: String,
    pub kind: String,
    pub entity_id: String,
    pub revision: u64,
    pub occurred_at: DateTime<Utc>,
    pub observed_at: DateTime<Utc>,
    pub payload_digest: String,
}
impl EvidenceRef {
    fn from_fact(short_id: String, f: &Fact) -> Result<Self, StoreError> {
        Ok(Self {
            short_id,
            project: f.project_id.clone(),
            source_id: f.source_id.clone(),
            event_id: f.event_id.clone(),
            kind: f.payload.kind().name().into(),
            entity_id: f.entity_id.clone(),
            revision: f.revision,
            occurred_at: f.occurred_at,
            observed_at: f.observed_at,
            payload_digest: digest(&f.payload)?,
        })
    }
}
#[derive(Debug, Clone)]
pub struct RecoveryMark {
    artifact: String,
    last_pass: Option<Fact>,
}
impl RecoveryMark {
    pub fn new(artifact: &str, last_pass: Option<Fact>) -> Self {
        Self {
            artifact: artifact.into(),
            last_pass,
        }
    }
}
#[derive(Serialize)]
struct CanonicalRecovery {
    artifact: String,
    last_pass: Option<EvidenceRef>,
}
#[derive(Serialize)]
struct CanonicalFacts<'a> {
    version: u8,
    refs: &'a [EvidenceRef],
    candidates: &'a [String],
    missing: &'a [String],
    required: &'a Option<String>,
    recovery: &'a [CanonicalRecovery],
}
#[derive(Serialize)]
struct Canonical<'a> {
    version: u8,
    authority: &'a AuthorityStamp,
    policy_version: &'a str,
    pipeline_version: &'a str,
    fresh: bool,
    facts_hash: &'a str,
}
#[derive(Debug, Clone)]
pub struct ReviewSnapshot {
    hash: String,
    facts_hash: String,
    authority: AuthorityStamp,
    as_of: DateTime<Utc>,
    fresh: bool,
    refs: Vec<EvidenceRef>,
    candidates: Vec<String>,
    missing: Vec<String>,
    required: Option<String>,
}
fn validate_fact(f: &Fact, project: &str, as_of: DateTime<Utc>) -> Result<(), StoreError> {
    for id in [&f.source_id, &f.event_id, &f.project_id, &f.entity_id] {
        valid_id(id)?
    }
    if f.project_id != project
        || f.revision == 0
        || f.revision > i64::MAX as u64
        || f.occurred_at > f.observed_at
        || f.observed_at > as_of
    {
        return Err(invalid("fact outside trusted project/time"));
    }
    Ok(())
}
impl ReviewSnapshot {
    /// Byte/context bounds are checked here. The runtime must independently count
    /// template/input/output tokens and build the <=4096-byte request frame.
    /// The repository must supply every candidate's recovery marker at the cutoff.
    pub fn new(
        context: GoalContext,
        authority: AuthorityStamp,
        mut history: Vec<RecoveryMark>,
        policy_version: &str,
        pipeline_version: &str,
        fresh: bool,
    ) -> Result<Self, StoreError> {
        for v in [policy_version, pipeline_version] {
            valid_id(v)?;
        }
        validate_fact(&context.goal, &authority.project, context.as_of)?;
        let Payload::Goal {
            note,
            candidates,
            required_artifact,
            ..
        } = &context.goal.payload
        else {
            return Err(invalid("goal fact required"));
        };
        if note.len() > 600 || candidates.is_empty() || candidates.len() > 8 {
            return Err(invalid("review context too large"));
        }
        let mut candidates = candidates.clone();
        candidates.sort();
        for x in &candidates {
            valid_id(x)?;
            if x.len() > 64 {
                return Err(invalid("candidate ID too large"));
            }
        }
        if candidates.windows(2).any(|w| w[0] == w[1])
            || required_artifact
                .as_ref()
                .is_some_and(|r| !candidates.contains(r))
        {
            return Err(invalid("invalid candidates or mapping"));
        }
        let mut sources = BTreeSet::new();
        sources.insert(context.goal.source_id.as_str());
        let mut builds = BTreeMap::new();
        for b in &context.candidate_builds {
            validate_fact(b, &authority.project, context.as_of)?;
            if b.payload.kind() != Kind::Build
                || !candidates.contains(&b.entity_id)
                || builds.insert(b.entity_id.as_str(), b).is_some()
            {
                return Err(invalid("invalid candidate build set"));
            }
            sources.insert(b.source_id.as_str());
        }
        let mut missing = context.missing_candidates.clone();
        missing.sort();
        let expected_missing = candidates
            .iter()
            .filter(|a| !builds.contains_key(a.as_str()))
            .cloned()
            .collect::<Vec<_>>();
        if missing != expected_missing {
            return Err(invalid("missing candidates do not match snapshot"));
        }
        // The source of a genuinely missing build is not identified by that absent fact.
        // The repository checks both mapped sources even when no build fact exists.
        if !authority.permits_sources(&sources) {
            return Err(StoreError::Forbidden);
        }
        // Require complete markers. A missed late PASS must invalidate a previous hash.
        history.sort_by(|a, b| a.artifact.cmp(&b.artifact));
        if history
            .iter()
            .map(|h| h.artifact.as_str())
            .ne(candidates.iter().map(String::as_str))
        {
            return Err(invalid("incomplete recovery markers"));
        }
        let mut recovery = Vec::new();
        for (i, h) in history.into_iter().enumerate() {
            let current = builds.get(h.artifact.as_str()).copied();
            let last_pass = match h.last_pass {
                Some(p) => {
                    validate_fact(&p, &authority.project, context.as_of)?;
                    let Some(current) = current else {
                        return Err(invalid("recovery exists for missing build"));
                    };
                    if !matches!(
                        p.payload,
                        Payload::Build {
                            status: BuildStatus::Passed
                        }
                    ) || p.entity_id != h.artifact
                        || p.source_id != current.source_id
                        || p.revision > current.revision
                        || (p.revision == current.revision && p != *current)
                    {
                        return Err(invalid("invalid recovery marker"));
                    }
                    if matches!(
                        current.payload,
                        Payload::Build {
                            status: BuildStatus::Passed
                        }
                    ) && p != *current
                    {
                        return Err(invalid("current pass absent from recovery marker"));
                    }
                    Some(EvidenceRef::from_fact(format!("r{}", i + 1), &p)?)
                }
                None => {
                    if current.is_some_and(|b| {
                        matches!(
                            b.payload,
                            Payload::Build {
                                status: BuildStatus::Passed
                            }
                        )
                    }) {
                        return Err(invalid("current pass absent from recovery marker"));
                    }
                    None
                }
            };
            recovery.push(CanonicalRecovery {
                artifact: h.artifact,
                last_pass,
            });
        }
        let mut refs = vec![EvidenceRef::from_fact("g1".into(), &context.goal)?];
        // Short IDs depend on the sorted candidate identity, not query order or clock.
        for (i, id) in candidates.iter().enumerate() {
            if let Some(f) = builds.get(id.as_str()) {
                refs.push(EvidenceRef::from_fact(format!("b{}", i + 1), f)?);
            }
        }
        let required = required_artifact.clone();
        let facts_hash = digest(&CanonicalFacts {
            version: 1,
            refs: &refs,
            candidates: &candidates,
            missing: &missing,
            required: &required,
            recovery: &recovery,
        })?;
        let hash = digest(&Canonical {
            version: 1,
            authority: &authority,
            policy_version,
            pipeline_version,
            fresh,
            facts_hash: &facts_hash,
        })?;
        Ok(Self {
            hash,
            facts_hash,
            authority,
            as_of: context.as_of,
            fresh,
            refs,
            candidates,
            missing,
            required,
        })
    }
    pub fn hash(&self) -> &str {
        &self.hash
    }
    /// Facts-only fingerprint for cancellation intent; independent of policy/pipeline/owner epochs.
    pub fn facts_hash(&self) -> &str {
        &self.facts_hash
    }
    /// Called only by the repository after it has read the immutable source mappings.
    pub(crate) fn with_mapped_sources(
        mut self,
        mapped: &[(String, String, String)],
    ) -> Result<Self, StoreError> {
        self.facts_hash = digest(&("mapped_facts_v1", &self.facts_hash, mapped))?;
        self.hash = digest(&("mapped_snapshot_v1", &self.hash, &self.facts_hash))?;
        Ok(self)
    }

    pub fn refs(&self) -> &[EvidenceRef] {
        &self.refs
    }
    pub fn as_of(&self) -> DateTime<Utc> {
        self.as_of
    }
}

#[derive(Debug, Clone, Copy, Deserialize, Serialize, PartialEq, Eq)]
#[serde(rename_all = "snake_case")]
enum ReasonCode {
    NoteMatch,
    Ambiguous,
    Insufficient,
}
#[derive(Deserialize, Serialize)]
#[serde(deny_unknown_fields)]
pub(crate) struct ModelReply {
    pub(crate) selected: Vec<String>,
    evidence_ids: Vec<String>,
    reason_code: ReasonCode,
}
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize)]
#[serde(rename_all = "snake_case")]
pub enum LinkProof {
    Verified,
    Rejected,
    Unknown,
}
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize)]
#[serde(rename_all = "snake_case")]
pub enum Disposition {
    VerifiedLink,
    Unverified,
    Clarify,
    Rejected,
    Superseded,
    Denied,
    Expired,
}
#[derive(Debug, Clone, PartialEq, Eq, Serialize)]
pub struct Verdict {
    pub disposition: Disposition,
    pub proof: LinkProof,
    pub reason: &'static str,
    pub candidate: Option<String>,
    pub refs: Vec<EvidenceRef>,
}
fn verdict(disposition: Disposition, proof: LinkProof, reason: &'static str) -> Verdict {
    Verdict {
        disposition,
        proof,
        reason,
        candidate: None,
        refs: Vec::new(),
    }
}
fn rejected(reason: &'static str) -> Verdict {
    verdict(Disposition::Rejected, LinkProof::Rejected, reason)
}
/// Re-evaluate the persisted snapshot immediately before accepting a model reply.
/// `None` means a current scoped/authorized snapshot could not be acquired.
/// This returns evidence about a link, never permission to create an alert or action.
pub fn verify_link(
    original: &ReviewSnapshot,
    current: Option<&ReviewSnapshot>,
    raw: &[u8],
    now: DateTime<Utc>,
    expires_at: DateTime<Utc>,
) -> Verdict {
    let Some(current) = current else {
        return verdict(
            Disposition::Denied,
            LinkProof::Unknown,
            "authority_unavailable",
        );
    };
    if original.authority != current.authority {
        return verdict(Disposition::Denied, LinkProof::Unknown, "authority_changed");
    }
    if original.hash != current.hash
        || !original.fresh
        || !current.fresh
        || now < original.as_of
        || now < current.as_of
    {
        return verdict(
            Disposition::Superseded,
            LinkProof::Unknown,
            "snapshot_changed_or_stale",
        );
    }
    if now >= expires_at {
        return verdict(Disposition::Expired, LinkProof::Unknown, "review_expired");
    }
    if raw.len() > 65536 {
        return rejected("reply_too_large");
    }
    let Ok(reply) = serde_json::from_slice::<ModelReply>(raw) else {
        return rejected("invalid_reply_schema");
    };
    if reply.selected.len() > 1 || reply.evidence_ids.is_empty() || reply.evidence_ids.len() > 9 {
        return rejected("reply_count_bounds");
    }
    let mut seen = BTreeSet::new();
    let mut refs = Vec::new();
    for id in &reply.evidence_ids {
        if !seen.insert(id) {
            return rejected("duplicate_evidence_ref");
        }
        let Some(r) = current.refs.iter().find(|r| &r.short_id == id) else {
            return rejected("unknown_evidence_ref");
        };
        refs.push(r.clone());
    }
    if !seen.contains(&"g1".to_owned()) {
        return rejected("goal_evidence_required");
    }
    let Some(candidate) = reply.selected.first() else {
        if reply.reason_code == ReasonCode::NoteMatch {
            return rejected("inconsistent_reason");
        }
        return Verdict {
            disposition: Disposition::Clarify,
            proof: LinkProof::Unknown,
            reason: if reply.reason_code == ReasonCode::Ambiguous {
                "ambiguous"
            } else {
                "insufficient"
            },
            candidate: None,
            refs,
        };
    };
    if reply.reason_code != ReasonCode::NoteMatch || !current.candidates.contains(candidate) {
        return rejected("invalid_candidate_or_reason");
    }
    if refs
        .iter()
        .any(|r| r.kind == "build" && r.entity_id != *candidate)
    {
        return rejected("unrelated_candidate_evidence");
    }
    if current.required.as_ref().is_some_and(|r| r != candidate) {
        return rejected("authoritative_mapping_conflict");
    }
    if current.missing.contains(candidate) {
        return verdict(
            Disposition::Clarify,
            LinkProof::Unknown,
            "candidate_build_missing",
        );
    }
    if !refs
        .iter()
        .any(|r| r.kind == "build" && r.entity_id == *candidate)
    {
        return rejected("candidate_evidence_required");
    }
    if current.required.as_ref() == Some(candidate) {
        Verdict {
            disposition: Disposition::VerifiedLink,
            proof: LinkProof::Verified,
            reason: "explicit_authoritative_mapping",
            candidate: Some(candidate.clone()),
            refs,
        }
    } else {
        Verdict {
            disposition: Disposition::Unverified,
            proof: LinkProof::Unknown,
            reason: "proposal_without_authoritative_mapping",
            candidate: Some(candidate.clone()),
            refs,
        }
    }
}
