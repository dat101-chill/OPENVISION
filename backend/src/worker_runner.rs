//! Connect durable SQLite leases to the existing model broker.
//! Runtime trait deliberately has no tool or data-write methods.
use crate::model_broker::*;
use crate::worker::{FinishResult, JobLease, Proposal};
use crate::{BuildStatus, DataStore, Payload, Scope};
use chrono::{DateTime, Utc};
use serde::Serialize;
#[derive(Debug, Clone, Serialize)]
pub struct InferenceInput {
    pub goal_id: String,
    pub note: String,
    pub candidates: Vec<String>,
    pub draft: Option<String>,
}
#[derive(Debug, Clone)]
pub struct RuntimeReply {
    pub model: Model,
    pub pid: u64,
    pub selected: Option<String>,
}
pub trait WorkerRuntime {
    fn resources(&mut self) -> Result<Resources, String>;
    /// Must start only the owned model process and confirm ready.
    fn load(&mut self, model: Model) -> Result<u64, String>;
    fn infer(&mut self, model: Model, input: &InferenceInput) -> Result<RuntimeReply, String>;
    /// Stop only the owned process and verify exit; None means no owned process.
    fn stop(&mut self) -> Result<Option<u64>, String>;
}
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum WorkerRun {
    Finished(FinishResult),
    Deferred,
}
pub struct WorkerBroker<R: WorkerRuntime> {
    runtime: R,
    broker: Broker,
    pid: Option<u64>,
}
impl<R: WorkerRuntime> WorkerBroker<R> {
    pub fn new(runtime: R) -> Self {
        Self {
            runtime,
            broker: Broker::default(),
            pid: None,
        }
    }
    pub fn runtime(&self) -> &R {
        &self.runtime
    }
    pub fn stop(&mut self) -> Result<(), String> {
        let token = match self.broker.slot() {
            Slot::Idle => return Ok(()),
            Slot::Ready(_) => self
                .broker
                .begin_unload()
                .map_err(|_| "unload transition")?,
            Slot::Faulted(_, t) | Slot::Unloading(_, t) => t,
            _ => return Err("slot busy or loading".into()),
        };
        let stopped = self.runtime.stop()?;
        if self.pid.is_some() && stopped != self.pid {
            return Err("unverified owned PID exit".into());
        }
        self.broker.stopped(token).map_err(|_| "stale stop")?;
        self.pid = None;
        Ok(())
    }
    fn invoke(
        &mut self,
        req: RouteRequest,
        input: &InferenceInput,
    ) -> Result<Option<RuntimeReply>, String> {
        for _ in 0..3 {
            let route = decide(req, self.broker.slot(), self.runtime.resources()?);
            match route {
                Route::Load(m) => {
                    let token = self.broker.begin_load(m).map_err(|_| "occupied slot")?;
                    let pid = match self.runtime.load(m) {
                        Ok(p) if p > 0 => p,
                        Ok(_) => {
                            let _ = self.broker.fault(token);
                            return Err("invalid PID".into());
                        }
                        Err(e) => {
                            let _ = self.broker.fault(token);
                            return Err(e);
                        }
                    };
                    self.pid = Some(pid);
                    self.broker.loaded(token).map_err(|_| "stale load")?;
                }
                Route::UnloadThenRecheck(_) => self.stop()?,
                Route::Run(m) => {
                    let token = self
                        .broker
                        .begin_run(m)
                        .map_err(|_| "invalid model lease")?;
                    let reply = match self.runtime.infer(m, input) {
                        Ok(r) => r,
                        Err(e) => {
                            let _ = self.broker.fault(token);
                            return Err(e);
                        }
                    };
                    if reply.model != m
                        || Some(reply.pid) != self.pid
                        || reply
                            .selected
                            .as_ref()
                            .is_some_and(|a| !input.candidates.contains(a))
                    {
                        let _ = self.broker.fault(token);
                        return Err("model output identity or candidate invalid".into());
                    }
                    self.broker
                        .finished(token)
                        .map_err(|_| "stale model result")?;
                    return Ok(Some(reply));
                }
                Route::ResourceWait
                | Route::WaitInteractive
                | Route::WaitLease
                | Route::DeferredReview
                | Route::Clarify
                | Route::Refresh => return Ok(None),
                other => return Err(format!("unexpected model route {other:?}")),
            }
        }
        Err("route retry budget exhausted".into())
    }
    /// Legacy inference in unconfigured labs only. No SQLite transaction spans
    /// inference. Optional reviewer corroboration alone never authorizes an alert.
    pub fn process<F: FnMut() -> DateTime<Utc>>(
        &mut self,
        store: &mut DataStore,
        scope: &Scope,
        job: &JobLease,
        allow_review: bool,
        mut now: F,
    ) -> Result<WorkerRun, String> {
        if !scope.can_read(job.project()) {
            return Err("worker project scope denied".into());
        }
        if store
            .has_review_config(job.project())
            .map_err(|e| e.to_string())?
        {
            return Err("legacy inference disabled on a semantic review database".into());
        }
        let mut proposals = Vec::new();
        if job.trigger_current() {
            for goal in job.goals() {
                let Payload::Goal {
                    note,
                    candidates,
                    required_artifact,
                    ..
                } = &goal.goal.payload
                else {
                    continue;
                };
                if required_artifact.is_some()
                    || !goal.builds.iter().any(|f| {
                        matches!(
                            f.payload,
                            Payload::Build {
                                status: BuildStatus::Failed
                            }
                        )
                    })
                {
                    continue;
                }
                // Bounded context, no truncation of semantics, no hidden network.
                if note.len() > 600
                    || candidates.len() > 8
                    || candidates.iter().any(|c| c.len() > 64)
                {
                    continue;
                }
                let mut input = InferenceInput {
                    goal_id: goal.goal.entity_id.clone(),
                    note: note.clone(),
                    candidates: candidates.clone(),
                    draft: None,
                };
                let remaining = job.remaining_ms(now());
                if remaining == 0 {
                    break;
                }
                let first = RouteRequest {
                    semantics: true,
                    facts: FactState::Fresh,
                    stage: Stage::Initial,
                    priority: Priority::Background,
                    allow_review,
                    remaining_ms: remaining,
                };
                let Some(fast) = self.invoke(first, &input)? else {
                    return Ok(WorkerRun::Deferred);
                };
                let mut candidate = fast.selected.clone();
                if allow_review {
                    input.draft = fast.selected.clone();
                    let req = RouteRequest {
                        stage: Stage::FastUnresolved,
                        remaining_ms: job.remaining_ms(now()),
                        ..first
                    };
                    if let Some(review) = self.invoke(req, &input)? {
                        let same = review.selected == fast.selected;
                        let result = reconcile(Proof::Unknown, Proof::Unknown, same);
                        if result == Resolution::Clarify && !same {
                            candidate = None;
                        }
                    }
                }
                proposals.push(Proposal {
                    goal_id: goal.goal.entity_id.clone(),
                    candidate,
                });
            }
        }
        let result = store
            .finish_worker_job(scope, job, now(), &proposals)
            .map_err(|e| e.to_string())?;
        Ok(WorkerRun::Finished(result))
    }
}

/// Local, bounded Phase 1A test double. The v1 runtime needs a real PID and
/// model slot. Only its data-only input is shared here, never its load path.
pub fn review_stub_once(
    db: &mut DataStore,
    scope: &Scope,
    instance: &str,
    clock: impl Fn() -> DateTime<Utc>,
) -> Result<bool, crate::StoreError> {
    // Filter the claim by persisted runtime; unconfigured projects are skipped.
    let Some(job) =
        db.claim_review_for_mode(scope, instance, &clock, crate::authority::ReviewMode::Stub)?
    else {
        return Ok(false);
    };
    let Some(input) = db.review_input(scope, &job, &clock)? else {
        // Revalidate in a write transaction. A stale or cancelled lease cannot be requeued.
        db.defer_review(
            scope,
            &job,
            crate::semantic_review::ReviewDelay::Resource,
            &clock,
        )?;
        return Ok(true);
    };
    let start = std::time::Instant::now();
    let matches = input
        .candidates
        .iter()
        .enumerate()
        .filter(|(_, id)| {
            input
                .note
                .split_whitespace()
                .any(|word| word == id.as_str())
        })
        .collect::<Vec<_>>();
    let reply = match matches.as_slice() {
        [(i, id)] => {
            serde_json::json!({"selected":[id],"evidence_ids":["g1",format!("b{}",i+1)],"reason_code":"note_match"})
        }
        _ => serde_json::json!({"selected":[],"evidence_ids":["g1"],"reason_code":"ambiguous"}),
    };
    let bytes = serde_json::to_vec(&reply)?;
    let elapsed = start.elapsed().as_millis() as i64;
    db.complete_review(scope, &job, job.request_id(), &bytes, elapsed, &clock)?;
    Ok(true)
}
