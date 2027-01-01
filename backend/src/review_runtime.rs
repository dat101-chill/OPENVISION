//! Phase 2A supervised review integration. Synthetic fake and opt-in local 4B.
//! The existing lease is authoritative and the OS Job must be empty before
//! the result can reach the verifier. Only synthetic fixture databases opt in.
use crate::model_broker::{
    self as broker, Broker, FactState, Model, Priority, Resources, Route, RouteRequest, Stage,
};
use crate::review_rpc::{self as rpc, Body, Context, Header, Op};
use crate::review_supervisor::{Fault as SupervisorFault, Supervisor};
use crate::semantic_review::{ReviewDelay, ReviewLease};
use crate::verifier::{Disposition, ModelReply};
use crate::{DataStore, Scope, StoreError, authority::ReviewMode};
use chrono::Utc;
use serde::Serialize;
use std::{
    path::{Path, PathBuf},
    process::Command,
    time::{Duration, Instant},
};

#[derive(Clone, Copy, Debug)]
enum Failure {
    Busy,
    Quarantined,
    Crash,
    Timeout,
    Stale,
    Frame,
    Context,
    Resource,
}
impl From<SupervisorFault> for Failure {
    fn from(e: SupervisorFault) -> Self {
        match e {
            SupervisorFault::Busy => Self::Busy,
            SupervisorFault::Quarantined => Self::Quarantined,
            SupervisorFault::Timeout => Self::Timeout,
            SupervisorFault::Cancelled => Self::Stale,
            SupervisorFault::Frame => Self::Frame,
            SupervisorFault::Start | SupervisorFault::Io | SupervisorFault::Crash => Self::Crash,
        }
    }
}
impl From<rpc::Fault> for Failure {
    fn from(e: rpc::Fault) -> Self {
        match e {
            rpc::Fault::Resource => Self::Resource,
            rpc::Fault::Timeout => Self::Timeout,
            rpc::Fault::ContextTooLarge => Self::Context,
            rpc::Fault::Runtime => Self::Crash,
            rpc::Fault::InvalidReply => Self::Frame,
        }
    }
}
#[derive(Serialize)]
pub struct RuntimeReport {
    runtime: &'static str,
    review_id: i64,
    request_id: String,
    outcome: &'static str,
    verified_exit: bool,
    raw_selected: Vec<String>,
    load_ms: u64,
    infer_ms: u64,
    stop_ms: u64,
    prompt_tokens: u32,
    completion_tokens: u32,
    ram_free_mib: u32,
    vram_free_mib: u32,
    min_ram_mib: u32,
    min_vram_mib: u32,
    max_gpu_temp_c: u32,
    adapter_pid: u32,
    model_pid: u32,
    inference_calls: u32,
    inference_attempts: u32,
    verifier_rejected: bool,
}
impl RuntimeReport {
    fn new(j: &ReviewLease, mode: ReviewMode) -> Self {
        Self {
            runtime: mode.label(),
            review_id: j.id(),
            request_id: j.request_id().into(),
            outcome: "crash",
            verified_exit: false,
            raw_selected: vec![],
            load_ms: 0,
            infer_ms: 0,
            stop_ms: 0,
            prompt_tokens: 0,
            completion_tokens: 0,
            ram_free_mib: 0,
            vram_free_mib: 0,
            min_ram_mib: 0,
            min_vram_mib: 0,
            max_gpu_temp_c: 0,
            adapter_pid: 0,
            model_pid: 0,
            inference_calls: 0,
            inference_attempts: 0,
            verifier_rejected: false,
        }
    }
}

/// Existing canonical path, exact file name, within a disposable runtime-smoke subdirectory.
pub fn valid_runtime_lab(path: &Path, exists: bool) -> bool {
    let root = PathBuf::from(env!("CARGO_MANIFEST_DIR")).join("data/review-runtime-smoke");
    let Ok(root) = root.canonicalize() else {
        return false;
    };
    if path.file_name().and_then(|v| v.to_str()) != Some("vision.sqlite") {
        return false;
    }
    let canonical = if exists {
        path.canonicalize().ok()
    } else {
        path.parent()
            .and_then(|p| p.canonicalize().ok())
            .map(|p| p.join("vision.sqlite"))
    };
    canonical.is_some_and(|p| p.starts_with(&root) && p.parent() != Some(root.as_path()))
}

fn adapter(mode: ReviewMode, case: &str) -> Result<Command, Failure> {
    if mode == ReviewMode::Fake
        && !matches!(
            case,
            "normal"
                | "die_start"
                | "die_load"
                | "die_infer"
                | "die_stop"
                | "cold_low"
                | "warm_low"
                | "timed_out"
                | "context_limit"
                | "slow_infer"
                | "bad_session"
                | "bad_request"
                | "bad_pid"
                | "foreign_pid"
                | "extra"
                | "malformed"
                | "oversized"
                | "wrong_fence"
                | "wrong_snapshot"
                | "wrong_generation"
                | "extra_after_stop"
                | "invented"
        )
    {
        return Err(Failure::Frame);
    }
    // Python itself is launched, rather than the py.exe shim (PID must match).
    let root = PathBuf::from(env!("CARGO_MANIFEST_DIR")).join("../core");
    let mut cmd = Command::new("python.exe");
    cmd.env_clear();
    for key in [
        "SYSTEMROOT",
        "WINDIR",
        "PATH",
        "PATHEXT",
        "TEMP",
        "TMP",
        "USERPROFILE",
        "LOCALAPPDATA",
        "SYSTEMDRIVE",
        "PROGRAMFILES",
    ] {
        if let Some(value) = std::env::var_os(key) {
            cmd.env(key, value);
        }
    }
    match mode {
        ReviewMode::Fake => {
            cmd.args(["-I", "-S", "-u"])
                .arg(root.join("review_runtime_fake.py"))
                .arg(case);
        }
        ReviewMode::Live4B => {
            cmd.args(["-I", "-u"])
                .arg(root.join("review_runtime_adapter.py"))
                .arg("--live-4b");
        }
        ReviewMode::Stub => return Err(Failure::Frame),
    }
    Ok(cmd)
}

fn route(resources: Resources, slot: broker::Slot) -> Route {
    broker::decide(
        RouteRequest {
            semantics: true,
            facts: FactState::Fresh,
            stage: Stage::Initial,
            priority: Priority::Background,
            allow_review: false,
            remaining_ms: 5000,
        },
        slot,
        resources,
    )
}
fn res(body: Body) -> Result<Resources, Failure> {
    match body {
        Body::Resources {
            ram_free_mib,
            vram_free_mib,
            gpu_temp_c,
            ..
        } => Ok(Resources {
            ram_free_mib,
            vram_free_mib,
            gpu_temp_c,
            interactive_waiting: false,
        }),
        _ => Err(Failure::Frame),
    }
}
fn header(
    j: &ReviewLease,
    session: &str,
    adapter_pid: u32,
    op: Op,
    budget_ms: u32,
) -> Result<(Header, Instant), Failure> {
    let now = Utc::now();
    let reserve = match op {
        Op::Stop => 250,
        Op::InferReviewV2 => 5_500,
        _ => 6_000,
    };
    let left = (j.until() - now).num_milliseconds() - reserve;
    if left <= 250 {
        return Err(Failure::Stale);
    }
    let ms = left.min(i64::from(budget_ms)) as u32;
    Ok((
        Header {
            v: 2,
            op,
            session_epoch: session.into(),
            request_id: j.request_id().into(),
            stage: "fast".into(),
            review_id: j.id(),
            generation: j.generation(),
            fence: j.fence(),
            snapshot_hash: j.snapshot_hash().into(),
            model: "4B".into(),
            profile: "Q4_K_M".into(),
            prompt_version: rpc::PROMPT.into(),
            budget_ms: ms,
            deadline_ms: now.timestamp_millis() + i64::from(ms),
            adapter_pid,
        },
        Instant::now() + Duration::from_millis(u64::from(ms)),
    ))
}
fn send(
    s: &mut Supervisor,
    db: &DataStore,
    scope: &Scope,
    j: &ReviewLease,
    session: &str,
    pid: u32,
    op: Op,
    context: Option<&Context<'_>>,
    ms: u32,
) -> Result<Body, Failure> {
    let (h, deadline) = header(j, session, s.pid(), op, ms)?;
    let raw = rpc::encode(&h, context)?;
    let reply = s.rpc(&raw, deadline, || {
        db.review_is_current(scope, j, Utc::now()).unwrap_or(false)
    })?;
    Ok(rpc::decode(&reply, &h, pid, Utc::now().timestamp_millis())?)
}

fn run_session(
    s: &mut Supervisor,
    db: &DataStore,
    scope: &Scope,
    j: &ReviewLease,
    ctx: &Context<'_>,
    session: &str,
    r: &mut RuntimeReport,
    m: &mut Broker,
    mode: ReviewMode,
) -> Result<ModelReply, Failure> {
    let live = mode == ReviewMode::Live4B;
    let preflight_ms = if live { 5000 } else { 3000 };
    let load_ms = if live { 35000 } else { 3000 };
    let warm_ms = if live { 5000 } else { 3000 };
    let infer_ms = if live { 20000 } else { 1800 };
    let stop_ms = if live { 5000 } else { 3000 };
    let pre = res(send(
        s,
        db,
        scope,
        j,
        session,
        0,
        Op::Preflight,
        None,
        preflight_ms,
    )?)?;
    r.ram_free_mib = pre.ram_free_mib;
    r.vram_free_mib = pre.vram_free_mib;
    r.min_ram_mib = pre.ram_free_mib;
    r.min_vram_mib = pre.vram_free_mib;
    r.max_gpu_temp_c = pre.gpu_temp_c;
    if route(pre, m.slot()) != Route::Load(Model::Fast4B) {
        return Err(Failure::Resource);
    }
    let l = m.begin_load(Model::Fast4B).map_err(|_| Failure::Crash)?;
    let started = Instant::now();
    let Body::Ready { pid } = send(s, db, scope, j, session, 0, Op::Load, None, load_ms)? else {
        return Err(Failure::Frame);
    };
    r.load_ms = started.elapsed().as_millis() as u64;
    if !s.owns_model(pid) {
        return Err(Failure::Frame);
    }
    if live {
        let home = std::env::var_os("USERPROFILE").ok_or(Failure::Frame)?;
        let expected=PathBuf::from(home).join(".lmstudio/extensions/backends/llama.cpp-win-x86_64-nvidia-cuda-avx2-2.31.2/llama-server.exe");
        if !s.model_image_matches(&expected) {
            return Err(Failure::Frame);
        }
    }
    r.model_pid = pid;
    m.loaded(l).map_err(|_| Failure::Crash)?;
    let warm = res(send(
        s,
        db,
        scope,
        j,
        session,
        pid,
        Op::Warm,
        None,
        warm_ms,
    )?)?;
    if route(warm, m.slot()) != Route::Run(Model::Fast4B) {
        return Err(Failure::Resource);
    }
    let t = m.begin_run(Model::Fast4B).map_err(|_| Failure::Crash)?;
    r.inference_attempts = 1;
    let started = Instant::now();
    let Body::Proposal {
        result,
        prompt_tokens,
        completion_tokens,
        ..
    } = send(
        s,
        db,
        scope,
        j,
        session,
        pid,
        Op::InferReviewV2,
        Some(ctx),
        infer_ms,
    )?
    else {
        return Err(Failure::Frame);
    };
    r.infer_ms = started.elapsed().as_millis().max(1) as u64;
    // This counts a typed proposal received, not proof a generation occurred
    // on a failed or timed-out request. Report attempts independently.
    r.inference_calls = 1;
    if !s.owns_model(pid) {
        return Err(Failure::Frame);
    }
    r.prompt_tokens = prompt_tokens;
    r.completion_tokens = completion_tokens;
    m.finished(t).map_err(|_| Failure::Crash)?;
    let _unload = m.begin_unload().map_err(|_| Failure::Crash)?;
    let started = Instant::now();
    let Body::Stopped {
        min_ram_mib,
        min_vram_mib,
        max_gpu_temp_c,
        ..
    } = send(s, db, scope, j, session, pid, Op::Stop, None, stop_ms)?
    else {
        return Err(Failure::Frame);
    };
    r.stop_ms = started.elapsed().as_millis() as u64;
    r.min_ram_mib = min_ram_mib;
    r.min_vram_mib = min_vram_mib;
    r.max_gpu_temp_c = max_gpu_temp_c;
    Ok(result)
}

pub fn review_once(
    db: &mut DataStore,
    scope: &Scope,
    instance: &str,
    mode: ReviewMode,
    case: &str,
) -> Result<Option<RuntimeReport>, StoreError> {
    if mode == ReviewMode::Stub {
        return Err(StoreError::Forbidden);
    }
    if mode == ReviewMode::Live4B
        && (std::env::var("VISION_DEMO").as_deref() != Ok("1")
            || std::env::var("VISION_SEMANTIC_REVIEW").as_deref() != Ok("1")
            || std::env::var("VISION_REVIEW_RUNTIME").as_deref() != Ok("live-4b")
            || std::env::var("VISION_REVIEW_LIVE_4B").as_deref() != Ok("1")
            || std::env::var_os("VISION_REVIEW_FAKE_CASE").is_some())
    {
        return Err(StoreError::Forbidden);
    }
    let Some(j) = db.claim_review_for_mode(scope, instance, Utc::now, mode)? else {
        return Ok(None);
    };
    let mut report = RuntimeReport::new(&j, mode);
    let Some(input) = db.review_input(scope, &j, Utc::now)? else {
        db.defer_review(scope, &j, ReviewDelay::Resource, Utc::now)?;
        report.outcome = "stale";
        return Ok(Some(report));
    };
    let ctx = Context {
        goal_id: &input.goal_id,
        note: &input.note,
        candidates: &input.candidates,
    };
    let mut random = [0u8; 16];
    if getrandom::fill(&mut random).is_err() {
        return Err(StoreError::Invalid("session entropy unavailable".into()));
    }
    let session = random
        .iter()
        .map(|b| format!("{b:02x}"))
        .collect::<String>();
    let mut m = Broker::default();
    let started = adapter(mode, case).and_then(|cmd| {
        Supervisor::start(cmd, Instant::now() + Duration::from_secs(3)).map_err(Into::into)
    });
    let result = match started {
        Ok(mut s) => {
            report.adapter_pid = s.pid();
            let result = run_session(
                &mut s,
                db,
                scope,
                &j,
                &ctx,
                &session,
                &mut report,
                &mut m,
                mode,
            );
            match result {
                Ok(reply) => match s.shutdown(Instant::now() + Duration::from_secs(3)) {
                    Ok(()) => {
                        report.verified_exit = true;
                        if let broker::Slot::Unloading(_, token) = m.slot() {
                            m.stopped(token).map_err(|_| StoreError::Conflict)?;
                        } else {
                            return Err(StoreError::Conflict);
                        }
                        Ok(reply)
                    }
                    Err(e) => {
                        // shutdown returns a non-quarantine fault only after abort verified exit.
                        report.verified_exit = e != SupervisorFault::Quarantined;
                        Err(e.into())
                    }
                },
                Err(f) => match s.abort() {
                    Ok(()) => {
                        report.verified_exit = true;
                        Err(f)
                    }
                    Err(_) => Err(Failure::Quarantined),
                },
            }
        }
        Err(f) => Err(f),
    };
    match result {
        Ok(reply) => {
            let raw = serde_json::to_vec(&reply)?;
            let outcome = db.complete_as(
                scope,
                &j,
                j.request_id(),
                &raw,
                report.infer_ms as i64,
                mode,
                Utc::now,
            )?;
            match outcome {
                Some(Disposition::Rejected) => {
                    report.verifier_rejected = true;
                    report.outcome = "quarantined";
                }
                Some(_) => {
                    report.outcome = "committed";
                    report.raw_selected = reply.selected;
                }
                None => report.outcome = "stale",
            }
        }
        Err(f) => {
            let outcome = match f {
                Failure::Busy | Failure::Resource => {
                    db.defer_review(scope, &j, ReviewDelay::Resource, Utc::now)?;
                    "resource_wait"
                }
                Failure::Stale => {
                    db.defer_review(scope, &j, ReviewDelay::Resource, Utc::now)?;
                    "stale"
                }
                Failure::Timeout => {
                    db.defer_review(scope, &j, ReviewDelay::Timeout, Utc::now)?;
                    "timeout"
                }
                Failure::Crash => {
                    db.defer_review(scope, &j, ReviewDelay::Crash, Utc::now)?;
                    "crash"
                }
                Failure::Frame => {
                    db.finish_runtime_fault(scope, &j, false, Utc::now)?;
                    "quarantined"
                }
                Failure::Context => {
                    db.finish_runtime_fault(scope, &j, true, Utc::now)?;
                    "context_too_large"
                }
                // Unverified exit: do not persist a successful result or retry
                // against a potentially owned slot. Host marker also blocks restart.
                Failure::Quarantined => {
                    db.finish_runtime_fault(scope, &j, false, Utc::now)?;
                    "quarantined"
                }
            };
            report.outcome = outcome;
        }
    }
    Ok(Some(report))
}

// This deliberately sends exactly one real-adapter preflight, then terminates
// the owned job. It cannot request load/infer and is excluded from normal tests.
#[cfg(test)]
mod real_preflight {
    use super::*;
    #[test]
    #[ignore = "explicit local hardware probe, never loads a model"]
    fn real_adapter_preflight_only() {
        assert_eq!(
            std::env::var("VISION_REAL_PREFLIGHT_ONLY").as_deref(),
            Ok("1")
        );
        let script =
            PathBuf::from(env!("CARGO_MANIFEST_DIR")).join("../core/review_runtime_adapter.py");
        let mut cmd = Command::new("python.exe");
        cmd.env_clear();
        for key in [
            "SYSTEMROOT",
            "WINDIR",
            "PATH",
            "PATHEXT",
            "TEMP",
            "TMP",
            "USERPROFILE",
            "LOCALAPPDATA",
            "SYSTEMDRIVE",
            "PROGRAMFILES",
        ] {
            if let Some(value) = std::env::var_os(key) {
                cmd.env(key, value);
            }
        }
        cmd.args(["-I", "-u"]).arg(script).arg("--live-4b");
        let mut s = Supervisor::start(cmd, Instant::now() + Duration::from_secs(4))
            .expect("supervisor start");
        let h = Header {
            v: 2,
            op: Op::Preflight,
            session_epoch: "a".repeat(32),
            request_id: "review-1-fast-1".into(),
            stage: "fast".into(),
            review_id: 1,
            generation: 0,
            fence: 1,
            snapshot_hash: "b".repeat(64),
            model: "4B".into(),
            profile: "Q4_K_M".into(),
            prompt_version: rpc::PROMPT.into(),
            budget_ms: 5000,
            deadline_ms: Utc::now().timestamp_millis() + 5000,
            adapter_pid: s.pid(),
        };
        let frame = rpc::encode(&h, None).expect("preflight frame");
        let answer = s.rpc(&frame, Instant::now() + Duration::from_secs(5), || true);
        // Even a failed preflight must verify process exit. No load operation exists here.
        s.abort().expect("verified adapter exit");
        let raw = answer.expect("real preflight reply");
        let body = rpc::decode(&raw, &h, 0, Utc::now().timestamp_millis());
        match body {
            Ok(body) => {
                let r = res(body).expect("real resource response");
                println!(
                    "REAL_PREFLIGHT ram_free_mib={} vram_free_mib={} gpu_temp_c={} route={:?} verified_exit=true model_started=false",
                    r.ram_free_mib,
                    r.vram_free_mib,
                    r.gpu_temp_c,
                    route(r, broker::Slot::Idle)
                );
            }
            Err(rpc::Fault::Resource) => {
                println!("REAL_PREFLIGHT resource_wait verified_exit=true model_started=false")
            }
            Err(e) => panic!("real preflight failed: {e:?}"),
        }
    }
}
