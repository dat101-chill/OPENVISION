//! Explicit local synthetic worker smoke, never opens the user's application DB.
use chrono::{TimeDelta, Utc};
use vision_backend::local_worker_runtime::StdioWorkerRuntime;
use vision_backend::worker::FinishResult;
use vision_backend::worker_runner::*;
use vision_backend::*;
fn run() -> Result<(), String> {
    let review = std::env::args().any(|a| a == "--review");
    let mut db = DataStore::memory().map_err(|e| e.to_string())?;
    let scope = Scope::new("synthetic", ["ci", "tasks"], ["P1"]);
    db.register_source("ci", "synthetic CI")
        .map_err(|e| e.to_string())?;
    db.register_source("tasks", "synthetic tasks")
        .map_err(|e| e.to_string())?;
    db.map_project("ci", "demo", "P1", Kind::Build)
        .map_err(|e| e.to_string())?;
    db.map_project("tasks", "demo", "P1", Kind::Goal)
        .map_err(|e| e.to_string())?;
    let at = Utc::now();
    let mut w = WorkerBroker::new(StdioWorkerRuntime::start()?);
    let ingest_goal = |db: &mut DataStore, rev, required: Option<String>| -> Result<(), String> {
        let now = Utc::now();
        db.ingest(
            &scope,
            &EventInput {
                source_id: "tasks".into(),
                event_id: format!("g{rev}"),
                project_ref: "demo".into(),
                entity_id: "G".into(),
                revision: rev,
                occurred_at: now,
                payload: Payload::Goal {
                    deadline: at + TimeDelta::minutes(10),
                    note: "Final HTML demo, send to advisor.".into(),
                    candidates: vec!["web".into(), "video".into()],
                    required_artifact: required,
                },
            },
            now,
        )
        .map_err(|e| e.to_string())?;
        Ok(())
    };
    let ingest_build = |db: &mut DataStore, rev, status| -> Result<(), String> {
        let now = Utc::now();
        db.ingest(
            &scope,
            &EventInput {
                source_id: "ci".into(),
                event_id: format!("b{rev}"),
                project_ref: "demo".into(),
                entity_id: "web".into(),
                revision: rev,
                occurred_at: now,
                payload: Payload::Build { status },
            },
            now,
        )
        .map_err(|e| e.to_string())?;
        Ok(())
    };
    let process = |db: &mut DataStore,
                   w: &mut WorkerBroker<StdioWorkerRuntime>|
     -> Result<WorkerRun, String> {
        let job = db
            .claim_worker_job(&scope, "P1", Utc::now(), 180)
            .map_err(|e| e.to_string())?
            .ok_or("missing job")?;
        w.process(db, &scope, &job, review, Utc::now)
    };
    ingest_goal(&mut db, 1, None)?;
    assert_eq!(
        process(&mut db, &mut w)?,
        WorkerRun::Finished(FinishResult::Committed)
    );
    ingest_build(&mut db, 42, BuildStatus::Failed)?;
    let result = process(&mut db, &mut w)?;
    if result == WorkerRun::Deferred {
        w.stop()?;
        return Err("preflight blocked (no model forced); synthetic job remains deferred".into());
    }
    assert_eq!(result, WorkerRun::Finished(FinishResult::Committed));
    assert!(!w.runtime().calls.is_empty());
    assert!(
        db.worker_outbox(&scope, "P1")
            .map_err(|e| e.to_string())?
            .is_empty(),
        "unverified model may not alert"
    );
    println!("AMBIGUOUS_NO_ALERT calls={:?}", w.runtime().calls);
    w.stop()?;
    ingest_goal(&mut db, 2, Some("web".into()))?;
    assert_eq!(
        process(&mut db, &mut w)?,
        WorkerRun::Finished(FinishResult::Committed)
    );
    let out = db.worker_outbox(&scope, "P1").map_err(|e| e.to_string())?;
    assert_eq!(out.len(), 1);
    let id = out[0].id;
    ingest_build(&mut db, 43, BuildStatus::Passed)?;
    assert_eq!(
        process(&mut db, &mut w)?,
        WorkerRun::Finished(FinishResult::Committed)
    );
    assert_eq!(
        db.open_worker_card(&scope, id)
            .map_err(|e| e.to_string())?
            .state,
        "resolved"
    );
    println!("WORKER_LIVE_SMOKE_OK one_alert_one_resolution no_external_send");
    Ok(())
}
fn main() {
    if let Err(e) = run() {
        eprintln!("WORKER_LIVE_SMOKE_STOPPED: {e}");
        std::process::exit(2)
    }
}
