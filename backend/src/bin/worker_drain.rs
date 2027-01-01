//! Opt-in, bounded worker pass for the synthetic demo DB. No notification delivery.
use chrono::Utc;
use std::{env, path::PathBuf};
use vision_backend::local_worker_runtime::StdioWorkerRuntime;
use vision_backend::worker_runner::*;
use vision_backend::*;
fn run() -> Result<(), String> {
    if env::var("VISION_DEMO").as_deref() != Ok("1") {
        return Err("VISION_DEMO=1 required; synthetic lab only".into());
    }
    let path =
        PathBuf::from(env::var("VISION_DB_PATH").map_err(|_| "explicit VISION_DB_PATH required")?);
    if !path.is_file() {
        return Err("existing demo database required".into());
    }
    let args: Vec<_> = env::args().skip(1).collect();
    if let [flag, id] = args.as_slice() {
        if flag == "--retry-fanout" {
            let job_id = id.parse::<i64>().map_err(|_| "invalid fanout job id")?;
            let mut db = DataStore::open(path).map_err(|e| e.to_string())?;
            let scope = Scope::new("demo-local-operator", [], ["P1"]).with_worker();
            if !db
                .retry_quarantined_fanout(&scope, "P1", job_id, Utc::now())
                .map_err(|e| e.to_string())?
            {
                return Err("no matching failed fanout".into());
            }
            println!("FANOUT_RETRY_READY job={job_id}; run worker to resume from checkpoint");
            return Ok(());
        }
    }
    if args.iter().any(|s| s != "--model" && s != "--review")
        || args.iter().any(|s| s == "--review") && !args.iter().any(|s| s == "--model")
    {
        return Err("use --model [--review] or no arguments".into());
    }
    let use_model = args.iter().any(|s| s == "--model");
    let review = args.iter().any(|s| s == "--review");
    let mut db = DataStore::open(path).map_err(|e| e.to_string())?;
    let scope = Scope::new("demo-worker", [], ["P1"]).with_worker();
    if use_model && db.has_review_config("P1").map_err(|e| e.to_string())? {
        return Err("legacy inference disabled on a semantic review database".into());
    }
    let mut broker = if use_model {
        Some(WorkerBroker::new(StdioWorkerRuntime::start()?))
    } else {
        None
    };
    let repaired = db
        .reconcile_active_episodes(&scope, "P1", Utc::now(), 64)
        .map_err(|e| e.to_string())?;
    if repaired > 0 {
        println!("historical_reconciled={repaired}");
    }
    let mut count = 0;
    let mut deferred = false;
    let mut faults_seen = 0;
    for _ in 0..16 {
        let Some(job) = db
            .claim_worker_job(&scope, "P1", Utc::now(), 180)
            .map_err(|e| e.to_string())?
        else {
            break;
        };
        let result = if let Some(w) = &mut broker {
            w.process(&mut db, &scope, &job, review, Utc::now)?
        } else {
            WorkerRun::Finished(
                db.finish_worker_job(&scope, &job, Utc::now(), &[])
                    .map_err(|e| e.to_string())?,
            )
        };
        println!("job={} outcome={result:?}", job.id());
        match result {
            WorkerRun::Deferred => {
                deferred = true;
                let released = db
                    .defer_worker_job(&scope, &job, Utc::now(), 30)
                    .map_err(|e| e.to_string())?;
                println!("resource_backoff={released} retry_after_s=30");
                break;
            }
            WorkerRun::Finished(vision_backend::worker::FinishResult::DeferredFault) => {
                faults_seen += 1
            }
            WorkerRun::Finished(_) => count += 1,
        }
    }
    if let Some(f) = db
        .claim_fanout_batch(&scope, "P1", Utc::now(), 30)
        .map_err(|e| e.to_string())?
    {
        let outcome = db
            .advance_fanout_batch(&scope, &f, Utc::now())
            .map_err(|e| e.to_string())?;
        println!("fanout_job={} outcome={outcome:?}", f.job_id());
    }
    if let Some(w) = &mut broker {
        w.stop()?;
    }
    let faults = db
        .worker_fault_summary(&scope, "P1")
        .map_err(|e| e.to_string())?;
    if faults.degraded() {
        println!("WORKER_DRAIN_DEGRADED {faults:?}");
    }
    println!(
        "WORKER_DRAIN_OK processed={count} faults_seen={faults_seen} deferred={deferred} model_enabled={use_model} no_external_send"
    );
    Ok(())
}
fn main() {
    if let Err(e) = run() {
        eprintln!("WORKER_DRAIN_STOPPED: {e}");
        std::process::exit(2)
    }
}
