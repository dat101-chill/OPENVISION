//! Opt-in continuous deterministic worker. Only reads a designated synthetic DB.
//! No model, connectors, externally visible effects or system-wide service registration.
use chrono::Utc;
use std::{
    env,
    path::PathBuf,
    thread,
    time::{Duration, Instant},
};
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
    let seconds: Option<u64> = match args.as_slice() {
        [] => None,
        [flag, n] if flag == "--seconds" => Some(
            n.parse::<u64>()
                .ok()
                .filter(|v| (1..=3600).contains(v))
                .ok_or("seconds 1..3600")?,
        ),
        _ => return Err("use --seconds N or no arguments".into()),
    };
    let start = Instant::now();
    let mut db = DataStore::open(path).map_err(|e| e.to_string())?;
    let scope = Scope::new("demo-worker-loop", [], ["P1"]).with_worker();
    println!("WORKER_LOOP_READY poll_ms=500 deterministic_only no_external_send");
    let mut jobs = 0usize;
    let mut timers = 0usize;
    let mut previous_faults = None;
    while seconds.is_none_or(|n| start.elapsed() < Duration::from_secs(n)) {
        let n = db
            .run_due_deadlines(&scope, "P1", Utc::now(), 16)
            .map_err(|e| e.to_string())?;
        timers += n;
        if n > 0 {
            println!("deadline_checks={n}");
        }
        let mut batch = 0;
        for _ in 0..16 {
            let Some(job) = db
                .claim_worker_job(&scope, "P1", Utc::now(), 30)
                .map_err(|e| e.to_string())?
            else {
                break;
            };
            let result = db
                .finish_worker_job(&scope, &job, Utc::now(), &[])
                .map_err(|e| e.to_string())?;
            println!("job={} outcome={result:?}", job.id());
            jobs += 1;
            batch += 1;
        }
        // One continuation per ordinary batch; timers and publisher get a turn
        // even when a build has thousands of dependent goals.
        let fanout = db
            .claim_fanout_batch(&scope, "P1", Utc::now(), 30)
            .map_err(|e| e.to_string())?;
        let worked_fanout = fanout.is_some();
        if let Some(f) = fanout {
            let outcome = db
                .advance_fanout_batch(&scope, &f, Utc::now())
                .map_err(|e| e.to_string())?;
            println!("fanout_job={} outcome={outcome:?}", f.job_id());
        }
        let delivered = db
            .publish_local_inbox(&scope, "P1", Utc::now(), 16)
            .map_err(|e| e.to_string())?;
        if delivered > 0 {
            println!("local_receipts={delivered}");
        }
        let faults = db
            .worker_fault_summary(&scope, "P1")
            .map_err(|e| e.to_string())?;
        if previous_faults.as_ref() != Some(&faults) {
            if faults.degraded() {
                println!("WORKER_LOOP_DEGRADED {faults:?}");
            } else if previous_faults.is_some() {
                println!("WORKER_LOOP_RECOVERED");
            }
            previous_faults = Some(faults);
        }
        thread::sleep(Duration::from_millis(
            if n == 16 || batch == 16 || delivered == 16 || worked_fanout {
                25
            } else {
                500
            },
        ));
    }
    println!("WORKER_LOOP_OK jobs={jobs} deadline_checks={timers} no_external_send");
    Ok(())
}
fn main() {
    if let Err(e) = run() {
        eprintln!("WORKER_LOOP_STOPPED: {e}");
        std::process::exit(2);
    }
}
