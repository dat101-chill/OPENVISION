//! Bounded local review consumer. Explicit mode, synthetic DB, no delivery path.
use chrono::Utc;
use std::{
    env,
    path::PathBuf,
    thread,
    time::{Duration, Instant},
};
use vision_backend::{
    DataStore, Scope,
    authority::{ReviewMode, SERVICE},
    worker_runner::review_stub_once,
};

fn run() -> Result<(), Box<dyn std::error::Error>> {
    if env::var("VISION_DEMO").as_deref() != Ok("1")
        || env::var("VISION_SEMANTIC_REVIEW").as_deref() != Ok("1")
    {
        return Err("explicit synthetic demo and review opt-in required".into());
    }
    let args = env::args().skip(1).collect::<Vec<_>>();
    let (mode, seconds) = match args.as_slice() {
        [a, b] if a == "--runtime" => (b.as_str(), None),
        [a, b, s, n] if a == "--runtime" && s == "--seconds" => (
            b.as_str(),
            Some(
                n.parse::<u64>()
                    .ok()
                    .filter(|n| (1..=3600).contains(n))
                    .ok_or("seconds 1..3600")?,
            ),
        ),
        _ => return Err("use --runtime stub|fake|live-4b [--seconds N]".into()),
    };
    let mode = match mode {
        "stub" => ReviewMode::Stub,
        "fake" => ReviewMode::Fake,
        "live-4b" => ReviewMode::Live4B,
        _ => return Err("invalid runtime".into()),
    };
    if mode != ReviewMode::Stub && env::var("VISION_REVIEW_RUNTIME").as_deref() != Ok(mode.label())
    {
        return Err("explicit runtime opt-in required".into());
    }
    if mode == ReviewMode::Live4B
        && (env::var("VISION_REVIEW_LIVE_4B").as_deref() != Ok("1")
            || env::var_os("VISION_REVIEW_FAKE_CASE").is_some())
    {
        return Err("live review requires dedicated opt-in; fake case forbidden".into());
    }
    let path = PathBuf::from(env::var("VISION_DB_PATH")?);
    if !path.is_file() {
        return Err("existing synthetic DB required".into());
    }
    if mode != ReviewMode::Stub {
        #[cfg(windows)]
        if !vision_backend::review_runtime::valid_runtime_lab(&path, true) {
            return Err("non-stub runtime requires disposable lab DB".into());
        }
        #[cfg(not(windows))]
        return Err("Windows only".into());
    }
    let mut db = DataStore::open(path)?;
    if db.review_mode("P1")? != mode {
        return Err("runtime mismatch".into());
    }
    let scope = Scope::new(SERVICE, [], ["P1"]);
    let instance = format!("stub-{}", std::process::id());
    let start = Instant::now();
    let mut work = 0;
    loop {
        if !db.reviews_enabled("P1")? {
            return Err("reviews disabled".into());
        }
        let scanned = db.backfill_reviews(&scope, "P1", Utc::now)?;
        let mut count = 0;
        for _ in 0..16 {
            let processed = match mode {
                ReviewMode::Stub => review_stub_once(&mut db, &scope, &instance, Utc::now)?,
                ReviewMode::Fake | ReviewMode::Live4B => {
                    #[cfg(windows)]
                    {
                        let case =
                            env::var("VISION_REVIEW_FAKE_CASE").unwrap_or_else(|_| "normal".into());
                        if let Some(report) = vision_backend::review_runtime::review_once(
                            &mut db, &scope, &instance, mode, &case,
                        )? {
                            println!("{}", serde_json::to_string(&report)?);
                            true
                        } else {
                            false
                        }
                    }
                    #[cfg(not(windows))]
                    {
                        return Err("Windows only".into());
                    }
                }
            };
            if !processed {
                break;
            }
            count += 1;
        }
        work += count;
        let Some(limit) = seconds else { break };
        if start.elapsed().as_secs() >= limit {
            break;
        }
        thread::sleep(Duration::from_millis(if count == 16 || scanned == 16 {
            25
        } else {
            500
        }));
    }
    println!(
        "REVIEW_WORKER_OK runtime={} leases={work} {}no_external_send",
        mode.label(),
        if mode == ReviewMode::Live4B {
            ""
        } else {
            "no_model "
        }
    );
    Ok(())
}
fn main() {
    if let Err(e) = run() {
        eprintln!("REVIEW_WORKER_STOPPED: {e}");
        std::process::exit(2);
    }
}
