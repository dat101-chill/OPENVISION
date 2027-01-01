use std::{env, path::PathBuf};
use vision_backend::*;
#[tokio::main]
async fn main() -> Result<(), Box<dyn std::error::Error>> {
    if env::var("VISION_DEMO").as_deref() != Ok("1") {
        return Err(
            "Set VISION_DEMO=1 for synthetic lab only. No production data configured.".into(),
        );
    }
    let token =
        env::var("VISION_API_TOKEN").map_err(|_| "VISION_API_TOKEN required (24+ chars)")?;
    let reviews = env::var("VISION_SEMANTIC_REVIEW").ok();
    if let Some(flag) = &reviews {
        if !matches!(flag.as_str(), "0" | "1") || env::var_os("VISION_DB_PATH").is_none() {
            return Err(
                "review setting requires 0 or 1 and explicit synthetic VISION_DB_PATH".into(),
            );
        }
    }
    let runtime = env::var("VISION_REVIEW_RUNTIME").ok();
    if runtime
        .as_deref()
        .is_some_and(|m| !matches!(m, "stub" | "fake" | "live-4b"))
    {
        return Err("invalid runtime mode".into());
    }
    if runtime.as_deref() == Some("live-4b")
        && env::var("VISION_REVIEW_LIVE_4B").as_deref() != Ok("1")
    {
        return Err("live review requires dedicated opt-in".into());
    }
    let nonstub = matches!(runtime.as_deref(), Some("fake" | "live-4b"));
    if nonstub && (reviews.is_none() || env::var_os("VISION_DB_PATH").is_none()) {
        return Err("non-stub runtime requires explicit disposable lab DB".into());
    }
    let file = PathBuf::from(
        env::var("VISION_DB_PATH").unwrap_or_else(|_| "data/vision-demo.sqlite".into()),
    );
    if nonstub {
        #[cfg(windows)]
        if !review_runtime::valid_runtime_lab(&file, file.exists()) {
            return Err("non-stub runtime requires explicit disposable lab DB".into());
        }
        #[cfg(not(windows))]
        return Err("Windows only".into());
    }
    if let Some(p) = file.parent().filter(|p| !p.as_os_str().is_empty()) {
        std::fs::create_dir_all(p)?;
    }
    let mut db = DataStore::open(file)?;
    db.register_source("demo-ci", "Synthetic CI")?;
    db.register_source("demo-tasks", "Synthetic task adapter")?;
    db.map_project("demo-ci", "demo-project", "P1", Kind::Build)?;
    db.map_project("demo-tasks", "demo-project", "P1", Kind::Goal)?;
    match reviews.as_deref() {
        Some("1") => {
            let mode = match env::var("VISION_REVIEW_RUNTIME").as_deref() {
                Ok("fake") => authority::ReviewMode::Fake,
                Ok("live-4b") => authority::ReviewMode::Live4B,
                Ok("stub") | Err(env::VarError::NotPresent) => authority::ReviewMode::Stub,
                _ => return Err("invalid runtime mode".into()),
            };
            db.enable_reviews_with_runtime("P1", "demo-owner", chrono::Utc::now(), mode)?
        }
        Some("0") => db.set_reviews_enabled("P1", false, chrono::Utc::now())?,
        _ => {}
    }
    // A configured project keeps the split even if review processing is paused.
    // Without the second bearer no HTTP adapter can ingest into this lab.
    let principals = if db.has_review_config("P1")? {
        let mut keys = vec![(token, Scope::new("demo-owner", [], ["P1"]).with_inbox_ack())];
        if let Ok(ingress) = env::var("VISION_INGRESS_TOKEN") {
            keys.push((
                ingress,
                Scope::new("demo-ingress", ["demo-ci", "demo-tasks"], ["P1"]),
            ));
        }
        keys
    } else {
        vec![(
            token,
            Scope::new("demo-owner", ["demo-ci", "demo-tasks"], ["P1"]).with_inbox_ack(),
        )]
    };
    let state = AppState::new(db, principals)?;
    let port: u16 = env::var("VISION_PORT")
        .unwrap_or_else(|_| "8788".into())
        .parse()?;
    let listener = tokio::net::TcpListener::bind(("127.0.0.1", port)).await?;
    println!(
        "VISION backend listening at http://{}",
        listener.local_addr()?
    );
    axum::serve(listener, router(state))
        .with_graceful_shutdown(async {
            let _ = tokio::signal::ctrl_c().await;
        })
        .await?;
    Ok(())
}
