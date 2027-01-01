//! Integration tests use the real executable, isolated v6 files and a Python
//! child with its own disposable subprocess. No live model flag or production DB.
#![cfg(windows)]
use chrono::{TimeDelta, Utc};
use rusqlite::Connection;
use std::{
    path::PathBuf,
    process::{Child, Command, Stdio},
    sync::Mutex,
    thread,
    time::{Duration, Instant},
};
use vision_backend::authority::{ReviewMode, SERVICE};
use vision_backend::*;

static SLOT: Mutex<()> = Mutex::new(());
struct Lab {
    _dir: tempfile::TempDir,
    path: PathBuf,
    db: DataStore,
    sql: Connection,
}
fn owner() -> Scope {
    Scope::new("demo-owner", [], ["P1"])
}
fn svc() -> Scope {
    Scope::new(SERVICE, [], ["P1"])
}

impl Lab {
    fn new() -> Self {
        let root = PathBuf::from(env!("CARGO_MANIFEST_DIR")).join("data/review-runtime-smoke");
        std::fs::create_dir_all(&root).unwrap();
        let dir = tempfile::tempdir_in(root).unwrap();
        let path = dir.path().join("vision.sqlite");
        let mut db = DataStore::open(&path).unwrap();
        for (source, kind) in [("demo-tasks", Kind::Goal), ("demo-ci", Kind::Build)] {
            db.register_source(source, "Synthetic").unwrap();
            db.map_project(source, "demo-project", "P1", kind).unwrap();
        }
        db.enable_reviews_with_runtime("P1", "demo-owner", Utc::now(), ReviewMode::Fake)
            .unwrap();
        let sql = Connection::open(&path).unwrap();
        let mut lab = Self {
            _dir: dir,
            path,
            db,
            sql,
        };
        lab.event(
            1,
            Payload::Goal {
                note: "private-canary installer".into(),
                candidates: vec!["installer".into()],
                required_artifact: None,
                deadline: Utc::now() + TimeDelta::hours(2),
            },
        );
        lab.event(
            43,
            Payload::Build {
                status: BuildStatus::Failed,
            },
        );
        lab.drain();
        assert_eq!(lab.value("SELECT status FROM semantic_reviews"), "pending");
        lab
    }

    fn event(&mut self, rev: u64, payload: Payload) {
        let (source, id) = if matches!(payload, Payload::Goal { .. }) {
            ("demo-tasks", "g")
        } else {
            ("demo-ci", "installer")
        };
        let now = Utc::now();
        self.db
            .ingest(
                &Scope::new("ingress", [source], ["P1"]),
                &EventInput {
                    source_id: source.into(),
                    project_ref: "demo-project".into(),
                    event_id: format!("{id}-{rev}"),
                    entity_id: id.into(),
                    revision: rev,
                    occurred_at: now,
                    payload,
                },
                now,
            )
            .unwrap();
    }
    fn drain(&mut self) {
        let w = Scope::new("worker", [], ["P1"]).with_worker();
        while let Some(j) = self.db.claim_worker_job(&w, "P1", Utc::now(), 30).unwrap() {
            self.db.finish_worker_job(&w, &j, Utc::now(), &[]).unwrap();
        }
    }
    fn value(&self, q: &str) -> String {
        self.sql.query_row(q, [], |r| r.get(0)).unwrap()
    }
    fn count(&self, q: &str) -> i64 {
        self.sql.query_row(q, [], |r| r.get(0)).unwrap()
    }

    fn command(&self) -> Command {
        let mut c = Command::new(env!("CARGO_BIN_EXE_review_worker"));
        for (name, _) in std::env::vars_os() {
            if name
                .to_string_lossy()
                .to_ascii_uppercase()
                .starts_with("VISION_")
            {
                c.env_remove(name);
            }
        }
        c.env("VISION_DEMO", "1")
            .env("VISION_SEMANTIC_REVIEW", "1")
            .env("VISION_DB_PATH", &self.path)
            .env("VISION_REVIEW_RUNTIME", "fake")
            .env("VISION_API_TOKEN", "must-never-reach-child")
            .stdout(Stdio::piped())
            .stderr(Stdio::piped());
        c
    }
    fn spawn(&self, case: &str) -> Child {
        self.command()
            .args(["--runtime", "fake"])
            .env("VISION_REVIEW_FAKE_CASE", case)
            .spawn()
            .unwrap()
    }
    fn wait_running(&self) {
        let until = Instant::now() + Duration::from_secs(5);
        while self.count("SELECT count(*) FROM semantic_reviews WHERE status='running'") == 0 {
            assert!(Instant::now() < until, "no claim");
            thread::sleep(Duration::from_millis(20));
        }
        thread::sleep(Duration::from_millis(350));
    }
    fn no_result(&self) {
        assert_eq!(self.count("SELECT count(*) FROM semantic_results"), 0);
        assert_eq!(self.count("SELECT count(*) FROM worker_incidents"), 0);
    }
}
fn wait(mut child: Child) -> serde_json::Value {
    let until = Instant::now() + Duration::from_secs(12);
    while child.try_wait().unwrap().is_none() {
        if Instant::now() >= until {
            let _ = child.kill();
            let _ = child.wait();
            panic!("worker exceeded test deadline");
        }
        thread::sleep(Duration::from_millis(20));
    }
    let output = child.wait_with_output().unwrap();
    assert!(output.status.success(), "{:?}", output.status);
    let text = String::from_utf8(output.stdout).unwrap();
    assert!(!text.contains("private-canary") && !text.contains("must-never"));
    text.lines()
        .find(|s| s.starts_with('{'))
        .map(|s| serde_json::from_str(s).unwrap())
        .unwrap_or(serde_json::Value::Null)
}

#[test]
fn rejects_switching_lab_or_enabling_live_without_opt_in() {
    let mut lab = Lab::new();
    assert!(
        lab.db
            .enable_reviews("P1", "demo-owner", Utc::now())
            .is_err()
    );
    for runtime in ["live-4b", "stub"] {
        let status = lab
            .command()
            .env("VISION_REVIEW_RUNTIME", runtime)
            .args(["--runtime", runtime])
            .status()
            .unwrap();
        assert!(!status.success());
    }
    let status = lab
        .command()
        .env("VISION_REVIEW_RUNTIME", "live-4b")
        .env("VISION_REVIEW_LIVE_4B", "1")
        .args(["--runtime", "live-4b"])
        .status()
        .unwrap();
    assert!(!status.success());
    let elsewhere = tempfile::tempdir().unwrap().path().join("vision.sqlite");
    assert!(
        !lab.command()
            .env("VISION_DB_PATH", elsewhere)
            .args(["--runtime", "fake"])
            .status()
            .unwrap()
            .success()
    );
    assert_eq!(lab.count("SELECT count(*) FROM review_request_ledger"), 0);
}

#[test]
fn subprocess_result_is_fenced_audited_and_replayed_once() {
    let _lock = SLOT.lock().unwrap_or_else(|e| e.into_inner());
    let lab = Lab::new();
    let result = wait(lab.spawn("normal"));
    assert_eq!(result["outcome"], "committed");
    assert_eq!(result["verified_exit"], true);
    assert_ne!(result["model_pid"], result["adapter_pid"]);
    assert_eq!(result["raw_selected"], serde_json::json!(["installer"]));
    assert!(wait(lab.spawn("normal")).is_null());
    assert_eq!(
        lab.count(
            "SELECT count(*) FROM semantic_results WHERE model='fake-v2' AND quant='none'
        AND length(prompt_hash)=64 AND proof='unknown' AND candidate='installer' AND elapsed_ms>0"
        ),
        1
    );
    assert_eq!(lab.count("SELECT count(*) FROM review_request_ledger"), 1);
    assert_eq!(lab.count("SELECT count(*) FROM workflow_audit WHERE object_kind='review' AND to_status='clarify' AND fence=1"),1);
    assert_eq!(
        lab.count("SELECT count(*) FROM workflow_audit WHERE evidence_ref LIKE '%private-canary%'"),
        0
    );
    assert_eq!(lab.count("SELECT count(*) FROM worker_incidents"), 0);
}

#[test]
fn invalid_or_unsolicited_frames_never_commit_suggestions() {
    let _lock = SLOT.lock().unwrap_or_else(|e| e.into_inner());
    for case in [
        "bad_session",
        "bad_request",
        "bad_pid",
        "foreign_pid",
        "extra",
        "malformed",
        "oversized",
        "wrong_fence",
        "wrong_snapshot",
        "wrong_generation",
        "extra_after_stop",
        "invented",
    ] {
        let lab = Lab::new();
        let outcome = wait(lab.spawn(case));
        assert_eq!(outcome["outcome"], "quarantined", "{case} {outcome}");
        assert_eq!(outcome["verified_exit"], true);
        assert_eq!(
            lab.value("SELECT status FROM semantic_reviews"),
            "quarantined"
        );
        assert_eq!(
            lab.count("SELECT count(*) FROM semantic_results WHERE candidate IS NOT NULL"),
            0
        );
        assert!(outcome["raw_selected"].as_array().unwrap().is_empty());
    }
}

#[test]
fn death_at_each_stage_releases_owned_job_and_defers() {
    let _lock = SLOT.lock().unwrap_or_else(|e| e.into_inner());
    for case in ["die_start", "die_load", "die_infer", "die_stop"] {
        let lab = Lab::new();
        let out = wait(lab.spawn(case));
        assert_eq!(out["outcome"], "crash", "{case} {out}");
        assert_eq!(out["verified_exit"], true);
        lab.no_result();
        assert_eq!(lab.count("SELECT failures FROM semantic_reviews"), 1);
    }
}

#[test]
fn limited_retry_budgets_and_context_overflow() {
    let _lock = SLOT.lock().unwrap_or_else(|e| e.into_inner());
    for (case, n, terminal) in [
        ("timed_out", 3, "quarantined"),
        ("cold_low", 5, "clarify"),
        ("warm_low", 5, "clarify"),
        ("context_limit", 1, "clarify"),
    ] {
        let mut lab = Lab::new();
        // First attempt uses the actual supervisor and child. For remaining
        // attempts advance the independent trusted clock through the real
        // queue API; never bypass the SQLite transition trigger or sleep 450s.
        let out = wait(lab.spawn(case));
        assert_eq!(out["verified_exit"], true, "{case} {out}");
        let expected = match case {
            "timed_out" => "timeout",
            "context_limit" => "context_too_large",
            _ => "resource_wait",
        };
        assert_eq!(out["outcome"], expected);
        for _ in 1..n {
            assert_eq!(lab.count("SELECT count(*) FROM semantic_reviews WHERE status='pending' AND retry_at>created_at"),1);
            let timestamp = lab.value("SELECT retry_at FROM semantic_reviews");
            let now = chrono::DateTime::parse_from_rfc3339(&timestamp)
                .unwrap()
                .with_timezone(&Utc)
                + TimeDelta::milliseconds(1);
            let job = lab
                .db
                .claim_review(&svc(), "retry-clock", || now)
                .unwrap()
                .unwrap();
            let why = if case == "timed_out" {
                vision_backend::semantic_review::ReviewDelay::Timeout
            } else {
                vision_backend::semantic_review::ReviewDelay::Resource
            };
            assert!(lab.db.defer_review(&svc(), &job, why, || now).unwrap());
        }
        assert_eq!(lab.value("SELECT status FROM semantic_reviews"), terminal);
        assert_eq!(lab.count("SELECT count(*) FROM review_request_ledger"), n);
        assert!(wait(lab.spawn("normal")).is_null());
        lab.no_result();
    }
}

#[test]
fn host_exclusive_and_cancellation_kills_only_owner() {
    let _lock = SLOT.lock().unwrap_or_else(|e| e.into_inner());
    let mut a = Lab::new();
    let b = Lab::new();
    let pending = a.spawn("slow_infer");
    a.wait_running();
    // Exercise the actual legacy interactive chat startup gate with no chance
    // of launching a model even if synchronization fails.
    let started = Instant::now();
    let chat = Command::new("python.exe")
        .args([
            "-B",
            concat!(env!("CARGO_MANIFEST_DIR"), "/../core/run_local.py"),
            "--chat",
            "--slot-probe-only",
        ])
        .output()
        .unwrap();
    assert_eq!(chat.status.code(), Some(3), "{:?}", chat);
    assert!(String::from_utf8_lossy(&chat.stdout).contains("VISION_SLOT_BUSY"));
    assert!(started.elapsed() < Duration::from_secs(2));
    println!(
        "CHAT_BUSY_GATE_MS={} (no answer, no model)",
        started.elapsed().as_millis()
    );
    let blocked = wait(b.spawn("normal"));
    assert_eq!(blocked["outcome"], "resource_wait");
    assert_eq!(blocked["inference_calls"], 0);
    a.db.cancel_review(&owner(), "P1", 1, 2, "user_request", "key", None)
        .unwrap();
    let cancelled = wait(pending);
    assert_eq!(cancelled["outcome"], "stale");
    assert_eq!(cancelled["verified_exit"], true);
    assert_eq!(a.value("SELECT status FROM semantic_reviews"), "cancelled");
    a.no_result();
    b.no_result();
    assert_eq!(wait(Lab::new().spawn("normal"))["outcome"], "committed");
}

#[test]
fn revoke_regrant_snapshot_and_fence_changes_interrupt_inflight() {
    let _lock = SLOT.lock().unwrap_or_else(|e| e.into_inner());
    for case in ["revoke", "late_pass", "lease_loss"] {
        let mut lab = Lab::new();
        let pending = lab.spawn("slow_infer");
        lab.wait_running();
        match case {
            "revoke" => {
                for value in [false, true] {
                    lab.db
                        .set_review_grant("P1", SERVICE, "review.run", "project", value, Utc::now())
                        .unwrap();
                }
            }
            "late_pass" => lab.event(
                42,
                Payload::Build {
                    status: BuildStatus::Passed,
                },
            ),
            _ => {
                // Reap from another connection, with the second worker's trusted test clock.
                let now = Utc::now();
                lab.db
                    .review_tick(&svc(), || now + TimeDelta::seconds(61))
                    .unwrap();
                lab.db
                    .claim_review(&svc(), "next", || now + TimeDelta::seconds(80))
                    .unwrap()
                    .unwrap();
            }
        }
        let result = wait(pending);
        assert_eq!(result["outcome"], "stale", "{case} {result}");
        assert_eq!(result["verified_exit"], true);
        lab.no_result();
        if case == "lease_loss" {
            assert_eq!(
                lab.value("SELECT lease_owner FROM semantic_reviews"),
                "next"
            );
            assert_eq!(lab.count("SELECT fence FROM semantic_reviews"), 2);
        } else {
            assert_eq!(
                lab.value("SELECT status FROM semantic_reviews WHERE id=1"),
                "superseded"
            );
        }
    }
}

#[test]
fn python_host_lock_blocks_rust_and_releases_after_verified_exit() {
    use std::io::{BufRead, BufReader, Write};
    let _lock = SLOT.lock().unwrap_or_else(|e| e.into_inner());
    let script = concat!(
        "import sys;sys.path.insert(0,r'",
        env!("CARGO_MANIFEST_DIR"),
        "/../core');from host_slot import HostSlot;
with HostSlot():
 print('ready',flush=True); sys.stdin.readline()
"
    );
    let mut child = Command::new("python.exe")
        .args(["-B", "-c", script])
        .stdin(Stdio::piped())
        .stdout(Stdio::piped())
        .spawn()
        .unwrap();
    let mut reader = BufReader::new(child.stdout.take().unwrap());
    let mut line = String::new();
    reader.read_line(&mut line).unwrap();
    let lab = Lab::new();
    let ready = line.trim() == "ready";
    let outcome = if ready {
        Some(wait(lab.spawn("normal")))
    } else {
        None
    };
    if let Some(mut input) = child.stdin.take() {
        let _ = input.write_all(b"stop\n");
    }
    let code = child.wait().unwrap();
    assert!(ready && code.success());
    let report = outcome.unwrap();
    assert_eq!(report["outcome"], "resource_wait");
    assert_eq!(report["inference_calls"], 0);
    lab.no_result();
    assert_eq!(wait(Lab::new().spawn("normal"))["outcome"], "committed");
}
