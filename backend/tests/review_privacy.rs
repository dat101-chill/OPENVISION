//! No real identities or network. Test legacy Axum handlers on the same SQLite
//! file as a separate administrative/worker connection.
use axum::{
    Router,
    body::{Body, to_bytes},
    http::Request,
};
use chrono::{TimeDelta, Utc};
use serde_json::{Value, json};
use tower::ServiceExt;
use vision_backend::*;

const ALICE: &str = "lab-only-alice-000000000000000";
const BOB: &str = "lab-only-bob-00000000000000000";
const NOTE: &str = "synthetic-private-note";
const VIEWS: [&str; 3] = ["state", "goals/G/context", "outbox/1/card"];

async fn call(a: &Router, token: &str, path: &str, event: Option<&Value>) -> (u16, Value) {
    let mut r = Request::builder()
        .uri(path)
        .header("authorization", format!("Bearer {token}"));
    let body = if let Some(event) = event {
        r = r.method("POST").header("content-type", "application/json");
        Body::from(event.to_string())
    } else {
        Body::empty()
    };
    let result = a.clone().oneshot(r.body(body).unwrap()).await.unwrap();
    let status = result.status().as_u16();
    let bytes = to_bytes(result.into_body(), 65536).await.unwrap();
    (
        status,
        serde_json::from_slice(&bytes).unwrap_or(Value::Null),
    )
}

fn setup(configured: bool) -> (tempfile::TempDir, Router, DataStore) {
    let dir = tempfile::tempdir().unwrap();
    let file = dir.path().join("lab.sqlite");
    let mut db = DataStore::open(&file).unwrap();
    for (source, kind) in [("tasks", Kind::Goal), ("ci", Kind::Build)] {
        db.register_source(source, source).unwrap();
        db.map_project(source, "ext", "P1", kind).unwrap();
    }
    if configured {
        db.enable_reviews("P1", "alice", Utc::now()).unwrap();
    }
    let a = router(
        AppState::new(
            DataStore::open(&file).unwrap(),
            vec![
                (ALICE.into(), Scope::new("alice", ["tasks", "ci"], ["P1"])),
                (BOB.into(), Scope::new("bob", [], ["P1"])),
            ],
        )
        .unwrap(),
    );
    (dir, a, db)
}

fn goal() -> Value {
    json!({"source_id":"tasks","event_id":"g1","project_ref":"ext","entity_id":"G","revision":1,
        "occurred_at":Utc::now()-TimeDelta::seconds(1),
        "payload":{"kind":"goal","note":NOTE,"deadline":Utc::now()+TimeDelta::minutes(7),
        "candidates":["A"],"required_artifact":"A"}})
}

async fn explicit_incident(a: &Router, db: &mut DataStore) {
    assert_eq!(call(a, ALICE, "/v1/events", Some(&goal())).await.0, 201);
    let build = json!({"source_id":"ci","event_id":"a1","project_ref":"ext","entity_id":"A",
        "revision":1,"occurred_at":Utc::now()-TimeDelta::seconds(1),
        "payload":{"kind":"build","status":"failed"}});
    assert_eq!(call(a, ALICE, "/v1/events", Some(&build)).await.0, 201);
    let worker = Scope::new("worker", [], ["P1"]).with_worker();
    for _ in 0..2 {
        let job = db
            .claim_worker_job(&worker, "P1", Utc::now(), 30)
            .unwrap()
            .unwrap();
        assert_eq!(
            db.finish_worker_job(&worker, &job, Utc::now(), &[])
                .unwrap(),
            worker::FinishResult::Committed
        );
    }
}

async fn assert_views(a: &Router, token: &str, expected: u16, note: &str) {
    for suffix in VIEWS {
        let path = format!("/v1/projects/P1/{suffix}");
        let (status, body) = call(a, token, &path, None).await;
        assert_eq!(status, expected, "{path}");
        if note.is_empty() {
            assert!(!body.to_string().contains(NOTE), "{path} leaked the note");
        }
        if expected == 200 {
            let g = match suffix {
                "state" => body["facts"]
                    .as_array()
                    .unwrap()
                    .iter()
                    .find(|x| x["entity_id"] == "G")
                    .unwrap(),
                "goals/G/context" => &body["goal"],
                _ => &body["evidence"]["goal"],
            };
            assert_eq!(g["event_id"], "g1");
            assert_eq!(g["payload"]["note"], note);
            assert_eq!(g["payload"]["required_artifact"], "A");
        }
    }
}

#[tokio::test]
async fn ingest_echo_is_redacted_on_insert_and_replay_without_changing_the_ledger() {
    let (_dir, a, mut db) = setup(true);
    let event = goal();
    for code in [201, 200] {
        let (status, body) = call(&a, ALICE, "/v1/events", Some(&event)).await;
        assert_eq!(status, code);
        assert_eq!(body["fact"]["payload"]["note"], "");
        assert!(!body.to_string().contains(NOTE));
        db.set_reviews_enabled("P1", false, Utc::now()).unwrap();
    }
    let stored = db
        .context(&Scope::new("alice", [], ["P1"]), "P1", "G", Utc::now())
        .unwrap();
    assert!(matches!(stored.goal.payload, Payload::Goal {note,..} if note==NOTE));
}

#[tokio::test]
async fn configured_legacy_reads_hide_notes_across_toggle_and_respect_source_revocation() {
    let (_dir, a, mut db) = setup(true);
    explicit_incident(&a, &mut db).await;
    assert_views(&a, ALICE, 200, "").await;
    db.set_reviews_enabled("P1", false, Utc::now()).unwrap();
    assert_views(&a, ALICE, 200, "").await;
    db.set_review_grant("P1", "alice", "source.process", "tasks", false, Utc::now())
        .unwrap();
    assert_views(&a, ALICE, 403, "").await;
}

#[tokio::test]
async fn project_handover_never_reopens_historical_unscoped_views() {
    let (_dir, a, mut db) = setup(true);
    explicit_incident(&a, &mut db).await;
    for source in ["tasks", "ci"] {
        db.set_review_grant("P1", "bob", "source.process", source, true, Utc::now())
            .unwrap();
    }
    db.bind_review_owner("P1", "", "bob", true, Utc::now())
        .unwrap();
    assert_views(&a, BOB, 403, "").await;
    db.bind_review_owner("P1", "", "alice", true, Utc::now())
        .unwrap();
    db.set_reviews_enabled("P1", false, Utc::now()).unwrap();
    assert_views(&a, ALICE, 403, "").await;
}

#[tokio::test]
async fn same_owner_override_keeps_views_until_actual_recipient_change() {
    let (_dir, a, mut db) = setup(true);
    explicit_incident(&a, &mut db).await;
    db.bind_review_owner("P1", "G", "alice", true, Utc::now())
        .unwrap();
    assert_views(&a, ALICE, 200, "").await;
    db.bind_review_owner("P1", "G", "bob", true, Utc::now())
        .unwrap();
    db.bind_review_owner("P1", "G", "alice", true, Utc::now())
        .unwrap();
    assert_views(&a, ALICE, 403, "").await;
}

#[tokio::test]
async fn unconfigured_legacy_project_preserves_the_original_http_contract() {
    let (_dir, a, mut db) = setup(false);
    explicit_incident(&a, &mut db).await;
    assert_views(&a, ALICE, 200, NOTE).await;
    let mut second = goal();
    second["event_id"] = json!("g2");
    second["revision"] = json!(2);
    let (status, body) = call(&a, ALICE, "/v1/events", Some(&second)).await;
    assert_eq!(status, 201);
    assert_eq!(body["fact"]["payload"]["note"], NOTE);
}
