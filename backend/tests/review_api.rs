//! Review endpoints use the same Axum auth middleware as ingest. No model or network.
use axum::{
    Router,
    body::{Body, to_bytes},
    http::{Request, StatusCode},
};
use chrono::{TimeDelta, Utc};
use serde_json::{Value, json};
use tower::ServiceExt;
use vision_backend::*;

const ALICE: &str = "synthetic-owner-a-0000000000000";
const BOB: &str = "synthetic-owner-b-0000000000000";
const VIEW: &str = "synthetic-viewer-00000000000000";
const OTHER: &str = "synthetic-other-project-0000000";
const REVIEWS: &str = "/v1/projects/P1/reviews";

fn app(db: DataStore) -> Router {
    router(
        AppState::new(
            db,
            vec![
                (
                    ALICE.into(),
                    Scope::new("alice", [], ["P1"]).with_inbox_ack(),
                ),
                (BOB.into(), Scope::new("bob", [], ["P1"])),
                (VIEW.into(), Scope::new("viewer", [], ["P1"])),
                (OTHER.into(), Scope::new("alice", [], ["P2"])),
            ],
        )
        .unwrap(),
    )
}

async fn call(
    app: &Router,
    token: &str,
    uri: &str,
    key: Option<&str>,
    body: Option<Value>,
) -> (StatusCode, Value) {
    let mut req = Request::builder()
        .uri(uri)
        .header("authorization", format!("Bearer {token}"));
    if let Some(key) = key {
        req = req.header("idempotency-key", key);
    }
    let body = if let Some(value) = body {
        req = req
            .method("POST")
            .header("content-type", "application/json");
        Body::from(value.to_string())
    } else {
        Body::empty()
    };
    let res = app.clone().oneshot(req.body(body).unwrap()).await.unwrap();
    let status = res.status();
    if uri.starts_with(REVIEWS) && key.is_none() && status == StatusCode::OK {
        assert_eq!(res.headers()["cache-control"], "no-store");
    }
    let bytes = to_bytes(res.into_body(), 65536).await.unwrap();
    let raw = std::str::from_utf8(&bytes).unwrap();
    for forbidden in [
        "private-note",
        "grant_vector",
        "lease_owner",
        "request_id",
        "service_id",
        "subject_id",
        ALICE,
        BOB,
    ] {
        assert!(!raw.contains(forbidden), "unexpected review response data");
    }
    (
        status,
        serde_json::from_slice(&bytes).unwrap_or(Value::Null),
    )
}

#[tokio::test]
async fn auth_and_project_before_object_existence() {
    let a = app(DataStore::memory().unwrap());
    for (suffix, body) in [
        ("", None),
        ("/42", None),
        (
            "/42/cancel",
            Some(json!({"expected_version":1,"reason":"user_request"})),
        ),
        (
            "/42/retry",
            Some(json!({"expected_version":1,"expected_generation":0})),
        ),
    ] {
        let path = format!("{REVIEWS}{suffix}");
        for (token, expected) in [("bad", 401), (OTHER, 403), (VIEW, 403)] {
            assert_eq!(
                call(&a, token, &path, Some("attempt"), body.clone())
                    .await
                    .0,
                expected
            );
        }
    }
}

fn fixture() -> (tempfile::TempDir, Router, DataStore) {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("reviews.db");
    let mut db = DataStore::open(&path).unwrap();
    let now = Utc::now() - TimeDelta::seconds(2);
    let ingress = Scope::new("ingress", ["tasks", "ci"], ["P1"]);
    for (source, kind) in [("tasks", Kind::Goal), ("ci", Kind::Build)] {
        db.register_source(source, source).unwrap();
        db.map_project(source, "lab", "P1", kind).unwrap();
    }
    db.enable_reviews("P1", "alice", now).unwrap();
    db.bind_review_owner("P1", "G2", "bob", true, now).unwrap();
    for (capability, resource) in [
        ("review.read", "project"),
        ("review.cancel", "project"),
        ("review.retry", "project"),
        ("source.process", "tasks"),
        ("source.process", "ci"),
    ] {
        db.set_review_grant("P1", "bob", capability, resource, true, now)
            .unwrap();
    }
    let mut send = |source: &str, id: &str, payload: Payload| {
        db.ingest(
            &ingress,
            &EventInput {
                source_id: source.into(),
                event_id: format!("{id}-1"),
                project_ref: "lab".into(),
                entity_id: id.into(),
                revision: 1,
                occurred_at: now,
                payload,
            },
            now,
        )
        .unwrap();
    };
    send(
        "ci",
        "A",
        Payload::Build {
            status: BuildStatus::Failed,
        },
    );
    for id in ["G1", "G2", "G3"] {
        send(
            "tasks",
            id,
            Payload::Goal {
                deadline: now + TimeDelta::minutes(10),
                note: "A private-note".into(),
                candidates: vec!["A".into()],
                required_artifact: None,
            },
        );
    }
    let worker = Scope::new("worker", [], ["P1"]).with_worker();
    for _ in 0..4 {
        let job = db
            .claim_worker_job(&worker, "P1", now, 30)
            .unwrap()
            .unwrap();
        assert_eq!(
            db.finish_worker_job(&worker, &job, now, &[]).unwrap(),
            worker::FinishResult::Committed
        );
    }
    (dir, app(DataStore::open(&path).unwrap()), db)
}

async fn list(a: &Router, token: &str, query: &str) -> Vec<Value> {
    let (status, mut body) = call(a, token, &format!("{REVIEWS}{query}"), None, None).await;
    assert_eq!(status, 200);
    assert_eq!(body.as_object().unwrap().len(), 1);
    body["entries"].take().as_array().unwrap().clone()
}

#[tokio::test]
async fn two_owners_have_disjoint_pages_cards_and_mutations() {
    let (_dir, a, _db) = fixture();
    let alice = list(&a, ALICE, "?after=0&limit=1").await;
    assert_eq!(alice.len(), 1);
    assert_eq!(alice[0]["goal_id"], "G1");
    let page = list(&a, ALICE, &format!("?after={}&limit=1", alice[0]["id"])).await;
    assert_eq!(page.len(), 1);
    assert_eq!(page[0]["goal_id"], "G3");
    let bob = list(&a, BOB, "").await;
    assert_eq!(bob.len(), 1);
    assert_eq!(bob[0]["goal_id"], "G2");
    let detail = format!("{REVIEWS}/{}", bob[0]["id"]);
    assert_eq!(call(&a, BOB, &detail, None, None).await.1["goal_id"], "G2");
    assert_eq!(call(&a, ALICE, &detail, None, None).await.0, 404);
    for (action, body) in [
        (
            "cancel",
            json!({"expected_version":1,"reason":"user_request"}),
        ),
        (
            "retry",
            json!({"expected_version":1,"expected_generation":0}),
        ),
    ] {
        assert_eq!(
            call(
                &a,
                ALICE,
                &format!("{detail}/{action}"),
                Some("cross"),
                Some(body)
            )
            .await
            .0,
            404
        );
    }
    // Legacy routes cannot safely expose a project shared by distinct recipients.
    for suffix in ["state", "goals/G2/context", "outbox", "inbox"] {
        assert_eq!(
            call(&a, ALICE, &format!("/v1/projects/P1/{suffix}"), None, None)
                .await
                .0,
            403
        );
    }
}

#[tokio::test]
async fn epochs_are_rechecked_even_when_the_bearer_did_not_change() {
    let (_dir, a, mut db) = fixture();
    let card = &list(&a, BOB, "").await[0];
    let path = format!("{REVIEWS}/{}", card["id"]);
    db.set_review_grant("P1", "bob", "source.process", "ci", false, Utc::now())
        .unwrap();
    for route in [REVIEWS, path.as_str()] {
        assert_eq!(call(&a, BOB, route, None, None).await.0, 403);
    }
    db.set_review_grant("P1", "bob", "source.process", "ci", true, Utc::now())
        .unwrap();
    assert!(list(&a, BOB, "").await.is_empty());
    assert_eq!(call(&a, BOB, &path, None, None).await.0, 404);
    assert_eq!(list(&a, ALICE, "").await.len(), 2);
    db.bind_review_owner("P1", "G1", "bob", true, Utc::now())
        .unwrap();
    assert_eq!(list(&a, ALICE, "").await.len(), 1);
    assert!(list(&a, BOB, "").await.is_empty());
}

#[tokio::test]
async fn late_fact_hides_references_before_another_worker_tick() {
    let (_dir, a, mut db) = fixture();
    let card = &list(&a, BOB, "").await[0];
    assert_eq!(card["stale"], false);
    assert_eq!(card["refs"].as_array().unwrap().len(), 2);
    let now = Utc::now();
    db.ingest(
        &Scope::new("ingress", ["ci"], ["P1"]),
        &EventInput {
            source_id: "ci".into(),
            event_id: "A-2".into(),
            project_ref: "lab".into(),
            entity_id: "A".into(),
            revision: 2,
            occurred_at: now,
            payload: Payload::Build {
                status: BuildStatus::Passed,
            },
        },
        now,
    )
    .unwrap();
    let path = format!("{REVIEWS}/{}", card["id"]);
    let (status, updated) = call(&a, BOB, &path, None, None).await;
    assert_eq!(status, 200);
    assert_eq!(updated["stale"], true);
    assert_eq!(updated["refs"], json!([]));
    assert!(updated["candidate"].is_null());
    assert_eq!(updated["verdict"], "clarify");
    let body = json!({"expected_version":card["version"],"reason":"user_request"});
    assert_eq!(
        call(&a, BOB, &format!("{path}/cancel"), Some("late"), Some(body))
            .await
            .0,
        409
    );
}

#[tokio::test]
async fn versioned_requests_are_strict_scoped_and_replay_safe() {
    let (_dir, a, mut db) = fixture();
    let card = &list(&a, BOB, "").await[0];
    let detail = format!("{REVIEWS}/{}", card["id"]);
    let cancel = format!("{detail}/cancel");
    let retry = format!("{detail}/retry");
    for query in ["?after=-1", "?limit=0", "?limit=101", "?subject_id=alice"] {
        assert_eq!(
            call(&a, BOB, &format!("{REVIEWS}{query}"), None, None)
                .await
                .0,
            422
        );
    }
    let cancel_body = json!({"expected_version":card["version"],"reason":"user_request"});
    for (key, body) in [
        (None, cancel_body.clone()),
        (Some("bad key"), cancel_body.clone()),
        (
            Some("spoof"),
            json!({"expected_version":1,"reason":"user_request","subject_id":"private-note"}),
        ),
        (
            Some("free-text"),
            json!({"expected_version":1,"reason":"private-note"}),
        ),
    ] {
        assert_eq!(call(&a, BOB, &cancel, key, Some(body)).await.0, 422);
    }
    let stale = json!({"expected_version":900,"reason":"user_request"});
    assert_eq!(
        call(&a, BOB, &cancel, Some("stale"), Some(stale)).await.0,
        409
    );
    for _ in 0..2 {
        let (status, body) = call(&a, BOB, &cancel, Some("x"), Some(cancel_body.clone())).await;
        assert_eq!(status, 200);
        assert_eq!(body, json!({"id":card["id"]}));
    }
    let old = call(&a, BOB, &detail, None, None).await.1;
    assert_eq!(old["status"], "cancelled");
    let altered = json!({"expected_version":card["version"],"reason":"not_needed"});
    assert_eq!(
        call(&a, BOB, &cancel, Some("x"), Some(altered)).await.0,
        409
    );
    db.set_review_grant("P1", "bob", "review.cancel", "project", false, Utc::now())
        .unwrap();
    assert_eq!(
        call(&a, BOB, &cancel, Some("x"), Some(cancel_body)).await.0,
        403
    );
    let retry_body =
        json!({"expected_version":old["version"],"expected_generation":old["generation"]});
    let (status, next) = call(&a, BOB, &retry, Some("x"), Some(retry_body.clone())).await;
    assert_eq!(status, 200);
    assert_ne!(next["id"], old["id"]);
    assert_eq!(
        call(&a, BOB, &retry, Some("x"), Some(retry_body.clone()))
            .await
            .1,
        next
    );
    assert_eq!(
        call(&a, BOB, &retry, Some("y"), Some(retry_body)).await.0,
        409
    );
    let entries = list(&a, BOB, "").await;
    assert_eq!(entries.len(), 2);
    assert_eq!(entries[1]["generation"], 1);
}

#[tokio::test]
async fn duplicate_headers_fields_and_oversized_body_cannot_cancel() {
    let (_dir, a, _db) = fixture();
    let card = &list(&a, BOB, "").await[0];
    let target = format!("{REVIEWS}/{}/cancel", card["id"]);
    for (input, duplicate_header, expected) in [
        (
            r#"{"expected_version":1,"reason":"user_request"}"#.to_owned(),
            true,
            422,
        ),
        (
            r#"{"expected_version":1,"reason":"private-note","reason":"user_request"}"#.to_owned(),
            false,
            422,
        ),
        ("x".repeat(32 * 1024 + 1), false, 413),
    ] {
        let mut req = Request::post(&target)
            .header("authorization", format!("Bearer {BOB}"))
            .header("content-type", "application/json")
            .header("idempotency-key", "one");
        if duplicate_header {
            req = req.header("idempotency-key", "two");
        }
        let res = a
            .clone()
            .oneshot(req.body(Body::from(input)).unwrap())
            .await
            .unwrap();
        assert_eq!(res.status(), expected);
        let bytes = to_bytes(res.into_body(), 65536).await.unwrap();
        assert!(
            !std::str::from_utf8(&bytes)
                .unwrap()
                .contains("private-note")
        );
    }
    assert_eq!(list(&a, BOB, "").await[0]["version"], card["version"]);
}

#[tokio::test]
async fn failed_audit_rolls_back_markers_retries_and_receipts() {
    let (dir, a, _db) = fixture();
    let c = rusqlite::Connection::open(dir.path().join("reviews.db")).unwrap();
    let card = &list(&a, BOB, "").await[0];
    let detail = format!("{REVIEWS}/{}", card["id"]);
    let counts = || {
        c.query_row(
        "SELECT (SELECT count(*) FROM request_receipts), (SELECT count(*) FROM review_cancel_markers),
         (SELECT count(*) FROM semantic_reviews WHERE subject_id='bob')",[],
         |r| Ok((r.get::<_,i64>(0)?,r.get::<_,i64>(1)?,r.get::<_,i64>(2)?))).unwrap()
    };
    for (op, body, before, after) in [
        (
            "cancel",
            json!({"expected_version":1,"reason":"not_needed"}),
            (0, 0, 1),
            (1, 1, 1),
        ),
        (
            "retry",
            json!({"expected_version":2,"expected_generation":0}),
            (1, 1, 1),
            (2, 1, 2),
        ),
    ] {
        let uri = format!("{detail}/{op}");
        c.execute_batch(
            "CREATE TRIGGER fail_review_audit BEFORE INSERT ON workflow_audit
             WHEN NEW.actor='bob' BEGIN SELECT RAISE(ABORT,'synthetic fault'); END",
        )
        .unwrap();
        assert_eq!(
            call(&a, BOB, &uri, Some("write"), Some(body.clone()))
                .await
                .0,
            500
        );
        assert_eq!(counts(), before);
        c.execute_batch("DROP TRIGGER fail_review_audit").unwrap();
        assert_eq!(call(&a, BOB, &uri, Some("write"), Some(body)).await.0, 200);
        assert_eq!(counts(), after);
    }
}

#[tokio::test]
async fn retry_race_two_connections_one_generation_with_same_or_different_keys() {
    for same_key in [true, false] {
        let (dir, a, mut db) = fixture();
        let id = list(&a, BOB, "").await[0]["id"].as_i64().unwrap();
        let actor = Scope::new("bob", [], ["P1"]);
        db.cancel_review(&actor, "P1", id, 1, "user_request", "c", Utc::now())
            .unwrap();
        let other = DataStore::open(dir.path().join("reviews.db")).unwrap();
        let barrier = std::sync::Barrier::new(2);
        let worker = |mut store: DataStore, key: &str| {
            barrier.wait();
            store.retry_review(&actor, "P1", id, 2, 0, key, Utc::now())
        };
        let outcomes = std::thread::scope(|threads| {
            let first = threads.spawn(|| worker(db, "k"));
            let second = threads.spawn(|| worker(other, if same_key { "k" } else { "k2" }));
            [first.join().unwrap(), second.join().unwrap()]
        });
        let mut ok = Vec::new();
        for outcome in outcomes {
            match outcome {
                Ok(id) => ok.push(id),
                Err(StoreError::Conflict) if !same_key => {}
                x => panic!("unexpected retry result {x:?}"),
            }
        }
        let cards = list(&a, BOB, "").await;
        assert_eq!(cards.len(), 2);
        assert_eq!(cards[1]["generation"], 1);
        assert_eq!(
            ok,
            vec![cards[1]["id"].as_i64().unwrap(); if same_key { 2 } else { 1 }]
        );
    }
}
