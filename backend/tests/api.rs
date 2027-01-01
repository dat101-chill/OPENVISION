use axum::{
    body::{Body, to_bytes},
    http::{Request, StatusCode},
};
use serde_json::{Value, json};
use tower::ServiceExt;
use vision_backend::{AppState, DataStore, Kind, Scope, router};
const KEY: &str = "test-owner-key-000000000000000000";
const VIEW: &str = "test-viewer-key-00000000000000000";
fn app() -> axum::Router {
    let mut s = DataStore::memory().unwrap();
    s.register_source("ci", "CI").unwrap();
    s.register_source("tasks", "Tasks").unwrap();
    s.map_project("ci", "ext-ci", "P1", Kind::Build).unwrap();
    s.map_project("tasks", "ext-tasks", "P1", Kind::Goal)
        .unwrap();
    router(
        AppState::new(
            s,
            vec![
                (KEY.into(), Scope::new("owner", ["ci", "tasks"], ["P1"])),
                (VIEW.into(), Scope::new("viewer", [], ["P1"])),
            ],
        )
        .unwrap(),
    )
}
async fn call(
    app: &axum::Router,
    method: &str,
    uri: &str,
    key: Option<&str>,
    body: Option<Value>,
) -> (StatusCode, Value) {
    let mut req = Request::builder().method(method).uri(uri);
    if let Some(key) = key {
        req = req.header("Authorization", format!("Bearer {key}"))
    }
    let body = match body {
        Some(b) => {
            req = req.header("content-type", "application/json");
            Body::from(b.to_string())
        }
        None => Body::empty(),
    };
    let res = app.clone().oneshot(req.body(body).unwrap()).await.unwrap();
    let status = res.status();
    let bytes = to_bytes(res.into_body(), 65536).await.unwrap();
    let value = serde_json::from_slice(&bytes).unwrap_or(Value::Null);
    (status, value)
}
fn event(id: &str) -> Value {
    json!({"source_id":"ci","event_id":id,"project_ref":"ext-ci","entity_id":"A","revision":1,"occurred_at":"2026-12-28T09:00:00+07:00","payload":{"kind":"build","status":"failed"}})
}
#[tokio::test]
async fn health_public() {
    assert_eq!(
        call(&app(), "GET", "/health", None, None).await.0,
        StatusCode::OK
    )
}
#[tokio::test]
async fn unauthorized_before_data() {
    let a = app();
    assert_eq!(
        call(&a, "POST", "/v1/events", None, Some(event("e1")))
            .await
            .0,
        StatusCode::UNAUTHORIZED
    );
    assert_eq!(
        call(&a, "GET", "/v1/capabilities", Some("incorrect"), None)
            .await
            .0,
        StatusCode::UNAUTHORIZED
    );
}
#[tokio::test]
async fn duplicate_and_conflict() {
    let a = app();
    let x = event("e1");
    assert_eq!(
        call(&a, "POST", "/v1/events", Some(KEY), Some(x.clone()))
            .await
            .0,
        StatusCode::CREATED
    );
    assert_eq!(
        call(&a, "POST", "/v1/events", Some(KEY), Some(x.clone()))
            .await
            .0,
        StatusCode::OK
    );
    let mut bad = x;
    bad["payload"]["status"] = json!("passed");
    assert_eq!(
        call(&a, "POST", "/v1/events", Some(KEY), Some(bad)).await.0,
        StatusCode::CONFLICT
    );
}
#[tokio::test]
async fn viewer_cannot_ingest() {
    let a = app();
    assert_eq!(
        call(&a, "POST", "/v1/events", Some(VIEW), Some(event("e1")))
            .await
            .0,
        StatusCode::FORBIDDEN
    );
}
#[tokio::test]
async fn wrong_project_is_forbidden() {
    let a = app();
    assert_eq!(
        call(&a, "GET", "/v1/projects/P2/state", Some(KEY), None)
            .await
            .0,
        StatusCode::FORBIDDEN
    );
}
#[tokio::test]
async fn context_grounding() {
    let a = app();
    assert_eq!(
        call(&a, "POST", "/v1/events", Some(KEY), Some(event("e1")))
            .await
            .0,
        StatusCode::CREATED
    );
    let mut unrelated = event("e2");
    unrelated["entity_id"] = json!("OTHER");
    assert_eq!(
        call(&a, "POST", "/v1/events", Some(KEY), Some(unrelated))
            .await
            .0,
        StatusCode::CREATED
    );
    let goal = json!({"source_id":"tasks","event_id":"g1","project_ref":"ext-tasks","entity_id":"demo","revision":1,"occurred_at":"2026-12-28T09:00:00+07:00","payload":{"kind":"goal","deadline":"2026-12-28T14:30:00+07:00","note":"A la ban nop","candidates":["A","B"],"required_artifact":null}});
    assert_eq!(
        call(&a, "POST", "/v1/events", Some(KEY), Some(goal))
            .await
            .0,
        StatusCode::CREATED
    );
    let (status, v) = call(
        &a,
        "GET",
        "/v1/projects/P1/goals/demo/context",
        Some(VIEW),
        None,
    )
    .await;
    assert_eq!(status, StatusCode::OK);
    assert_eq!(v["candidate_builds"].as_array().unwrap().len(), 1);
    assert_eq!(v["candidate_builds"][0]["entity_id"], "A");
    assert_eq!(v["missing_candidates"], json!(["B"]));
    assert_eq!(v["goal"]["event_id"], "g1");
}
#[tokio::test]
async fn observation_spoof_rejected() {
    let mut e = event("e1");
    e["observed_at"] = json!("2020-01-01T00:00:00Z");
    assert_eq!(
        call(&app(), "POST", "/v1/events", Some(KEY), Some(e))
            .await
            .0,
        StatusCode::UNPROCESSABLE_ENTITY
    );
}
#[tokio::test]
async fn capability_scope() {
    let a = app();
    let (_, v) = call(&a, "GET", "/v1/capabilities", Some(VIEW), None).await;
    assert!(
        v.as_array()
            .unwrap()
            .iter()
            .all(|x| x["name"] != "event.ingest")
    );
}
