use crate::*;
use axum::{
    Extension, Json, Router,
    extract::{
        DefaultBodyLimit, Path, Query, Request, State,
        rejection::{JsonRejection, QueryRejection},
    },
    http::{
        HeaderMap, StatusCode,
        header::{AUTHORIZATION, CACHE_CONTROL},
    },
    middleware::{self, Next},
    response::{IntoResponse, Response},
    routing::{get, post},
};
use chrono::{DateTime, Utc};
use serde::Deserialize;
use serde_json::{Value, json};
use sha2::{Digest, Sha256};
use std::sync::{Arc, Mutex};
use subtle::ConstantTimeEq;

#[derive(Clone)]
pub struct AppState {
    db: Arc<Mutex<DataStore>>,
    keys: Arc<Vec<([u8; 32], Scope)>>,
}
impl AppState {
    pub fn new(db: DataStore, keys: Vec<(String, Scope)>) -> Result<Self, StoreError> {
        if keys.is_empty()
            || keys.iter().any(|(key, _)| {
                key.len() < 24 || key.len() > 256 || key.contains(char::is_whitespace)
            })
        {
            return Err(StoreError::Invalid(
                "bearer keys must be 24-256 non-whitespace characters".into(),
            ));
        }
        let hashed: Vec<([u8; 32], Scope)> = keys
            .into_iter()
            .map(|(key, scope)| (Sha256::digest(key.as_bytes()).into(), scope))
            .collect();
        for (i, (k, _)) in hashed.iter().enumerate() {
            if hashed[..i].iter().any(|(x, _)| x == k) {
                return Err(StoreError::Invalid("duplicate bearer principal".into()));
            }
        }
        Ok(Self {
            db: Arc::new(Mutex::new(db)),
            keys: Arc::new(hashed),
        })
    }
    fn auth(&self, token: &str) -> Option<Scope> {
        if token.len() < 24 || token.len() > 256 {
            return None;
        }
        let h: [u8; 32] = Sha256::digest(token.as_bytes()).into();
        self.keys
            .iter()
            .find(|(k, _)| bool::from(k.ct_eq(&h)))
            .map(|(_, s)| s.clone())
    }
    async fn run<T, F>(&self, f: F) -> Result<T, ApiError>
    where
        T: Send + 'static,
        F: FnOnce(&mut DataStore) -> Result<T, StoreError> + Send + 'static,
    {
        let db = self.db.clone();
        tokio::task::spawn_blocking(move || {
            let mut guard = db.lock().map_err(|_| ApiError::Internal)?;
            f(&mut guard).map_err(ApiError::Store)
        })
        .await
        .map_err(|_| ApiError::Internal)?
    }
}
enum ApiError {
    Unauthorized,
    Store(StoreError),
    ReviewInput(StatusCode),
    Internal,
}
impl IntoResponse for ApiError {
    fn into_response(self) -> Response {
        let (status, code, msg) = match self {
            Self::ReviewInput(status) => (status, "invalid", "invalid review request".into()),
            Self::Unauthorized => (
                StatusCode::UNAUTHORIZED,
                "unauthorized",
                "bearer authentication required".into(),
            ),
            Self::Store(StoreError::Forbidden) => (
                StatusCode::FORBIDDEN,
                "forbidden",
                "scope not permitted".into(),
            ),
            Self::Store(StoreError::Conflict) => (
                StatusCode::CONFLICT,
                "conflict",
                "event or authoritative revision conflicts".into(),
            ),
            Self::Store(StoreError::Invalid(s)) => (StatusCode::UNPROCESSABLE_ENTITY, "invalid", s),
            Self::Store(StoreError::NotFound) => (
                StatusCode::NOT_FOUND,
                "not_found",
                "resource not found".into(),
            ),
            _ => (
                StatusCode::INTERNAL_SERVER_ERROR,
                "internal",
                "internal storage or worker error".into(),
            ),
        };
        (status, Json(json!({"error":{"code":code,"message":msg}}))).into_response()
    }
}
async fn authorize(State(state): State<AppState>, mut req: Request, next: Next) -> Response {
    let scope = req
        .headers()
        .get(AUTHORIZATION)
        .and_then(|h| h.to_str().ok())
        .and_then(|s| s.strip_prefix("Bearer "))
        .and_then(|token| state.auth(token));
    match scope {
        Some(s) => {
            req.extensions_mut().insert(s);
            next.run(req).await
        }
        None => ApiError::Unauthorized.into_response(),
    }
}
async fn health() -> Json<Value> {
    Json(json!({"status":"ok","model_required":false}))
}
async fn capabilities(Extension(scope): Extension<Scope>) -> Json<Value> {
    let mut v = vec![];
    if scope.has_read() {
        v.push(json!({"name":"state.read","version":1,"risk":"read_only","confirmation":false,"route":"GET /v1/projects/{project}/state"}));
        v.push(json!({"name":"goal.context","version":1,"risk":"read_only","confirmation":false,"route":"GET /v1/projects/{project}/goals/{goal}/context"}));
    }
    if scope.has_read() {
        v.push(json!({"name":"outbox.read","version":1,"risk":"read_only","confirmation":false,"route":"GET /v1/projects/{project}/outbox"}));
        v.push(json!({"name":"inbox.read","version":1,"risk":"read_only","confirmation":false,"route":"GET /v1/projects/{project}/inbox"}));
    }
    if scope.has_ingest() && scope.has_read() {
        v.push(json!({"name":"event.ingest","version":1,"risk":"scoped_ingestion","confirmation":false,"route":"POST /v1/events","model_callable":false}));
    }
    Json(json!(v))
}
// Keep the legacy response shape. Only clear data on HTTP response copies.
// Configuration persists after AI is switched off and the ledger remains intact.
fn redact_goal(fact: &mut Fact) {
    if let Payload::Goal { note, .. } = &mut fact.payload {
        note.clear();
    }
}

// Incident evidence includes several historical JSON shapes (e.g. recovery).
fn redact_evidence(value: &mut Value) {
    match value {
        Value::Object(fields) => {
            for (name, field) in fields {
                if name == "note" {
                    *field = Value::String(String::new());
                } else {
                    redact_evidence(field);
                }
            }
        }
        Value::Array(items) => items.iter_mut().for_each(redact_evidence),
        _ => {}
    }
}

async fn ingest(
    State(state): State<AppState>,
    Extension(scope): Extension<Scope>,
    Json(e): Json<EventInput>,
) -> Result<impl IntoResponse, ApiError> {
    let observed = Utc::now();
    let r = state
        .run(move |db| {
            let mut result = db.ingest(&scope, &e, observed)?;
            if db.has_review_config(&result.fact.project_id)? {
                redact_goal(&mut result.fact);
            }
            Ok(result)
        })
        .await?;
    Ok((
        if r.inserted {
            StatusCode::CREATED
        } else {
            StatusCode::OK
        },
        Json(r),
    ))
}
#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct Cutoff {
    as_of: Option<DateTime<Utc>>,
}
impl Cutoff {
    fn resolve(self) -> Result<DateTime<Utc>, ApiError> {
        let now = Utc::now();
        let t = self.as_of.unwrap_or(now);
        if t > now {
            return Err(ApiError::Store(StoreError::Invalid(
                "as_of must not be in future".into(),
            )));
        }
        Ok(t)
    }
}
async fn project_state(
    State(state): State<AppState>,
    Extension(scope): Extension<Scope>,
    Path(project): Path<String>,
    Query(cutoff): Query<Cutoff>,
) -> Result<Json<Value>, ApiError> {
    let t = cutoff.resolve()?;
    let rows = state
        .run(move |db| {
            let mut facts = db.state(&scope, &project, t)?;
            if db.has_review_config(&project)? {
                facts.iter_mut().for_each(redact_goal);
            }
            Ok(facts)
        })
        .await?;
    Ok(Json(json!({"as_of":t,"facts":rows})))
}
async fn context(
    State(state): State<AppState>,
    Extension(scope): Extension<Scope>,
    Path((project, goal)): Path<(String, String)>,
    Query(cutoff): Query<Cutoff>,
) -> Result<Json<GoalContext>, ApiError> {
    let t = cutoff.resolve()?;
    Ok(Json(
        state
            .run(move |db| {
                let mut ctx = db.context(&scope, &project, &goal, t)?;
                if db.has_review_config(&project)? {
                    redact_goal(&mut ctx.goal);
                    ctx.candidate_builds.iter_mut().for_each(redact_goal);
                }
                Ok(ctx)
            })
            .await?,
    ))
}
#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct OutboxPage {
    after: Option<i64>,
    limit: Option<i64>,
}
async fn outbox(
    State(state): State<AppState>,
    Extension(scope): Extension<Scope>,
    Path(project): Path<String>,
    Query(page): Query<OutboxPage>,
) -> Result<Json<Value>, ApiError> {
    let rows = state
        .run(move |db| {
            db.worker_outbox_page(
                &scope,
                &project,
                page.after.unwrap_or(0),
                page.limit.unwrap_or(50),
            )
        })
        .await?;
    Ok(Json(json!({"entries":rows})))
}
async fn incident_card(
    State(state): State<AppState>,
    Extension(scope): Extension<Scope>,
    Path((project, id)): Path<(String, i64)>,
) -> Result<Json<Value>, ApiError> {
    let row = state
        .run(move |db| {
            let mut card = db.worker_card(&scope, &project, id)?;
            if db.has_review_config(&project)? {
                redact_evidence(&mut card.evidence);
            }
            Ok(card)
        })
        .await?;
    Ok(Json(json!(row)))
}
async fn inbox(
    State(state): State<AppState>,
    Extension(scope): Extension<Scope>,
    Path(project): Path<String>,
    Query(page): Query<OutboxPage>,
) -> Result<Json<Value>, ApiError> {
    let entries = state
        .run(move |db| {
            db.local_inbox_page(
                &scope,
                &project,
                page.after.unwrap_or(0),
                page.limit.unwrap_or(50),
            )
        })
        .await?;
    Ok(Json(json!({"entries":entries})))
}
#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct OpenInbox {
    expected_outbox_id: i64,
}
async fn inbox_open(
    State(state): State<AppState>,
    Extension(scope): Extension<Scope>,
    Path((project, incident)): Path<(String, i64)>,
    Json(body): Json<OpenInbox>,
) -> Result<Json<Value>, ApiError> {
    state
        .run(move |db| {
            db.acknowledge_local_inbox(
                &scope,
                &project,
                incident,
                body.expected_outbox_id,
                Utc::now(),
            )
        })
        .await?;
    Ok(Json(json!({"opened":true})))
}
async fn reviews(
    State(state): State<AppState>,
    Extension(scope): Extension<Scope>,
    Path(project): Path<String>,
    page: Result<Query<OutboxPage>, QueryRejection>,
) -> Result<impl IntoResponse, ApiError> {
    let Query(page) = page.map_err(|_| ApiError::ReviewInput(StatusCode::UNPROCESSABLE_ENTITY))?;
    let entries = state
        .run(move |db| {
            db.review_page(
                &scope,
                &project,
                page.after.unwrap_or(0),
                page.limit.unwrap_or(50),
            )
        })
        .await?;
    Ok((
        [(CACHE_CONTROL, "no-store")],
        Json(json!({"entries":entries})),
    ))
}

async fn review(
    State(state): State<AppState>,
    Extension(scope): Extension<Scope>,
    Path((project, id)): Path<(String, i64)>,
) -> Result<impl IntoResponse, ApiError> {
    let card = state
        .run(move |db| db.review_card(&scope, &project, id))
        .await?;
    Ok(([(CACHE_CONTROL, "no-store")], Json(card)))
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct CancelReview {
    expected_version: i64,
    reason: String,
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct RetryReview {
    expected_version: i64,
    expected_generation: i64,
}

// Reject ambiguous keys and return generic parse errors. Axum's default JSON
// rejection can quote unknown fields or values from the untrusted request.
fn review_input<T>(
    headers: &HeaderMap,
    body: Result<Json<T>, JsonRejection>,
) -> Result<(String, T), ApiError> {
    let Json(body) = body.map_err(|e| {
        ApiError::ReviewInput(match e.status() {
            StatusCode::PAYLOAD_TOO_LARGE | StatusCode::UNSUPPORTED_MEDIA_TYPE => e.status(),
            _ => StatusCode::UNPROCESSABLE_ENTITY,
        })
    })?;
    let mut keys = headers.get_all("idempotency-key").iter();
    let key = keys
        .next()
        .and_then(|h| h.to_str().ok())
        .filter(|s| keys.next().is_none() && valid_id(s).is_ok())
        .ok_or(ApiError::ReviewInput(StatusCode::UNPROCESSABLE_ENTITY))?;
    Ok((key.into(), body))
}

async fn cancel_review(
    State(state): State<AppState>,
    Extension(scope): Extension<Scope>,
    Path((project, id)): Path<(String, i64)>,
    headers: HeaderMap,
    body: Result<Json<CancelReview>, JsonRejection>,
) -> Result<Json<Value>, ApiError> {
    let (key, body) = review_input(&headers, body)?;
    let id = state
        .run(move |db| {
            db.cancel_review(
                &scope,
                &project,
                id,
                body.expected_version,
                &body.reason,
                &key,
                None,
            )
        })
        .await?;
    Ok(Json(json!({"id":id})))
}

async fn retry_review(
    State(state): State<AppState>,
    Extension(scope): Extension<Scope>,
    Path((project, id)): Path<(String, i64)>,
    headers: HeaderMap,
    body: Result<Json<RetryReview>, JsonRejection>,
) -> Result<Json<Value>, ApiError> {
    let (key, body) = review_input(&headers, body)?;
    let id = state
        .run(move |db| {
            db.retry_review(
                &scope,
                &project,
                id,
                body.expected_version,
                body.expected_generation,
                &key,
                None,
            )
        })
        .await?;
    Ok(Json(json!({"id":id})))
}

pub fn router(state: AppState) -> Router {
    let protected = Router::new()
        .route("/v1/capabilities", get(capabilities))
        .route("/v1/events", post(ingest))
        .route("/v1/projects/{project}/state", get(project_state))
        .route("/v1/projects/{project}/outbox", get(outbox))
        .route("/v1/projects/{project}/inbox", get(inbox))
        .route("/v1/projects/{project}/reviews", get(reviews))
        .route("/v1/projects/{project}/reviews/{id}", get(review))
        .route(
            "/v1/projects/{project}/reviews/{id}/cancel",
            post(cancel_review),
        )
        .route(
            "/v1/projects/{project}/reviews/{id}/retry",
            post(retry_review),
        )
        .route(
            "/v1/projects/{project}/inbox/{incident}/open",
            post(inbox_open),
        )
        .route(
            "/v1/projects/{project}/outbox/{id}/card",
            get(incident_card),
        )
        .route("/v1/projects/{project}/goals/{goal}/context", get(context))
        .route_layer(middleware::from_fn_with_state(state.clone(), authorize));
    Router::new()
        .route("/health", get(health))
        .merge(protected)
        .layer(DefaultBodyLimit::max(32 * 1024))
        .with_state(state)
}
