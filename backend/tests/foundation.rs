use chrono::{DateTime, Utc};
use vision_backend::{BuildStatus, DataStore, EventInput, Kind, Payload, Scope, StoreError};
fn t(s: &str) -> DateTime<Utc> {
    DateTime::parse_from_rfc3339(s).unwrap().with_timezone(&Utc)
}
fn at(h: &str) -> DateTime<Utc> {
    t(&format!("2026-12-28T{h}:00+07:00"))
}
fn owner() -> Scope {
    Scope::new("owner", ["ci", "tasks"], ["P1"])
}
fn setup() -> DataStore {
    let mut s = DataStore::memory().unwrap();
    s.register_source("ci", "CI").unwrap();
    s.register_source("tasks", "Tasks").unwrap();
    s.map_project("ci", "build-p1", "P1", Kind::Build).unwrap();
    s.map_project("tasks", "task-p1", "P1", Kind::Goal).unwrap();
    s
}
fn build(id: &str, rev: u64, status: BuildStatus, occ: &str) -> EventInput {
    EventInput {
        source_id: "ci".into(),
        event_id: id.into(),
        project_ref: "build-p1".into(),
        entity_id: "A".into(),
        revision: rev,
        occurred_at: at(occ),
        payload: Payload::Build { status },
    }
}
#[test]
fn append_and_replay() {
    let mut s = setup();
    let e = build("e1", 1, BuildStatus::Failed, "09:00");
    assert!(s.ingest(&owner(), &e, at("09:01")).unwrap().inserted);
    assert!(!s.ingest(&owner(), &e, at("09:02")).unwrap().inserted);
    assert_eq!(s.counts().unwrap(), (1, 1));
}
#[test]
fn changed_event_id_conflict() {
    let mut s = setup();
    s.ingest(
        &owner(),
        &build("e1", 1, BuildStatus::Failed, "09:00"),
        at("09:01"),
    )
    .unwrap();
    assert!(matches!(
        s.ingest(
            &owner(),
            &build("e1", 1, BuildStatus::Passed, "09:00"),
            at("09:02")
        ),
        Err(StoreError::Conflict)
    ));
    assert_eq!(s.counts().unwrap(), (1, 1));
}
#[test]
fn same_revision_different_event_conflict() {
    let mut s = setup();
    s.ingest(
        &owner(),
        &build("e1", 1, BuildStatus::Failed, "09:00"),
        at("09:01"),
    )
    .unwrap();
    assert!(matches!(
        s.ingest(
            &owner(),
            &build("e2", 1, BuildStatus::Failed, "09:00"),
            at("09:03")
        ),
        Err(StoreError::Conflict)
    ));
}
#[test]
fn late_low_revision_does_not_overwrite() {
    let mut s = setup();
    s.ingest(
        &owner(),
        &build("new", 2, BuildStatus::Passed, "09:02"),
        at("09:04"),
    )
    .unwrap();
    s.ingest(
        &owner(),
        &build("old", 1, BuildStatus::Failed, "09:00"),
        at("09:05"),
    )
    .unwrap();
    let x = s.state(&owner(), "P1", at("09:06")).unwrap();
    assert_eq!(x.len(), 1);
    assert_eq!(x[0].revision, 2);
    assert_eq!(
        x[0].payload,
        Payload::Build {
            status: BuildStatus::Passed
        }
    );
}
#[test]
fn as_of_uses_observed_time() {
    let mut s = setup();
    s.ingest(
        &owner(),
        &build("e1", 1, BuildStatus::Failed, "09:00"),
        at("09:01"),
    )
    .unwrap();
    s.ingest(
        &owner(),
        &build("e2", 2, BuildStatus::Passed, "09:02"),
        at("09:06"),
    )
    .unwrap();
    let x = s.state(&owner(), "P1", at("09:05")).unwrap();
    assert_eq!(x[0].revision, 1);
    assert_eq!(s.state(&owner(), "P1", at("09:07")).unwrap()[0].revision, 2);
}
#[test]
fn wrong_project_mapping_rejected() {
    let mut s = setup();
    let mut e = build("e1", 1, BuildStatus::Failed, "09:00");
    e.project_ref = "P1".into();
    assert!(matches!(
        s.ingest(&owner(), &e, at("09:01")),
        Err(StoreError::Forbidden)
    ));
    assert_eq!(s.counts().unwrap(), (0, 0));
}
#[test]
fn scope_checked() {
    let mut s = setup();
    let guest = Scope::new("guest", ["ci"], ["P2"]);
    assert!(matches!(
        s.ingest(
            &guest,
            &build("e1", 1, BuildStatus::Failed, "09:00"),
            at("09:01")
        ),
        Err(StoreError::Forbidden)
    ));
    assert!(matches!(
        s.state(&guest, "P1", at("09:01")),
        Err(StoreError::Forbidden)
    ));
}
#[test]
fn scope_checked_on_source() {
    let mut s = setup();
    let viewer = Scope::new("viewer", [], ["P1"]);
    assert!(matches!(
        s.ingest(
            &viewer,
            &build("e1", 1, BuildStatus::Failed, "09:00"),
            at("09:01")
        ),
        Err(StoreError::Forbidden)
    ));
}
#[test]
fn authority_single_writer() {
    let mut s = setup();
    s.register_source("other", "Other").unwrap();
    assert!(matches!(
        s.map_project("other", "p", "P1", Kind::Build),
        Err(StoreError::Conflict)
    ));
}
#[test]
fn future_event_rejected() {
    let mut s = setup();
    assert!(matches!(
        s.ingest(
            &owner(),
            &build("e1", 1, BuildStatus::Failed, "09:10"),
            at("09:01")
        ),
        Err(StoreError::Invalid(_))
    ));
}
#[test]
fn version_zero_rejected() {
    let mut s = setup();
    assert!(matches!(
        s.ingest(
            &owner(),
            &build("e1", 0, BuildStatus::Failed, "09:00"),
            at("09:01")
        ),
        Err(StoreError::Invalid(_))
    ));
}
#[test]
fn goal_missing_candidate_rejected() {
    let mut s = setup();
    let e = EventInput {
        source_id: "tasks".into(),
        event_id: "g1".into(),
        project_ref: "task-p1".into(),
        entity_id: "demo".into(),
        revision: 1,
        occurred_at: at("09:00"),
        payload: Payload::Goal {
            deadline: at("09:30"),
            note: "A".into(),
            candidates: vec!["A".into()],
            required_artifact: Some("B".into()),
        },
    };
    assert!(matches!(
        s.ingest(&owner(), &e, at("09:01")),
        Err(StoreError::Invalid(_))
    ));
}
#[test]
fn persistence_restart() {
    let d = tempfile::tempdir().unwrap();
    let path = d.path().join("vision.db");
    {
        let mut s = DataStore::open(&path).unwrap();
        s.register_source("ci", "CI").unwrap();
        s.map_project("ci", "build-p1", "P1", Kind::Build).unwrap();
        s.ingest(
            &owner(),
            &build("e1", 1, BuildStatus::Failed, "09:00"),
            at("09:01"),
        )
        .unwrap();
    }
    {
        let s = DataStore::open(&path).unwrap();
        assert_eq!(s.counts().unwrap(), (1, 1));
        assert_eq!(
            s.state(&owner(), "P1", at("09:02")).unwrap()[0].event_id,
            "e1"
        );
    }
}
