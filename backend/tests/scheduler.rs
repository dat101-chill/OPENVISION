use chrono::{DateTime, Utc};
use vision_backend::worker::*;
use vision_backend::*;
fn t(n: i64) -> DateTime<Utc> {
    DateTime::from_timestamp(1798500000 + n, 0).unwrap()
}
fn scope() -> Scope {
    Scope::new("lab", ["task", "ci"], ["P1"])
}
fn setup(s: &mut DataStore) {
    s.register_source("task", "Tasks").unwrap();
    s.register_source("ci", "CI").unwrap();
    s.map_project("task", "lab", "P1", Kind::Goal).unwrap();
    s.map_project("ci", "lab", "P1", Kind::Build).unwrap();
}
fn goal(s: &mut DataStore, rev: u64, deadline: i64, time: i64, required: Option<&str>) {
    s.ingest(
        &scope(),
        &EventInput {
            source_id: "task".into(),
            event_id: format!("g{rev}"),
            project_ref: "lab".into(),
            entity_id: "G".into(),
            revision: rev,
            occurred_at: t(time),
            payload: Payload::Goal {
                deadline: t(deadline),
                note: "Final demo".into(),
                candidates: vec!["A".into(), "B".into()],
                required_artifact: required.map(str::to_owned),
            },
        },
        t(time),
    )
    .unwrap();
}
fn build(s: &mut DataStore, rev: u64, status: BuildStatus, time: i64) {
    s.ingest(
        &scope(),
        &EventInput {
            source_id: "ci".into(),
            event_id: format!("a{rev}"),
            project_ref: "lab".into(),
            entity_id: "A".into(),
            revision: rev,
            occurred_at: t(time),
            payload: Payload::Build { status },
        },
        t(time),
    )
    .unwrap();
}
fn drain(s: &mut DataStore, n: i64) {
    while let Some(j) = s.claim_worker_job(&scope(), "P1", t(n), 10).unwrap() {
        s.finish_worker_job(&scope(), &j, t(n), &[]).unwrap();
    }
}
fn tick(s: &mut DataStore, n: i64) -> usize {
    s.run_due_deadlines(&scope(), "P1", t(n), 16).unwrap()
}
fn out(s: &DataStore) -> Vec<OutboxEntry> {
    s.worker_outbox(&scope(), "P1").unwrap()
}
#[test]
fn deadline_fires_without_new_event_and_only_once_after_restart() {
    let d = tempfile::tempdir().unwrap();
    let p = d.path().join("s.db");
    let mut a = DataStore::open(&p).unwrap();
    setup(&mut a);
    goal(&mut a, 1, 2400, 0, Some("A"));
    build(&mut a, 1, BuildStatus::Failed, 1);
    drain(&mut a, 2);
    assert!(out(&a).is_empty());
    assert_eq!(tick(&mut a, 1199), 0);
    drop(a);
    let mut b = DataStore::open(&p).unwrap();
    assert_eq!(tick(&mut b, 1200), 1);
    assert_eq!(out(&b).len(), 1);
    assert_eq!(tick(&mut b, 1201), 0);
    assert_eq!(out(&b)[0].kind, "alert");
}
#[test]
fn obsolete_timer_and_recovery_are_not_alerts() {
    let mut s = DataStore::memory().unwrap();
    setup(&mut s);
    goal(&mut s, 1, 2400, 0, Some("A"));
    build(&mut s, 1, BuildStatus::Failed, 1);
    drain(&mut s, 2);
    goal(&mut s, 2, 3600, 20, Some("A"));
    drain(&mut s, 21);
    assert_eq!(tick(&mut s, 1200), 1);
    assert!(out(&s).is_empty());
    build(&mut s, 2, BuildStatus::Passed, 1400);
    drain(&mut s, 1401);
    assert_eq!(tick(&mut s, 2400), 1);
    assert!(out(&s).is_empty());
}
#[test]
fn deadline_extension_closes_then_realerts_when_due() {
    let mut s = DataStore::memory().unwrap();
    setup(&mut s);
    goal(&mut s, 1, 600, 0, Some("A"));
    build(&mut s, 1, BuildStatus::Failed, 1);
    drain(&mut s, 2);
    assert_eq!(out(&s).len(), 1);
    goal(&mut s, 2, 3600, 20, Some("A"));
    drain(&mut s, 21);
    assert_eq!(
        out(&s).iter().map(|x| x.kind.as_str()).collect::<Vec<_>>(),
        vec!["alert", "closed_scope"]
    );
    tick(&mut s, 2400);
    assert_eq!(
        out(&s).iter().map(|x| x.kind.as_str()).collect::<Vec<_>>(),
        vec!["alert", "closed_scope", "alert"]
    );
}
#[test]
fn no_proof_no_alert_and_scope_checked() {
    let mut s = DataStore::memory().unwrap();
    setup(&mut s);
    goal(&mut s, 1, 2400, 0, None);
    build(&mut s, 1, BuildStatus::Failed, 1);
    drain(&mut s, 2);
    let denied = Scope::new("guest", [], ["P2"]);
    assert!(matches!(
        s.run_due_deadlines(&denied, "P1", t(1200), 16),
        Err(StoreError::Forbidden)
    ));
    assert_eq!(tick(&mut s, 1200), 1);
    assert!(out(&s).is_empty());
}
#[test]
fn expired_resource_deferral_is_fenced_and_not_failure() {
    let mut s = DataStore::memory().unwrap();
    setup(&mut s);
    goal(&mut s, 1, 2400, 0, None);
    for n in [1, 32, 63, 94, 125] {
        let j = s
            .claim_worker_job(&scope(), "P1", t(n), 10)
            .unwrap()
            .unwrap();
        assert!(s.defer_worker_job(&scope(), &j, t(n + 1), 30).unwrap());
        assert!(!s.defer_worker_job(&scope(), &j, t(n + 2), 30).unwrap());
        assert_eq!(
            s.finish_worker_job(&scope(), &j, t(n + 2), &[]).unwrap(),
            FinishResult::LostLease
        );
        assert!(
            s.claim_worker_job(&scope(), "P1", t(n + 3), 10)
                .unwrap()
                .is_none()
        );
    }
    let j = s
        .claim_worker_job(&scope(), "P1", t(156), 10)
        .unwrap()
        .unwrap();
    assert!(!s.defer_worker_job(&scope(), &j, t(166), 30).unwrap());
    let fresh = s
        .claim_worker_job(&scope(), "P1", t(166), 10)
        .unwrap()
        .unwrap();
    assert_eq!(
        s.finish_worker_job(&scope(), &fresh, t(167), &[]).unwrap(),
        FinishResult::Committed
    );
}
#[test]
fn timer_atomic_rollback_and_two_connections() {
    let d = tempfile::tempdir().unwrap();
    let path = d.path().join("s.db");
    let mut a = DataStore::open(&path).unwrap();
    setup(&mut a);
    goal(&mut a, 1, 2400, 0, Some("A"));
    build(&mut a, 1, BuildStatus::Failed, 1);
    drain(&mut a, 2);
    let raw = rusqlite::Connection::open(&path).unwrap();
    raw.execute_batch("CREATE TRIGGER fail_timer BEFORE UPDATE ON worker_deadlines BEGIN SELECT RAISE(ABORT,'fault'); END;").unwrap();
    assert!(a.run_due_deadlines(&scope(), "P1", t(1200), 16).is_err());
    assert!(out(&a).is_empty());
    raw.execute_batch("DROP TRIGGER fail_timer;").unwrap();
    drop(raw);
    let mut b = DataStore::open(&path).unwrap();
    assert_eq!(tick(&mut b, 1200), 1);
    assert_eq!(tick(&mut a, 1200), 0);
    assert_eq!(out(&a).len(), 1);
}
#[test]
fn v2_migration_backfills_existing_goal_without_reopening_events() {
    let d = tempfile::tempdir().unwrap();
    let path = d.path().join("s.db");
    // Construct genuine v2 database using old migrations and existing committed jobs.
    let raw = rusqlite::Connection::open(&path).unwrap();
    raw.execute_batch(include_str!("../migrations/001_init.sql"))
        .unwrap();
    raw.execute_batch(include_str!("../migrations/002_worker.sql"))
        .unwrap();
    raw.execute_batch("INSERT INTO sources VALUES('task','Task'),('ci','CI'); INSERT INTO projects VALUES('P1'); INSERT INTO source_mappings VALUES('task','lab','P1','goal'),('ci','lab','P1','build');").unwrap();
    let ts = t(0).to_rfc3339_opts(chrono::SecondsFormat::Micros, true);
    let payload = serde_json::to_string(&Payload::Goal {
        deadline: t(2400),
        note: "x".into(),
        candidates: vec!["A".into()],
        required_artifact: Some("A".into()),
    })
    .unwrap();
    raw.execute(
        "INSERT INTO events VALUES('task','g1','lab','P1','goal','G',1,?1,?1,?2)",
        rusqlite::params![ts, payload],
    )
    .unwrap();
    raw.execute("INSERT INTO events VALUES('ci','a1','lab','P1','build','A',1,?1,?1,'{\"kind\":\"build\",\"status\":\"failed\"}')",[&ts]).unwrap();
    raw.execute("INSERT INTO evaluation_jobs(source_id,event_id,status,created_at) VALUES('task','g1','succeeded',?1),('ci','a1','succeeded',?1)",[&ts]).unwrap();
    drop(raw);
    let mut s = DataStore::open(&path).unwrap();
    assert_eq!(s.counts().unwrap(), (2, 2));
    assert_eq!(tick(&mut s, 1200), 1);
    assert_eq!(out(&s).len(), 1);
    assert_eq!(tick(&mut s, 1201), 0);
}
#[test]
fn resource_deferrals_do_not_forgive_crashes() {
    let mut s = DataStore::memory().unwrap();
    setup(&mut s);
    goal(&mut s, 1, 2400, 0, None);
    let j = s
        .claim_worker_job(&scope(), "P1", t(1), 10)
        .unwrap()
        .unwrap();
    s.defer_worker_job(&scope(), &j, t(2), 5).unwrap();
    for n in [7, 17, 27] {
        assert!(
            s.claim_worker_job(&scope(), "P1", t(n), 10)
                .unwrap()
                .is_some()
        );
    }
    assert!(
        s.claim_worker_job(&scope(), "P1", t(37), 10)
            .unwrap()
            .is_none()
    );
}
#[test]
fn submicrosecond_deadline_never_consumes_timer_early() {
    let mut s = DataStore::memory().unwrap();
    setup(&mut s);
    let g = EventInput {
        source_id: "task".into(),
        event_id: "g1".into(),
        project_ref: "lab".into(),
        entity_id: "G".into(),
        revision: 1,
        occurred_at: t(0),
        payload: Payload::Goal {
            deadline: t(2400) + chrono::TimeDelta::nanoseconds(1),
            note: "x".into(),
            candidates: vec!["A".into()],
            required_artifact: Some("A".into()),
        },
    };
    s.ingest(&scope(), &g, t(0)).unwrap();
    build(&mut s, 1, BuildStatus::Failed, 1);
    drain(&mut s, 2);
    assert_eq!(tick(&mut s, 1200), 0);
    assert_eq!(
        s.run_due_deadlines(
            &scope(),
            "P1",
            t(1200) + chrono::TimeDelta::microseconds(1),
            16
        )
        .unwrap(),
        1
    );
    assert_eq!(out(&s).len(), 1);
}
#[test]
fn inbox_receipt_idempotent_and_ack_bound_to_version() {
    let d = tempfile::tempdir().unwrap();
    let path = d.path().join("s.db");
    let mut s = DataStore::open(&path).unwrap();
    setup(&mut s);
    goal(&mut s, 1, 600, 0, Some("A"));
    build(&mut s, 1, BuildStatus::Failed, 1);
    drain(&mut s, 2);
    assert_eq!(s.publish_local_inbox(&scope(), "P1", t(3), 16).unwrap(), 1);
    assert_eq!(s.publish_local_inbox(&scope(), "P1", t(4), 16).unwrap(), 0);
    let r = s
        .local_inbox_page(&scope(), "P1", 0, 50)
        .unwrap()
        .pop()
        .unwrap();
    assert_eq!(r.published_kind, "alert");
    assert!(r.opened_at.is_none());
    assert!(matches!(
        s.acknowledge_local_inbox(&scope(), "P1", r.incident_id, r.outbox_id, t(4)),
        Err(StoreError::Forbidden)
    ));
    let owner = scope().with_inbox_ack();
    s.acknowledge_local_inbox(&owner, "P1", r.incident_id, r.outbox_id, t(4))
        .unwrap();
    s.acknowledge_local_inbox(&owner, "P1", r.incident_id, r.outbox_id, t(5))
        .unwrap();
    assert_eq!(
        s.local_inbox_page(&scope(), "P1", 0, 50).unwrap()[0]
            .opened_at
            .as_deref(),
        Some(
            t(4).to_rfc3339_opts(chrono::SecondsFormat::Micros, true)
                .as_str()
        )
    );
    build(&mut s, 2, BuildStatus::Passed, 6);
    drain(&mut s, 7);
    assert_eq!(s.publish_local_inbox(&scope(), "P1", t(8), 16).unwrap(), 1);
    assert!(matches!(
        s.acknowledge_local_inbox(&owner, "P1", r.incident_id, r.outbox_id, t(9)),
        Err(StoreError::Conflict)
    ));
    drop(s);
    let mut s = DataStore::open(&path).unwrap();
    assert_eq!(s.publish_local_inbox(&scope(), "P1", t(10), 16).unwrap(), 0);
    let rows = s.local_inbox_page(&scope(), "P1", r.outbox_id, 50).unwrap();
    assert_eq!(rows.len(), 1);
    assert_eq!(rows[0].incident_id, r.incident_id);
    assert_eq!(rows[0].published_kind, "resolved");
    assert!(rows[0].opened_at.is_none());
}
#[test]
fn publish_rechecks_newer_authoritative_fact_before_worker_runs() {
    let mut s = DataStore::memory().unwrap();
    setup(&mut s);
    goal(&mut s, 1, 600, 0, Some("A"));
    build(&mut s, 1, BuildStatus::Failed, 1);
    drain(&mut s, 2);
    build(&mut s, 2, BuildStatus::Passed, 3);
    assert_eq!(s.publish_local_inbox(&scope(), "P1", t(4), 16).unwrap(), 0);
    assert!(
        s.local_inbox_page(&scope(), "P1", 0, 50)
            .unwrap()
            .is_empty()
    );
    drain(&mut s, 5);
    assert_eq!(s.publish_local_inbox(&scope(), "P1", t(6), 16).unwrap(), 2);
    assert!(
        s.local_inbox_page(&scope(), "P1", 0, 50)
            .unwrap()
            .is_empty()
    );
}
#[test]
fn stale_alert_before_recovery_and_refailure_is_suppressed() {
    let mut s = DataStore::memory().unwrap();
    setup(&mut s);
    goal(&mut s, 1, 600, 0, Some("A"));
    build(&mut s, 1, BuildStatus::Failed, 1);
    drain(&mut s, 2);
    build(&mut s, 2, BuildStatus::Passed, 3);
    build(&mut s, 3, BuildStatus::Failed, 4);
    assert_eq!(s.publish_local_inbox(&scope(), "P1", t(5), 16).unwrap(), 0);
    assert!(
        s.local_inbox_page(&scope(), "P1", 0, 50)
            .unwrap()
            .is_empty()
    );
    drain(&mut s, 6);
    assert_eq!(s.publish_local_inbox(&scope(), "P1", t(7), 16).unwrap(), 3);
    let rows = s.local_inbox_page(&scope(), "P1", 0, 50).unwrap();
    assert_eq!(rows.len(), 1);
    assert_eq!(rows[0].published_kind, "alert");
    assert_ne!(rows[0].incident_id, out(&s)[0].incident_id);
}
#[test]
fn inbox_atomic_receipt_and_scope() {
    let d = tempfile::tempdir().unwrap();
    let path = d.path().join("s.db");
    let mut s = DataStore::open(&path).unwrap();
    setup(&mut s);
    goal(&mut s, 1, 600, 0, Some("A"));
    build(&mut s, 1, BuildStatus::Failed, 1);
    drain(&mut s, 2);
    let denied = Scope::new("guest", [], ["P2"]).with_inbox_ack();
    assert!(matches!(
        s.publish_local_inbox(&denied, "P1", t(3), 16),
        Err(StoreError::Forbidden)
    ));
    assert!(matches!(
        s.local_inbox_page(&denied, "P1", 0, 50),
        Err(StoreError::Forbidden)
    ));
    let raw = rusqlite::Connection::open(&path).unwrap();
    raw.execute_batch("CREATE TRIGGER fail_receipt BEFORE INSERT ON local_delivery_receipts BEGIN SELECT RAISE(ABORT,'fault'); END;").unwrap();
    assert!(s.publish_local_inbox(&scope(), "P1", t(3), 16).is_err());
    assert!(
        s.local_inbox_page(&scope(), "P1", 0, 50)
            .unwrap()
            .is_empty()
    );
    raw.execute_batch("DROP TRIGGER fail_receipt;").unwrap();
    drop(raw);
    let mut b = DataStore::open(&path).unwrap();
    assert_eq!(b.publish_local_inbox(&scope(), "P1", t(4), 16).unwrap(), 1);
    assert_eq!(s.publish_local_inbox(&scope(), "P1", t(4), 16).unwrap(), 0);
    let row = s
        .local_inbox_page(&scope(), "P1", 0, 50)
        .unwrap()
        .pop()
        .unwrap();
    assert!(matches!(
        s.acknowledge_local_inbox(&denied, "P1", row.incident_id, row.outbox_id, t(5)),
        Err(StoreError::Forbidden)
    ));
}
#[test]
fn inbox_waits_for_scope_to_stabilize_without_losing_alert() {
    let mut s = DataStore::memory().unwrap();
    setup(&mut s);
    goal(&mut s, 1, 600, 0, Some("A"));
    build(&mut s, 1, BuildStatus::Failed, 1);
    drain(&mut s, 2);
    goal(&mut s, 2, 3600, 3, Some("A"));
    assert_eq!(s.publish_local_inbox(&scope(), "P1", t(4), 16).unwrap(), 0);
    assert!(
        s.local_inbox_page(&scope(), "P1", 0, 50)
            .unwrap()
            .is_empty()
    );
    goal(&mut s, 3, 600, 5, Some("A"));
    drain(&mut s, 6);
    assert_eq!(s.publish_local_inbox(&scope(), "P1", t(7), 16).unwrap(), 1);
    assert_eq!(s.local_inbox_page(&scope(), "P1", 0, 50).unwrap().len(), 1);
}
