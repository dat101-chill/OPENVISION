use chrono::{DateTime, Utc};
use rusqlite::Connection;
use vision_backend::*;

fn t(n: i64) -> DateTime<Utc> {
    DateTime::from_timestamp(1798500000 + n, 0).unwrap()
}
fn owner() -> Scope {
    Scope::new("alice", [], ["P1"])
}
fn worker() -> Scope {
    Scope::new("phase-zero", [], ["P1", "P2", "P3"]).with_worker()
}
fn ingress() -> Scope {
    Scope::new("adapter", ["tasks", "ci"], ["P1", "P2", "P3"])
}
fn lab() -> (tempfile::TempDir, DataStore, Connection) {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("lab.db");
    let mut db = DataStore::open(&path).unwrap();
    let raw = Connection::open(&path).unwrap();
    for source in ["tasks", "ci"] {
        db.register_source(source, source).unwrap();
    }
    for p in ["P1", "P2", "P3"] {
        db.map_project("tasks", p, p, Kind::Goal).unwrap();
        db.map_project("ci", p, p, Kind::Build).unwrap();
    }
    (dir, db, raw)
}
fn event(db: &mut DataStore, p: &str, id: &str, rev: u64, n: i64, payload: Payload) {
    let source = if matches!(payload, Payload::Goal { .. }) {
        "tasks"
    } else {
        "ci"
    };
    db.ingest(
        &ingress(),
        &EventInput {
            source_id: source.into(),
            event_id: format!("{p}-{id}-{rev}"),
            project_ref: p.into(),
            entity_id: id.into(),
            revision: rev,
            occurred_at: t(0),
            payload,
        },
        t(n),
    )
    .unwrap();
}
fn goal(db: &mut DataStore, p: &str, id: &str, rev: u64, n: i64) {
    event(
        db,
        p,
        id,
        rev,
        n,
        Payload::Goal {
            deadline: t(1300),
            note: "private installer".into(),
            candidates: vec!["installer".into()],
            required_artifact: None,
        },
    );
}
fn build(db: &mut DataStore, p: &str, rev: u64, status: BuildStatus, n: i64) {
    event(db, p, "installer", rev, n, Payload::Build { status });
}
fn drain(db: &mut DataStore, p: &str, n: i64) {
    for _ in 0..600 {
        if let Some(j) = db.claim_worker_job(&worker(), p, t(n), 30).unwrap() {
            db.finish_worker_job(&worker(), &j, t(n), &[]).unwrap();
        } else if let Some(f) = db.claim_fanout_batch(&worker(), p, t(n), 30).unwrap() {
            db.advance_fanout_batch(&worker(), &f, t(n)).unwrap();
        } else {
            return;
        }
    }
    panic!("never idle");
}
fn num(c: &Connection, sql: &str) -> i64 {
    c.query_row(sql, [], |r| r.get(0)).unwrap()
}
fn field(c: &Connection, sql: &str) -> String {
    c.query_row(sql, [], |r| r.get(0)).unwrap()
}

#[test]
fn event_and_deadline_same_snapshot_exactly_one_review() {
    let (_dir, mut db, c) = lab();
    db.enable_reviews("P1", "alice", t(0)).unwrap();
    goal(&mut db, "P1", "G", 1, 1);
    build(&mut db, "P1", 43, BuildStatus::Failed, 2);
    drain(&mut db, "P1", 3);
    assert_eq!(
        num(
            &c,
            "SELECT COUNT(*) FROM semantic_reviews WHERE status='pending' AND trigger_kind='event' AND subject_id='alice'"
        ),
        1
    );
    assert_eq!(
        db.run_due_deadlines(&worker(), "P1", t(110), 16).unwrap(),
        1
    );
    assert_eq!(num(&c, "SELECT COUNT(*) FROM semantic_reviews"), 1);
    assert_eq!(num(&c, "SELECT COUNT(*) FROM worker_incidents"), 0);
    assert_eq!(
        num(&c, "SELECT COUNT(*) FROM audit_log WHERE actor='adapter'"),
        2
    );
    assert!(!field(&c, "SELECT evidence_refs FROM semantic_reviews").contains("private"));
    assert!(matches!(
        db.state(&ingress(), "P1", t(120)),
        Err(StoreError::Forbidden)
    ));
    assert_eq!(db.state(&owner(), "P1", t(120)).unwrap().len(), 2);
}

#[test]
fn timer_first_backfill_and_duplicate_event_never_reset_generation() {
    let (_dir, mut db, c) = lab();
    goal(&mut db, "P1", "G", 1, 1);
    build(&mut db, "P1", 43, BuildStatus::Failed, 2);
    db.enable_reviews("P1", "alice", t(100)).unwrap();
    assert_eq!(
        db.run_due_deadlines(&worker(), "P1", t(110), 16).unwrap(),
        1
    );
    assert_eq!(
        field(&c, "SELECT trigger_kind FROM semantic_reviews"),
        "timer"
    );
    drain(&mut db, "P1", 111);
    build(&mut db, "P1", 43, BuildStatus::Failed, 112);
    assert_eq!(num(&c, "SELECT COUNT(*) FROM semantic_reviews"), 1);
}
#[test]
fn fanout_65_creates_reviews_before_any_deadline_or_backfill() {
    let (_dir, mut db, c) = lab();
    db.enable_reviews("P1", "alice", t(0)).unwrap();
    for i in 0..65 {
        goal(&mut db, "P1", &format!("G{i:03}"), 1, 1);
    }
    drain(&mut db, "P1", 2);
    assert_eq!(num(&c, "SELECT COUNT(*) FROM semantic_reviews"), 0);
    build(&mut db, "P1", 43, BuildStatus::Failed, 3);
    drain(&mut db, "P1", 4);
    assert_eq!(
        num(
            &c,
            "SELECT COUNT(*) FROM semantic_reviews WHERE status='pending' AND trigger_kind='event'"
        ),
        65
    );
    assert_eq!(
        num(
            &c,
            "SELECT COUNT(*) FROM worker_deadlines WHERE evaluated_at IS NOT NULL"
        ),
        0
    );
    assert_eq!(num(&c, "SELECT COUNT(*) FROM worker_fanout_items"), 65);
}
#[test]
fn explicit_and_incomplete_or_oversized_inputs_do_not_infer() {
    let (_dir, mut db, c) = lab();
    db.enable_reviews("P1", "alice", t(0)).unwrap();
    build(&mut db, "P1", 1, BuildStatus::Failed, 1);
    for (id, note, required) in [
        ("G", "installer".into(), Some("installer".into())),
        ("B", "".into(), None),
        ("L", "é".repeat(301), None),
    ] {
        event(
            &mut db,
            "P1",
            id,
            1,
            1,
            Payload::Goal {
                deadline: t(100),
                note,
                candidates: vec!["installer".into()],
                required_artifact: required,
            },
        );
    }
    drain(&mut db, "P1", 2);
    assert_eq!(
        num(
            &c,
            "SELECT COUNT(*) FROM semantic_reviews WHERE status IN ('pending','running','waiting_capacity')"
        ),
        0
    );
    assert_eq!(num(&c, "SELECT COUNT(*) FROM worker_incidents"), 1);
    assert!(
        num(
            &c,
            "SELECT COUNT(*) FROM workflow_audit WHERE reason_code='context_too_large'"
        ) >= 1
    );
}
#[test]
fn decision_and_enqueue_rollback_together_if_audit_breaks() {
    let (_dir, mut db, c) = lab();
    db.enable_reviews("P1", "alice", t(0)).unwrap();
    goal(&mut db, "P1", "G", 1, 1);
    build(&mut db, "P1", 1, BuildStatus::Failed, 1);
    c.execute_batch("CREATE TRIGGER fail_audit BEFORE INSERT ON workflow_audit BEGIN SELECT RAISE(ABORT,'simulated fault'); END").unwrap();
    let j = db
        .claim_worker_job(&worker(), "P1", t(3), 30)
        .unwrap()
        .unwrap();
    assert!(db.finish_worker_job(&worker(), &j, t(4), &[]).is_err());
    assert_eq!(num(&c, "SELECT COUNT(*) FROM semantic_reviews"), 0);
    assert_eq!(num(&c, "SELECT COUNT(*) FROM worker_decisions"), 0);
    c.execute_batch("DROP TRIGGER fail_audit").unwrap();
    db.finish_worker_job(&worker(), &j, t(6), &[]).unwrap();
    assert_eq!(num(&c, "SELECT COUNT(*) FROM semantic_reviews"), 1);
}

use semantic_review::{ReviewDelay, ReviewLease};
fn svc() -> Scope {
    Scope::new(authority::SERVICE, [], ["P1", "P2", "P3"])
}
fn pending(db: &mut DataStore) {
    db.enable_reviews("P1", "alice", t(0)).unwrap();
    goal(db, "P1", "G", 1, 1);
    build(db, "P1", 43, BuildStatus::Failed, 2);
    drain(db, "P1", 3);
}
fn claim(db: &mut DataStore, n: i64) -> ReviewLease {
    db.claim_review(&svc(), "slot-a", || t(n)).unwrap().unwrap()
}
const VALID: &[u8] =
    br#"{"selected":["installer"],"evidence_ids":["g1","b1"],"reason_code":"note_match"}"#;
fn finish(db: &mut DataStore, lease: &ReviewLease, n: i64) -> bool {
    db.complete_review(&svc(), lease, lease.request_id(), VALID, 3, || t(n))
        .unwrap()
}

#[test]
fn concurrent_connections_one_winner_no_lock_during_stub_and_no_replayed_reply() {
    let (dir, mut db, c) = lab();
    pending(&mut db);
    let mut second = DataStore::open(dir.path().join("lab.db")).unwrap();
    let barrier = std::sync::Barrier::new(2);
    let (a, b) = std::thread::scope(|s| {
        let a = s.spawn(|| {
            barrier.wait();
            db.claim_review(&svc(), "one", || t(5)).unwrap()
        });
        let b = s.spawn(|| {
            barrier.wait();
            second.claim_review(&svc(), "two", || t(5)).unwrap()
        });
        (a.join().unwrap(), b.join().unwrap())
    });
    assert_ne!(a.is_some(), b.is_some());
    let j = a.or(b).unwrap();
    assert!(db.review_input(&svc(), &j, || t(6)).unwrap().is_some());
    c.execute_batch("BEGIN IMMEDIATE; ROLLBACK;").unwrap();
    assert!(
        !db.complete_review(&svc(), &j, "wrong-request", VALID, 3, || t(7))
            .unwrap()
    );
    assert!(finish(&mut db, &j, 8));
    assert!(!finish(&mut second, &j, 9));
    assert_eq!(
        num(
            &c,
            "SELECT COUNT(*) FROM semantic_results WHERE proof='unknown' AND candidate='installer' AND reason='proposal_without_authoritative_mapping'"
        ),
        1
    );
    assert_eq!(field(&c, "SELECT status FROM semantic_reviews"), "clarify");
    assert_eq!(num(&c, "SELECT COUNT(*) FROM worker_outbox"), 0);
    assert_eq!(num(&c, "SELECT COUNT(*) FROM events"), 2);
}

#[test]
fn expired_lease_reaped_on_restart_old_result_loses_even_to_same_worker_name() {
    let (dir, mut db, c) = lab();
    pending(&mut db);
    let a = claim(&mut db, 5);
    drop(db);
    let mut db = DataStore::open(dir.path().join("lab.db")).unwrap();
    assert!(!finish(&mut db, &a, 65));
    db.review_tick(&svc(), || t(66)).unwrap();
    assert_eq!(num(&c, "SELECT failures FROM semantic_reviews"), 1);
    assert!(db.claim_review(&svc(), "b", || t(67)).unwrap().is_none());
    let b = claim(&mut db, 75);
    assert_ne!(a.request_id(), b.request_id());
    assert!(!finish(&mut db, &a, 76));
    assert!(finish(&mut db, &b, 77));
    assert_eq!(num(&c, "SELECT count(*) FROM review_request_ledger"), 2);
    assert_eq!(num(&c, "SELECT count(*) FROM semantic_results"), 1);
}
#[test]
fn commit_rolls_back_result_and_status_together_on_audit_failure() {
    let (_dir, mut db, c) = lab();
    pending(&mut db);
    let j = claim(&mut db, 5);
    c.execute_batch("CREATE TRIGGER audit_fault BEFORE INSERT ON workflow_audit BEGIN SELECT RAISE(ABORT,'fault'); END").unwrap();
    assert!(
        db.complete_review(&svc(), &j, j.request_id(), VALID, 5, || t(6))
            .is_err()
    );
    assert_eq!(num(&c, "SELECT COUNT(*) FROM semantic_results"), 0);
    assert_eq!(field(&c, "SELECT status FROM semantic_reviews"), "running");
    c.execute_batch("DROP TRIGGER audit_fault").unwrap();
    assert!(finish(&mut db, &j, 7));
}
#[test]
fn revoke_regrant_before_claim_before_retrieval_and_before_commit() {
    for step in 0..3 {
        let (_dir, mut db, c) = lab();
        pending(&mut db);
        assert!(matches!(
            db.claim_review(&owner(), "w", || t(4)),
            Err(StoreError::Forbidden)
        ));
        let j = (step > 0).then(|| claim(&mut db, 5));
        if step == 2 {
            assert!(
                db.review_input(&svc(), j.as_ref().unwrap(), || t(5))
                    .unwrap()
                    .is_some()
            );
        }
        for flag in [false, true] {
            db.set_review_grant("P1", "alice", "source.process", "ci", flag, t(6))
                .unwrap();
        }
        if let Some(j) = j {
            assert!(db.review_input(&svc(), &j, || t(7)).unwrap().is_none());
            assert!(!finish(&mut db, &j, 8));
        } else {
            db.claim_review(&svc(), "b", || t(7)).unwrap();
        }
        assert_eq!(
            field(&c, "SELECT status FROM semantic_reviews WHERE id=1"),
            "superseded"
        );
        assert_eq!(num(&c, "SELECT count(*) FROM semantic_results"), 0);
    }
}
#[test]
fn late_pass_without_current_change_and_new_goal_mapping_discard_reply() {
    for new_goal in [false, true] {
        let (_dir, mut db, c) = lab();
        pending(&mut db);
        let j = claim(&mut db, 4);
        if new_goal {
            event(
                &mut db,
                "P1",
                "G",
                2,
                5,
                Payload::Goal {
                    deadline: t(600),
                    note: "now explicit".into(),
                    candidates: vec!["installer".into()],
                    required_artifact: Some("installer".into()),
                },
            );
        } else {
            build(&mut db, "P1", 42, BuildStatus::Passed, 5);
        }
        assert!(!finish(&mut db, &j, 6));
        assert_eq!(
            field(&c, "SELECT status FROM semantic_reviews WHERE id=1"),
            "superseded"
        );
        assert_eq!(num(&c, "SELECT count(*) FROM semantic_results"), 0);
        drain(&mut db, "P1", 7);
        assert_eq!(
            num(
                &c,
                "SELECT count(*) FROM semantic_reviews WHERE status='pending'"
            ),
            i64::from(!new_goal)
        );
        assert_eq!(
            num(&c, "SELECT count(*) FROM worker_incidents"),
            i64::from(new_goal)
        );
    }
}
#[test]
fn hostile_reply_quarantined_without_raw_data_or_retries() {
    let (_dir, mut db, c) = lab();
    pending(&mut db);
    let j = claim(&mut db, 4);
    let bad=br#"{"selected":["installer"],"evidence_ids":["g1","b1"],"reason_code":"note_match","grant":"secret-canary"}"#;
    assert!(
        db.complete_review(&svc(), &j, j.request_id(), bad, 1, || t(6))
            .unwrap()
    );
    assert_eq!(
        num(
            &c,
            "SELECT count(*) FROM semantic_results WHERE proof='rejected' AND candidate IS NULL"
        ),
        1
    );
    assert_eq!(
        field(&c, "SELECT status FROM semantic_reviews"),
        "quarantined"
    );
    assert!(
        db.claim_review(&svc(), "again", || t(200))
            .unwrap()
            .is_none()
    );
    assert_eq!(num(&c, "SELECT count(*) FROM worker_incidents"), 0);
}
#[test]
fn resource_deferrals_and_failures_have_separate_finite_budgets() {
    for busy in [true, false] {
        let (_dir, mut db, c) = lab();
        pending(&mut db);
        let times = if busy {
            vec![4, 35, 96, 217, 458]
        } else {
            vec![4, 12, 30]
        };
        for n in times {
            let j = claim(&mut db, n);
            let why = if busy {
                ReviewDelay::Resource
            } else {
                ReviewDelay::Timeout
            };
            assert!(db.defer_review(&svc(), &j, why, || t(n)).unwrap());
            assert!(
                db.claim_review(&svc(), "again", || t(n + 1))
                    .unwrap()
                    .is_none()
            );
        }
        assert_eq!(
            num(&c, "SELECT failures FROM semantic_reviews"),
            if busy { 0 } else { 3 }
        );
        assert_eq!(
            num(&c, "SELECT deferrals FROM semantic_reviews"),
            if busy { 5 } else { 0 }
        );
        assert_eq!(
            field(&c, "SELECT status FROM semantic_reviews"),
            if busy { "clarify" } else { "quarantined" }
        );
    }
}
#[test]
fn bounded_backfill_of_consumed_jobs_resumes_without_replaying_jobs_or_alerts() {
    let (dir, mut db, c) = lab();
    build(&mut db, "P1", 1, BuildStatus::Failed, 1);
    for i in 0..17 {
        goal(&mut db, "P1", &format!("G{i:02}"), 1, 2);
    }
    drain(&mut db, "P1", 3);
    db.enable_reviews("P1", "alice", t(4)).unwrap();
    assert_eq!(db.backfill_reviews(&svc(), "P1", || t(5)).unwrap(), 16);
    drop(db);
    let mut db = DataStore::open(dir.path().join("lab.db")).unwrap();
    assert_eq!(db.backfill_reviews(&svc(), "P1", || t(6)).unwrap(), 1);
    assert_eq!(db.backfill_reviews(&svc(), "P1", || t(7)).unwrap(), 0);
    assert_eq!(
        num(
            &c,
            "SELECT COUNT(*) FROM semantic_reviews WHERE trigger_kind='backfill'"
        ),
        17
    );
    assert_eq!(num(&c, "SELECT SUM(attempts) FROM evaluation_jobs"), 18);
    assert_eq!(num(&c, "SELECT COUNT(*) FROM worker_outbox"), 0);
}

#[test]
fn capacity_project_host_round_robin_promotion_and_original_expiry() {
    let (dir, mut db, c) = lab();
    for (p, n) in [("P1", 130), ("P2", 130), ("P3", 2)] {
        db.enable_reviews(p, "alice", t(0)).unwrap();
        build(&mut db, p, 1, BuildStatus::Failed, 1);
        drain(&mut db, p, 2);
        for i in 0..n {
            goal(&mut db, p, &format!("G{i:03}"), 1, 3);
        }
        drain(&mut db, p, 4);
    }
    assert_eq!(
        num(
            &c,
            "SELECT count(*) FROM semantic_reviews WHERE status='pending'"
        ),
        256
    );
    assert_eq!(
        num(
            &c,
            "SELECT count(*) FROM semantic_reviews WHERE status='waiting_capacity'"
        ),
        6
    );
    let j = claim(&mut db, 5);
    assert_eq!(j.project(), "P1");
    assert!(finish(&mut db, &j, 6));
    drop(db);
    let mut db = DataStore::open(dir.path().join("lab.db")).unwrap();
    db.review_tick(&svc(), || t(7)).unwrap();
    assert_eq!(
        field(
            &c,
            "SELECT status FROM semantic_reviews WHERE project_id='P1' AND goal_id='G128'"
        ),
        "pending"
    );
    let j = claim(&mut db, 8);
    assert_eq!(j.project(), "P2");
    assert!(finish(&mut db, &j, 9));
    db.review_tick(&svc(), || t(10)).unwrap();
    assert_eq!(
        field(
            &c,
            "SELECT status FROM semantic_reviews WHERE project_id='P2' AND goal_id='G128'"
        ),
        "pending"
    );
    let j = claim(&mut db, 11);
    assert_eq!(j.project(), "P1");
    assert!(finish(&mut db, &j, 12));
    db.review_tick(&svc(), || t(13)).unwrap();
    assert_eq!(
        field(
            &c,
            "SELECT status FROM semantic_reviews WHERE project_id='P3' AND goal_id='G000'"
        ),
        "pending"
    );
    for _ in 0..18 {
        db.review_tick(&svc(), || t(905)).unwrap();
    }
    assert_eq!(
        num(
            &c,
            "SELECT count(*) FROM semantic_reviews WHERE status='expired'"
        ),
        259
    );
    assert_eq!(
        num(
            &c,
            "SELECT count(DISTINCT expires_at) FROM semantic_reviews"
        ),
        1
    );
    assert_eq!(num(&c, "SELECT count(*) FROM review_request_ledger"), 3);
}
#[test]
fn waiting_bound_emits_auditable_clarify_and_never_overflows() {
    let (_dir, mut db, c) = lab();
    db.enable_reviews("P1", "alice", t(0)).unwrap();
    build(&mut db, "P1", 1, BuildStatus::Failed, 1);
    drain(&mut db, "P1", 2);
    for i in 0..385 {
        goal(&mut db, "P1", &format!("G{i:03}"), 1, 3);
    }
    drain(&mut db, "P1", 4);
    for (status, n) in [("pending", 128), ("waiting_capacity", 256), ("clarify", 1)] {
        assert_eq!(
            num(
                &c,
                &format!("SELECT count(*) FROM semantic_reviews WHERE status='{status}'")
            ),
            n
        );
    }
    assert_eq!(
        num(
            &c,
            "SELECT count(*) FROM workflow_audit WHERE reason_code='waiting_limit_reached'"
        ),
        1
    );
    assert_eq!(
        num(&c, "SELECT sum(failures+deferrals) FROM semantic_reviews"),
        0
    );
}
#[test]
fn cancel_while_running_replay_marker_and_new_generation() {
    let (_dir, mut db, c) = lab();
    pending(&mut db);
    let j = claim(&mut db, 4);
    assert!(matches!(
        db.cancel_review(&owner(), "P1", 1, 1, "user_request", "k", t(5)),
        Err(StoreError::Conflict)
    ));
    for _ in 0..2 {
        assert_eq!(
            db.cancel_review(&owner(), "P1", 1, 2, "user_request", "k", t(6))
                .unwrap(),
            1
        );
    }
    assert!(matches!(
        db.cancel_review(&owner(), "P1", 1, 2, "not_needed", "k", t(6)),
        Err(StoreError::Conflict)
    ));
    assert!(!finish(&mut db, &j, 7));
    assert_eq!(db.backfill_reviews(&svc(), "P1", || t(8)).unwrap(), 1);
    db.run_due_deadlines(&worker(), "P1", t(110), 16).unwrap();
    assert_eq!(num(&c, "SELECT count(*) FROM semantic_reviews"), 1);
    for _ in 0..2 {
        assert_eq!(
            db.retry_review(&owner(), "P1", 1, 3, 0, "retry", t(112))
                .unwrap(),
            2
        );
    }
    let next = claim(&mut db, 113);
    assert!(finish(&mut db, &next, 114));
    assert_eq!(num(&c, "SELECT count(*) FROM semantic_results"), 1);
    assert_eq!(num(&c, "SELECT max(generation) FROM semantic_reviews"), 1);
}
#[test]
fn regrant_never_resurrects_cancelled_facts_and_disabled_ai_does_not_block_explicit_mapping() {
    let (_dir, mut db, c) = lab();
    pending(&mut db);
    db.cancel_review(&owner(), "P1", 1, 1, "user_request", "k", t(4))
        .unwrap();
    for flag in [false, true] {
        db.set_review_grant("P1", "alice", "source.process", "ci", flag, t(6))
            .unwrap();
    }
    db.backfill_reviews(&svc(), "P1", || t(7)).unwrap();
    assert_eq!(num(&c, "SELECT count(*) FROM semantic_reviews"), 1);
    db.set_reviews_enabled("P1", false, t(8)).unwrap();
    event(
        &mut db,
        "P1",
        "G",
        2,
        9,
        Payload::Goal {
            deadline: t(100),
            note: "irrelevant".into(),
            candidates: vec!["installer".into()],
            required_artifact: Some("installer".into()),
        },
    );
    drain(&mut db, "P1", 10);
    assert_eq!(db.worker_outbox(&owner(), "P1").unwrap().len(), 1);
    assert_eq!(num(&c, "SELECT count(*) FROM review_request_ledger"), 0);
}

#[test]
fn stub_only_cites_the_matching_build_and_abstains_for_ambiguity() {
    let (_dir, mut db, c) = lab();
    db.enable_reviews("P1", "alice", t(0)).unwrap();
    build(&mut db, "P1", 43, BuildStatus::Failed, 1);
    event(
        &mut db,
        "P1",
        "alpha",
        1,
        1,
        Payload::Build {
            status: BuildStatus::Failed,
        },
    );
    for (id, note) in [
        ("A", "private installer"),
        ("B", "alpha installer"),
        ("C", "installer2"),
    ] {
        event(
            &mut db,
            "P1",
            id,
            1,
            2,
            Payload::Goal {
                deadline: t(100),
                note: note.into(),
                candidates: vec!["installer".into(), "alpha".into()],
                required_artifact: None,
            },
        );
    }
    drain(&mut db, "P1", 3);
    for _ in 0..3 {
        assert!(worker_runner::review_stub_once(&mut db, &svc(), "stub-a", || t(4)).unwrap());
    }
    assert!(!worker_runner::review_stub_once(&mut db, &svc(), "stub-a", || t(4)).unwrap());
    assert_eq!(
        num(
            &c,
            "SELECT COUNT(*) FROM semantic_results WHERE proof='unknown' AND model='stub'"
        ),
        3
    );
    assert_eq!(
        num(
            &c,
            "SELECT COUNT(*) FROM semantic_results WHERE candidate IS NULL AND reason='ambiguous'"
        ),
        2
    );
    assert_eq!(
        field(
            &c,
            "SELECT cited_refs FROM semantic_results WHERE candidate='installer'"
        ),
        r#"["g1","b2"]"#
    );
    assert_eq!(num(&c, "SELECT count(*) FROM worker_outbox"), 0);
}
#[test]
fn clock_crosses_fence_between_verify_and_final_write_rolls_back() {
    let (_dir, mut db, c) = lab();
    pending(&mut db);
    let j = claim(&mut db, 4);
    let next = std::cell::Cell::new(62);
    assert!(
        !db.complete_review(&svc(), &j, j.request_id(), VALID, 1, || {
            let v = next.get();
            next.set(v + 1);
            t(v)
        })
        .unwrap()
    );
    assert_eq!(num(&c, "SELECT count(*) FROM semantic_results"), 0);
    assert_eq!(field(&c, "SELECT status FROM semantic_reviews"), "running");
}

#[test]
fn initial_backfill_does_not_steal_new_events_from_the_worker() {
    let (_dir, mut db, c) = lab();
    db.enable_reviews("P1", "alice", t(0)).unwrap();
    goal(&mut db, "P1", "G", 1, 1);
    build(&mut db, "P1", 43, BuildStatus::Failed, 2);
    assert_eq!(db.backfill_reviews(&svc(), "P1", || t(3)).unwrap(), 0);
    assert_eq!(num(&c, "SELECT COUNT(*) FROM semantic_reviews"), 0);
    drain(&mut db, "P1", 4);
    assert_eq!(
        field(&c, "SELECT trigger_kind FROM semantic_reviews"),
        "event"
    );
}

#[test]
fn edge_expiry_and_regrant_before_reaping_do_not_restart_expired_facts() {
    let (_dir, mut db, c) = lab();
    pending(&mut db);
    for flag in [false, true] {
        db.set_review_grant(
            "P1",
            authority::SERVICE,
            "review.run",
            "project",
            flag,
            t(905),
        )
        .unwrap();
    }
    db.backfill_reviews(&svc(), "P1", || t(906)).unwrap();
    assert_eq!(
        field(&c, "SELECT status FROM semantic_reviews WHERE id=1"),
        "expired"
    );
    assert_eq!(num(&c, "SELECT count(*) FROM semantic_reviews"), 1);
}
#[test]
fn edge_clock_rollback_cannot_hide_a_committed_pass_or_burn_job() {
    let (_dir, mut db, c) = lab();
    pending(&mut db);
    let j = claim(&mut db, 4);
    build(&mut db, "P1", 44, BuildStatus::Passed, 30);
    assert!(db.review_input(&svc(), &j, || t(10)).unwrap().is_none());
    assert!(!finish(&mut db, &j, 10));
    assert_eq!(num(&c, "SELECT count(*) FROM semantic_results"), 0);
    drain(&mut db, "P1", 31);
    assert_eq!(
        num(
            &c,
            "SELECT count(*) FROM semantic_reviews WHERE status='superseded'"
        ),
        1
    );
}
#[test]
fn edge_lost_lease_during_deferral_counts_crash_only() {
    let (_dir, mut db, c) = lab();
    pending(&mut db);
    let j = claim(&mut db, 4);
    let at = std::cell::Cell::new(63);
    assert!(
        !db.defer_review(&svc(), &j, ReviewDelay::Resource, || t(at.replace(65)))
            .unwrap()
    );
    db.review_tick(&svc(), || t(66)).unwrap();
    assert_eq!(num(&c, "SELECT failures FROM semantic_reviews"), 1);
    assert_eq!(num(&c, "SELECT deferrals FROM semantic_reviews"), 0);
}
#[test]
fn edge_bad_goal_does_not_starve_other_claims_or_backfill() {
    for backfill in [true, false] {
        let (_dir, mut db, c) = lab();
        if !backfill {
            db.enable_reviews("P1", "alice", t(0)).unwrap();
        }
        build(&mut db, "P1", 1, BuildStatus::Failed, 1);
        for goal_id in ["G0", "G1"] {
            goal(&mut db, "P1", goal_id, 1, 2);
        }
        drain(&mut db, "P1", 3);
        c.execute(
            "UPDATE events SET payload='{}' WHERE kind='goal' AND entity_id='G0'",
            [],
        )
        .unwrap();
        if backfill {
            db.enable_reviews("P1", "alice", t(4)).unwrap();
            assert_eq!(db.backfill_reviews(&svc(), "P1", || t(5)).unwrap(), 2);
        }
        let j = claim(&mut db, 6);
        assert_eq!(
            db.review_input(&svc(), &j, || t(7))
                .unwrap()
                .unwrap()
                .goal_id,
            "G1"
        );
        assert!(finish(&mut db, &j, 8));
        assert!(
            num(
                &c,
                "SELECT count(*) FROM workflow_audit WHERE reason_code='invalid_review_data'"
            ) > 0
        );
        if !backfill {
            assert_eq!(
                field(&c, "SELECT status FROM semantic_reviews WHERE goal_id='G0'"),
                "quarantined"
            );
        }
    }
}
#[test]
fn edge_service_revocation_blocks_backfill_and_releases_slots_at_once() {
    let (_dir, mut db, c) = lab();
    pending(&mut db);
    db.set_review_grant(
        "P1",
        authority::SERVICE,
        "source.process",
        "tasks",
        false,
        t(4),
    )
    .unwrap();
    assert_eq!(
        num(
            &c,
            "SELECT count(*) FROM semantic_reviews WHERE status='pending'"
        ),
        0
    );
    assert!(matches!(
        db.backfill_reviews(&svc(), "P1", || t(5)),
        Err(StoreError::Forbidden)
    ));
    assert_eq!(
        num(
            &c,
            "SELECT backfill_done FROM review_config WHERE project_id='P1'"
        ),
        0
    );
    assert_eq!(
        field(
            &c,
            "SELECT backfill_cursor FROM review_config WHERE project_id='P1'"
        ),
        ""
    );
}
#[test]
fn edge_reader_and_ingress_cannot_claim_raw_deterministic_jobs() {
    let (_dir, mut db, _c) = lab();
    db.enable_reviews("P1", "alice", t(0)).unwrap();
    goal(&mut db, "P1", "G", 1, 1);
    for actor in [ingress(), owner(), svc(), Scope::new("bob", [], ["P1"])] {
        assert!(matches!(
            db.claim_worker_job(&actor, "P1", t(2), 30),
            Err(StoreError::Forbidden)
        ));
    }
}

#[test]
fn epoch_rotation_cannot_extend_original_ttl_or_restore_elapsed_work() {
    for regrant_at in [800, 950] {
        let (_dir, mut db, c) = lab();
        pending(&mut db);
        db.set_review_grant("P1", "alice", "source.process", "ci", false, t(100))
            .unwrap();
        db.set_review_grant("P1", "alice", "source.process", "ci", true, t(regrant_at))
            .unwrap();
        db.backfill_reviews(&svc(), "P1", || t(regrant_at + 1))
            .unwrap();
        let current = num(
            &c,
            "SELECT count(*) FROM semantic_reviews WHERE status='pending'",
        );
        assert_eq!(current, i64::from(regrant_at < 900));
        assert_eq!(
            num(
                &c,
                "SELECT count(distinct expires_at) FROM semantic_reviews"
            ),
            1
        );
    }
}
#[test]
fn actual_writer_lock_delays_clock_until_after_lease_loss() {
    use std::sync::{
        Arc,
        atomic::{AtomicI64, Ordering},
    };
    let (_dir, mut db, c) = lab();
    pending(&mut db);
    let j = claim(&mut db, 4);
    let at = Arc::new(AtomicI64::new(62));
    c.execute_batch("BEGIN IMMEDIATE").unwrap();
    let (tx, rx) = std::sync::mpsc::channel();
    let worker_time = Arc::clone(&at);
    let join = std::thread::spawn(move || {
        tx.send(()).unwrap();
        db.complete_review(&svc(), &j, j.request_id(), VALID, 1, || {
            t(worker_time.load(Ordering::SeqCst))
        })
        .unwrap()
    });
    rx.recv_timeout(std::time::Duration::from_secs(2)).unwrap();
    std::thread::sleep(std::time::Duration::from_millis(80));
    assert!(!join.is_finished());
    at.store(65, Ordering::SeqCst);
    c.execute_batch("ROLLBACK").unwrap();
    assert!(!join.join().unwrap());
    assert_eq!(num(&c, "SELECT count(*) FROM semantic_results"), 0);
}
#[test]
fn real_event_and_timer_race_has_one_admission_one_verdict() {
    let (dir, mut db, c) = lab();
    db.enable_reviews("P1", "alice", t(0)).unwrap();
    goal(&mut db, "P1", "G", 1, 1);
    build(&mut db, "P1", 43, BuildStatus::Failed, 2);
    let mut second = DataStore::open(dir.path().join("lab.db")).unwrap();
    let j = db
        .claim_worker_job(&worker(), "P1", t(109), 30)
        .unwrap()
        .unwrap();
    let barrier = std::sync::Barrier::new(2);
    std::thread::scope(|s| {
        s.spawn(|| {
            barrier.wait();
            db.finish_worker_job(&worker(), &j, t(110), &[]).unwrap();
        });
        s.spawn(|| {
            barrier.wait();
            assert_eq!(
                second
                    .run_due_deadlines(&worker(), "P1", t(110), 16)
                    .unwrap(),
                1
            );
        });
    });
    drain(&mut db, "P1", 111);
    assert!(worker_runner::review_stub_once(&mut db, &svc(), "stub", || t(112)).unwrap());
    assert_eq!(num(&c, "SELECT COUNT(*) FROM semantic_reviews"), 1);
    assert_eq!(num(&c, "SELECT COUNT(*) FROM semantic_results"), 1);
}
#[test]
fn tony_explicit_twin_with_queue_enabled_pass_zero_fail_one_and_no_inference() {
    for status in [BuildStatus::Passed, BuildStatus::Failed] {
        let (dir, mut db, c) = lab();
        db.enable_reviews("P1", "alice", t(0)).unwrap();
        event(
            &mut db,
            "P1",
            "G",
            1,
            1,
            Payload::Goal {
                deadline: t(1300),
                note: "other".into(),
                candidates: vec!["installer".into(), "other".into()],
                required_artifact: Some("installer".into()),
            },
        );
        event(
            &mut db,
            "P1",
            "other",
            1,
            1,
            Payload::Build {
                status: BuildStatus::Passed,
            },
        );
        build(&mut db, "P1", 42, BuildStatus::Failed, 2);
        drain(&mut db, "P1", 3);
        build(&mut db, "P1", 43, status, 4);
        build(&mut db, "P1", 43, status, 5);
        drain(&mut db, "P1", 6);
        drop(db);
        let mut db = DataStore::open(dir.path().join("lab.db")).unwrap();
        for n in [110, 111] {
            db.run_due_deadlines(&worker(), "P1", t(n), 16).unwrap();
            db.publish_local_inbox(&worker(), "P1", t(n), 16).unwrap();
            assert!(!worker_runner::review_stub_once(&mut db, &svc(), "stub", || t(n)).unwrap());
        }
        let expected = i64::from(status == BuildStatus::Failed);
        assert_eq!(
            num(&c, "SELECT count(*) FROM worker_outbox WHERE kind='alert'"),
            expected
        );
        assert_eq!(num(&c, "SELECT count(*) FROM local_inbox"), expected);
        assert_eq!(num(&c, "SELECT count(*) FROM semantic_reviews"), 0);
        assert_eq!(
            num(
                &c,
                "SELECT count(*) FROM worker_incidents WHERE latest_revision=43"
            ),
            expected
        );
    }
}
#[test]
fn project_restriction_applies_to_claim_preflight_commit_and_commands() {
    let (_dir, mut db, c) = lab();
    pending(&mut db);
    db.enable_reviews("P2", "alice", t(0)).unwrap();
    goal(&mut db, "P2", "G", 1, 1);
    build(&mut db, "P2", 43, BuildStatus::Failed, 2);
    drain(&mut db, "P2", 3);
    let p2 = Scope::new(authority::SERVICE, [], ["P2"]);
    let p1 = Scope::new(authority::SERVICE, [], ["P1"]);
    let j = db.claim_review(&p2, "slot", || t(5)).unwrap().unwrap();
    assert_eq!(j.project(), "P2");
    assert!(matches!(
        db.review_input(&p1, &j, || t(6)),
        Err(StoreError::Forbidden)
    ));
    assert!(matches!(
        db.complete_review(&p1, &j, j.request_id(), VALID, 2, || t(6)),
        Err(StoreError::Forbidden)
    ));
    assert!(matches!(
        db.cancel_review(&owner(), "P1", j.id(), 2, "user_request", "k", t(6)),
        Err(StoreError::NotFound)
    ));
    assert!(matches!(
        db.retry_review(&owner(), "P2", j.id(), 2, 0, "k", t(6)),
        Err(StoreError::Forbidden)
    ));
    assert!(finish(&mut db, &j, 7));
    assert_eq!(
        num(
            &c,
            "SELECT count(*) FROM semantic_reviews WHERE project_id='P1' AND status='pending'"
        ),
        1
    );
}

#[test]
fn mixed_runtime_scope_never_claims_or_completes_other_modes() {
    let (_dir, mut db, c) = lab();
    db.enable_reviews("P1", "alice", t(0)).unwrap();
    db.enable_reviews_with_runtime("P2", "alice", t(0), authority::ReviewMode::Fake)
        .unwrap();
    for p in ["P1", "P2"] {
        goal(&mut db, p, "G", 1, 1);
        build(&mut db, p, 1, BuildStatus::Failed, 2);
        drain(&mut db, p, 3);
    }
    assert!(worker_runner::review_stub_once(&mut db, &svc(), "stub", || t(4)).unwrap());
    assert!(!worker_runner::review_stub_once(&mut db, &svc(), "stub", || t(5)).unwrap());
    assert_eq!(
        field(
            &c,
            "SELECT status FROM semantic_reviews WHERE project_id='P2'"
        ),
        "pending"
    );
    assert_eq!(num(&c, "SELECT count(*) FROM review_request_ledger"), 1);
    let j = db
        .claim_review(&svc(), "trusted-test", || t(6))
        .unwrap()
        .unwrap();
    assert!(matches!(
        db.complete_review(&svc(), &j, j.request_id(), VALID, 1, || t(7)),
        Err(StoreError::Forbidden)
    ));
    assert_eq!(num(&c, "SELECT count(*) FROM semantic_results"), 1);
}
