use chrono::{DateTime, Utc};
use rusqlite::Connection;
use vision_backend::worker::{FanoutResult, FinishResult};
use vision_backend::*;
fn t(n: i64) -> DateTime<Utc> {
    DateTime::from_timestamp(1798500000 + n, 0).unwrap()
}
fn owner() -> Scope {
    Scope::new("owner", ["ci", "tasks"], ["P1"]).with_inbox_ack()
}
fn setup(s: &mut DataStore) {
    s.register_source("ci", "CI").unwrap();
    s.register_source("tasks", "Tasks").unwrap();
    s.map_project("ci", "lab", "P1", Kind::Build).unwrap();
    s.map_project("tasks", "lab", "P1", Kind::Goal).unwrap();
}
fn goal(s: &mut DataStore, id: &str, revision: u64, artifact: &str, n: i64) {
    s.ingest(
        &owner(),
        &EventInput {
            source_id: "tasks".into(),
            event_id: format!("{id}-{revision}"),
            project_ref: "lab".into(),
            entity_id: id.into(),
            revision,
            occurred_at: t(n),
            payload: Payload::Goal {
                deadline: t(600),
                note: "Demo".into(),
                candidates: vec![artifact.into()],
                required_artifact: Some(artifact.into()),
            },
        },
        t(n),
    )
    .unwrap();
}
fn build(s: &mut DataStore, artifact: &str, rev: u64, status: BuildStatus, n: i64) {
    s.ingest(
        &owner(),
        &EventInput {
            source_id: "ci".into(),
            event_id: format!("{artifact}-{rev}"),
            project_ref: "lab".into(),
            entity_id: artifact.into(),
            revision: rev,
            occurred_at: t(rev as i64),
            payload: Payload::Build { status },
        },
        t(n),
    )
    .unwrap();
}
fn drain(s: &mut DataStore, n: i64) {
    for _ in 0..512 {
        if let Some(j) = s.claim_worker_job(&owner(), "P1", t(n), 10).unwrap() {
            assert_ne!(
                s.finish_worker_job(&owner(), &j, t(n), &[]).unwrap(),
                FinishResult::LostLease
            );
            continue;
        }
        if let Some(f) = s.claim_fanout_batch(&owner(), "P1", t(n), 10).unwrap() {
            assert!(matches!(
                s.advance_fanout_batch(&owner(), &f, t(n)).unwrap(),
                FanoutResult::Advanced { .. }
            ));
            continue;
        }
        return;
    }
    panic!("did not drain");
}
fn publish(s: &mut DataStore, n: i64) {
    for _ in 0..16 {
        if s.publish_local_inbox(&owner(), "P1", t(n), 64).unwrap() == 0 {
            return;
        }
    }
    panic!("publisher did not drain");
}
#[test]
fn n3_late_pass_unpublished_replaces_episode() {
    let d = tempfile::tempdir().unwrap();
    let path = d.path().join("n3.db");
    let mut s = DataStore::open(&path).unwrap();
    setup(&mut s);
    goal(&mut s, "G", 1, "A", 0);
    drain(&mut s, 1);
    build(&mut s, "A", 1, BuildStatus::Failed, 2);
    drain(&mut s, 3);
    build(&mut s, "A", 3, BuildStatus::Failed, 4);
    drain(&mut s, 5);
    drop(s);
    let mut s = DataStore::open(&path).unwrap();
    build(&mut s, "A", 2, BuildStatus::Passed, 6);
    drain(&mut s, 7);
    publish(&mut s, 8);
    drop(s);
    let mut s = DataStore::open(&path).unwrap();
    drain(&mut s, 9);
    publish(&mut s, 9);
    let raw = Connection::open(&path).unwrap();
    let episodes = raw
        .prepare("SELECT start_revision,latest_revision,state FROM worker_incidents ORDER BY id")
        .unwrap()
        .query_map([], |r| {
            Ok((
                r.get::<_, i64>(0)?,
                r.get::<_, i64>(1)?,
                r.get::<_, String>(2)?,
            ))
        })
        .unwrap()
        .collect::<Result<Vec<_>, _>>()
        .unwrap();
    assert_eq!(
        episodes,
        vec![(1, 2, "resolved".into()), (3, 3, "active".into())]
    );
    let receipts = raw
        .prepare("SELECT outcome FROM local_delivery_receipts ORDER BY outbox_id")
        .unwrap()
        .query_map([], |r| r.get::<_, String>(0))
        .unwrap()
        .collect::<Result<Vec<_>, _>>()
        .unwrap();
    assert_eq!(receipts, vec!["suppressed", "suppressed", "published"]);
    let cards = s.local_inbox_page(&owner(), "P1", 0, 50).unwrap();
    assert_eq!(cards.len(), 1);
    assert_eq!(cards[0].live_state, "active");
}
#[test]
fn n3_preserves_already_published_current_failure() {
    let d = tempfile::tempdir().unwrap();
    let path = d.path().join("n3-published.db");
    let mut s = DataStore::open(&path).unwrap();
    setup(&mut s);
    goal(&mut s, "G", 1, "A", 0);
    drain(&mut s, 1);
    build(&mut s, "A", 1, BuildStatus::Failed, 2);
    drain(&mut s, 3);
    build(&mut s, "A", 3, BuildStatus::Failed, 4);
    drain(&mut s, 5);
    publish(&mut s, 5);
    let old = s
        .local_inbox_page(&owner(), "P1", 0, 50)
        .unwrap()
        .pop()
        .unwrap();
    s.acknowledge_local_inbox(&owner(), "P1", old.incident_id, old.outbox_id, t(5))
        .unwrap();
    build(&mut s, "A", 2, BuildStatus::Passed, 6);
    drain(&mut s, 7);
    publish(&mut s, 8);
    drop(s);
    let s = DataStore::open(&path).unwrap();
    let cards = s.local_inbox_page(&owner(), "P1", 0, 50).unwrap();
    assert_eq!(cards.len(), 1);
    assert_eq!(cards[0].incident_id, old.incident_id);
    assert_eq!(cards[0].outbox_id, old.outbox_id);
    assert!(cards[0].opened_at.is_some());
    let raw = Connection::open(&path).unwrap();
    let start: i64 = raw
        .query_row(
            "SELECT start_revision FROM worker_incidents WHERE id=?1",
            [old.incident_id],
            |r| r.get(0),
        )
        .unwrap();
    assert_eq!(start, 3);
}
#[test]
fn n3_recovery_published_before_boundary_opens_new_card() {
    let d = tempfile::tempdir().unwrap();
    let path = d.path().join("n3-old.db");
    let mut s = DataStore::open(&path).unwrap();
    setup(&mut s);
    goal(&mut s, "G", 1, "A", 0);
    drain(&mut s, 1);
    build(&mut s, "A", 1, BuildStatus::Failed, 2);
    drain(&mut s, 3);
    publish(&mut s, 3);
    build(&mut s, "A", 3, BuildStatus::Failed, 4);
    drain(&mut s, 5);
    build(&mut s, "A", 2, BuildStatus::Passed, 6);
    drain(&mut s, 7);
    publish(&mut s, 8);
    let cards = s.local_inbox_page(&owner(), "P1", 0, 50).unwrap();
    assert_eq!(cards.len(), 2);
    assert_eq!(cards[0].published_kind, "resolved");
    assert_eq!(cards[1].published_kind, "alert");
}
#[test]
fn c15_65_goals_does_not_poison_worker() {
    let d = tempfile::tempdir().unwrap();
    let path = d.path().join("fanout.db");
    let mut s = DataStore::open(&path).unwrap();
    setup(&mut s);
    for i in 0..65 {
        goal(&mut s, &format!("G{i:03}"), 1, "A", 0);
    }
    drain(&mut s, 1);
    build(&mut s, "A", 1, BuildStatus::Failed, 2);
    goal(&mut s, "Healthy", 1, "B", 2);
    drain(&mut s, 3);
    publish(&mut s, 4);
    let raw = Connection::open(&path).unwrap();
    let n:i64=raw.query_row("SELECT COUNT(DISTINCT goal_id) FROM worker_incidents WHERE artifact='A' AND state='active'",[],|r|r.get(0)).unwrap();
    assert_eq!(n, 65);
    let pending: i64 = raw
        .query_row(
            "SELECT COUNT(*) FROM evaluation_jobs WHERE status!='succeeded'",
            [],
            |r| r.get(0),
        )
        .unwrap();
    assert_eq!(pending, 0);
}

#[test]
fn c15_64_is_ordinary_and_128_is_checkpointed_with_fairness() {
    for count in [64, 128] {
        let d = tempfile::tempdir().unwrap();
        let path = d.path().join("large.db");
        let mut a = DataStore::open(&path).unwrap();
        setup(&mut a);
        for i in 0..count {
            goal(&mut a, &format!("G{i:03}"), 1, "A", 0);
        }
        drain(&mut a, 1);
        build(&mut a, "A", 1, BuildStatus::Failed, 2);
        goal(&mut a, "Healthy", 1, "B", 2);
        let j = a
            .claim_worker_job(&owner(), "P1", t(3), 10)
            .unwrap()
            .unwrap();
        if count == 64 {
            assert_eq!(j.goals().len(), 64);
            assert_eq!(
                a.finish_worker_job(&owner(), &j, t(3), &[]).unwrap(),
                FinishResult::Committed
            );
            drain(&mut a, 3);
        } else {
            // Healthy ordinary work passes before the parent finishes its continuation.
            assert_eq!(j.goals()[0].goal.entity_id, "Healthy");
            a.finish_worker_job(&owner(), &j, t(3), &[]).unwrap();
            let raw = Connection::open(&path).unwrap();
            let status: String = raw
                .query_row("SELECT status FROM worker_fanout", [], |r| r.get(0))
                .unwrap();
            assert_eq!(status, "pending");
            let first = a
                .claim_fanout_batch(&owner(), "P1", t(3), 10)
                .unwrap()
                .unwrap();
            let mut b = DataStore::open(&path).unwrap();
            assert!(
                b.claim_fanout_batch(&owner(), "P1", t(3), 10)
                    .unwrap()
                    .is_none()
            );
            assert_eq!(
                a.advance_fanout_batch(&owner(), &first, t(3)).unwrap(),
                FanoutResult::Advanced {
                    processed: 64,
                    done: false
                }
            );
            let (cursor,total):(String,i64)=raw.query_row("SELECT after_goal_id,(SELECT COUNT(*) FROM worker_fanout_items) FROM worker_fanout",[],|r|Ok((r.get(0)?,r.get(1)?))).unwrap();
            assert_eq!(cursor, "G063");
            assert_eq!(total, 64);
            drop(a);
            drop(b);
            let mut restarted = DataStore::open(&path).unwrap();
            let second = restarted
                .claim_fanout_batch(&owner(), "P1", t(4), 10)
                .unwrap()
                .unwrap();
            assert_eq!(
                restarted
                    .advance_fanout_batch(&owner(), &first, t(4))
                    .unwrap(),
                FanoutResult::LostLease
            );
            assert_eq!(
                restarted
                    .advance_fanout_batch(&owner(), &second, t(4))
                    .unwrap(),
                FanoutResult::Advanced {
                    processed: 64,
                    done: true
                }
            );
            let (items, batches): (i64, i64) = raw
                .query_row(
                    "SELECT (SELECT COUNT(*) FROM worker_fanout_items),batch_no FROM worker_fanout",
                    [],
                    |r| Ok((r.get(0)?, r.get(1)?)),
                )
                .unwrap();
            assert_eq!((items, batches), (128, 2));
            let ids = raw
                .prepare("SELECT goal_id FROM worker_fanout_items ORDER BY goal_id")
                .unwrap()
                .query_map([], |r| r.get::<_, String>(0))
                .unwrap()
                .collect::<Result<Vec<_>, _>>()
                .unwrap();
            assert_eq!(
                ids,
                (0..128).map(|i| format!("G{i:03}")).collect::<Vec<_>>()
            );
            a = restarted;
        }
        publish(&mut a, 5);
        let raw = Connection::open(&path).unwrap();
        let active: i64 = raw
            .query_row(
                "SELECT COUNT(*) FROM worker_incidents WHERE state='active'",
                [],
                |r| r.get(0),
            )
            .unwrap();
        assert_eq!(active, count);
        let fanouts: i64 = raw
            .query_row("SELECT COUNT(*) FROM worker_fanout", [], |r| r.get(0))
            .unwrap();
        assert_eq!(fanouts, if count == 64 { 0 } else { 1 });
        let pending: i64 = raw
            .query_row(
                "SELECT COUNT(*) FROM evaluation_jobs WHERE status!='succeeded'",
                [],
                |r| r.get(0),
            )
            .unwrap();
        assert_eq!(pending, 0);
    }
}

#[test]
fn c15_membership_frozen_even_same_timestamp_and_scope_refresh() {
    let d = tempfile::tempdir().unwrap();
    let path = d.path().join("membership.db");
    let mut a = DataStore::open(&path).unwrap();
    setup(&mut a);
    for i in 0..65 {
        goal(&mut a, &format!("G{i:03}"), 1, "A", 0)
    }
    drain(&mut a, 1);
    build(&mut a, "A", 1, BuildStatus::Failed, 2);
    assert!(
        a.claim_worker_job(&owner(), "P1", t(3), 10)
            .unwrap()
            .is_none()
    );
    let first = a
        .claim_fanout_batch(&owner(), "P1", t(3), 10)
        .unwrap()
        .unwrap();
    assert_eq!(
        a.advance_fanout_batch(&owner(), &first, t(3)).unwrap(),
        FanoutResult::Advanced {
            processed: 64,
            done: false
        }
    );
    // Same observation timestamp as the frozen cutoff, but a higher job id.
    goal(&mut a, "G064", 2, "B", 3);
    goal(&mut a, "New", 1, "A", 3);
    let second = a
        .claim_fanout_batch(&owner(), "P1", t(4), 10)
        .unwrap()
        .unwrap();
    assert_eq!(
        a.advance_fanout_batch(&owner(), &second, t(4)).unwrap(),
        FanoutResult::Advanced {
            processed: 1,
            done: true
        }
    );
    let raw = Connection::open(&path).unwrap();
    let outcome: String = raw
        .query_row(
            "SELECT outcome FROM worker_fanout_items WHERE goal_id='G064'",
            [],
            |r| r.get(0),
        )
        .unwrap();
    assert_eq!(outcome, "out_of_scope");
    let new: i64 = raw
        .query_row(
            "SELECT COUNT(*) FROM worker_fanout_items WHERE goal_id='New'",
            [],
            |r| r.get(0),
        )
        .unwrap();
    assert_eq!(new, 0);
    drain(&mut a, 5);
    publish(&mut a, 6);
    let ids = raw
        .prepare("SELECT goal_id FROM worker_incidents WHERE state='active' ORDER BY goal_id")
        .unwrap()
        .query_map([], |r| r.get::<_, String>(0))
        .unwrap()
        .collect::<Result<Vec<_>, _>>()
        .unwrap();
    assert_eq!(ids.len(), 65);
    assert!(ids.contains(&"New".into()));
    assert!(!ids.contains(&"G064".into()));
}

#[test]
fn c15_atomic_page_failure_and_expiry_fences_restart() {
    let d = tempfile::tempdir().unwrap();
    let path = d.path().join("rollback.db");
    let mut a = DataStore::open(&path).unwrap();
    setup(&mut a);
    for i in 0..65 {
        goal(&mut a, &format!("G{i:03}"), 1, "A", 0)
    }
    drain(&mut a, 1);
    build(&mut a, "A", 1, BuildStatus::Failed, 2);
    assert!(
        a.claim_worker_job(&owner(), "P1", t(3), 10)
            .unwrap()
            .is_none()
    );
    let old = a
        .claim_fanout_batch(&owner(), "P1", t(3), 5)
        .unwrap()
        .unwrap();
    let raw = Connection::open(&path).unwrap();
    raw.execute_batch("CREATE TRIGGER page_abort BEFORE INSERT ON worker_fanout_items WHEN NEW.goal_id='G032' BEGIN SELECT RAISE(ABORT,'fixture'); END;").unwrap();
    assert!(a.advance_fanout_batch(&owner(), &old, t(4)).is_err());
    let (items,incidents,cursor):(i64,i64,String)=raw.query_row("SELECT (SELECT COUNT(*) FROM worker_fanout_items),(SELECT COUNT(*) FROM worker_incidents),after_goal_id FROM worker_fanout",[],|r|Ok((r.get(0)?,r.get(1)?,r.get(2)?))).unwrap();
    assert_eq!((items, incidents, cursor), (0, 0, "".into()));
    raw.execute_batch("DROP TRIGGER page_abort;").unwrap();
    drop(a);
    let mut b = DataStore::open(&path).unwrap();
    assert!(
        b.claim_fanout_batch(&owner(), "P1", t(7), 5)
            .unwrap()
            .is_none()
    );
    let fresh = b
        .claim_fanout_batch(&owner(), "P1", t(8), 5)
        .unwrap()
        .unwrap();
    assert_eq!(
        b.advance_fanout_batch(&owner(), &old, t(8)).unwrap(),
        FanoutResult::LostLease
    );
    let denied = Scope::new("P2", [], ["P2"]);
    assert!(matches!(
        b.advance_fanout_batch(&denied, &fresh, t(8)),
        Err(StoreError::Forbidden)
    ));
    assert_eq!(
        b.advance_fanout_batch(&owner(), &fresh, t(8)).unwrap(),
        FanoutResult::Advanced {
            processed: 64,
            done: false
        }
    );
    drain(&mut b, 9);
    publish(&mut b, 10);
    let total: i64 = raw
        .query_row("SELECT COUNT(*) FROM worker_fanout_items", [], |r| r.get(0))
        .unwrap();
    assert_eq!(total, 65);
}

#[test]
fn n3_legacy_consumed_jobs_reconciled_without_new_event() {
    let d = tempfile::tempdir().unwrap();
    let path = d.path().join("legacy.db");
    let mut a = DataStore::open(&path).unwrap();
    setup(&mut a);
    goal(&mut a, "G", 1, "A", 0);
    drain(&mut a, 1);
    build(&mut a, "A", 1, BuildStatus::Failed, 2);
    drain(&mut a, 3);
    build(&mut a, "A", 3, BuildStatus::Failed, 4);
    drain(&mut a, 5);
    build(&mut a, "A", 2, BuildStatus::Passed, 6);
    // Reconstruct v4 on this disposable fixture only, removing v6 and v5 in FK order.
    drop(a);
    let raw = Connection::open(&path).unwrap();
    raw.execute_batch(
        "DROP TABLE review_schedule; DROP TABLE review_cancel_markers;
        DROP TABLE request_receipts; DROP TABLE workflow_audit; DROP TABLE semantic_results;
        DROP TABLE review_request_ledger; DROP TABLE semantic_reviews; DROP TABLE project_grants;
        DROP TABLE owner_bindings; DROP TABLE review_config;",
    )
    .unwrap();
    raw.execute_batch("UPDATE evaluation_jobs SET status='succeeded' WHERE status='pending'; DROP TABLE worker_fanout_retries; DROP TABLE worker_fanout_items; DROP TABLE worker_fanout; DROP TABLE worker_episode_reconciliations; DROP TABLE worker_job_faults; DROP TABLE worker_deadline_faults; DROP TABLE worker_episode_faults; PRAGMA user_version=4;").unwrap();
    drop(raw);
    let mut b = DataStore::open(&path).unwrap();
    assert!(
        b.claim_worker_job(&owner(), "P1", t(7), 10)
            .unwrap()
            .is_none()
    );
    assert_eq!(
        b.reconcile_active_episodes(&owner(), "P1", t(7), 16)
            .unwrap(),
        1
    );
    publish(&mut b, 8);
    assert_eq!(
        b.reconcile_active_episodes(&owner(), "P1", t(9), 16)
            .unwrap(),
        0
    );
    let raw = Connection::open(&path).unwrap();
    let version: i64 = raw
        .query_row("PRAGMA user_version", [], |r| r.get(0))
        .unwrap();
    assert_eq!(version, 8);
    assert_eq!(b.counts().unwrap(), (4, 4));
    let cards = b.local_inbox_page(&owner(), "P1", 0, 50).unwrap();
    assert_eq!(cards.len(), 1);
    assert_eq!(cards[0].live_state, "active");
    let audit: i64 = raw
        .query_row(
            "SELECT COUNT(*) FROM worker_episode_reconciliations",
            [],
            |r| r.get(0),
        )
        .unwrap();
    assert_eq!(audit, 1);
}

#[test]
fn migrations_v2_v4_are_atomic_and_reopen() {
    for version in [2, 4] {
        let d = tempfile::tempdir().unwrap();
        let path = d.path().join("upgrade.db");
        let raw = Connection::open(&path).unwrap();
        raw.execute_batch(include_str!("../migrations/001_init.sql"))
            .unwrap();
        raw.execute_batch(include_str!("../migrations/002_worker.sql"))
            .unwrap();
        if version == 4 {
            raw.execute_batch(include_str!("../migrations/003_scheduler.sql"))
                .unwrap();
            raw.execute_batch(include_str!("../migrations/004_local_inbox.sql"))
                .unwrap();
        }
        raw.execute_batch("INSERT INTO sources VALUES('ci','CI'); INSERT INTO projects VALUES('P1'); INSERT INTO source_mappings VALUES('ci','lab','P1','build'); INSERT INTO events VALUES('ci','e1','lab','P1','build','A',1,'2026-01-01T00:00:00.000000Z','2026-01-01T00:00:00.000000Z','{\"kind\":\"build\",\"status\":\"failed\"}'); INSERT INTO evaluation_jobs(source_id,event_id,created_at) VALUES('ci','e1','2026-01-01T00:00:00.000000Z');").unwrap();
        // Force a failure after the migration's first tables have been created.
        raw.execute_batch("CREATE TABLE worker_job_faults(dummy INTEGER);")
            .unwrap();
        drop(raw);
        assert!(DataStore::open(&path).is_err());
        let raw = Connection::open(&path).unwrap();
        let v: i64 = raw
            .query_row("PRAGMA user_version", [], |r| r.get(0))
            .unwrap();
        assert_eq!(v, version);
        let exists: i64 = raw
            .query_row(
                "SELECT COUNT(*) FROM sqlite_master WHERE name='worker_fanout'",
                [],
                |r| r.get(0),
            )
            .unwrap();
        assert_eq!(exists, 0);
        raw.execute_batch("DROP TABLE worker_job_faults;").unwrap();
        drop(raw);
        let mut upgraded = DataStore::open(&path).unwrap();
        assert_eq!(upgraded.counts().unwrap(), (1, 1));
        drain(&mut upgraded, 1);
        drop(upgraded);
        let reopened = DataStore::open(&path).unwrap();
        assert_eq!(reopened.counts().unwrap(), (1, 1));
        let raw = Connection::open(&path).unwrap();
        let v: i64 = raw
            .query_row("PRAGMA user_version", [], |r| r.get(0))
            .unwrap();
        assert_eq!(v, 8);
    }
}

#[test]
fn poison_job_does_not_block_healthy_and_is_not_marked_success() {
    let d = tempfile::tempdir().unwrap();
    let path = d.path().join("poison.db");
    let mut a = DataStore::open(&path).unwrap();
    setup(&mut a);
    goal(&mut a, "Poison", 1, "A", 0);
    goal(&mut a, "Healthy", 1, "B", 0);
    let raw = Connection::open(&path).unwrap();
    raw.execute("UPDATE events SET payload='{\"kind\":\"goal\",\"deadline\":\"malformed\"}' WHERE entity_id='Poison'",[]).unwrap();
    let j = a
        .claim_worker_job(&owner(), "P1", t(1), 10)
        .unwrap()
        .unwrap();
    assert_eq!(j.goals()[0].goal.entity_id, "Healthy");
    a.finish_worker_job(&owner(), &j, t(1), &[]).unwrap();
    for n in [31, 61] {
        assert!(
            a.claim_worker_job(&owner(), "P1", t(n), 10)
                .unwrap()
                .is_none()
        );
    }
    let (status,attempts):(String,i64)=raw.query_row("SELECT status,attempts FROM evaluation_jobs j JOIN events e USING(source_id,event_id) WHERE e.entity_id='Poison'",[],|r|Ok((r.get(0)?,r.get(1)?))).unwrap();
    assert_eq!((status, attempts), ("failed".into(), 3));
    let count: i64 = raw
        .query_row("SELECT COUNT(*) FROM worker_job_faults", [], |r| r.get(0))
        .unwrap();
    assert_eq!(count, 3);
}

#[test]
fn poison_timer_isolated_without_claiming_it_completed() {
    let d = tempfile::tempdir().unwrap();
    let path = d.path().join("timer-poison.db");
    let mut a = DataStore::open(&path).unwrap();
    setup(&mut a);
    goal(&mut a, "Poison", 1, "A", 0);
    goal(&mut a, "Healthy", 1, "B", 0);
    let raw = Connection::open(&path).unwrap();
    raw.execute("UPDATE events SET payload='{\"kind\":\"goal\",\"deadline\":\"malformed\"}' WHERE entity_id='Poison'",[]).unwrap();
    assert_eq!(a.run_due_deadlines(&owner(), "P1", t(1), 16).unwrap(), 1);
    for n in [31, 61, 91] {
        assert_eq!(a.run_due_deadlines(&owner(), "P1", t(n), 16).unwrap(), 0);
    }
    let record:(i64,Option<String>)=raw.query_row("SELECT f.failures,d.evaluated_at FROM worker_deadline_faults f JOIN worker_deadlines d USING(job_id)",[],|r|Ok((r.get(0)?,r.get(1)?))).unwrap();
    assert_eq!(record, (3, None));
    assert_eq!(
        raw.query_row(
            "SELECT COUNT(*) FROM worker_deadlines WHERE evaluated_at IS NOT NULL",
            [],
            |r| r.get::<_, i64>(0)
        )
        .unwrap(),
        1
    );
}

#[test]
fn n3_missing_receipt_proof_is_degraded_not_a_duplicate_alert() {
    let d = tempfile::tempdir().unwrap();
    let path = d.path().join("bad-proof.db");
    let mut a = DataStore::open(&path).unwrap();
    setup(&mut a);
    goal(&mut a, "G", 1, "A", 0);
    drain(&mut a, 1);
    build(&mut a, "A", 1, BuildStatus::Failed, 2);
    drain(&mut a, 3);
    build(&mut a, "A", 3, BuildStatus::Failed, 4);
    drain(&mut a, 5);
    publish(&mut a, 5);
    let raw = Connection::open(&path).unwrap();
    raw.execute("UPDATE local_delivery_receipts SET evidence='{}'", [])
        .unwrap();
    build(&mut a, "A", 2, BuildStatus::Passed, 6);
    let j = a
        .claim_worker_job(&owner(), "P1", t(7), 10)
        .unwrap()
        .unwrap();
    assert_eq!(
        a.finish_worker_job(&owner(), &j, t(7), &[]).unwrap(),
        FinishResult::DeferredFault
    );
    assert_eq!(
        a.reconcile_active_episodes(&owner(), "P1", t(7), 16)
            .unwrap(),
        0
    );
    goal(&mut a, "Healthy", 1, "B", 8);
    build(&mut a, "B", 1, BuildStatus::Failed, 9);
    drain(&mut a, 10);
    publish(&mut a, 10);
    let n: i64 = raw
        .query_row(
            "SELECT COUNT(*) FROM worker_incidents WHERE goal_id='G'",
            [],
            |r| r.get(0),
        )
        .unwrap();
    assert_eq!(n, 1);
    assert_eq!(
        raw.query_row(
            "SELECT COUNT(*) FROM worker_episode_faults WHERE resolved_at IS NULL",
            [],
            |r| r.get::<_, i64>(0)
        )
        .unwrap(),
        1
    );
    let cards = a.local_inbox_page(&owner(), "P1", 0, 50).unwrap();
    assert_eq!(cards.len(), 2);
    assert!(cards.iter().any(|c| c.goal_id == "Healthy"));
}

#[test]
fn n3_multiple_late_passes_keep_only_final_episode_visible() {
    let d = tempfile::tempdir().unwrap();
    let path = d.path().join("multiple.db");
    let mut a = DataStore::open(&path).unwrap();
    setup(&mut a);
    goal(&mut a, "G", 1, "A", 0);
    drain(&mut a, 1);
    for (rev, n, status) in [
        (1, 2, BuildStatus::Failed),
        (3, 4, BuildStatus::Failed),
        (7, 8, BuildStatus::Failed),
        (6, 9, BuildStatus::Failed),
        (2, 10, BuildStatus::Passed),
        (5, 11, BuildStatus::Passed),
    ] {
        build(&mut a, "A", rev, status, n);
        drain(&mut a, n);
    }
    drop(a);
    let mut a = DataStore::open(&path).unwrap();
    publish(&mut a, 12);
    let cards = a.local_inbox_page(&owner(), "P1", 0, 50).unwrap();
    assert_eq!(cards.len(), 1);
    let raw = Connection::open(&path).unwrap();
    let active: (i64, i64) = raw
        .query_row(
            "SELECT start_revision,latest_revision FROM worker_incidents WHERE state='active'",
            [],
            |r| Ok((r.get(0)?, r.get(1)?)),
        )
        .unwrap();
    assert_eq!(active, (6, 7));
    assert_eq!(
        raw.query_row(
            "SELECT COUNT(*) FROM local_delivery_receipts WHERE outcome='published'",
            [],
            |r| r.get::<_, i64>(0)
        )
        .unwrap(),
        1
    );
    goal(&mut a, "G", 2, "B", 13);
    drain(&mut a, 14);
    publish(&mut a, 15);
    assert_eq!(
        raw.query_row(
            "SELECT COUNT(*) FROM worker_incidents WHERE state='active'",
            [],
            |r| r.get::<_, i64>(0)
        )
        .unwrap(),
        0
    );
}

#[test]
fn c15_new_pass_between_pages_prevents_stale_delivery() {
    let d = tempfile::tempdir().unwrap();
    let path = d.path().join("pass-mid-page.db");
    let mut a = DataStore::open(&path).unwrap();
    setup(&mut a);
    for i in 0..65 {
        goal(&mut a, &format!("G{i:03}"), 1, "A", 0)
    }
    drain(&mut a, 1);
    build(&mut a, "A", 1, BuildStatus::Failed, 2);
    assert!(
        a.claim_worker_job(&owner(), "P1", t(3), 10)
            .unwrap()
            .is_none()
    );
    let first = a
        .claim_fanout_batch(&owner(), "P1", t(3), 10)
        .unwrap()
        .unwrap();
    assert_eq!(
        a.advance_fanout_batch(&owner(), &first, t(3)).unwrap(),
        FanoutResult::Advanced {
            processed: 64,
            done: false
        }
    );
    build(&mut a, "A", 2, BuildStatus::Passed, 4);
    drain(&mut a, 5);
    publish(&mut a, 6);
    let raw = Connection::open(&path).unwrap();
    assert_eq!(
        raw.query_row(
            "SELECT COUNT(*) FROM worker_incidents WHERE state='active'",
            [],
            |r| r.get::<_, i64>(0)
        )
        .unwrap(),
        0
    );
    assert!(
        a.local_inbox_page(&owner(), "P1", 0, 50)
            .unwrap()
            .is_empty()
    );
    assert_eq!(
        raw.query_row("SELECT COUNT(*) FROM worker_fanout_items", [], |r| r
            .get::<_, i64>(0))
            .unwrap(),
        130
    );
}

#[test]
fn c17_busy_does_not_skip_checkpoint_or_claim_success() {
    let d = tempfile::tempdir().unwrap();
    let path = d.path().join("busy.db");
    let mut a = DataStore::open(&path).unwrap();
    setup(&mut a);
    for i in 0..65 {
        goal(&mut a, &format!("G{i:03}"), 1, "A", 0)
    }
    drain(&mut a, 1);
    build(&mut a, "A", 1, BuildStatus::Failed, 2);
    assert!(
        a.claim_worker_job(&owner(), "P1", t(3), 10)
            .unwrap()
            .is_none()
    );
    let lease = a
        .claim_fanout_batch(&owner(), "P1", t(3), 30)
        .unwrap()
        .unwrap();
    let raw = Connection::open(&path).unwrap();
    raw.execute_batch("BEGIN IMMEDIATE;").unwrap();
    assert!(matches!(
        a.advance_fanout_batch(&owner(), &lease, t(4)),
        Err(StoreError::Db(_))
    ));
    raw.execute_batch("ROLLBACK;").unwrap();
    assert_eq!(
        raw.query_row("SELECT COUNT(*) FROM worker_fanout_items", [], |r| r
            .get::<_, i64>(0))
            .unwrap(),
        0
    );
    assert_eq!(
        a.advance_fanout_batch(&owner(), &lease, t(10)).unwrap(),
        FanoutResult::Advanced {
            processed: 64,
            done: false
        }
    );
    drain(&mut a, 11);
    publish(&mut a, 12);
    assert_eq!(
        raw.query_row("SELECT COUNT(*) FROM worker_fanout_items", [], |r| r
            .get::<_, i64>(0))
            .unwrap(),
        65
    );
}

#[test]
fn c15_expiry_quarantine_then_explicit_retry_keeps_cursor() {
    let d = tempfile::tempdir().unwrap();
    let path = d.path().join("retry.db");
    let mut a = DataStore::open(&path).unwrap();
    setup(&mut a);
    for i in 0..65 {
        goal(&mut a, &format!("G{i:03}"), 1, "A", 0)
    }
    drain(&mut a, 1);
    build(&mut a, "A", 1, BuildStatus::Failed, 2);
    assert!(
        a.claim_worker_job(&owner(), "P1", t(3), 10)
            .unwrap()
            .is_none()
    );
    let first = a
        .claim_fanout_batch(&owner(), "P1", t(3), 5)
        .unwrap()
        .unwrap();
    assert_eq!(
        a.advance_fanout_batch(&owner(), &first, t(3)).unwrap(),
        FanoutResult::Advanced {
            processed: 64,
            done: false
        }
    );
    let mut old = None;
    for n in [4, 9, 14] {
        old = a.claim_fanout_batch(&owner(), "P1", t(n), 5).unwrap();
        assert!(old.is_some())
    }
    assert!(
        a.claim_fanout_batch(&owner(), "P1", t(19), 5)
            .unwrap()
            .is_none()
    );
    let raw = Connection::open(&path).unwrap();
    let (state,cursor,items):(String,String,i64)=raw.query_row("SELECT status,after_goal_id,(SELECT COUNT(*) FROM worker_fanout_items) FROM worker_fanout",[],|r|Ok((r.get(0)?,r.get(1)?,r.get(2)?))).unwrap();
    assert_eq!((state, cursor, items), ("failed".into(), "G063".into(), 64));
    assert!(a.worker_fault_summary(&owner(), "P1").unwrap().degraded());
    assert!(
        a.retry_quarantined_fanout(&owner(), "P1", first.job_id(), t(20))
            .unwrap()
    );
    assert!(
        !a.retry_quarantined_fanout(&owner(), "P1", first.job_id(), t(20))
            .unwrap()
    );
    let new = a
        .claim_fanout_batch(&owner(), "P1", t(20), 5)
        .unwrap()
        .unwrap();
    assert_eq!(
        a.advance_fanout_batch(&owner(), &old.unwrap(), t(20))
            .unwrap(),
        FanoutResult::LostLease
    );
    assert_eq!(
        a.advance_fanout_batch(&owner(), &new, t(20)).unwrap(),
        FanoutResult::Advanced {
            processed: 1,
            done: true
        }
    );
    assert!(!a.worker_fault_summary(&owner(), "P1").unwrap().degraded());
    assert_eq!(
        raw.query_row("SELECT COUNT(*) FROM worker_fanout_retries", [], |r| r
            .get::<_, i64>(0))
            .unwrap(),
        1
    );
    assert_eq!(
        raw.query_row("SELECT COUNT(*) FROM worker_fanout_items", [], |r| r
            .get::<_, i64>(0))
            .unwrap(),
        65
    );
}
