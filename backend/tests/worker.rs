use chrono::{DateTime, Utc};
use vision_backend::worker::*;
use vision_backend::*;
fn t(n: i64) -> DateTime<Utc> {
    DateTime::from_timestamp(1798500000 + n, 0).unwrap()
}
fn owner() -> Scope {
    Scope::new("owner", ["ci", "tasks"], ["P1"])
}
fn setup(s: &mut DataStore) {
    s.register_source("ci", "CI").unwrap();
    s.register_source("tasks", "tasks").unwrap();
    s.map_project("ci", "lab", "P1", Kind::Build).unwrap();
    s.map_project("tasks", "lab", "P1", Kind::Goal).unwrap();
}
fn goal(s: &mut DataStore, rev: u64, required: Option<&str>, n: i64) {
    s.ingest(
        &owner(),
        &EventInput {
            source_id: "tasks".into(),
            event_id: format!("g{rev}"),
            project_ref: "lab".into(),
            entity_id: "G".into(),
            revision: rev,
            occurred_at: t(n),
            payload: Payload::Goal {
                deadline: t(600),
                note: "Final demo".into(),
                candidates: vec!["A".into(), "B".into()],
                required_artifact: required.map(str::to_owned),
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
            event_id: format!("{artifact}{rev}"),
            project_ref: "lab".into(),
            entity_id: artifact.into(),
            revision: rev,
            occurred_at: t(n),
            payload: Payload::Build { status },
        },
        t(n),
    )
    .unwrap();
}
fn claim(s: &mut DataStore, n: i64) -> JobLease {
    s.claim_worker_job(&owner(), "P1", t(n), 10)
        .unwrap()
        .unwrap()
}
fn finish(s: &mut DataStore, j: &JobLease, n: i64) -> FinishResult {
    s.finish_worker_job(&owner(), j, t(n), &[]).unwrap()
}
#[test]
fn stale_then_fresh_once() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("s.db");
    let mut a = DataStore::open(&path).unwrap();
    setup(&mut a);
    goal(&mut a, 1, Some("A"), 0);
    let j = claim(&mut a, 1);
    assert_eq!(finish(&mut a, &j, 2), FinishResult::Committed);
    build(&mut a, "A", 42, BuildStatus::Failed, 3);
    let j = claim(&mut a, 4);
    let mut b = DataStore::open(&path).unwrap();
    build(&mut b, "A", 43, BuildStatus::Passed, 5);
    assert_eq!(finish(&mut a, &j, 6), FinishResult::Superseded);
    assert_eq!(a.worker_outbox(&owner(), "P1").unwrap().len(), 0);
    let j = claim(&mut b, 7);
    finish(&mut b, &j, 8);
    build(&mut b, "A", 44, BuildStatus::Failed, 9);
    let j = claim(&mut b, 10);
    assert_eq!(finish(&mut b, &j, 11), FinishResult::Committed);
    assert_eq!(finish(&mut a, &j, 12), FinishResult::LostLease);
    assert_eq!(a.worker_outbox(&owner(), "P1").unwrap().len(), 1);
}
#[test]
fn expiry_fences_old_attempt() {
    let mut s = DataStore::memory().unwrap();
    setup(&mut s);
    goal(&mut s, 1, Some("A"), 0);
    let old = claim(&mut s, 1);
    assert_eq!(finish(&mut s, &old, 11), FinishResult::LostLease);
    let fresh = claim(&mut s, 11);
    assert_eq!(finish(&mut s, &old, 12), FinishResult::LostLease);
    assert_eq!(finish(&mut s, &fresh, 12), FinishResult::Committed);
}
#[test]
fn retry_cap() {
    let mut s = DataStore::memory().unwrap();
    setup(&mut s);
    goal(&mut s, 1, Some("A"), 0);
    for n in [1, 11, 21] {
        claim(&mut s, n);
    }
    assert!(
        s.claim_worker_job(&owner(), "P1", t(31), 10)
            .unwrap()
            .is_none()
    );
    assert_eq!(s.worker_outbox(&owner(), "P1").unwrap().len(), 0);
}
#[test]
fn candidate_update_invalidates_snapshot() {
    let mut s = DataStore::memory().unwrap();
    setup(&mut s);
    goal(&mut s, 1, Some("A"), 0);
    let j = claim(&mut s, 1);
    build(&mut s, "B", 1, BuildStatus::Passed, 2);
    assert_eq!(finish(&mut s, &j, 3), FinishResult::Superseded);
    let j = claim(&mut s, 4);
    assert_eq!(finish(&mut s, &j, 5), FinishResult::Committed);
}
#[test]
fn old_card_resolves_without_duplicate() {
    let mut s = DataStore::memory().unwrap();
    setup(&mut s);
    goal(&mut s, 1, Some("A"), 0);
    let j = claim(&mut s, 1);
    finish(&mut s, &j, 2);
    for (rev, status, n) in [
        (1, BuildStatus::Failed, 3),
        (2, BuildStatus::Failed, 6),
        (3, BuildStatus::Passed, 9),
    ] {
        build(&mut s, "A", rev, status, n);
        let j = claim(&mut s, n + 1);
        finish(&mut s, &j, n + 2);
    }
    let entries = s.worker_outbox(&owner(), "P1").unwrap();
    assert_eq!(entries.iter().filter(|e| e.kind == "alert").count(), 1);
    let old = entries.iter().find(|e| e.kind == "alert").unwrap();
    s.record_worker_attempt(&owner(), old.id).unwrap();
    let card = s.open_worker_card(&owner(), old.id).unwrap();
    assert_eq!(card.state, "resolved");
    assert_eq!(
        s.worker_outbox(&owner(), "P1")
            .unwrap()
            .iter()
            .find(|e| e.id == old.id)
            .unwrap()
            .opened,
        true
    );
}
#[test]
fn ambiguous_model_never_authorizes_alert() {
    let mut s = DataStore::memory().unwrap();
    setup(&mut s);
    goal(&mut s, 1, None, 0);
    let j = claim(&mut s, 1);
    finish(&mut s, &j, 2);
    build(&mut s, "A", 1, BuildStatus::Failed, 3);
    let j = claim(&mut s, 4);
    let proposal = Proposal {
        goal_id: "G".into(),
        candidate: Some("A".into()),
    };
    assert_eq!(
        s.finish_worker_job(&owner(), &j, t(5), &[proposal])
            .unwrap(),
        FinishResult::Committed
    );
    assert_eq!(s.worker_outbox(&owner(), "P1").unwrap().len(), 0);
}
#[test]
fn scope_isolation() {
    let mut s = DataStore::memory().unwrap();
    setup(&mut s);
    goal(&mut s, 1, Some("A"), 0);
    let denied = Scope::new("guest", [], ["P2"]);
    assert!(matches!(
        s.claim_worker_job(&denied, "P1", t(1), 10),
        Err(StoreError::Forbidden)
    ));
    assert!(matches!(
        s.worker_outbox(&denied, "P1"),
        Err(StoreError::Forbidden)
    ));
    let j = claim(&mut s, 1);
    assert!(matches!(
        s.finish_worker_job(&denied, &j, t(2), &[]),
        Err(StoreError::Forbidden)
    ));
}
#[test]
fn two_connections_exclusive() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("s.db");
    let mut a = DataStore::open(&path).unwrap();
    setup(&mut a);
    goal(&mut a, 1, Some("A"), 0);
    let mut b = DataStore::open(&path).unwrap();
    let _j = claim(&mut a, 1);
    assert!(
        b.claim_worker_job(&owner(), "P1", t(2), 10)
            .unwrap()
            .is_none()
    );
}

#[test]
fn atomic_rollback_after_outbox_write() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("s.db");
    let mut a = DataStore::open(&path).unwrap();
    setup(&mut a);
    goal(&mut a, 1, Some("A"), 0);
    let j = claim(&mut a, 1);
    finish(&mut a, &j, 2);
    build(&mut a, "A", 1, BuildStatus::Failed, 3);
    let j = claim(&mut a, 4);
    let raw = rusqlite::Connection::open(&path).unwrap();
    raw.execute_batch("CREATE TRIGGER fail_commit BEFORE INSERT ON worker_decisions BEGIN SELECT RAISE(ABORT,'fault'); END;").unwrap();
    assert!(a.finish_worker_job(&owner(), &j, t(5), &[]).is_err());
    assert_eq!(a.worker_outbox(&owner(), "P1").unwrap().len(), 0);
    let n: i64 = raw
        .query_row("SELECT count(*) FROM worker_incidents", [], |r| r.get(0))
        .unwrap();
    assert_eq!(n, 0);
    raw.execute_batch("DROP TRIGGER fail_commit;").unwrap();
    drop(raw);
    drop(a);
    let mut b = DataStore::open(&path).unwrap();
    let fresh = claim(&mut b, 14);
    assert_eq!(finish(&mut b, &fresh, 15), FinishResult::Committed);
    assert_eq!(b.worker_outbox(&owner(), "P1").unwrap().len(), 1);
}
#[test]
fn migration_preserves_pending_v1() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("v1.db");
    {
        let raw = rusqlite::Connection::open(&path).unwrap();
        raw.execute_batch(include_str!("../migrations/001_init.sql"))
            .unwrap();
        raw.execute_batch("INSERT INTO sources VALUES('ci','CI'); INSERT INTO projects VALUES('P1'); INSERT INTO source_mappings VALUES('ci','lab','P1','build'); INSERT INTO events VALUES('ci','e1','lab','P1','build','A',1,'2026-01-01T00:00:00.000000Z','2026-01-01T00:00:00.000000Z','{\"kind\":\"build\",\"status\":\"failed\"}'); INSERT INTO evaluation_jobs(source_id,event_id,created_at) VALUES('ci','e1','2026-01-01T00:00:00.000000Z');").unwrap();
    }
    let mut s = DataStore::open(&path).unwrap();
    assert_eq!(s.counts().unwrap(), (1, 1));
    let j = claim(&mut s, 1);
    assert_eq!(finish(&mut s, &j, 2), FinishResult::Committed);
    let raw = rusqlite::Connection::open(&path).unwrap();
    let v: i64 = raw
        .query_row("PRAGMA user_version", [], |r| r.get(0))
        .unwrap();
    assert_eq!(v, 8);
}
#[test]
fn recovery_between_ticks_creates_new_episode() {
    let mut s = DataStore::memory().unwrap();
    setup(&mut s);
    goal(&mut s, 1, Some("A"), 0);
    let j = claim(&mut s, 1);
    finish(&mut s, &j, 2);
    build(&mut s, "A", 1, BuildStatus::Failed, 3);
    let j = claim(&mut s, 4);
    finish(&mut s, &j, 5);
    build(&mut s, "A", 2, BuildStatus::Passed, 6);
    build(&mut s, "A", 3, BuildStatus::Failed, 7);
    let j = claim(&mut s, 8);
    assert_eq!(finish(&mut s, &j, 9), FinishResult::Superseded);
    let j = claim(&mut s, 10);
    finish(&mut s, &j, 11);
    let entries = s.worker_outbox(&owner(), "P1").unwrap();
    assert_eq!(entries.iter().filter(|e| e.kind == "alert").count(), 2);
    assert_eq!(entries.iter().filter(|e| e.kind == "resolved").count(), 1);
}
#[test]
fn goal_revision_changes_during_inference() {
    let mut s = DataStore::memory().unwrap();
    setup(&mut s);
    goal(&mut s, 1, Some("A"), 0);
    let j = claim(&mut s, 1);
    finish(&mut s, &j, 2);
    build(&mut s, "A", 1, BuildStatus::Failed, 3);
    let j = claim(&mut s, 4);
    goal(&mut s, 2, Some("B"), 5);
    assert_eq!(finish(&mut s, &j, 6), FinishResult::Superseded);
    let j = claim(&mut s, 7);
    finish(&mut s, &j, 8);
    assert_eq!(s.worker_outbox(&owner(), "P1").unwrap().len(), 0);
}

use vision_backend::model_broker::{Model, Resources};
use vision_backend::worker_runner::{
    InferenceInput, RuntimeReply, WorkerBroker, WorkerRun, WorkerRuntime,
};
#[derive(Default)]
struct FakeRuntime {
    active: Option<(Model, u64)>,
    calls: Vec<Model>,
    load_count: usize,
    low: bool,
    bad_pid: bool,
}
impl WorkerRuntime for FakeRuntime {
    fn resources(&mut self) -> Result<Resources, String> {
        Ok(Resources {
            ram_free_mib: if self.low { 100 } else { 7000 },
            vram_free_mib: 3800,
            gpu_temp_c: 50,
            interactive_waiting: false,
        })
    }
    fn load(&mut self, m: Model) -> Result<u64, String> {
        assert!(self.active.is_none());
        self.load_count += 1;
        let pid = self.load_count as u64;
        self.active = Some((m, pid));
        Ok(pid)
    }
    fn infer(&mut self, m: Model, input: &InferenceInput) -> Result<RuntimeReply, String> {
        let (loaded, pid) = self.active.unwrap();
        assert_eq!(loaded, m);
        self.calls.push(m);
        Ok(RuntimeReply {
            model: m,
            pid: if self.bad_pid { 999 } else { pid },
            selected: input.candidates.first().cloned(),
        })
    }
    fn stop(&mut self) -> Result<Option<u64>, String> {
        Ok(self.active.take().map(|(_, pid)| pid))
    }
}
#[test]
fn broker_worker_avoids_gpu_for_explicit_mapping() {
    let mut s = DataStore::memory().unwrap();
    setup(&mut s);
    goal(&mut s, 1, Some("A"), 0);
    let mut w = WorkerBroker::new(FakeRuntime::default());
    let j = claim(&mut s, 1);
    assert!(matches!(
        w.process(&mut s, &owner(), &j, false, || t(2)).unwrap(),
        WorkerRun::Finished(FinishResult::Committed)
    ));
    build(&mut s, "A", 1, BuildStatus::Failed, 3);
    let j = claim(&mut s, 4);
    w.process(&mut s, &owner(), &j, false, || t(5)).unwrap();
    assert!(w.runtime().calls.is_empty());
    assert_eq!(s.worker_outbox(&owner(), "P1").unwrap().len(), 1);
}
#[test]
fn broker_worker_reviews_without_authorizing_unknown() {
    let mut s = DataStore::memory().unwrap();
    setup(&mut s);
    goal(&mut s, 1, None, 0);
    let j = claim(&mut s, 1);
    finish(&mut s, &j, 2);
    build(&mut s, "A", 1, BuildStatus::Failed, 3);
    let j = s
        .claim_worker_job(&owner(), "P1", t(4), 120)
        .unwrap()
        .unwrap();
    let mut w = WorkerBroker::new(FakeRuntime::default());
    assert!(matches!(
        w.process(&mut s, &owner(), &j, true, || t(5)).unwrap(),
        WorkerRun::Finished(FinishResult::Committed)
    ));
    assert_eq!(w.runtime().calls, vec![Model::Fast4B, Model::Review8B]);
    assert_eq!(s.worker_outbox(&owner(), "P1").unwrap().len(), 0);
    w.stop().unwrap();
    assert!(w.runtime().active.is_none());
}
#[test]
fn broker_worker_defers_when_resource_gate_blocks() {
    let mut s = DataStore::memory().unwrap();
    setup(&mut s);
    goal(&mut s, 1, None, 0);
    let j = claim(&mut s, 1);
    finish(&mut s, &j, 2);
    build(&mut s, "A", 1, BuildStatus::Failed, 3);
    let j = claim(&mut s, 4);
    let mut w = WorkerBroker::new(FakeRuntime {
        low: true,
        ..Default::default()
    });
    assert!(matches!(
        w.process(&mut s, &owner(), &j, false, || t(5)).unwrap(),
        WorkerRun::Deferred
    ));
    assert!(w.runtime().calls.is_empty());
    assert!(
        s.claim_worker_job(&owner(), "P1", t(6), 10)
            .unwrap()
            .is_none()
    );
}
#[test]
fn broker_worker_rejects_wrong_pid() {
    let mut s = DataStore::memory().unwrap();
    setup(&mut s);
    goal(&mut s, 1, None, 0);
    let j = claim(&mut s, 1);
    finish(&mut s, &j, 2);
    build(&mut s, "A", 1, BuildStatus::Failed, 3);
    let j = claim(&mut s, 4);
    let mut w = WorkerBroker::new(FakeRuntime {
        bad_pid: true,
        ..Default::default()
    });
    assert!(w.process(&mut s, &owner(), &j, false, || t(5)).is_err());
    assert_eq!(s.worker_outbox(&owner(), "P1").unwrap().len(), 0);
    assert!(w.stop().is_ok());
}
