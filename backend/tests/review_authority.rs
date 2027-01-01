use chrono::{DateTime, Utc};
use rusqlite::Connection;
use vision_backend::{authority::*, *};

fn t() -> DateTime<Utc> {
    DateTime::from_timestamp(1798500000, 0).unwrap()
}

fn mapped(db: &mut DataStore, project: &str) {
    for (source, kind) in [("tasks", Kind::Goal), ("ci", Kind::Build)] {
        db.register_source(source, source).unwrap();
        db.map_project(source, project, project, kind).unwrap();
    }
}

fn grant_reader(db: &mut DataStore, subject: &str) {
    for (capability, resource) in [
        ("review.read", "project"),
        ("source.process", "tasks"),
        ("source.process", "ci"),
    ] {
        db.set_review_grant("P1", subject, capability, resource, true, t())
            .unwrap();
    }
}

#[test]
fn explicit_binding_beats_default_and_disabled_override_never_falls_back() {
    let mut db = DataStore::memory().unwrap();
    mapped(&mut db, "P1");
    assert!(matches!(
        db.review_authority("P1", "G"),
        Err(StoreError::Forbidden)
    ));
    db.enable_reviews("P1", "alice", t()).unwrap();
    let initial = db.review_authority("P1", "G").unwrap();
    assert_eq!(initial.subject(), "alice");
    assert_eq!(initial.grants().len(), 6);
    assert!(initial.grants().windows(2).all(|w| w[0] < w[1]));
    db.bind_review_owner("P1", "G", "alice", true, t()).unwrap();
    let exact = db.review_authority("P1", "G").unwrap();
    assert!(exact.owner_epoch() > initial.owner_epoch());
    db.bind_review_owner("P1", "G", "bob", true, t()).unwrap();
    assert!(matches!(
        db.review_authority("P1", "G"),
        Err(StoreError::Forbidden)
    ));
    grant_reader(&mut db, "bob");
    let changed = db.review_authority("P1", "G").unwrap();
    assert_eq!(changed.subject(), "bob");
    assert!(changed.owner_epoch() > exact.owner_epoch());
    assert_eq!(db.review_authority("P1", "G2").unwrap(), initial);
    db.bind_review_owner("P1", "G", "bob", false, t()).unwrap();
    assert!(matches!(
        db.review_authority("P1", "G"),
        Err(StoreError::Forbidden)
    ));
    db.bind_review_owner("P1", "G", "alice", true, t()).unwrap();
    assert!(db.review_authority("P1", "G").unwrap().owner_epoch() > changed.owner_epoch());
}

#[test]
fn revoked_grants_survive_restart_and_regrant_changes_stamp_even_without_any_build() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("lab.db");
    let mut db = DataStore::open(&path).unwrap();
    mapped(&mut db, "P1");
    mapped(&mut db, "P2");
    for project in ["P1", "P2"] {
        db.enable_reviews(project, "alice", t()).unwrap();
    }
    let other = db.review_authority("P2", "G").unwrap();
    for (principal, cap, resource) in [
        ("alice", "source.process", "ci"),
        ("alice", "source.process", "tasks"),
        (SERVICE, "source.process", "ci"),
        (SERVICE, "source.process", "tasks"),
        ("alice", "review.read", "project"),
        (SERVICE, "review.run", "project"),
    ] {
        let old = db.review_authority("P1", "G").unwrap();
        db.set_review_grant("P1", principal, cap, resource, false, t())
            .unwrap();
        drop(db);
        db = DataStore::open(&path).unwrap();
        db.enable_reviews("P1", "alice", t()).unwrap();
        assert!(matches!(
            db.review_authority("P1", "G"),
            Err(StoreError::Forbidden)
        ));
        assert_eq!(db.review_authority("P2", "G").unwrap(), other);
        db.set_review_grant("P1", principal, cap, resource, true, t())
            .unwrap();
        let restored = db.review_authority("P1", "G").unwrap();
        assert_ne!(restored, old);
        let changed: Vec<_> = restored
            .grants()
            .iter()
            .zip(old.grants())
            .filter(|(a, b)| a != b)
            .collect();
        assert_eq!(changed.len(), 1);
        assert_eq!(changed[0].0.epoch, changed[0].1.epoch + 2);
    }
}

#[test]
fn old_authority_and_forged_lab_fixture_cannot_bypass_revoke_before_retrieval() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("lab.db");
    let mut db = DataStore::open(&path).unwrap();
    mapped(&mut db, "P1");
    db.enable_reviews("P1", "alice", t()).unwrap();
    let old = db.review_authority("P1", "G").unwrap();
    db.set_review_grant("P1", SERVICE, "source.process", "ci", false, t())
        .unwrap();
    let raw = Connection::open(&path).unwrap();
    // No goal exists. Authorization must be checked before discovering that.
    assert!(matches!(
        snapshot_in(&raw, "P1", "G", t(), old.clone()),
        Err(StoreError::Forbidden)
    ));
    let scope = Scope::new(SERVICE, [], ["P1"]);
    assert!(matches!(
        db.review_snapshot_for_lab(&scope, "P1", "G", t(), old, POLICY, PIPELINE, true),
        Err(StoreError::Forbidden)
    ));
}

#[test]
fn legacy_project_view_fails_closed_for_shared_projects_even_after_ai_disabled() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("lab.db");
    let mut db = DataStore::open(&path).unwrap();
    mapped(&mut db, "P1");
    let raw = Connection::open(&path).unwrap();
    let alice = Scope::new("alice", [], ["P1"]);
    let bob = Scope::new("bob", [], ["P1"]);
    project_access(&raw, &bob, "P1").unwrap();
    db.enable_reviews("P1", "alice", t()).unwrap();
    project_access(&raw, &alice, "P1").unwrap();
    assert!(matches!(
        project_access(&raw, &bob, "P1"),
        Err(StoreError::Forbidden)
    ));
    db.set_review_grant("P1", SERVICE, "review.run", "project", false, t())
        .unwrap();
    project_access(&raw, &alice, "P1").unwrap();
    db.bind_review_owner("P1", "G", "bob", true, t()).unwrap();
    raw.execute("UPDATE review_config SET enabled=0", [])
        .unwrap();
    for scope in [alice, bob] {
        assert!(matches!(
            project_access(&raw, &scope, "P1"),
            Err(StoreError::Forbidden)
        ));
    }
    assert!(matches!(
        db.review_authority("P1", "G2"),
        Err(StoreError::Forbidden)
    ));
}

#[test]
fn ai_toggle_invalidates_in_flight_stamps_without_granting_a_revoked_service() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("lab.db");
    let mut db = DataStore::open(&path).unwrap();
    mapped(&mut db, "P1");
    db.enable_reviews("P1", "alice", t()).unwrap();
    let first = db.review_authority("P1", "G").unwrap();
    let raw = Connection::open(&path).unwrap();
    raw.execute(
        "UPDATE review_config SET backfill_cursor='G', backfill_done=1",
        [],
    )
    .unwrap();
    db.set_reviews_enabled("P1", false, t()).unwrap();
    db.enable_reviews("P1", "alice", t()).unwrap();
    assert!(matches!(
        db.review_authority("P1", "G"),
        Err(StoreError::Forbidden)
    ));
    db.set_reviews_enabled("P1", true, t()).unwrap();
    let after = db.review_authority("P1", "G").unwrap();
    assert_ne!(first, after);
    assert!(
        raw.query_row(
            "SELECT backfill_cursor='' AND backfill_done=0 FROM review_config",
            [],
            |r| r.get::<_, bool>(0)
        )
        .unwrap()
    );
    db.set_reviews_enabled("P1", true, t()).unwrap();
    assert_eq!(db.review_authority("P1", "G").unwrap(), after);
    db.set_review_grant("P1", SERVICE, "review.run", "project", false, t())
        .unwrap();
    db.set_reviews_enabled("P1", false, t()).unwrap();
    db.set_reviews_enabled("P1", true, t()).unwrap();
    assert!(matches!(
        db.review_authority("P1", "G"),
        Err(StoreError::Forbidden)
    ));
}

#[test]
fn service_audit_has_no_business_owner_and_audit_failure_rolls_back_admin_mutation() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("lab.db");
    let mut db = DataStore::open(&path).unwrap();
    mapped(&mut db, "P1");
    db.enable_reviews("P1", "alice", t()).unwrap();
    let raw = Connection::open(&path).unwrap();
    db.set_reviews_enabled("P1", false, t()).unwrap();
    let (subject, service): (Option<String>, String) = raw
        .query_row(
            "SELECT subject_id,service_id FROM workflow_audit WHERE reason_code='reviews_disabled'",
            [],
            |r| Ok((r.get(0)?, r.get(1)?)),
        )
        .unwrap();
    assert_eq!(subject, None);
    assert_eq!(service, SERVICE);
    db.set_reviews_enabled("P1", true, t()).unwrap();
    let original = db.review_authority("P1", "G").unwrap();
    raw.execute_batch(
        "CREATE TRIGGER deny_admin_audit BEFORE INSERT ON workflow_audit
         WHEN NEW.object_kind='authority' BEGIN SELECT RAISE(ABORT,'audit_failed'); END;",
    )
    .unwrap();
    assert!(
        db.set_review_grant("P1", "alice", "review.read", "project", false, t())
            .is_err()
    );
    assert_eq!(db.review_authority("P1", "G").unwrap(), original);
    assert!(db.bind_review_owner("P1", "G", "bob", true, t()).is_err());
    assert_eq!(db.review_authority("P1", "G").unwrap(), original);
    assert!(db.set_reviews_enabled("P1", false, t()).is_err());
    assert_eq!(db.review_authority("P1", "G").unwrap(), original);
}

#[test]
fn seed_is_atomic_and_requires_distinct_roles_and_complete_mapping() {
    let mut db = DataStore::memory().unwrap();
    db.register_source("tasks", "Tasks").unwrap();
    db.map_project("tasks", "P1", "P1", Kind::Goal).unwrap();
    assert!(db.enable_reviews("P1", "alice", t()).is_err());
    mapped(&mut db, "P1");
    assert!(db.enable_reviews("P1", SERVICE, t()).is_err());
    db.enable_reviews("P1", "alice", t()).unwrap();
    for (grantee, cap, resource) in [
        ("alice", "review.run", "project"),
        (SERVICE, "review.cancel", "project"),
        ("alice", "action.approve", "project"),
        ("alice", "review.read", "ci"),
        ("alice", "source.process", "unknown"),
    ] {
        assert!(
            db.set_review_grant("P1", grantee, cap, resource, true, t())
                .is_err()
        );
    }
    assert!(db.bind_review_owner("P1", "G", SERVICE, true, t()).is_err());
    assert_eq!(db.review_authority("P1", "G").unwrap().subject(), "alice");
}
