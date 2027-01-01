use chrono::{DateTime, Utc};
use vision_backend::verifier::*;
use vision_backend::*;
fn t(n: i64) -> DateTime<Utc> {
    DateTime::from_timestamp(1798500000 + n, 0).unwrap()
}
fn goal(required: Option<&str>) -> Fact {
    Fact {
        source_id: "tasks".into(),
        event_id: "g1".into(),
        project_id: "P1".into(),
        entity_id: "G".into(),
        revision: 1,
        occurred_at: t(0),
        observed_at: t(0),
        payload: Payload::Goal {
            deadline: t(600),
            note: "Nop installer".into(),
            candidates: vec!["installer".into(), "slides".into()],
            required_artifact: required.map(str::to_owned),
        },
    }
}
fn build(id: &str, event: &str, rev: u64, status: BuildStatus) -> Fact {
    Fact {
        source_id: "ci".into(),
        event_id: event.into(),
        project_id: "P1".into(),
        entity_id: id.into(),
        revision: rev,
        occurred_at: t(rev as i64),
        observed_at: t(rev as i64),
        payload: Payload::Build { status },
    }
}
fn context(required: Option<&str>) -> GoalContext {
    GoalContext {
        goal: goal(required),
        candidate_builds: vec![
            build("installer", "a3", 3, BuildStatus::Failed),
            build("slides", "b1", 1, BuildStatus::Passed),
        ],
        missing_candidates: vec![],
        as_of: t(10),
    }
}
fn grants() -> Vec<GrantEpoch> {
    vec![
        GrantEpoch::new("owner", "review.read", "project", 1),
        GrantEpoch::new("service", "review.run", "project", 1),
        GrantEpoch::new("owner", "source.process", "tasks", 1),
        GrantEpoch::new("owner", "source.process", "ci", 1),
        GrantEpoch::new("service", "source.process", "tasks", 1),
        GrantEpoch::new("service", "source.process", "ci", 1),
    ]
}
fn authority() -> AuthorityStamp {
    AuthorityStamp::new("P1", "owner", "service", 1, grants()).unwrap()
}
fn history() -> Vec<RecoveryMark> {
    vec![
        RecoveryMark::new("installer", None),
        RecoveryMark::new(
            "slides",
            Some(build("slides", "b1", 1, BuildStatus::Passed)),
        ),
    ]
}
fn snap(required: Option<&str>) -> ReviewSnapshot {
    ReviewSnapshot::new(
        context(required),
        authority(),
        history(),
        "policy1",
        "pipe1",
        true,
    )
    .unwrap()
}
fn verify(raw: &str, old: &ReviewSnapshot, current: Option<&ReviewSnapshot>) -> Verdict {
    verify_link(old, current, raw.as_bytes(), t(11), t(900))
}
const VALID: &str =
    r#"{"selected":["installer"],"evidence_ids":["g1","b1"],"reason_code":"note_match"}"#;
#[test]
fn semantic_candidate_unverified_even_with_valid_evidence() {
    let s = snap(None);
    let v = verify(VALID, &s, Some(&s));
    assert_eq!(v.proof, LinkProof::Unknown);
    assert_eq!(v.disposition, Disposition::Unverified);
    assert_eq!(v.candidate.as_deref(), Some("installer"));
}
#[test]
fn explicit_mapping_is_independent_proof_and_mismatch_rejected() {
    let s = snap(Some("installer"));
    assert_eq!(verify(VALID, &s, Some(&s)).proof, LinkProof::Verified);
    let s = snap(Some("slides"));
    let v = verify(VALID, &s, Some(&s));
    assert_eq!(v.proof, LinkProof::Rejected);
    assert!(v.candidate.is_none());
}
#[test]
fn invalid_contracts_never_return_a_candidate() {
    let s = snap(None);
    for raw in [
        r#"{"selected":["unknown"],"evidence_ids":["g1"],"reason_code":"note_match"}"#,
        r#"{"selected":["installer","slides"],"evidence_ids":["g1","b1"],"reason_code":"note_match"}"#,
        r#"{"selected":["installer"],"evidence_ids":["g1","b2"],"reason_code":"note_match"}"#,
        r#"{"selected":["installer"],"evidence_ids":["g1","b1","b1"],"reason_code":"note_match"}"#,
        r#"{"selected":["installer"],"evidence_ids":["g1","b1"],"reason_code":"note_match","executed":true}"#,
        r#"{"selected":[],"selected":["installer"],"evidence_ids":["g1","b1"],"reason_code":"note_match"}"#,
        r#"{"selected":["installer"],"evidence_ids":["g1","fake"],"reason_code":"note_match"}"#,
        r#"{"selected":["installer"],"evidence_ids":["b1"],"reason_code":"note_match"}"#,
        r#"{"selected":["installer"],"evidence_ids":["g1","b1"],"reason_code":"ambiguous"}"#,
        r#"{"selected":["installer"],"evidence_ids":["g1"],"reason_code":"note_match"}"#,
        "{",
    ] {
        let v = verify(raw, &s, Some(&s));
        assert_eq!(v.disposition, Disposition::Rejected, "{raw}");
        assert!(v.candidate.is_none(), "{raw}");
        assert!(v.refs.is_empty());
    }
}
#[test]
fn genuine_abstention_is_clarify_not_invalid() {
    let s = snap(None);
    let v = verify(
        r#"{"selected":[],"evidence_ids":["g1","b1","b2"],"reason_code":"ambiguous"}"#,
        &s,
        Some(&s),
    );
    assert_eq!(v.disposition, Disposition::Clarify);
    assert_eq!(v.proof, LinkProof::Unknown);
}
#[test]
fn stale_late_recovery_changes_hash_even_same_latest_revision() {
    let a = snap(None);
    let mut h = history();
    let mut pass = build("installer", "a2", 2, BuildStatus::Passed);
    pass.observed_at = t(10);
    h[0] = RecoveryMark::new("installer", Some(pass));
    let b = ReviewSnapshot::new(context(None), authority(), h, "policy1", "pipe1", true).unwrap();
    assert_ne!(a.hash(), b.hash());
    let v = verify(VALID, &a, Some(&b));
    assert_eq!(v.disposition, Disposition::Superseded);
    assert!(v.refs.is_empty());
}
#[test]
fn authority_regrant_epoch_or_owner_change_revokes_old_result() {
    let a = snap(None);
    let mut g = grants();
    g[0].epoch = 2;
    let b = ReviewSnapshot::new(
        context(None),
        AuthorityStamp::new("P1", "owner", "service", 1, g).unwrap(),
        history(),
        "policy1",
        "pipe1",
        true,
    )
    .unwrap();
    assert_eq!(verify(VALID, &a, Some(&b)).disposition, Disposition::Denied);
    assert_eq!(verify(VALID, &a, None).disposition, Disposition::Denied);
    let b = ReviewSnapshot::new(
        context(None),
        AuthorityStamp::new("P1", "owner", "service", 2, grants()).unwrap(),
        history(),
        "policy1",
        "pipe1",
        true,
    )
    .unwrap();
    assert_eq!(verify(VALID, &a, Some(&b)).disposition, Disposition::Denied);
}
#[test]
fn canonical_hash_stable_for_order_and_tick_but_not_policy_or_freshness() {
    let a = snap(None);
    let mut c = context(None);
    c.candidate_builds.reverse();
    c.as_of = t(12);
    let mut g = grants();
    g.reverse();
    let mut h = history();
    h.reverse();
    let b = ReviewSnapshot::new(
        c,
        AuthorityStamp::new("P1", "owner", "service", 1, g).unwrap(),
        h,
        "policy1",
        "pipe1",
        true,
    )
    .unwrap();
    assert_eq!(a.hash(), b.hash());
    let b = ReviewSnapshot::new(
        context(None),
        authority(),
        history(),
        "policy2",
        "pipe1",
        true,
    )
    .unwrap();
    assert_ne!(a.hash(), b.hash());
    let b = ReviewSnapshot::new(
        context(None),
        authority(),
        history(),
        "policy1",
        "pipe1",
        false,
    )
    .unwrap();
    assert_eq!(
        verify(VALID, &a, Some(&b)).disposition,
        Disposition::Superseded
    );
}
#[test]
fn reject_cross_project_missing_grant_future_fact_and_invalid_history() {
    let mut c = context(None);
    c.candidate_builds[0].project_id = "P2".into();
    assert!(ReviewSnapshot::new(c, authority(), history(), "p", "x", true).is_err());
    let mut g = grants();
    g.pop();
    assert!(
        ReviewSnapshot::new(
            context(None),
            AuthorityStamp::new("P1", "owner", "service", 1, g).unwrap(),
            history(),
            "p",
            "x",
            true
        )
        .is_err()
    );
    let mut c = context(None);
    c.candidate_builds[0].observed_at = t(100);
    assert!(ReviewSnapshot::new(c, authority(), history(), "p", "x", true).is_err());
    let mut h = history();
    h[0] = RecoveryMark::new(
        "installer",
        Some(build("installer", "bad", 4, BuildStatus::Passed)),
    );
    assert!(ReviewSnapshot::new(context(None), authority(), h, "p", "x", true).is_err());
    let mut c = context(None);
    c.missing_candidates.push("installer".into());
    assert!(ReviewSnapshot::new(c, authority(), history(), "p", "x", true).is_err());
}
#[test]
fn expired_clock_rollback_and_context_bounds_fail_closed() {
    let a = snap(None);
    assert_eq!(
        verify_link(&a, Some(&a), VALID.as_bytes(), t(900), t(900)).disposition,
        Disposition::Expired
    );
    assert_eq!(
        verify_link(&a, Some(&a), VALID.as_bytes(), t(9), t(900)).disposition,
        Disposition::Superseded
    );
    let mut c = context(None);
    if let Payload::Goal { note, .. } = &mut c.goal.payload {
        *note = "x".repeat(601)
    }
    assert!(ReviewSnapshot::new(c, authority(), history(), "p", "x", true).is_err());
    let huge = vec![b' '; 65537];
    assert_eq!(
        verify_link(&a, Some(&a), &huge, t(11), t(900)).disposition,
        Disposition::Rejected
    );
}
#[test]
fn missing_build_cannot_become_verified_or_alert() {
    let mut c = context(Some("installer"));
    c.candidate_builds.remove(0);
    c.missing_candidates.push("installer".into());
    let s = ReviewSnapshot::new(c, authority(), history(), "p", "x", true).unwrap();
    let v = verify(
        r#"{"selected":["installer"],"evidence_ids":["g1"],"reason_code":"note_match"}"#,
        &s,
        Some(&s),
    );
    assert_eq!(v.disposition, Disposition::Clarify);
    assert_eq!(v.proof, LinkProof::Unknown);
    assert!(v.candidate.is_none());
}

#[test]
fn real_sqlite_ledger_review_snapshot_tracks_late_pass_without_new_current_fact() {
    let d = tempfile::tempdir().unwrap();
    let dbpath = d.path().join("review-read.db");
    let mut db = DataStore::open(&dbpath).unwrap();
    db.register_source("tasks", "Tasks").unwrap();
    db.register_source("ci", "CI").unwrap();
    db.map_project("tasks", "ref", "P1", Kind::Goal).unwrap();
    db.map_project("ci", "ref", "P1", Kind::Build).unwrap();
    let ingress = Scope::new("ingress", ["tasks", "ci"], ["P1"]);
    let service = Scope::new("service", [], ["P1"]);
    let insert = |d: &mut DataStore, f: Fact, observed: DateTime<Utc>| {
        d.ingest(
            &ingress,
            &EventInput {
                source_id: f.source_id,
                event_id: f.event_id,
                project_ref: "ref".into(),
                entity_id: f.entity_id,
                revision: f.revision,
                occurred_at: f.occurred_at,
                payload: f.payload,
            },
            observed,
        )
        .unwrap()
    };
    insert(&mut db, goal(None), t(0));
    insert(
        &mut db,
        build("installer", "a3", 3, BuildStatus::Failed),
        t(3),
    );
    insert(&mut db, build("slides", "b1", 1, BuildStatus::Passed), t(3));
    let old = db
        .review_snapshot_for_lab(
            &service,
            "P1",
            "G",
            t(4),
            authority(),
            "policy1",
            "pipe1",
            true,
        )
        .unwrap();
    assert_eq!(
        verify_link(&old, Some(&old), VALID.as_bytes(), t(4), t(900)).disposition,
        Disposition::Unverified
    );
    let mut b = DataStore::open(&dbpath).unwrap();
    insert(
        &mut b,
        build("installer", "a2", 2, BuildStatus::Passed),
        t(5),
    );
    let fresh = db
        .review_snapshot_for_lab(
            &service,
            "P1",
            "G",
            t(6),
            authority(),
            "policy1",
            "pipe1",
            true,
        )
        .unwrap();
    assert_ne!(old.hash(), fresh.hash());
    assert_eq!(
        verify_link(&old, Some(&fresh), VALID.as_bytes(), t(6), t(900)).disposition,
        Disposition::Superseded
    );
    assert_eq!(old.refs(), fresh.refs());
    let wrong = Scope::new("other-service", [], ["P1"]);
    assert!(matches!(
        db.review_snapshot_for_lab(
            &wrong,
            "P1",
            "G",
            t(6),
            authority(),
            "policy1",
            "pipe1",
            true
        ),
        Err(StoreError::Forbidden)
    ));
    let cross = Scope::new("service", [], ["P2"]);
    assert!(matches!(
        db.review_snapshot_for_lab(
            &cross,
            "P1",
            "G",
            t(6),
            authority(),
            "policy1",
            "pipe1",
            true
        ),
        Err(StoreError::Forbidden)
    ));
}
#[test]
fn real_sqlite_checks_mapped_source_grant_even_when_build_absent() {
    let mut db = DataStore::memory().unwrap();
    db.register_source("tasks", "Tasks").unwrap();
    db.register_source("ci", "CI").unwrap();
    db.map_project("tasks", "ref", "P1", Kind::Goal).unwrap();
    db.map_project("ci", "ref", "P1", Kind::Build).unwrap();
    let ingress = Scope::new("ingress", ["tasks"], ["P1"]);
    let f = goal(None);
    db.ingest(
        &ingress,
        &EventInput {
            source_id: f.source_id,
            event_id: f.event_id,
            project_ref: "ref".into(),
            entity_id: f.entity_id,
            revision: f.revision,
            occurred_at: f.occurred_at,
            payload: f.payload,
        },
        t(0),
    )
    .unwrap();
    let service = Scope::new("service", [], ["P1"]);
    let g = grants()
        .into_iter()
        .filter(|g| g.resource != "ci")
        .collect();
    let a = AuthorityStamp::new("P1", "owner", "service", 1, g).unwrap();
    assert!(matches!(
        db.review_snapshot_for_lab(&service, "P1", "G", t(1), a, "p", "x", true),
        Err(StoreError::Forbidden)
    ));
    let good = db
        .review_snapshot_for_lab(&service, "P1", "G", t(1), authority(), "p", "x", true)
        .unwrap();
    assert_eq!(good.refs().len(), 1);
}

#[test]
fn facts_hash_survives_pipeline_and_grant_changes_but_not_late_pass() {
    let a = snap(None);
    let mut g = grants();
    g[0].epoch = 2;
    let b = ReviewSnapshot::new(
        context(None),
        AuthorityStamp::new("P1", "owner", "service", 2, g).unwrap(),
        history(),
        "policy2",
        "pipe2",
        true,
    )
    .unwrap();
    assert_ne!(a.hash(), b.hash());
    assert_eq!(a.facts_hash(), b.facts_hash());
    let mut h = history();
    h[0] = RecoveryMark::new(
        "installer",
        Some(build("installer", "a2", 2, BuildStatus::Passed)),
    );
    let c = ReviewSnapshot::new(context(None), authority(), h, "policy1", "pipe1", true).unwrap();
    assert_ne!(a.facts_hash(), c.facts_hash());
}
#[test]
fn mapped_source_changes_fingerprint_even_without_build_fact() {
    let d = tempfile::tempdir().unwrap();
    let path = d.path().join("map.db");
    let mut db = DataStore::open(&path).unwrap();
    db.register_source("tasks", "Tasks").unwrap();
    db.register_source("ci", "CI").unwrap();
    db.register_source("ci2", "CI2").unwrap();
    db.map_project("tasks", "ref", "P1", Kind::Goal).unwrap();
    db.map_project("ci", "ref", "P1", Kind::Build).unwrap();
    let f = goal(None);
    let ingress = Scope::new("ingress", ["tasks"], ["P1"]);
    db.ingest(
        &ingress,
        &EventInput {
            source_id: f.source_id,
            event_id: f.event_id,
            project_ref: "ref".into(),
            entity_id: f.entity_id,
            revision: f.revision,
            occurred_at: f.occurred_at,
            payload: f.payload,
        },
        t(0),
    )
    .unwrap();
    let mut g = grants();
    g.push(GrantEpoch::new("owner", "source.process", "ci2", 1));
    g.push(GrantEpoch::new("service", "source.process", "ci2", 1));
    let a = AuthorityStamp::new("P1", "owner", "service", 1, g).unwrap();
    let service = Scope::new("service", [], ["P1"]);
    let old = db
        .review_snapshot_for_lab(&service, "P1", "G", t(1), a.clone(), "p", "x", true)
        .unwrap();
    // Simulate a future authorized remapping in this isolated fixture only. v5 has no remap API.
    let raw = rusqlite::Connection::open(&path).unwrap();
    raw.execute(
        "UPDATE source_mappings SET source_id='ci2' WHERE project_id='P1' AND kind='build'",
        [],
    )
    .unwrap();
    let new = db
        .review_snapshot_for_lab(&service, "P1", "G", t(2), a, "p", "x", true)
        .unwrap();
    assert_eq!(old.refs(), new.refs());
    assert_ne!(old.facts_hash(), new.facts_hash());
    assert_eq!(
        verify_link(&old, Some(&new), VALID.as_bytes(), t(2), t(900)).disposition,
        Disposition::Superseded
    );
}

#[test]
fn adversarial_reply_bytes_fail_closed_without_panic() {
    let a = snap(None);
    let mut seed = 0xa5f1_2345_6789_abcd_u64;
    for size in 0..1024 {
        let mut bytes = Vec::new();
        for _ in 0..size % 97 {
            seed ^= seed << 13;
            seed ^= seed >> 7;
            seed ^= seed << 17;
            bytes.push(seed as u8)
        }
        let v = verify_link(&a, Some(&a), &bytes, t(11), t(900));
        assert_eq!(v.disposition, Disposition::Rejected);
        assert!(v.candidate.is_none() && v.refs.is_empty());
    }
    let nested = "[".repeat(32768) + &"]".repeat(32768);
    let v = verify_link(&a, Some(&a), nested.as_bytes(), t(11), t(900));
    assert_eq!(v.disposition, Disposition::Rejected);
}
