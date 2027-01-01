use rusqlite::Connection;
use vision_backend::DataStore;

fn v5(c: &Connection) {
    for sql in [
        include_str!("../migrations/001_init.sql"),
        include_str!("../migrations/002_worker.sql"),
        include_str!("../migrations/003_scheduler.sql"),
        include_str!("../migrations/004_local_inbox.sql"),
        include_str!("../migrations/004b_worker_fanout.sql"),
    ] {
        c.execute_batch(sql).unwrap();
    }
    c.execute("INSERT INTO projects VALUES('sentinel')", [])
        .unwrap();
}

#[test]
fn v5_upgrades_once_without_enabling_or_losing_data() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("lab.db");
    v5(&Connection::open(&path).unwrap());
    for _ in 0..2 {
        drop(DataStore::open(&path).unwrap());
        let c = Connection::open(&path).unwrap();
        assert_eq!(
            c.query_row("PRAGMA user_version", [], |r| r.get::<_, i64>(0))
                .unwrap(),
            8
        );
        assert_eq!(
            c.query_row(
                "SELECT count(*) FROM projects WHERE id='sentinel'",
                [],
                |r| r.get::<_, i64>(0)
            )
            .unwrap(),
            1
        );
        for table in [
            "owner_bindings",
            "project_grants",
            "review_config",
            "semantic_reviews",
            "semantic_results",
            "review_request_ledger",
            "request_receipts",
            "review_cancel_markers",
            "workflow_audit",
            "pragma_foreign_key_check",
        ] {
            assert_eq!(
                c.query_row(&format!("SELECT count(*) FROM {table}"), [], |r| r
                    .get::<_, i64>(0))
                    .unwrap(),
                0
            );
        }
    }
}

#[test]
fn migration_collision_rolls_back_entire_005() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("lab.db");
    let c = Connection::open(&path).unwrap();
    v5(&c);
    c.execute("CREATE TABLE semantic_results(sentinel TEXT)", [])
        .unwrap();
    assert!(DataStore::open(&path).is_err());
    assert_eq!(
        c.query_row("PRAGMA user_version", [], |r| r.get::<_, i64>(0))
            .unwrap(),
        5
    );
    assert_eq!(
        c.query_row(
            "SELECT count(*) FROM sqlite_master WHERE name='owner_bindings'",
            [],
            |r| r.get::<_, i64>(0)
        )
        .unwrap(),
        0
    );
    c.execute("DROP TABLE semantic_results", []).unwrap();
    drop(DataStore::open(&path).unwrap());
    assert_eq!(
        c.query_row("PRAGMA user_version", [], |r| r.get::<_, i64>(0))
            .unwrap(),
        8
    );
}

#[test]
fn future_schema_is_not_downgraded() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("future.db");
    let c = Connection::open(&path).unwrap();
    c.execute_batch("PRAGMA user_version=9").unwrap();
    assert!(matches!(
        DataStore::open(&path),
        Err(vision_backend::StoreError::Version)
    ));
    assert_eq!(
        c.query_row("PRAGMA user_version", [], |r| r.get::<_, i64>(0))
            .unwrap(),
        9
    );
    assert_eq!(
        c.query_row("SELECT count(*) FROM sqlite_master", [], |r| r
            .get::<_, i64>(0))
            .unwrap(),
        0
    );
}

#[test]
fn v6_mode_is_stub_and_immutable_after_upgrade() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("v6.db");
    let c = Connection::open(&path).unwrap();
    v5(&c);
    c.execute_batch(include_str!("../migrations/005_semantic_review.sql"))
        .unwrap();
    c.execute(
        "INSERT INTO review_config(project_id,enabled) VALUES('sentinel',0)",
        [],
    )
    .unwrap();
    drop(DataStore::open(&path).unwrap());
    assert_eq!(
        c.query_row("PRAGMA user_version", [], |r| r.get::<_, i64>(0))
            .unwrap(),
        8
    );
    assert_eq!(
        c.query_row("SELECT runtime_mode FROM review_config", [], |r| r
            .get::<_, String>(0))
            .unwrap(),
        "stub"
    );
    assert!(
        c.execute("UPDATE review_config SET runtime_mode='fake'", [])
            .is_err()
    );
    assert!(
        c.execute("UPDATE review_config SET runtime_mode='live-4b'", [])
            .is_err()
    );
    assert_eq!(
        c.query_row("SELECT enabled FROM review_config", [], |r| r
            .get::<_, i64>(0))
            .unwrap(),
        0
    );
}

#[test]
fn v7_live_mode_migration_is_atomic_and_preserves_fake_binding() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("v7.db");
    let c = Connection::open(&path).unwrap();
    v5(&c);
    c.execute_batch(include_str!("../migrations/005_semantic_review.sql"))
        .unwrap();
    c.execute_batch(include_str!("../migrations/006_review_runtime.sql"))
        .unwrap();
    c.execute("INSERT INTO review_config(project_id,enabled,runtime_mode,backfill_cursor,backfill_done) VALUES('sentinel',1,'fake','G',1)",[]).unwrap();
    c.execute("CREATE TABLE review_config_v7(dummy INTEGER)", [])
        .unwrap();
    assert!(DataStore::open(&path).is_err());
    assert_eq!(
        c.query_row("PRAGMA user_version", [], |r| r.get::<_, i64>(0))
            .unwrap(),
        7
    );
    assert!(
        c.execute("UPDATE review_config SET runtime_mode='stub'", [])
            .is_err()
    );
    c.execute("DROP TABLE review_config_v7", []).unwrap();
    drop(DataStore::open(&path).unwrap());
    assert_eq!(
        c.query_row("PRAGMA user_version", [], |r| r.get::<_, i64>(0))
            .unwrap(),
        8
    );
    assert_eq!(
        c.query_row(
            "SELECT runtime_mode,enabled,backfill_cursor,backfill_done FROM review_config",
            [],
            |r| Ok((
                r.get::<_, String>(0)?,
                r.get::<_, i64>(1)?,
                r.get::<_, String>(2)?,
                r.get::<_, i64>(3)?
            ))
        )
        .unwrap(),
        ("fake".into(), 1, "G".into(), 1)
    );
    assert!(
        c.execute("UPDATE review_config SET runtime_mode='live-4b'", [])
            .is_err()
    );
}
