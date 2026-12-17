use agent_wake::config::{CallerContext, ProfileConfig, RegisteredProducerConfig};
use agent_wake::error::ErrorCode;
use agent_wake::model::{
    DaemonPhase, EventInput, Policy, PublishInput, SessionRef, StoreHealth, TargetScope, WakeStatus,
};
use agent_wake::paths::ProfilePaths;
use agent_wake::store::{self, InboxQuery};
use agent_wake::wire;
use chrono::{DateTime, Duration, Utc};
use rusqlite::Connection;
use serde_json::Map;
use std::fs;
use std::sync::{Arc, Barrier};
use std::thread;
use tempfile::TempDir;

fn ts(s: &str) -> DateTime<Utc> {
    DateTime::parse_from_rfc3339(s).unwrap().with_timezone(&Utc)
}

fn sample_publish(consumer: &str, key: &str, policy: Policy, occurred_at: &str) -> PublishInput {
    PublishInput {
        idempotency_key: key.into(),
        consumer_id: consumer.into(),
        requested_policy: policy,
        event: EventInput {
            kind: "checks_passed".into(),
            occurred_at: occurred_at.into(),
            subject_ref: "build-target:payments/change-42".into(),
            summary: "All checks passed".into(),
            details: Map::new(),
        },
        target_scope: TargetScope::Consumer,
        occurrence_id: None,
    }
}

#[test]
fn uninitialized_reads_create_zero_files_and_ack_fails_closed() {
    let tmp = TempDir::new().unwrap();
    let paths = ProfilePaths::resolve(Some(tmp.path()), "fresh").unwrap();
    let op = CallerContext::local_operator(None).unwrap();

    let st = store::status(&paths, &op).unwrap();
    assert_eq!(st.store_health, StoreHealth::Uninitialized);
    assert_eq!(st.daemon_phase, DaemonPhase::Offline);
    assert_eq!(st.store_incarnation_id, Some(None));
    assert!(!paths.profile_dir.exists());

    let snap = store::snapshot(&paths, &op, "inbox:ops", None).unwrap();
    assert_eq!(snap.store_health, StoreHealth::Uninitialized);
    assert_eq!(snap.daemon_phase, DaemonPhase::Offline);
    assert_eq!(snap.cursor, Some(0));
    assert_eq!(snap.unread_count, Some(0));
    assert!(!paths.profile_dir.exists());

    // Future cursor on uninitialized store fails with invalid_cursor
    let cur_err = store::snapshot(&paths, &op, "inbox:ops", Some(5)).unwrap_err();
    assert_eq!(cur_err.code, ErrorCode::InvalidCursor);
    assert!(!paths.profile_dir.exists());

    let list = store::inbox(&paths, &op, &InboxQuery::new("inbox:ops")).unwrap();
    assert_eq!(list.store_health, Some(StoreHealth::Uninitialized));
    assert_eq!(list.deliveries, Some(vec![]));
    assert!(!paths.profile_dir.exists());

    let show_err = store::show(&paths, &op, "inbox:ops", 1).unwrap_err();
    assert_eq!(show_err.code, ErrorCode::NotFound);
    assert!(!paths.profile_dir.exists());

    let ack_err = store::ack(
        &paths,
        &op,
        "store_01j9k8m0000000000000000000",
        "inbox:ops",
        &[1],
        ts("2026-12-15T19:00:00Z"),
    )
    .unwrap_err();
    assert_eq!(ack_err.code, ErrorCode::StoreIdentityMismatch);
    assert!(!paths.profile_dir.exists());
}

#[test]
fn private_permissions_store_health_paused_and_updating_lock() {
    let tmp = TempDir::new().unwrap();
    let paths = ProfilePaths::resolve(Some(tmp.path()), "default").unwrap();
    let op = CallerContext::local_operator(Some("ci-watch")).unwrap();
    let t0 = ts("2026-12-15T18:00:00Z");

    let r = store::publish(
        &paths,
        &op,
        &sample_publish("inbox:ops", "k1", Policy::InboxOnly, "2026-12-15T17:59:59Z"),
        t0,
    )
    .unwrap();
    assert_eq!(r.delivery_id, 1);

    #[cfg(unix)]
    {
        use std::os::unix::fs::PermissionsExt;
        let dir_mode = fs::metadata(&paths.profile_dir)
            .unwrap()
            .permissions()
            .mode()
            & 0o777;
        assert_eq!(dir_mode, 0o700);
        let db_mode = fs::metadata(&paths.db_path).unwrap().permissions().mode() & 0o777;
        assert_eq!(db_mode, 0o600);
    }

    // Paused daemon still serves real counts (not "updating" and not false zero)
    fs::write(&paths.daemon_phase_path, r#"{"phase":"paused"}"#).unwrap();
    let snap = store::snapshot(&paths, &op, "inbox:ops", None).unwrap();
    assert_eq!(snap.store_health, StoreHealth::Ready);
    assert_eq!(snap.daemon_phase, DaemonPhase::Paused);
    assert_eq!(snap.unread_count, Some(1));
    assert_eq!(snap.cursor, Some(1));

    // Exclusive migrate.lock triggers store_health: "updating" without fabricating unread_count: 0
    let guard = paths.acquire_exclusive_migrate_lock().unwrap();
    let updating_snap = store::snapshot(&paths, &op, "inbox:ops", None).unwrap();
    assert_eq!(updating_snap.store_health, StoreHealth::Updating);
    assert_eq!(updating_snap.daemon_phase, DaemonPhase::Updating);
    assert_eq!(updating_snap.retry_after_ms, Some(500));
    assert_eq!(updating_snap.unread_count, None);
    let updating_json = serde_json::to_value(&updating_snap).unwrap();
    assert!(updating_json.get("unread_count").is_none());
    drop(guard);
}

#[test]
fn corrupt_and_future_schema_stores_fail_closed_without_resetting() {
    let tmp = TempDir::new().unwrap();
    let op = CallerContext::local_operator(None).unwrap();

    // 1. Corrupt non-SQLite bytes
    let corrupt_paths = ProfilePaths::resolve(Some(tmp.path()), "corrupt").unwrap();
    corrupt_paths.ensure_private_dirs().unwrap();
    let garbage = b"not a valid sqlite database file at all!!";
    fs::write(&corrupt_paths.db_path, garbage).unwrap();
    let err = store::snapshot(&corrupt_paths, &op, "inbox:ops", None).unwrap_err();
    assert_eq!(err.code, ErrorCode::CorruptStore);
    assert_eq!(fs::read(&corrupt_paths.db_path).unwrap(), garbage);

    // 2. Future schema version 99
    let future_paths = ProfilePaths::resolve(Some(tmp.path()), "future").unwrap();
    future_paths.ensure_private_dirs().unwrap();
    {
        let conn = Connection::open(&future_paths.db_path).unwrap();
        conn.pragma_update(None, "user_version", 99).unwrap();
    }
    let before = fs::read(&future_paths.db_path).unwrap();
    let err = store::snapshot(&future_paths, &op, "inbox:ops", None).unwrap_err();
    assert_eq!(err.code, ErrorCode::UnsupportedSchemaVersion);
    let details = err.details.unwrap();
    assert_eq!(details["observed_schema_version"], 99);
    assert_eq!(
        details["supported_schema_version"],
        agent_wake::model::SCHEMA_VERSION
    );
    assert_eq!(fs::read(&future_paths.db_path).unwrap(), before);

    // 3. Schema version 0 empty SQLite DB
    let zero_paths = ProfilePaths::resolve(Some(tmp.path()), "zero").unwrap();
    zero_paths.ensure_private_dirs().unwrap();
    {
        let conn = Connection::open(&zero_paths.db_path).unwrap();
        conn.execute("CREATE TABLE stray (id INTEGER)", []).unwrap();
    }
    let err = store::status(&zero_paths, &op).unwrap_err();
    assert_eq!(err.code, ErrorCode::CorruptStore);
}

#[test]
fn dedupe_30_day_retention_floor_compaction_and_quarantine() {
    let tmp = TempDir::new().unwrap();
    let paths = ProfilePaths::resolve(Some(tmp.path()), "d7").unwrap();
    let op = CallerContext::local_operator(Some("ci-watch")).unwrap();
    let day0 = ts("2026-11-01T12:00:00Z");

    // Publish event 1 on day 0
    let r1 = store::publish(
        &paths,
        &op,
        &sample_publish(
            "inbox:ops",
            "ev-day0",
            Policy::WakeIfOpen,
            "2026-11-01T11:59:00Z",
        ),
        day0,
    )
    .unwrap();
    assert_eq!(r1.delivery_id, 1);
    assert_eq!(r1.effective_policy, Policy::WakeIfOpen);

    // ACK delivery 1 on day 0
    store::ack(
        &paths,
        &op,
        &r1.store_incarnation_id,
        "inbox:ops",
        &[1],
        day0 + Duration::minutes(1),
    )
    .unwrap();

    // Retention < 30 days is rejected
    let err = store::prune_dedupe(&paths, 29, false, day0 + Duration::days(35)).unwrap_err();
    assert_eq!(err.code, ErrorCode::InvalidPayload);

    // Day 29: even with compact_acked=true and retention=30, day0 is within 30d window so nothing pruned
    let p29 = store::prune_dedupe(&paths, 30, true, day0 + Duration::days(29)).unwrap();
    assert_eq!(p29.deliveries_compacted, 0);
    assert_eq!(p29.receipts_pruned, 0);

    // Exact day 30 boundary: accepted_at == cutoff -> strict `<` MUST retain both delivery and receipt (D7 day 30 ± 1)
    let p30 = store::prune_dedupe(&paths, 30, true, day0 + Duration::days(30)).unwrap();
    assert_eq!(p30.deliveries_compacted, 0);
    assert_eq!(p30.receipts_pruned, 0);
    let retry_day30 = store::publish(
        &paths,
        &op,
        &sample_publish(
            "inbox:ops",
            "ev-day0",
            Policy::WakeIfOpen,
            "2026-11-01T11:59:00Z",
        ),
        day0 + Duration::days(30),
    )
    .unwrap();
    assert!(retry_day30.duplicate);
    assert_eq!(retry_day30.delivery_id, 1);

    // Day 31 WITHOUT compacting delivery: receipt MUST remain while delivery row exists!
    let p31_keep = store::prune_dedupe(&paths, 30, false, day0 + Duration::days(31)).unwrap();
    assert_eq!(p31_keep.deliveries_compacted, 0);
    assert_eq!(p31_keep.receipts_pruned, 0);
    let retry_kept = store::publish(
        &paths,
        &op,
        &sample_publish(
            "inbox:ops",
            "ev-day0",
            Policy::WakeIfOpen,
            "2026-11-01T11:59:00Z",
        ),
        day0 + Duration::days(31),
    )
    .unwrap();
    assert!(retry_kept.duplicate);
    assert_eq!(retry_kept.delivery_id, 1);

    // Day 31 WITH compaction: ACKed delivery row compacted, cursor NEVER regresses, receipt pruned,
    // and dedupe_retained_since advances to day 1 (day 31 - 30d).
    let p31 = store::prune_dedupe(&paths, 30, true, day0 + Duration::days(31)).unwrap();
    assert_eq!(p31.deliveries_compacted, 1);
    assert_eq!(p31.receipts_pruned, 1);
    assert_eq!(p31.dedupe_retained_since, "2026-11-02T12:00:00Z");

    // Cursor MUST NOT regress to 0 after pruning the latest delivery!
    let snap = store::snapshot(&paths, &op, "inbox:ops", None).unwrap();
    assert_eq!(snap.cursor, Some(1));
    assert_eq!(snap.unread_count, Some(0));

    // Aged unmatched retry whose occurred_at < dedupe_retained_since is quarantined to inbox_only
    // and receives a brand-new never-reused delivery_id (2, NOT 1)!
    let quarantined = store::publish(
        &paths,
        &op,
        &sample_publish(
            "inbox:ops",
            "ev-day0",
            Policy::WakeIfOpen,
            "2026-11-01T11:59:00Z",
        ),
        day0 + Duration::days(31),
    )
    .unwrap();
    assert!(!quarantined.duplicate);
    assert_eq!(quarantined.delivery_id, 2);
    assert_eq!(quarantined.requested_policy, Policy::WakeIfOpen);
    assert_eq!(quarantined.effective_policy, Policy::InboxOnly);
    assert_eq!(
        quarantined.quarantine_reason.as_deref(),
        Some("expired_dedupe_quarantined")
    );
    let shown = store::show(&paths, &op, "inbox:ops", 2).unwrap();
    assert_eq!(shown.delivery.unwrap().wake_status, WakeStatus::NotEligible);
}

#[test]
fn partial_ack_preserves_original_timestamp_and_backup_restore_rotates_incarnation() {
    let tmp = TempDir::new().unwrap();
    let paths = ProfilePaths::resolve(Some(tmp.path()), "default").unwrap();
    let op = CallerContext::local_operator(Some("ci-watch")).unwrap();
    let t0 = ts("2026-12-15T18:00:00Z");

    let r1 = store::publish(
        &paths,
        &op,
        &sample_publish("inbox:a", "k1", Policy::WakeIfOpen, "2026-12-15T18:00:00Z"),
        t0,
    )
    .unwrap();
    let r2 = store::publish(
        &paths,
        &op,
        &sample_publish("inbox:a", "k2", Policy::WakeIfOpen, "2026-12-15T18:00:01Z"),
        t0 + Duration::seconds(1),
    )
    .unwrap();
    let r3 = store::publish(
        &paths,
        &op,
        &sample_publish("inbox:b", "k3", Policy::WakeIfOpen, "2026-12-15T18:00:02Z"),
        t0 + Duration::seconds(2),
    )
    .unwrap();

    // Reading never ACKs
    let _ = store::snapshot(&paths, &op, "inbox:a", None).unwrap();
    let _ = store::inbox(&paths, &op, &InboxQuery::new("inbox:a")).unwrap();
    let shown = store::show(&paths, &op, "inbox:a", r1.delivery_id).unwrap();
    assert_eq!(shown.delivery.unwrap().acked_at, None);

    // First ACK on #1
    let ack1 = store::ack(
        &paths,
        &op,
        &r1.store_incarnation_id,
        "inbox:a",
        &[r1.delivery_id],
        t0 + Duration::seconds(10),
    )
    .unwrap();
    assert_eq!(ack1.acknowledged, vec![1]);

    // Partial batch: #1 (already_acked), #2 (newly acked), #3 (belongs to inbox:b -> not_found), #999 (not_found)
    let ack2 = store::ack(
        &paths,
        &op,
        &r1.store_incarnation_id,
        "inbox:a",
        &[
            r1.delivery_id,
            r2.delivery_id,
            r3.delivery_id,
            999,
            r2.delivery_id,
        ],
        t0 + Duration::seconds(60),
    )
    .unwrap();
    assert_eq!(ack2.acknowledged, vec![2]);
    assert_eq!(ack2.already_acked, vec![1]);
    assert_eq!(ack2.not_found, vec![3, 999]);

    // Original acked_at on #1 MUST be preserved (18:00:10Z, NOT 18:01:00Z)
    let shown1 = store::show(&paths, &op, "inbox:a", r1.delivery_id).unwrap();
    assert_eq!(
        shown1.delivery.unwrap().acked_at.as_deref(),
        Some("2026-12-15T18:00:10Z")
    );

    // Backup & restore rotates store_incarnation_id so pre-restore expected_store_incarnation_id fails closed
    let backup_path = tmp.path().join("backup.sqlite3");
    let src_inc = store::backup_store(&paths, &backup_path).unwrap();
    assert_eq!(src_inc, r1.store_incarnation_id);

    let restored = store::restore_store(&paths, &backup_path).unwrap();
    assert_eq!(
        restored.previous_store_incarnation_id.as_deref(),
        Some(r1.store_incarnation_id.as_str())
    );
    assert_ne!(restored.store_incarnation_id, r1.store_incarnation_id);

    // Pre-restore ACK targeting #3 on inbox:b with old incarnation MUST fail with 0 mutations!
    let mismatch = store::ack(
        &paths,
        &op,
        &r1.store_incarnation_id,
        "inbox:b",
        &[r3.delivery_id],
        t0 + Duration::seconds(120),
    )
    .unwrap_err();
    assert_eq!(mismatch.code, ErrorCode::StoreIdentityMismatch);

    // Verify #3 is STILL unread in the restored store
    let shown3 = store::show(&paths, &op, "inbox:b", r3.delivery_id).unwrap();
    assert_eq!(shown3.delivery.unwrap().acked_at, None);
    assert_eq!(
        shown3.store_incarnation_id.as_deref(),
        Some(restored.store_incarnation_id.as_str())
    );
}

#[test]
fn pinned_session_read_and_ack_isolation_on_shared_consumer() {
    let tmp = TempDir::new().unwrap();
    let paths = ProfilePaths::resolve(Some(tmp.path()), "shared").unwrap();
    let scheduler = CallerContext::InternalScheduler;
    let op = CallerContext::local_operator(Some("ci-watch")).unwrap();
    let t0 = ts("2026-12-15T20:00:00Z");

    let sess_a = SessionRef {
        harness: "pi".into(),
        host_profile: "default".into(),
        session_id: "sess-chat-a".into(),
    };
    let sess_b = SessionRef {
        harness: "pi".into(),
        host_profile: "default".into(),
        session_id: "sess-chat-b".into(),
    };

    // #1: consumer-scoped delivery
    let d1 = store::publish(
        &paths,
        &op,
        &sample_publish(
            "project:checkout",
            "k1",
            Policy::WakeIfOpen,
            "2026-12-15T20:00:00Z",
        ),
        t0,
    )
    .unwrap();
    // #2: session-pinned delivery for Chat A
    let mut pinned = sample_publish(
        "project:checkout",
        "timer:occ_a",
        Policy::WakeIfOpen,
        "2026-12-15T20:00:01Z",
    );
    pinned.target_scope = TargetScope::Session(sess_a.clone());
    pinned.occurrence_id = Some("occ_a".into());
    let d2 = store::publish(&paths, &scheduler, &pinned, t0 + Duration::seconds(1)).unwrap();
    // #3: consumer-scoped delivery
    let d3 = store::publish(
        &paths,
        &op,
        &sample_publish(
            "project:checkout",
            "k3",
            Policy::WakeIfOpen,
            "2026-12-15T20:00:02Z",
        ),
        t0 + Duration::seconds(2),
    )
    .unwrap();

    let caller_a =
        CallerContext::bound_direct("project:checkout", Some(sess_a), None, Policy::WakeIfOpen)
            .unwrap();
    let caller_b =
        CallerContext::bound_direct("project:checkout", Some(sess_b), None, Policy::WakeIfOpen)
            .unwrap();
    let caller_nosess =
        CallerContext::bound_direct("project:checkout", None, None, Policy::WakeIfOpen).unwrap();

    // Chat B sees ONLY #1 and #3 (never #2)
    let snap_b = store::snapshot(&paths, &caller_b, "project:checkout", None).unwrap();
    assert_eq!(snap_b.unread_count, Some(2));
    assert_eq!(snap_b.cursor, Some(3));
    let inbox_b = store::inbox(&paths, &caller_b, &InboxQuery::new("project:checkout")).unwrap();
    let ids_b: Vec<u64> = inbox_b
        .deliveries
        .unwrap()
        .iter()
        .map(|d| d.delivery_id)
        .collect();
    assert_eq!(ids_b, vec![d1.delivery_id, d3.delivery_id]);
    assert_eq!(
        store::show(&paths, &caller_b, "project:checkout", d2.delivery_id)
            .unwrap_err()
            .code,
        ErrorCode::NotFound
    );
    let ack_b = store::ack(
        &paths,
        &caller_b,
        &d1.store_incarnation_id,
        "project:checkout",
        &[d2.delivery_id],
        t0 + Duration::seconds(10),
    )
    .unwrap();
    assert_eq!(ack_b.acknowledged, Vec::<u64>::new());
    assert_eq!(ack_b.not_found, vec![d2.delivery_id]);

    // Unbound-session MCP caller also cannot see #2
    assert_eq!(
        store::show(&paths, &caller_nosess, "project:checkout", d2.delivery_id)
            .unwrap_err()
            .code,
        ErrorCode::NotFound
    );

    // Chat A sees all three (#1, #2, #3) and can show & ACK #2
    let snap_a = store::snapshot(&paths, &caller_a, "project:checkout", None).unwrap();
    assert_eq!(snap_a.unread_count, Some(3));
    let show_a = store::show(&paths, &caller_a, "project:checkout", d2.delivery_id).unwrap();
    assert_eq!(
        show_a.delivery.unwrap().producer_namespace,
        "agent-wake:scheduler"
    );
    let ack_a = store::ack(
        &paths,
        &caller_a,
        &d1.store_incarnation_id,
        "project:checkout",
        &[d2.delivery_id],
        t0 + Duration::seconds(15),
    )
    .unwrap();
    assert_eq!(ack_a.acknowledged, vec![d2.delivery_id]);
}

#[test]
fn local_config_authority_and_forged_wire_fields_rejected() {
    let tmp = TempDir::new().unwrap();
    let paths = ProfilePaths::resolve(Some(tmp.path()), "default").unwrap();
    let t0 = ts("2026-12-15T19:00:00Z");

    let mut cfg = ProfileConfig::default();
    cfg.producers.insert(
        "shadow".into(),
        RegisteredProducerConfig {
            producer_namespace: "shadow-exporter".into(),
            policy_ceiling: Policy::InboxOnly,
            allowed_consumers: vec!["shadow:alerts".into()],
            allow_read: false,
        },
    );
    cfg.save_private(&paths).unwrap();
    let loaded = ProfileConfig::load_optional(&paths.config_path).unwrap();
    let prod = CallerContext::from_registered_producer(&loaded, "shadow").unwrap();

    // Missing producer -> unbound_caller
    assert_eq!(
        CallerContext::from_registered_producer(&loaded, "unknown")
            .unwrap_err()
            .code,
        ErrorCode::UnboundCaller
    );

    // Wrong consumer -> consumer_unauthorized
    assert_eq!(
        store::publish(
            &paths,
            &prod,
            &sample_publish(
                "inbox:other",
                "k1",
                Policy::InboxOnly,
                "2026-12-15T19:00:00Z"
            ),
            t0,
        )
        .unwrap_err()
        .code,
        ErrorCode::ConsumerUnauthorized
    );

    // Policy > ceiling -> policy_ceiling_exceeded
    assert_eq!(
        store::publish(
            &paths,
            &prod,
            &sample_publish(
                "shadow:alerts",
                "k1",
                Policy::WakeIfOpen,
                "2026-12-15T19:00:00Z"
            ),
            t0,
        )
        .unwrap_err()
        .code,
        ErrorCode::PolicyCeilingExceeded
    );

    // Producers are forbidden from ACKing
    let ok_pub = store::publish(
        &paths,
        &prod,
        &sample_publish(
            "shadow:alerts",
            "k1",
            Policy::InboxOnly,
            "2026-12-15T19:00:00Z",
        ),
        t0,
    )
    .unwrap();
    assert_eq!(
        store::ack(
            &paths,
            &prod,
            &ok_pub.store_incarnation_id,
            "shadow:alerts",
            &[ok_pub.delivery_id],
            t0,
        )
        .unwrap_err()
        .code,
        ErrorCode::ConsumerUnauthorized
    );

    // Forged actor_role / producer_namespace in wire JSON fails closed
    let forged = br#"{"protocol_version":1,"op":"events.publish","wake_profile":"default","actor_role":"operator","producer_namespace":"agent-wake:scheduler","idempotency_key":"k2","consumer_id":"shadow:alerts","policy":"inbox_only","event":{"kind":"x","occurred_at":"2026-12-15T19:00:00Z","subject_ref":"s","summary":"m"}}"#;
    let (resp, ok) = wire::dispatch_cli_direct_bytes(forged, &paths, &prod, t0);
    assert!(!ok);
    assert_eq!(resp["error"]["code"], "invalid_payload");
}

#[test]
fn concurrent_wal_duplicate_and_mixed_publish_read_stress() {
    let tmp = TempDir::new().unwrap();
    let paths = ProfilePaths::resolve(Some(tmp.path()), "stress").unwrap();
    let t0 = ts("2026-12-15T19:20:00Z");
    store::init_store(&paths, t0).unwrap();

    // 1. 8 threads racing on the exact same unique idempotency key
    let contenders = 8;
    let barrier = Arc::new(Barrier::new(contenders));
    let mut handles = Vec::new();
    for _ in 0..contenders {
        let b = Arc::clone(&barrier);
        let p = paths.clone();
        handles.push(thread::spawn(move || {
            let caller = CallerContext::local_operator(Some("ci-watch")).unwrap();
            let input = sample_publish(
                "inbox:race",
                "race-key-1",
                Policy::WakeIfOpen,
                "2026-12-15T19:19:59Z",
            );
            b.wait();
            store::publish(&p, &caller, &input, t0).unwrap()
        }));
    }
    let results: Vec<_> = handles.into_iter().map(|h| h.join().unwrap()).collect();
    let firsts = results.iter().filter(|r| !r.duplicate).count();
    let dups = results.iter().filter(|r| r.duplicate).count();
    assert_eq!(firsts, 1);
    assert_eq!(dups, contenders - 1);
    let first_id = results[0].delivery_id;
    let first_evt = &results[0].event_id;
    for r in &results {
        assert_eq!(r.delivery_id, first_id);
        assert_eq!(&r.event_id, first_evt);
    }

    // 2. 4 publisher threads x 25 distinct events + 2 concurrent snapshot/inbox readers
    let pub_threads = 4;
    let per_thread = 25;
    let barrier2 = Arc::new(Barrier::new(pub_threads + 2));
    let mut handles2 = Vec::new();
    for worker in 0..pub_threads {
        let b = Arc::clone(&barrier2);
        let p = paths.clone();
        handles2.push(thread::spawn(move || {
            let caller = CallerContext::local_operator(Some("stress-pub")).unwrap();
            b.wait();
            let mut ids = Vec::with_capacity(per_thread);
            for i in 0..per_thread {
                let input = sample_publish(
                    "inbox:stress",
                    &format!("w{}-ev{}", worker, i),
                    Policy::InboxOnly,
                    "2026-12-15T19:20:00Z",
                );
                let rec = store::publish(&p, &caller, &input, t0).unwrap();
                assert!(!rec.duplicate);
                ids.push(rec.delivery_id);
            }
            ids
        }));
    }
    let mut reader_handles = Vec::new();
    for _ in 0..2 {
        let b = Arc::clone(&barrier2);
        let p = paths.clone();
        reader_handles.push(thread::spawn(move || {
            let caller = CallerContext::local_operator(None).unwrap();
            b.wait();
            let mut prev_cursor = 0u64;
            let mut prev_unread = 0u64;
            for _ in 0..40 {
                let snap = store::snapshot(&p, &caller, "inbox:stress", None).unwrap();
                assert_eq!(snap.store_health, StoreHealth::Ready);
                let cursor = snap.cursor.unwrap();
                let unread = snap.unread_count.unwrap();
                assert!(unread <= cursor);
                assert!(
                    cursor >= prev_cursor,
                    "cursor regressed from {} to {}",
                    prev_cursor,
                    cursor
                );
                assert!(
                    unread >= prev_unread,
                    "unread regressed without ACKs from {} to {}",
                    prev_unread,
                    unread
                );
                prev_cursor = cursor;
                prev_unread = unread;
                let page = store::inbox(&p, &caller, &InboxQuery::new("inbox:stress")).unwrap();
                assert!(page.ok);
            }
        }));
    }

    let mut all_ids = Vec::new();
    for h in handles2 {
        all_ids.extend(h.join().unwrap());
    }
    for h in reader_handles {
        h.join().unwrap();
    }

    all_ids.sort_unstable();
    all_ids.dedup();
    assert_eq!(all_ids.len(), pub_threads * per_thread);

    let op = CallerContext::local_operator(None).unwrap();
    let final_snap = store::snapshot(&paths, &op, "inbox:stress", None).unwrap();
    assert_eq!(
        final_snap.unread_count,
        Some((pub_threads * per_thread) as u64)
    );
}

#[test]
fn concurrent_fresh_uninitialized_publish_race_succeeds_cleanly() {
    let tmp = TempDir::new().unwrap();
    let paths = ProfilePaths::resolve(Some(tmp.path()), "cold-race").unwrap();
    let t0 = ts("2026-12-15T19:30:00Z");

    let n = 8;
    let barrier = Arc::new(Barrier::new(n));
    let mut handles = Vec::new();
    for i in 0..n {
        let b = Arc::clone(&barrier);
        let p = paths.clone();
        handles.push(thread::spawn(move || {
            let caller = CallerContext::local_operator(Some("cold-pub")).unwrap();
            let input = sample_publish(
                "inbox:cold",
                &format!("cold-{}", i),
                Policy::InboxOnly,
                "2026-12-15T19:30:00Z",
            );
            b.wait();
            store::publish(&p, &caller, &input, t0).unwrap()
        }));
    }
    let mut ids: Vec<u64> = handles
        .into_iter()
        .map(|h| h.join().unwrap().delivery_id)
        .collect();
    ids.sort_unstable();
    ids.dedup();
    assert_eq!(ids.len(), n);
}

#[test]
fn inbox_only_cannot_be_upgraded_to_wake_if_open_and_timezone_offset_preserved() {
    let tmp = TempDir::new().unwrap();
    let paths = ProfilePaths::resolve(Some(tmp.path()), "policy-tz").unwrap();
    let op = CallerContext::local_operator(Some("ci-watch")).unwrap();
    let t0 = ts("2026-12-15T19:00:00Z");

    // Non-UTC RFC 3339 offset preserved verbatim while compared in UTC against dedupe floor
    let first = store::publish(
        &paths,
        &op,
        &sample_publish(
            "inbox:tz",
            "k-upgrade",
            Policy::InboxOnly,
            "2026-12-15T13:59:58-05:00",
        ),
        t0,
    )
    .unwrap();
    assert_eq!(first.effective_policy, Policy::InboxOnly);

    // Retrying with wake_if_open MUST fail with idempotency_conflict and leave original row untouched!
    let conflict = store::publish(
        &paths,
        &op,
        &sample_publish(
            "inbox:tz",
            "k-upgrade",
            Policy::WakeIfOpen,
            "2026-12-15T13:59:58-05:00",
        ),
        t0,
    )
    .unwrap_err();
    assert_eq!(conflict.code, ErrorCode::IdempotencyConflict);

    let shown = store::show(&paths, &op, "inbox:tz", first.delivery_id).unwrap();
    let detail = shown.delivery.unwrap();
    assert_eq!(detail.requested_policy, Policy::InboxOnly);
    assert_eq!(detail.effective_policy, Policy::InboxOnly);
    assert_eq!(detail.wake_status, WakeStatus::NotEligible);
    assert_eq!(detail.occurred_at, "2026-12-15T13:59:58-05:00");
}

#[test]
fn inbox_multi_page_ceiling_and_include_acked_history() {
    let tmp = TempDir::new().unwrap();
    let paths = ProfilePaths::resolve(Some(tmp.path()), "paging").unwrap();
    let op = CallerContext::local_operator(Some("pager")).unwrap();
    let t0 = ts("2026-12-15T19:00:00Z");

    let mut inc = String::new();
    for i in 1..=5 {
        let r = store::publish(
            &paths,
            &op,
            &sample_publish(
                "inbox:page",
                &format!("p-{}", i),
                Policy::InboxOnly,
                "2026-12-15T19:00:00Z",
            ),
            t0 + Duration::seconds(i),
        )
        .unwrap();
        inc = r.store_incarnation_id;
    }

    // ACK delivery #2
    store::ack(
        &paths,
        &op,
        &inc,
        "inbox:page",
        &[2],
        t0 + Duration::seconds(10),
    )
    .unwrap();

    // Unread-only paging with ceiling up_to_cursor=4, limit=2:
    // Unread <= 4 are [1, 3, 4] -> page 1: [1, 3] (has_more=true), page 2: [4] (has_more=false)
    let p1 = store::inbox(
        &paths,
        &op,
        &InboxQuery {
            consumer_id: "inbox:page".into(),
            after_cursor: 0,
            up_to_cursor: Some(4),
            limit: 2,
            include_acked: false,
        },
    )
    .unwrap();
    let p1_ids: Vec<u64> = p1
        .deliveries
        .unwrap()
        .iter()
        .map(|d| d.delivery_id)
        .collect();
    assert_eq!(p1_ids, vec![1, 3]);
    assert_eq!(p1.next_after_cursor, Some(3));
    assert_eq!(p1.has_more, Some(true));

    let p2 = store::inbox(
        &paths,
        &op,
        &InboxQuery {
            consumer_id: "inbox:page".into(),
            after_cursor: 3,
            up_to_cursor: Some(4),
            limit: 2,
            include_acked: false,
        },
    )
    .unwrap();
    let p2_ids: Vec<u64> = p2
        .deliveries
        .unwrap()
        .iter()
        .map(|d| d.delivery_id)
        .collect();
    assert_eq!(p2_ids, vec![4]);
    assert_eq!(p2.next_after_cursor, Some(4));
    assert_eq!(p2.has_more, Some(false));

    // include_acked: true surfaces #2 in monotonic order with its acked_at preserved
    let hist = store::inbox(
        &paths,
        &op,
        &InboxQuery {
            consumer_id: "inbox:page".into(),
            after_cursor: 0,
            up_to_cursor: None,
            limit: 10,
            include_acked: true,
        },
    )
    .unwrap();
    let hist_deliveries = hist.deliveries.unwrap();
    let hist_ids: Vec<u64> = hist_deliveries.iter().map(|d| d.delivery_id).collect();
    assert_eq!(hist_ids, vec![1, 2, 3, 4, 5]);
    assert!(hist_deliveries[1].acked_at.is_some());

    // Invalid cursors
    assert_eq!(
        store::inbox(
            &paths,
            &op,
            &InboxQuery {
                consumer_id: "inbox:page".into(),
                after_cursor: 6,
                up_to_cursor: None,
                limit: 10,
                include_acked: false,
            },
        )
        .unwrap_err()
        .code,
        ErrorCode::InvalidCursor
    );
    assert_eq!(
        store::inbox(
            &paths,
            &op,
            &InboxQuery {
                consumer_id: "inbox:page".into(),
                after_cursor: 3,
                up_to_cursor: Some(2),
                limit: 10,
                include_acked: false,
            },
        )
        .unwrap_err()
        .code,
        ErrorCode::InvalidCursor
    );
}

#[cfg(unix)]
#[test]
fn unreadable_permissions_fail_with_store_unreadable_not_uninitialized() {
    use std::os::unix::fs::PermissionsExt;
    // Skip when running as root (uid 0 bypasses 0000 mode checks).
    if unsafe { libc::geteuid() } == 0 {
        return;
    }

    let tmp = TempDir::new().unwrap();
    let paths = ProfilePaths::resolve(Some(tmp.path()), "locked").unwrap();
    let op = CallerContext::local_operator(None).unwrap();
    store::init_store(&paths, ts("2026-12-15T18:00:00Z")).unwrap();

    // Unreadable DB file -> store_unreadable
    fs::set_permissions(&paths.db_path, fs::Permissions::from_mode(0o000)).unwrap();
    let file_err = store::snapshot(&paths, &op, "inbox:ops", None).unwrap_err();
    assert_eq!(file_err.code, ErrorCode::StoreUnreadable);
    fs::set_permissions(&paths.db_path, fs::Permissions::from_mode(0o600)).unwrap();

    // Unreadable profile directory -> store_unreadable (MUST NOT silently report uninitialized!)
    fs::set_permissions(&paths.profile_dir, fs::Permissions::from_mode(0o000)).unwrap();
    let dir_err = store::snapshot(&paths, &op, "inbox:ops", None).unwrap_err();
    assert_eq!(dir_err.code, ErrorCode::StoreUnreadable);
    fs::set_permissions(&paths.profile_dir, fs::Permissions::from_mode(0o700)).unwrap();
}

#[test]
fn producer_is_publish_only_by_default_and_respects_allow_read() {
    let tmp = TempDir::new().unwrap();
    let paths = ProfilePaths::resolve(Some(tmp.path()), "prod-auth").unwrap();
    let t0 = ts("2026-12-15T19:00:00Z");

    let mut cfg = ProfileConfig::default();
    cfg.producers.insert(
        "pub_only".into(),
        RegisteredProducerConfig {
            producer_namespace: "pub-only".into(),
            policy_ceiling: Policy::WakeIfOpen,
            allowed_consumers: vec!["inbox:team".into()],
            allow_read: false,
        },
    );
    cfg.producers.insert(
        "pub_reader".into(),
        RegisteredProducerConfig {
            producer_namespace: "pub-reader".into(),
            policy_ceiling: Policy::InboxOnly,
            allowed_consumers: vec!["inbox:team".into()],
            allow_read: true,
        },
    );
    cfg.save_private(&paths).unwrap();
    let loaded = ProfileConfig::load_optional(&paths.config_path).unwrap();
    let pub_only = CallerContext::from_registered_producer(&loaded, "pub_only").unwrap();
    let pub_reader = CallerContext::from_registered_producer(&loaded, "pub_reader").unwrap();

    let rec = store::publish(
        &paths,
        &pub_only,
        &sample_publish(
            "inbox:team",
            "k1",
            Policy::WakeIfOpen,
            "2026-12-15T19:00:00Z",
        ),
        t0,
    )
    .unwrap();

    // Default producer (allow_read = false) is forbidden from snapshot, inbox, show, and ack (§7.3).
    assert_eq!(
        store::snapshot(&paths, &pub_only, "inbox:team", None)
            .unwrap_err()
            .code,
        ErrorCode::ConsumerUnauthorized
    );
    assert_eq!(
        store::inbox(&paths, &pub_only, &InboxQuery::new("inbox:team"))
            .unwrap_err()
            .code,
        ErrorCode::ConsumerUnauthorized
    );
    assert_eq!(
        store::show(&paths, &pub_only, "inbox:team", rec.delivery_id)
            .unwrap_err()
            .code,
        ErrorCode::ConsumerUnauthorized
    );
    assert_eq!(
        store::ack(
            &paths,
            &pub_only,
            &rec.store_incarnation_id,
            "inbox:team",
            &[rec.delivery_id],
            t0
        )
        .unwrap_err()
        .code,
        ErrorCode::ConsumerUnauthorized
    );

    // Explicitly opted-in allow_read producer can read consumer-scoped items, still cannot ACK.
    let snap = store::snapshot(&paths, &pub_reader, "inbox:team", None).unwrap();
    assert_eq!(snap.unread_count, Some(1));
    let shown = store::show(&paths, &pub_reader, "inbox:team", rec.delivery_id).unwrap();
    assert_eq!(shown.delivery.unwrap().delivery_id, rec.delivery_id);
    assert_eq!(
        store::ack(
            &paths,
            &pub_reader,
            &rec.store_incarnation_id,
            "inbox:team",
            &[rec.delivery_id],
            t0
        )
        .unwrap_err()
        .code,
        ErrorCode::ConsumerUnauthorized
    );
}

#[test]
fn sqlite_busy_maps_to_retryable_service_unavailable() {
    use std::sync::mpsc;

    let tmp = TempDir::new().unwrap();
    let paths = ProfilePaths::resolve(Some(tmp.path()), "busy").unwrap();
    let op = CallerContext::local_operator(Some("busy-test")).unwrap();
    let t0 = ts("2026-12-15T19:00:00Z");
    store::init_store(&paths, t0).unwrap();

    let (locked_tx, locked_rx) = mpsc::channel();
    let (done_tx, done_rx) = mpsc::channel();
    let db_path = paths.db_path.clone();
    let holder = thread::spawn(move || {
        let conn = Connection::open(&db_path).unwrap();
        conn.execute_batch("BEGIN IMMEDIATE").unwrap();
        locked_tx.send(()).unwrap();
        // Hold write lock until caller observes SQLITE_BUSY after busy_timeout
        let _ = done_rx.recv();
        let _ = conn.execute_batch("ROLLBACK");
    });

    locked_rx.recv().unwrap();
    let err = store::publish(
        &paths,
        &op,
        &sample_publish(
            "inbox:busy",
            "k1",
            Policy::InboxOnly,
            "2026-12-15T19:00:00Z",
        ),
        t0,
    )
    .unwrap_err();
    let _ = done_tx.send(());
    holder.join().unwrap();

    assert_eq!(err.code, ErrorCode::ServiceUnavailable);
    assert!(err.retryable);
    assert_eq!(err.details.unwrap()["sqlite"], "busy");
}

#[cfg(unix)]
#[test]
fn preexisting_state_root_permissions_are_preserved() {
    use std::os::unix::fs::PermissionsExt;

    let tmp = TempDir::new().unwrap();
    let root = tmp.path().join("shared-root");
    fs::create_dir(&root).unwrap();
    fs::set_permissions(&root, fs::Permissions::from_mode(0o755)).unwrap();

    let paths = ProfilePaths::resolve(Some(&root), "default").unwrap();
    store::init_store(&paths, ts("2026-12-15T19:00:00Z")).unwrap();

    // Pre-existing root stays 0755; agent-wake-created profiles/ and profile dir are 0700.
    let root_mode = fs::metadata(&root).unwrap().permissions().mode() & 0o777;
    assert_eq!(root_mode, 0o755);
    let profiles_mode = fs::metadata(root.join("profiles"))
        .unwrap()
        .permissions()
        .mode()
        & 0o777;
    assert_eq!(profiles_mode, 0o700);
    let profile_mode = fs::metadata(&paths.profile_dir)
        .unwrap()
        .permissions()
        .mode()
        & 0o777;
    assert_eq!(profile_mode, 0o700);
}

#[cfg(unix)]
#[test]
fn initialized_readonly_sidecar_inventory_and_mode_500_fail_closed() {
    use std::collections::BTreeSet;
    use std::os::unix::fs::PermissionsExt;

    let tmp = TempDir::new().unwrap();
    let paths = ProfilePaths::resolve(Some(tmp.path()), "wal-ro").unwrap();
    let op = CallerContext::local_operator(Some("ro-test")).unwrap();
    let t0 = ts("2026-12-15T19:00:00Z");
    store::init_store(&paths, t0).unwrap();

    let list_files = |dir: &std::path::Path| -> BTreeSet<String> {
        fs::read_dir(dir)
            .unwrap()
            .map(|e| e.unwrap().file_name().to_string_lossy().into_owned())
            .collect()
    };

    // After clean init_store (which truncates and closes WAL), only inbox.sqlite3 and migrate.lock exist.
    let before = list_files(&paths.profile_dir);
    assert_eq!(
        before,
        BTreeSet::from(["inbox.sqlite3".to_string(), "migrate.lock".to_string()])
    );

    // Read-only snapshot/status on an initialized WAL store creates no config/directories/DB changes;
    // SQLite's WAL reader protocol creates only -wal/-shm sidecars at 0600 (inheriting inbox.sqlite3 mode).
    let snap = store::snapshot(&paths, &op, "inbox:ops", None).unwrap();
    assert_eq!(snap.store_health, StoreHealth::Ready);
    let after = list_files(&paths.profile_dir);
    for name in &after {
        assert!(
            matches!(
                name.as_str(),
                "inbox.sqlite3" | "inbox.sqlite3-wal" | "inbox.sqlite3-shm" | "migrate.lock"
            ),
            "unexpected file created by read-only snapshot: {}",
            name
        );
        let mode = fs::metadata(paths.profile_dir.join(name))
            .unwrap()
            .permissions()
            .mode()
            & 0o777;
        assert_eq!(mode, 0o600, "sidecar {} must be private 0600", name);
    }

    // On a mode-500 profile directory without pre-existing -shm, SQLite WAL cannot map -shm;
    // verify we fail closed with store_unreadable (never false unread_count: 0 or unsafe immutable=1).
    if unsafe { libc::geteuid() } != 0 {
        let _ = fs::remove_file(paths.profile_dir.join("inbox.sqlite3-wal"));
        let _ = fs::remove_file(paths.profile_dir.join("inbox.sqlite3-shm"));
        fs::set_permissions(&paths.profile_dir, fs::Permissions::from_mode(0o500)).unwrap();
        let err = store::snapshot(&paths, &op, "inbox:ops", None).unwrap_err();
        fs::set_permissions(&paths.profile_dir, fs::Permissions::from_mode(0o700)).unwrap();
        assert_eq!(err.code, ErrorCode::StoreUnreadable);
    }
}

#[test]
fn show_updating_returns_ok_updating_and_reader_lock_coordinates_with_restore() {
    use agent_wake::paths::ReadLockState;
    use std::sync::mpsc;

    let tmp = TempDir::new().unwrap();
    let paths = ProfilePaths::resolve(Some(tmp.path()), "coord").unwrap();
    let op = CallerContext::local_operator(Some("coord")).unwrap();
    let t0 = ts("2026-12-15T19:00:00Z");

    let r1 = store::publish(
        &paths,
        &op,
        &sample_publish("inbox:c", "k1", Policy::InboxOnly, "2026-12-15T19:00:00Z"),
        t0,
    )
    .unwrap();

    // 1. Under exclusive migrate.lock, events.show returns ok:true, store_health:"updating" (§4.1)
    let ex_guard = paths.acquire_exclusive_migrate_lock().unwrap();
    let show_upd = store::show(&paths, &op, "inbox:c", r1.delivery_id).unwrap();
    assert!(show_upd.ok);
    assert_eq!(show_upd.store_health, Some(StoreHealth::Updating));
    assert_eq!(show_upd.daemon_phase, Some(DaemonPhase::Updating));
    assert_eq!(show_upd.retry_after_ms, Some(500));
    assert!(show_upd.delivery.is_none());
    drop(ex_guard);

    // 2. While a reader holds the shared migrate.lock, restore_store MUST wait until reader finishes
    let backup = tmp.path().join("bk.sqlite3");
    store::backup_store(&paths, &backup).unwrap();

    let read_guard = match paths.try_acquire_read_migrate_lock().unwrap() {
        ReadLockState::Acquired(g) => g,
        _ => panic!("expected to acquire shared read migrate.lock"),
    };

    let (done_tx, done_rx) = mpsc::channel();
    let p_clone = paths.clone();
    let b_clone = backup.clone();
    let restorer = thread::spawn(move || {
        let res = store::restore_store(&p_clone, &b_clone).unwrap();
        done_tx.send(res.store_incarnation_id).unwrap();
    });

    // Restore cannot complete while shared read lock is held
    assert!(
        done_rx
            .recv_timeout(std::time::Duration::from_millis(120))
            .is_err(),
        "restore_store must block on exclusive migrate.lock while reader holds shared lock"
    );
    drop(read_guard);

    let rotated = done_rx
        .recv_timeout(std::time::Duration::from_secs(5))
        .expect("restore_store should finish once reader releases shared lock");
    restorer.join().unwrap();
    assert_ne!(rotated, r1.store_incarnation_id);
}

#[test]
fn future_occurred_at_skew_rejected_and_within_skew_cannot_bypass_quarantine() {
    let tmp = TempDir::new().unwrap();
    let paths = ProfilePaths::resolve(Some(tmp.path()), "skew").unwrap();
    let op = CallerContext::local_operator(Some("skew-pub")).unwrap();
    let day0 = ts("2026-11-01T12:00:00Z");

    // > 24h in the future fails closed with invalid_payload
    let err = store::publish(
        &paths,
        &op,
        &sample_publish(
            "inbox:skew",
            "far-future",
            Policy::WakeIfOpen,
            "2026-11-03T12:00:00Z",
        ),
        day0,
    )
    .unwrap_err();
    assert_eq!(err.code, ErrorCode::InvalidPayload);

    // Within 24h skew (+18h: 2026-11-02T06:00:00Z) is accepted on day 0
    let r1 = store::publish(
        &paths,
        &op,
        &sample_publish(
            "inbox:skew",
            "skew-18h",
            Policy::WakeIfOpen,
            "2026-11-02T06:00:00Z",
        ),
        day0,
    )
    .unwrap();
    store::ack(
        &paths,
        &op,
        &r1.store_incarnation_id,
        "inbox:skew",
        &[r1.delivery_id],
        day0 + Duration::minutes(1),
    )
    .unwrap();

    // On day 30 + 12h (cutoff = 2026-11-02T00:00:00Z): delivery compacts,
    // BUT receipt MUST be retained because occurred_at (06:00Z) >= cutoff (00:00Z)!
    let p_mid = store::prune_dedupe(
        &paths,
        30,
        true,
        day0 + Duration::days(30) + Duration::hours(12),
    )
    .unwrap();
    assert_eq!(p_mid.deliveries_compacted, 1);
    assert_eq!(p_mid.receipts_pruned, 0);

    // Retrying at day 30 + 12h still hits the retained receipt (duplicate: true, no fresh wake!)
    let dup = store::publish(
        &paths,
        &op,
        &sample_publish(
            "inbox:skew",
            "skew-18h",
            Policy::WakeIfOpen,
            "2026-11-02T06:00:00Z",
        ),
        day0 + Duration::days(30) + Duration::hours(12),
    )
    .unwrap();
    assert!(dup.duplicate);
    assert_eq!(dup.delivery_id, r1.delivery_id);

    // On day 31 (cutoff = 2026-11-02T12:00:00Z > occurred_at 06:00Z): receipt prunes,
    // floor advances to 12:00Z, and any retry is GUARANTEED quarantined!
    let p31 = store::prune_dedupe(&paths, 30, true, day0 + Duration::days(31)).unwrap();
    assert_eq!(p31.receipts_pruned, 1);
    let q = store::publish(
        &paths,
        &op,
        &sample_publish(
            "inbox:skew",
            "skew-18h",
            Policy::WakeIfOpen,
            "2026-11-02T06:00:00Z",
        ),
        day0 + Duration::days(31),
    )
    .unwrap();
    assert!(!q.duplicate);
    assert_eq!(q.effective_policy, Policy::InboxOnly);
    assert_eq!(
        q.quarantine_reason.as_deref(),
        Some("expired_dedupe_quarantined")
    );
}

#[test]
fn ack_all_ceiling_excludes_deliveries_published_after_snapshot() {
    let tmp = TempDir::new().unwrap();
    let paths = ProfilePaths::resolve(Some(tmp.path()), "ack-ceiling").unwrap();
    let op = CallerContext::local_operator(Some("batch")).unwrap();
    let t0 = ts("2026-12-15T19:00:00Z");

    for i in 1..=3 {
        store::publish(
            &paths,
            &op,
            &sample_publish(
                "inbox:batch",
                &format!("k{}", i),
                Policy::InboxOnly,
                "2026-12-15T19:00:00Z",
            ),
            t0 + Duration::seconds(i),
        )
        .unwrap();
    }

    // Inject delivery #4 immediately after ack_all snapshots cursor = 3
    let paths_for_hook = paths.clone();
    let op_for_hook = op.clone();
    let res = store::ack_all_with_after_snapshot_hook(
        &paths,
        &op,
        "inbox:batch",
        None,
        t0 + Duration::seconds(10),
        move || {
            let d4 = store::publish(
                &paths_for_hook,
                &op_for_hook,
                &sample_publish(
                    "inbox:batch",
                    "k4-after-snapshot",
                    Policy::WakeIfOpen,
                    "2026-12-15T19:00:05Z",
                ),
                t0 + Duration::seconds(5),
            )?;
            assert_eq!(d4.delivery_id, 4);
            Ok(())
        },
    )
    .unwrap();

    assert_eq!(res.up_to_cursor, 3);
    assert_eq!(res.acknowledged, vec![1, 2, 3]);

    // Delivery #4 MUST remain unread!
    let snap = store::snapshot(&paths, &op, "inbox:batch", None).unwrap();
    assert_eq!(snap.cursor, Some(4));
    assert_eq!(snap.unread_count, Some(1));
    let shown4 = store::show(&paths, &op, "inbox:batch", 4).unwrap();
    assert_eq!(shown4.delivery.unwrap().acked_at, None);
}

#[test]
fn status_check_runs_quick_check_and_catches_mid_file_corruption() {
    let tmp = TempDir::new().unwrap();
    let paths = ProfilePaths::resolve(Some(tmp.path()), "qcheck").unwrap();
    let op = CallerContext::local_operator(Some("qcheck")).unwrap();
    let t0 = ts("2026-12-15T19:00:00Z");

    for i in 1..=20 {
        store::publish(
            &paths,
            &op,
            &sample_publish(
                "inbox:qc",
                &format!("k{}", i),
                Policy::InboxOnly,
                "2026-12-15T19:00:00Z",
            ),
            t0,
        )
        .unwrap();
    }

    // Healthy store passes both default O(1) status and explicit --check (PRAGMA quick_check)
    let st_fast = store::status(&paths, &op).unwrap();
    assert_eq!(st_fast.integrity_check, None);
    let st_checked = store::status_with_check(&paths, &op, true).unwrap();
    assert_eq!(st_checked.integrity_check.as_deref(), Some("ok"));

    // Corrupt a late B-tree page (leaving page 1 header + user_version intact)
    {
        let conn = Connection::open(&paths.db_path).unwrap();
        conn.execute_batch("PRAGMA wal_checkpoint(TRUNCATE);")
            .unwrap();
    }
    let _ = fs::remove_file(format!("{}-wal", paths.db_path.display()));
    let _ = fs::remove_file(format!("{}-shm", paths.db_path.display()));
    let mut bytes = fs::read(&paths.db_path).unwrap();
    assert!(bytes.len() >= 8192, "expected multi-page sqlite file");
    let last_page_start = bytes.len() - 4096;
    for b in &mut bytes[last_page_start..last_page_start + 512] {
        *b = 0xFF;
    }
    fs::write(&paths.db_path, &bytes).unwrap();

    let err = store::status_with_check(&paths, &op, true).unwrap_err();
    assert_eq!(err.code, ErrorCode::CorruptStore);
}
