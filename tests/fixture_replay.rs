use agent_wake::config::CallerContext;
use agent_wake::jcs::canonical_publish_digest;
use agent_wake::model::{EventInput, Policy, SessionRef, TargetScope};
use agent_wake::notice::render_static_notice;
use agent_wake::paths::ProfilePaths;
use agent_wake::scheduler;
use agent_wake::store;
use agent_wake::timers;
use agent_wake::wire;
use chrono::{DateTime, Utc};
use rusqlite::Connection;
use serde_json::{Map, Value};
use std::fs;
use std::path::PathBuf;
use std::str::FromStr;
use std::sync::{Arc, Barrier};
use std::thread;
use tempfile::TempDir;

fn fixtures_dir() -> PathBuf {
    PathBuf::from(env!("CARGO_MANIFEST_DIR"))
        .join("fixtures")
        .join("protocol")
}

fn load_fixture(name: &str) -> Value {
    let path = fixtures_dir().join(name);
    let raw = fs::read_to_string(&path).unwrap_or_else(|e| panic!("read {:?}: {}", path, e));
    serde_json::from_str(&raw).unwrap_or_else(|e| panic!("parse {:?}: {}", path, e))
}

fn ts(s: &str) -> DateTime<Utc> {
    DateTime::parse_from_rfc3339(s).unwrap().with_timezone(&Utc)
}

fn caller_from_fixture_context(ctx: &Value) -> CallerContext {
    let boundary = ctx["boundary"].as_str().unwrap();
    match boundary {
        "local_operator_cli" => CallerContext::local_operator(Some("operator")).unwrap(),
        "registered_producer" => {
            let ns = ctx["producer_namespace"].as_str().unwrap().to_string();
            let ceiling = Policy::from_str(ctx["policy_ceiling"].as_str().unwrap()).unwrap();
            let allowed = ctx["allowed_consumers"]
                .as_array()
                .unwrap()
                .iter()
                .map(|v| v.as_str().unwrap().to_string())
                .collect();
            CallerContext::RegisteredProducer {
                name: ns.clone(),
                producer_namespace: ns,
                policy_ceiling: ceiling,
                allowed_consumers: allowed,
                allow_read: false,
            }
        }
        "bound_mcp" | "bound_adapter" => {
            let consumer = ctx["consumer_id"].as_str().unwrap();
            let session_ref = ctx.get("session_ref").and_then(|sr| {
                if sr.is_null() {
                    None
                } else {
                    Some(SessionRef {
                        harness: sr["harness"].as_str().unwrap().into(),
                        host_profile: sr["host_profile"].as_str().unwrap().into(),
                        session_id: sr["session_id"].as_str().unwrap().into(),
                    })
                }
            });
            CallerContext::bound_direct(consumer, session_ref, None, Policy::WakeIfOpen).unwrap()
        }
        other => panic!("unsupported caller boundary in fixture: {}", other),
    }
}

fn event_input_from_req(req: &Value) -> EventInput {
    let ev = &req["event"];
    let details: Map<String, Value> = ev
        .get("details")
        .and_then(|v| v.as_object())
        .cloned()
        .unwrap_or_default();
    EventInput {
        kind: ev["kind"].as_str().unwrap().into(),
        occurred_at: ev["occurred_at"].as_str().unwrap().into(),
        subject_ref: ev["subject_ref"].as_str().unwrap().into(),
        summary: ev["summary"].as_str().unwrap().into(),
        details,
    }
}

#[test]
fn all_eight_protocol_fixtures_parse_and_validate_version_and_static_notices() {
    let files = [
        "handshake-and-errors.json",
        "story-1-deployment-timer-open.json",
        "story-1-deployment-timer-closed-resume.json",
        "story-2-ci-watch-open-and-backlog.json",
        "trace-competing-clients.json",
        "trace-crash-after-submission.json",
        "trace-duplicate-publish.json",
        "trace-headless-and-capability-gaps.json",
    ];

    for file in files {
        let doc = load_fixture(file);
        assert_eq!(doc["protocol_version"], 1, "fixture {}", file);
    }

    // Non-circular static notice verification: derive inputs from fixture step/request/actor fields,
    // never by parsing the expected notice_text back into render_static_notice.
    let s1 = load_fixture("story-1-deployment-timer-open.json");
    let s1_step3 = &s1["steps"][2];
    assert_eq!(
        render_static_notice(
            s1_step3["response"]["attempt_id"].as_str().unwrap(),
            s1["actors"]["consumer_id"].as_str().unwrap(),
            1,
            &[101],
        )
        .unwrap(),
        s1_step3["response"]["notice_text"].as_str().unwrap()
    );

    let s2 = load_fixture("story-2-ci-watch-open-and-backlog.json");
    let s2_consumer = s2["actors"]["consumer_id"].as_str().unwrap();
    let s2_step2 = &s2["steps"][1];
    assert_eq!(
        render_static_notice(
            s2_step2["response"]["attempt_id"].as_str().unwrap(),
            s2_consumer,
            1,
            &[201],
        )
        .unwrap(),
        s2_step2["response"]["notice_text"].as_str().unwrap()
    );
    let s2_step11 = &s2["steps"][10];
    let s2_notice_203 = s2_step11["response"]["notice_text"].as_str().unwrap();
    assert_eq!(
        render_static_notice(
            s2_step11["response"]["attempt_id"].as_str().unwrap(),
            s2_consumer,
            2,
            &[203],
        )
        .unwrap(),
        s2_notice_203
    );
    // Untrusted event text from step 8 (#202) and step 10 (#203) MUST NEVER leak into static notices.
    assert!(!s2_notice_203.contains("deploy to prod"));
    assert!(!s2_notice_203.contains("--force"));

    let competing = load_fixture("trace-competing-clients.json");
    let scen_a_claim = &competing["scenarios"][0]["steps"][2]["contenders"][0];
    assert_eq!(
        render_static_notice(
            scen_a_claim["response"]["attempt_id"].as_str().unwrap(),
            scen_a_claim["request"]["consumer_id"].as_str().unwrap(),
            1,
            &[401],
        )
        .unwrap(),
        scen_a_claim["response"]["notice_text"].as_str().unwrap()
    );
    let scen_b_steps = competing["scenarios"][1]["steps"].as_array().unwrap();
    assert_eq!(
        render_static_notice(
            scen_b_steps[0]["response"]["attempt_id"].as_str().unwrap(),
            scen_b_steps[0]["request"]["consumer_id"].as_str().unwrap(),
            2,
            &[404],
        )
        .unwrap(),
        scen_b_steps[0]["response"]["notice_text"].as_str().unwrap()
    );
    assert_eq!(
        render_static_notice(
            scen_b_steps[3]["response"]["attempt_id"].as_str().unwrap(),
            scen_b_steps[3]["request"]["consumer_id"].as_str().unwrap(),
            3,
            &[402, 403],
        )
        .unwrap(),
        scen_b_steps[3]["response"]["notice_text"].as_str().unwrap()
    );

    let crash = load_fixture("trace-crash-after-submission.json");
    let crash_c_step2 = &crash["scenarios"][2]["steps"][1];
    assert_eq!(
        render_static_notice(
            crash_c_step2["response"]["attempt_id"].as_str().unwrap(),
            crash_c_step2["request"]["consumer_id"].as_str().unwrap(),
            2,
            &[302],
        )
        .unwrap(),
        crash_c_step2["response"]["notice_text"].as_str().unwrap()
    );
}

#[test]
fn replay_trace_duplicate_publish_all_steps_and_rfc8785_vectors() {
    let doc = load_fixture("trace-duplicate-publish.json");
    let vec_obj = &doc["canonicalization_vector"];
    let steps = doc["steps"].as_array().unwrap();

    let tmp = TempDir::new().unwrap();
    let paths = ProfilePaths::resolve(Some(tmp.path()), "default").unwrap();
    // Initialize store at 2026-12-15T18:00:00Z so dedupe_retained_since == 2026-11-15T18:00:00Z!
    let init = store::init_store(&paths, ts("2026-12-15T18:00:00Z")).unwrap();
    assert_eq!(init.dedupe_retained_since, "2026-11-15T18:00:00Z");

    // Step 1: initial publish (lost reply simulated by caller discarding receipt)
    let s1 = &steps[0];
    let s1_req = &s1["request"];
    let s1_caller = caller_from_fixture_context(&s1["caller_context"]);
    let (jcs_base, sha_base) = canonical_publish_digest(
        &event_input_from_req(s1_req),
        Policy::from_str(s1_req["policy"].as_str().unwrap()).unwrap(),
        &TargetScope::Consumer,
    )
    .unwrap();
    assert_eq!(
        jcs_base,
        vec_obj["canonical_jcs_bytes_base"].as_str().unwrap()
    );
    assert_eq!(sha_base, vec_obj["canonical_sha256_base"].as_str().unwrap());

    let (resp1, ok1) = wire::dispatch_cli_direct_bytes(
        serde_json::to_vec(s1_req).unwrap().as_slice(),
        &paths,
        &s1_caller,
        ts(s1["timestamp"].as_str().unwrap()),
    );
    assert!(ok1);
    assert_eq!(resp1["duplicate"], false);
    assert_eq!(
        resp1["canonical_sha256"],
        s1["assertions"]["committed_canonical_sha256"]
    );
    let committed_id_1 = resp1["delivery_id"].as_u64().unwrap();
    let committed_evt_1 = resp1["event_id"].as_str().unwrap().to_string();

    // Step 2: retry with reordered JSON keys -> exact original receipt, duplicate: true
    let s2 = &steps[1];
    let s2_caller = caller_from_fixture_context(&s2["caller_context"]);
    let (resp2, ok2) = wire::dispatch_cli_direct_bytes(
        serde_json::to_vec(&s2["request"]).unwrap().as_slice(),
        &paths,
        &s2_caller,
        ts(s2["timestamp"].as_str().unwrap()),
    );
    assert!(ok2);
    assert_eq!(resp2["delivery_id"], committed_id_1);
    assert_eq!(resp2["event_id"], committed_evt_1);
    assert_eq!(resp2["duplicate"], true);
    assert_eq!(
        resp2["canonical_sha256"],
        s2["response"]["canonical_sha256"]
    );
    assert_eq!(resp2["requested_policy"], "wake_if_open");
    assert_eq!(resp2["effective_policy"], "wake_if_open");

    // Step 3: policy-only conflict -> idempotency_conflict with exact incoming_canonical_sha256
    let s3 = &steps[2];
    let s3_caller = caller_from_fixture_context(&s3["caller_context"]);
    let (resp3, ok3) = wire::dispatch_cli_direct_bytes(
        serde_json::to_vec(&s3["request"]).unwrap().as_slice(),
        &paths,
        &s3_caller,
        ts(s3["timestamp"].as_str().unwrap()),
    );
    assert!(!ok3);
    assert_eq!(resp3["error"]["code"], "idempotency_conflict");
    assert_eq!(resp3["error"]["retryable"], false);
    assert_eq!(
        resp3["error"]["details"]["existing_delivery_id"],
        committed_id_1
    );
    assert_eq!(
        resp3["error"]["details"]["existing_canonical_sha256"],
        vec_obj["canonical_sha256_base"]
    );
    assert_eq!(
        resp3["error"]["details"]["incoming_canonical_sha256"],
        vec_obj["canonical_sha256_policy_only_inbox"]
    );

    // Step 4: payload-change conflict -> idempotency_conflict with exact incoming_canonical_sha256
    let s4 = &steps[3];
    let s4_caller = caller_from_fixture_context(&s4["caller_context"]);
    let (resp4, ok4) = wire::dispatch_cli_direct_bytes(
        serde_json::to_vec(&s4["request"]).unwrap().as_slice(),
        &paths,
        &s4_caller,
        ts(s4["timestamp"].as_str().unwrap()),
    );
    assert!(!ok4);
    assert_eq!(resp4["error"]["code"], "idempotency_conflict");
    assert_eq!(
        resp4["error"]["details"]["incoming_canonical_sha256"],
        vec_obj["canonical_sha256_payload_changed"]
    );

    // Step 5: second recipient -> independent delivery_id & event_id, duplicate: false
    let s5 = &steps[4];
    let s5_caller = caller_from_fixture_context(&s5["caller_context"]);
    let (resp5, ok5) = wire::dispatch_cli_direct_bytes(
        serde_json::to_vec(&s5["request"]).unwrap().as_slice(),
        &paths,
        &s5_caller,
        ts(s5["timestamp"].as_str().unwrap()),
    );
    assert!(ok5);
    assert_eq!(resp5["duplicate"], false);
    assert_ne!(resp5["delivery_id"], committed_id_1);
    assert_ne!(resp5["event_id"], committed_evt_1);
    assert_eq!(
        resp5["canonical_sha256"],
        s5["response"]["canonical_sha256"]
    );

    // Step 6: post-ACK duplicate retry preserves original acked_at
    let s6 = &steps[5];
    let op = CallerContext::local_operator(None).unwrap();
    let ack_ts = s6["initial_state"]["delivery_201_acked_at"]
        .as_str()
        .unwrap();
    store::ack(
        &paths,
        &op,
        &init.store_incarnation_id,
        s6["request"]["consumer_id"].as_str().unwrap(),
        &[committed_id_1],
        ts(ack_ts),
    )
    .unwrap();
    let s6_caller = caller_from_fixture_context(&s6["caller_context"]);
    let (resp6, ok6) = wire::dispatch_cli_direct_bytes(
        serde_json::to_vec(&s6["request"]).unwrap().as_slice(),
        &paths,
        &s6_caller,
        ts(s6["timestamp"].as_str().unwrap()),
    );
    assert!(ok6);
    assert_eq!(resp6["duplicate"], true);
    assert_eq!(resp6["delivery_id"], committed_id_1);
    let shown = store::show(
        &paths,
        &op,
        s6["request"]["consumer_id"].as_str().unwrap(),
        committed_id_1,
    )
    .unwrap();
    assert_eq!(shown.delivery.unwrap().acked_at.as_deref(), Some(ack_ts));

    // Step 7: expired dedupe-floor quarantine
    let s7 = &steps[6];
    let s7_caller = caller_from_fixture_context(&s7["caller_context"]);
    let (resp7, ok7) = wire::dispatch_cli_direct_bytes(
        serde_json::to_vec(&s7["request"]).unwrap().as_slice(),
        &paths,
        &s7_caller,
        ts(s7["timestamp"].as_str().unwrap()),
    );
    assert!(ok7);
    assert_eq!(resp7["requested_policy"], "wake_if_open");
    assert_eq!(resp7["effective_policy"], "inbox_only");
    assert_eq!(resp7["quarantine_reason"], "expired_dedupe_quarantined");
    assert_eq!(
        resp7["canonical_sha256"],
        s7["response"]["canonical_sha256"]
    );
    assert_eq!(resp7["duplicate"], false);
    let q_id = resp7["delivery_id"].as_u64().unwrap();
    let shown_q = store::show(
        &paths,
        &op,
        s7["request"]["consumer_id"].as_str().unwrap(),
        q_id,
    )
    .unwrap();
    assert_eq!(
        shown_q.delivery.unwrap().wake_status.as_str(),
        "not_eligible"
    );

    // Step 8: simultaneous concurrent first-insert race (contenders A & B)
    let s8 = &steps[7];
    let contenders = s8["concurrent_contenders"].as_array().unwrap();
    let barrier = Arc::new(Barrier::new(2));
    let mut handles = Vec::new();
    for c in contenders {
        let b = Arc::clone(&barrier);
        let p = paths.clone();
        let req_bytes = serde_json::to_vec(&c["request"]).unwrap();
        let caller = caller_from_fixture_context(&c["caller_context"]);
        let t = ts(s8["timestamp"].as_str().unwrap());
        let expected_sha = c["response"]["canonical_sha256"]
            .as_str()
            .unwrap()
            .to_string();
        handles.push(thread::spawn(move || {
            b.wait();
            let (resp, ok) = wire::dispatch_cli_direct_bytes(&req_bytes, &p, &caller, t);
            assert!(ok);
            assert_eq!(resp["canonical_sha256"], expected_sha);
            resp
        }));
    }
    let r_a = handles.remove(0).join().unwrap();
    let r_b = handles.remove(0).join().unwrap();
    assert_eq!(r_a["delivery_id"], r_b["delivery_id"]);
    assert_eq!(r_a["event_id"], r_b["event_id"]);
    assert_ne!(r_a["duplicate"], r_b["duplicate"]);
}

#[test]
fn replay_story_2_cli_direct_publish_show_ack_and_hashes() {
    let doc = load_fixture("story-2-ci-watch-open-and-backlog.json");
    let steps = doc["steps"].as_array().unwrap();
    let tmp = TempDir::new().unwrap();
    let paths = ProfilePaths::resolve(Some(tmp.path()), "default").unwrap();
    let init = store::init_store(&paths, ts("2026-12-15T18:00:00Z")).unwrap();

    // Replay steps 1 (publish), 5 (show), 6 (ack), 8 (publish), 10 (publish)
    let mut first_delivery_id = 0u64;
    for step in steps {
        if step["transport"] != "cli_direct" {
            continue;
        }
        let op = step["request"]["op"].as_str().unwrap();
        let caller = caller_from_fixture_context(&step["caller_context"]);
        let t = ts(step["timestamp"].as_str().unwrap());
        let mut req = step["request"].clone();
        if op == "events.show" {
            req["delivery_id"] = Value::from(first_delivery_id);
        } else if op == "events.ack" {
            req["expected_store_incarnation_id"] = Value::from(init.store_incarnation_id.clone());
            req["delivery_ids"] = Value::from(vec![first_delivery_id]);
        }
        let (resp, ok) =
            wire::dispatch_cli_direct_bytes(&serde_json::to_vec(&req).unwrap(), &paths, &caller, t);
        assert!(ok, "story-2 step {} failed: {}", step["step"], resp);
        if op == "events.publish" {
            assert_eq!(
                resp["canonical_sha256"], step["response"]["canonical_sha256"],
                "story-2 step {} hash mismatch",
                step["step"]
            );
            if step["step"] == 1 {
                first_delivery_id = resp["delivery_id"].as_u64().unwrap();
            }
        } else if op == "events.show" {
            assert_eq!(resp["delivery"]["acked_at"], Value::Null);
            assert_eq!(resp["delivery"]["kind"], "checks_passed");
        } else if op == "events.ack" {
            assert_eq!(resp["acknowledged"], serde_json::json!([first_delivery_id]));
            assert_eq!(resp["already_acked"], serde_json::json!([]));
            assert_eq!(resp["not_found"], serde_json::json!([]));
        }
    }
}

#[test]
fn replay_headless_four_step_pull_cli_direct() {
    let doc = load_fixture("trace-headless-and-capability-gaps.json");
    let scen_a = &doc["scenarios"][0];
    let steps = scen_a["steps"].as_array().unwrap();

    let tmp = TempDir::new().unwrap();
    let paths = ProfilePaths::resolve(Some(tmp.path()), "default").unwrap();
    let init = store::init_store(&paths, ts("2026-12-15T18:00:00Z")).unwrap();

    // Seed the delivery described in steps 2 & 3
    let deploy_producer = CallerContext::RegisteredProducer {
        name: "deploy-watcher".into(),
        producer_namespace: "deploy-watcher".into(),
        policy_ceiling: Policy::InboxOnly,
        allowed_consumers: vec!["inbox:ops".into()],
        allow_read: false,
    };
    let seeded = store::publish(
        &paths,
        &deploy_producer,
        &agent_wake::model::PublishInput {
            idempotency_key: "deploy:staging-v42".into(),
            consumer_id: "inbox:ops".into(),
            requested_policy: Policy::InboxOnly,
            event: EventInput {
                kind: "rollout_complete".into(),
                occurred_at: "2026-12-15T21:10:00Z".into(),
                subject_ref: "deploy:staging-v42".into(),
                summary: "Staging rollout completed".into(),
                details: serde_json::from_str(
                    r#"{"revision":"v42","external_ref":"opaque:rollout-42"}"#,
                )
                .unwrap(),
            },
            target_scope: TargetScope::Consumer,
            occurrence_id: None,
        },
        ts("2026-12-15T21:10:00Z"),
    )
    .unwrap();
    let seeded_id = seeded.delivery_id;

    // Step 1: snapshot
    let s1 = &steps[0];
    let caller1 = caller_from_fixture_context(&s1["caller_context"]);
    let (r1, ok1) = wire::dispatch_cli_direct_bytes(
        &serde_json::to_vec(&s1["request"]).unwrap(),
        &paths,
        &caller1,
        ts(s1["timestamp"].as_str().unwrap()),
    );
    assert!(ok1);
    assert_eq!(r1["store_health"], "ready");
    assert_eq!(r1["daemon_phase"], "offline");
    assert_eq!(r1["cursor"], seeded_id);
    assert_eq!(r1["unread_count"], 1);
    assert_eq!(r1["new_unread_count"], 1);
    assert_eq!(r1["active_timers"], 0);

    // Step 2: inbox with ceiling up_to_cursor
    let s2 = &steps[1];
    let mut req2 = s2["request"].clone();
    req2["up_to_cursor"] = Value::from(seeded_id);
    let caller2 = caller_from_fixture_context(&s2["caller_context"]);
    let (r2, ok2) = wire::dispatch_cli_direct_bytes(
        &serde_json::to_vec(&req2).unwrap(),
        &paths,
        &caller2,
        ts(s2["timestamp"].as_str().unwrap()),
    );
    assert!(ok2);
    assert_eq!(r2["deliveries"].as_array().unwrap().len(), 1);
    assert_eq!(r2["deliveries"][0]["kind"], "rollout_complete");
    assert_eq!(r2["deliveries"][0]["wake_status"], "not_eligible");
    assert_eq!(r2["deliveries"][0]["acked_at"], Value::Null);
    assert_eq!(r2["next_after_cursor"], seeded_id);
    assert_eq!(r2["has_more"], false);

    // Step 3: show (still unread)
    let s3 = &steps[2];
    let mut req3 = s3["request"].clone();
    req3["delivery_id"] = Value::from(seeded_id);
    let caller3 = caller_from_fixture_context(&s3["caller_context"]);
    let (r3, ok3) = wire::dispatch_cli_direct_bytes(
        &serde_json::to_vec(&req3).unwrap(),
        &paths,
        &caller3,
        ts(s3["timestamp"].as_str().unwrap()),
    );
    assert!(ok3);
    assert_eq!(r3["delivery"]["details"]["revision"], "v42");
    assert_eq!(r3["delivery"]["acked_at"], Value::Null);

    // Step 4: explicit ACK with expected_store_incarnation_id
    let s4 = &steps[3];
    let mut req4 = s4["request"].clone();
    req4["expected_store_incarnation_id"] = Value::from(init.store_incarnation_id);
    req4["delivery_ids"] = Value::from(vec![seeded_id]);
    let caller4 = caller_from_fixture_context(&s4["caller_context"]);
    let (r4, ok4) = wire::dispatch_cli_direct_bytes(
        &serde_json::to_vec(&req4).unwrap(),
        &paths,
        &caller4,
        ts(s4["timestamp"].as_str().unwrap()),
    );
    assert!(ok4);
    assert_eq!(r4["acknowledged"], serde_json::json!([seeded_id]));
    assert_eq!(r4["already_acked"], serde_json::json!([]));
    assert_eq!(r4["not_found"], serde_json::json!([]));
}

#[test]
fn replay_handshake_and_errors_all_cli_direct_examples() {
    let doc = load_fixture("handshake-and-errors.json");
    let examples = doc["examples"].as_array().unwrap();
    let now = ts("2026-12-15T18:10:00Z");

    for ex in examples {
        if ex["transport"] != "cli_direct" {
            continue;
        }
        let name = ex["name"].as_str().unwrap();
        let tmp = TempDir::new().unwrap();
        let req = &ex["request"];
        let profile = req["wake_profile"].as_str().unwrap();
        let paths = ProfilePaths::resolve(Some(tmp.path()), profile).unwrap();
        let caller = match name {
            "snapshot_updating_maintenance_only" => CallerContext::bound_direct(
                req["consumer_id"].as_str().unwrap(),
                None,
                None,
                Policy::WakeIfOpen,
            )
            .unwrap(),
            _ => caller_from_fixture_context(&ex["caller_context"]),
        };

        let mut _lock_guard = None;
        match name {
            "unsupported_schema_version_fail_closed" => {
                paths.ensure_private_dirs().unwrap();
                let conn = Connection::open(&paths.db_path).unwrap();
                conn.pragma_update(None, "user_version", 99).unwrap();
            }
            "corrupt_store_fail_closed" => {
                paths.ensure_private_dirs().unwrap();
                fs::write(&paths.db_path, b"corrupt-bytes").unwrap();
            }
            "snapshot_readable_offline_and_paused_not_updating" => {
                let op = CallerContext::local_operator(Some("seed")).unwrap();
                store::init_store(&paths, ts("2026-12-15T18:00:00Z")).unwrap();
                // Seed 2 deliveries so cursor >= 2 and adjust request after_cursor to 0
                for i in 1..=2 {
                    store::publish(
                        &paths,
                        &op,
                        &agent_wake::model::PublishInput {
                            idempotency_key: format!("k{}", i),
                            consumer_id: "inbox:ops".into(),
                            requested_policy: Policy::InboxOnly,
                            event: EventInput {
                                kind: "notice".into(),
                                occurred_at: "2026-12-15T18:00:00Z".into(),
                                subject_ref: format!("s{}", i),
                                summary: "msg".into(),
                                details: Map::new(),
                            },
                            target_scope: TargetScope::Consumer,
                            occurrence_id: None,
                        },
                        now,
                    )
                    .unwrap();
                }
                fs::write(&paths.daemon_phase_path, r#"{"phase":"paused"}"#).unwrap();
            }
            "snapshot_uninitialized_creates_no_files" => {}
            "snapshot_updating_maintenance_only" => {
                store::init_store(&paths, now).unwrap();
                _lock_guard = Some(paths.acquire_exclusive_migrate_lock().unwrap());
            }
            "store_identity_mismatch_blocks_ack_after_profile_swap" => {
                store::init_store(&paths, now).unwrap();
            }
            "unsupported_feature_error"
            | "invalid_payload_control_characters_and_size"
            | "publisher_forbidden_from_requesting_resume"
            | "producer_exceeds_local_policy_ceiling" => {
                store::init_store(&paths, now).unwrap();
            }
            other => panic!("unexpected cli_direct example in fixture: {}", other),
        }

        let mut req_adjusted = req.clone();
        if name == "snapshot_readable_offline_and_paused_not_updating" {
            req_adjusted["after_cursor"] = Value::from(0);
        }

        let (resp, ok) = wire::dispatch_cli_direct_bytes(
            &serde_json::to_vec(&req_adjusted).unwrap(),
            &paths,
            &caller,
            now,
        );
        let expected_ok = ex["response"]["ok"].as_bool().unwrap();
        assert_eq!(ok, expected_ok, "example {} mismatch: {}", name, resp);
        assert_eq!(resp["protocol_version"], 1, "example {}", name);
        if expected_ok {
            assert_eq!(
                resp["store_health"], ex["response"]["store_health"],
                "example {}",
                name
            );
            assert_eq!(
                resp["daemon_phase"], ex["response"]["daemon_phase"],
                "example {}",
                name
            );
            if name == "snapshot_uninitialized_creates_no_files" {
                assert!(!paths.profile_dir.exists());
            }
            if name == "snapshot_updating_maintenance_only" {
                assert!(resp.get("unread_count").is_none());
                assert_eq!(resp["retry_after_ms"], 500);
            }
        } else {
            assert_eq!(
                resp["error"]["code"], ex["response"]["error"]["code"],
                "example {} error code mismatch: {}",
                name, resp
            );
            assert_eq!(
                resp["error"]["retryable"], ex["response"]["error"]["retryable"],
                "example {} retryable mismatch",
                name
            );
        }
    }

    // Also verify unsupported_protocol_version fails closed on cli_direct without creating files
    let tmp = TempDir::new().unwrap();
    let default_paths = ProfilePaths::resolve(Some(tmp.path()), "default").unwrap();
    let op = CallerContext::local_operator(None).unwrap();
    let (resp, ok) = wire::dispatch_cli_direct_bytes(
        br#"{"protocol_version":2,"op":"status","wake_profile":"default"}"#,
        &default_paths,
        &op,
        now,
    );
    assert!(!ok);
    assert_eq!(resp["error"]["code"], "unsupported_protocol_version");
    assert!(!tmp.path().join("profiles").exists());
}

#[test]
fn replay_story_1_pinned_session_show_and_ack_frames() {
    // Replay AW-08-frozen cli_direct frames from story-1-deployment-timer-open.json (steps 6–7)
    // and story-1-deployment-timer-closed-resume.json (branch A step 8).
    let open_doc = load_fixture("story-1-deployment-timer-open.json");
    let open_steps = open_doc["steps"].as_array().unwrap();
    let s6 = &open_steps[5];
    let s7 = &open_steps[6];

    let tmp1 = TempDir::new().unwrap();
    let paths1 = ProfilePaths::resolve(Some(tmp1.path()), "default").unwrap();
    let init1 = store::init_store(&paths1, ts("2026-12-15T18:00:00Z")).unwrap();
    let sr = SessionRef {
        harness: open_doc["actors"]["session_ref"]["harness"]
            .as_str()
            .unwrap()
            .into(),
        host_profile: open_doc["actors"]["session_ref"]["host_profile"]
            .as_str()
            .unwrap()
            .into(),
        session_id: open_doc["actors"]["session_ref"]["session_id"]
            .as_str()
            .unwrap()
            .into(),
    };
    let seeded1 = store::publish(
        &paths1,
        &CallerContext::InternalScheduler,
        &agent_wake::model::PublishInput {
            idempotency_key: "timer:occ_01j9k8m5000000000000000001".into(),
            consumer_id: open_doc["actors"]["consumer_id"].as_str().unwrap().into(),
            requested_policy: Policy::ResumeIfClosed,
            event: EventInput {
                kind: "reminder".into(),
                occurred_at: "2026-12-15T22:00:00Z".into(),
                subject_ref: "deploy:prod-us-east-2026-12-15".into(),
                summary: "Recheck deployment health and error budget after 4 hours".into(),
                details: serde_json::from_str(
                    r#"{"timer_id":"tmr_01j9k8m5000000000000000001","occurrence_id":"occ_01j9k8m5000000000000000001"}"#,
                )
                .unwrap(),
            },
            target_scope: TargetScope::Session(sr.clone()),
            occurrence_id: Some("occ_01j9k8m5000000000000000001".into()),
        },
        ts("2026-12-15T22:00:00Z"),
    )
    .unwrap();

    // Peer session on the same consumer cannot see or ACK the pinned delivery
    let peer = CallerContext::bound_direct(
        open_doc["actors"]["consumer_id"].as_str().unwrap(),
        Some(SessionRef {
            harness: "pi".into(),
            host_profile: "default".into(),
            session_id: "other-session".into(),
        }),
        None,
        Policy::WakeIfOpen,
    )
    .unwrap();
    let mut show_req = s6["request"].clone();
    show_req["delivery_id"] = Value::from(seeded1.delivery_id);
    let (peer_show, peer_ok) = wire::dispatch_cli_direct_bytes(
        &serde_json::to_vec(&show_req).unwrap(),
        &paths1,
        &peer,
        ts(s6["timestamp"].as_str().unwrap()),
    );
    assert!(!peer_ok);
    assert_eq!(peer_show["error"]["code"], "not_found");

    // Step 6: exact pinned session caller inspects delivery via events.show (never ACKs)
    let bound_caller = caller_from_fixture_context(&s6["caller_context"]);
    let (show_resp, show_ok) = wire::dispatch_cli_direct_bytes(
        &serde_json::to_vec(&show_req).unwrap(),
        &paths1,
        &bound_caller,
        ts(s6["timestamp"].as_str().unwrap()),
    );
    assert!(show_ok, "story-1 open step 6 failed: {}", show_resp);
    assert_eq!(
        show_resp["delivery"]["producer_namespace"],
        "agent-wake:scheduler"
    );
    assert_eq!(show_resp["delivery"]["target_kind"], "session");
    assert_eq!(show_resp["delivery"]["acked_at"], Value::Null);

    // Step 7: exact pinned session caller explicitly ACKs delivery with expected_store_incarnation_id
    let mut ack_req = s7["request"].clone();
    ack_req["expected_store_incarnation_id"] = Value::from(init1.store_incarnation_id);
    ack_req["delivery_ids"] = Value::from(vec![seeded1.delivery_id]);
    let ack_caller = caller_from_fixture_context(&s7["caller_context"]);
    let (ack_resp, ack_ok) = wire::dispatch_cli_direct_bytes(
        &serde_json::to_vec(&ack_req).unwrap(),
        &paths1,
        &ack_caller,
        ts(s7["timestamp"].as_str().unwrap()),
    );
    assert!(ack_ok, "story-1 open step 7 failed: {}", ack_resp);
    assert_eq!(
        ack_resp["acknowledged"],
        serde_json::json!([seeded1.delivery_id])
    );
    assert_eq!(ack_resp["already_acked"], serde_json::json!([]));
    assert_eq!(ack_resp["not_found"], serde_json::json!([]));

    // Branch A step 8 from story-1-deployment-timer-closed-resume.json
    let closed_doc = load_fixture("story-1-deployment-timer-closed-resume.json");
    let step8 = &closed_doc["branches"][0]["steps"][7];
    let tmp2 = TempDir::new().unwrap();
    let paths2 = ProfilePaths::resolve(Some(tmp2.path()), "default").unwrap();
    let init2 = store::init_store(&paths2, ts("2026-12-15T18:00:00Z")).unwrap();
    let seeded2 = store::publish(
        &paths2,
        &CallerContext::InternalScheduler,
        &agent_wake::model::PublishInput {
            idempotency_key: "timer:occ_01j9k8m5000000000000000002".into(),
            consumer_id: step8["request"]["consumer_id"].as_str().unwrap().into(),
            requested_policy: Policy::ResumeIfClosed,
            event: EventInput {
                kind: "reminder".into(),
                occurred_at: "2026-12-15T22:00:00Z".into(),
                subject_ref: "deploy:prod-us-east-2026-12-15".into(),
                summary: "Recheck deployment health after 4 hours".into(),
                details: Map::new(),
            },
            target_scope: TargetScope::Session(sr),
            occurrence_id: Some("occ_01j9k8m5000000000000000002".into()),
        },
        ts("2026-12-15T22:00:00Z"),
    )
    .unwrap();
    let mut step8_req = step8["request"].clone();
    step8_req["expected_store_incarnation_id"] = Value::from(init2.store_incarnation_id);
    step8_req["delivery_ids"] = Value::from(vec![seeded2.delivery_id]);
    let step8_caller = caller_from_fixture_context(&step8["caller_context"]);
    let (r8, ok8) = wire::dispatch_cli_direct_bytes(
        &serde_json::to_vec(&step8_req).unwrap(),
        &paths2,
        &step8_caller,
        ts(step8["timestamp"].as_str().unwrap()),
    );
    assert!(ok8, "story-1 closed branch A step 8 failed: {}", r8);
    assert_eq!(r8["acknowledged"], serde_json::json!([seeded2.delivery_id]));
    assert_eq!(r8["already_acked"], serde_json::json!([]));
    assert_eq!(r8["not_found"], serde_json::json!([]));
}

#[test]
fn replay_aw09_timer_schedule_fire_downgrade_and_expiry_fixtures() {
    // 1. story-1-deployment-timer-open.json step 1 (timers.schedule) + step 2 (scheduler fire)
    let open_doc = load_fixture("story-1-deployment-timer-open.json");
    let open_step1 = &open_doc["steps"][0];
    let tmp1 = TempDir::new().unwrap();
    let paths1 = ProfilePaths::resolve(Some(tmp1.path()), "default").unwrap();
    let init1 = store::init_store(&paths1, ts("2026-12-15T18:00:00Z")).unwrap();
    let op1 = caller_from_fixture_context(&open_step1["caller_context"]);

    let (sched1, ok1) = wire::dispatch_cli_direct_bytes(
        &serde_json::to_vec(&open_step1["request"]).unwrap(),
        &paths1,
        &op1,
        ts(open_step1["timestamp"].as_str().unwrap()),
    );
    assert!(ok1, "story-1 open step 1 failed: {}", sched1);
    assert_eq!(sched1["store_incarnation_id"], init1.store_incarnation_id);
    assert_eq!(sched1["requested_policy"], "resume_if_closed");
    assert_eq!(sched1["fire_at"], open_step1["response"]["fire_at"]);
    assert_eq!(sched1["grace_until"], open_step1["response"]["grace_until"]);
    assert_eq!(sched1["expires_at"], open_step1["response"]["expires_at"]);
    assert_eq!(sched1["state"], "scheduled");
    assert_eq!(sched1["duplicate"], false);
    assert!(sched1["timer_id"].as_str().unwrap().starts_with("tmr_"));
    assert!(
        sched1["occurrence_id"]
            .as_str()
            .unwrap()
            .starts_with("occ_")
    );
    assert!(
        sched1["resume_grant_id"]
            .as_str()
            .unwrap()
            .starts_with("rg_")
    );

    // Step 2: fire at 2026-12-15T22:00:00Z
    let tick1 = scheduler::tick_due_timers(&paths1, ts("2026-12-15T22:00:00Z")).unwrap();
    assert_eq!(tick1.fired.len(), 1);
    assert_eq!(
        tick1.fired[0].timer_id,
        sched1["timer_id"].as_str().unwrap()
    );
    assert_eq!(tick1.fired[0].effective_policy, Policy::ResumeIfClosed);
    assert_eq!(tick1.fired[0].downgrade_reason, None);
    let shown_delivery = store::show(
        &paths1,
        &op1,
        open_doc["actors"]["consumer_id"].as_str().unwrap(),
        tick1.fired[0].delivery_id,
    )
    .unwrap()
    .delivery
    .unwrap();
    assert_eq!(shown_delivery.producer_namespace, "agent-wake:scheduler");
    assert_eq!(
        shown_delivery.occurrence_id.as_deref(),
        sched1["occurrence_id"].as_str()
    );
    assert_eq!(
        shown_delivery
            .details
            .get("timer_id")
            .and_then(|v| v.as_str()),
        sched1["timer_id"].as_str()
    );

    // 2. story-1-deployment-timer-closed-resume.json Branch C (late beyond grace -> downgrade + grant revoked)
    let closed_doc = load_fixture("story-1-deployment-timer-closed-resume.json");
    let branch_a_step1 = &closed_doc["branches"][0]["steps"][0];
    let branch_c = &closed_doc["branches"][2];
    let tmp_c = TempDir::new().unwrap();
    let paths_c = ProfilePaths::resolve(Some(tmp_c.path()), "default").unwrap();
    let op_c = caller_from_fixture_context(&branch_a_step1["caller_context"]);
    let (sched_c, ok_c) = wire::dispatch_cli_direct_bytes(
        &serde_json::to_vec(&branch_a_step1["request"]).unwrap(),
        &paths_c,
        &op_c,
        ts(branch_a_step1["timestamp"].as_str().unwrap()),
    );
    assert!(ok_c, "branch C schedule failed: {}", sched_c);
    let tick_c =
        scheduler::tick_due_timers(&paths_c, ts(branch_c["observed_clock"].as_str().unwrap()))
            .unwrap();
    assert_eq!(tick_c.fired.len(), 1);
    assert_eq!(tick_c.fired[0].effective_policy, Policy::Notify);
    assert_eq!(
        tick_c.fired[0].downgrade_reason.as_deref(),
        Some("late_beyond_grace")
    );
    let detail_c = timers::show(&paths_c, &op_c, sched_c["timer_id"].as_str().unwrap(), None)
        .unwrap()
        .timer
        .unwrap();
    assert_eq!(detail_c.state.as_str(), "fired");
    assert_eq!(
        detail_c.resume_grant_state.map(|s| s.as_str()),
        Some("revoked")
    );

    // 3. story-1-deployment-timer-closed-resume.json Branch D (past expiry -> expired, 0 deliveries, grant revoked)
    let branch_d = &closed_doc["branches"][3];
    let tmp_d = TempDir::new().unwrap();
    let paths_d = ProfilePaths::resolve(Some(tmp_d.path()), "default").unwrap();
    let (sched_d, ok_d) = wire::dispatch_cli_direct_bytes(
        &serde_json::to_vec(&branch_a_step1["request"]).unwrap(),
        &paths_d,
        &op_c,
        ts(branch_a_step1["timestamp"].as_str().unwrap()),
    );
    assert!(ok_d);
    let tick_d =
        scheduler::tick_due_timers(&paths_d, ts(branch_d["observed_clock"].as_str().unwrap()))
            .unwrap();
    assert_eq!(tick_d.fired.len(), 0);
    assert_eq!(tick_d.expired.len(), 1);
    let detail_d = timers::show(&paths_d, &op_c, sched_d["timer_id"].as_str().unwrap(), None)
        .unwrap()
        .timer
        .unwrap();
    assert_eq!(detail_d.state.as_str(), "expired");
    assert_eq!(detail_d.delivery_id, None);
    assert_eq!(
        detail_d.resume_grant_state.map(|s| s.as_str()),
        Some("revoked")
    );

    // 4. trace-headless-and-capability-gaps.json steps 5 & 6
    let headless_doc = load_fixture("trace-headless-and-capability-gaps.json");
    let headless_steps = headless_doc["scenarios"][0]["steps"].as_array().unwrap();
    let s5 = &headless_steps[4];
    let s6 = &headless_steps[5];
    let tmp_h = TempDir::new().unwrap();
    let paths_h = ProfilePaths::resolve(Some(tmp_h.path()), "default").unwrap();
    let op_h = caller_from_fixture_context(&s5["caller_context"]);

    let (r5, ok5) = wire::dispatch_cli_direct_bytes(
        &serde_json::to_vec(&s5["request"]).unwrap(),
        &paths_h,
        &op_h,
        ts(s5["timestamp"].as_str().unwrap()),
    );
    assert!(ok5, "headless step 5 failed: {}", r5);
    assert_eq!(r5["consumer_id"], "inbox:ops");
    assert_eq!(r5["pinned_session_ref"], Value::Null);
    assert_eq!(r5["requested_policy"], "inbox_only");
    assert_eq!(r5["resume_grant_id"], Value::Null);
    assert_eq!(r5["fire_at"], s5["response"]["fire_at"]);
    assert_eq!(r5["grace_until"], s5["response"]["grace_until"]);
    assert_eq!(r5["expires_at"], Value::Null);
    assert_eq!(r5["state"], "scheduled");

    let (r6, ok6) = wire::dispatch_cli_direct_bytes(
        &serde_json::to_vec(&s6["request"]).unwrap(),
        &paths_h,
        &op_h,
        ts(s6["timestamp"].as_str().unwrap()),
    );
    assert!(!ok6);
    assert_eq!(r6["error"]["code"], "resume_unsupported");
    assert_eq!(r6["error"]["retryable"], false);
}

#[test]
fn replay_aw10_handshake_competing_clients_crash_and_capability_gaps() {
    // 1. handshake-and-errors.json: hello ok, unsupported protocol version, service_instance_mismatch
    let handshake_doc = load_fixture("handshake-and-errors.json");
    let examples = handshake_doc["examples"].as_array().unwrap();
    let find_ex = |name: &str| {
        examples
            .iter()
            .find(|e| e["name"].as_str() == Some(name))
            .unwrap()
    };

    let tmp = TempDir::new().unwrap();
    let paths = ProfilePaths::resolve(Some(tmp.path()), "default").unwrap();
    let op = CallerContext::local_operator(None).unwrap();
    store::init_store(&paths, ts("2026-12-16T12:00:00Z")).unwrap();

    let svc = wire::RpcServiceIdentity {
        service_instance_id: "inst_01j9k8m2n3p4q5r6s7t8u9v0w1".to_string(),
        service_generation: 1,
    };

    let hello_ok_ex = find_ex("bootstrap_hello_ok");
    let (h_resp, h_ok) = wire::dispatch_rpc_bytes(
        &serde_json::to_vec(&hello_ok_ex["request"]).unwrap(),
        &paths,
        &op,
        ts("2026-12-16T12:00:01Z"),
        &svc,
    );
    assert!(h_ok, "hello failed: {h_resp}");
    assert_eq!(h_resp["control"], 1);
    assert_eq!(h_resp["protocol_version"], 1);
    assert_eq!(h_resp["service_instance_id"], svc.service_instance_id);
    assert_eq!(h_resp["store_health"], "ready");
    let feats = h_resp["features"].as_array().unwrap();
    assert!(feats.iter().any(|f| f.as_str() == Some("resume_grants")));

    let bad_ver_ex = find_ex("unsupported_protocol_version_fail_closed");
    let (bv_resp, bv_ok) = wire::dispatch_rpc_bytes(
        &serde_json::to_vec(&bad_ver_ex["request"]).unwrap(),
        &paths,
        &op,
        ts("2026-12-16T12:00:02Z"),
        &svc,
    );
    assert!(!bv_ok);
    assert_eq!(bv_resp["control"], 1);
    assert_eq!(bv_resp["error"]["code"], "unsupported_protocol_version");

    let svc_restarted = wire::RpcServiceIdentity {
        service_instance_id: "inst_01j9restarted000000000000".to_string(),
        service_generation: 2,
    };
    let mismatch_ex = find_ex("service_instance_mismatch_after_daemon_restart");
    let (mm_resp, mm_ok) = wire::dispatch_rpc_bytes(
        &serde_json::to_vec(&mismatch_ex["request"]).unwrap(),
        &paths,
        &op,
        ts("2026-12-16T12:00:03Z"),
        &svc_restarted,
    );
    assert!(!mm_ok);
    assert_eq!(mm_resp["error"]["code"], "service_instance_mismatch");
    assert_eq!(mm_resp["error"]["retryable"], true);
    assert_eq!(
        mm_resp["error"]["details"]["actual_service_instance_id"],
        "inst_01j9restarted000000000000"
    );

    // 2. trace-competing-clients.json: two views, standby denied, owner expires, standby promoted, stale epoch fenced
    let comp_doc = load_fixture("trace-competing-clients.json");
    assert_eq!(comp_doc["fixture_id"], "trace-competing-clients");
    let tmp_c = TempDir::new().unwrap();
    let paths_c = ProfilePaths::resolve(Some(tmp_c.path()), "default").unwrap();
    let init_c = store::init_store(&paths_c, ts("2026-12-15T18:00:00Z")).unwrap();
    let inc = init_c.store_incarnation_id;

    let attach_req = |t: &str| {
        let req = serde_json::json!({
            "protocol_version": 1,
            "service_instance_id": svc.service_instance_id,
            "op": "session.attach",
            "wake_profile": "default",
            "expected_store_incarnation_id": inc,
            "session_ref": { "harness": "pi", "host_profile": "default", "session_id": "sess_comp_1" },
            "consumer_ids": ["pi:sess_comp_1"],
            "attach_mode": "ordinary_reopen",
            "surface_mode": "interactive_tui",
            "surface_visibility": "active_view",
            "capabilities": { "same_chat_wake": true, "draft_detection": true, "confirmation_threshold": "host_turn_started" },
            "local_readiness": "ready",
            "lease_ttl_seconds": 30
        });
        wire::dispatch_rpc_bytes(
            &serde_json::to_vec(&req).unwrap(),
            &paths_c,
            &op,
            ts(t),
            &svc,
        )
    };

    let (att_a, ok_a) = attach_req("2026-12-15T18:00:01Z");
    assert!(ok_a, "attach A failed: {att_a}");
    assert_eq!(att_a["session_lease"], "owner");
    assert_eq!(att_a["owner_epoch"], 1);

    let (att_b, ok_b) = attach_req("2026-12-15T18:00:02Z");
    assert!(ok_b, "attach B failed: {att_b}");
    assert_eq!(att_b["session_lease"], "standby");
    assert_eq!(att_b["owner_epoch"], 1);

    let pub_req = serde_json::json!({
        "protocol_version": 1,
        "op": "events.publish",
        "wake_profile": "default",
        "idempotency_key": "comp-evt-1",
        "consumer_id": "pi:sess_comp_1",
        "policy": "wake_if_open",
        "event": {
            "kind": "ci.completed",
            "occurred_at": "2026-12-15T18:00:03Z",
            "subject_ref": "opaque:pr-1",
            "summary": "Build finished",
            "details": {}
        }
    });
    let (_, ok_pub) = wire::dispatch_cli_direct_bytes(
        &serde_json::to_vec(&pub_req).unwrap(),
        &paths_c,
        &op,
        ts("2026-12-15T18:00:03Z"),
    );
    assert!(ok_pub);

    // View B (standby) tries wake.claim -> lease_held_by_other
    let claim_b = serde_json::json!({
        "protocol_version": 1,
        "service_instance_id": svc.service_instance_id,
        "op": "wake.claim",
        "wake_profile": "default",
        "expected_store_incarnation_id": inc,
        "attachment_id": att_b["attachment_id"],
        "binding_revision": 1,
        "owner_epoch": 1,
        "consumer_id": "pi:sess_comp_1"
    });
    let (cb_resp, cb_ok) = wire::dispatch_rpc_bytes(
        &serde_json::to_vec(&claim_b).unwrap(),
        &paths_c,
        &op,
        ts("2026-12-15T18:00:04Z"),
        &svc,
    );
    assert!(!cb_ok);
    assert_eq!(cb_resp["error"]["code"], "lease_held_by_other");

    // Advance past View A's 30s lease (keeping View B alive at +20s) -> View B claims ownership at epoch 2.
    let hb_b_keepalive = serde_json::json!({
        "protocol_version": 1,
        "service_instance_id": svc.service_instance_id,
        "op": "session.heartbeat",
        "wake_profile": "default",
        "expected_store_incarnation_id": inc,
        "attachment_id": att_b["attachment_id"],
        "binding_revision": 1,
        "owner_epoch": 1,
        "request_ownership": false,
        "lease_ttl_seconds": 30
    });
    let (_, ok_ka) = wire::dispatch_rpc_bytes(
        &serde_json::to_vec(&hb_b_keepalive).unwrap(),
        &paths_c,
        &op,
        ts("2026-12-15T18:00:20Z"),
        &svc,
    );
    assert!(ok_ka);

    let hb_b_takeover = serde_json::json!({
        "protocol_version": 1,
        "service_instance_id": svc.service_instance_id,
        "op": "session.heartbeat",
        "wake_profile": "default",
        "expected_store_incarnation_id": inc,
        "attachment_id": att_b["attachment_id"],
        "binding_revision": 1,
        "owner_epoch": 1,
        "request_ownership": true,
        "lease_ttl_seconds": 30
    });
    let (to_resp, to_ok) = wire::dispatch_rpc_bytes(
        &serde_json::to_vec(&hb_b_takeover).unwrap(),
        &paths_c,
        &op,
        ts("2026-12-15T18:00:35Z"),
        &svc,
    );
    assert!(to_ok, "takeover failed: {to_resp}");
    assert_eq!(to_resp["session_lease"], "owner");
    assert_eq!(to_resp["owner_epoch"], 2);

    // View A with stale owner_epoch 1 -> stale_owner_epoch
    let claim_a_stale = serde_json::json!({
        "protocol_version": 1,
        "service_instance_id": svc.service_instance_id,
        "op": "wake.claim",
        "wake_profile": "default",
        "expected_store_incarnation_id": inc,
        "attachment_id": att_a["attachment_id"],
        "binding_revision": 1,
        "owner_epoch": 1,
        "consumer_id": "pi:sess_comp_1"
    });
    let (ca_resp, ca_ok) = wire::dispatch_rpc_bytes(
        &serde_json::to_vec(&claim_a_stale).unwrap(),
        &paths_c,
        &op,
        ts("2026-12-15T18:00:36Z"),
        &svc,
    );
    assert!(!ca_ok);
    assert_eq!(ca_resp["error"]["code"], "stale_owner_epoch");

    // 3. trace-crash-after-submission.json: mark_dispatching -> lease expiry -> interrupted -> wake.recover(dismiss)
    let claim_b_ok = serde_json::json!({
        "protocol_version": 1,
        "service_instance_id": svc.service_instance_id,
        "op": "wake.claim",
        "wake_profile": "default",
        "expected_store_incarnation_id": inc,
        "attachment_id": att_b["attachment_id"],
        "binding_revision": 1,
        "owner_epoch": 2,
        "consumer_id": "pi:sess_comp_1"
    });
    let (cl_resp, cl_ok) = wire::dispatch_rpc_bytes(
        &serde_json::to_vec(&claim_b_ok).unwrap(),
        &paths_c,
        &op,
        ts("2026-12-15T18:00:37Z"),
        &svc,
    );
    assert!(cl_ok && cl_resp["claimed"] == true);
    let attm_id = cl_resp["attempt_id"].as_str().unwrap();

    let md_req = serde_json::json!({
        "protocol_version": 1,
        "service_instance_id": svc.service_instance_id,
        "op": "wake.mark_dispatching",
        "wake_profile": "default",
        "expected_store_incarnation_id": inc,
        "attempt_id": attm_id,
        "attachment_id": att_b["attachment_id"],
        "binding_revision": 1,
        "owner_epoch": 2
    });
    let (md_resp, md_ok) = wire::dispatch_rpc_bytes(
        &serde_json::to_vec(&md_req).unwrap(),
        &paths_c,
        &op,
        ts("2026-12-15T18:00:38Z"),
        &svc,
    );
    assert!(md_ok && md_resp["state"] == "dispatching");

    // Crash View B (lease expires at 18:01:05) -> attach View C -> wake.claim blocked by wake_interrupted_recovery_required.
    let (att_c, ok_c) = attach_req("2026-12-15T18:01:10Z");
    assert!(ok_c && att_c["session_lease"] == "owner");
    let claim_c = serde_json::json!({
        "protocol_version": 1,
        "service_instance_id": svc.service_instance_id,
        "op": "wake.claim",
        "wake_profile": "default",
        "expected_store_incarnation_id": inc,
        "attachment_id": att_c["attachment_id"],
        "binding_revision": 1,
        "owner_epoch": att_c["owner_epoch"],
        "consumer_id": "pi:sess_comp_1"
    });
    let (cc_resp, cc_ok) = wire::dispatch_rpc_bytes(
        &serde_json::to_vec(&claim_c).unwrap(),
        &paths_c,
        &op,
        ts("2026-12-15T18:01:11Z"),
        &svc,
    );
    assert!(!cc_ok);
    assert_eq!(
        cc_resp["error"]["code"],
        "wake_interrupted_recovery_required"
    );

    // Operator dismisses interrupted attempt via wake.recover.
    let rec_req = serde_json::json!({
        "protocol_version": 1,
        "service_instance_id": svc.service_instance_id,
        "op": "wake.recover",
        "wake_profile": "default",
        "expected_store_incarnation_id": inc,
        "consumer_id": "pi:sess_comp_1",
        "attempt_id": attm_id,
        "disposition": "dismiss",
        "verified_old_sender_stopped": false
    });
    let (rec_resp, rec_ok) = wire::dispatch_rpc_bytes(
        &serde_json::to_vec(&rec_req).unwrap(),
        &paths_c,
        &op,
        ts("2026-12-15T18:01:12Z"),
        &svc,
    );
    assert!(rec_ok && rec_resp["state"] == "recovered_dismissed");
}

#[test]
fn replay_story_1_deployment_timer_closed_resume_branches_a_and_b() {
    let dir = TempDir::new().unwrap();
    let paths = ProfilePaths::resolve(Some(dir.path()), "default").unwrap();
    let op = CallerContext::local_operator(None).unwrap();
    let init = store::init_store(&paths, ts("2026-12-15T17:50:00Z")).unwrap();
    let inc = init.store_incarnation_id;

    let work_dir = dir.path().join("workspace");
    std::fs::create_dir_all(&work_dir).unwrap();
    let session_file = dir
        .path()
        .join("01a27bd3-92a2-720a-bb50-27f803815db5.jsonl");
    std::fs::write(&session_file, "{}\n").unwrap();

    let svc = wire::RpcServiceIdentity {
        service_instance_id: "inst_01j9k8m2n3p4q5r6s7t8u9v0w1".to_string(),
        service_generation: 1,
    };

    let fix = load_fixture("story-1-deployment-timer-closed-resume.json");
    let branches = fix["branches"].as_array().unwrap();
    let branch_a = branches
        .iter()
        .find(|b| b["name"] == "branch_a_authorized_safe_resume_pi")
        .unwrap();
    let steps = branch_a["steps"].as_array().unwrap();

    // Register local trusted metadata for the exact Pi session in Branch A.
    let reg_req = serde_json::json!({
        "protocol_version": 1,
        "service_instance_id": svc.service_instance_id,
        "op": "resume.register",
        "wake_profile": "default",
        "session_ref": {
            "harness": "pi",
            "host_profile": "default",
            "session_id": "01a27bd3-92a2-720a-bb50-27f803815db5"
        },
        "consumer_id": "pi:01a27bd3-92a2-720a-bb50-27f803815db5",
        "workspace_path": work_dir.to_str().unwrap(),
        "session_path": session_file.to_str().unwrap(),
        "exclusion_key": "pi:default:01a27bd3-92a2-720a-bb50-27f803815db5",
        "exclusion_mechanism": "flock_continuous"
    });
    let (reg_resp, reg_ok) = wire::dispatch_rpc_bytes(
        &serde_json::to_vec(&reg_req).unwrap(),
        &paths,
        &op,
        ts("2026-12-15T17:55:00Z"),
        &svc,
    );
    assert!(reg_ok, "resume.register failed: {reg_resp}");

    // Attach initial open view so Step 2 (clean detach) releases the session lease.
    let init_att_req = serde_json::json!({
        "protocol_version": 1,
        "service_instance_id": svc.service_instance_id,
        "op": "session.attach",
        "wake_profile": "default",
        "attach_mode": "ordinary_reopen",
        "session_ref": {
            "harness": "pi",
            "host_profile": "default",
            "session_id": "01a27bd3-92a2-720a-bb50-27f803815db5"
        },
        "consumer_ids": ["pi:01a27bd3-92a2-720a-bb50-27f803815db5"],
        "surface_mode": "interactive_tui",
        "surface_visibility": "active_view",
        "capabilities": {
            "pull": true,
            "notify_passive": true,
            "notify_next_turn": false,
            "same_chat_wake": true,
            "closed_session_resume": true,
            "draft_detection": true,
            "confirmation_threshold": "payload_marker_observed"
        }
    });
    let (init_att, init_att_ok) = wire::dispatch_rpc_bytes(
        &serde_json::to_vec(&init_att_req).unwrap(),
        &paths,
        &op,
        ts("2026-12-15T18:09:50Z"),
        &svc,
    );
    assert!(init_att_ok, "initial attach failed: {init_att}");

    // Step 1: Operator schedules pinned +4h timer with policy=resume_if_closed.
    let step1_req = &steps[0]["request"];
    let (s1_resp, s1_ok) = wire::dispatch_cli_direct_bytes(
        &serde_json::to_vec(step1_req).unwrap(),
        &paths,
        &op,
        ts("2026-12-15T18:00:00Z"),
    );
    assert!(s1_ok, "step 1 schedule failed: {s1_resp}");
    assert_eq!(s1_resp["requested_policy"], "resume_if_closed");
    let occ_id = s1_resp["occurrence_id"].as_str().unwrap().to_string();
    let grant_id = s1_resp["resume_grant_id"].as_str().unwrap().to_string();

    // Step 2: Chat exits cleanly, releasing session_lease.
    let mut step2_req = steps[1]["request"].clone();
    step2_req["expected_store_incarnation_id"] = serde_json::json!(inc);
    step2_req["attachment_id"] = init_att["attachment_id"].clone();
    step2_req["binding_revision"] = init_att["binding_revision"].clone();
    step2_req["owner_epoch"] = init_att["owner_epoch"].clone();
    let (s2_resp, s2_ok) = wire::dispatch_rpc_bytes(
        &serde_json::to_vec(&step2_req).unwrap(),
        &paths,
        &op,
        ts("2026-12-15T18:10:00Z"),
        &svc,
    );
    assert!(s2_ok && s2_resp["session_lease_released"] == true);

    // Step 3: Scheduler fires timer at 22:00:00Z.
    let tick = agent_wake::scheduler::tick_due_timers(&paths, ts("2026-12-15T22:00:00Z")).unwrap();
    assert_eq!(tick.fired.len(), 1);
    let delivery_id = tick.fired[0].delivery_id;

    // Step 4: Launcher acquires continuous writer lock and atomically claims resume_grant_id.
    let _launcher_lock = agent_wake::resume::try_acquire_exclusive_writer_lock(
        &paths,
        "pi:default:01a27bd3-92a2-720a-bb50-27f803815db5",
        agent_wake::model::ExclusionMechanism::FlockContinuous,
    )
    .unwrap()
    .expect("launcher exclusive writer lock");
    let mut step4_req = steps[3]["request"].clone();
    step4_req["expected_store_incarnation_id"] = serde_json::json!(inc);
    step4_req["occurrence_id"] = serde_json::json!(occ_id);
    step4_req["resume_grant_id"] = serde_json::json!(grant_id);
    let (s4_resp, s4_ok) = wire::dispatch_rpc_bytes(
        &serde_json::to_vec(&step4_req).unwrap(),
        &paths,
        &op,
        ts("2026-12-15T22:00:00.020Z"),
        &svc,
    );
    assert!(s4_ok, "step 4 resume.claim failed: {s4_resp}");
    assert_eq!(s4_resp["grant_state"], "consumed");
    assert_eq!(s4_resp["state"], "claimed");
    assert_eq!(s4_resp["delivery_ids"], serde_json::json!([delivery_id]));
    assert_eq!(
        s4_resp["resolved_target"]["source"],
        "local_trusted_registration"
    );
    let attempt_id = s4_resp["attempt_id"].as_str().unwrap().to_string();
    let owner_epoch = s4_resp["owner_epoch"].as_u64().unwrap();
    let handoff_token = s4_resp["handoff_token"].as_str().unwrap().to_string();
    let wake_nonce = s4_resp["wake_nonce"].as_str().unwrap().to_string();

    // Step 5: Launcher commits durable wake.mark_dispatching before spawn.
    let mut step5_req = steps[4]["request"].clone();
    step5_req["expected_store_incarnation_id"] = serde_json::json!(inc);
    step5_req["attempt_id"] = serde_json::json!(attempt_id);
    step5_req["owner_epoch"] = serde_json::json!(owner_epoch);
    let (s5_resp, s5_ok) = wire::dispatch_rpc_bytes(
        &serde_json::to_vec(&step5_req).unwrap(),
        &paths,
        &op,
        ts("2026-12-15T22:00:00.050Z"),
        &svc,
    );
    assert!(s5_ok && s5_resp["state"] == "dispatching");

    // Step 6: Spawned child attaches via attach_mode=resume_handoff with single-use handoff_token.
    let mut step6_req = steps[5]["request"].clone();
    step6_req["handoff_token"] = serde_json::json!(handoff_token);
    let (s6_resp, s6_ok) = wire::dispatch_rpc_bytes(
        &serde_json::to_vec(&step6_req).unwrap(),
        &paths,
        &op,
        ts("2026-12-15T22:00:01.200Z"),
        &svc,
    );
    assert!(
        s6_ok,
        "step 6 session.attach(resume_handoff) failed: {s6_resp}"
    );
    assert_eq!(s6_resp["session_lease"], "owner");
    assert_eq!(s6_resp["owner_epoch"], owner_epoch);
    assert_eq!(s6_resp["handoff_attempt_id"], attempt_id);
    assert_eq!(
        s6_resp["baselines"]["pi:01a27bd3-92a2-720a-bb50-27f803815db5"]["wake_baseline_id"],
        delivery_id
    );
    assert_eq!(
        s6_resp["baselines"]["pi:01a27bd3-92a2-720a-bb50-27f803815db5"]["new_unread_count"],
        0
    );
    let child_att_id = s6_resp["attachment_id"].as_str().unwrap().to_string();

    // Reusing single-use handoff_token must fail closed.
    let (s6_replay, s6_replay_ok) = wire::dispatch_rpc_bytes(
        &serde_json::to_vec(&step6_req).unwrap(),
        &paths,
        &op,
        ts("2026-12-15T22:00:01.300Z"),
        &svc,
    );
    assert!(!s6_replay_ok);
    assert_eq!(s6_replay["error"]["code"], "stale_attempt");

    // Step 7: Resumed child confirms wake with payload_marker_observed.
    let mut step7_req = steps[6]["request"].clone();
    step7_req["expected_store_incarnation_id"] = serde_json::json!(inc);
    step7_req["attempt_id"] = serde_json::json!(attempt_id);
    step7_req["attachment_id"] = serde_json::json!(child_att_id);
    step7_req["owner_epoch"] = serde_json::json!(owner_epoch);
    step7_req["correlation"]["wake_nonce"] = serde_json::json!(wake_nonce);
    let (s7_resp, s7_ok) = wire::dispatch_rpc_bytes(
        &serde_json::to_vec(&step7_req).unwrap(),
        &paths,
        &op,
        ts("2026-12-15T22:00:02.400Z"),
        &svc,
    );
    assert!(s7_ok, "step 7 wake.confirm failed: {s7_resp}");
    assert_eq!(s7_resp["state"], "confirmed");
    assert_eq!(
        s7_resp["confirmed_delivery_ids"],
        serde_json::json!([delivery_id])
    );
    assert_eq!(s7_resp["unread_count"], 1);

    // Step 8: Explicit events.ack from bound session scope.
    let mut step8_req = steps[7]["request"].clone();
    step8_req["expected_store_incarnation_id"] = serde_json::json!(inc);
    step8_req["delivery_ids"] = serde_json::json!([delivery_id]);
    let bound = CallerContext::bound_direct(
        "pi:01a27bd3-92a2-720a-bb50-27f803815db5",
        Some(SessionRef {
            harness: "pi".to_string(),
            host_profile: "default".to_string(),
            session_id: "01a27bd3-92a2-720a-bb50-27f803815db5".to_string(),
        }),
        None,
        Policy::WakeIfOpen,
    )
    .unwrap();
    let (s8_resp, s8_ok) = wire::dispatch_cli_direct_bytes(
        &serde_json::to_vec(&step8_req).unwrap(),
        &paths,
        &bound,
        ts("2026-12-15T22:00:05Z"),
    );
    assert!(s8_ok, "step 8 events.ack failed: {s8_resp}");
    assert_eq!(s8_resp["acknowledged"], serde_json::json!([delivery_id]));

    // Branch B: Unsupported host (claude-desktop-code, no local registration) returns resume_unsupported
    // and leaves its delivery unread without launching a new conversation.
    let branch_b = branches
        .iter()
        .find(|b| b["name"] == "branch_b_unsupported_resume_degrades_safely")
        .unwrap();
    let b_sched_req = serde_json::json!({
        "protocol_version": 1,
        "op": "timers.schedule",
        "wake_profile": "default",
        "request_id": "sched:claude-desktop-unsupported-03",
        "consumer_id": "claude-desktop-code:7b2e0c4d-3e19-4c55-9a21-6c8f5e0a1111",
        "pinned_session_ref": {
            "harness": "claude-desktop-code",
            "host_profile": "default",
            "session_id": "7b2e0c4d-3e19-4c55-9a21-6c8f5e0a1111"
        },
        "schedule_spec": {
            "kind": "relative",
            "delay_seconds": 60
        },
        "grace_seconds": 900,
        "policy": "resume_if_closed",
        "payload": {
            "kind": "reminder",
            "subject_ref": "deploy:prod-us-east-2026-12-15",
            "summary": "Recheck unsupported host"
        }
    });
    let (bs_resp, bs_ok) = wire::dispatch_cli_direct_bytes(
        &serde_json::to_vec(&b_sched_req).unwrap(),
        &paths,
        &op,
        ts("2026-12-15T22:01:00Z"),
    );
    assert!(bs_ok, "branch b schedule failed: {bs_resp}");
    let b_occ = bs_resp["occurrence_id"].as_str().unwrap().to_string();
    let b_grant = bs_resp["resume_grant_id"].as_str().unwrap().to_string();

    let b_tick =
        agent_wake::scheduler::tick_due_timers(&paths, ts("2026-12-15T22:02:00Z")).unwrap();
    assert_eq!(b_tick.fired.len(), 1);
    let b_delivery_id = b_tick.fired[0].delivery_id;

    let mut b_claim_req = branch_b["request"].clone();
    b_claim_req["expected_store_incarnation_id"] = serde_json::json!(inc);
    b_claim_req["occurrence_id"] = serde_json::json!(b_occ);
    b_claim_req["resume_grant_id"] = serde_json::json!(b_grant);
    let (bc_resp, bc_ok) = wire::dispatch_rpc_bytes(
        &serde_json::to_vec(&b_claim_req).unwrap(),
        &paths,
        &op,
        ts("2026-12-15T22:02:01Z"),
        &svc,
    );
    assert!(!bc_ok);
    assert_eq!(bc_resp["error"]["code"], "resume_unsupported");
    assert_eq!(bc_resp["error"]["details"]["delivery_id"], b_delivery_id);
    assert_eq!(
        bc_resp["error"]["details"]["fallback_applied"],
        "notify_and_inbox_only"
    );

    // Delivery remains unread in inbox.
    let snap = store::snapshot(
        &paths,
        &op,
        "claude-desktop-code:7b2e0c4d-3e19-4c55-9a21-6c8f5e0a1111",
        None,
    )
    .unwrap();
    assert_eq!(snap.unread_count, Some(1));
}
