use serde_json::Value;
use std::fs;
use std::io::Write;
use std::path::Path;
use std::process::{Command, Output, Stdio};
use tempfile::TempDir;

fn bin() -> &'static str {
    env!("CARGO_BIN_EXE_agent-wake")
}

fn run_cli(state_dir: &Path, args: &[&str], stdin_data: Option<&str>) -> Output {
    let mut cmd = Command::new(bin());
    cmd.arg("--state-dir").arg(state_dir);
    cmd.args(args);
    cmd.stdin(if stdin_data.is_some() {
        Stdio::piped()
    } else {
        Stdio::null()
    });
    cmd.stdout(Stdio::piped());
    cmd.stderr(Stdio::piped());
    let mut child = cmd.spawn().expect("spawn agent-wake");
    if let Some(input) = stdin_data {
        child
            .stdin
            .as_mut()
            .unwrap()
            .write_all(input.as_bytes())
            .unwrap();
    }
    child.wait_with_output().expect("wait agent-wake")
}

fn parse_stdout_json(out: &Output) -> Value {
    let s = String::from_utf8(out.stdout.clone()).expect("utf8 stdout");
    serde_json::from_str(&s).unwrap_or_else(|e| {
        panic!(
            "expected JSON on stdout, got {:?} (stderr: {:?}): {}",
            s,
            String::from_utf8_lossy(&out.stderr),
            e
        )
    })
}

#[test]
fn cli_five_command_walkthrough_and_cross_process_durability() {
    let tmp = TempDir::new().unwrap();
    let state = tmp.path();

    // Fresh read-only status creates zero files
    let st0 = run_cli(state, &["status", "--json"], None);
    assert!(st0.status.success());
    let st0_json = parse_stdout_json(&st0);
    assert_eq!(st0_json["store_health"], "uninitialized");
    assert_eq!(st0_json["daemon_phase"], "offline");
    assert!(!state.join("profiles").exists());

    // 1. Producer publishes via stdin and exits
    let payload = r#"{
        "consumer_id": "inbox:ops",
        "idempotency_key": "deploy:v42",
        "policy": "wake_if_open",
        "event": {
            "kind": "rollout_complete",
            "occurred_at": "2026-12-15T21:10:00Z",
            "subject_ref": "deploy:staging-v42",
            "summary": "Staging rollout completed",
            "details": { "revision": "v42", "replicas": 3 }
        }
    }"#;
    let pub_out = run_cli(
        state,
        &[
            "--producer",
            "deploy-watcher",
            "events",
            "publish",
            "--stdin",
            "--json",
        ],
        Some(payload),
    );
    assert!(
        pub_out.status.success(),
        "stderr: {}",
        String::from_utf8_lossy(&pub_out.stderr)
    );
    let pub_json = parse_stdout_json(&pub_out);
    assert_eq!(pub_json["protocol_version"], 1);
    assert_eq!(pub_json["ok"], true);
    assert_eq!(pub_json["delivery_id"], 1);
    assert_eq!(pub_json["duplicate"], false);
    assert_eq!(pub_json["producer_namespace"], "deploy-watcher");
    let store_inc = pub_json["store_incarnation_id"]
        .as_str()
        .unwrap()
        .to_string();

    // 2. Unrelated process snapshots and lists (human + json), never ACKing
    let snap_out = run_cli(
        state,
        &["events", "snapshot", "--consumer", "inbox:ops", "--json"],
        None,
    );
    assert!(snap_out.status.success());
    let snap_json = parse_stdout_json(&snap_out);
    assert_eq!(snap_json["store_health"], "ready");
    assert_eq!(snap_json["daemon_phase"], "offline");
    assert_eq!(snap_json["store_incarnation_id"], store_inc);
    assert_eq!(snap_json["cursor"], 1);
    assert_eq!(snap_json["unread_count"], 1);

    let list_out = run_cli(
        state,
        &["events", "list", "--consumer", "inbox:ops", "--json"],
        None,
    );
    assert!(list_out.status.success());
    let list_json = parse_stdout_json(&list_out);
    assert_eq!(list_json["deliveries"].as_array().unwrap().len(), 1);
    assert_eq!(list_json["deliveries"][0]["acked_at"], Value::Null);

    // 3. Unrelated process inspects full payload via show (still unread!)
    let show_out = run_cli(
        state,
        &["events", "show", "--consumer", "inbox:ops", "1", "--json"],
        None,
    );
    assert!(show_out.status.success());
    let show_json = parse_stdout_json(&show_out);
    assert_eq!(show_json["delivery"]["details"]["revision"], "v42");
    assert_eq!(show_json["delivery"]["acked_at"], Value::Null);

    // 4. Explicit ACK with expected_store_incarnation_id
    let ack_out = run_cli(
        state,
        &[
            "events",
            "ack",
            "--consumer",
            "inbox:ops",
            "--expected-store-incarnation",
            &store_inc,
            "1",
            "--json",
        ],
        None,
    );
    assert!(ack_out.status.success());
    let ack_json = parse_stdout_json(&ack_out);
    assert_eq!(ack_json["acknowledged"], serde_json::json!([1]));
    assert_eq!(ack_json["already_acked"], serde_json::json!([]));

    // Repeat ACK reports already_acked
    let ack_again = run_cli(
        state,
        &[
            "events",
            "ack",
            "--consumer",
            "inbox:ops",
            "--expected-store-incarnation",
            &store_inc,
            "1",
            "--json",
        ],
        None,
    );
    assert!(ack_again.status.success());
    let ack_again_json = parse_stdout_json(&ack_again);
    assert_eq!(ack_again_json["acknowledged"], serde_json::json!([]));
    assert_eq!(ack_again_json["already_acked"], serde_json::json!([1]));

    // 5. Verify unread == 0 while cursor stays 1 (never regresses)
    let verify_out = run_cli(
        state,
        &["events", "snapshot", "--consumer", "inbox:ops", "--json"],
        None,
    );
    assert!(verify_out.status.success());
    let verify_json = parse_stdout_json(&verify_out);
    assert_eq!(verify_json["unread_count"], 0);
    assert_eq!(verify_json["cursor"], 1);

    // Duplicate publish returns duplicate: true with original receipt
    let dup_out = run_cli(
        state,
        &[
            "--producer",
            "deploy-watcher",
            "events",
            "publish",
            "--stdin",
            "--json",
        ],
        Some(payload),
    );
    assert!(dup_out.status.success());
    let dup_json = parse_stdout_json(&dup_out);
    assert_eq!(dup_json["duplicate"], true);
    assert_eq!(dup_json["delivery_id"], 1);

    // Human output mode succeeds and stays clean
    let human_status = run_cli(state, &["status"], None);
    assert!(human_status.status.success());
    let human_str = String::from_utf8(human_status.stdout).unwrap();
    assert!(human_str.contains("Store health: ready"));
    assert!(human_str.contains("Daemon phase: offline"));
}

#[test]
fn cli_wire_config_backup_restore_mismatch_and_corrupt_store() {
    let tmp = TempDir::new().unwrap();
    let state = tmp.path();

    // Configure a registered producer with ceiling inbox_only
    let cfg_out = run_cli(
        state,
        &[
            "config",
            "set-producer",
            "ci",
            "--namespace",
            "ci-watch",
            "--policy-ceiling",
            "inbox_only",
            "--allow-consumer",
            "inbox:ci",
            "--json",
        ],
        None,
    );
    assert!(cfg_out.status.success());

    // Wire request exceeding ceiling exits non-zero with policy_ceiling_exceeded on stdout
    let bad_wire = r#"{"protocol_version":1,"op":"events.publish","wake_profile":"default","idempotency_key":"k1","consumer_id":"inbox:ci","policy":"wake_if_open","event":{"kind":"checks_passed","occurred_at":"2026-12-15T19:00:00Z","subject_ref":"s1","summary":"hi"}}"#;
    let wire_fail = run_cli(state, &["--as-producer", "ci", "wire"], Some(bad_wire));
    assert!(!wire_fail.status.success());
    let fail_json = parse_stdout_json(&wire_fail);
    assert_eq!(fail_json["ok"], false);
    assert_eq!(fail_json["error"]["code"], "policy_ceiling_exceeded");

    // Valid wire request succeeds
    let good_wire = r#"{"protocol_version":1,"op":"events.publish","wake_profile":"default","idempotency_key":"k1","consumer_id":"inbox:ci","policy":"inbox_only","event":{"kind":"checks_passed","occurred_at":"2026-12-15T19:00:00Z","subject_ref":"s1","summary":"hi"}}"#;
    let wire_ok = run_cli(state, &["--as-producer", "ci", "wire"], Some(good_wire));
    assert!(wire_ok.status.success());
    let ok_json = parse_stdout_json(&wire_ok);
    assert_eq!(ok_json["ok"], true);
    let orig_inc = ok_json["store_incarnation_id"]
        .as_str()
        .unwrap()
        .to_string();

    // Backup & restore rotates store_incarnation_id -> ACK with orig_inc fails non-zero
    let backup = tmp.path().join("snap.sqlite3");
    let bk_out = run_cli(
        state,
        &[
            "store",
            "backup",
            "--to",
            backup.to_str().unwrap(),
            "--json",
        ],
        None,
    );
    assert!(bk_out.status.success());
    let rs_out = run_cli(
        state,
        &[
            "store",
            "restore",
            "--from",
            backup.to_str().unwrap(),
            "--json",
        ],
        None,
    );
    assert!(rs_out.status.success());
    let rs_json = parse_stdout_json(&rs_out);
    assert_ne!(rs_json["store_incarnation_id"], orig_inc);

    let mismatch_out = run_cli(
        state,
        &[
            "events",
            "ack",
            "--consumer",
            "inbox:ci",
            "--expected-store-incarnation",
            &orig_inc,
            "1",
            "--json",
        ],
        None,
    );
    assert!(!mismatch_out.status.success());
    let mm_json = parse_stdout_json(&mismatch_out);
    assert_eq!(mm_json["error"]["code"], "store_identity_mismatch");

    // Corrupt store on another profile exits non-zero with corrupt_store and leaves file untouched
    let bad_db_dir = state.join("profiles").join("broken");
    fs::create_dir_all(&bad_db_dir).unwrap();
    let bad_db = bad_db_dir.join("inbox.sqlite3");
    fs::write(&bad_db, b"corrupted").unwrap();
    let corrupt_out = run_cli(
        state,
        &[
            "--profile",
            "broken",
            "events",
            "snapshot",
            "--consumer",
            "inbox:ci",
            "--json",
        ],
        None,
    );
    assert!(!corrupt_out.status.success());
    let c_json = parse_stdout_json(&corrupt_out);
    assert_eq!(c_json["error"]["code"], "corrupt_store");
    assert_eq!(fs::read(&bad_db).unwrap(), b"corrupted");
}

#[test]
fn cli_ack_all_batches_and_reports_ceiling() {
    let tmp = TempDir::new().unwrap();
    let state = tmp.path();

    for i in 1..=3 {
        let out = run_cli(
            state,
            &[
                "events",
                "publish",
                "--consumer",
                "inbox:batch",
                "--idempotency-key",
                &format!("k{}", i),
                "--kind",
                "notice",
                "--occurred-at",
                "2026-12-15T19:00:00Z",
                "--subject-ref",
                &format!("item:{}", i),
                "--summary",
                &format!("Item {}", i),
                "--json",
            ],
            None,
        );
        assert!(out.status.success());
    }

    let ack_all = run_cli(
        state,
        &[
            "events",
            "ack",
            "--consumer",
            "inbox:batch",
            "--all",
            "--json",
        ],
        None,
    );
    assert!(ack_all.status.success());
    let j = parse_stdout_json(&ack_all);
    assert_eq!(j["up_to_cursor"], 3);
    assert_eq!(j["acknowledged"], serde_json::json!([1, 2, 3]));
}

#[test]
fn cli_wire_and_stdin_block_cross_profile_privilege_escalation() {
    let tmp = TempDir::new().unwrap();
    let state = tmp.path();

    // Seed profile `b` with a delivery owned by inbox:x (profile `b` has NO config for agent1 or prod1)
    let seed_b = run_cli(
        state,
        &[
            "--profile",
            "b",
            "events",
            "publish",
            "--consumer",
            "inbox:x",
            "--idempotency-key",
            "secret-b-1",
            "--kind",
            "secret",
            "--occurred-at",
            "2026-12-15T19:00:00Z",
            "--subject-ref",
            "ref:b1",
            "--summary",
            "Secret in profile b",
            "--json",
        ],
        None,
    );
    assert!(seed_b.status.success());
    let b_inc = parse_stdout_json(&seed_b)["store_incarnation_id"]
        .as_str()
        .unwrap()
        .to_string();

    // Configure bound caller `agent1` and registered producer `prod1` ONLY in profile `a`
    assert!(
        run_cli(
            state,
            &[
                "--profile",
                "a",
                "config",
                "set-bound-caller",
                "agent1",
                "--consumer",
                "inbox:x",
                "--json",
            ],
            None,
        )
        .status
        .success()
    );
    assert!(
        run_cli(
            state,
            &[
                "--profile",
                "a",
                "config",
                "set-producer",
                "prod1",
                "--namespace",
                "prod-a",
                "--policy-ceiling",
                "wake_if_open",
                "--allow-consumer",
                "inbox:x",
                "--json",
            ],
            None,
        )
        .status
        .success()
    );

    // 1. Bound caller in profile `a` tries to `events.show` profile `b` via `wire` -> MUST fail closed!
    let cross_show = r#"{"protocol_version":1,"op":"events.show","wake_profile":"b","consumer_id":"inbox:x","delivery_id":1}"#;
    let out_show = run_cli(
        state,
        &["--profile", "a", "--as-bound-caller", "agent1", "wire"],
        Some(cross_show),
    );
    assert!(!out_show.status.success());
    assert_eq!(
        parse_stdout_json(&out_show)["error"]["code"],
        "consumer_unauthorized"
    );

    // 2. Bound caller in profile `a` tries to `events.ack` profile `b` via `wire` -> MUST fail closed!
    let cross_ack = format!(
        r#"{{"protocol_version":1,"op":"events.ack","wake_profile":"b","expected_store_incarnation_id":"{}","consumer_id":"inbox:x","delivery_ids":[1]}}"#,
        b_inc
    );
    let out_ack = run_cli(
        state,
        &["--profile", "a", "--as-bound-caller", "agent1", "wire"],
        Some(&cross_ack),
    );
    assert!(!out_ack.status.success());
    assert_eq!(
        parse_stdout_json(&out_ack)["error"]["code"],
        "consumer_unauthorized"
    );

    // 3. Producer in profile `a` tries to publish into profile `b` via `wire` -> MUST fail closed!
    let cross_pub = r#"{"protocol_version":1,"op":"events.publish","wake_profile":"b","idempotency_key":"x1","consumer_id":"inbox:x","policy":"wake_if_open","event":{"kind":"x","occurred_at":"2026-12-15T19:00:00Z","subject_ref":"s","summary":"m"}}"#;
    let out_pub = run_cli(
        state,
        &["--profile", "a", "--as-producer", "prod1", "wire"],
        Some(cross_pub),
    );
    assert!(!out_pub.status.success());
    assert_eq!(
        parse_stdout_json(&out_pub)["error"]["code"],
        "consumer_unauthorized"
    );

    // 4. `events publish --stdin` rejects mismatched `wake_profile` and wrong `op`!
    let stdin_cross = run_cli(
        state,
        &[
            "--profile",
            "a",
            "--as-producer",
            "prod1",
            "events",
            "publish",
            "--stdin",
            "--json",
        ],
        Some(cross_pub),
    );
    assert!(!stdin_cross.status.success());
    assert_eq!(
        parse_stdout_json(&stdin_cross)["error"]["code"],
        "consumer_unauthorized"
    );

    let bad_op_stdin = r#"{"protocol_version":1,"op":"events.ack","wake_profile":"a","idempotency_key":"x2","consumer_id":"inbox:x","policy":"inbox_only","event":{"kind":"x","occurred_at":"2026-12-15T19:00:00Z","subject_ref":"s","summary":"m"}}"#;
    let stdin_bad_op = run_cli(
        state,
        &[
            "--profile",
            "a",
            "--as-producer",
            "prod1",
            "events",
            "publish",
            "--stdin",
            "--json",
        ],
        Some(bad_op_stdin),
    );
    assert!(!stdin_bad_op.status.success());
    assert_eq!(
        parse_stdout_json(&stdin_bad_op)["error"]["code"],
        "invalid_payload"
    );

    // Verify profile `b`'s delivery #1 was neither ACKed nor joined by a second delivery
    let snap_b = run_cli(
        state,
        &[
            "--profile",
            "b",
            "events",
            "snapshot",
            "--consumer",
            "inbox:x",
            "--json",
        ],
        None,
    );
    assert!(snap_b.status.success());
    let snap_b_json = parse_stdout_json(&snap_b);
    assert_eq!(snap_b_json["cursor"], 1);
    assert_eq!(snap_b_json["unread_count"], 1);
}

#[test]
fn cli_flag_publish_requires_occurred_at_and_retries_idempotently() {
    let tmp = TempDir::new().unwrap();
    let state = tmp.path();

    // Missing --occurred-at fails closed with invalid_payload JSON
    let missing_ts = run_cli(
        state,
        &[
            "events",
            "publish",
            "--consumer",
            "inbox:retry",
            "--idempotency-key",
            "retry-1",
            "--kind",
            "notice",
            "--subject-ref",
            "sub:1",
            "--summary",
            "Retryable event",
            "--json",
        ],
        None,
    );
    assert!(!missing_ts.status.success());
    assert_eq!(
        parse_stdout_json(&missing_ts)["error"]["code"],
        "invalid_payload"
    );

    // Retrying the exact same flag-based command reproduces canonical_sha256 and returns duplicate: true
    let args = [
        "events",
        "publish",
        "--consumer",
        "inbox:retry",
        "--idempotency-key",
        "retry-1",
        "--policy",
        "wake_if_open",
        "--kind",
        "notice",
        "--occurred-at",
        "2026-12-15T19:00:00Z",
        "--subject-ref",
        "sub:1",
        "--summary",
        "Retryable event",
        "--json",
    ];
    let first = run_cli(state, &args, None);
    assert!(first.status.success());
    let j1 = parse_stdout_json(&first);
    assert_eq!(j1["duplicate"], false);

    let second = run_cli(state, &args, None);
    assert!(second.status.success());
    let j2 = parse_stdout_json(&second);
    assert_eq!(j2["duplicate"], true);
    assert_eq!(j2["delivery_id"], j1["delivery_id"]);
    assert_eq!(j2["event_id"], j1["event_id"]);
    assert_eq!(j2["canonical_sha256"], j1["canonical_sha256"]);
}

#[test]
fn cli_json_argument_errors_emit_structured_json_and_exit_one() {
    let tmp = TempDir::new().unwrap();
    let state = tmp.path();

    // Missing required --consumer under --json emits canonical v1 JSON on stdout and exits 1
    let bad_snap = run_cli(state, &["events", "snapshot", "--json"], None);
    assert_eq!(bad_snap.status.code(), Some(1));
    let j = parse_stdout_json(&bad_snap);
    assert_eq!(j["protocol_version"], 1);
    assert_eq!(j["ok"], false);
    assert_eq!(j["error"]["code"], "invalid_payload");

    // Unknown flag on `wire` also emits canonical v1 JSON on stdout and exits 1
    let bad_wire = run_cli(state, &["wire", "--no-such-flag"], None);
    assert_eq!(bad_wire.status.code(), Some(1));
    let jw = parse_stdout_json(&bad_wire);
    assert_eq!(jw["protocol_version"], 1);
    assert_eq!(jw["ok"], false);
    assert_eq!(jw["error"]["code"], "invalid_payload");

    // Option values literally equal to "mcp" on non-MCP commands still emit JSON errors on stdout
    let bad_consumer_mcp = run_cli(
        state,
        &["events", "list", "--consumer", "mcp", "--json", "--bogus"],
        None,
    );
    assert_eq!(bad_consumer_mcp.status.code(), Some(1));
    let jc = parse_stdout_json(&bad_consumer_mcp);
    assert_eq!(jc["protocol_version"], 1);
    assert_eq!(jc["ok"], false);
    assert_eq!(jc["error"]["code"], "invalid_payload");

    let bad_summary_mcp = run_cli(
        state,
        &[
            "events",
            "publish",
            "--consumer",
            "inbox:ops",
            "--summary",
            "mcp",
            "--json",
            "--bogus",
        ],
        None,
    );
    assert_eq!(bad_summary_mcp.status.code(), Some(1));
    let js = parse_stdout_json(&bad_summary_mcp);
    assert_eq!(js["protocol_version"], 1);
    assert_eq!(js["ok"], false);
    assert_eq!(js["error"]["code"], "invalid_payload");
}

#[test]
fn cli_session_ownership_busy_guard_failover_and_diagnostics() {
    let tmp = TempDir::new().unwrap();
    let state = tmp.path();

    let init = run_cli(state, &["init", "--json"], None);
    assert!(init.status.success());
    let inc = parse_stdout_json(&init)["store_incarnation_id"]
        .as_str()
        .unwrap()
        .to_string();

    // First verify a plain `session attach` (no capability flags, no --local-readiness) defaults
    // to passive (D2) and NEVER claims newly published work.
    let passive_att = run_cli(
        state,
        &[
            "session",
            "attach",
            "--harness",
            "demo",
            "--host-profile",
            "default",
            "--session-id",
            "s-passive",
            "--consumer",
            "demo:s-passive",
            "--lease-ttl",
            "60",
            "--json",
        ],
        None,
    );
    assert!(passive_att.status.success());
    let pa = parse_stdout_json(&passive_att);
    let pa_id = pa["attachment_id"].as_str().unwrap().to_string();
    let pub_passive = run_cli(
        state,
        &[
            "events",
            "publish",
            "--consumer",
            "demo:s-passive",
            "--idempotency-key",
            "passive-1",
            "--policy",
            "wake_if_open",
            "--kind",
            "ci.completed",
            "--occurred-at",
            "2026-12-16T12:00:00Z",
            "--subject-ref",
            "opaque:passive",
            "--summary",
            "Passive event",
            "--json",
        ],
        None,
    );
    assert!(pub_passive.status.success());
    let passive_claim = run_cli(
        state,
        &[
            "wake",
            "claim",
            "--expected-incarnation",
            &inc,
            "--attachment-id",
            &pa_id,
            "--binding-revision",
            "1",
            "--owner-epoch",
            "1",
            "--consumer",
            "demo:s-passive",
            "--json",
        ],
        None,
    );
    assert!(passive_claim.status.success());
    let pc_json = parse_stdout_json(&passive_claim);
    assert_eq!(pc_json["claimed"], false);
    assert_eq!(pc_json["deferred"], true);
    assert_eq!(pc_json["defer_reason"], "same_chat_wake_unsupported");

    // Attach View A (owner) and View B (standby) on the same session with opt-in wake capabilities.
    let att_a_out = run_cli(
        state,
        &[
            "session",
            "attach",
            "--harness",
            "demo",
            "--host-profile",
            "default",
            "--session-id",
            "s-1",
            "--consumer",
            "demo:s-1",
            "--same-chat-wake",
            "--draft-detection",
            "--local-readiness",
            "ready",
            "--lease-ttl",
            "60",
            "--json",
        ],
        None,
    );
    assert!(att_a_out.status.success());
    let att_a = parse_stdout_json(&att_a_out);
    assert_eq!(att_a["session_lease"], "owner");
    assert_eq!(att_a["owner_epoch"], 1);
    let att_a_id = att_a["attachment_id"].as_str().unwrap().to_string();

    let att_b_out = run_cli(
        state,
        &[
            "session",
            "attach",
            "--harness",
            "demo",
            "--host-profile",
            "default",
            "--session-id",
            "s-1",
            "--consumer",
            "demo:s-1",
            "--same-chat-wake",
            "--draft-detection",
            "--local-readiness",
            "ready",
            "--lease-ttl",
            "60",
            "--json",
        ],
        None,
    );
    assert!(att_b_out.status.success());
    let att_b = parse_stdout_json(&att_b_out);
    assert_eq!(att_b["session_lease"], "standby");
    assert_eq!(att_b["owner_epoch"], 1);
    let att_b_id = att_b["attachment_id"].as_str().unwrap().to_string();

    // Publish an event after both views attached.
    let pub_out = run_cli(
        state,
        &[
            "events",
            "publish",
            "--consumer",
            "demo:s-1",
            "--idempotency-key",
            "cli-wake-1",
            "--policy",
            "wake_if_open",
            "--kind",
            "ci.completed",
            "--occurred-at",
            "2026-12-16T12:00:00Z",
            "--subject-ref",
            "opaque:pr-10",
            "--summary",
            "UNTRUSTED_CLI_SECRET_SUMMARY",
            "--json",
        ],
        None,
    );
    assert!(pub_out.status.success());

    // View B (standby) is denied wake.claim with lease_held_by_other.
    let deny_b = run_cli(
        state,
        &[
            "wake",
            "claim",
            "--expected-incarnation",
            &inc,
            "--attachment-id",
            &att_b_id,
            "--binding-revision",
            "1",
            "--owner-epoch",
            "1",
            "--consumer",
            "demo:s-1",
            "--json",
        ],
        None,
    );
    assert_eq!(deny_b.status.code(), Some(1));
    assert_eq!(
        parse_stdout_json(&deny_b)["error"]["code"],
        "lease_held_by_other"
    );

    // View A sets busy guard -> wake.claim defers cleanly without claiming.
    let busy_claim = run_cli(
        state,
        &[
            "wake",
            "claim",
            "--expected-incarnation",
            &inc,
            "--attachment-id",
            &att_a_id,
            "--binding-revision",
            "1",
            "--owner-epoch",
            "1",
            "--consumer",
            "demo:s-1",
            "--local-readiness",
            "busy",
            "--guard-reason",
            "turn_in_progress",
            "--json",
        ],
        None,
    );
    assert!(busy_claim.status.success());
    let bc_json = parse_stdout_json(&busy_claim);
    assert_eq!(bc_json["claimed"], false);
    assert_eq!(bc_json["deferred"], true);
    assert_eq!(bc_json["defer_reason"], "turn_in_progress");

    // View A detaches -> View B promotes to owner (epoch 2) and claims the pending delivery!
    let det_a = run_cli(
        state,
        &[
            "session",
            "detach",
            "--expected-incarnation",
            &inc,
            "--attachment-id",
            &att_a_id,
            "--binding-revision",
            "1",
            "--owner-epoch",
            "1",
            "--json",
        ],
        None,
    );
    assert!(det_a.status.success());
    assert_eq!(parse_stdout_json(&det_a)["session_lease_released"], true);

    let promo_b = run_cli(
        state,
        &[
            "session",
            "heartbeat",
            "--expected-incarnation",
            &inc,
            "--attachment-id",
            &att_b_id,
            "--binding-revision",
            "1",
            "--owner-epoch",
            "1",
            "--request-ownership",
            "--json",
        ],
        None,
    );
    assert!(promo_b.status.success());
    let pb_json = parse_stdout_json(&promo_b);
    assert_eq!(pb_json["session_lease"], "owner");
    assert_eq!(pb_json["owner_epoch"], 2);

    let claim_b = run_cli(
        state,
        &[
            "wake",
            "claim",
            "--expected-incarnation",
            &inc,
            "--attachment-id",
            &att_b_id,
            "--binding-revision",
            "1",
            "--owner-epoch",
            "2",
            "--consumer",
            "demo:s-1",
            "--json",
        ],
        None,
    );
    assert!(claim_b.status.success());
    let cb_json = parse_stdout_json(&claim_b);
    assert_eq!(cb_json["claimed"], true);
    assert_eq!(cb_json["delivery_ids"], serde_json::json!([2]));

    // Diagnostics shows active owner & suppressions and never leaks untrusted summary.
    let diag_out = run_cli(
        state,
        &[
            "wake",
            "diagnostics",
            "--harness",
            "demo",
            "--host-profile",
            "default",
            "--session-id",
            "s-1",
            "--json",
        ],
        None,
    );
    assert!(diag_out.status.success());
    let diag_text = String::from_utf8_lossy(&diag_out.stdout);
    assert!(!diag_text.contains("UNTRUSTED_CLI_SECRET_SUMMARY"));
    let diag_json = parse_stdout_json(&diag_out);
    assert_eq!(diag_json["sessions"][0]["owner_attachment_id"], att_b_id);
    assert_eq!(diag_json["sessions"][0]["owner_epoch"], 2);
}

#[test]
fn cli_bound_adapter_config_surface_policy_and_bound_agent_denial() {
    let tmp = TempDir::new().unwrap();
    let state = tmp.path();

    let init = run_cli(state, &["init", "--json"], None);
    assert!(init.status.success());
    let inc = parse_stdout_json(&init)["store_incarnation_id"]
        .as_str()
        .unwrap()
        .to_string();

    // Configure a BoundAdapter via CLI and an operator D2 wake surface policy for a draft-blind surface.
    let set_ad = run_cli(
        state,
        &[
            "config",
            "set-bound-adapter",
            "pi-adapter",
            "--harness",
            "pi",
            "--allow-consumer",
            "pi:allowed",
            "--json",
        ],
        None,
    );
    assert!(set_ad.status.success());

    // BoundAdapter attaches to its allowed consumer as draft-blind (no --draft-detection).
    let att_out = run_cli(
        state,
        &[
            "--as-bound-adapter",
            "pi-adapter",
            "session",
            "attach",
            "--harness",
            "pi",
            "--host-profile",
            "default",
            "--session-id",
            "s-ad-1",
            "--consumer",
            "pi:allowed",
            "--same-chat-wake",
            "--local-readiness",
            "ready",
            "--lease-ttl",
            "60",
            "--json",
        ],
        None,
    );
    assert!(att_out.status.success());
    let att_id = parse_stdout_json(&att_out)["attachment_id"]
        .as_str()
        .unwrap()
        .to_string();

    // BoundAdapter is refused on a consumer outside its allowlist.
    let bad_att = run_cli(
        state,
        &[
            "--as-bound-adapter",
            "pi-adapter",
            "session",
            "attach",
            "--harness",
            "pi",
            "--host-profile",
            "default",
            "--session-id",
            "s-ad-2",
            "--consumer",
            "pi:forbidden",
            "--json",
        ],
        None,
    );
    assert_eq!(bad_att.status.code(), Some(1));
    assert_eq!(
        parse_stdout_json(&bad_att)["error"]["code"],
        "consumer_unauthorized"
    );

    // Publish event -> without operator D2 policy, draft-blind adapter defers.
    assert!(
        run_cli(
            state,
            &[
                "events",
                "publish",
                "--consumer",
                "pi:allowed",
                "--idempotency-key",
                "d2-cli-1",
                "--policy",
                "wake_if_open",
                "--kind",
                "ci.completed",
                "--occurred-at",
                "2026-12-16T12:00:00Z",
                "--subject-ref",
                "opaque:d2",
                "--summary",
                "Done",
                "--json",
            ],
            None,
        )
        .status
        .success()
    );
    let def = run_cli(
        state,
        &[
            "--as-bound-adapter",
            "pi-adapter",
            "wake",
            "claim",
            "--expected-incarnation",
            &inc,
            "--attachment-id",
            &att_id,
            "--binding-revision",
            "1",
            "--owner-epoch",
            "1",
            "--consumer",
            "pi:allowed",
            "--json",
        ],
        None,
    );
    assert!(def.status.success());
    assert_eq!(
        parse_stdout_json(&def)["defer_reason"],
        "draft_detection_unavailable"
    );

    // Operator configures D2 wake surface policy -> BoundAdapter can now claim!
    assert!(
        run_cli(
            state,
            &[
                "config",
                "set-wake-surface-policy",
                "--harness",
                "pi",
                "--host-profile",
                "default",
                "--surface-mode",
                "interactive_tui",
                "--allow-wake-without-draft-guard",
                "--json",
            ],
            None,
        )
        .status
        .success()
    );
    let cl = run_cli(
        state,
        &[
            "--as-bound-adapter",
            "pi-adapter",
            "wake",
            "claim",
            "--expected-incarnation",
            &inc,
            "--attachment-id",
            &att_id,
            "--binding-revision",
            "1",
            "--owner-epoch",
            "1",
            "--consumer",
            "pi:allowed",
            "--json",
        ],
        None,
    );
    assert!(cl.status.success());
    assert_eq!(parse_stdout_json(&cl)["claimed"], true);

    // Persist session_stopped, then verify:
    // 1. BoundAgent (--as-bound-consumer) is DENIED clear-stop (both default and human_turn) and detach!
    // 2. BoundAdapter calling clear-stop without --source hits default `operator_clear` and is denied!
    // 3. Operator calling clear-stop without --source succeeds via default `operator_clear`.
    assert!(
        run_cli(
            state,
            &[
                "--as-bound-adapter",
                "pi-adapter",
                "session",
                "stop",
                "--expected-incarnation",
                &inc,
                "--harness",
                "pi",
                "--host-profile",
                "default",
                "--session-id",
                "s-ad-1",
                "--reason",
                "user_escape",
                "--json",
            ],
            None,
        )
        .status
        .success()
    );

    let agent_clear = run_cli(
        state,
        &[
            "--as-bound-consumer",
            "pi:allowed",
            "--bound-harness",
            "pi",
            "--bound-host-profile",
            "default",
            "--bound-session-id",
            "s-ad-1",
            "session",
            "clear-stop",
            "--expected-incarnation",
            &inc,
            "--harness",
            "pi",
            "--host-profile",
            "default",
            "--session-id",
            "s-ad-1",
            "--source",
            "human_turn",
            "--json",
        ],
        None,
    );
    assert_eq!(agent_clear.status.code(), Some(1));
    assert_eq!(
        parse_stdout_json(&agent_clear)["error"]["code"],
        "consumer_unauthorized"
    );

    let agent_detach = run_cli(
        state,
        &[
            "--as-bound-consumer",
            "pi:allowed",
            "--bound-harness",
            "pi",
            "--bound-host-profile",
            "default",
            "--bound-session-id",
            "s-ad-1",
            "session",
            "detach",
            "--expected-incarnation",
            &inc,
            "--attachment-id",
            &att_id,
            "--binding-revision",
            "1",
            "--owner-epoch",
            "1",
            "--json",
        ],
        None,
    );
    assert_eq!(agent_detach.status.code(), Some(1));
    assert_eq!(
        parse_stdout_json(&agent_detach)["error"]["code"],
        "consumer_unauthorized"
    );

    // Adapter calling clear-stop without --source defaults to operator_clear (operator-only -> denied).
    let adapter_default_clear = run_cli(
        state,
        &[
            "--as-bound-adapter",
            "pi-adapter",
            "session",
            "clear-stop",
            "--expected-incarnation",
            &inc,
            "--harness",
            "pi",
            "--host-profile",
            "default",
            "--session-id",
            "s-ad-1",
            "--json",
        ],
        None,
    );
    assert_eq!(adapter_default_clear.status.code(), Some(1));
    assert_eq!(
        parse_stdout_json(&adapter_default_clear)["error"]["code"],
        "consumer_unauthorized"
    );

    // Operator calling clear-stop without --source succeeds cleanly.
    let op_clear = run_cli(
        state,
        &[
            "session",
            "clear-stop",
            "--expected-incarnation",
            &inc,
            "--harness",
            "pi",
            "--host-profile",
            "default",
            "--session-id",
            "s-ad-1",
            "--json",
        ],
        None,
    );
    assert!(op_clear.status.success());
    assert_eq!(parse_stdout_json(&op_clear)["session_stopped"], false);

    // Codex P2: Explicit `--config /path/custom.json` propagates to wake runtime policy checks
    // (ignoring permissive default config.json when custom config omits the opt-in, and honoring
    // the custom config when it sets the opt-in).
    let custom_cfg = tmp.path().join("custom-profile.json");
    let custom_cfg_str = custom_cfg.to_str().unwrap();
    let att_cfg = parse_stdout_json(&run_cli(
        state,
        &[
            "--config",
            custom_cfg_str,
            "session",
            "attach",
            "--harness",
            "pi",
            "--host-profile",
            "default",
            "--session-id",
            "s-cfg-1",
            "--consumer",
            "pi:cfg",
            "--same-chat-wake",
            "--local-readiness",
            "ready",
            "--lease-ttl",
            "60",
            "--json",
        ],
        None,
    ));
    let att_cfg_id = att_cfg["attachment_id"].as_str().unwrap().to_string();
    assert!(
        run_cli(
            state,
            &[
                "events",
                "publish",
                "--consumer",
                "pi:cfg",
                "--idempotency-key",
                "cfg-prop-1",
                "--policy",
                "wake_if_open",
                "--kind",
                "ci.completed",
                "--occurred-at",
                "2026-12-16T12:00:00Z",
                "--subject-ref",
                "opaque:cfg",
                "--summary",
                "Config test",
                "--json",
            ],
            None,
        )
        .status
        .success()
    );
    // Even though default config.json enabled allow_wake_without_draft_guard above,
    // passing `--config custom-profile.json` (which has no policy) MUST defer!
    let def_custom = run_cli(
        state,
        &[
            "--config",
            custom_cfg_str,
            "wake",
            "claim",
            "--expected-incarnation",
            &inc,
            "--attachment-id",
            &att_cfg_id,
            "--binding-revision",
            "1",
            "--owner-epoch",
            "1",
            "--consumer",
            "pi:cfg",
            "--json",
        ],
        None,
    );
    assert!(def_custom.status.success());
    assert_eq!(
        parse_stdout_json(&def_custom)["defer_reason"],
        "draft_detection_unavailable"
    );
    // Setting the policy in custom-profile.json enables claim under `--config custom-profile.json`!
    assert!(
        run_cli(
            state,
            &[
                "--config",
                custom_cfg_str,
                "config",
                "set-wake-surface-policy",
                "--harness",
                "pi",
                "--host-profile",
                "default",
                "--surface-mode",
                "interactive_tui",
                "--allow-wake-without-draft-guard",
                "--json",
            ],
            None,
        )
        .status
        .success()
    );
    let cl_custom = run_cli(
        state,
        &[
            "--config",
            custom_cfg_str,
            "wake",
            "claim",
            "--expected-incarnation",
            &inc,
            "--attachment-id",
            &att_cfg_id,
            "--binding-revision",
            "1",
            "--owner-epoch",
            "1",
            "--consumer",
            "pi:cfg",
            "--json",
        ],
        None,
    );
    assert!(cl_custom.status.success());
    assert_eq!(parse_stdout_json(&cl_custom)["claimed"], true);
}

#[test]
fn cli_multiprocess_concurrent_claim_race_and_sigkill_crash_matrix() {
    let tmp = TempDir::new().unwrap();
    let state = tmp.path();

    let init = run_cli(state, &["init", "--json"], None);
    assert!(init.status.success());
    let inc = parse_stdout_json(&init)["store_incarnation_id"]
        .as_str()
        .unwrap()
        .to_string();

    // 1. Multi-process concurrent wake claim race:
    //    Two distinct sessions subscribed to a shared consumer race to claim one delivery.
    let att1 = parse_stdout_json(&run_cli(
        state,
        &[
            "session",
            "attach",
            "--harness",
            "demo",
            "--host-profile",
            "default",
            "--session-id",
            "race-1",
            "--consumer",
            "shared:race",
            "--same-chat-wake",
            "--draft-detection",
            "--local-readiness",
            "ready",
            "--lease-ttl",
            "60",
            "--json",
        ],
        None,
    ));
    let att2 = parse_stdout_json(&run_cli(
        state,
        &[
            "session",
            "attach",
            "--harness",
            "demo",
            "--host-profile",
            "default",
            "--session-id",
            "race-2",
            "--consumer",
            "shared:race",
            "--same-chat-wake",
            "--draft-detection",
            "--local-readiness",
            "ready",
            "--lease-ttl",
            "60",
            "--json",
        ],
        None,
    ));
    let a1_id = att1["attachment_id"].as_str().unwrap().to_string();
    let a2_id = att2["attachment_id"].as_str().unwrap().to_string();

    assert!(
        run_cli(
            state,
            &[
                "events",
                "publish",
                "--consumer",
                "shared:race",
                "--idempotency-key",
                "race-evt-1",
                "--policy",
                "wake_if_open",
                "--kind",
                "ci.completed",
                "--occurred-at",
                "2026-12-16T12:00:00Z",
                "--subject-ref",
                "opaque:race-1",
                "--summary",
                "Race event",
                "--json",
            ],
            None,
        )
        .status
        .success()
    );

    // Spawn two `agent-wake wake claim` child processes simultaneously against the same state dir.
    let spawn_claim = |att_id: &str| {
        Command::new(bin())
            .arg("--state-dir")
            .arg(state)
            .args([
                "wake",
                "claim",
                "--expected-incarnation",
                &inc,
                "--attachment-id",
                att_id,
                "--binding-revision",
                "1",
                "--owner-epoch",
                "1",
                "--consumer",
                "shared:race",
                "--json",
            ])
            .stdin(Stdio::null())
            .stdout(Stdio::piped())
            .stderr(Stdio::piped())
            .spawn()
            .expect("spawn concurrent claim")
    };
    let c1 = spawn_claim(&a1_id);
    let c2 = spawn_claim(&a2_id);
    let o1 = c1.wait_with_output().unwrap();
    let o2 = c2.wait_with_output().unwrap();
    assert!(
        o1.status.success(),
        "c1 failed: {}",
        String::from_utf8_lossy(&o1.stderr)
    );
    assert!(
        o2.status.success(),
        "c2 failed: {}",
        String::from_utf8_lossy(&o2.stderr)
    );
    let j1 = parse_stdout_json(&o1);
    let j2 = parse_stdout_json(&o2);
    let claimed_count = [j1["claimed"].as_bool(), j2["claimed"].as_bool()]
        .into_iter()
        .filter(|v| *v == Some(true))
        .count();
    assert_eq!(
        claimed_count, 1,
        "expected strictly one winner: j1={j1}, j2={j2}"
    );

    // 2. SIGKILL crash matrix (after mark_dispatching, and after report(admitted) before confirm):
    for (label, report_admitted) in [("after-mark-dispatching", false), ("after-admitted", true)] {
        let sess_id = format!("sigkill-{label}");
        let consumer = format!("demo:{sess_id}");
        let att = parse_stdout_json(&run_cli(
            state,
            &[
                "session",
                "attach",
                "--harness",
                "demo",
                "--host-profile",
                "default",
                "--session-id",
                &sess_id,
                "--consumer",
                &consumer,
                "--same-chat-wake",
                "--draft-detection",
                "--local-readiness",
                "ready",
                "--lease-ttl",
                "1",
                "--json",
            ],
            None,
        ));
        let att_id = att["attachment_id"].as_str().unwrap().to_string();
        assert!(
            run_cli(
                state,
                &[
                    "events",
                    "publish",
                    "--consumer",
                    &consumer,
                    "--idempotency-key",
                    &format!("k-{label}"),
                    "--policy",
                    "wake_if_open",
                    "--kind",
                    "ci.completed",
                    "--occurred-at",
                    "2026-12-16T12:00:00Z",
                    "--subject-ref",
                    "opaque:crash",
                    "--summary",
                    "Crash test",
                    "--json",
                ],
                None,
            )
            .status
            .success()
        );
        let cl = parse_stdout_json(&run_cli(
            state,
            &[
                "wake",
                "claim",
                "--expected-incarnation",
                &inc,
                "--attachment-id",
                &att_id,
                "--binding-revision",
                "1",
                "--owner-epoch",
                "1",
                "--consumer",
                &consumer,
                "--json",
            ],
            None,
        ));
        assert_eq!(cl["claimed"], true);
        let attempt_id = cl["attempt_id"].as_str().unwrap().to_string();

        // Run durable transition in a child process and SIGKILL it before confirmation.
        let ready_file = tmp.path().join(format!("ready-{label}"));
        let script = if report_admitted {
            format!(
                "\"{bin}\" --state-dir \"{state}\" wake mark-dispatching --expected-incarnation \"{inc}\" --attempt-id \"{attempt_id}\" --attachment-id \"{att_id}\" --binding-revision 1 --owner-epoch 1 --json >/dev/null && \
                 \"{bin}\" --state-dir \"{state}\" wake report --expected-incarnation \"{inc}\" --attempt-id \"{attempt_id}\" --attachment-id \"{att_id}\" --binding-revision 1 --owner-epoch 1 --outcome admitted --observed-evidence host_enqueue_accepted --json >/dev/null && \
                 touch \"{ready}\" && exec sleep 30",
                bin = bin(),
                state = state.display(),
                ready = ready_file.display(),
            )
        } else {
            format!(
                "\"{bin}\" --state-dir \"{state}\" wake mark-dispatching --expected-incarnation \"{inc}\" --attempt-id \"{attempt_id}\" --attachment-id \"{att_id}\" --binding-revision 1 --owner-epoch 1 --json >/dev/null && \
                 touch \"{ready}\" && exec sleep 30",
                bin = bin(),
                state = state.display(),
                ready = ready_file.display(),
            )
        };
        let mut child = Command::new("sh")
            .arg("-c")
            .arg(&script)
            .stdin(Stdio::null())
            .stdout(Stdio::null())
            .stderr(Stdio::null())
            .spawn()
            .expect("spawn crash child");
        for _ in 0..200 {
            if ready_file.exists() {
                break;
            }
            std::thread::sleep(std::time::Duration::from_millis(10));
        }
        assert!(
            ready_file.exists(),
            "child did not reach crash point for {label}"
        );
        // Hard SIGKILL via Child::kill() (sends SIGKILL on Unix).
        child.kill().expect("SIGKILL child");
        let _ = child.wait();

        // Wait for the 1s owner lease to expire so the crashed owner's attempt reconciles to interrupted.
        std::thread::sleep(std::time::Duration::from_millis(1200));

        // Fresh attachment fails closed with wake_interrupted_recovery_required (zero automatic retry).
        let att_new = parse_stdout_json(&run_cli(
            state,
            &[
                "session",
                "attach",
                "--harness",
                "demo",
                "--host-profile",
                "default",
                "--session-id",
                &sess_id,
                "--consumer",
                &consumer,
                "--same-chat-wake",
                "--draft-detection",
                "--local-readiness",
                "ready",
                "--lease-ttl",
                "60",
                "--json",
            ],
            None,
        ));
        let new_att_id = att_new["attachment_id"].as_str().unwrap().to_string();
        let new_epoch = att_new["owner_epoch"].as_u64().unwrap().to_string();
        let blocked = run_cli(
            state,
            &[
                "wake",
                "claim",
                "--expected-incarnation",
                &inc,
                "--attachment-id",
                &new_att_id,
                "--binding-revision",
                "1",
                "--owner-epoch",
                &new_epoch,
                "--consumer",
                &consumer,
                "--json",
            ],
            None,
        );
        assert_eq!(blocked.status.code(), Some(1));
        assert_eq!(
            parse_stdout_json(&blocked)["error"]["code"],
            "wake_interrupted_recovery_required"
        );

        // Explicit operator wake.recover(dismiss) clears the interrupted state without ACKing.
        let rec = run_cli(
            state,
            &[
                "wake",
                "recover",
                "--expected-incarnation",
                &inc,
                "--consumer",
                &consumer,
                "--attempt-id",
                &attempt_id,
                "--disposition",
                "dismiss",
                "--json",
            ],
            None,
        );
        assert!(rec.status.success());
        assert_eq!(parse_stdout_json(&rec)["state"], "recovered_dismissed");
    }
}
