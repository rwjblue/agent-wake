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
