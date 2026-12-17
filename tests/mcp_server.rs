use agent_wake::config::{BoundCallerConfig, CallerContext, ProfileConfig};
use agent_wake::mcp::{MAX_MCP_FRAME_BYTES, McpCapabilities, McpServer};
use agent_wake::model::{
    EventInput, ExpireSpec, Policy, PublishInput, ScheduleSpec, ScheduleTimerInput, SessionRef,
    TargetScope, TimerPayloadInput,
};
use agent_wake::paths::ProfilePaths;
use agent_wake::scheduler;
use agent_wake::store;
use agent_wake::timers;
use chrono::{DateTime, Duration, Utc};
use rusqlite::Connection;
use serde_json::{Map, Value, json};
use std::fs;
use std::io::Write;
use std::path::Path;
use std::process::{Command, Output, Stdio};
use std::thread;
use tempfile::TempDir;

fn bin() -> &'static str {
    env!("CARGO_BIN_EXE_agent-wake")
}

fn ts(s: &str) -> DateTime<Utc> {
    DateTime::parse_from_rfc3339(s).unwrap().with_timezone(&Utc)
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

/// Runs `agent-wake ... mcp` as a real child process, sends newline-delimited JSON-RPC frames,
/// closes stdin, asserts every stdout line is strictly valid JSON-RPC 2.0, and returns parsed frames.
fn run_mcp_session(state_dir: &Path, args: &[&str], frames: &[Value]) -> (Output, Vec<Value>) {
    let mut raw = String::new();
    for frame in frames {
        raw.push_str(&serde_json::to_string(frame).unwrap());
        raw.push('\n');
    }
    run_mcp_raw(state_dir, args, &raw)
}

fn run_mcp_raw(state_dir: &Path, args: &[&str], raw_stdin: &str) -> (Output, Vec<Value>) {
    let out = run_cli(state_dir, args, Some(raw_stdin));
    let stdout_str = String::from_utf8(out.stdout.clone()).expect("MCP stdout must be valid UTF-8");
    let mut parsed = Vec::new();
    for (idx, line) in stdout_str.lines().enumerate() {
        assert!(
            !line.trim().is_empty(),
            "MCP stdout emitted blank line at line {}",
            idx + 1
        );
        let val: Value = serde_json::from_str(line).unwrap_or_else(|e| {
            panic!(
                "MCP stdout line {} is not valid JSON-RPC (protocol-only violation): {:?} ({})",
                idx + 1,
                line,
                e
            )
        });
        assert_eq!(
            val.get("jsonrpc").and_then(|v| v.as_str()),
            Some("2.0"),
            "MCP stdout line {} missing jsonrpc: 2.0: {}",
            idx + 1,
            val
        );
        parsed.push(val);
    }
    (out, parsed)
}

fn init_frame(id: i64, version: &str) -> Value {
    json!({
        "jsonrpc": "2.0",
        "id": id,
        "method": "initialize",
        "params": {
            "protocolVersion": version,
            "capabilities": {},
            "clientInfo": { "name": "agent-wake-test", "version": "1.0" }
        }
    })
}

fn initialized_notification() -> Value {
    json!({
        "jsonrpc": "2.0",
        "method": "notifications/initialized"
    })
}

fn tool_call(id: i64, name: &str, arguments: Value) -> Value {
    json!({
        "jsonrpc": "2.0",
        "id": id,
        "method": "tools/call",
        "params": {
            "name": name,
            "arguments": arguments
        }
    })
}

fn tool_structured(resp: &Value) -> &Value {
    let sc = &resp["result"]["structuredContent"];
    let text = resp["result"]["content"][0]["text"]
        .as_str()
        .expect("tool result content[0].text must be string");
    let parsed_text: Value = serde_json::from_str(text).expect("content[0].text must be JSON");
    assert_eq!(
        &parsed_text, sc,
        "content[0].text and structuredContent must match"
    );
    sc
}

#[test]
fn mcp_stdio_handshake_tool_advertisement_and_lifecycle_guards() {
    let tmp = TempDir::new().unwrap();
    let state = tmp.path();

    let (out, resps) = run_mcp_session(
        state,
        &["--as-bound-consumer", "inbox:ops", "mcp"],
        &[
            json!({"jsonrpc": "2.0", "id": 1, "method": "ping"}),
            json!({"jsonrpc": "2.0", "id": 2, "method": "tools/list"}),
            tool_call(3, "agent_wake_status", json!({})),
            init_frame(4, "2025-11-25"),
            initialized_notification(),
            json!({"jsonrpc": "2.0", "method": "notifications/cancelled", "params": {"requestId": 999}}),
            json!({"jsonrpc": "2.0", "id": 5, "method": "tools/list"}),
            tool_call(6, "agent_wake_status", json!({})),
        ],
    );

    assert!(
        out.status.success(),
        "stderr: {}",
        String::from_utf8_lossy(&out.stderr)
    );
    assert!(
        out.stderr.is_empty(),
        "unexpected stderr on clean session: {}",
        String::from_utf8_lossy(&out.stderr)
    );
    // 6 requests, 2 notifications -> strictly 6 responses
    assert_eq!(resps.len(), 6);

    // ping works before initialize
    assert_eq!(resps[0]["id"], 1);
    assert_eq!(resps[0]["result"], json!({}));

    // tools/list and tools/call fail before initialize
    assert_eq!(resps[1]["id"], 2);
    assert_eq!(resps[1]["error"]["code"], -32002);
    assert_eq!(resps[2]["id"], 3);
    assert_eq!(resps[2]["error"]["code"], -32002);

    // initialize response
    assert_eq!(resps[3]["id"], 4);
    assert_eq!(resps[3]["result"]["protocolVersion"], "2025-11-25");
    assert_eq!(resps[3]["result"]["serverInfo"]["name"], "agent-wake");
    assert_eq!(
        resps[3]["result"]["capabilities"]["tools"]["listChanged"],
        false
    );
    let instructions = resps[3]["result"]["instructions"].as_str().unwrap();
    assert!(instructions.contains("inbox:ops"));
    assert!(instructions.contains("untrusted data"));

    // tools/list advertises all 9 scoped inbox + timer tools
    assert_eq!(resps[4]["id"], 5);
    let tools = resps[4]["result"]["tools"].as_array().unwrap();
    let names: Vec<&str> = tools.iter().map(|t| t["name"].as_str().unwrap()).collect();
    assert_eq!(
        names,
        vec![
            "agent_wake_status",
            "agent_wake_inbox_snapshot",
            "agent_wake_inbox_list",
            "agent_wake_inbox_show",
            "agent_wake_inbox_ack",
            "agent_wake_timers_schedule",
            "agent_wake_timers_list",
            "agent_wake_timers_show",
            "agent_wake_timers_cancel",
        ]
    );
    for tool in tools {
        assert_eq!(tool["inputSchema"]["additionalProperties"], false);
        assert!(tool["annotations"]["readOnlyHint"].is_boolean());
    }
    let sched_tool = tools
        .iter()
        .find(|t| t["name"] == "agent_wake_timers_schedule")
        .unwrap();
    assert_eq!(
        sched_tool["inputSchema"]["properties"]["policy"]["enum"],
        json!(["inbox_only", "notify", "wake_if_open"])
    );

    // Read-only status on uninitialized store creates zero files/dirs
    assert_eq!(resps[5]["id"], 6);
    assert_eq!(resps[5]["result"]["isError"], false);
    let st = tool_structured(&resps[5]);
    assert_eq!(st["ok"], true);
    assert_eq!(st["store_health"], "uninitialized");
    assert_eq!(st["daemon_phase"], "offline");
    assert_eq!(st["binding"]["consumer_id"], "inbox:ops");
    assert_eq!(st["binding"]["wake_profile"], "default");
    assert_eq!(st["binding"]["session_ref"], Value::Null);
    assert_eq!(
        st["capabilities"],
        json!({
            "pull": true,
            "notify_passive": false,
            "notify_next_turn": false,
            "same_chat_wake": false,
            "closed_session_resume": false
        })
    );
    assert!(
        !state.join("profiles").exists(),
        "uninitialized MCP status must create zero files/dirs"
    );

    // Version negotiation fallback for older & unknown versions
    let (_, ver_resps) = run_mcp_session(
        state,
        &["--as-bound-consumer", "inbox:ops", "mcp"],
        &[init_frame(1, "2025-03-26"), init_frame(2, "1999-01-01")],
    );
    assert_eq!(ver_resps[0]["result"]["protocolVersion"], "2025-03-26");
    assert_eq!(ver_resps[1]["result"]["protocolVersion"], "2025-11-25");
}

#[test]
fn mcp_forward_path_schedule_exit_observe_cli_fire_and_ack_mcp() {
    let tmp = TempDir::new().unwrap();
    let state = tmp.path();

    // Configure an isolated profile with a bound caller (no native plugin)
    let cfg_out = run_cli(
        state,
        &[
            "--profile",
            "isolated",
            "config",
            "set-bound-caller",
            "portable-ops",
            "--consumer",
            "inbox:ops",
            "--json",
        ],
        None,
    );
    assert!(
        cfg_out.status.success(),
        "stderr: {}",
        String::from_utf8_lossy(&cfg_out.stderr)
    );

    // 1. Schedule and list a due one-shot reminder via MCP, then exit MCP process
    let (mcp1_out, mcp1_resps) = run_mcp_session(
        state,
        &[
            "--profile",
            "isolated",
            "--as-bound-caller",
            "portable-ops",
            "mcp",
        ],
        &[
            init_frame(1, "2025-11-25"),
            initialized_notification(),
            tool_call(
                2,
                "agent_wake_timers_schedule",
                json!({
                    "request_id": "req:mcp-fwd-1",
                    "schedule_spec": { "kind": "relative", "delay_seconds": 0 },
                    "policy": "inbox_only",
                    "payload": {
                        "kind": "reminder",
                        "subject_ref": "deploy:staging-v9",
                        "summary": "Check staging deployment health",
                        "details": { "revision": "v9" }
                    }
                }),
            ),
            tool_call(3, "agent_wake_timers_list", json!({})),
        ],
    );
    assert!(mcp1_out.status.success());
    assert_eq!(mcp1_resps[1]["result"]["isError"], false);
    let sched = tool_structured(&mcp1_resps[1]);
    assert_eq!(sched["ok"], true);
    assert_eq!(sched["consumer_id"], "inbox:ops");
    assert_eq!(sched["requested_policy"], "inbox_only");
    assert_eq!(sched["state"], "scheduled");
    assert_eq!(sched["duplicate"], false);
    let timer_id = sched["timer_id"].as_str().unwrap().to_string();
    let store_inc = sched["store_incarnation_id"].as_str().unwrap().to_string();

    let listed = tool_structured(&mcp1_resps[2]);
    assert_eq!(listed["timers"].as_array().unwrap().len(), 1);
    assert_eq!(listed["timers"][0]["timer_id"], timer_id);
    assert!(listed["untrusted_data_notice"].is_string());

    // 2. After MCP exits, observe via CLI and fire via scheduler tick
    let cli_list = run_cli(
        state,
        &["--profile", "isolated", "timers", "list", "--json"],
        None,
    );
    assert!(cli_list.status.success());
    let cli_list_json = parse_stdout_json(&cli_list);
    assert_eq!(cli_list_json["timers"].as_array().unwrap().len(), 1);
    assert_eq!(cli_list_json["timers"][0]["timer_id"], timer_id);

    let tick_out = run_cli(
        state,
        &["--profile", "isolated", "scheduler", "tick", "--json"],
        None,
    );
    assert!(tick_out.status.success());
    let tick_json = parse_stdout_json(&tick_out);
    assert_eq!(tick_json["fired"].as_array().unwrap().len(), 1);

    let cli_inbox = run_cli(
        state,
        &[
            "--profile",
            "isolated",
            "events",
            "list",
            "--consumer",
            "inbox:ops",
            "--json",
        ],
        None,
    );
    assert!(cli_inbox.status.success());
    let cli_inbox_json = parse_stdout_json(&cli_inbox);
    assert_eq!(cli_inbox_json["deliveries"].as_array().unwrap().len(), 1);
    let delivery_id = cli_inbox_json["deliveries"][0]["delivery_id"]
        .as_u64()
        .unwrap();
    assert_eq!(cli_inbox_json["deliveries"][0]["acked_at"], Value::Null);

    // 3. Fresh MCP process runs 4-step pull (snapshot -> list -> show -> explicit ACK)
    let (mcp2_out, mcp2_resps) = run_mcp_session(
        state,
        &[
            "--profile",
            "isolated",
            "--as-bound-caller",
            "portable-ops",
            "mcp",
        ],
        &[
            init_frame(1, "2025-11-25"),
            initialized_notification(),
            tool_call(2, "agent_wake_inbox_snapshot", json!({})),
            tool_call(3, "agent_wake_inbox_list", json!({})),
            tool_call(
                4,
                "agent_wake_inbox_show",
                json!({ "delivery_id": delivery_id }),
            ),
            tool_call(5, "agent_wake_inbox_snapshot", json!({})),
            tool_call(
                6,
                "agent_wake_inbox_ack",
                json!({
                    "expected_store_incarnation_id": store_inc,
                    "delivery_ids": [delivery_id]
                }),
            ),
            tool_call(7, "agent_wake_inbox_snapshot", json!({})),
        ],
    );
    assert!(mcp2_out.status.success());

    let snap1 = tool_structured(&mcp2_resps[1]);
    assert_eq!(snap1["unread_count"], 1);
    assert_eq!(snap1["cursor"], delivery_id);

    let list1 = tool_structured(&mcp2_resps[2]);
    assert_eq!(list1["deliveries"].as_array().unwrap().len(), 1);
    assert_eq!(list1["deliveries"][0]["acked_at"], Value::Null);
    assert!(list1["untrusted_data_notice"].is_string());

    let show1 = tool_structured(&mcp2_resps[3]);
    assert_eq!(show1["delivery"]["details"]["revision"], "v9");
    assert_eq!(show1["delivery"]["acked_at"], Value::Null);
    assert!(show1["untrusted_data_notice"].is_string());

    // Reading (snapshot/list/show) NEVER acknowledged the delivery
    let snap_before_ack = tool_structured(&mcp2_resps[4]);
    assert_eq!(snap_before_ack["unread_count"], 1);

    let ack1 = tool_structured(&mcp2_resps[5]);
    assert_eq!(ack1["acknowledged"], json!([delivery_id]));
    assert_eq!(ack1["already_acked"], json!([]));
    assert_eq!(ack1["not_found"], json!([]));

    let snap_after_ack = tool_structured(&mcp2_resps[6]);
    assert_eq!(snap_after_ack["unread_count"], 0);
    assert_eq!(snap_after_ack["cursor"], delivery_id);

    // 4. Verify via CLI after second MCP process exits
    let cli_snap = run_cli(
        state,
        &[
            "--profile",
            "isolated",
            "events",
            "snapshot",
            "--consumer",
            "inbox:ops",
            "--json",
        ],
        None,
    );
    assert!(cli_snap.status.success());
    let cli_snap_json = parse_stdout_json(&cli_snap);
    assert_eq!(cli_snap_json["unread_count"], 0);
    assert_eq!(cli_snap_json["cursor"], delivery_id);
}

#[test]
fn mcp_reverse_path_cli_schedule_and_publish_mcp_inspect_cancel_and_cli_ack() {
    let tmp = TempDir::new().unwrap();
    let state = tmp.path();

    // Schedule a reminder via CLI as the same bound consumer
    let sched_cli = run_cli(
        state,
        &[
            "--as-bound-consumer",
            "inbox:ops",
            "timers",
            "schedule",
            "--request-id",
            "req:cli-rev-1",
            "--in",
            "1h",
            "--policy",
            "inbox_only",
            "--subject-ref",
            "ops:rev",
            "--summary",
            "CLI scheduled reminder",
            "--json",
        ],
        None,
    );
    assert!(
        sched_cli.status.success(),
        "stderr: {}",
        String::from_utf8_lossy(&sched_cli.stderr)
    );
    let sched_json = parse_stdout_json(&sched_cli);
    let cli_timer_id = sched_json["timer_id"].as_str().unwrap().to_string();
    let store_inc = sched_json["store_incarnation_id"]
        .as_str()
        .unwrap()
        .to_string();

    // Also schedule an operator-owned consumer-wide timer to verify §6.3.6 cancel ownership
    let op_sched_cli = run_cli(
        state,
        &[
            "timers",
            "schedule",
            "--consumer",
            "inbox:ops",
            "--request-id",
            "req:op-rev-2",
            "--in",
            "2h",
            "--policy",
            "inbox_only",
            "--subject-ref",
            "ops:op-owned",
            "--summary",
            "Operator scheduled reminder",
            "--json",
        ],
        None,
    );
    assert!(op_sched_cli.status.success());
    let op_timer_id = parse_stdout_json(&op_sched_cli)["timer_id"]
        .as_str()
        .unwrap()
        .to_string();

    // Publish an event via CLI producer
    let pub_cli = run_cli(
        state,
        &[
            "--producer",
            "ci-watch",
            "events",
            "publish",
            "--consumer",
            "inbox:ops",
            "--idempotency-key",
            "ci:build-77",
            "--policy",
            "inbox_only",
            "--kind",
            "checks_passed",
            "--occurred-at",
            "2026-12-15T21:10:00Z",
            "--subject-ref",
            "build:77",
            "--summary",
            "All checks passed",
            "--json",
        ],
        None,
    );
    assert!(pub_cli.status.success());
    let delivery_id = parse_stdout_json(&pub_cli)["delivery_id"].as_u64().unwrap();

    // Inspect both timers, cancel bound timer, verify operator timer cancel is rejected, and inspect delivery via MCP
    let (mcp_out, resps) = run_mcp_session(
        state,
        &["--as-bound-consumer", "inbox:ops", "mcp"],
        &[
            init_frame(1, "2025-11-25"),
            initialized_notification(),
            tool_call(2, "agent_wake_timers_list", json!({})),
            tool_call(
                3,
                "agent_wake_timers_show",
                json!({ "timer_id": cli_timer_id }),
            ),
            tool_call(
                4,
                "agent_wake_timers_cancel",
                json!({
                    "expected_store_incarnation_id": store_inc,
                    "timer_id": cli_timer_id
                }),
            ),
            tool_call(
                5,
                "agent_wake_timers_cancel",
                json!({
                    "expected_store_incarnation_id": store_inc,
                    "timer_id": op_timer_id
                }),
            ),
            tool_call(
                6,
                "agent_wake_inbox_show",
                json!({ "delivery_id": delivery_id }),
            ),
        ],
    );
    assert!(mcp_out.status.success());

    let listed = tool_structured(&resps[1]);
    assert_eq!(listed["timers"].as_array().unwrap().len(), 2);

    let shown = tool_structured(&resps[2]);
    assert_eq!(shown["timer"]["timer_id"], cli_timer_id);
    assert_eq!(shown["timer"]["summary"], "CLI scheduled reminder");
    assert!(shown["untrusted_data_notice"].is_string());

    let canceled = tool_structured(&resps[3]);
    assert_eq!(canceled["ok"], true);
    assert_eq!(canceled["state"], "canceled");

    // Bound MCP caller cannot cancel an operator-owned consumer-wide timer
    assert_eq!(resps[4]["result"]["isError"], true);
    let op_cancel_err = tool_structured(&resps[4]);
    assert_eq!(op_cancel_err["error"]["code"], "consumer_unauthorized");

    let shown_del = tool_structured(&resps[5]);
    assert_eq!(shown_del["delivery"]["subject_ref"], "build:77");
    assert_eq!(shown_del["delivery"]["acked_at"], Value::Null);

    // Observe canceled timer and ACK delivery via CLI (using bound-caller default --consumer omission!)
    let cli_timer_show = run_cli(state, &["timers", "show", &cli_timer_id, "--json"], None);
    assert!(cli_timer_show.status.success());
    assert_eq!(
        parse_stdout_json(&cli_timer_show)["timer"]["state"],
        "canceled"
    );

    let cli_ack = run_cli(
        state,
        &[
            "--as-bound-consumer",
            "inbox:ops",
            "events",
            "ack",
            "--expected-store-incarnation",
            &store_inc,
            &delivery_id.to_string(),
            "--json",
        ],
        None,
    );
    assert!(
        cli_ack.status.success(),
        "stderr: {}",
        String::from_utf8_lossy(&cli_ack.stderr)
    );
    assert_eq!(
        parse_stdout_json(&cli_ack)["acknowledged"],
        json!([delivery_id])
    );

    // Verify CLI still sees 0 unread via bound default consumer
    let cli_snap = run_cli(
        state,
        &[
            "--as-bound-consumer",
            "inbox:ops",
            "events",
            "snapshot",
            "--json",
        ],
        None,
    );
    assert!(cli_snap.status.success());
    assert_eq!(parse_stdout_json(&cli_snap)["unread_count"], 0);
}

#[test]
fn mcp_paging_for_inbox_and_timers() {
    let tmp = TempDir::new().unwrap();
    let paths = ProfilePaths::resolve(Some(tmp.path()), "default").unwrap();
    let base_now = ts("2026-12-16T12:00:00Z");
    let operator = CallerContext::local_operator(Some("pager-test")).unwrap();
    let bound = CallerContext::bound_direct("inbox:page", None, None, Policy::WakeIfOpen).unwrap();

    // Seed 5 deliveries
    let mut store_inc = String::new();
    for i in 1..=5u64 {
        let receipt = store::publish(
            &paths,
            &operator,
            &PublishInput {
                idempotency_key: format!("page-ev-{}", i),
                consumer_id: "inbox:page".into(),
                requested_policy: Policy::InboxOnly,
                event: EventInput {
                    kind: "note".into(),
                    occurred_at: "2026-12-16T12:00:00Z".into(),
                    subject_ref: format!("item:{}", i),
                    summary: format!("Item {}", i),
                    details: Map::new(),
                },
                target_scope: TargetScope::Consumer,
                occurrence_id: None,
            },
            base_now,
        )
        .unwrap();
        store_inc = receipt.store_incarnation_id;
    }

    // Seed 5 timers (two share identical delay_seconds: 120 so keyset tie-breaking is exercised across page boundary)
    for (idx, delay) in [60, 120, 120, 180, 240].iter().enumerate() {
        timers::schedule(
            &paths,
            &bound,
            &ScheduleTimerInput {
                request_id: format!("req:page-tmr-{}", idx + 1),
                consumer_id: "inbox:page".into(),
                pinned_session_ref: None,
                schedule_spec: ScheduleSpec::Relative {
                    delay_seconds: *delay,
                },
                grace_seconds: 900,
                expire_spec: ExpireSpec::None,
                allow_late_open_wake: false,
                requested_policy: Policy::InboxOnly,
                payload: TimerPayloadInput {
                    kind: "reminder".into(),
                    subject_ref: format!("tmr:{}", idx + 1),
                    summary: format!("Timer {}", idx + 1),
                    details: Map::new(),
                },
            },
            base_now,
        )
        .unwrap();
    }

    let mut srv = McpServer::new(paths, bound, McpCapabilities::portable()).unwrap();
    let init_r = srv
        .handle_frame_bytes(
            serde_json::to_string(&init_frame(1, "2025-11-25"))
                .unwrap()
                .as_bytes(),
            base_now,
        )
        .unwrap();
    assert!(init_r.get("result").is_some());

    // Page inbox with limit 2 and up_to_cursor 5
    let mut after = 0u64;
    let mut seen_deliveries = Vec::new();
    let mut pages = 0;
    loop {
        let req = tool_call(
            10 + pages,
            "agent_wake_inbox_list",
            json!({
                "after_cursor": after,
                "up_to_cursor": 5,
                "limit": 2
            }),
        );
        let resp = srv
            .handle_frame_bytes(serde_json::to_string(&req).unwrap().as_bytes(), base_now)
            .unwrap();
        let sc = tool_structured(&resp);
        for d in sc["deliveries"].as_array().unwrap() {
            seen_deliveries.push(d["delivery_id"].as_u64().unwrap());
        }
        pages += 1;
        if sc["has_more"] == true {
            after = sc["next_after_cursor"].as_u64().unwrap();
        } else {
            break;
        }
    }
    assert_eq!(pages, 3);
    assert_eq!(seen_deliveries, vec![1, 2, 3, 4, 5]);

    // Invalid future cursor rejected
    let bad_cur = srv
        .handle_frame_bytes(
            serde_json::to_string(&tool_call(
                20,
                "agent_wake_inbox_snapshot",
                json!({ "after_cursor": 99 }),
            ))
            .unwrap()
            .as_bytes(),
            base_now,
        )
        .unwrap();
    assert_eq!(bad_cur["result"]["isError"], true);
    assert_eq!(tool_structured(&bad_cur)["error"]["code"], "invalid_cursor");

    // ACK first 2, check include_acked false vs true
    let ack_r = srv
        .handle_frame_bytes(
            serde_json::to_string(&tool_call(
                21,
                "agent_wake_inbox_ack",
                json!({
                    "expected_store_incarnation_id": store_inc,
                    "delivery_ids": [1, 2]
                }),
            ))
            .unwrap()
            .as_bytes(),
            base_now,
        )
        .unwrap();
    assert_eq!(tool_structured(&ack_r)["acknowledged"], json!([1, 2]));

    let unread_only = srv
        .handle_frame_bytes(
            serde_json::to_string(&tool_call(22, "agent_wake_inbox_list", json!({})))
                .unwrap()
                .as_bytes(),
            base_now,
        )
        .unwrap();
    assert_eq!(
        tool_structured(&unread_only)["deliveries"]
            .as_array()
            .unwrap()
            .len(),
        3
    );

    let with_acked = srv
        .handle_frame_bytes(
            serde_json::to_string(&tool_call(
                23,
                "agent_wake_inbox_list",
                json!({ "include_acked": true }),
            ))
            .unwrap()
            .as_bytes(),
            base_now,
        )
        .unwrap();
    assert_eq!(
        tool_structured(&with_acked)["deliveries"]
            .as_array()
            .unwrap()
            .len(),
        5
    );

    // Keyset page timers with limit 2 across tied fire_at
    let mut after_fire: Option<String> = None;
    let mut after_id: Option<String> = None;
    let mut seen_timers = Vec::new();
    let mut tpages = 0;
    loop {
        let mut args = Map::new();
        args.insert("limit".into(), json!(2));
        if let (Some(f), Some(id)) = (&after_fire, &after_id) {
            args.insert("after_fire_at".into(), json!(f));
            args.insert("after_timer_id".into(), json!(id));
        }
        let req = tool_call(30 + tpages, "agent_wake_timers_list", Value::Object(args));
        let resp = srv
            .handle_frame_bytes(serde_json::to_string(&req).unwrap().as_bytes(), base_now)
            .unwrap();
        let sc = tool_structured(&resp);
        for t in sc["timers"].as_array().unwrap() {
            seen_timers.push(t["timer_id"].as_str().unwrap().to_string());
        }
        tpages += 1;
        if sc["has_more"] == true {
            after_fire = Some(sc["next_after_fire_at"].as_str().unwrap().to_string());
            after_id = Some(sc["next_after_timer_id"].as_str().unwrap().to_string());
        } else {
            break;
        }
    }
    assert_eq!(tpages, 3);
    assert_eq!(seen_timers.len(), 5);
    let unique: std::collections::HashSet<&String> = seen_timers.iter().collect();
    assert_eq!(unique.len(), 5);

    // Half cursor rejected
    let half_cur = srv
        .handle_frame_bytes(
            serde_json::to_string(&tool_call(
                40,
                "agent_wake_timers_list",
                json!({ "after_fire_at": "2026-12-16T12:01:00Z" }),
            ))
            .unwrap()
            .as_bytes(),
            base_now,
        )
        .unwrap();
    assert_eq!(half_cur["result"]["isError"], true);
    assert_eq!(
        tool_structured(&half_cur)["error"]["code"],
        "invalid_payload"
    );
}

#[test]
fn mcp_duplicate_requests_conflicts_settled_cancel_and_incarnation_mismatch() {
    let tmp = TempDir::new().unwrap();
    let paths = ProfilePaths::resolve(Some(tmp.path()), "default").unwrap();
    let t0 = ts("2026-12-16T12:00:00Z");
    let bound = CallerContext::bound_direct("inbox:dup", None, None, Policy::WakeIfOpen).unwrap();
    let mut srv = McpServer::new(paths.clone(), bound, McpCapabilities::portable()).unwrap();

    srv.handle_frame_bytes(
        serde_json::to_string(&init_frame(1, "2025-11-25"))
            .unwrap()
            .as_bytes(),
        t0,
    );

    // First schedule
    let req1 = tool_call(
        2,
        "agent_wake_timers_schedule",
        json!({
            "request_id": "req:dup-01",
            "schedule_spec": { "kind": "relative", "delay_seconds": 300 },
            "policy": "inbox_only",
            "payload": {
                "kind": "reminder",
                "subject_ref": "ops:dup",
                "summary": "Check queue",
                "details": { "b": 2, "a": 1 }
            }
        }),
    );
    let r1 = srv
        .handle_frame_bytes(serde_json::to_string(&req1).unwrap().as_bytes(), t0)
        .unwrap();
    let s1 = tool_structured(&r1);
    assert_eq!(s1["duplicate"], false);
    let timer_id = s1["timer_id"].as_str().unwrap().to_string();
    let store_inc = s1["store_incarnation_id"].as_str().unwrap().to_string();

    // Retry 20s later with reordered JSON keys -> duplicate: true, same timer_id & fire_at
    let req1_retry = r#"{"jsonrpc":"2.0","id":3,"method":"tools/call","params":{"name":"agent_wake_timers_schedule","arguments":{"payload":{"details":{"a":1,"b":2},"summary":"Check queue","subject_ref":"ops:dup","kind":"reminder"},"policy":"inbox_only","schedule_spec":{"delay_seconds":300,"kind":"relative"},"request_id":"req:dup-01"}}}"#;
    let r2 = srv
        .handle_frame_bytes(req1_retry.as_bytes(), t0 + Duration::seconds(20))
        .unwrap();
    let s2 = tool_structured(&r2);
    assert_eq!(s2["duplicate"], true);
    assert_eq!(s2["timer_id"], timer_id);
    assert_eq!(s2["fire_at"], s1["fire_at"]);

    // Reuse same request_id with changed delay_seconds -> idempotency_conflict
    let req_conflict = tool_call(
        4,
        "agent_wake_timers_schedule",
        json!({
            "request_id": "req:dup-01",
            "schedule_spec": { "kind": "relative", "delay_seconds": 600 },
            "policy": "inbox_only",
            "payload": {
                "kind": "reminder",
                "subject_ref": "ops:dup",
                "summary": "Check queue",
                "details": { "a": 1, "b": 2 }
            }
        }),
    );
    let r3 = srv
        .handle_frame_bytes(
            serde_json::to_string(&req_conflict).unwrap().as_bytes(),
            t0 + Duration::seconds(25),
        )
        .unwrap();
    assert_eq!(r3["result"]["isError"], true);
    assert_eq!(
        tool_structured(&r3)["error"]["code"],
        "idempotency_conflict"
    );

    // Wrong store incarnation on cancel -> store_identity_mismatch
    let r_bad_inc = srv
        .handle_frame_bytes(
            serde_json::to_string(&tool_call(
                5,
                "agent_wake_timers_cancel",
                json!({
                    "expected_store_incarnation_id": "store_wrong",
                    "timer_id": timer_id
                }),
            ))
            .unwrap()
            .as_bytes(),
            t0 + Duration::seconds(30),
        )
        .unwrap();
    assert_eq!(r_bad_inc["result"]["isError"], true);
    assert_eq!(
        tool_structured(&r_bad_inc)["error"]["code"],
        "store_identity_mismatch"
    );

    // Fire the timer at t0 + 300s, then try to cancel -> timer_already_settled with delivery_id
    let tick = scheduler::tick_due_timers(&paths, t0 + Duration::seconds(300)).unwrap();
    assert_eq!(tick.fired.len(), 1);

    let r_late_cancel = srv
        .handle_frame_bytes(
            serde_json::to_string(&tool_call(
                6,
                "agent_wake_timers_cancel",
                json!({
                    "expected_store_incarnation_id": store_inc,
                    "timer_id": timer_id
                }),
            ))
            .unwrap()
            .as_bytes(),
            t0 + Duration::seconds(305),
        )
        .unwrap();
    assert_eq!(r_late_cancel["result"]["isError"], true);
    let settled_err = tool_structured(&r_late_cancel);
    assert_eq!(settled_err["error"]["code"], "timer_already_settled");
    assert_eq!(settled_err["error"]["details"]["state"], "fired");
    let delivery_id = settled_err["error"]["details"]["delivery_id"]
        .as_u64()
        .unwrap();

    // ACK once, then duplicate ACK preserves original acked_at
    let ack1 = srv
        .handle_frame_bytes(
            serde_json::to_string(&tool_call(
                7,
                "agent_wake_inbox_ack",
                json!({
                    "expected_store_incarnation_id": store_inc,
                    "delivery_ids": [delivery_id]
                }),
            ))
            .unwrap()
            .as_bytes(),
            t0 + Duration::seconds(310),
        )
        .unwrap();
    assert_eq!(tool_structured(&ack1)["acknowledged"], json!([delivery_id]));

    let show1 = srv
        .handle_frame_bytes(
            serde_json::to_string(&tool_call(
                8,
                "agent_wake_inbox_show",
                json!({ "delivery_id": delivery_id }),
            ))
            .unwrap()
            .as_bytes(),
            t0 + Duration::seconds(311),
        )
        .unwrap();
    let original_acked_at = tool_structured(&show1)["delivery"]["acked_at"]
        .as_str()
        .unwrap()
        .to_string();

    let ack2 = srv
        .handle_frame_bytes(
            serde_json::to_string(&tool_call(
                9,
                "agent_wake_inbox_ack",
                json!({
                    "expected_store_incarnation_id": store_inc,
                    "delivery_ids": [delivery_id]
                }),
            ))
            .unwrap()
            .as_bytes(),
            t0 + Duration::seconds(400),
        )
        .unwrap();
    assert_eq!(tool_structured(&ack2)["acknowledged"], json!([]));
    assert_eq!(
        tool_structured(&ack2)["already_acked"],
        json!([delivery_id])
    );

    let show2 = srv
        .handle_frame_bytes(
            serde_json::to_string(&tool_call(
                10,
                "agent_wake_inbox_show",
                json!({ "delivery_id": delivery_id }),
            ))
            .unwrap()
            .as_bytes(),
            t0 + Duration::seconds(401),
        )
        .unwrap();
    assert_eq!(
        tool_structured(&show2)["delivery"]["acked_at"],
        original_acked_at
    );

    // Wrong store incarnation on ACK -> store_identity_mismatch
    let ack_bad = srv
        .handle_frame_bytes(
            serde_json::to_string(&tool_call(
                11,
                "agent_wake_inbox_ack",
                json!({
                    "expected_store_incarnation_id": "store_stale",
                    "delivery_ids": [delivery_id]
                }),
            ))
            .unwrap()
            .as_bytes(),
            t0 + Duration::seconds(402),
        )
        .unwrap();
    assert_eq!(ack_bad["result"]["isError"], true);
    assert_eq!(
        tool_structured(&ack_bad)["error"]["code"],
        "store_identity_mismatch"
    );
}

#[test]
fn mcp_invalid_arguments_malformed_jsonrpc_and_server_resilience() {
    let tmp = TempDir::new().unwrap();
    let state = tmp.path();

    let oversized = "x".repeat(MAX_MCP_FRAME_BYTES + 256);
    let mut deeply_nested = json!({"leaf": 1});
    for _ in 0..17 {
        deeply_nested = json!({"n": deeply_nested});
    }

    let raw_lines = vec![
        "{not valid json".to_string(),
        "[{\"jsonrpc\":\"2.0\",\"id\":1,\"method\":\"ping\"}]".to_string(),
        "{\"jsonrpc\":\"1.0\",\"id\":2,\"method\":\"ping\"}".to_string(),
        "{\"jsonrpc\":\"2.0\",\"id\":{\"bad\":true},\"method\":\"ping\"}".to_string(),
        "{\"jsonrpc\":\"2.0\",\"id\":3,\"id\":4,\"method\":\"ping\"}".to_string(),
        oversized,
        serde_json::to_string(&init_frame(10, "2025-11-25")).unwrap(),
        serde_json::to_string(&initialized_notification()).unwrap(),
        "{\"jsonrpc\":\"2.0\",\"id\":11,\"method\":\"unknown/method\"}".to_string(),
        "{\"jsonrpc\":\"2.0\",\"id\":12,\"method\":\"tools/call\",\"params\":{\"name\":\"no_such_tool\",\"arguments\":{}}}".to_string(),
        "{\"jsonrpc\":\"2.0\",\"id\":13,\"method\":\"tools/call\",\"params\":{\"name\":\"agent_wake_status\",\"arguments\":\"not-an-object\"}}".to_string(),
        serde_json::to_string(&tool_call(14, "agent_wake_inbox_list", json!({ "limit": 0 }))).unwrap(),
        serde_json::to_string(&tool_call(15, "agent_wake_inbox_list", json!({ "limit": 101 }))).unwrap(),
        serde_json::to_string(&tool_call(16, "agent_wake_inbox_show", json!({ "delivery_id": 0 }))).unwrap(),
        serde_json::to_string(&tool_call(17, "agent_wake_inbox_list", json!({ "actor_role": "operator" }))).unwrap(),
        serde_json::to_string(&tool_call(18, "agent_wake_inbox_list", json!({ "session_ref": {"harness":"pi","host_profile":"default","session_id":"x"} }))).unwrap(),
        serde_json::to_string(&tool_call(
            19,
            "agent_wake_timers_schedule",
            json!({
                "request_id": "req:cmd-1",
                "schedule_spec": { "kind": "relative", "delay_seconds": 60 },
                "payload": {
                    "kind": "reminder",
                    "subject_ref": "ops:1",
                    "summary": "Bad shell",
                    "details": { "nested": { "exec": "rm -rf /" } }
                }
            }),
        ))
        .unwrap(),
        serde_json::to_string(&tool_call(
            20,
            "agent_wake_timers_schedule",
            json!({
                "request_id": "req:bad-date",
                "schedule_spec": { "kind": "absolute", "fire_at": "2026-12-16 12:00:00" },
                "payload": {
                    "kind": "reminder",
                    "subject_ref": "ops:1",
                    "summary": "Missing T and offset"
                }
            }),
        ))
        .unwrap(),
        serde_json::to_string(&tool_call(
            21,
            "agent_wake_timers_schedule",
            json!({
                "request_id": "req:deep",
                "schedule_spec": { "kind": "relative", "delay_seconds": 60 },
                "payload": {
                    "kind": "reminder",
                    "subject_ref": "ops:1",
                    "summary": "Deep",
                    "details": deeply_nested
                }
            }),
        ))
        .unwrap(),
        // Server must still be alive and healthy after all errors
        "{\"jsonrpc\":\"2.0\",\"id\":99,\"method\":\"ping\"}".to_string(),
        serde_json::to_string(&tool_call(100, "agent_wake_status", json!({}))).unwrap(),
    ];

    let raw_stdin = raw_lines.join("\n") + "\n";
    let (out, resps) = run_mcp_raw(
        state,
        &["--as-bound-consumer", "inbox:ops", "mcp"],
        &raw_stdin,
    );
    assert!(
        out.status.success(),
        "MCP server must not crash on invalid frames; stderr: {}",
        String::from_utf8_lossy(&out.stderr)
    );

    // 21 lines - 1 notification = 20 responses
    assert_eq!(resps.len(), 20);
    assert_eq!(resps[0]["error"]["code"], -32700); // malformed json
    assert_eq!(resps[1]["error"]["code"], -32600); // batch array
    assert_eq!(resps[2]["error"]["code"], -32600); // jsonrpc 1.0
    assert_eq!(resps[3]["error"]["code"], -32600); // invalid id
    assert_eq!(resps[4]["error"]["code"], -32700); // duplicate key
    assert_eq!(resps[5]["error"]["code"], -32600); // oversized frame
    assert_eq!(resps[6]["id"], 10); // initialize ok
    assert_eq!(resps[7]["error"]["code"], -32601); // unknown method
    assert_eq!(resps[8]["error"]["code"], -32602); // unknown tool
    assert_eq!(resps[9]["error"]["code"], -32602); // non-object args

    for r in &resps[10..17] {
        assert_eq!(r["result"]["isError"], true, "expected tool error: {}", r);
    }
    assert_eq!(
        tool_structured(&resps[10])["error"]["code"],
        "invalid_payload"
    );
    assert_eq!(
        tool_structured(&resps[11])["error"]["code"],
        "invalid_payload"
    );
    assert_eq!(
        tool_structured(&resps[12])["error"]["code"],
        "invalid_payload"
    );
    assert_eq!(
        tool_structured(&resps[13])["error"]["code"],
        "invalid_payload"
    );
    assert_eq!(
        tool_structured(&resps[14])["error"]["code"],
        "invalid_payload"
    );
    assert!(
        tool_structured(&resps[14])["error"]["message"]
            .as_str()
            .unwrap()
            .contains("fixed at MCP server launch")
    );
    assert_eq!(
        tool_structured(&resps[15])["error"]["code"],
        "invalid_payload"
    );
    assert_eq!(
        tool_structured(&resps[16])["error"]["code"],
        "invalid_deadline"
    );
    // Deeply nested frame exceeds outer or inner strict JSON depth bound cleanly
    assert!(
        resps[17].get("error").is_some()
            || (resps[17]["result"]["isError"] == true
                && tool_structured(&resps[17])["error"]["code"] == "invalid_payload")
    );

    // Final ping + status succeed cleanly
    assert_eq!(resps[18]["id"], 99);
    assert_eq!(resps[18]["result"], json!({}));
    assert_eq!(resps[19]["id"], 100);
    assert_eq!(resps[19]["result"]["isError"], false);
    assert_eq!(tool_structured(&resps[19])["ok"], true);
}

#[test]
fn mcp_missing_identity_fails_closed_with_empty_stdout() {
    let tmp = TempDir::new().unwrap();
    let state = tmp.path();

    // Register a producer to test --as-producer rejection too
    let prod_cfg = run_cli(
        state,
        &[
            "config",
            "set-producer",
            "ci-watch",
            "--namespace",
            "ci-watch",
            "--policy-ceiling",
            "wake_if_open",
            "--allow-consumer",
            "inbox:ops",
            "--json",
        ],
        None,
    );
    assert!(prod_cfg.status.success());

    let cases: &[(&str, &[&str], &str)] = &[
        ("no identity", &["mcp"], "unbound_caller"),
        (
            "no identity with --json",
            &["--json", "mcp"],
            "unbound_caller",
        ),
        (
            "unknown bound caller",
            &["--as-bound-caller", "does-not-exist", "mcp"],
            "unbound_caller",
        ),
        (
            "registered producer rejected",
            &["--as-producer", "ci-watch", "mcp"],
            "unbound_caller",
        ),
        (
            "unknown mcp flag with --json keeps stdout empty",
            &[
                "--json",
                "--as-bound-consumer",
                "inbox:ops",
                "mcp",
                "--bogus-flag",
            ],
            "--bogus-flag",
        ),
        (
            "partial session binding rejected",
            &[
                "--as-bound-consumer",
                "inbox:ops",
                "--bound-harness",
                "pi",
                "mcp",
            ],
            "invalid_payload",
        ),
    ];

    for (label, args, expected_code) in cases {
        let out = run_cli(state, args, Some(""));
        assert!(
            !out.status.success(),
            "case '{}' should fail closed with non-zero exit",
            label
        );
        assert!(
            out.stdout.is_empty(),
            "case '{}' polluted stdout (must be protocol-only): {:?}",
            label,
            String::from_utf8_lossy(&out.stdout)
        );
        let stderr = String::from_utf8_lossy(&out.stderr);
        assert!(
            stderr.contains(expected_code),
            "case '{}' expected stderr containing '{}', got: {:?}",
            label,
            expected_code,
            stderr
        );
    }
}

#[test]
fn mcp_unavailable_service_updating_busy_and_corrupt_store() {
    let tmp = TempDir::new().unwrap();
    let paths = ProfilePaths::resolve(Some(tmp.path()), "default").unwrap();
    let now = ts("2026-12-16T12:00:00Z");
    store::init_store(&paths, now).unwrap();

    let bound = CallerContext::bound_direct("inbox:ops", None, None, Policy::WakeIfOpen).unwrap();
    let mut srv = McpServer::new(paths.clone(), bound, McpCapabilities::portable()).unwrap();
    srv.handle_frame_bytes(
        serde_json::to_string(&init_frame(1, "2025-11-25"))
            .unwrap()
            .as_bytes(),
        now,
    );

    // 1. Active exclusive migrate.lock -> read-only tools report updating (never false unread_count: 0)
    {
        let _lock = paths.acquire_exclusive_migrate_lock().unwrap();
        for (idx, tool) in [
            ("agent_wake_status", json!({})),
            ("agent_wake_inbox_snapshot", json!({})),
            ("agent_wake_inbox_list", json!({})),
            ("agent_wake_inbox_show", json!({ "delivery_id": 1 })),
            ("agent_wake_timers_list", json!({})),
            ("agent_wake_timers_show", json!({ "timer_id": "tmr_1" })),
        ]
        .iter()
        .enumerate()
        {
            let r = srv
                .handle_frame_bytes(
                    serde_json::to_string(&tool_call(10 + idx as i64, tool.0, tool.1.clone()))
                        .unwrap()
                        .as_bytes(),
                    now,
                )
                .unwrap();
            assert_eq!(r["result"]["isError"], false, "tool {}: {}", tool.0, r);
            let sc = tool_structured(&r);
            assert_eq!(sc["store_health"], "updating", "tool {}", tool.0);
            assert_eq!(sc["daemon_phase"], "updating", "tool {}", tool.0);
            assert_eq!(sc["retry_after_ms"], 500, "tool {}", tool.0);
            assert!(
                sc.get("unread_count").is_none(),
                "updating response must not fabricate unread_count"
            );
        }
    }

    // 2. Active SQLite BEGIN IMMEDIATE held past 5s busy_timeout -> retryable service_unavailable
    let db_path = paths.db_path.clone();
    let (tx_locked, rx_locked) = std::sync::mpsc::channel();
    let (tx_release, rx_release) = std::sync::mpsc::channel();
    let locker = thread::spawn(move || {
        let conn = Connection::open(&db_path).unwrap();
        conn.execute_batch("BEGIN IMMEDIATE;").unwrap();
        tx_locked.send(()).unwrap();
        let _ = rx_release.recv();
        let _ = conn.execute_batch("ROLLBACK;");
    });
    rx_locked.recv().unwrap();

    let busy_resp = srv
        .handle_frame_bytes(
            serde_json::to_string(&tool_call(
                30,
                "agent_wake_timers_schedule",
                json!({
                    "request_id": "req:busy-1",
                    "schedule_spec": { "kind": "relative", "delay_seconds": 60 },
                    "payload": {
                        "kind": "reminder",
                        "subject_ref": "ops:busy",
                        "summary": "Busy lock test"
                    }
                }),
            ))
            .unwrap()
            .as_bytes(),
            now,
        )
        .unwrap();
    let _ = tx_release.send(());
    locker.join().unwrap();

    assert_eq!(busy_resp["result"]["isError"], true);
    let busy_sc = tool_structured(&busy_resp);
    assert_eq!(busy_sc["error"]["code"], "service_unavailable");
    assert_eq!(busy_sc["error"]["retryable"], true);

    // 3. Corrupt store fails closed with corrupt_store and leaves file untouched
    let corrupt_tmp = TempDir::new().unwrap();
    let corrupt_paths = ProfilePaths::resolve(Some(corrupt_tmp.path()), "default").unwrap();
    corrupt_paths.ensure_private_dirs().unwrap();
    let garbage = b"not a valid sqlite database header!!";
    fs::write(&corrupt_paths.db_path, garbage).unwrap();
    let bound_c = CallerContext::bound_direct("inbox:ops", None, None, Policy::WakeIfOpen).unwrap();
    let mut srv_c =
        McpServer::new(corrupt_paths.clone(), bound_c, McpCapabilities::portable()).unwrap();
    srv_c.handle_frame_bytes(
        serde_json::to_string(&init_frame(1, "2025-11-25"))
            .unwrap()
            .as_bytes(),
        now,
    );
    let corrupt_resp = srv_c
        .handle_frame_bytes(
            serde_json::to_string(&tool_call(2, "agent_wake_inbox_snapshot", json!({})))
                .unwrap()
                .as_bytes(),
            now,
        )
        .unwrap();
    assert_eq!(corrupt_resp["result"]["isError"], true);
    assert_eq!(
        tool_structured(&corrupt_resp)["error"]["code"],
        "corrupt_store"
    );
    assert_eq!(fs::read(&corrupt_paths.db_path).unwrap(), garbage);
}

#[test]
fn mcp_cross_profile_cross_consumer_cross_session_isolation_and_no_launch_capability() {
    let tmp = TempDir::new().unwrap();
    let state = tmp.path();
    let now = ts("2026-12-16T12:00:00Z");

    let alpha_paths = ProfilePaths::resolve(Some(state), "alpha").unwrap();
    let beta_paths = ProfilePaths::resolve(Some(state), "beta").unwrap();
    let operator = CallerContext::local_operator(Some("seeder")).unwrap();

    // Seed profile beta with a secret delivery
    store::publish(
        &beta_paths,
        &operator,
        &PublishInput {
            idempotency_key: "beta-secret-1".into(),
            consumer_id: "inbox:alpha".into(),
            requested_policy: Policy::InboxOnly,
            event: EventInput {
                kind: "secret".into(),
                occurred_at: "2026-12-16T12:00:00Z".into(),
                subject_ref: "beta:1".into(),
                summary: "BETA_PROFILE_SECRET".into(),
                details: Map::new(),
            },
            target_scope: TargetScope::Consumer,
            occurrence_id: None,
        },
        now,
    )
    .unwrap();

    // Seed profile alpha -> inbox:beta with a secret delivery and timer
    store::publish(
        &alpha_paths,
        &operator,
        &PublishInput {
            idempotency_key: "alpha-beta-consumer-1".into(),
            consumer_id: "inbox:beta".into(),
            requested_policy: Policy::InboxOnly,
            event: EventInput {
                kind: "secret".into(),
                occurred_at: "2026-12-16T12:00:00Z".into(),
                subject_ref: "consumer-beta:1".into(),
                summary: "OTHER_CONSUMER_SECRET".into(),
                details: Map::new(),
            },
            target_scope: TargetScope::Consumer,
            occurrence_id: None,
        },
        now,
    )
    .unwrap();
    timers::schedule(
        &alpha_paths,
        &operator,
        &ScheduleTimerInput {
            request_id: "req:beta-timer".into(),
            consumer_id: "inbox:beta".into(),
            pinned_session_ref: None,
            schedule_spec: ScheduleSpec::Relative { delay_seconds: 600 },
            grace_seconds: 900,
            expire_spec: ExpireSpec::None,
            allow_late_open_wake: false,
            requested_policy: Policy::InboxOnly,
            payload: TimerPayloadInput {
                kind: "reminder".into(),
                subject_ref: "beta:tmr".into(),
                summary: "OTHER_CONSUMER_TIMER".into(),
                details: Map::new(),
            },
        },
        now,
    )
    .unwrap();

    // Seed profile alpha -> project:shared with consumer-wide, Session A pinned, and Session B pinned items
    let sess_a = SessionRef {
        harness: "pi".into(),
        host_profile: "default".into(),
        session_id: "sess-a".into(),
    };
    let sess_b = SessionRef {
        harness: "pi".into(),
        host_profile: "default".into(),
        session_id: "sess-b".into(),
    };

    let shared_wide = store::publish(
        &alpha_paths,
        &operator,
        &PublishInput {
            idempotency_key: "shared-wide-1".into(),
            consumer_id: "project:shared".into(),
            requested_policy: Policy::InboxOnly,
            event: EventInput {
                kind: "ci".into(),
                occurred_at: "2026-12-16T12:00:00Z".into(),
                subject_ref: "shared:wide".into(),
                summary: "Shared consumer event".into(),
                details: Map::new(),
            },
            target_scope: TargetScope::Consumer,
            occurrence_id: None,
        },
        now,
    )
    .unwrap();
    let alpha_inc = shared_wide.store_incarnation_id.clone();

    let sess_a_del = store::publish(
        &alpha_paths,
        &CallerContext::InternalScheduler,
        &PublishInput {
            idempotency_key: "timer:occ_a".into(),
            consumer_id: "project:shared".into(),
            requested_policy: Policy::InboxOnly,
            event: EventInput {
                kind: "reminder".into(),
                occurred_at: "2026-12-16T12:00:00Z".into(),
                subject_ref: "sess-a:1".into(),
                summary: "Session A private reminder".into(),
                details: Map::new(),
            },
            target_scope: TargetScope::Session(sess_a.clone()),
            occurrence_id: Some("occ_a".into()),
        },
        now,
    )
    .unwrap();

    let sess_b_del = store::publish(
        &alpha_paths,
        &CallerContext::InternalScheduler,
        &PublishInput {
            idempotency_key: "timer:occ_b".into(),
            consumer_id: "project:shared".into(),
            requested_policy: Policy::InboxOnly,
            event: EventInput {
                kind: "reminder".into(),
                occurred_at: "2026-12-16T12:00:00Z".into(),
                subject_ref: "sess-b:1".into(),
                summary: "SESSION_B_SECRET".into(),
                details: Map::new(),
            },
            target_scope: TargetScope::Session(sess_b.clone()),
            occurrence_id: Some("occ_b".into()),
        },
        now,
    )
    .unwrap();

    let sess_b_timer = timers::schedule(
        &alpha_paths,
        &operator,
        &ScheduleTimerInput {
            request_id: "req:sess-b-timer".into(),
            consumer_id: "project:shared".into(),
            pinned_session_ref: Some(sess_b.clone()),
            schedule_spec: ScheduleSpec::Relative { delay_seconds: 600 },
            grace_seconds: 900,
            expire_spec: ExpireSpec::None,
            allow_late_open_wake: false,
            requested_policy: Policy::InboxOnly,
            payload: TimerPayloadInput {
                kind: "reminder".into(),
                subject_ref: "sess-b:tmr".into(),
                summary: "SESSION_B_TIMER_SECRET".into(),
                details: Map::new(),
            },
        },
        now,
    )
    .unwrap();

    // Configure bound caller for Session A in alpha WITH allow_resume_grants: true to prove
    // portable MCP STILL refuses resume_if_closed without an authorized native launcher adapter.
    let mut cfg = ProfileConfig::default();
    cfg.bound_callers.insert(
        "sess-a-caller".into(),
        BoundCallerConfig {
            consumer_id: "project:shared".into(),
            producer_namespace: Some("bound:sess-a".into()),
            policy_ceiling: Policy::WakeIfOpen,
            session_ref: Some(sess_a.clone()),
            allow_resume_grants: true,
        },
    );
    cfg.save_private(&alpha_paths).unwrap();

    // Part A: Named-inbox MCP server on profile alpha / inbox:alpha
    let (out_a, resps_a) = run_mcp_session(
        state,
        &[
            "--profile",
            "alpha",
            "--as-bound-consumer",
            "inbox:alpha",
            "mcp",
        ],
        &[
            init_frame(1, "2025-11-25"),
            initialized_notification(),
            // Scoped status must NOT leak inbox:beta's unread count or timers
            tool_call(2, "agent_wake_status", json!({})),
            // Cross-profile attempt rejected
            tool_call(
                3,
                "agent_wake_inbox_list",
                json!({ "wake_profile": "beta" }),
            ),
            // Cross-consumer attempt rejected
            tool_call(
                4,
                "agent_wake_inbox_list",
                json!({ "consumer_id": "inbox:beta" }),
            ),
            tool_call(
                5,
                "agent_wake_inbox_show",
                json!({ "consumer_id": "inbox:beta", "delivery_id": 1 }),
            ),
            // Named-inbox caller cannot pin arbitrary session_ref
            tool_call(
                6,
                "agent_wake_timers_schedule",
                json!({
                    "request_id": "req:spoof-session",
                    "pinned_session_ref": { "harness": "pi", "host_profile": "default", "session_id": "sess-b" },
                    "schedule_spec": { "kind": "relative", "delay_seconds": 60 },
                    "payload": { "kind": "reminder", "subject_ref": "x", "summary": "Spoof" }
                }),
            ),
            // Named-inbox caller cannot request resume_if_closed
            tool_call(
                7,
                "agent_wake_timers_schedule",
                json!({
                    "request_id": "req:no-resume",
                    "schedule_spec": { "kind": "relative", "delay_seconds": 60 },
                    "policy": "resume_if_closed",
                    "payload": { "kind": "reminder", "subject_ref": "x", "summary": "No resume" }
                }),
            ),
        ],
    );
    assert!(out_a.status.success());
    let stdout_a_text = String::from_utf8_lossy(&out_a.stdout);
    assert!(!stdout_a_text.contains("BETA_PROFILE_SECRET"));
    assert!(!stdout_a_text.contains("OTHER_CONSUMER_SECRET"));
    assert!(!stdout_a_text.contains("OTHER_CONSUMER_TIMER"));

    let st_a = tool_structured(&resps_a[1]);
    assert_eq!(st_a["unread_count"], 0);
    assert_eq!(st_a["active_timers"], 0);

    assert_eq!(resps_a[2]["result"]["isError"], true);
    assert_eq!(
        tool_structured(&resps_a[2])["error"]["code"],
        "consumer_unauthorized"
    );
    assert_eq!(resps_a[3]["result"]["isError"], true);
    assert_eq!(
        tool_structured(&resps_a[3])["error"]["code"],
        "consumer_unauthorized"
    );
    assert_eq!(resps_a[4]["result"]["isError"], true);
    assert_eq!(
        tool_structured(&resps_a[4])["error"]["code"],
        "consumer_unauthorized"
    );
    assert_eq!(resps_a[5]["result"]["isError"], true);
    assert_eq!(
        tool_structured(&resps_a[5])["error"]["code"],
        "session_mismatch"
    );
    assert_eq!(resps_a[6]["result"]["isError"], true);
    assert_eq!(
        tool_structured(&resps_a[6])["error"]["code"],
        "resume_unsupported"
    );

    // Part B: Session-A bound MCP server on shared consumer project:shared
    let (out_b, resps_b) = run_mcp_session(
        state,
        &[
            "--profile",
            "alpha",
            "--as-bound-caller",
            "sess-a-caller",
            "mcp",
        ],
        &[
            init_frame(1, "2025-11-25"),
            initialized_notification(),
            tool_call(2, "agent_wake_inbox_list", json!({})),
            tool_call(
                3,
                "agent_wake_inbox_show",
                json!({ "delivery_id": sess_b_del.delivery_id }),
            ),
            tool_call(
                4,
                "agent_wake_inbox_ack",
                json!({
                    "expected_store_incarnation_id": alpha_inc,
                    "delivery_ids": [sess_b_del.delivery_id]
                }),
            ),
            tool_call(5, "agent_wake_timers_list", json!({})),
            tool_call(
                6,
                "agent_wake_timers_show",
                json!({ "timer_id": sess_b_timer.timer_id }),
            ),
            tool_call(
                7,
                "agent_wake_timers_cancel",
                json!({
                    "expected_store_incarnation_id": alpha_inc,
                    "timer_id": sess_b_timer.timer_id
                }),
            ),
            // Attempt to redirect timer to Session B -> session_mismatch
            tool_call(
                8,
                "agent_wake_timers_schedule",
                json!({
                    "request_id": "req:redirect-b",
                    "pinned_session_ref": { "harness": "pi", "host_profile": "default", "session_id": "sess-b" },
                    "schedule_spec": { "kind": "relative", "delay_seconds": 60 },
                    "payload": { "kind": "reminder", "subject_ref": "x", "summary": "Redirect" }
                }),
            ),
            // Omitting pinned_session_ref auto-pins Session A
            tool_call(
                9,
                "agent_wake_timers_schedule",
                json!({
                    "request_id": "req:autopin-a",
                    "schedule_spec": { "kind": "relative", "delay_seconds": 60 },
                    "payload": { "kind": "reminder", "subject_ref": "a:own", "summary": "Auto-pinned A" }
                }),
            ),
            // Even with allow_resume_grants: true in config.json, portable MCP refuses resume_if_closed
            tool_call(
                10,
                "agent_wake_timers_schedule",
                json!({
                    "request_id": "req:portable-no-launch",
                    "schedule_spec": { "kind": "relative", "delay_seconds": 60 },
                    "policy": "resume_if_closed",
                    "payload": { "kind": "reminder", "subject_ref": "a:resume", "summary": "No launch over MCP" }
                }),
            ),
        ],
    );
    assert!(out_b.status.success());
    let stdout_b_text = String::from_utf8_lossy(&out_b.stdout);
    assert!(!stdout_b_text.contains("SESSION_B_SECRET"));
    assert!(!stdout_b_text.contains("SESSION_B_TIMER_SECRET"));

    // List sees consumer-wide + Session A only (2 items), never Session B
    let list_b = tool_structured(&resps_b[1]);
    let ids_seen: Vec<u64> = list_b["deliveries"]
        .as_array()
        .unwrap()
        .iter()
        .map(|d| d["delivery_id"].as_u64().unwrap())
        .collect();
    assert_eq!(
        ids_seen,
        vec![shared_wide.delivery_id, sess_a_del.delivery_id]
    );

    // Show & ACK of Session B delivery fail cleanly without touching it
    assert_eq!(resps_b[2]["result"]["isError"], true);
    assert_eq!(tool_structured(&resps_b[2])["error"]["code"], "not_found");
    let ack_b = tool_structured(&resps_b[3]);
    assert_eq!(ack_b["acknowledged"], json!([]));
    assert_eq!(ack_b["not_found"], json!([sess_b_del.delivery_id]));

    // Session B's pinned timer is invisible to Session A
    assert_eq!(
        tool_structured(&resps_b[4])["timers"]
            .as_array()
            .unwrap()
            .len(),
        0
    );
    assert_eq!(resps_b[5]["result"]["isError"], true);
    assert_eq!(tool_structured(&resps_b[5])["error"]["code"], "not_found");
    assert_eq!(resps_b[6]["result"]["isError"], true);
    assert_eq!(tool_structured(&resps_b[6])["error"]["code"], "not_found");

    // Redirecting schedule to Session B fails with session_mismatch
    assert_eq!(resps_b[7]["result"]["isError"], true);
    assert_eq!(
        tool_structured(&resps_b[7])["error"]["code"],
        "session_mismatch"
    );

    // Omitting pinned_session_ref auto-pins Session A
    assert_eq!(resps_b[8]["result"]["isError"], false);
    assert_eq!(
        tool_structured(&resps_b[8])["pinned_session_ref"],
        json!({
            "harness": "pi",
            "host_profile": "default",
            "session_id": "sess-a"
        })
    );

    // Portable MCP still rejects resume_if_closed even with allow_resume_grants: true
    assert_eq!(resps_b[9]["result"]["isError"], true);
    assert_eq!(
        tool_structured(&resps_b[9])["error"]["code"],
        "resume_unsupported"
    );

    // Verify Session B's delivery is still unread when Session B reads it
    let sess_b_caller =
        CallerContext::bound_direct("project:shared", Some(sess_b), None, Policy::WakeIfOpen)
            .unwrap();
    let sess_b_show = store::show(
        &alpha_paths,
        &sess_b_caller,
        "project:shared",
        sess_b_del.delivery_id,
    )
    .unwrap();
    assert_eq!(sess_b_show.delivery.unwrap().acked_at, None);
}

#[test]
fn mcp_2026_stateless_discover_meta_null_id_policy_parity_and_ceiling_schema() {
    let tmp = TempDir::new().unwrap();
    let state = tmp.path();

    // 1. Stateless MCP 2026-07-28: server/discover + per-request _meta without initialize,
    //    plus rejection of JSON-RPC `"id": null`.
    let meta_2026 = json!({
        "io.modelcontextprotocol/protocolVersion": "2026-07-28",
        "io.modelcontextprotocol/clientInfo": { "name": "modern-client", "version": "1.0" }
    });
    let (out_stateless, resps_stateless) = run_mcp_session(
        state,
        &[
            "--profile",
            "modern",
            "--as-bound-consumer",
            "inbox:ops",
            "mcp",
        ],
        &[
            // Direct stateless tools/call with 2026-07-28 _meta works with NO initialize or discover
            json!({
                "jsonrpc": "2.0",
                "id": "stateless-1",
                "method": "tools/call",
                "params": {
                    "_meta": meta_2026,
                    "name": "agent_wake_status",
                    "arguments": {}
                }
            }),
            // server/discover advertises 2026-07-28 + 2025-11-25 fallback
            json!({
                "jsonrpc": "2.0",
                "id": "disc-1",
                "method": "server/discover",
                "params": { "_meta": meta_2026 }
            }),
            // After server/discover, tools/list works and wraps resultType: "complete"
            json!({
                "jsonrpc": "2.0",
                "id": "list-1",
                "method": "tools/list",
                "params": { "_meta": meta_2026 }
            }),
            // MCP forbids null request id -> -32600 Invalid Request
            json!({
                "jsonrpc": "2.0",
                "id": Value::Null,
                "method": "ping"
            }),
        ],
    );
    assert!(out_stateless.status.success());
    assert_eq!(resps_stateless.len(), 4);

    assert_eq!(resps_stateless[0]["id"], "stateless-1");
    assert_eq!(resps_stateless[0]["result"]["resultType"], "complete");
    assert_eq!(resps_stateless[0]["result"]["isError"], false);
    assert_eq!(
        tool_structured(&resps_stateless[0])["store_health"],
        "uninitialized"
    );

    assert_eq!(resps_stateless[1]["id"], "disc-1");
    assert_eq!(resps_stateless[1]["result"]["resultType"], "complete");
    let supported = resps_stateless[1]["result"]["supportedVersions"]
        .as_array()
        .unwrap();
    assert!(supported.contains(&json!("2026-07-28")));
    assert!(supported.contains(&json!("2025-11-25")));
    assert_eq!(
        resps_stateless[1]["result"]["_meta"]["io.modelcontextprotocol/serverInfo"]["name"],
        "agent-wake"
    );

    assert_eq!(resps_stateless[2]["id"], "list-1");
    assert_eq!(resps_stateless[2]["result"]["resultType"], "complete");
    assert_eq!(
        resps_stateless[2]["result"]["tools"]
            .as_array()
            .unwrap()
            .len(),
        9
    );

    assert_eq!(resps_stateless[3]["error"]["code"], -32600);

    // 2. Cross-transport default policy parity (default wake_if_open ceiling):
    //    omitting `policy` on MCP and retrying via CLI with same request_id deduplicates cleanly.
    let (out_sched, resps_sched) = run_mcp_session(
        state,
        &[
            "--profile",
            "parity",
            "--as-bound-consumer",
            "inbox:ops",
            "mcp",
        ],
        &[
            init_frame(1, "2025-11-25"),
            initialized_notification(),
            tool_call(
                2,
                "agent_wake_timers_schedule",
                json!({
                    "request_id": "req:cross-transport-default",
                    "schedule_spec": { "kind": "relative", "delay_seconds": 600 },
                    "payload": {
                        "kind": "reminder",
                        "subject_ref": "deploy:parity",
                        "summary": "Verify parity"
                    }
                }),
            ),
        ],
    );
    assert!(out_sched.status.success());
    let mcp_sched = tool_structured(&resps_sched[1]);
    assert_eq!(mcp_sched["ok"], true);
    assert_eq!(mcp_sched["duplicate"], false);
    assert_eq!(mcp_sched["requested_policy"], "wake_if_open");
    let timer_id = mcp_sched["timer_id"].as_str().unwrap().to_string();

    let cli_retry = run_cli(
        state,
        &[
            "--profile",
            "parity",
            "--as-bound-consumer",
            "inbox:ops",
            "timers",
            "schedule",
            "--request-id",
            "req:cross-transport-default",
            "--delay-seconds",
            "600",
            "--subject-ref",
            "deploy:parity",
            "--summary",
            "Verify parity",
            "--json",
        ],
        None,
    );
    assert!(
        cli_retry.status.success(),
        "CLI retry with omitted policy should deduplicate: {}",
        String::from_utf8_lossy(&cli_retry.stderr)
    );
    let cli_retry_json = parse_stdout_json(&cli_retry);
    assert_eq!(cli_retry_json["ok"], true);
    assert_eq!(cli_retry_json["duplicate"], true);
    assert_eq!(cli_retry_json["timer_id"], timer_id);

    // 3. Ceiling-narrowed policy enum + omitted-policy parity for inbox_only ceiling
    let set_caller = run_cli(
        state,
        &[
            "--profile",
            "capped",
            "config",
            "set-bound-caller",
            "readonly-ops",
            "--consumer",
            "inbox:ops",
            "--policy-ceiling",
            "inbox_only",
            "--json",
        ],
        None,
    );
    assert!(set_caller.status.success());

    let (out_cap, resps_cap) = run_mcp_session(
        state,
        &[
            "--profile",
            "capped",
            "--as-bound-caller",
            "readonly-ops",
            "mcp",
        ],
        &[
            init_frame(1, "2025-11-25"),
            initialized_notification(),
            json!({ "jsonrpc": "2.0", "id": 2, "method": "tools/list" }),
            tool_call(
                3,
                "agent_wake_timers_schedule",
                json!({
                    "request_id": "req:capped-default",
                    "schedule_spec": { "kind": "relative", "delay_seconds": 300 },
                    "payload": {
                        "kind": "reminder",
                        "subject_ref": "ops:capped",
                        "summary": "Capped reminder"
                    }
                }),
            ),
        ],
    );
    assert!(out_cap.status.success());
    let tools = resps_cap[1]["result"]["tools"].as_array().unwrap();
    let sched_tool = tools
        .iter()
        .find(|t| t["name"] == "agent_wake_timers_schedule")
        .unwrap();
    assert_eq!(
        sched_tool["inputSchema"]["properties"]["policy"]["enum"],
        json!(["inbox_only"])
    );
    let cap_sched = tool_structured(&resps_cap[2]);
    assert_eq!(cap_sched["ok"], true);
    assert_eq!(cap_sched["requested_policy"], "inbox_only");

    let cli_cap_retry = run_cli(
        state,
        &[
            "--profile",
            "capped",
            "--as-bound-caller",
            "readonly-ops",
            "timers",
            "schedule",
            "--request-id",
            "req:capped-default",
            "--delay-seconds",
            "300",
            "--subject-ref",
            "ops:capped",
            "--summary",
            "Capped reminder",
            "--json",
        ],
        None,
    );
    assert!(cli_cap_retry.status.success());
    let cli_cap_json = parse_stdout_json(&cli_cap_retry);
    assert_eq!(cli_cap_json["ok"], true);
    assert_eq!(cli_cap_json["duplicate"], true);
    assert_eq!(cli_cap_json["timer_id"], cap_sched["timer_id"]);
}
