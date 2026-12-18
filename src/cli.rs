use chrono::Utc;
use clap::{Args, Parser, Subcommand, ValueEnum};
use serde_json::{Map, Value};
use std::io::{self, Read};
use std::path::PathBuf;
use std::process::ExitCode;
use std::str::FromStr;

use crate::cli_resume::{self, ResumeCommand};
use crate::cli_wake::{self, SessionCommand, WakeCommand};
use crate::config::{
    BoundAdapterConfig, BoundCallerConfig, CallerContext, ProfileConfig, RegisteredProducerConfig,
    ResumeLauncherConfig, WakeSurfacePolicyConfig,
};
use crate::error::{ApiError, ErrorCode, Result};
use crate::jcs::parse_strict_json_bytes;
use crate::mcp::{McpCapabilities, McpServer};
use crate::model::{
    DEFAULT_DETACHED_SURFACE_SPAWN_TIMEOUT_SECONDS, DEFAULT_INBOX_LIMIT,
    DEFAULT_RESUME_ATTACH_TIMEOUT_SECONDS, DEFAULT_RESUME_LAUNCHER_TIMEOUT_SECONDS,
    DEFAULT_RESUME_MAX_LAUNCHES_PER_HOUR, DEFAULT_TIMER_GRACE_SECONDS, DEFAULT_TIMER_LIST_LIMIT,
    EventInput, ExclusionMechanism, ExpireSpec, LauncherStdinMode, LockHandoffMode,
    MAX_REQUEST_BYTES, MIN_DEDUPE_RETENTION_DAYS, PROTOCOL_VERSION, Policy, PublishInput,
    ResumeLaunchMode, ScheduleSpec, ScheduleTimerInput, SessionRef, StoreHealth, TargetScope,
    TerminalSurfaceKind, TimerPayloadInput, TimerState,
};
use crate::paths::{ProfilePaths, STATE_DIR_ENV};
use crate::scheduler::{self, DEFAULT_POLL_INTERVAL_MS, RunOptions};
use crate::store::{self, InboxQuery};
use crate::timers::{self, TimerListQuery};
use crate::validate::{parse_relative_duration, sanitize_for_display, validate_wake_profile};
use crate::wire;

#[derive(Debug, Parser)]
#[command(
    name = "agent-wake",
    version,
    about = "Durable local inbox and cross-harness event delivery CLI for coding agents"
)]
pub struct Cli {
    /// Override the root state directory (default: $AGENT_WAKE_STATE_DIR, $XDG_STATE_HOME/agent-wake, or ~/.local/state/agent-wake).
    #[arg(long, global = true, env = STATE_DIR_ENV, value_name = "DIR")]
    pub state_dir: Option<PathBuf>,

    /// Wake profile name (private state isolation scope).
    #[arg(
        long,
        global = true,
        env = "AGENT_WAKE_PROFILE",
        default_value = "default"
    )]
    pub profile: String,

    /// Optional explicit path to a local profile config JSON file.
    #[arg(long, global = true, value_name = "FILE")]
    pub config: Option<PathBuf>,

    /// Emit canonical protocol_version: 1 JSON on stdout (diagnostics on stderr).
    #[arg(long, global = true)]
    pub json: bool,

    #[command(flatten)]
    pub caller: CallerArgs,

    #[command(subcommand)]
    pub command: Command,
}

#[derive(Debug, Clone, Args)]
pub struct CallerArgs {
    /// Invoke under a locally registered producer profile from config.json.
    #[arg(
        long,
        global = true,
        env = "AGENT_WAKE_AS_PRODUCER",
        conflicts_with_all = ["as_bound_caller", "as_bound_consumer", "as_bound_adapter", "producer"]
    )]
    pub as_producer: Option<String>,

    /// Invoke under a locally configured bound caller profile from config.json.
    #[arg(
        long,
        global = true,
        env = "AGENT_WAKE_AS_BOUND_CALLER",
        conflicts_with_all = ["as_producer", "as_bound_consumer", "as_bound_adapter", "producer"]
    )]
    pub as_bound_caller: Option<String>,

    /// Invoke under a locally configured bound harness adapter profile from config.json.
    #[arg(
        long,
        global = true,
        env = "AGENT_WAKE_AS_BOUND_ADAPTER",
        conflicts_with_all = ["as_producer", "as_bound_caller", "as_bound_consumer", "producer"]
    )]
    pub as_bound_adapter: Option<String>,

    /// Invoke as a bound agent/MCP caller restricted to one consumer_id.
    #[arg(
        long,
        global = true,
        env = "AGENT_WAKE_BOUND_CONSUMER",
        conflicts_with_all = ["as_producer", "as_bound_caller", "as_bound_adapter", "producer"]
    )]
    pub as_bound_consumer: Option<String>,

    /// Optional bound session harness (requires --as-bound-consumer, --bound-host-profile, --bound-session-id).
    #[arg(
        long,
        global = true,
        env = "AGENT_WAKE_BOUND_HARNESS",
        requires = "as_bound_consumer"
    )]
    pub bound_harness: Option<String>,

    /// Optional bound session host_profile (requires --as-bound-consumer, --bound-harness, --bound-session-id).
    #[arg(
        long,
        global = true,
        env = "AGENT_WAKE_BOUND_HOST_PROFILE",
        requires = "as_bound_consumer"
    )]
    pub bound_host_profile: Option<String>,

    /// Optional bound session_id (requires --as-bound-consumer, --bound-harness, --bound-host-profile).
    #[arg(
        long,
        global = true,
        env = "AGENT_WAKE_BOUND_SESSION_ID",
        requires = "as_bound_consumer"
    )]
    pub bound_session_id: Option<String>,

    /// Optional producer namespace override for local operator CLI publishes (never agent-wake:*).
    #[arg(long, global = true)]
    pub producer: Option<String>,
}

#[derive(Debug, Subcommand)]
pub enum Command {
    /// Initialize the private SQLite inbox store for the active profile.
    Init,
    /// Show read-only store health, schema version, store incarnation, and unread totals without creating directories/DB/config.
    Status {
        /// Run a full SQLite PRAGMA quick_check integrity scan (slower on large stores).
        #[arg(long)]
        check: bool,
    },
    /// Publish, inspect, list/page, or acknowledge durable inbox events.
    Events {
        #[command(subcommand)]
        command: EventsCommand,
    },
    /// Schedule, list, inspect, or cancel durable one-shot reminders.
    Timers {
        #[command(subcommand)]
        command: TimersCommand,
    },
    /// Run or manage the portable per-profile timer scheduler process.
    Scheduler {
        #[command(subcommand)]
        command: SchedulerCommand,
    },
    /// Manage host-neutral session ownership leases, heartbeats, rebinds, detaches, and stop pauses.
    Session {
        #[command(subcommand)]
        command: SessionCommand,
    },
    /// Execute fenced wake claim, dispatch, confirmation, recovery, and diagnostics operations.
    Wake {
        #[command(subcommand)]
        command: WakeCommand,
    },
    /// Register resumable sessions, inspect pending closed-session resumes, and run safe launches.
    Resume {
        #[command(subcommand)]
        command: ResumeCommand,
    },
    /// Execute a single cli_direct v1 JSON wire request from stdin and write the v1 JSON response to stdout.
    Wire,
    /// Run the portable local stdio MCP server bound to a consumer or bound-caller profile (stdout is strictly JSON-RPC 2.0).
    Mcp,
    /// Manage local caller authority configuration (producers and bound callers).
    Config {
        #[command(subcommand)]
        command: ConfigCommand,
    },
    /// Store maintenance utilities (online backup, incarnation-rotating restore, dedupe pruning).
    Store {
        #[command(subcommand)]
        command: StoreCommand,
    },
}

#[derive(Debug, Subcommand)]
pub enum EventsCommand {
    /// Publish an event durably to a consumer inbox (accepts flags or JSON via --stdin).
    Publish(PublishArgs),
    /// Return a read-only consumer snapshot (cursor, unread counts, store health). Never ACKs or spawns a daemon.
    Snapshot(SnapshotArgs),
    /// Page deliveries oldest-first for a consumer. Never ACKs.
    #[command(visible_alias = "inbox")]
    List(ListArgs),
    /// Show full metadata and untrusted payload for one delivery. Never ACKs.
    Show(ShowArgs),
    /// Explicitly acknowledge deliveries guarded by expected_store_incarnation_id.
    Ack(AckArgs),
}

#[derive(Debug, Clone, Copy, ValueEnum)]
pub enum CliPolicy {
    #[value(name = "inbox_only")]
    InboxOnly,
    #[value(name = "notify")]
    Notify,
    #[value(name = "wake_if_open")]
    WakeIfOpen,
    #[value(name = "resume_if_closed")]
    ResumeIfClosed,
}

impl From<CliPolicy> for Policy {
    fn from(p: CliPolicy) -> Self {
        match p {
            CliPolicy::InboxOnly => Policy::InboxOnly,
            CliPolicy::Notify => Policy::Notify,
            CliPolicy::WakeIfOpen => Policy::WakeIfOpen,
            CliPolicy::ResumeIfClosed => Policy::ResumeIfClosed,
        }
    }
}

#[derive(Debug, Args)]
pub struct PublishArgs {
    /// Read event payload or full events.publish JSON object from stdin.
    #[arg(long)]
    pub stdin: bool,

    /// Target consumer_id (required unless supplied in --stdin JSON).
    #[arg(long)]
    pub consumer: Option<String>,

    /// Stable producer-scoped idempotency key (required unless supplied in --stdin JSON).
    #[arg(long)]
    pub idempotency_key: Option<String>,

    /// Requested delivery policy (default: inbox_only unless supplied in --stdin JSON).
    #[arg(long, value_enum)]
    pub policy: Option<CliPolicy>,

    /// Event kind matching ^[a-z0-9._:-]{1,64}$ (required unless supplied in --stdin JSON).
    #[arg(long)]
    pub kind: Option<String>,

    /// RFC 3339 event timestamp with explicit timezone offset (required unless supplied in --stdin JSON).
    #[arg(long)]
    pub occurred_at: Option<String>,

    /// Opaque subject reference, 1..=256 UTF-8 bytes (required unless supplied in --stdin JSON).
    #[arg(long)]
    pub subject_ref: Option<String>,

    /// Short human-readable untrusted summary, 1..=512 UTF-8 bytes (required unless supplied in --stdin JSON).
    #[arg(long)]
    pub summary: Option<String>,

    /// Optional JSON object string for event.details.
    #[arg(long, conflicts_with = "details_stdin")]
    pub details: Option<String>,

    /// Read JSON object for event.details from stdin (incompatible with --stdin).
    #[arg(long, conflicts_with = "stdin")]
    pub details_stdin: bool,
}

#[derive(Debug, Args)]
pub struct SnapshotArgs {
    /// Consumer ID to snapshot (defaults to bound consumer when invoked as a bound caller).
    #[arg(long)]
    pub consumer: Option<String>,

    /// Optional cursor floor for computing new_unread_count.
    #[arg(long)]
    pub after_cursor: Option<u64>,
}

#[derive(Debug, Args)]
pub struct ListArgs {
    /// Consumer ID to page (defaults to bound consumer when invoked as a bound caller).
    #[arg(long)]
    pub consumer: Option<String>,

    /// Return deliveries strictly after this delivery_id (default: 0).
    #[arg(long, default_value_t = 0)]
    pub after_cursor: u64,

    /// Optional inclusive ceiling delivery_id.
    #[arg(long)]
    pub up_to_cursor: Option<u64>,

    /// Page size (1..=100, default: 20).
    #[arg(long, default_value_t = DEFAULT_INBOX_LIMIT)]
    pub limit: usize,

    /// Include previously acknowledged deliveries in history output.
    #[arg(long)]
    pub include_acked: bool,
}

#[derive(Debug, Args)]
pub struct ShowArgs {
    /// Consumer ID owning the delivery (defaults to bound consumer when invoked as a bound caller).
    #[arg(long)]
    pub consumer: Option<String>,

    /// Delivery ID to inspect.
    pub delivery_id: u64,
}

#[derive(Debug, Args)]
pub struct AckArgs {
    /// Consumer ID owning the deliveries (defaults to bound consumer when invoked as a bound caller).
    #[arg(long)]
    pub consumer: Option<String>,

    /// Expected store_incarnation_id observed from snapshot/list/show (required for manual ID ACKs).
    #[arg(long = "expected-store-incarnation")]
    pub expected_store_incarnation: Option<String>,

    /// Acknowledge all currently unread deliveries for this consumer using snapshotted cursor ceiling and fenced batches.
    #[arg(long, conflicts_with = "delivery_ids")]
    pub all: bool,

    /// Delivery IDs to acknowledge (1..=100).
    #[arg(value_name = "DELIVERY_ID")]
    pub delivery_ids: Vec<u64>,
}

#[derive(Debug, Subcommand)]
pub enum TimersCommand {
    /// Schedule a durable one-shot reminder (accepts flags or JSON via --stdin).
    Schedule(Box<TimerScheduleArgs>),
    /// List reminders (defaults to active scheduled reminders). Read-only; never creates files or spawns a daemon.
    List(TimerListArgs),
    /// Show full metadata, schedule spec, and untrusted payload for one reminder. Read-only.
    Show(TimerShowArgs),
    /// Atomically cancel a scheduled reminder guarded by expected_store_incarnation_id.
    Cancel(TimerCancelArgs),
}

#[derive(Debug, Clone, Copy, ValueEnum)]
pub enum CliTimerState {
    #[value(name = "scheduled")]
    Scheduled,
    #[value(name = "fired")]
    Fired,
    #[value(name = "canceled")]
    Canceled,
    #[value(name = "expired")]
    Expired,
}

impl From<CliTimerState> for TimerState {
    fn from(s: CliTimerState) -> Self {
        match s {
            CliTimerState::Scheduled => TimerState::Scheduled,
            CliTimerState::Fired => TimerState::Fired,
            CliTimerState::Canceled => TimerState::Canceled,
            CliTimerState::Expired => TimerState::Expired,
        }
    }
}

#[derive(Debug, Args)]
pub struct TimerScheduleArgs {
    /// Read timers.schedule JSON object from stdin.
    #[arg(long)]
    pub stdin: bool,

    /// Target consumer_id (required unless supplied in --stdin JSON or derived from bound caller).
    #[arg(long)]
    pub consumer: Option<String>,

    /// Caller-scoped idempotency request_id (auto-generated if omitted on CLI flags).
    #[arg(long)]
    pub request_id: Option<String>,

    /// Relative delay duration such as 30s, 15m, 4h, or 1h30m.
    #[arg(long = "in", conflicts_with_all = ["delay_seconds", "at"])]
    pub in_duration: Option<String>,

    /// Relative delay in seconds (integer >= 0).
    #[arg(long, allow_hyphen_values = true, conflicts_with_all = ["in_duration", "at"])]
    pub delay_seconds: Option<i64>,

    /// Absolute RFC 3339 fire timestamp with explicit Z or ±HH:MM offset.
    #[arg(long, conflicts_with_all = ["in_duration", "delay_seconds"])]
    pub at: Option<String>,

    /// Explicit grace window in seconds for late wake/resume authorization (default: 900).
    #[arg(long, allow_hyphen_values = true)]
    pub grace_seconds: Option<i64>,

    /// Optional absolute RFC 3339 expiry timestamp (must be >= grace_until).
    #[arg(long, conflicts_with = "expire_after_seconds")]
    pub expires_at: Option<String>,

    /// Optional expiry horizon in seconds after fire_at (must be >= grace_seconds).
    #[arg(long, allow_hyphen_values = true, conflicts_with = "expires_at")]
    pub expire_after_seconds: Option<i64>,

    /// Allow open-session wake even after grace_until (never allows closed resume after grace).
    #[arg(long)]
    pub allow_late_open_wake: bool,

    /// Requested delivery policy (default: wake_if_open on CLI flags).
    #[arg(long, value_enum)]
    pub policy: Option<CliPolicy>,

    /// Optional pinned saved-session harness (requires --host-profile and --session-id).
    #[arg(long, conflicts_with = "consumer_wide")]
    pub harness: Option<String>,

    /// Optional pinned saved-session host_profile (requires --harness and --session-id).
    #[arg(long, conflicts_with = "consumer_wide")]
    pub host_profile: Option<String>,

    /// Optional pinned saved-session session_id (requires --harness and --host-profile).
    #[arg(long, conflicts_with = "consumer_wide")]
    pub session_id: Option<String>,

    /// Explicitly opt out of auto-pinning for a session-bound caller (sets pinned_session_ref: null).
    #[arg(long)]
    pub consumer_wide: bool,

    /// Event kind matching ^[a-z0-9._:-]{1,64}$ (default: reminder on CLI flags).
    #[arg(long)]
    pub kind: Option<String>,

    /// Opaque subject reference, 1..=256 UTF-8 bytes.
    #[arg(long)]
    pub subject_ref: Option<String>,

    /// Short human-readable reminder summary, 1..=512 UTF-8 bytes.
    #[arg(long)]
    pub summary: Option<String>,

    /// Optional JSON object string for payload.details.
    #[arg(long, conflicts_with = "details_stdin")]
    pub details: Option<String>,

    /// Read JSON object for payload.details from stdin (incompatible with --stdin).
    #[arg(long, conflicts_with = "stdin")]
    pub details_stdin: bool,
}

#[derive(Debug, Args)]
pub struct TimerListArgs {
    /// Optional consumer_id filter.
    #[arg(long)]
    pub consumer: Option<String>,

    /// Optional explicit timer state filter (scheduled, fired, canceled, expired).
    #[arg(long, value_enum)]
    pub state: Option<CliTimerState>,

    /// Include settled timers (fired, canceled, expired) when --state is omitted.
    #[arg(long, visible_alias = "all")]
    pub include_settled: bool,

    /// Keyset pagination cursor timestamp from previous response's next_after_fire_at (requires --after-timer-id).
    #[arg(long, requires = "after_timer_id")]
    pub after_fire_at: Option<String>,

    /// Keyset pagination cursor timer_id from previous response's next_after_timer_id (requires --after-fire-at).
    #[arg(long, requires = "after_fire_at")]
    pub after_timer_id: Option<String>,

    /// Maximum reminders to return (1..=100, default: 20).
    #[arg(long, default_value_t = DEFAULT_TIMER_LIST_LIMIT)]
    pub limit: usize,
}

#[derive(Debug, Args)]
pub struct TimerShowArgs {
    /// Optional consumer_id scope check.
    #[arg(long)]
    pub consumer: Option<String>,

    /// Timer ID to inspect.
    pub timer_id: String,
}

#[derive(Debug, Args)]
pub struct TimerCancelArgs {
    /// Expected store_incarnation_id observed from schedule/list/show/snapshot.
    #[arg(long = "expected-store-incarnation")]
    pub expected_store_incarnation: String,

    /// Timer ID to cancel.
    pub timer_id: String,
}

#[derive(Debug, Subcommand)]
pub enum SchedulerCommand {
    /// Run the portable single-profile timer scheduler loop in the foreground (owns scheduler.lock).
    Run {
        /// Maximum wall-clock recheck interval in milliseconds (50..=60000, default: 1000).
        #[arg(long, default_value_t = DEFAULT_POLL_INTERVAL_MS)]
        poll_interval_ms: u64,
        /// Optional maximum runtime in milliseconds before clean exit (useful for bounded tests).
        #[arg(long)]
        max_runtime_ms: Option<u64>,
    },
    /// Start the per-profile scheduler detached in the background and wait until scheduler.lock is held.
    Start {
        /// Maximum wall-clock recheck interval in milliseconds (50..=60000, default: 1000).
        #[arg(long, default_value_t = DEFAULT_POLL_INTERVAL_MS)]
        poll_interval_ms: u64,
    },
    /// Stop the running per-profile scheduler cleanly via SIGTERM.
    Stop,
    /// Run a single synchronous due-timer sweep at the current wall clock and exit.
    Tick,
    /// Inspect scheduler lock state, daemon phase, active timer count, and next deadline (read-only).
    Status,
}

#[derive(Debug, Subcommand)]
pub enum ConfigCommand {
    /// Show the current profile's local caller authority configuration.
    Show,
    /// Register or update a local producer configuration with allowlist and policy ceiling.
    SetProducer {
        /// Local configuration name for this producer (used with --as-producer).
        name: String,
        /// Fixed producer_namespace (cannot start with agent-wake:).
        #[arg(long)]
        namespace: String,
        /// Maximum allowed delivery policy (inbox_only, notify, or wake_if_open).
        #[arg(long, value_enum)]
        policy_ceiling: CliPolicy,
        /// Authorized consumer_id (repeatable).
        #[arg(long = "allow-consumer", required = true)]
        allowed_consumers: Vec<String>,
        /// Explicitly grant read-only access (snapshot/list/show) on allowed consumers (default: false, publish-only per protocol §7.3).
        #[arg(long)]
        allow_read: bool,
    },
    /// Register or update a local bound caller (agent/MCP) configuration.
    SetBoundCaller {
        /// Local configuration name for this bound caller (used with --as-bound-caller).
        name: String,
        /// Bound consumer_id.
        #[arg(long)]
        consumer: String,
        /// Optional fixed producer_namespace for publishes by this bound caller.
        #[arg(long)]
        namespace: Option<String>,
        /// Maximum allowed delivery policy (default: wake_if_open).
        #[arg(long, value_enum, default_value = "wake_if_open")]
        policy_ceiling: CliPolicy,
        /// Optional pinned session harness.
        #[arg(long)]
        harness: Option<String>,
        /// Optional pinned session host_profile.
        #[arg(long)]
        host_profile: Option<String>,
        /// Optional pinned session_id.
        #[arg(long)]
        session_id: Option<String>,
        /// Explicitly allow this bound session caller to mint bounded single-use resume_if_closed timer grants for its own session_ref.
        #[arg(long)]
        allow_resume_grants: bool,
    },
    /// Register or update a local bound harness adapter profile (used with --as-bound-adapter).
    SetBoundAdapter {
        /// Local configuration name for this bound adapter.
        name: String,
        /// Harness name this adapter owns.
        #[arg(long)]
        harness: String,
        /// Optional authorized consumer_id allowlist (repeatable; omit to allow all consumers on this harness).
        #[arg(long = "allow-consumer")]
        allowed_consumers: Vec<String>,
        /// Optional pinned host_profile (requires --session-id).
        #[arg(long)]
        host_profile: Option<String>,
        /// Optional pinned session_id (requires --host-profile).
        #[arg(long)]
        session_id: Option<String>,
    },
    /// Configure an operator-approved D2 draft-blind or headless-owned wake policy for (harness, host_profile, surface_mode).
    SetWakeSurfacePolicy {
        #[arg(long)]
        harness: String,
        #[arg(long)]
        host_profile: String,
        #[arg(long)]
        surface_mode: String,
        /// Explicitly allow interactive wakes on this surface even when draft_detection is false (D2 opt-in).
        #[arg(long)]
        allow_wake_without_draft_guard: bool,
        /// Explicitly allow surface_visibility=headless_owned wakes on this surface.
        #[arg(long)]
        allow_headless_owned: bool,
    },
    /// Configure a trusted local closed-session resume launcher profile in config.json.
    SetResumeLauncher {
        /// Local launcher configuration ID.
        name: String,
        /// Harness name served by this launcher.
        #[arg(long)]
        harness: String,
        /// Optional host_profile filter (omit to match any host_profile for --harness).
        #[arg(long)]
        host_profile: Option<String>,
        /// Launch mode: supervised (default headless single-turn) or detached (interactive terminal surface).
        #[arg(long, default_value = "supervised")]
        mode: String,
        /// Absolute path to the trusted local executable.
        #[arg(long)]
        executable: String,
        /// Fixed argument passed to --executable (repeatable; supports {session_path} and {session_id}).
        #[arg(long = "arg", allow_hyphen_values = true)]
        args: Vec<String>,
        /// Continuous single-writer exclusion mechanism (sqlite_delete_shared_exclusive or flock_continuous).
        #[arg(long, default_value = "sqlite_delete_shared_exclusive")]
        exclusion_mechanism: String,
        /// Lock handoff mode for supervised launches (launcher_held_exclusive or inherited_lock_fd).
        #[arg(long, default_value = "launcher_held_exclusive")]
        handoff_mode: String,
        /// Child stdin handling for supervised launches (null or keep_open).
        #[arg(long, default_value = "null")]
        stdin_mode: String,
        /// Terminal surface adapter for detached mode (rex, tmux, zellij, ghostty, or custom).
        #[arg(long)]
        surface: Option<String>,
        /// Absolute path to the terminal surface executable (required for --surface custom; optional override for others).
        #[arg(long)]
        surface_executable: Option<String>,
        /// Extra static argument passed to the terminal surface executable (repeatable).
        #[arg(long = "surface-arg", allow_hyphen_values = true)]
        surface_args: Vec<String>,
        /// Seconds to wait for a detached interactive session to attach after launching the terminal tab.
        #[arg(long, default_value_t = DEFAULT_RESUME_ATTACH_TIMEOUT_SECONDS)]
        attach_timeout_seconds: u64,
        /// Static operator-configured environment variable in KEY=VALUE form (repeatable).
        #[arg(long = "env")]
        env: Vec<String>,
        /// Maximum seconds to supervise a child (default 120) or wait for a detached surface spawn (default 15).
        #[arg(long)]
        timeout_seconds: Option<u64>,
        /// Maximum launches per hour allowed for this launcher (cost/runaway bound).
        #[arg(long, default_value_t = DEFAULT_RESUME_MAX_LAUNCHES_PER_HOUR)]
        max_launches_per_hour: u32,
        /// Save launcher as disabled (prevents automatic dispatch).
        #[arg(long)]
        disabled: bool,
    },
    /// Remove a local closed-session resume launcher profile from config.json.
    RemoveResumeLauncher {
        /// Local launcher configuration ID to remove.
        name: String,
    },
}

#[derive(Debug, Subcommand)]
pub enum StoreCommand {
    /// Create a consistent online SQLite backup at --to <PATH>.
    Backup {
        #[arg(long)]
        to: PathBuf,
    },
    /// Restore a SQLite backup from --from <PATH> and rotate store_incarnation_id.
    Restore {
        #[arg(long)]
        from: PathBuf,
    },
    /// Prune expired deduplication receipts older than --retention-days (>= 30) while preserving receipts for retained deliveries.
    PruneDedupe {
        #[arg(long, default_value_t = MIN_DEDUPE_RETENTION_DAYS)]
        retention_days: i64,
        /// Also compact already-ACKed deliveries older than --retention-days without regressing cursors.
        #[arg(long)]
        compact_acked_deliveries: bool,
    },
}

/// Parses CLI arguments from `std::env::args_os()` and executes the requested command.
/// Exit codes: `0` on success (including `--help`/`--version`), `1` on any argument or runtime error.
/// Under `--json` or `wire`, argument parse errors emit a canonical v1 JSON error object on stdout.
pub fn run_from_env() -> ExitCode {
    let raw_args: Vec<std::ffi::OsString> = std::env::args_os().collect();
    match Cli::try_parse_from(&raw_args) {
        Ok(cli) => run(cli),
        Err(clap_err) => {
            use clap::error::ErrorKind;
            if matches!(
                clap_err.kind(),
                ErrorKind::DisplayHelp | ErrorKind::DisplayVersion
            ) {
                let _ = clap_err.print();
                return ExitCode::SUCCESS;
            }
            let wants_json = raw_args_want_json(&raw_args);
            if wants_json {
                let msg = clap_err.to_string().trim().to_string();
                let api_err = ApiError::new(ErrorCode::InvalidPayload, msg);
                println!("{}", api_err.to_wire_response());
                eprintln!(
                    "error [{}]: {}",
                    api_err.code,
                    sanitize_for_display(&api_err.message)
                );
            } else {
                let _ = clap_err.print();
            }
            ExitCode::from(1)
        }
    }
}

fn raw_args_want_json(raw_args: &[std::ffi::OsString]) -> bool {
    let mut wants_json = false;
    let mut skip_value = false;
    let mut seen_subcommand = false;
    for arg in raw_args.iter().skip(1) {
        if skip_value {
            skip_value = false;
            continue;
        }
        if arg == "--" {
            break;
        }
        let Some(s) = arg.to_str() else {
            if !seen_subcommand {
                seen_subcommand = true;
            }
            continue;
        };
        if s == "--json" {
            wants_json = true;
            continue;
        }
        if !seen_subcommand {
            if matches!(
                s,
                "--state-dir"
                    | "--profile"
                    | "--config"
                    | "--as-producer"
                    | "--as-bound-caller"
                    | "--as-bound-adapter"
                    | "--as-bound-consumer"
                    | "--bound-harness"
                    | "--bound-host-profile"
                    | "--bound-session-id"
            ) {
                skip_value = true;
                continue;
            }
            if s.starts_with('-') {
                continue;
            }
            seen_subcommand = true;
            if s == "mcp" {
                // MCP stdio stdout must remain strictly JSON-RPC 2.0 protocol-only.
                return false;
            }
            if s == "wire" {
                wants_json = true;
            }
        }
    }
    wants_json
}

pub fn run(cli: Cli) -> ExitCode {
    if matches!(cli.command, Command::Wire) {
        return run_wire(cli);
    }
    if matches!(cli.command, Command::Mcp) {
        return run_mcp(cli);
    }

    let json_mode = cli.json;
    match execute(cli) {
        Ok(output) => {
            if json_mode {
                println!("{}", output.json);
            } else {
                print!("{}", output.human);
            }
            ExitCode::SUCCESS
        }
        Err(err) => {
            if json_mode {
                println!("{}", err.to_wire_response());
            }
            eprintln!(
                "error [{}]: {}",
                err.code,
                sanitize_for_display(&err.message)
            );
            ExitCode::from(1)
        }
    }
}

fn run_wire(cli: Cli) -> ExitCode {
    let mut paths = match ProfilePaths::resolve(cli.state_dir.as_deref(), &cli.profile) {
        Ok(p) => p,
        Err(err) => {
            println!("{}", err.to_wire_response());
            eprintln!(
                "error [{}]: {}",
                err.code,
                sanitize_for_display(&err.message)
            );
            return ExitCode::from(1);
        }
    };
    if let Some(cfg_path) = &cli.config {
        paths.config_path = cfg_path.clone();
    }
    let caller = match resolve_caller(&cli.caller, &paths, cli.config.as_deref()) {
        Ok(c) => c,
        Err(err) => {
            println!("{}", err.to_wire_response());
            eprintln!(
                "error [{}]: {}",
                err.code,
                sanitize_for_display(&err.message)
            );
            return ExitCode::from(1);
        }
    };
    let raw = match read_stdin_bounded(MAX_REQUEST_BYTES + 1) {
        Ok(b) => b,
        Err(err) => {
            println!("{}", err.to_wire_response());
            eprintln!(
                "error [{}]: {}",
                err.code,
                sanitize_for_display(&err.message)
            );
            return ExitCode::from(1);
        }
    };
    let (resp, ok) = wire::dispatch_cli_direct_bytes(&raw, &paths, &caller, Utc::now());
    println!("{}", resp);
    if ok {
        ExitCode::SUCCESS
    } else {
        if let Some(msg) = resp
            .get("error")
            .and_then(|e| e.get("message"))
            .and_then(|m| m.as_str())
        {
            let code = resp
                .get("error")
                .and_then(|e| e.get("code"))
                .and_then(|c| c.as_str())
                .unwrap_or("error");
            eprintln!("error [{}]: {}", code, sanitize_for_display(msg));
        }
        ExitCode::from(1)
    }
}

fn run_mcp(cli: Cli) -> ExitCode {
    // Stdout is strictly reserved for newline-delimited JSON-RPC 2.0 MCP frames.
    // All startup and transport diagnostics go exclusively to stderr.
    let mut paths = match ProfilePaths::resolve(cli.state_dir.as_deref(), &cli.profile) {
        Ok(p) => p,
        Err(err) => {
            eprintln!(
                "error [{}]: {}",
                err.code,
                sanitize_for_display(&err.message)
            );
            return ExitCode::from(1);
        }
    };
    if let Some(cfg_path) = &cli.config {
        paths.config_path = cfg_path.clone();
    }
    if cli.caller.as_producer.is_some() {
        let err = ApiError::new(
            ErrorCode::UnboundCaller,
            "MCP server cannot run as a registered producer (--as-producer); pass --as-bound-caller <name> or --as-bound-consumer <consumer_id>.",
        );
        eprintln!(
            "error [{}]: {}",
            err.code,
            sanitize_for_display(&err.message)
        );
        return ExitCode::from(1);
    }
    let caller = match resolve_caller(&cli.caller, &paths, cli.config.as_deref()) {
        Ok(c) => c,
        Err(err) => {
            eprintln!(
                "error [{}]: {}",
                err.code,
                sanitize_for_display(&err.message)
            );
            return ExitCode::from(1);
        }
    };
    let mut server = match McpServer::new(paths, caller, McpCapabilities::portable()) {
        Ok(s) => s,
        Err(err) => {
            eprintln!(
                "error [{}]: {}",
                err.code,
                sanitize_for_display(&err.message)
            );
            return ExitCode::from(1);
        }
    };
    let stdin = io::stdin();
    let stdout = io::stdout();
    if let Err(err) = server.serve_stdio(stdin.lock(), stdout.lock()) {
        eprintln!(
            "error [service_unavailable]: MCP stdio transport error: {}",
            sanitize_for_display(&err.to_string())
        );
        return ExitCode::from(1);
    }
    ExitCode::SUCCESS
}

struct CmdOutput {
    json: Value,
    human: String,
}

fn execute(cli: Cli) -> Result<CmdOutput> {
    let mut paths = ProfilePaths::resolve(cli.state_dir.as_deref(), &cli.profile)?;
    if let Some(cfg_path) = &cli.config {
        paths.config_path = cfg_path.clone();
    }
    let caller = resolve_caller(&cli.caller, &paths, cli.config.as_deref())?;
    let now = Utc::now();

    match cli.command {
        Command::Init => {
            require_operator(&caller, "init")?;
            let res = store::init_store(&paths, now)?;
            let json = serde_json::json!({
                "protocol_version": PROTOCOL_VERSION,
                "ok": true,
                "wake_profile": paths.wake_profile,
                "state_dir": paths.profile_dir.display().to_string(),
                "store_incarnation_id": res.store_incarnation_id,
                "dedupe_retained_since": res.dedupe_retained_since,
                "created": res.created,
            });
            let human = format!(
                "Initialized profile '{}' ({})\n  state_dir: {}\n  store_incarnation_id: {}\n  dedupe_retained_since: {}\n",
                paths.wake_profile,
                if res.created { "created" } else { "existing" },
                paths.profile_dir.display(),
                res.store_incarnation_id,
                res.dedupe_retained_since
            );
            Ok(CmdOutput { json, human })
        }
        Command::Status { check } => {
            let resp = store::status_with_check(&paths, &caller, check)?;
            let json = serde_json::to_value(&resp).map_err(ser_err)?;
            let mut human = format!(
                "Profile: {}\nStore health: {}\nDaemon phase: {}\n",
                resp.wake_profile, resp.store_health, resp.daemon_phase
            );
            if let Some(ms) = resp.retry_after_ms {
                human.push_str(&format!("Retry after: {} ms\n", ms));
            }
            if let Some(dir) = &resp.state_dir {
                human.push_str(&format!("State dir: {}\n", dir));
            }
            if let Some(Some(inc)) = &resp.store_incarnation_id {
                human.push_str(&format!("Store incarnation: {}\n", inc));
            }
            if let Some(Some(floor)) = &resp.dedupe_retained_since {
                human.push_str(&format!("Dedupe retained since: {}\n", floor));
            }
            if let Some(integrity) = &resp.integrity_check {
                human.push_str(&format!("Integrity check: {}\n", integrity));
            }
            if let (Some(total), Some(unread)) = (resp.total_deliveries, resp.total_unread) {
                human.push_str(&format!(
                    "Deliveries: {} total, {} unread (active timers: {})\n",
                    total,
                    unread,
                    resp.active_timers.unwrap_or(0)
                ));
            }
            Ok(CmdOutput { json, human })
        }
        Command::Events { command } => match command {
            EventsCommand::Publish(args) => {
                let input = build_publish_input(args, &paths.wake_profile)?;
                let resp = store::publish(&paths, &caller, &input, now)?;
                let json = serde_json::to_value(&resp).map_err(ser_err)?;
                let mut human = format!(
                    "Published delivery #{} ({})\n  store_incarnation_id: {}\n  producer: {}\n  policy: requested={}, effective={}\n  canonical_sha256: {}\n  duplicate: {}\n",
                    resp.delivery_id,
                    resp.event_id,
                    resp.store_incarnation_id,
                    sanitize_for_display(&resp.producer_namespace),
                    resp.requested_policy,
                    resp.effective_policy,
                    resp.canonical_sha256,
                    resp.duplicate,
                );
                if let Some(qr) = &resp.quarantine_reason {
                    human.push_str(&format!(
                        "  quarantine_reason: {}\n",
                        sanitize_for_display(qr)
                    ));
                }
                Ok(CmdOutput { json, human })
            }
            EventsCommand::Snapshot(args) => {
                let consumer = resolve_consumer_arg(args.consumer.as_deref(), &caller)?;
                let resp = store::snapshot(&paths, &caller, &consumer, args.after_cursor)?;
                let json = serde_json::to_value(&resp).map_err(ser_err)?;
                let human = if resp.store_health == StoreHealth::Updating {
                    format!(
                        "Store updating (daemon_phase: {}, retry_after_ms: {})\n",
                        resp.daemon_phase,
                        resp.retry_after_ms.unwrap_or(500)
                    )
                } else {
                    format!(
                        "Consumer: {}\nStore health: {} (daemon_phase: {})\nStore incarnation: {}\nCursor: {}\nUnread: {} (new: {})\nActive timers: {}\n",
                        sanitize_for_display(&consumer),
                        resp.store_health,
                        resp.daemon_phase,
                        resp.store_incarnation_id
                            .as_ref()
                            .and_then(|o| o.as_deref())
                            .unwrap_or("<uninitialized>"),
                        resp.cursor.unwrap_or(0),
                        resp.unread_count.unwrap_or(0),
                        resp.new_unread_count.unwrap_or(0),
                        resp.active_timers.unwrap_or(0),
                    )
                };
                Ok(CmdOutput { json, human })
            }
            EventsCommand::List(args) => {
                let consumer = resolve_consumer_arg(args.consumer.as_deref(), &caller)?;
                let query = InboxQuery {
                    consumer_id: consumer.clone(),
                    after_cursor: args.after_cursor,
                    up_to_cursor: args.up_to_cursor,
                    limit: args.limit,
                    include_acked: args.include_acked,
                };
                let resp = store::inbox(&paths, &caller, &query)?;
                let json = serde_json::to_value(&resp).map_err(ser_err)?;
                let mut human = String::new();
                if resp.store_health == Some(StoreHealth::Updating) {
                    human.push_str(&format!(
                        "Store updating (retry_after_ms: {})\n",
                        resp.retry_after_ms.unwrap_or(500)
                    ));
                } else {
                    let deliveries = resp.deliveries.as_deref().unwrap_or(&[]);
                    let inc = resp
                        .store_incarnation_id
                        .as_ref()
                        .and_then(|o| o.as_deref())
                        .unwrap_or("<uninitialized>");
                    human.push_str(&format!(
                        "Consumer: {} (store_incarnation_id: {}, cursor: {}, items: {}, has_more: {})\n",
                        sanitize_for_display(&consumer),
                        inc,
                        resp.cursor.unwrap_or(0),
                        deliveries.len(),
                        resp.has_more.unwrap_or(false)
                    ));
                    for d in deliveries {
                        let ack_state = if d.acked_at.is_some() {
                            "acked"
                        } else {
                            "unread"
                        };
                        human.push_str(&format!(
                            "  #{} [{}] {} ({}) policy={} wake={} subject={} — {}\n",
                            d.delivery_id,
                            ack_state,
                            sanitize_for_display(&d.kind),
                            sanitize_for_display(&d.producer_namespace),
                            d.effective_policy,
                            d.wake_status,
                            sanitize_for_display(&d.subject_ref),
                            sanitize_for_display(&d.summary),
                        ));
                    }
                }
                Ok(CmdOutput { json, human })
            }
            EventsCommand::Show(args) => {
                let consumer = resolve_consumer_arg(args.consumer.as_deref(), &caller)?;
                let resp = store::show(&paths, &caller, &consumer, args.delivery_id)?;
                let json = serde_json::to_value(&resp).map_err(ser_err)?;
                let human = if resp.store_health == Some(StoreHealth::Updating) {
                    format!(
                        "Store updating (retry_after_ms: {})\n",
                        resp.retry_after_ms.unwrap_or(500)
                    )
                } else {
                    let d = resp.delivery.as_ref().ok_or_else(|| {
                        ApiError::new(
                            ErrorCode::CorruptStore,
                            "Show response missing delivery payload.",
                        )
                    })?;
                    let inc = resp.store_incarnation_id.as_deref().unwrap_or("");
                    let details_pretty =
                        serde_json::to_string_pretty(&d.details).map_err(ser_err)?;
                    format!(
                        "Delivery #{} ({})\n  store_incarnation_id: {}\n  consumer_id: {}\n  producer_namespace: {}\n  policy: requested={}, effective={}\n  target_kind: {}\n  wake_status: {}\n  acked_at: {}\n  --- untrusted event data ---\n  kind: {}\n  occurred_at: {}\n  subject_ref: {}\n  summary: {}\n  details: {}\n",
                        d.delivery_id,
                        d.event_id,
                        inc,
                        sanitize_for_display(&d.consumer_id),
                        sanitize_for_display(&d.producer_namespace),
                        d.requested_policy,
                        d.effective_policy,
                        d.target_kind.as_str(),
                        d.wake_status,
                        d.acked_at.as_deref().unwrap_or("<unread>"),
                        sanitize_for_display(&d.kind),
                        sanitize_for_display(&d.occurred_at),
                        sanitize_for_display(&d.subject_ref),
                        sanitize_for_display(&d.summary),
                        sanitize_for_display(&details_pretty),
                    )
                };
                Ok(CmdOutput { json, human })
            }
            EventsCommand::Ack(args) => {
                let consumer = resolve_consumer_arg(args.consumer.as_deref(), &caller)?;
                if args.all {
                    execute_ack_all(&paths, &caller, &consumer, &args, now)
                } else {
                    let expected = args.expected_store_incarnation.as_deref().ok_or_else(|| {
                        ApiError::new(
                            ErrorCode::InvalidPayload,
                            "events ack requires --expected-store-incarnation <store_incarnation_id>.",
                        )
                    })?;
                    let resp = store::ack(
                        &paths,
                        &caller,
                        expected,
                        &consumer,
                        &args.delivery_ids,
                        now,
                    )?;
                    let json = serde_json::to_value(&resp).map_err(ser_err)?;
                    let human = format!(
                        "ACK result for '{}' (store_incarnation_id: {})\n  acknowledged: {:?}\n  already_acked: {:?}\n  not_found: {:?}\n",
                        sanitize_for_display(&consumer),
                        resp.store_incarnation_id,
                        resp.acknowledged,
                        resp.already_acked,
                        resp.not_found,
                    );
                    Ok(CmdOutput { json, human })
                }
            }
        },
        Command::Timers { command } => match command {
            TimersCommand::Schedule(args) => {
                let input = build_timer_schedule_input(*args, &caller, &paths.wake_profile)?;
                let resp = timers::schedule(&paths, &caller, &input, now)?;
                let json = serde_json::to_value(&resp).map_err(ser_err)?;
                let mut human = format!(
                    "Scheduled reminder {} (occurrence: {}, request_id: {})\n  store_incarnation_id: {}\n  consumer_id: {}\n  policy: {}\n  fire_at: {}\n  grace_until: {} ({}s)\n  expires_at: {}\n  state: {}\n  duplicate: {}\n",
                    resp.timer_id,
                    resp.occurrence_id,
                    sanitize_for_display(&input.request_id),
                    resp.store_incarnation_id,
                    sanitize_for_display(&resp.consumer_id),
                    resp.requested_policy,
                    resp.fire_at,
                    resp.grace_until,
                    resp.grace_seconds,
                    resp.expires_at.as_deref().unwrap_or("<none>"),
                    resp.state,
                    resp.duplicate,
                );
                if let Some(sr) = &resp.pinned_session_ref {
                    human.push_str(&format!(
                        "  pinned_session_ref: {}/{}/{}\n",
                        sanitize_for_display(&sr.harness),
                        sanitize_for_display(&sr.host_profile),
                        sanitize_for_display(&sr.session_id),
                    ));
                }
                if let Some(rg) = &resp.resume_grant_id {
                    human.push_str(&format!("  resume_grant_id: {}\n", rg));
                }
                Ok(CmdOutput { json, human })
            }
            TimersCommand::List(args) => {
                let query = TimerListQuery {
                    consumer_id: args.consumer.clone(),
                    state: args.state.map(Into::into),
                    include_settled: args.include_settled,
                    after_fire_at: args.after_fire_at.clone(),
                    after_timer_id: args.after_timer_id.clone(),
                    limit: args.limit,
                };
                let resp = timers::list(&paths, &caller, &query)?;
                let json = serde_json::to_value(&resp).map_err(ser_err)?;
                let mut human = String::new();
                if resp.store_health == Some(StoreHealth::Updating) {
                    human.push_str(&format!(
                        "Store updating (retry_after_ms: {})\n",
                        resp.retry_after_ms.unwrap_or(500)
                    ));
                } else {
                    let list = resp.timers.as_deref().unwrap_or(&[]);
                    let inc = resp
                        .store_incarnation_id
                        .as_ref()
                        .and_then(|o| o.as_deref())
                        .unwrap_or("<uninitialized>");
                    human.push_str(&format!(
                        "Timers (store_incarnation_id: {}, items: {}, has_more: {})\n",
                        inc,
                        list.len(),
                        resp.has_more.unwrap_or(false),
                    ));
                    for t in list {
                        human.push_str(&format!(
                            "  {} [{}] fire_at={} consumer={} policy={} subject={} — {}\n",
                            t.timer_id,
                            t.state,
                            t.fire_at,
                            sanitize_for_display(&t.consumer_id),
                            t.requested_policy,
                            sanitize_for_display(&t.subject_ref),
                            sanitize_for_display(&t.summary),
                        ));
                    }
                }
                Ok(CmdOutput { json, human })
            }
            TimersCommand::Show(args) => {
                let resp = timers::show(&paths, &caller, &args.timer_id, args.consumer.as_deref())?;
                let json = serde_json::to_value(&resp).map_err(ser_err)?;
                let human = if resp.store_health == Some(StoreHealth::Updating) {
                    format!(
                        "Store updating (retry_after_ms: {})\n",
                        resp.retry_after_ms.unwrap_or(500)
                    )
                } else {
                    let t = resp.timer.as_ref().ok_or_else(|| {
                        ApiError::new(
                            ErrorCode::CorruptStore,
                            "Timer show response missing timer payload.",
                        )
                    })?;
                    let inc = resp.store_incarnation_id.as_deref().unwrap_or("");
                    let details_pretty =
                        serde_json::to_string_pretty(&t.details).map_err(ser_err)?;
                    format!(
                        "Timer {} (occurrence: {})\n  store_incarnation_id: {}\n  consumer_id: {}\n  target_kind: {}\n  policy: {}\n  state: {}\n  fire_at: {}\n  grace_until: {} ({}s)\n  expires_at: {}\n  delivery_id: {}\n  resume_grant_id: {}\n  --- untrusted reminder payload ---\n  kind: {}\n  subject_ref: {}\n  summary: {}\n  details: {}\n",
                        t.timer_id,
                        t.occurrence_id,
                        inc,
                        sanitize_for_display(&t.consumer_id),
                        t.target_kind.as_str(),
                        t.requested_policy,
                        t.state,
                        t.fire_at,
                        t.grace_until,
                        t.grace_seconds,
                        t.expires_at.as_deref().unwrap_or("<none>"),
                        t.delivery_id
                            .map(|id| id.to_string())
                            .unwrap_or_else(|| "<none>".to_string()),
                        t.resume_grant_id.as_deref().unwrap_or("<none>"),
                        sanitize_for_display(&t.kind),
                        sanitize_for_display(&t.subject_ref),
                        sanitize_for_display(&t.summary),
                        sanitize_for_display(&details_pretty),
                    )
                };
                Ok(CmdOutput { json, human })
            }
            TimersCommand::Cancel(args) => {
                let resp = timers::cancel(
                    &paths,
                    &caller,
                    &args.expected_store_incarnation,
                    &args.timer_id,
                    now,
                )?;
                let json = serde_json::to_value(&resp).map_err(ser_err)?;
                let human = format!(
                    "Canceled timer {} (occurrence: {})\n  store_incarnation_id: {}\n  state: {}\n  settled_at: {}\n",
                    resp.timer_id,
                    resp.occurrence_id,
                    resp.store_incarnation_id,
                    resp.state,
                    resp.settled_at,
                );
                Ok(CmdOutput { json, human })
            }
        },
        Command::Scheduler { command } => match command {
            SchedulerCommand::Status => {
                let resp = scheduler::status(&paths)?;
                let json = serde_json::to_value(&resp).map_err(ser_err)?;
                let mut human = format!(
                    "Scheduler for profile '{}'\n  daemon_phase: {}\n  lock_held: {}\n  active_timers: {}\n",
                    resp.wake_profile, resp.daemon_phase, resp.lock_held, resp.active_timers,
                );
                if let Some(pid) = resp.pid {
                    human.push_str(&format!("  pid: {}\n", pid));
                }
                if let Some(next) = &resp.next_fire_at {
                    human.push_str(&format!("  next_fire_at: {}\n", next));
                }
                Ok(CmdOutput { json, human })
            }
            SchedulerCommand::Tick => {
                require_operator(&caller, "scheduler tick")?;
                let resp = scheduler::tick_due_timers(&paths, now)?;
                let json = serde_json::to_value(&resp).map_err(ser_err)?;
                let human = format!(
                    "Scheduler tick at {}: fired={}, expired={}, grants_revoked={}\n",
                    resp.observed_at,
                    resp.fired.len(),
                    resp.expired.len(),
                    resp.grants_revoked,
                );
                Ok(CmdOutput { json, human })
            }
            SchedulerCommand::Run {
                poll_interval_ms,
                max_runtime_ms,
            } => {
                require_operator(&caller, "scheduler run")?;
                scheduler::close_inherited_fds_from(3);
                scheduler::run_foreground(
                    &paths,
                    RunOptions {
                        poll_interval_ms,
                        max_runtime_ms,
                    },
                )?;
                let json = serde_json::json!({
                    "protocol_version": PROTOCOL_VERSION,
                    "ok": true,
                    "wake_profile": paths.wake_profile,
                    "daemon_phase": "offline",
                });
                let human = format!(
                    "Scheduler stopped cleanly for profile '{}'.\n",
                    paths.wake_profile
                );
                Ok(CmdOutput { json, human })
            }
            SchedulerCommand::Start { poll_interval_ms } => {
                require_operator(&caller, "scheduler start")?;
                let resp = scheduler::start_background(&paths, poll_interval_ms)?;
                let json = serde_json::to_value(&resp).map_err(ser_err)?;
                let human = format!(
                    "Started scheduler for profile '{}' (pid: {}, daemon_phase: {})\n",
                    resp.wake_profile, resp.pid, resp.daemon_phase,
                );
                Ok(CmdOutput { json, human })
            }
            SchedulerCommand::Stop => {
                require_operator(&caller, "scheduler stop")?;
                let resp = scheduler::stop_background(&paths)?;
                let json = serde_json::to_value(&resp).map_err(ser_err)?;
                let human = if resp.stopped {
                    format!(
                        "Stopped scheduler for profile '{}' (pid: {})\n",
                        resp.wake_profile,
                        resp.pid.unwrap_or(0)
                    )
                } else {
                    format!(
                        "Scheduler was not running for profile '{}'.\n",
                        resp.wake_profile
                    )
                };
                Ok(CmdOutput { json, human })
            }
        },
        Command::Config { command } => {
            require_operator(&caller, "config")?;
            let config_path = cli.config.unwrap_or_else(|| paths.config_path.clone());
            match command {
                ConfigCommand::Show => {
                    let cfg = ProfileConfig::load_optional(&config_path)?;
                    let json = serde_json::json!({
                        "protocol_version": PROTOCOL_VERSION,
                        "ok": true,
                        "config_path": config_path.display().to_string(),
                        "config": cfg,
                    });
                    let pretty = serde_json::to_string_pretty(&cfg).map_err(ser_err)?;
                    let human = format!("Config ({}):\n{}\n", config_path.display(), pretty);
                    Ok(CmdOutput { json, human })
                }
                ConfigCommand::SetProducer {
                    name,
                    namespace,
                    policy_ceiling,
                    allowed_consumers,
                    allow_read,
                } => {
                    let mut cfg = ProfileConfig::load_optional(&config_path)?;
                    cfg.producers.insert(
                        name.clone(),
                        RegisteredProducerConfig {
                            producer_namespace: namespace,
                            policy_ceiling: policy_ceiling.into(),
                            allowed_consumers,
                            allow_read,
                        },
                    );
                    let mut save_paths = paths.clone();
                    save_paths.config_path = config_path.clone();
                    cfg.save_private(&save_paths)?;
                    let json = serde_json::json!({
                        "protocol_version": PROTOCOL_VERSION,
                        "ok": true,
                        "producer": name,
                        "config_path": config_path.display().to_string(),
                    });
                    let human = format!(
                        "Saved registered producer '{}' to {}\n",
                        sanitize_for_display(&name),
                        config_path.display()
                    );
                    Ok(CmdOutput { json, human })
                }
                ConfigCommand::SetBoundCaller {
                    name,
                    consumer,
                    namespace,
                    policy_ceiling,
                    harness,
                    host_profile,
                    session_id,
                    allow_resume_grants,
                } => {
                    let session_ref =
                        parse_optional_session_ref(harness, host_profile, session_id)?;
                    let mut cfg = ProfileConfig::load_optional(&config_path)?;
                    cfg.bound_callers.insert(
                        name.clone(),
                        BoundCallerConfig {
                            consumer_id: consumer,
                            producer_namespace: namespace,
                            policy_ceiling: policy_ceiling.into(),
                            session_ref,
                            allow_resume_grants,
                        },
                    );
                    let mut save_paths = paths.clone();
                    save_paths.config_path = config_path.clone();
                    cfg.save_private(&save_paths)?;
                    let json = serde_json::json!({
                        "protocol_version": PROTOCOL_VERSION,
                        "ok": true,
                        "bound_caller": name,
                        "config_path": config_path.display().to_string(),
                    });
                    let human = format!(
                        "Saved bound caller '{}' to {}\n",
                        sanitize_for_display(&name),
                        config_path.display()
                    );
                    Ok(CmdOutput { json, human })
                }
                ConfigCommand::SetBoundAdapter {
                    name,
                    harness,
                    allowed_consumers,
                    host_profile,
                    session_id,
                } => {
                    let session_ref = match (host_profile, session_id) {
                        (None, None) => None,
                        (Some(hp), Some(sid)) => Some(SessionRef {
                            harness: harness.clone(),
                            host_profile: hp,
                            session_id: sid,
                        }),
                        _ => {
                            return Err(ApiError::new(
                                ErrorCode::InvalidPayload,
                                "Bound adapter session pinning requires both --host-profile and --session-id.",
                            ));
                        }
                    };
                    let allowed = if allowed_consumers.is_empty() {
                        None
                    } else {
                        Some(allowed_consumers)
                    };
                    let mut cfg = ProfileConfig::load_optional(&config_path)?;
                    cfg.bound_adapters.insert(
                        name.clone(),
                        BoundAdapterConfig {
                            harness,
                            allowed_consumers: allowed,
                            session_ref,
                        },
                    );
                    let mut save_paths = paths.clone();
                    save_paths.config_path = config_path.clone();
                    cfg.save_private(&save_paths)?;
                    let json = serde_json::json!({
                        "protocol_version": PROTOCOL_VERSION,
                        "ok": true,
                        "bound_adapter": name,
                        "config_path": config_path.display().to_string(),
                    });
                    let human = format!(
                        "Saved bound adapter '{}' to {}\n",
                        sanitize_for_display(&name),
                        config_path.display()
                    );
                    Ok(CmdOutput { json, human })
                }
                ConfigCommand::SetWakeSurfacePolicy {
                    harness,
                    host_profile,
                    surface_mode,
                    allow_wake_without_draft_guard,
                    allow_headless_owned,
                } => {
                    let mut cfg = ProfileConfig::load_optional(&config_path)?;
                    cfg.wake_surface_policies.retain(|p| {
                        !(p.harness == harness
                            && p.host_profile == host_profile
                            && p.surface_mode == surface_mode)
                    });
                    cfg.wake_surface_policies.push(WakeSurfacePolicyConfig {
                        harness: harness.clone(),
                        host_profile: host_profile.clone(),
                        surface_mode: surface_mode.clone(),
                        allow_wake_without_draft_guard,
                        allow_headless_owned,
                    });
                    let mut save_paths = paths.clone();
                    save_paths.config_path = config_path.clone();
                    cfg.save_private(&save_paths)?;
                    let json = serde_json::json!({
                        "protocol_version": PROTOCOL_VERSION,
                        "ok": true,
                        "harness": harness,
                        "host_profile": host_profile,
                        "surface_mode": surface_mode,
                        "allow_wake_without_draft_guard": allow_wake_without_draft_guard,
                        "allow_headless_owned": allow_headless_owned,
                        "config_path": config_path.display().to_string(),
                    });
                    let human = format!(
                        "Saved wake surface policy ({}/{}/{}) to {}\n",
                        sanitize_for_display(&harness),
                        sanitize_for_display(&host_profile),
                        sanitize_for_display(&surface_mode),
                        config_path.display()
                    );
                    Ok(CmdOutput { json, human })
                }
                ConfigCommand::SetResumeLauncher {
                    name,
                    harness,
                    host_profile,
                    mode,
                    executable,
                    args,
                    exclusion_mechanism,
                    handoff_mode,
                    stdin_mode,
                    surface,
                    surface_executable,
                    surface_args,
                    attach_timeout_seconds,
                    env,
                    timeout_seconds,
                    max_launches_per_hour,
                    disabled,
                } => {
                    let mut parsed_env = std::collections::BTreeMap::new();
                    for item in env {
                        let Some((k, v)) = item.split_once('=') else {
                            return Err(ApiError::new(
                                ErrorCode::InvalidPayload,
                                format!(
                                    "Invalid --env value '{}'; expected KEY=VALUE.",
                                    sanitize_for_display(&item)
                                ),
                            ));
                        };
                        parsed_env.insert(k.to_string(), v.to_string());
                    }
                    let parsed_mode = ResumeLaunchMode::from_str(&mode)?;
                    let parsed_surface = match surface {
                        Some(s) => Some(TerminalSurfaceKind::from_str(&s)?),
                        None => None,
                    };
                    let effective_timeout_seconds = timeout_seconds.unwrap_or(match parsed_mode {
                        ResumeLaunchMode::Supervised => DEFAULT_RESUME_LAUNCHER_TIMEOUT_SECONDS,
                        ResumeLaunchMode::Detached => {
                            DEFAULT_DETACHED_SURFACE_SPAWN_TIMEOUT_SECONDS
                        }
                    });
                    let launcher_cfg = ResumeLauncherConfig {
                        enabled: !disabled,
                        harness: harness.clone(),
                        host_profile: host_profile.clone(),
                        mode: parsed_mode,
                        executable: executable.clone(),
                        args,
                        exclusion_mechanism: ExclusionMechanism::from_str(&exclusion_mechanism)?,
                        handoff_mode: LockHandoffMode::from_str(&handoff_mode)?,
                        stdin_mode: LauncherStdinMode::from_str(&stdin_mode)?,
                        surface: parsed_surface,
                        surface_executable: surface_executable.clone(),
                        surface_args,
                        attach_timeout_seconds,
                        env: parsed_env,
                        timeout_seconds: effective_timeout_seconds,
                        max_launches_per_hour,
                    };
                    let mut cfg = ProfileConfig::load_optional(&config_path)?;
                    cfg.resume_launchers.insert(name.clone(), launcher_cfg);
                    let mut save_paths = paths.clone();
                    save_paths.config_path = config_path.clone();
                    cfg.save_private(&save_paths)?;
                    let json = serde_json::json!({
                        "protocol_version": PROTOCOL_VERSION,
                        "ok": true,
                        "resume_launcher": name,
                        "enabled": !disabled,
                        "harness": harness,
                        "host_profile": host_profile,
                        "mode": parsed_mode.as_str(),
                        "surface": parsed_surface.map(|s| s.as_str()),
                        "surface_executable": surface_executable,
                        "attach_timeout_seconds": attach_timeout_seconds,
                        "executable": executable,
                        "config_path": config_path.display().to_string(),
                    });
                    let human = format!(
                        "Saved resume launcher '{}' (harness={}, mode={}, surface={}, enabled={}) to {}\n",
                        sanitize_for_display(&name),
                        sanitize_for_display(&harness),
                        parsed_mode,
                        parsed_surface.map(|s| s.as_str()).unwrap_or("-"),
                        !disabled,
                        config_path.display()
                    );
                    Ok(CmdOutput { json, human })
                }
                ConfigCommand::RemoveResumeLauncher { name } => {
                    let mut cfg = ProfileConfig::load_optional(&config_path)?;
                    let removed = cfg.resume_launchers.remove(&name).is_some();
                    let mut save_paths = paths.clone();
                    save_paths.config_path = config_path.clone();
                    cfg.save_private(&save_paths)?;
                    let json = serde_json::json!({
                        "protocol_version": PROTOCOL_VERSION,
                        "ok": true,
                        "resume_launcher": name,
                        "removed": removed,
                        "config_path": config_path.display().to_string(),
                    });
                    let human = format!(
                        "{} resume launcher '{}' in {}\n",
                        if removed { "Removed" } else { "No" },
                        sanitize_for_display(&name),
                        config_path.display()
                    );
                    Ok(CmdOutput { json, human })
                }
            }
        }
        Command::Store { command } => {
            require_operator(&caller, "store maintenance")?;
            match command {
                StoreCommand::Backup { to } => {
                    let inc = store::backup_store(&paths, &to)?;
                    let json = serde_json::json!({
                        "protocol_version": PROTOCOL_VERSION,
                        "ok": true,
                        "backup_path": to.display().to_string(),
                        "source_store_incarnation_id": inc,
                    });
                    let human = format!(
                        "Backed up store (incarnation: {}) to {}\n",
                        inc,
                        to.display()
                    );
                    Ok(CmdOutput { json, human })
                }
                StoreCommand::Restore { from } => {
                    let res = store::restore_store(&paths, &from)?;
                    let json = serde_json::json!({
                        "protocol_version": PROTOCOL_VERSION,
                        "ok": true,
                        "previous_store_incarnation_id": res.previous_store_incarnation_id,
                        "store_incarnation_id": res.store_incarnation_id,
                    });
                    let human = format!(
                        "Restored store from {} with rotated store_incarnation_id: {}\n",
                        from.display(),
                        res.store_incarnation_id
                    );
                    Ok(CmdOutput { json, human })
                }
                StoreCommand::PruneDedupe {
                    retention_days,
                    compact_acked_deliveries,
                } => {
                    let res =
                        store::prune_dedupe(&paths, retention_days, compact_acked_deliveries, now)?;
                    let json = serde_json::json!({
                        "protocol_version": PROTOCOL_VERSION,
                        "ok": true,
                        "store_incarnation_id": res.store_incarnation_id,
                        "deliveries_compacted": res.deliveries_compacted,
                        "receipts_pruned": res.receipts_pruned,
                        "dedupe_retained_since": res.dedupe_retained_since,
                    });
                    let human = format!(
                        "Pruned store {}: compacted {} deliveries, pruned {} receipts, dedupe_retained_since={}\n",
                        res.store_incarnation_id,
                        res.deliveries_compacted,
                        res.receipts_pruned,
                        res.dedupe_retained_since,
                    );
                    Ok(CmdOutput { json, human })
                }
            }
        }
        Command::Session { command } => {
            let (json, human) = cli_wake::run_session(&paths, &caller, command)?;
            Ok(CmdOutput { json, human })
        }
        Command::Wake { command } => {
            let (json, human) = cli_wake::run_wake(&paths, &caller, command)?;
            Ok(CmdOutput { json, human })
        }
        Command::Resume { command } => {
            let (json, human) = cli_resume::execute_resume_command(&paths, &caller, command)?;
            Ok(CmdOutput { json, human })
        }
        Command::Wire | Command::Mcp => unreachable!("handled above"),
    }
}

fn resolve_consumer_arg(explicit: Option<&str>, caller: &CallerContext) -> Result<String> {
    if let Some(c) = explicit {
        return Ok(c.to_string());
    }
    if let CallerContext::BoundAgent { consumer_id, .. } = caller {
        return Ok(consumer_id.clone());
    }
    Err(ApiError::new(
        ErrorCode::InvalidPayload,
        "No bound caller identity configured (set AGENT_WAKE_AS_BOUND_CALLER / AGENT_WAKE_BOUND_CONSUMER or pass --as-bound-caller / --as-bound-consumer); for local operator commands, pass --consumer <consumer_id>.",
    ))
}

/// Implements §4.3 safe paged "ack all unread":
/// snapshots `(store_incarnation_id, cursor)`, pages with `up_to_cursor: cursor`,
/// passes `expected_store_incarnation_id` on every batch, and reports partial progress on failure.
fn execute_ack_all(
    paths: &ProfilePaths,
    caller: &CallerContext,
    consumer: &str,
    args: &AckArgs,
    now: chrono::DateTime<Utc>,
) -> Result<CmdOutput> {
    let res = store::ack_all(
        paths,
        caller,
        consumer,
        args.expected_store_incarnation.as_deref(),
        now,
    )?;

    let json = serde_json::json!({
        "protocol_version": PROTOCOL_VERSION,
        "ok": true,
        "store_incarnation_id": res.store_incarnation_id,
        "up_to_cursor": res.up_to_cursor,
        "acknowledged": res.acknowledged,
        "already_acked": res.already_acked,
        "not_found": res.not_found,
    });
    let human = format!(
        "Acknowledged {} unread delivery(ies) for '{}' up to cursor {} (store_incarnation_id: {})\n",
        res.acknowledged.len(),
        sanitize_for_display(consumer),
        res.up_to_cursor,
        res.store_incarnation_id
    );
    Ok(CmdOutput { json, human })
}

fn resolve_caller(
    args: &CallerArgs,
    paths: &ProfilePaths,
    config_override: Option<&std::path::Path>,
) -> Result<CallerContext> {
    let config_path = config_override.unwrap_or(&paths.config_path);
    if let Some(producer_name) = &args.as_producer {
        let cfg = ProfileConfig::load_optional(config_path)?;
        return CallerContext::from_registered_producer(&cfg, producer_name);
    }
    if let Some(bound_name) = &args.as_bound_caller {
        let cfg = ProfileConfig::load_optional(config_path)?;
        return CallerContext::from_bound_caller_config(&cfg, bound_name);
    }
    if let Some(adapter_name) = &args.as_bound_adapter {
        let cfg = ProfileConfig::load_optional(config_path)?;
        return CallerContext::from_bound_adapter_config(&cfg, adapter_name);
    }
    if let Some(consumer) = &args.as_bound_consumer {
        let session_ref = parse_optional_session_ref(
            args.bound_harness.clone(),
            args.bound_host_profile.clone(),
            args.bound_session_id.clone(),
        )?;
        return CallerContext::bound_direct(consumer, session_ref, None, Policy::WakeIfOpen);
    }
    CallerContext::local_operator(args.producer.as_deref())
}

fn parse_optional_session_ref(
    harness: Option<String>,
    host_profile: Option<String>,
    session_id: Option<String>,
) -> Result<Option<SessionRef>> {
    match (harness, host_profile, session_id) {
        (None, None, None) => Ok(None),
        (Some(h), Some(hp), Some(sid)) => Ok(Some(SessionRef {
            harness: h,
            host_profile: hp,
            session_id: sid,
        })),
        _ => Err(ApiError::new(
            ErrorCode::InvalidPayload,
            "Session binding requires all three of harness, host_profile, and session_id.",
        )),
    }
}

fn require_operator(caller: &CallerContext, action: &str) -> Result<()> {
    match caller {
        CallerContext::LocalOperatorCli { .. } => Ok(()),
        _ => Err(ApiError::new(
            ErrorCode::ConsumerUnauthorized,
            format!("Only the local operator CLI may run '{}'.", action),
        )),
    }
}

fn build_publish_input(args: PublishArgs, active_profile: &str) -> Result<PublishInput> {
    if args.stdin {
        let raw = read_stdin_bounded(MAX_REQUEST_BYTES + 1)?;
        let val = parse_strict_json_bytes(&raw)?;
        let obj = val.as_object().ok_or_else(|| {
            ApiError::new(
                ErrorCode::InvalidPayload,
                "Stdin JSON for events publish must be an object.",
            )
        })?;
        for forbidden in [
            "actor_role",
            "producer_namespace",
            "producer_id",
            "caller_context",
        ] {
            if obj.contains_key(forbidden) {
                return Err(ApiError::new(
                    ErrorCode::InvalidPayload,
                    format!(
                        "Field '{}' is not permitted in publish payload; caller authority is derived strictly from local configuration.",
                        forbidden
                    ),
                ));
            }
        }
        // Accept either an envelope containing `event: { ... }` or a bare event object `{ kind, ... }`.
        let (consumer_id, idempotency_key, requested_policy, event) = if let Some(ev_val) =
            obj.get("event")
        {
            if let Some(proto_val) = obj.get("protocol_version")
                && proto_val.as_u64() != Some(PROTOCOL_VERSION)
            {
                return Err(ApiError::new(
                    ErrorCode::UnsupportedProtocolVersion,
                    format!(
                        "Unsupported protocol_version in stdin payload; service supports [{}..{}].",
                        PROTOCOL_VERSION, PROTOCOL_VERSION
                    ),
                ));
            }
            for key in obj.keys() {
                if ![
                    "protocol_version",
                    "op",
                    "wake_profile",
                    "idempotency_key",
                    "consumer_id",
                    "policy",
                    "event",
                ]
                .contains(&key.as_str())
                {
                    return Err(ApiError::new(
                        ErrorCode::InvalidPayload,
                        format!(
                            "Unknown or disallowed field '{}' in publish payload.",
                            sanitize_for_display(key)
                        ),
                    ));
                }
            }
            if let Some(op_val) = obj.get("op") {
                match op_val.as_str() {
                    Some("events.publish") => {}
                    Some(other) => {
                        return Err(ApiError::new(
                            ErrorCode::InvalidPayload,
                            format!(
                                "Stdin envelope op '{}' is invalid for events publish; expected 'events.publish'.",
                                sanitize_for_display(other)
                            ),
                        ));
                    }
                    None => {
                        return Err(ApiError::new(
                            ErrorCode::InvalidPayload,
                            "Field 'op' in publish payload must be the string 'events.publish'.",
                        ));
                    }
                }
            }
            if let Some(wp_val) = obj.get("wake_profile") {
                let wp = wp_val.as_str().ok_or_else(|| {
                    ApiError::new(
                        ErrorCode::InvalidPayload,
                        "Field 'wake_profile' in publish payload must be a string.",
                    )
                })?;
                validate_wake_profile(wp)?;
                if wp != active_profile {
                    return Err(ApiError::new(
                        ErrorCode::ConsumerUnauthorized,
                        format!(
                            "Stdin envelope wake_profile '{}' does not match active profile '{}'; callers cannot cross profile scopes.",
                            sanitize_for_display(wp),
                            sanitize_for_display(active_profile),
                        ),
                    ));
                }
            }
            let ev_obj = ev_val.as_object().ok_or_else(|| {
                ApiError::new(
                    ErrorCode::InvalidPayload,
                    "Field 'event' must be a JSON object.",
                )
            })?;
            let event = wire::parse_event_input(ev_obj)?;
            let consumer_id = match args.consumer {
                Some(c) => c,
                None => obj
                    .get("consumer_id")
                    .and_then(|v| v.as_str())
                    .ok_or_else(|| {
                        ApiError::new(
                            ErrorCode::InvalidPayload,
                            "Missing required consumer_id (pass --consumer or include consumer_id in stdin JSON).",
                        )
                    })?
                    .to_string(),
            };
            let idempotency_key = match args.idempotency_key {
                Some(k) => k,
                None => obj
                    .get("idempotency_key")
                    .and_then(|v| v.as_str())
                    .ok_or_else(|| {
                        ApiError::new(
                            ErrorCode::InvalidPayload,
                            "Missing required idempotency_key (pass --idempotency-key or include idempotency_key in stdin JSON).",
                        )
                    })?
                    .to_string(),
            };
            let requested_policy = match args.policy {
                Some(p) => p.into(),
                None => match obj.get("policy") {
                    None => Policy::InboxOnly,
                    Some(v) => {
                        let s = v.as_str().ok_or_else(|| {
                            ApiError::new(
                                ErrorCode::InvalidPayload,
                                "Field 'policy' in publish payload must be a string.",
                            )
                        })?;
                        Policy::from_str(s)?
                    }
                },
            };
            (consumer_id, idempotency_key, requested_policy, event)
        } else {
            let event = wire::parse_event_input(obj)?;
            let consumer_id = args.consumer.ok_or_else(|| {
                ApiError::new(
                    ErrorCode::InvalidPayload,
                    "Missing required --consumer when passing a bare event object via --stdin.",
                )
            })?;
            let idempotency_key = args.idempotency_key.ok_or_else(|| {
                ApiError::new(
                    ErrorCode::InvalidPayload,
                    "Missing required --idempotency-key when passing a bare event object via --stdin.",
                )
            })?;
            let requested_policy = args.policy.map(Into::into).unwrap_or(Policy::InboxOnly);
            (consumer_id, idempotency_key, requested_policy, event)
        };

        return Ok(PublishInput {
            idempotency_key,
            consumer_id,
            requested_policy,
            event,
            target_scope: TargetScope::Consumer,
            occurrence_id: None,
        });
    }

    let consumer_id = args.consumer.ok_or_else(|| {
        ApiError::new(
            ErrorCode::InvalidPayload,
            "Missing required --consumer (or use --stdin).",
        )
    })?;
    let idempotency_key = args.idempotency_key.ok_or_else(|| {
        ApiError::new(
            ErrorCode::InvalidPayload,
            "Missing required --idempotency-key (or use --stdin).",
        )
    })?;
    let kind = args.kind.ok_or_else(|| {
        ApiError::new(
            ErrorCode::InvalidPayload,
            "Missing required --kind (or use --stdin).",
        )
    })?;
    let subject_ref = args.subject_ref.ok_or_else(|| {
        ApiError::new(
            ErrorCode::InvalidPayload,
            "Missing required --subject-ref (or use --stdin).",
        )
    })?;
    let summary = args.summary.ok_or_else(|| {
        ApiError::new(
            ErrorCode::InvalidPayload,
            "Missing required --summary (or use --stdin).",
        )
    })?;
    let occurred_at = args.occurred_at.ok_or_else(|| {
        ApiError::new(
            ErrorCode::InvalidPayload,
            "Missing required --occurred-at <RFC3339> (or use --stdin); explicit timestamp is required for idempotent retries.",
        )
    })?;
    let requested_policy = args.policy.map(Into::into).unwrap_or(Policy::InboxOnly);

    let details: Map<String, Value> = if args.details_stdin {
        let raw = read_stdin_bounded(MAX_REQUEST_BYTES + 1)?;
        let val = parse_strict_json_bytes(&raw)?;
        match val {
            Value::Object(m) => m,
            _ => {
                return Err(ApiError::new(
                    ErrorCode::InvalidPayload,
                    "--details-stdin must contain a JSON object.",
                ));
            }
        }
    } else if let Some(raw_details) = args.details {
        let val = parse_strict_json_bytes(raw_details.as_bytes())?;
        match val {
            Value::Object(m) => m,
            _ => {
                return Err(ApiError::new(
                    ErrorCode::InvalidPayload,
                    "--details must be a JSON object.",
                ));
            }
        }
    } else {
        Map::new()
    };

    Ok(PublishInput {
        idempotency_key,
        consumer_id,
        requested_policy,
        event: EventInput {
            kind,
            occurred_at,
            subject_ref,
            summary,
            details,
        },
        target_scope: TargetScope::Consumer,
        occurrence_id: None,
    })
}

fn build_timer_schedule_input(
    args: TimerScheduleArgs,
    caller: &CallerContext,
    active_profile: &str,
) -> Result<ScheduleTimerInput> {
    if args.stdin {
        let raw = read_stdin_bounded(MAX_REQUEST_BYTES + 1)?;
        let val = parse_strict_json_bytes(&raw)?;
        let obj = val.as_object().ok_or_else(|| {
            ApiError::new(
                ErrorCode::InvalidPayload,
                "Stdin JSON for timers schedule must be an object.",
            )
        })?;
        for forbidden in [
            "actor_role",
            "producer_namespace",
            "producer_id",
            "caller_context",
        ] {
            if obj.contains_key(forbidden) {
                return Err(ApiError::new(
                    ErrorCode::InvalidPayload,
                    format!(
                        "Field '{}' is not permitted in timer schedule payload; caller authority is derived strictly from local configuration.",
                        forbidden
                    ),
                ));
            }
        }
        wire::reject_forbidden_command_fields(obj)?;
        if let Some(proto_val) = obj.get("protocol_version")
            && proto_val.as_u64() != Some(PROTOCOL_VERSION)
        {
            return Err(ApiError::new(
                ErrorCode::UnsupportedProtocolVersion,
                format!(
                    "Unsupported protocol_version in stdin payload; service supports [{}..{}].",
                    PROTOCOL_VERSION, PROTOCOL_VERSION
                ),
            ));
        }
        if let Some(op_val) = obj.get("op") {
            match op_val.as_str() {
                Some("timers.schedule") => {}
                Some(other) => {
                    return Err(ApiError::new(
                        ErrorCode::InvalidPayload,
                        format!(
                            "Stdin envelope op '{}' is invalid for timers schedule; expected 'timers.schedule'.",
                            sanitize_for_display(other)
                        ),
                    ));
                }
                None => {
                    return Err(ApiError::new(
                        ErrorCode::InvalidPayload,
                        "Field 'op' in timer schedule payload must be the string 'timers.schedule'.",
                    ));
                }
            }
        }
        if let Some(wp_val) = obj.get("wake_profile") {
            let wp = wp_val.as_str().ok_or_else(|| {
                ApiError::new(
                    ErrorCode::InvalidPayload,
                    "Field 'wake_profile' in timer schedule payload must be a string.",
                )
            })?;
            validate_wake_profile(wp)?;
            if wp != active_profile {
                return Err(ApiError::new(
                    ErrorCode::ConsumerUnauthorized,
                    format!(
                        "Stdin envelope wake_profile '{}' does not match active profile '{}'; callers cannot cross profile scopes.",
                        sanitize_for_display(wp),
                        sanitize_for_display(active_profile),
                    ),
                ));
            }
        }
        return wire::parse_schedule_timer_input(obj, caller);
    }

    let bound_defaults = match caller {
        CallerContext::BoundAgent {
            consumer_id,
            session_ref,
            ..
        } => Some((consumer_id.clone(), session_ref.clone())),
        _ => None,
    };

    let consumer_id = match args.consumer {
        Some(c) => c,
        None => bound_defaults
            .as_ref()
            .map(|(c, _)| c.clone())
            .ok_or_else(|| {
                ApiError::new(
                    ErrorCode::InvalidPayload,
                    "Missing required --consumer (or use --stdin).",
                )
            })?,
    };

    let explicit_session_ref =
        parse_optional_session_ref(args.harness, args.host_profile, args.session_id)?;
    let pinned_session_ref = if args.consumer_wide {
        None
    } else {
        match explicit_session_ref {
            Some(sr) => Some(sr),
            None => bound_defaults.and_then(|(_, sr)| sr),
        }
    };

    let schedule_spec = if let Some(dur) = args.in_duration {
        ScheduleSpec::Relative {
            delay_seconds: parse_relative_duration(&dur)?,
        }
    } else if let Some(secs) = args.delay_seconds {
        ScheduleSpec::Relative {
            delay_seconds: secs,
        }
    } else if let Some(fire_at) = args.at {
        ScheduleSpec::Absolute { fire_at }
    } else {
        return Err(ApiError::new(
            ErrorCode::InvalidDeadline,
            "Missing required deadline: specify one of --in <DURATION>, --delay-seconds <SECONDS>, or --at <RFC3339>.",
        ));
    };

    let grace_seconds = args.grace_seconds.unwrap_or(DEFAULT_TIMER_GRACE_SECONDS);
    let expire_spec = if let Some(exp) = args.expires_at {
        ExpireSpec::Absolute(exp)
    } else if let Some(secs) = args.expire_after_seconds {
        ExpireSpec::RelativeSeconds(secs)
    } else {
        ExpireSpec::None
    };

    let requested_policy = args
        .policy
        .map(Into::into)
        .unwrap_or_else(|| wire::default_schedule_policy(caller));

    let request_id = match args.request_id {
        Some(id) => id,
        None => store::generate_prefixed_id("req_")?,
    };

    let kind = args.kind.unwrap_or_else(|| "reminder".to_string());
    let subject_ref = args.subject_ref.ok_or_else(|| {
        ApiError::new(
            ErrorCode::InvalidPayload,
            "Missing required --subject-ref (or use --stdin).",
        )
    })?;
    let summary = args.summary.ok_or_else(|| {
        ApiError::new(
            ErrorCode::InvalidPayload,
            "Missing required --summary (or use --stdin).",
        )
    })?;

    let details: Map<String, Value> = if args.details_stdin {
        let raw = read_stdin_bounded(MAX_REQUEST_BYTES + 1)?;
        let val = parse_strict_json_bytes(&raw)?;
        match val {
            Value::Object(m) => {
                wire::reject_forbidden_command_fields(&m)?;
                m
            }
            _ => {
                return Err(ApiError::new(
                    ErrorCode::InvalidPayload,
                    "--details-stdin must contain a JSON object.",
                ));
            }
        }
    } else if let Some(raw_details) = args.details {
        let val = parse_strict_json_bytes(raw_details.as_bytes())?;
        match val {
            Value::Object(m) => {
                wire::reject_forbidden_command_fields(&m)?;
                m
            }
            _ => {
                return Err(ApiError::new(
                    ErrorCode::InvalidPayload,
                    "--details must be a JSON object.",
                ));
            }
        }
    } else {
        Map::new()
    };

    Ok(ScheduleTimerInput {
        request_id,
        consumer_id,
        pinned_session_ref,
        schedule_spec,
        grace_seconds,
        expire_spec,
        allow_late_open_wake: args.allow_late_open_wake,
        requested_policy,
        payload: TimerPayloadInput {
            kind,
            subject_ref,
            summary,
            details,
        },
    })
}

fn read_stdin_bounded(max_read: usize) -> Result<Vec<u8>> {
    let mut buf = Vec::new();
    let mut limited = io::stdin().take(max_read as u64);
    limited.read_to_end(&mut buf).map_err(|e| {
        ApiError::new(
            ErrorCode::InvalidPayload,
            format!("Failed to read stdin: {}", e),
        )
    })?;
    Ok(buf)
}

fn ser_err(err: serde_json::Error) -> ApiError {
    ApiError::new(
        ErrorCode::InvalidPayload,
        format!("JSON serialization failed: {}", err),
    )
}
