use chrono::{DateTime, Duration, SecondsFormat, Utc};
use rusqlite::{Connection, OpenFlags, OptionalExtension, Row, params};
use serde_json::{Map, Value};
use std::collections::HashSet;
use std::fs;
use std::path::Path;
use std::str::FromStr;
use std::time::Duration as StdDuration;

use crate::config::{CallerContext, VisibilityScope};
use crate::error::{ApiError, ErrorCode, Result};
use crate::jcs::canonical_publish_digest;
use crate::model::{
    AckResponse, DEFAULT_INBOX_LIMIT, DaemonPhase, DeliveryDetail, DeliverySummary, InboxResponse,
    MAX_ACK_BATCH, MAX_FUTURE_OCCURRED_AT_SKEW_HOURS, MAX_INBOX_LIMIT, MAX_SAFE_INT,
    MIN_DEDUPE_RETENTION_DAYS, MIN_READABLE_SCHEMA_VERSION, PROTOCOL_VERSION, Policy, PublishInput,
    PublishReceipt, SCHEMA_VERSION, SessionRef, ShowResponse, SnapshotResponse, StatusResponse,
    StoreHealth, TargetKind, TargetScope, UPDATING_RETRY_AFTER_MS, WakeStatus,
};
use crate::paths::{
    FileLockGuard, ProfilePaths, ReadLockState, open_private_rw, path_exists_checked,
    set_file_private_perms,
};
use crate::validate::{
    validate_consumer_id, validate_idempotency_key, validate_kind, validate_occurred_at,
    validate_safe_cursor, validate_safe_delivery_id, validate_session_ref,
    validate_store_incarnation_id, validate_subject_ref, validate_summary,
};

const BUSY_TIMEOUT_MS: u64 = 5000;

const SCHEMA_V1_SQL: &str = r#"
CREATE TABLE store_meta (
    singleton INTEGER PRIMARY KEY CHECK (singleton = 1),
    schema_version INTEGER NOT NULL,
    store_incarnation_id TEXT NOT NULL,
    created_at TEXT NOT NULL,
    dedupe_retained_since TEXT NOT NULL
);

CREATE TABLE sequences (
    name TEXT PRIMARY KEY,
    last_value INTEGER NOT NULL CHECK (last_value >= 0 AND last_value <= 9007199254740991)
);

CREATE TABLE consumer_cursors (
    consumer_id TEXT PRIMARY KEY,
    high_water_delivery_id INTEGER NOT NULL CHECK (high_water_delivery_id >= 0 AND high_water_delivery_id <= 9007199254740991),
    updated_at TEXT NOT NULL
);

CREATE TABLE deliveries (
    delivery_id INTEGER PRIMARY KEY CHECK (delivery_id >= 1 AND delivery_id <= 9007199254740991),
    event_id TEXT NOT NULL UNIQUE,
    consumer_id TEXT NOT NULL,
    producer_namespace TEXT NOT NULL,
    idempotency_key TEXT NOT NULL,
    canonical_sha256 TEXT NOT NULL,
    requested_policy TEXT NOT NULL CHECK (requested_policy IN ('inbox_only', 'notify', 'wake_if_open', 'resume_if_closed')),
    effective_policy TEXT NOT NULL CHECK (effective_policy IN ('inbox_only', 'notify', 'wake_if_open', 'resume_if_closed')),
    quarantine_reason TEXT NULL,
    downgrade_reason TEXT NULL,
    target_kind TEXT NOT NULL CHECK (target_kind IN ('consumer', 'session')),
    pinned_harness TEXT NULL,
    pinned_host_profile TEXT NULL,
    pinned_session_id TEXT NULL,
    occurrence_id TEXT NULL,
    wake_status TEXT NOT NULL CHECK (wake_status IN (
        'not_eligible',
        'pending',
        'claimed',
        'dispatching',
        'admitted',
        'confirmed',
        'suppressed_unconfirmed',
        'interrupted',
        'failed_terminal'
    )),
    kind TEXT NOT NULL,
    occurred_at TEXT NOT NULL,
    occurred_at_unix_ms INTEGER NOT NULL,
    subject_ref TEXT NOT NULL,
    summary TEXT NOT NULL,
    details_json TEXT NOT NULL,
    accepted_at TEXT NOT NULL,
    accepted_at_unix_ms INTEGER NOT NULL,
    acked_at TEXT NULL,
    CHECK (
        (target_kind = 'consumer' AND pinned_harness IS NULL AND pinned_host_profile IS NULL AND pinned_session_id IS NULL)
        OR
        (target_kind = 'session' AND pinned_harness IS NOT NULL AND pinned_host_profile IS NOT NULL AND pinned_session_id IS NOT NULL)
    )
);

CREATE INDEX idx_deliveries_consumer_id ON deliveries (consumer_id, delivery_id);
CREATE INDEX idx_deliveries_consumer_unread ON deliveries (consumer_id, delivery_id) WHERE acked_at IS NULL;
CREATE INDEX idx_deliveries_consumer_wake ON deliveries (consumer_id, wake_status, delivery_id) WHERE acked_at IS NULL;
CREATE INDEX idx_deliveries_occurrence ON deliveries (occurrence_id) WHERE occurrence_id IS NOT NULL;

CREATE TABLE dedupe_receipts (
    producer_namespace TEXT NOT NULL,
    idempotency_key TEXT NOT NULL,
    consumer_id TEXT NOT NULL,
    canonical_sha256 TEXT NOT NULL,
    delivery_id INTEGER NOT NULL,
    event_id TEXT NOT NULL,
    requested_policy TEXT NOT NULL CHECK (requested_policy IN ('inbox_only', 'notify', 'wake_if_open', 'resume_if_closed')),
    effective_policy TEXT NOT NULL CHECK (effective_policy IN ('inbox_only', 'notify', 'wake_if_open', 'resume_if_closed')),
    quarantine_reason TEXT NULL,
    occurred_at_unix_ms INTEGER NOT NULL,
    accepted_at TEXT NOT NULL,
    accepted_at_unix_ms INTEGER NOT NULL,
    PRIMARY KEY (producer_namespace, idempotency_key, consumer_id)
);

CREATE INDEX idx_dedupe_receipts_accepted_at ON dedupe_receipts (accepted_at_unix_ms);
CREATE INDEX idx_dedupe_receipts_delivery_id ON dedupe_receipts (delivery_id);
"#;

const SCHEMA_V2_TABLES_SQL: &str = r#"
CREATE TABLE timers (
    timer_id TEXT PRIMARY KEY,
    occurrence_id TEXT NOT NULL UNIQUE,
    caller_principal TEXT NOT NULL,
    request_id TEXT NOT NULL,
    schedule_spec_sha256 TEXT NOT NULL,
    schedule_spec_json TEXT NOT NULL,
    consumer_id TEXT NOT NULL,
    target_kind TEXT NOT NULL CHECK (target_kind IN ('consumer', 'session')),
    pinned_harness TEXT NULL,
    pinned_host_profile TEXT NULL,
    pinned_session_id TEXT NULL,
    requested_policy TEXT NOT NULL CHECK (requested_policy IN ('inbox_only', 'notify', 'wake_if_open', 'resume_if_closed')),
    allow_late_open_wake INTEGER NOT NULL DEFAULT 0 CHECK (allow_late_open_wake IN (0, 1)),
    resume_grant_id TEXT NULL UNIQUE,
    payload_kind TEXT NOT NULL,
    payload_subject_ref TEXT NOT NULL,
    payload_summary TEXT NOT NULL,
    payload_details_json TEXT NOT NULL,
    fire_at TEXT NOT NULL,
    fire_at_unix_ms INTEGER NOT NULL,
    grace_seconds INTEGER NOT NULL CHECK (grace_seconds >= 0),
    grace_until TEXT NOT NULL,
    grace_until_unix_ms INTEGER NOT NULL,
    expires_at TEXT NULL,
    expires_at_unix_ms INTEGER NULL,
    state TEXT NOT NULL CHECK (state IN ('scheduled', 'fired', 'canceled', 'expired')),
    created_at TEXT NOT NULL,
    created_at_unix_ms INTEGER NOT NULL,
    settled_at TEXT NULL,
    settled_at_unix_ms INTEGER NULL,
    delivery_id INTEGER NULL,
    downgrade_reason TEXT NULL,
    UNIQUE (caller_principal, request_id),
    CHECK (
        (target_kind = 'consumer' AND pinned_harness IS NULL AND pinned_host_profile IS NULL AND pinned_session_id IS NULL)
        OR
        (target_kind = 'session' AND pinned_harness IS NOT NULL AND pinned_host_profile IS NOT NULL AND pinned_session_id IS NOT NULL)
    ),
    CHECK (grace_until_unix_ms >= fire_at_unix_ms),
    CHECK (expires_at_unix_ms IS NULL OR expires_at_unix_ms >= grace_until_unix_ms)
);

CREATE INDEX idx_timers_due ON timers (state, fire_at_unix_ms, created_at_unix_ms, timer_id);
CREATE INDEX idx_timers_consumer_state ON timers (consumer_id, state, fire_at_unix_ms);

CREATE TABLE resume_grants (
    grant_id TEXT PRIMARY KEY,
    store_incarnation_id TEXT NOT NULL,
    occurrence_id TEXT NOT NULL UNIQUE,
    timer_id TEXT NOT NULL UNIQUE REFERENCES timers(timer_id),
    issuer_principal TEXT NOT NULL,
    wake_profile TEXT NOT NULL,
    pinned_harness TEXT NOT NULL,
    pinned_host_profile TEXT NOT NULL,
    pinned_session_id TEXT NOT NULL,
    max_attempts INTEGER NOT NULL DEFAULT 1 CHECK (max_attempts = 1),
    grant_expires_at TEXT NOT NULL,
    grant_expires_at_unix_ms INTEGER NOT NULL,
    state TEXT NOT NULL CHECK (state IN ('active', 'consumed', 'revoked')),
    created_at TEXT NOT NULL,
    consumed_at TEXT NULL,
    revoked_at TEXT NULL,
    revoke_reason TEXT NULL
);

CREATE INDEX idx_resume_grants_active_expiry ON resume_grants (state, grant_expires_at_unix_ms);
"#;

const SCHEMA_V3_TABLES_SQL: &str = r#"
CREATE TABLE session_leases (
    harness TEXT NOT NULL,
    host_profile TEXT NOT NULL,
    session_id TEXT NOT NULL,
    owner_epoch INTEGER NOT NULL CHECK (owner_epoch >= 0 AND owner_epoch <= 9007199254740991),
    owner_attachment_id TEXT NULL,
    owner_lease_expires_at TEXT NULL,
    owner_lease_expires_at_ms INTEGER NULL,
    session_stopped INTEGER NOT NULL DEFAULT 0 CHECK (session_stopped IN (0, 1)),
    stopped_reason TEXT NULL,
    stopped_at TEXT NULL,
    updated_at TEXT NOT NULL,
    PRIMARY KEY (harness, host_profile, session_id)
);

CREATE TABLE attachments (
    attachment_id TEXT PRIMARY KEY,
    harness TEXT NOT NULL,
    host_profile TEXT NOT NULL,
    session_id TEXT NOT NULL,
    binding_revision INTEGER NOT NULL CHECK (binding_revision >= 1 AND binding_revision <= 9007199254740991),
    continuity_token TEXT NOT NULL UNIQUE,
    surface_mode TEXT NOT NULL,
    surface_visibility TEXT NOT NULL CHECK (surface_visibility IN ('active_view', 'background_tab', 'headless_owned', 'server_only')),
    capabilities_json TEXT NOT NULL,
    local_readiness TEXT NOT NULL CHECK (local_readiness IN (
        'unknown', 'ready', 'busy', 'draft', 'waiting_approval', 'ui_prompt',
        'queued_input', 'preflight', 'staged_revert', 'host_reserved',
        'cooldown', 'draft_unknown'
    )),
    guard_reason TEXT NULL,
    requires_reopen INTEGER NOT NULL DEFAULT 0 CHECK (requires_reopen IN (0, 1)),
    state TEXT NOT NULL CHECK (state IN ('active', 'detached', 'expired')),
    lease_expires_at TEXT NOT NULL,
    lease_expires_at_ms INTEGER NOT NULL,
    created_at TEXT NOT NULL,
    updated_at TEXT NOT NULL,
    detached_at TEXT NULL
);

CREATE INDEX idx_attachments_session
    ON attachments (harness, host_profile, session_id, state);

CREATE TABLE attachment_baselines (
    attachment_id TEXT NOT NULL REFERENCES attachments(attachment_id) ON DELETE CASCADE,
    consumer_id TEXT NOT NULL,
    wake_baseline_id INTEGER NOT NULL CHECK (wake_baseline_id >= 0 AND wake_baseline_id <= 9007199254740991),
    PRIMARY KEY (attachment_id, consumer_id)
);

CREATE TABLE wake_attempts (
    attempt_id TEXT PRIMARY KEY,
    consumer_id TEXT NOT NULL,
    harness TEXT NOT NULL,
    host_profile TEXT NOT NULL,
    session_id TEXT NOT NULL,
    attachment_id TEXT NOT NULL,
    binding_revision INTEGER NOT NULL,
    owner_epoch INTEGER NOT NULL,
    occurrence_id TEXT NULL,
    wake_nonce TEXT NOT NULL,
    state TEXT NOT NULL CHECK (state IN (
        'claimed', 'dispatching', 'admitted', 'confirmed',
        'deferred', 'dropped', 'unconfirmed', 'interrupted',
        'recovered_dismissed', 'recovered_retried', 'failed'
    )),
    observed_evidence TEXT NULL CHECK (observed_evidence IS NULL OR observed_evidence IN (
        'host_enqueue_accepted', 'host_turn_started',
        'payload_marker_observed', 'provider_response_observed'
    )),
    correlation_json TEXT NULL,
    host_ref TEXT NULL,
    turn_outcome TEXT NULL CHECK (turn_outcome IS NULL OR turn_outcome IN (
        'completed', 'failed', 'aborted', 'unknown'
    )),
    error_code TEXT NULL,
    reason TEXT NULL,
    claim_expires_at TEXT NULL,
    claim_expires_at_ms INTEGER NULL,
    confirmation_deadline_at TEXT NULL,
    confirmation_deadline_at_ms INTEGER NULL,
    created_at TEXT NOT NULL,
    dispatched_at TEXT NULL,
    confirmed_at TEXT NULL,
    settled_at TEXT NULL,
    updated_at TEXT NOT NULL
);

CREATE INDEX idx_wake_attempts_session_state
    ON wake_attempts (harness, host_profile, session_id, state);
CREATE INDEX idx_wake_attempts_consumer_state
    ON wake_attempts (consumer_id, state);
CREATE INDEX idx_wake_attempts_attachment
    ON wake_attempts (attachment_id, state);
CREATE INDEX idx_wake_attempts_confirm_deadline
    ON wake_attempts (state, confirmation_deadline_at_ms)
    WHERE confirmation_deadline_at_ms IS NOT NULL;

CREATE TABLE wake_attempt_deliveries (
    attempt_id TEXT NOT NULL REFERENCES wake_attempts(attempt_id) ON DELETE CASCADE,
    delivery_id INTEGER NOT NULL,
    PRIMARY KEY (attempt_id, delivery_id)
);

CREATE INDEX idx_wake_attempt_deliveries_delivery
    ON wake_attempt_deliveries (delivery_id);

CREATE TABLE wake_handoffs (
    handoff_token TEXT PRIMARY KEY,
    attempt_id TEXT NOT NULL REFERENCES wake_attempts(attempt_id) ON DELETE CASCADE,
    occurrence_id TEXT NOT NULL,
    consumer_id TEXT NOT NULL,
    harness TEXT NOT NULL,
    host_profile TEXT NOT NULL,
    session_id TEXT NOT NULL,
    owner_epoch INTEGER NOT NULL,
    expires_at TEXT NOT NULL,
    expires_at_ms INTEGER NOT NULL,
    consumed_at TEXT NULL,
    consumed_by_attachment_id TEXT NULL
);

CREATE TABLE wake_suppressions (
    suppression_id INTEGER PRIMARY KEY AUTOINCREMENT,
    recorded_at TEXT NOT NULL,
    recorded_at_ms INTEGER NOT NULL,
    consumer_id TEXT NOT NULL,
    harness TEXT NOT NULL,
    host_profile TEXT NOT NULL,
    session_id TEXT NOT NULL,
    attachment_id TEXT NULL,
    attempt_id TEXT NULL,
    outcome TEXT NOT NULL,
    error_code TEXT NULL,
    reason TEXT NOT NULL,
    delivery_ids_json TEXT NOT NULL,
    repeat_count INTEGER NOT NULL DEFAULT 1 CHECK (repeat_count >= 1),
    UNIQUE (harness, host_profile, session_id, consumer_id, outcome, reason)
);

CREATE INDEX idx_wake_suppressions_recorded_at
    ON wake_suppressions (recorded_at_ms DESC, suppression_id DESC);
CREATE INDEX idx_wake_suppressions_session
    ON wake_suppressions (harness, host_profile, session_id, recorded_at_ms DESC, suppression_id DESC);
CREATE INDEX idx_wake_suppressions_consumer
    ON wake_suppressions (consumer_id, recorded_at_ms DESC, suppression_id DESC);

CREATE TABLE wake_retry_exemptions (
    delivery_id INTEGER PRIMARY KEY,
    consumer_id TEXT NOT NULL,
    granted_at TEXT NOT NULL
);
"#;

const SCHEMA_V4_TABLES_SQL: &str = r#"
CREATE TABLE IF NOT EXISTS session_registrations (
    harness TEXT NOT NULL,
    host_profile TEXT NOT NULL,
    session_id TEXT NOT NULL,
    consumer_id TEXT NOT NULL,
    workspace_path TEXT NOT NULL,
    session_path TEXT NOT NULL,
    exclusion_key TEXT NOT NULL,
    exclusion_mechanism TEXT NOT NULL CHECK (exclusion_mechanism IN (
        'sqlite_delete_shared_exclusive',
        'flock_continuous'
    )),
    launcher_id TEXT NULL,
    archived INTEGER NOT NULL DEFAULT 0 CHECK (archived IN (0, 1)),
    created_at TEXT NOT NULL,
    updated_at TEXT NOT NULL,
    PRIMARY KEY (harness, host_profile, session_id)
);

CREATE INDEX IF NOT EXISTS idx_session_registrations_consumer
    ON session_registrations (consumer_id);

CREATE INDEX IF NOT EXISTS idx_session_registrations_exclusion_key
    ON session_registrations (exclusion_key);

CREATE TABLE IF NOT EXISTS resume_launch_log (
    launch_id TEXT PRIMARY KEY,
    launcher_id TEXT NOT NULL,
    attempt_id TEXT NOT NULL,
    occurrence_id TEXT NOT NULL,
    harness TEXT NOT NULL,
    host_profile TEXT NOT NULL,
    session_id TEXT NOT NULL,
    launched_at TEXT NOT NULL,
    launched_at_unix_ms INTEGER NOT NULL,
    outcome TEXT NULL,
    finished_at TEXT NULL
);

CREATE INDEX IF NOT EXISTS idx_resume_launch_log_launcher_time
    ON resume_launch_log (launcher_id, launched_at_unix_ms DESC);
"#;

const SCHEMA_V5_TABLES_SQL: &str = r#"
CREATE TABLE IF NOT EXISTS resume_detached_launches (
    launch_id TEXT PRIMARY KEY,
    launcher_id TEXT NOT NULL,
    occurrence_id TEXT NOT NULL UNIQUE,
    delivery_id INTEGER NOT NULL,
    resume_grant_id TEXT NOT NULL,
    consumer_id TEXT NOT NULL,
    harness TEXT NOT NULL,
    host_profile TEXT NOT NULL,
    session_id TEXT NOT NULL,
    surface_kind TEXT NOT NULL,
    state TEXT NOT NULL CHECK (state IN (
        'spawning',
        'awaiting_attach',
        'attached',
        'launch_failed',
        'timed_out',
        'canceled'
    )),
    attach_deadline_at TEXT NOT NULL,
    attach_deadline_at_ms INTEGER NOT NULL,
    attached_attachment_id TEXT NULL,
    error_code TEXT NULL,
    reason TEXT NULL,
    surface_exit_code INTEGER NULL,
    created_at TEXT NOT NULL,
    created_at_unix_ms INTEGER NOT NULL,
    updated_at TEXT NOT NULL,
    finished_at TEXT NULL
);

CREATE UNIQUE INDEX IF NOT EXISTS idx_resume_detached_launches_active_session
    ON resume_detached_launches (harness, host_profile, session_id)
    WHERE state IN ('spawning', 'awaiting_attach');

CREATE INDEX IF NOT EXISTS idx_resume_detached_launches_session_time
    ON resume_detached_launches (harness, host_profile, session_id, created_at_unix_ms DESC);

CREATE INDEX IF NOT EXISTS idx_resume_detached_launches_deadline
    ON resume_detached_launches (state, attach_deadline_at_ms)
    WHERE state IN ('spawning', 'awaiting_attach');
"#;

fn ensure_schema_v5_columns(tx: &rusqlite::Transaction<'_>) -> Result<()> {
    let mut existing = HashSet::new();
    {
        let mut stmt = tx
            .prepare("PRAGMA table_info(session_registrations)")
            .map_err(|e| map_sqlite_err(e, "inspect session_registrations columns"))?;
        let rows = stmt
            .query_map([], |row| row.get::<_, String>(1))
            .map_err(|e| map_sqlite_err(e, "query session_registrations columns"))?;
        for r in rows {
            existing.insert(r.map_err(|e| map_sqlite_err(e, "read session_registrations column"))?);
        }
    }
    if !existing.contains("surface_kind") {
        tx.execute(
            "ALTER TABLE session_registrations ADD COLUMN surface_kind TEXT NULL",
            [],
        )
        .map_err(|e| map_sqlite_err(e, "add surface_kind column"))?;
    }
    if !existing.contains("surface_context_json") {
        tx.execute(
            "ALTER TABLE session_registrations ADD COLUMN surface_context_json TEXT NULL",
            [],
        )
        .map_err(|e| map_sqlite_err(e, "add surface_context_json column"))?;
    }
    Ok(())
}

#[derive(Debug, Clone)]
pub struct StoreMeta {
    pub schema_version: i32,
    pub store_incarnation_id: String,
    pub created_at: String,
    pub dedupe_retained_since: String,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct InitResult {
    pub store_incarnation_id: String,
    pub dedupe_retained_since: String,
    pub created: bool,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct PruneResult {
    pub store_incarnation_id: String,
    pub deliveries_compacted: u64,
    pub receipts_pruned: u64,
    pub dedupe_retained_since: String,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct RestoreResult {
    pub previous_store_incarnation_id: Option<String>,
    pub store_incarnation_id: String,
}

pub fn format_utc_rfc3339(ts: DateTime<Utc>) -> String {
    ts.to_rfc3339_opts(SecondsFormat::Secs, true)
}

/// Truncates a UTC timestamp to millisecond precision so stored `*_unix_ms` integer columns and
/// serialized RFC 3339 deadline strings represent the exact same instant.
pub fn truncate_to_millis(ts: DateTime<Utc>) -> DateTime<Utc> {
    DateTime::from_timestamp_millis(ts.timestamp_millis()).unwrap_or(ts)
}

/// Formats a UTC deadline timestamp preserving millisecond precision whenever sub-second millis are
/// non-zero, and whole-second `Z` format when `subsec_millis == 0`.
pub fn format_utc_rfc3339_ms(ts: DateTime<Utc>) -> String {
    let truncated = truncate_to_millis(ts);
    if truncated.timestamp_subsec_millis() == 0 {
        truncated.to_rfc3339_opts(SecondsFormat::Secs, true)
    } else {
        truncated.to_rfc3339_opts(SecondsFormat::Millis, true)
    }
}

pub(crate) fn generate_prefixed_id(prefix: &str) -> Result<String> {
    let mut bytes = [0u8; 12];
    getrandom::getrandom(&mut bytes).map_err(|e| {
        ApiError::new(
            ErrorCode::StoreUnreadable,
            format!("Failed to generate random identifier: {}", e),
        )
    })?;
    let mut out = String::with_capacity(prefix.len() + 24);
    out.push_str(prefix);
    for b in bytes {
        out.push_str(&format!("{:02x}", b));
    }
    Ok(out)
}

pub(crate) fn map_sqlite_err(err: rusqlite::Error, context: &str) -> ApiError {
    match &err {
        rusqlite::Error::SqliteFailure(ffi_err, _) => match ffi_err.code {
            rusqlite::ErrorCode::DatabaseCorrupt | rusqlite::ErrorCode::NotADatabase => {
                ApiError::new(
                    ErrorCode::CorruptStore,
                    format!(
                        "SQLite store integrity check failed ({}). Refusing to reset, delete, or fabricate unread_count: 0.",
                        context
                    ),
                )
                .with_details(serde_json::json!({ "integrity_check": err.to_string() }))
            }
            rusqlite::ErrorCode::DatabaseBusy | rusqlite::ErrorCode::DatabaseLocked => {
                ApiError::new(
                    ErrorCode::ServiceUnavailable,
                    format!("SQLite store is temporarily busy ({}): {}", context, err),
                )
                .with_details(serde_json::json!({ "sqlite": "busy" }))
            }
            rusqlite::ErrorCode::CannotOpen
            | rusqlite::ErrorCode::PermissionDenied
            | rusqlite::ErrorCode::ReadOnly
            | rusqlite::ErrorCode::SystemIoFailure => ApiError::new(
                ErrorCode::StoreUnreadable,
                format!("Unable to access SQLite store ({}): {}", context, err),
            ),
            _ => ApiError::new(
                ErrorCode::StoreUnreadable,
                format!("SQLite error ({}): {}", context, err),
            ),
        },
        _ => ApiError::new(
            ErrorCode::StoreUnreadable,
            format!("SQLite error ({}): {}", context, err),
        ),
    }
}

pub(crate) fn open_readonly_checked(
    db_path: &Path,
    run_quick_check: bool,
) -> Result<(Connection, StoreMeta)> {
    let flags = OpenFlags::SQLITE_OPEN_READ_ONLY | OpenFlags::SQLITE_OPEN_NO_MUTEX;
    let conn = Connection::open_with_flags(db_path, flags)
        .map_err(|e| map_sqlite_err(e, "open read-only"))?;
    conn.busy_timeout(StdDuration::from_millis(BUSY_TIMEOUT_MS))
        .map_err(|e| map_sqlite_err(e, "busy_timeout"))?;
    conn.pragma_update(None, "query_only", "ON")
        .map_err(|e| map_sqlite_err(e, "query_only"))?;
    let meta = validate_existing_store(&conn, run_quick_check)?;
    Ok((conn, meta))
}

pub(crate) fn open_existing_rw_checked(
    db_path: &Path,
    run_quick_check: bool,
) -> Result<(Connection, StoreMeta)> {
    let flags = OpenFlags::SQLITE_OPEN_READ_WRITE | OpenFlags::SQLITE_OPEN_NO_MUTEX;
    let conn = Connection::open_with_flags(db_path, flags)
        .map_err(|e| map_sqlite_err(e, "open read-write"))?;
    configure_rw_connection(&conn)?;
    let meta = validate_existing_store(&conn, run_quick_check)?;
    Ok((conn, meta))
}

fn configure_rw_connection(conn: &Connection) -> Result<()> {
    conn.busy_timeout(StdDuration::from_millis(BUSY_TIMEOUT_MS))
        .map_err(|e| map_sqlite_err(e, "busy_timeout"))?;
    conn.pragma_update(None, "synchronous", "FULL")
        .map_err(|e| map_sqlite_err(e, "synchronous=FULL"))?;
    conn.pragma_update(None, "foreign_keys", "ON")
        .map_err(|e| map_sqlite_err(e, "foreign_keys=ON"))?;
    Ok(())
}

fn enable_wal_mode(conn: &Connection) -> Result<()> {
    conn.pragma_update(None, "journal_mode", "WAL")
        .map_err(|e| map_sqlite_err(e, "journal_mode=WAL"))?;
    Ok(())
}

pub(crate) fn tighten_db_sidecar_perms(db_path: &Path) -> Result<()> {
    set_file_private_perms(db_path)?;
    let wal = Path::new(&format!("{}-wal", db_path.display())).to_path_buf();
    let shm = Path::new(&format!("{}-shm", db_path.display())).to_path_buf();
    set_file_private_perms(&wal)?;
    set_file_private_perms(&shm)?;
    Ok(())
}

/// Validates SQLite header, schema version, and `store_meta` without mutating the database.
/// Runs `PRAGMA quick_check` only when `run_quick_check` is true (`init`, `restore`, `status --check`).
fn validate_existing_store(conn: &Connection, run_quick_check: bool) -> Result<StoreMeta> {
    let user_version: i32 = conn
        .pragma_query_value(None, "user_version", |row| row.get(0))
        .map_err(|e| map_sqlite_err(e, "user_version"))?;

    if user_version > SCHEMA_VERSION {
        return Err(ApiError::new(
            ErrorCode::UnsupportedSchemaVersion,
            format!(
                "Profile store schema version {} is newer than supported version {}. Refusing to migrate or reset.",
                user_version, SCHEMA_VERSION
            ),
        )
        .with_details(serde_json::json!({
            "observed_schema_version": user_version,
            "supported_schema_version": SCHEMA_VERSION,
        })));
    }

    if run_quick_check {
        let check: String = conn
            .pragma_query_value(None, "quick_check", |row| row.get(0))
            .map_err(|e| map_sqlite_err(e, "quick_check"))?;
        if check != "ok" {
            return Err(ApiError::new(
                ErrorCode::CorruptStore,
                "SQLite store integrity check failed. Refusing to reset, delete, or fabricate unread_count: 0.",
            )
            .with_details(serde_json::json!({ "integrity_check": check })));
        }
    }

    if user_version == 0 {
        return Err(ApiError::new(
            ErrorCode::CorruptStore,
            "SQLite store has uninitialized schema version 0 (missing metadata). Refusing to reset or fabricate unread_count: 0.",
        ));
    }

    if user_version < MIN_READABLE_SCHEMA_VERSION {
        return Err(ApiError::new(
            ErrorCode::UnsupportedSchemaVersion,
            format!(
                "Profile store schema version {} is older than minimum supported version {}.",
                user_version, MIN_READABLE_SCHEMA_VERSION
            ),
        )
        .with_details(serde_json::json!({
            "observed_schema_version": user_version,
            "supported_schema_version": SCHEMA_VERSION,
        })));
    }

    let meta_opt: Option<StoreMeta> = conn
        .query_row(
            "SELECT schema_version, store_incarnation_id, created_at, dedupe_retained_since FROM store_meta WHERE singleton = 1",
            [],
            |row| {
                Ok(StoreMeta {
                    schema_version: row.get(0)?,
                    store_incarnation_id: row.get(1)?,
                    created_at: row.get(2)?,
                    dedupe_retained_since: row.get(3)?,
                })
            },
        )
        .optional()
        .map_err(|e| {
            ApiError::new(
                ErrorCode::CorruptStore,
                format!("SQLite store metadata table is missing or unreadable: {}", e),
            )
            .with_details(serde_json::json!({ "integrity_check": e.to_string() }))
        })?;

    let meta = meta_opt.ok_or_else(|| {
        ApiError::new(
            ErrorCode::CorruptStore,
            "SQLite store_meta row is missing. Refusing to reset or fabricate unread_count: 0.",
        )
    })?;

    if meta.schema_version != user_version {
        return Err(ApiError::new(
            ErrorCode::CorruptStore,
            format!(
                "Profile store metadata schema version {} does not match SQLite user_version {}.",
                meta.schema_version, user_version
            ),
        )
        .with_details(serde_json::json!({
            "observed_schema_version": meta.schema_version,
            "user_version": user_version,
            "supported_schema_version": SCHEMA_VERSION,
        })));
    }
    if meta.store_incarnation_id.is_empty() {
        return Err(ApiError::new(
            ErrorCode::CorruptStore,
            "SQLite store_incarnation_id is empty.",
        ));
    }
    DateTime::parse_from_rfc3339(&meta.dedupe_retained_since).map_err(|_| {
        ApiError::new(
            ErrorCode::CorruptStore,
            "SQLite dedupe_retained_since timestamp is corrupt.",
        )
    })?;

    Ok(meta)
}

fn apply_migrations_to_current_on_conn(conn: &mut Connection) -> Result<()> {
    let tx = conn
        .transaction_with_behavior(rusqlite::TransactionBehavior::Immediate)
        .map_err(|e| map_sqlite_err(e, "migrate begin immediate"))?;
    let mut current_version: i32 = tx
        .pragma_query_value(None, "user_version", |row| row.get(0))
        .map_err(|e| map_sqlite_err(e, "migrate read user_version"))?;
    if current_version == 1 {
        tx.execute_batch(SCHEMA_V2_TABLES_SQL)
            .map_err(|e| map_sqlite_err(e, "migrate v1->v2 create tables"))?;
        current_version = 2;
    }
    if current_version == 2 {
        tx.execute_batch(SCHEMA_V3_TABLES_SQL)
            .map_err(|e| map_sqlite_err(e, "migrate v2->v3 create tables"))?;
        current_version = 3;
    }
    if current_version == 3 {
        tx.execute_batch(SCHEMA_V4_TABLES_SQL)
            .map_err(|e| map_sqlite_err(e, "migrate v3->v4 create tables"))?;
        current_version = 4;
    }
    if current_version == 4 {
        ensure_schema_v5_columns(&tx)?;
        tx.execute_batch(SCHEMA_V5_TABLES_SQL)
            .map_err(|e| map_sqlite_err(e, "migrate v4->v5 create tables"))?;
        current_version = 5;
    }
    if current_version == SCHEMA_VERSION {
        tx.execute(
            "UPDATE store_meta SET schema_version = ?1 WHERE singleton = 1",
            params![SCHEMA_VERSION],
        )
        .map_err(|e| map_sqlite_err(e, "migrate update store_meta schema_version"))?;
        tx.pragma_update(None, "user_version", SCHEMA_VERSION)
            .map_err(|e| map_sqlite_err(e, "migrate set user_version"))?;
    }
    tx.commit()
        .map_err(|e| map_sqlite_err(e, "migrate commit"))?;
    Ok(())
}

/// Migrates an existing v1/v2 store to `SCHEMA_VERSION` (`3`) under exclusive `migrate.lock`.
/// Preserves `store_incarnation_id` and all existing deliveries/cursors/receipts/timers.
pub(crate) fn migrate_store_under_exclusive_lock(paths: &ProfilePaths) -> Result<()> {
    let _exclusive = paths.acquire_exclusive_migrate_lock()?;
    let (mut conn, meta) = open_existing_rw_checked(&paths.db_path, false)?;
    if meta.schema_version < SCHEMA_VERSION {
        enable_wal_mode(&conn)?;
        apply_migrations_to_current_on_conn(&mut conn)?;
        tighten_db_sidecar_perms(&paths.db_path)?;
    }
    Ok(())
}

/// Opens an existing profile store read-write at `SCHEMA_VERSION` (`3`) under a single shared
/// `migrate.lock` cycle on the common (already-v3) path, falling back to exclusive migration
/// only when `schema_version < SCHEMA_VERSION`.
pub(crate) fn open_existing_latest_rw(
    paths: &ProfilePaths,
) -> Result<(FileLockGuard, Connection, StoreMeta)> {
    {
        let shared = paths.acquire_shared_migrate_lock()?;
        let (conn, meta) = open_existing_rw_checked(&paths.db_path, false)?;
        if meta.schema_version >= SCHEMA_VERSION {
            return Ok((shared, conn, meta));
        }
    }
    migrate_store_under_exclusive_lock(paths)?;
    let shared = paths.acquire_shared_migrate_lock()?;
    let (conn, meta) = open_existing_rw_checked(&paths.db_path, false)?;
    Ok((shared, conn, meta))
}

/// Ensures the profile store exists and opens it read-write at `SCHEMA_VERSION` (`3`) under a
/// single shared `migrate.lock` cycle on the common (already-v3) path. Write/init paths only.
pub(crate) fn open_writable_latest_rw(
    paths: &ProfilePaths,
    now: DateTime<Utc>,
) -> Result<(FileLockGuard, Connection, StoreMeta)> {
    if !path_exists_checked(&paths.db_path)? {
        init_store(paths, now)?;
    }
    open_existing_latest_rw(paths)
}

/// Explicitly initializes a profile's private SQLite inbox store under `migrate.lock`.
/// Builds the schema in a private staging file and renames it atomically into place so
/// concurrent readers/writers never observe a half-initialized database.
/// Idempotent when already initialized; migrates older stores cleanly to v3 under `migrate.lock`.
pub fn init_store(paths: &ProfilePaths, now: DateTime<Utc>) -> Result<InitResult> {
    let _guard = paths.acquire_exclusive_migrate_lock()?;
    if path_exists_checked(&paths.db_path)? {
        let (mut conn, meta) = open_existing_rw_checked(&paths.db_path, true)?;
        enable_wal_mode(&conn)?;
        if meta.schema_version < SCHEMA_VERSION {
            apply_migrations_to_current_on_conn(&mut conn)?;
        }
        tighten_db_sidecar_perms(&paths.db_path)?;
        return Ok(InitResult {
            store_incarnation_id: meta.store_incarnation_id,
            dedupe_retained_since: meta.dedupe_retained_since,
            created: false,
        });
    }

    let staging_path = paths.profile_dir.join("inbox.sqlite3.init.tmp");
    let _ = fs::remove_file(&staging_path);
    let _ = fs::remove_file(format!("{}-wal", staging_path.display()));
    let _ = fs::remove_file(format!("{}-shm", staging_path.display()));

    let _ = open_private_rw(&staging_path)?;
    let incarnation_id = generate_prefixed_id("store_")?;
    let created_at = format_utc_rfc3339(now);
    let dedupe_floor = format_utc_rfc3339(now - Duration::days(MIN_DEDUPE_RETENTION_DAYS));

    {
        let flags = OpenFlags::SQLITE_OPEN_READ_WRITE
            | OpenFlags::SQLITE_OPEN_CREATE
            | OpenFlags::SQLITE_OPEN_NO_MUTEX;
        let mut conn = Connection::open_with_flags(&staging_path, flags)
            .map_err(|e| map_sqlite_err(e, "create store"))?;
        configure_rw_connection(&conn)?;
        enable_wal_mode(&conn)?;

        let tx = conn
            .transaction_with_behavior(rusqlite::TransactionBehavior::Immediate)
            .map_err(|e| map_sqlite_err(e, "init begin immediate"))?;
        tx.execute_batch(SCHEMA_V1_SQL)
            .map_err(|e| map_sqlite_err(e, "init schema v1"))?;
        tx.execute_batch(SCHEMA_V2_TABLES_SQL)
            .map_err(|e| map_sqlite_err(e, "init schema v2"))?;
        tx.execute_batch(SCHEMA_V3_TABLES_SQL)
            .map_err(|e| map_sqlite_err(e, "init schema v3"))?;
        tx.execute_batch(SCHEMA_V4_TABLES_SQL)
            .map_err(|e| map_sqlite_err(e, "init schema v4"))?;
        ensure_schema_v5_columns(&tx)?;
        tx.execute_batch(SCHEMA_V5_TABLES_SQL)
            .map_err(|e| map_sqlite_err(e, "init schema v5"))?;
        tx.execute(
            "INSERT INTO store_meta (singleton, schema_version, store_incarnation_id, created_at, dedupe_retained_since) VALUES (1, ?1, ?2, ?3, ?4)",
            params![SCHEMA_VERSION, &incarnation_id, &created_at, &dedupe_floor],
        )
        .map_err(|e| map_sqlite_err(e, "insert store_meta"))?;
        tx.execute(
            "INSERT INTO sequences (name, last_value) VALUES ('delivery_id', 0)",
            [],
        )
        .map_err(|e| map_sqlite_err(e, "seed sequences"))?;
        tx.pragma_update(None, "user_version", SCHEMA_VERSION)
            .map_err(|e| map_sqlite_err(e, "set user_version"))?;
        tx.commit().map_err(|e| map_sqlite_err(e, "init commit"))?;
        let _ = conn.execute_batch("PRAGMA wal_checkpoint(TRUNCATE);");
    }

    let _ = fs::remove_file(format!("{}-wal", staging_path.display()));
    let _ = fs::remove_file(format!("{}-shm", staging_path.display()));
    fs::rename(&staging_path, &paths.db_path).map_err(|e| {
        ApiError::new(
            ErrorCode::StoreUnreadable,
            format!("Failed to finalize initialized store: {}", e),
        )
    })?;
    tighten_db_sidecar_perms(&paths.db_path)?;
    Ok(InitResult {
        store_incarnation_id: incarnation_id,
        dedupe_retained_since: dedupe_floor,
        created: true,
    })
}

/// Read-only, non-spawning profile and store status. Creates zero directories/config/DB files.
pub fn status(paths: &ProfilePaths, caller: &CallerContext) -> Result<StatusResponse> {
    status_with_check(paths, caller, false)
}

/// Read-only profile and store status with optional full `PRAGMA quick_check` (`status --check`).
pub fn status_with_check(
    paths: &ProfilePaths,
    caller: &CallerContext,
    run_quick_check: bool,
) -> Result<StatusResponse> {
    caller.authorize_status()?;

    let _read_guard = match paths.try_acquire_read_migrate_lock()? {
        ReadLockState::Updating => {
            return Ok(StatusResponse {
                protocol_version: PROTOCOL_VERSION,
                ok: true,
                wake_profile: paths.wake_profile.clone(),
                store_health: StoreHealth::Updating,
                daemon_phase: DaemonPhase::Updating,
                retry_after_ms: Some(UPDATING_RETRY_AFTER_MS),
                schema_version: None,
                store_incarnation_id: None,
                dedupe_retained_since: None,
                state_dir: Some(paths.profile_dir.display().to_string()),
                total_deliveries: None,
                total_unread: None,
                active_timers: None,
                integrity_check: None,
            });
        }
        ReadLockState::Acquired(guard) => Some(guard),
        ReadLockState::NoLockFile => None,
    };

    if !path_exists_checked(&paths.db_path)? {
        return Ok(StatusResponse {
            protocol_version: PROTOCOL_VERSION,
            ok: true,
            wake_profile: paths.wake_profile.clone(),
            store_health: StoreHealth::Uninitialized,
            daemon_phase: DaemonPhase::Offline,
            retry_after_ms: None,
            schema_version: Some(None),
            store_incarnation_id: Some(None),
            dedupe_retained_since: Some(None),
            state_dir: Some(paths.profile_dir.display().to_string()),
            total_deliveries: Some(0),
            total_unread: Some(0),
            active_timers: Some(0),
            integrity_check: None,
        });
    }

    let (conn, meta) = open_readonly_checked(&paths.db_path, run_quick_check)?;
    let (total_deliveries, total_unread): (i64, i64) = conn
        .query_row(
            "SELECT COUNT(*), COALESCE(SUM(CASE WHEN acked_at IS NULL THEN 1 ELSE 0 END), 0) FROM deliveries",
            [],
            |row| Ok((row.get(0)?, row.get(1)?)),
        )
        .map_err(|e| map_sqlite_err(e, "status counts"))?;

    let active_timers: i64 = if meta.schema_version >= 2 {
        conn.query_row(
            "SELECT COUNT(*) FROM timers WHERE state = 'scheduled'",
            [],
            |row| row.get(0),
        )
        .map_err(|e| map_sqlite_err(e, "status active_timers"))?
    } else {
        0
    };

    Ok(StatusResponse {
        protocol_version: PROTOCOL_VERSION,
        ok: true,
        wake_profile: paths.wake_profile.clone(),
        store_health: StoreHealth::Ready,
        daemon_phase: paths.observe_daemon_phase(),
        retry_after_ms: None,
        schema_version: Some(Some(meta.schema_version)),
        store_incarnation_id: Some(Some(meta.store_incarnation_id)),
        dedupe_retained_since: Some(Some(meta.dedupe_retained_since)),
        state_dir: Some(paths.profile_dir.display().to_string()),
        total_deliveries: Some(total_deliveries.max(0) as u64),
        total_unread: Some(total_unread.max(0) as u64),
        active_timers: Some(active_timers.max(0) as u64),
        integrity_check: if run_quick_check {
            Some("ok".to_string())
        } else {
            None
        },
    })
}

/// Durably commits a single recipient delivery + deduplication receipt inside one `BEGIN IMMEDIATE` transaction.
pub fn publish(
    paths: &ProfilePaths,
    caller: &CallerContext,
    input: &PublishInput,
    now: DateTime<Utc>,
) -> Result<PublishReceipt> {
    validate_consumer_id(&input.consumer_id)?;
    validate_idempotency_key(&input.idempotency_key)?;
    validate_kind(&input.event.kind)?;
    let occurred_at_utc = validate_occurred_at(&input.event.occurred_at)?;
    if occurred_at_utc > now + Duration::hours(MAX_FUTURE_OCCURRED_AT_SKEW_HOURS) {
        return Err(ApiError::new(
            ErrorCode::InvalidPayload,
            format!(
                "event.occurred_at '{}' exceeds maximum allowed future clock skew ({}h).",
                crate::validate::sanitize_for_display(&input.event.occurred_at),
                MAX_FUTURE_OCCURRED_AT_SKEW_HOURS
            ),
        ));
    }
    validate_subject_ref(&input.event.subject_ref)?;
    validate_summary(&input.event.summary)?;
    if let TargetScope::Session(sr) = &input.target_scope {
        validate_session_ref(sr)?;
    }

    let producer_namespace =
        caller.authorize_publish(&input.consumer_id, input.requested_policy)?;

    let (_canonical_jcs, canonical_sha256) =
        canonical_publish_digest(&input.event, input.requested_policy, &input.target_scope)?;

    let (_shared_lock, mut conn, _meta) = open_writable_latest_rw(paths, now)?;
    let tx = conn
        .transaction_with_behavior(rusqlite::TransactionBehavior::Immediate)
        .map_err(|e| map_sqlite_err(e, "publish begin immediate"))?;

    let (store_incarnation_id, dedupe_retained_since): (String, String) = tx
        .query_row(
            "SELECT store_incarnation_id, dedupe_retained_since FROM store_meta WHERE singleton = 1",
            [],
            |row| Ok((row.get(0)?, row.get(1)?)),
        )
        .map_err(|e| map_sqlite_err(e, "publish read store_meta"))?;

    let existing: Option<(i64, String, String, String, String, Option<String>)> = tx
        .query_row(
            "SELECT delivery_id, event_id, canonical_sha256, requested_policy, effective_policy, quarantine_reason \
             FROM dedupe_receipts \
             WHERE producer_namespace = ?1 AND idempotency_key = ?2 AND consumer_id = ?3",
            params![
                &producer_namespace,
                &input.idempotency_key,
                &input.consumer_id
            ],
            |row| {
                Ok((
                    row.get(0)?,
                    row.get(1)?,
                    row.get(2)?,
                    row.get(3)?,
                    row.get(4)?,
                    row.get(5)?,
                ))
            },
        )
        .optional()
        .map_err(|e| map_sqlite_err(e, "publish lookup dedupe_receipts"))?;

    if let Some((
        existing_delivery_id,
        existing_event_id,
        existing_sha256,
        existing_req_policy,
        existing_eff_policy,
        existing_quarantine,
    )) = existing
    {
        if existing_sha256 == canonical_sha256 {
            tx.commit()
                .map_err(|e| map_sqlite_err(e, "publish dup commit"))?;
            return Ok(PublishReceipt {
                protocol_version: PROTOCOL_VERSION,
                ok: true,
                store_incarnation_id,
                delivery_id: existing_delivery_id as u64,
                event_id: existing_event_id,
                producer_namespace,
                requested_policy: Policy::from_str(&existing_req_policy)?,
                effective_policy: Policy::from_str(&existing_eff_policy)?,
                quarantine_reason: existing_quarantine,
                canonical_sha256: existing_sha256,
                duplicate: true,
            });
        } else {
            return Err(ApiError::new(
                ErrorCode::IdempotencyConflict,
                format!(
                    "Idempotency key '{}' was already committed for consumer '{}' with a different canonical digest.",
                    crate::validate::sanitize_for_display(&input.idempotency_key),
                    crate::validate::sanitize_for_display(&input.consumer_id),
                ),
            )
            .with_details(serde_json::json!({
                "existing_delivery_id": existing_delivery_id,
                "existing_canonical_sha256": existing_sha256,
                "incoming_canonical_sha256": canonical_sha256,
            })));
        }
    }

    let floor_utc = DateTime::parse_from_rfc3339(&dedupe_retained_since)
        .map_err(|_| {
            ApiError::new(
                ErrorCode::CorruptStore,
                "Corrupt dedupe_retained_since timestamp in store_meta.",
            )
        })?
        .with_timezone(&Utc);

    let (effective_policy, quarantine_reason) = if occurred_at_utc < floor_utc {
        (
            Policy::InboxOnly,
            Some("expired_dedupe_quarantined".to_string()),
        )
    } else {
        (input.requested_policy, None)
    };

    let wake_status = effective_policy.initial_wake_status();

    let next_id: i64 = tx
        .query_row(
            "UPDATE sequences SET last_value = last_value + 1 WHERE name = 'delivery_id' RETURNING last_value",
            [],
            |row| row.get(0),
        )
        .map_err(|e| map_sqlite_err(e, "allocate delivery_id"))?;
    if next_id <= 0 || (next_id as u64) > MAX_SAFE_INT {
        return Err(ApiError::new(
            ErrorCode::CorruptStore,
            "Monotonic delivery_id sequence exceeded safe integer bounds.",
        ));
    }

    let event_id = generate_prefixed_id("evt_")?;
    let accepted_at = format_utc_rfc3339(now);
    let accepted_at_unix_ms = now.timestamp_millis();
    let occurred_at_unix_ms = occurred_at_utc.timestamp_millis();
    let details_json = crate::jcs::canonicalize_jcs(&Value::Object(input.event.details.clone()))?;

    let (target_kind, pinned_harness, pinned_host_profile, pinned_session_id) =
        match &input.target_scope {
            TargetScope::Consumer => (TargetKind::Consumer, None, None, None),
            TargetScope::Session(sr) => (
                TargetKind::Session,
                Some(sr.harness.as_str()),
                Some(sr.host_profile.as_str()),
                Some(sr.session_id.as_str()),
            ),
        };

    tx.execute(
        "INSERT INTO deliveries (
            delivery_id, event_id, consumer_id, producer_namespace,
            idempotency_key, canonical_sha256, requested_policy, effective_policy,
            quarantine_reason, downgrade_reason, target_kind, pinned_harness,
            pinned_host_profile, pinned_session_id, occurrence_id, wake_status,
            kind, occurred_at, occurred_at_unix_ms, subject_ref, summary, details_json,
            accepted_at, accepted_at_unix_ms, acked_at
        ) VALUES (
            ?1, ?2, ?3, ?4,
            ?5, ?6, ?7, ?8,
            ?9, NULL, ?10, ?11,
            ?12, ?13, ?14, ?15,
            ?16, ?17, ?18, ?19, ?20, ?21,
            ?22, ?23, NULL
        )",
        params![
            next_id,
            &event_id,
            &input.consumer_id,
            &producer_namespace,
            &input.idempotency_key,
            &canonical_sha256,
            input.requested_policy.as_str(),
            effective_policy.as_str(),
            quarantine_reason.as_deref(),
            target_kind.as_str(),
            pinned_harness,
            pinned_host_profile,
            pinned_session_id,
            input.occurrence_id.as_deref(),
            wake_status.as_str(),
            &input.event.kind,
            &input.event.occurred_at,
            occurred_at_unix_ms,
            &input.event.subject_ref,
            &input.event.summary,
            &details_json,
            &accepted_at,
            accepted_at_unix_ms,
        ],
    )
    .map_err(|e| map_sqlite_err(e, "insert delivery"))?;

    tx.execute(
        "INSERT INTO dedupe_receipts (
            producer_namespace, idempotency_key, consumer_id,
            canonical_sha256, delivery_id, event_id, requested_policy, effective_policy,
            quarantine_reason, occurred_at_unix_ms, accepted_at, accepted_at_unix_ms
        ) VALUES (?1, ?2, ?3, ?4, ?5, ?6, ?7, ?8, ?9, ?10, ?11, ?12)",
        params![
            &producer_namespace,
            &input.idempotency_key,
            &input.consumer_id,
            &canonical_sha256,
            next_id,
            &event_id,
            input.requested_policy.as_str(),
            effective_policy.as_str(),
            quarantine_reason.as_deref(),
            occurred_at_unix_ms,
            &accepted_at,
            accepted_at_unix_ms,
        ],
    )
    .map_err(|e| map_sqlite_err(e, "insert dedupe_receipt"))?;

    tx.execute(
        "INSERT INTO consumer_cursors (consumer_id, high_water_delivery_id, updated_at) \
         VALUES (?1, ?2, ?3) \
         ON CONFLICT(consumer_id) DO UPDATE SET \
         high_water_delivery_id = MAX(consumer_cursors.high_water_delivery_id, excluded.high_water_delivery_id), \
         updated_at = excluded.updated_at",
        params![&input.consumer_id, next_id, &accepted_at],
    )
    .map_err(|e| map_sqlite_err(e, "upsert consumer_cursors"))?;

    tx.commit()
        .map_err(|e| map_sqlite_err(e, "publish commit"))?;
    tighten_db_sidecar_perms(&paths.db_path)?;

    Ok(PublishReceipt {
        protocol_version: PROTOCOL_VERSION,
        ok: true,
        store_incarnation_id,
        delivery_id: next_id as u64,
        event_id,
        producer_namespace,
        requested_policy: input.requested_policy,
        effective_policy,
        quarantine_reason,
        canonical_sha256,
        duplicate: false,
    })
}

/// Read-only, single-transaction snapshot for a consumer. Creates zero files or daemons; never ACKs.
pub fn snapshot(
    paths: &ProfilePaths,
    caller: &CallerContext,
    consumer_id: &str,
    after_cursor: Option<u64>,
) -> Result<SnapshotResponse> {
    validate_consumer_id(consumer_id)?;
    let visibility = caller.authorize_read(consumer_id)?;
    let after = after_cursor.unwrap_or(0);
    validate_safe_cursor(after)?;

    let _read_guard = match paths.try_acquire_read_migrate_lock()? {
        ReadLockState::Updating => {
            return Ok(SnapshotResponse {
                protocol_version: PROTOCOL_VERSION,
                ok: true,
                store_health: StoreHealth::Updating,
                daemon_phase: DaemonPhase::Updating,
                retry_after_ms: Some(UPDATING_RETRY_AFTER_MS),
                store_incarnation_id: None,
                dedupe_retained_since: None,
                cursor: None,
                unread_count: None,
                new_unread_count: None,
                active_timers: None,
            });
        }
        ReadLockState::Acquired(guard) => Some(guard),
        ReadLockState::NoLockFile => None,
    };

    if !path_exists_checked(&paths.db_path)? {
        if after > 0 {
            return Err(ApiError::new(
                ErrorCode::InvalidCursor,
                format!(
                    "Requested after_cursor {} exceeds consumer cursor 0 (store is uninitialized).",
                    after
                ),
            )
            .with_details(serde_json::json!({
                "after_cursor": after,
                "cursor": 0,
                "store_health": "uninitialized"
            })));
        }
        return Ok(SnapshotResponse {
            protocol_version: PROTOCOL_VERSION,
            ok: true,
            store_health: StoreHealth::Uninitialized,
            daemon_phase: DaemonPhase::Offline,
            retry_after_ms: None,
            store_incarnation_id: Some(None),
            dedupe_retained_since: Some(None),
            cursor: Some(0),
            unread_count: Some(0),
            new_unread_count: Some(0),
            active_timers: Some(0),
        });
    }

    let (conn, meta) = open_readonly_checked(&paths.db_path, false)?;
    // Single deferred read transaction ensures cursor and unread counts come from one consistent snapshot.
    conn.execute_batch("BEGIN DEFERRED")
        .map_err(|e| map_sqlite_err(e, "snapshot begin"))?;

    let result = (|| -> Result<SnapshotResponse> {
        let cursor: i64 = conn
            .query_row(
                "SELECT high_water_delivery_id FROM consumer_cursors WHERE consumer_id = ?1",
                params![consumer_id],
                |row| row.get(0),
            )
            .optional()
            .map_err(|e| map_sqlite_err(e, "snapshot read cursor"))?
            .unwrap_or(0);
        let cursor_u64 = cursor.max(0) as u64;

        if after > cursor_u64 {
            return Err(ApiError::new(
                ErrorCode::InvalidCursor,
                format!(
                    "Requested after_cursor {} exceeds consumer cursor {}.",
                    after, cursor_u64
                ),
            )
            .with_details(serde_json::json!({
                "after_cursor": after,
                "cursor": cursor_u64,
                "store_incarnation_id": meta.store_incarnation_id,
            })));
        }

        let (unread_count, new_unread_count): (i64, i64) = match &visibility {
            VisibilityScope::OperatorAll => conn
                .query_row(
                    "SELECT \
                        COUNT(*), \
                        COALESCE(SUM(CASE WHEN delivery_id > ?2 THEN 1 ELSE 0 END), 0) \
                     FROM deliveries \
                     WHERE consumer_id = ?1 AND acked_at IS NULL",
                    params![consumer_id, after as i64],
                    |row| Ok((row.get(0)?, row.get(1)?)),
                )
                .map_err(|e| map_sqlite_err(e, "snapshot counts operator"))?,
            VisibilityScope::ConsumerOnly => conn
                .query_row(
                    "SELECT \
                        COUNT(*), \
                        COALESCE(SUM(CASE WHEN delivery_id > ?2 THEN 1 ELSE 0 END), 0) \
                     FROM deliveries \
                     WHERE consumer_id = ?1 AND acked_at IS NULL AND target_kind = 'consumer'",
                    params![consumer_id, after as i64],
                    |row| Ok((row.get(0)?, row.get(1)?)),
                )
                .map_err(|e| map_sqlite_err(e, "snapshot counts consumer"))?,
            VisibilityScope::ConsumerOrSession(sr) => conn
                .query_row(
                    "SELECT \
                        COUNT(*), \
                        COALESCE(SUM(CASE WHEN delivery_id > ?2 THEN 1 ELSE 0 END), 0) \
                     FROM deliveries \
                     WHERE consumer_id = ?1 AND acked_at IS NULL \
                       AND (target_kind = 'consumer' OR (target_kind = 'session' AND pinned_harness = ?3 AND pinned_host_profile = ?4 AND pinned_session_id = ?5))",
                    params![
                        consumer_id,
                        after as i64,
                        &sr.harness,
                        &sr.host_profile,
                        &sr.session_id
                    ],
                    |row| Ok((row.get(0)?, row.get(1)?)),
                )
                .map_err(|e| map_sqlite_err(e, "snapshot counts session"))?,
        };

        let active_timers: i64 = if meta.schema_version >= 2 {
            match &visibility {
                VisibilityScope::OperatorAll => conn
                    .query_row(
                        "SELECT COUNT(*) FROM timers WHERE consumer_id = ?1 AND state = 'scheduled'",
                        params![consumer_id],
                        |row| row.get(0),
                    )
                    .map_err(|e| map_sqlite_err(e, "snapshot active_timers operator"))?,
                VisibilityScope::ConsumerOnly => conn
                    .query_row(
                        "SELECT COUNT(*) FROM timers WHERE consumer_id = ?1 AND state = 'scheduled' AND target_kind = 'consumer'",
                        params![consumer_id],
                        |row| row.get(0),
                    )
                    .map_err(|e| map_sqlite_err(e, "snapshot active_timers consumer"))?,
                VisibilityScope::ConsumerOrSession(sr) => conn
                    .query_row(
                        "SELECT COUNT(*) FROM timers WHERE consumer_id = ?1 AND state = 'scheduled' \
                           AND (target_kind = 'consumer' OR (target_kind = 'session' AND pinned_harness = ?2 AND pinned_host_profile = ?3 AND pinned_session_id = ?4))",
                        params![
                            consumer_id,
                            &sr.harness,
                            &sr.host_profile,
                            &sr.session_id
                        ],
                        |row| row.get(0),
                    )
                    .map_err(|e| map_sqlite_err(e, "snapshot active_timers session"))?,
            }
        } else {
            0
        };

        Ok(SnapshotResponse {
            protocol_version: PROTOCOL_VERSION,
            ok: true,
            store_health: StoreHealth::Ready,
            daemon_phase: paths.observe_daemon_phase(),
            retry_after_ms: None,
            store_incarnation_id: Some(Some(meta.store_incarnation_id)),
            dedupe_retained_since: Some(Some(meta.dedupe_retained_since)),
            cursor: Some(cursor_u64),
            unread_count: Some(unread_count.max(0) as u64),
            new_unread_count: Some(new_unread_count.max(0) as u64),
            active_timers: Some(active_timers.max(0) as u64),
        })
    })();

    let _ = conn.execute_batch("COMMIT");
    result
}

#[derive(Debug, Clone)]
pub struct InboxQuery {
    pub consumer_id: String,
    pub after_cursor: u64,
    pub up_to_cursor: Option<u64>,
    pub limit: usize,
    pub include_acked: bool,
}

impl InboxQuery {
    pub fn new(consumer_id: impl Into<String>) -> Self {
        Self {
            consumer_id: consumer_id.into(),
            after_cursor: 0,
            up_to_cursor: None,
            limit: DEFAULT_INBOX_LIMIT,
            include_acked: false,
        }
    }
}

/// Read-only oldest-first paged inbox query. Creates zero files; never ACKs.
pub fn inbox(
    paths: &ProfilePaths,
    caller: &CallerContext,
    query: &InboxQuery,
) -> Result<InboxResponse> {
    validate_consumer_id(&query.consumer_id)?;
    let visibility = caller.authorize_read(&query.consumer_id)?;
    validate_safe_cursor(query.after_cursor)?;
    if let Some(up_to) = query.up_to_cursor {
        validate_safe_cursor(up_to)?;
        if up_to < query.after_cursor {
            return Err(ApiError::new(
                ErrorCode::InvalidCursor,
                format!(
                    "up_to_cursor ({}) must be >= after_cursor ({}).",
                    up_to, query.after_cursor
                ),
            ));
        }
    }
    if query.limit == 0 || query.limit > MAX_INBOX_LIMIT {
        return Err(ApiError::new(
            ErrorCode::InvalidPayload,
            format!("limit must be between 1 and {}.", MAX_INBOX_LIMIT),
        ));
    }

    let _read_guard = match paths.try_acquire_read_migrate_lock()? {
        ReadLockState::Updating => {
            return Ok(InboxResponse {
                protocol_version: PROTOCOL_VERSION,
                ok: true,
                store_health: Some(StoreHealth::Updating),
                daemon_phase: Some(DaemonPhase::Updating),
                retry_after_ms: Some(UPDATING_RETRY_AFTER_MS),
                store_incarnation_id: None,
                cursor: None,
                deliveries: None,
                next_after_cursor: None,
                has_more: None,
            });
        }
        ReadLockState::Acquired(guard) => Some(guard),
        ReadLockState::NoLockFile => None,
    };

    if !path_exists_checked(&paths.db_path)? {
        if query.after_cursor > 0 {
            return Err(ApiError::new(
                ErrorCode::InvalidCursor,
                format!(
                    "Requested after_cursor {} exceeds consumer cursor 0 (store is uninitialized).",
                    query.after_cursor
                ),
            ));
        }
        return Ok(InboxResponse {
            protocol_version: PROTOCOL_VERSION,
            ok: true,
            store_health: Some(StoreHealth::Uninitialized),
            daemon_phase: Some(DaemonPhase::Offline),
            retry_after_ms: None,
            store_incarnation_id: Some(None),
            cursor: Some(0),
            deliveries: Some(Vec::new()),
            next_after_cursor: Some(0),
            has_more: Some(false),
        });
    }

    let (conn, meta) = open_readonly_checked(&paths.db_path, false)?;
    conn.execute_batch("BEGIN DEFERRED")
        .map_err(|e| map_sqlite_err(e, "inbox begin"))?;

    let result = (|| -> Result<InboxResponse> {
        let cursor: i64 = conn
            .query_row(
                "SELECT high_water_delivery_id FROM consumer_cursors WHERE consumer_id = ?1",
                params![&query.consumer_id],
                |row| row.get(0),
            )
            .optional()
            .map_err(|e| map_sqlite_err(e, "inbox read cursor"))?
            .unwrap_or(0);
        let cursor_u64 = cursor.max(0) as u64;

        if query.after_cursor > cursor_u64 {
            return Err(ApiError::new(
                ErrorCode::InvalidCursor,
                format!(
                    "Requested after_cursor {} exceeds consumer cursor {}.",
                    query.after_cursor, cursor_u64
                ),
            ));
        }

        let ceiling = query.up_to_cursor.unwrap_or(MAX_SAFE_INT) as i64;
        let fetch_limit = (query.limit + 1) as i64;
        let ack_clause = if query.include_acked {
            ""
        } else {
            " AND acked_at IS NULL"
        };

        let mut deliveries = Vec::new();
        match &visibility {
            VisibilityScope::OperatorAll => {
                let sql = format!(
                    "SELECT delivery_id, event_id, producer_namespace, requested_policy, effective_policy, \
                            target_kind, pinned_harness, pinned_host_profile, pinned_session_id, \
                            quarantine_reason, downgrade_reason, occurrence_id, wake_status, kind, occurred_at, subject_ref, summary, acked_at \
                     FROM deliveries \
                     WHERE consumer_id = ?1 AND delivery_id > ?2 AND delivery_id <= ?3{} \
                     ORDER BY delivery_id ASC LIMIT ?4",
                    ack_clause
                );
                let mut stmt = conn
                    .prepare(&sql)
                    .map_err(|e| map_sqlite_err(e, "prepare inbox"))?;
                let rows = stmt
                    .query_map(
                        params![
                            &query.consumer_id,
                            query.after_cursor as i64,
                            ceiling,
                            fetch_limit
                        ],
                        row_to_summary,
                    )
                    .map_err(|e| map_sqlite_err(e, "query inbox"))?;
                for r in rows {
                    deliveries.push(r.map_err(|e| map_sqlite_err(e, "read inbox row"))??);
                }
            }
            VisibilityScope::ConsumerOnly => {
                let sql = format!(
                    "SELECT delivery_id, event_id, producer_namespace, requested_policy, effective_policy, \
                            target_kind, pinned_harness, pinned_host_profile, pinned_session_id, \
                            quarantine_reason, downgrade_reason, occurrence_id, wake_status, kind, occurred_at, subject_ref, summary, acked_at \
                     FROM deliveries \
                     WHERE consumer_id = ?1 AND delivery_id > ?2 AND delivery_id <= ?3 \
                       AND target_kind = 'consumer'{} \
                     ORDER BY delivery_id ASC LIMIT ?4",
                    ack_clause
                );
                let mut stmt = conn
                    .prepare(&sql)
                    .map_err(|e| map_sqlite_err(e, "prepare inbox"))?;
                let rows = stmt
                    .query_map(
                        params![
                            &query.consumer_id,
                            query.after_cursor as i64,
                            ceiling,
                            fetch_limit
                        ],
                        row_to_summary,
                    )
                    .map_err(|e| map_sqlite_err(e, "query inbox"))?;
                for r in rows {
                    deliveries.push(r.map_err(|e| map_sqlite_err(e, "read inbox row"))??);
                }
            }
            VisibilityScope::ConsumerOrSession(sr) => {
                let sql = format!(
                    "SELECT delivery_id, event_id, producer_namespace, requested_policy, effective_policy, \
                            target_kind, pinned_harness, pinned_host_profile, pinned_session_id, \
                            quarantine_reason, downgrade_reason, occurrence_id, wake_status, kind, occurred_at, subject_ref, summary, acked_at \
                     FROM deliveries \
                     WHERE consumer_id = ?1 AND delivery_id > ?2 AND delivery_id <= ?3 \
                       AND (target_kind = 'consumer' OR (target_kind = 'session' AND pinned_harness = ?5 AND pinned_host_profile = ?6 AND pinned_session_id = ?7)){} \
                     ORDER BY delivery_id ASC LIMIT ?4",
                    ack_clause
                );
                let mut stmt = conn
                    .prepare(&sql)
                    .map_err(|e| map_sqlite_err(e, "prepare inbox"))?;
                let rows = stmt
                    .query_map(
                        params![
                            &query.consumer_id,
                            query.after_cursor as i64,
                            ceiling,
                            fetch_limit,
                            &sr.harness,
                            &sr.host_profile,
                            &sr.session_id
                        ],
                        row_to_summary,
                    )
                    .map_err(|e| map_sqlite_err(e, "query inbox"))?;
                for r in rows {
                    deliveries.push(r.map_err(|e| map_sqlite_err(e, "read inbox row"))??);
                }
            }
        }

        let has_more = deliveries.len() > query.limit;
        if has_more {
            deliveries.truncate(query.limit);
        }
        let next_after_cursor = deliveries
            .last()
            .map(|d| d.delivery_id)
            .unwrap_or(query.after_cursor);

        Ok(InboxResponse {
            protocol_version: PROTOCOL_VERSION,
            ok: true,
            store_health: None,
            daemon_phase: None,
            retry_after_ms: None,
            store_incarnation_id: Some(Some(meta.store_incarnation_id)),
            cursor: Some(cursor_u64),
            deliveries: Some(deliveries),
            next_after_cursor: Some(next_after_cursor),
            has_more: Some(has_more),
        })
    })();

    let _ = conn.execute_batch("COMMIT");
    result
}

/// Read-only inspection of one delivery owned by `consumer_id` and visible to `caller`. Never ACKs.
pub fn show(
    paths: &ProfilePaths,
    caller: &CallerContext,
    consumer_id: &str,
    delivery_id: u64,
) -> Result<ShowResponse> {
    validate_consumer_id(consumer_id)?;
    let visibility = caller.authorize_read(consumer_id)?;
    validate_safe_delivery_id(delivery_id)?;

    let _read_guard = match paths.try_acquire_read_migrate_lock()? {
        ReadLockState::Updating => {
            return Ok(ShowResponse {
                protocol_version: PROTOCOL_VERSION,
                ok: true,
                store_health: Some(StoreHealth::Updating),
                daemon_phase: Some(DaemonPhase::Updating),
                retry_after_ms: Some(UPDATING_RETRY_AFTER_MS),
                store_incarnation_id: None,
                delivery: None,
            });
        }
        ReadLockState::Acquired(guard) => Some(guard),
        ReadLockState::NoLockFile => None,
    };

    if !path_exists_checked(&paths.db_path)? {
        return Err(ApiError::new(
            ErrorCode::NotFound,
            format!(
                "Delivery {} not found for consumer '{}'.",
                delivery_id,
                crate::validate::sanitize_for_display(consumer_id)
            ),
        ));
    }

    let (conn, meta) = open_readonly_checked(&paths.db_path, false)?;

    let row_opt: Option<Result<DeliveryDetail>> = match &visibility {
        VisibilityScope::OperatorAll => conn
            .query_row(
                "SELECT delivery_id, event_id, consumer_id, producer_namespace, requested_policy, effective_policy, \
                        target_kind, pinned_harness, pinned_host_profile, pinned_session_id, \
                        quarantine_reason, downgrade_reason, occurrence_id, wake_status, kind, occurred_at, subject_ref, summary, details_json, acked_at \
                 FROM deliveries \
                 WHERE delivery_id = ?1 AND consumer_id = ?2",
                params![delivery_id as i64, consumer_id],
                row_to_detail,
            )
            .optional()
            .map_err(|e| map_sqlite_err(e, "show query"))?,
        VisibilityScope::ConsumerOnly => conn
            .query_row(
                "SELECT delivery_id, event_id, consumer_id, producer_namespace, requested_policy, effective_policy, \
                        target_kind, pinned_harness, pinned_host_profile, pinned_session_id, \
                        quarantine_reason, downgrade_reason, occurrence_id, wake_status, kind, occurred_at, subject_ref, summary, details_json, acked_at \
                 FROM deliveries \
                 WHERE delivery_id = ?1 AND consumer_id = ?2 AND target_kind = 'consumer'",
                params![delivery_id as i64, consumer_id],
                row_to_detail,
            )
            .optional()
            .map_err(|e| map_sqlite_err(e, "show query"))?,
        VisibilityScope::ConsumerOrSession(sr) => conn
            .query_row(
                "SELECT delivery_id, event_id, consumer_id, producer_namespace, requested_policy, effective_policy, \
                        target_kind, pinned_harness, pinned_host_profile, pinned_session_id, \
                        quarantine_reason, downgrade_reason, occurrence_id, wake_status, kind, occurred_at, subject_ref, summary, details_json, acked_at \
                 FROM deliveries \
                 WHERE delivery_id = ?1 AND consumer_id = ?2 \
                   AND (target_kind = 'consumer' OR (target_kind = 'session' AND pinned_harness = ?3 AND pinned_host_profile = ?4 AND pinned_session_id = ?5))",
                params![
                    delivery_id as i64,
                    consumer_id,
                    &sr.harness,
                    &sr.host_profile,
                    &sr.session_id
                ],
                row_to_detail,
            )
            .optional()
            .map_err(|e| map_sqlite_err(e, "show query"))?,
    };

    let detail = match row_opt {
        Some(res) => res?,
        None => {
            return Err(ApiError::new(
                ErrorCode::NotFound,
                format!(
                    "Delivery {} not found for consumer '{}'.",
                    delivery_id,
                    crate::validate::sanitize_for_display(consumer_id)
                ),
            ));
        }
    };

    Ok(ShowResponse {
        protocol_version: PROTOCOL_VERSION,
        ok: true,
        store_health: None,
        daemon_phase: None,
        retry_after_ms: None,
        store_incarnation_id: Some(meta.store_incarnation_id),
        delivery: Some(detail),
    })
}

/// Explicitly acknowledges 1..=100 deliveries inside one `BEGIN IMMEDIATE` transaction,
/// fenced by `expected_store_incarnation_id` (`store_identity_mismatch` on swap/restore).
/// Preserves original `acked_at` on repeated ACK.
pub fn ack(
    paths: &ProfilePaths,
    caller: &CallerContext,
    expected_store_incarnation_id: &str,
    consumer_id: &str,
    delivery_ids: &[u64],
    now: DateTime<Utc>,
) -> Result<AckResponse> {
    validate_store_incarnation_id(expected_store_incarnation_id)?;
    validate_consumer_id(consumer_id)?;
    let visibility = caller.authorize_ack(consumer_id)?;

    if delivery_ids.is_empty() || delivery_ids.len() > MAX_ACK_BATCH {
        return Err(ApiError::new(
            ErrorCode::InvalidPayload,
            format!(
                "delivery_ids must contain between 1 and {} items.",
                MAX_ACK_BATCH
            ),
        ));
    }
    let mut unique_ids = Vec::with_capacity(delivery_ids.len());
    let mut seen = HashSet::with_capacity(delivery_ids.len());
    for &id in delivery_ids {
        validate_safe_delivery_id(id)?;
        if seen.insert(id) {
            unique_ids.push(id);
        }
    }

    if !path_exists_checked(&paths.db_path)? {
        return Err(ApiError::new(
            ErrorCode::StoreIdentityMismatch,
            format!(
                "Expected store incarnation '{}' does not match uninitialized store. Re-snapshot and rebaseline before mutating.",
                crate::validate::sanitize_for_display(expected_store_incarnation_id),
            ),
        )
        .with_details(serde_json::json!({
            "expected_store_incarnation_id": expected_store_incarnation_id,
            "actual_store_incarnation_id": Value::Null,
        })));
    }

    let _shared_lock = paths.acquire_shared_migrate_lock()?;
    let (mut conn, meta) = open_existing_rw_checked(&paths.db_path, false)?;
    let tx = conn
        .transaction_with_behavior(rusqlite::TransactionBehavior::Immediate)
        .map_err(|e| map_sqlite_err(e, "ack begin immediate"))?;

    let actual_incarnation: String = tx
        .query_row(
            "SELECT store_incarnation_id FROM store_meta WHERE singleton = 1",
            [],
            |row| row.get(0),
        )
        .map_err(|e| map_sqlite_err(e, "ack read store_meta"))?;

    if actual_incarnation != expected_store_incarnation_id {
        return Err(ApiError::new(
            ErrorCode::StoreIdentityMismatch,
            format!(
                "Expected store incarnation '{}' does not match active store '{}'. Re-snapshot and rebaseline before mutating.",
                crate::validate::sanitize_for_display(expected_store_incarnation_id),
                crate::validate::sanitize_for_display(&actual_incarnation),
            ),
        )
        .with_details(serde_json::json!({
            "expected_store_incarnation_id": expected_store_incarnation_id,
            "actual_store_incarnation_id": actual_incarnation,
        })));
    }

    let ack_ts = format_utc_rfc3339(now);
    let mut acknowledged = Vec::new();
    let mut already_acked = Vec::new();
    let mut not_found = Vec::new();

    struct AckTargetRow {
        target_kind: String,
        harness: Option<String>,
        host_profile: Option<String>,
        session_id: Option<String>,
        acked_at: Option<String>,
    }

    for id in unique_ids {
        let row: Option<AckTargetRow> = tx
            .query_row(
                "SELECT target_kind, pinned_harness, pinned_host_profile, pinned_session_id, acked_at \
                 FROM deliveries WHERE delivery_id = ?1 AND consumer_id = ?2",
                params![id as i64, consumer_id],
                |r| {
                    Ok(AckTargetRow {
                        target_kind: r.get(0)?,
                        harness: r.get(1)?,
                        host_profile: r.get(2)?,
                        session_id: r.get(3)?,
                        acked_at: r.get(4)?,
                    })
                },
            )
            .optional()
            .map_err(|e| map_sqlite_err(e, "ack lookup delivery"))?;

        let Some(AckTargetRow {
            target_kind: target_kind_str,
            harness,
            host_profile,
            session_id,
            acked_at: existing_acked_at,
        }) = row
        else {
            not_found.push(id);
            continue;
        };

        let target_kind = TargetKind::from_str(&target_kind_str)?;
        let visible = match (&visibility, target_kind) {
            (VisibilityScope::OperatorAll, _) => true,
            (_, TargetKind::Consumer) => true,
            (VisibilityScope::ConsumerOnly, TargetKind::Session) => false,
            (VisibilityScope::ConsumerOrSession(sr), TargetKind::Session) => {
                harness.as_deref() == Some(sr.harness.as_str())
                    && host_profile.as_deref() == Some(sr.host_profile.as_str())
                    && session_id.as_deref() == Some(sr.session_id.as_str())
            }
        };

        if !visible {
            not_found.push(id);
            continue;
        }

        if existing_acked_at.is_some() {
            already_acked.push(id);
        } else {
            tx.execute(
                "UPDATE deliveries SET acked_at = ?1 WHERE delivery_id = ?2 AND acked_at IS NULL",
                params![&ack_ts, id as i64],
            )
            .map_err(|e| map_sqlite_err(e, "ack update"))?;
            if meta.schema_version >= 3 {
                tx.execute(
                    "DELETE FROM wake_retry_exemptions WHERE delivery_id = ?1",
                    params![id as i64],
                )
                .map_err(|e| map_sqlite_err(e, "clear wake_retry_exemption on ack"))?;
            }
            acknowledged.push(id);
        }
    }

    tx.commit().map_err(|e| map_sqlite_err(e, "ack commit"))?;
    tighten_db_sidecar_perms(&paths.db_path)?;

    Ok(AckResponse {
        protocol_version: PROTOCOL_VERSION,
        ok: true,
        store_incarnation_id: actual_incarnation,
        acknowledged,
        already_acked,
        not_found,
    })
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct AckAllResult {
    pub store_incarnation_id: String,
    pub up_to_cursor: u64,
    pub acknowledged: Vec<u64>,
    pub already_acked: Vec<u64>,
    pub not_found: Vec<u64>,
}

/// Safe paged "ack all unread" (`docs/protocol.md` §4.3):
/// snapshots `(store_incarnation_id, cursor)`, pages with `up_to_cursor: cursor`,
/// passes `expected_store_incarnation_id` on every batch, and reports partial progress on failure.
pub fn ack_all(
    paths: &ProfilePaths,
    caller: &CallerContext,
    consumer_id: &str,
    expected_store_incarnation_id: Option<&str>,
    now: DateTime<Utc>,
) -> Result<AckAllResult> {
    ack_all_with_after_snapshot_hook(
        paths,
        caller,
        consumer_id,
        expected_store_incarnation_id,
        now,
        || Ok(()),
    )
}

/// Same as [`ack_all`], invoking `after_snapshot` immediately after taking the cursor ceiling
/// snapshot (used by tests to inject concurrent post-snapshot publishes).
pub fn ack_all_with_after_snapshot_hook<F>(
    paths: &ProfilePaths,
    caller: &CallerContext,
    consumer_id: &str,
    expected_store_incarnation_id: Option<&str>,
    now: DateTime<Utc>,
    after_snapshot: F,
) -> Result<AckAllResult>
where
    F: FnOnce() -> Result<()>,
{
    let snap = snapshot(paths, caller, consumer_id, None)?;
    if snap.store_health == StoreHealth::Updating {
        return Err(ApiError::new(
            ErrorCode::ServiceUnavailable,
            "Profile store is currently updating; retry ack --all shortly.",
        ));
    }
    let observed_inc = snap.store_incarnation_id.flatten().ok_or_else(|| {
        ApiError::new(
            ErrorCode::StoreIdentityMismatch,
            "Cannot ack --all against an uninitialized store.",
        )
    })?;
    if let Some(expected) = expected_store_incarnation_id
        && expected != observed_inc
    {
        return Err(ApiError::new(
            ErrorCode::StoreIdentityMismatch,
            format!(
                "Expected store incarnation '{}' does not match active store '{}'.",
                crate::validate::sanitize_for_display(expected),
                crate::validate::sanitize_for_display(&observed_inc),
            ),
        )
        .with_details(serde_json::json!({
            "expected_store_incarnation_id": expected,
            "actual_store_incarnation_id": observed_inc,
        })));
    }

    let ceiling = snap.cursor.unwrap_or(0);
    after_snapshot()?;

    let mut after = 0u64;
    let mut all_acked = Vec::new();
    let mut all_already = Vec::new();
    let mut all_not_found = Vec::new();

    loop {
        let page = inbox(
            paths,
            caller,
            &InboxQuery {
                consumer_id: consumer_id.to_string(),
                after_cursor: after,
                up_to_cursor: Some(ceiling),
                limit: MAX_INBOX_LIMIT,
                include_acked: false,
            },
        )?;
        let deliveries = page.deliveries.unwrap_or_default();
        if deliveries.is_empty() {
            break;
        }
        let ids: Vec<u64> = deliveries.iter().map(|d| d.delivery_id).collect();
        let next_after = page.next_after_cursor.unwrap_or(after);
        match ack(paths, caller, &observed_inc, consumer_id, &ids, now) {
            Ok(batch) => {
                all_acked.extend(batch.acknowledged);
                all_already.extend(batch.already_acked);
                all_not_found.extend(batch.not_found);
            }
            Err(err) => {
                let mut details = err.details.unwrap_or_else(|| serde_json::json!({}));
                if let Some(map) = details.as_object_mut() {
                    map.insert("partial_acknowledged".into(), serde_json::json!(all_acked));
                }
                return Err(ApiError {
                    code: err.code,
                    retryable: err.retryable,
                    message: err.message,
                    details: Some(details),
                });
            }
        }
        if !page.has_more.unwrap_or(false) || next_after <= after {
            break;
        }
        after = next_after;
    }

    Ok(AckAllResult {
        store_incarnation_id: observed_inc,
        up_to_cursor: ceiling,
        acknowledged: all_acked,
        already_acked: all_already,
        not_found: all_not_found,
    })
}

/// Online SQLite backup to `dest_path` (`0o600`).
pub fn backup_store(paths: &ProfilePaths, dest_path: &Path) -> Result<String> {
    let _read_guard = match paths.try_acquire_read_migrate_lock()? {
        ReadLockState::Updating => {
            return Err(ApiError::new(
                ErrorCode::ServiceUnavailable,
                "Profile store is currently under maintenance (updating); retry backup shortly.",
            ));
        }
        ReadLockState::Acquired(guard) => Some(guard),
        ReadLockState::NoLockFile => None,
    };
    if !path_exists_checked(&paths.db_path)? {
        return Err(ApiError::new(
            ErrorCode::NotFound,
            "Cannot back up an uninitialized profile store.",
        ));
    }
    let (src_conn, meta) = open_readonly_checked(&paths.db_path, false)?;
    if let Some(parent) = dest_path.parent()
        && !parent.as_os_str().is_empty()
        && !parent.exists()
    {
        fs::create_dir_all(parent).map_err(|e| {
            ApiError::new(
                ErrorCode::StoreUnreadable,
                format!(
                    "Failed to create backup directory '{}': {}",
                    parent.display(),
                    e
                ),
            )
        })?;
    }
    let _ = open_private_rw(dest_path)?;
    let mut dst_conn =
        Connection::open(dest_path).map_err(|e| map_sqlite_err(e, "open backup destination"))?;
    let backup = rusqlite::backup::Backup::new(&src_conn, &mut dst_conn)
        .map_err(|e| map_sqlite_err(e, "init sqlite backup"))?;
    backup
        .run_to_completion(100, StdDuration::from_millis(10), None)
        .map_err(|e| map_sqlite_err(e, "run sqlite backup"))?;
    set_file_private_perms(dest_path)?;
    Ok(meta.store_incarnation_id)
}

/// Restores a backup SQLite store into `paths` under `migrate.lock` and **rotates `store_incarnation_id`**
/// so callers holding pre-restore cursors fail closed with `store_identity_mismatch` and rebaseline explicitly.
pub fn restore_store(paths: &ProfilePaths, src_path: &Path) -> Result<RestoreResult> {
    if !src_path.exists() {
        return Err(ApiError::new(
            ErrorCode::NotFound,
            format!("Backup file '{}' does not exist.", src_path.display()),
        ));
    }
    // Validate backup file (including PRAGMA quick_check) before touching live store.
    let (src_conn, _src_meta) = open_readonly_checked(src_path, true)?;

    let _guard = paths.acquire_exclusive_migrate_lock()?;

    let previous = if paths.db_path.exists() {
        open_readonly_checked(&paths.db_path, false)
            .ok()
            .map(|(_, m)| m.store_incarnation_id)
    } else {
        None
    };

    let staging_path = paths.profile_dir.join("inbox.sqlite3.restore.tmp");
    let _ = fs::remove_file(&staging_path);
    let _ = open_private_rw(&staging_path)?;
    {
        let mut staging_conn = Connection::open(&staging_path)
            .map_err(|e| map_sqlite_err(e, "open restore staging"))?;
        let backup = rusqlite::backup::Backup::new(&src_conn, &mut staging_conn)
            .map_err(|e| map_sqlite_err(e, "init restore copy"))?;
        backup
            .run_to_completion(100, StdDuration::from_millis(10), None)
            .map_err(|e| map_sqlite_err(e, "copy backup into staging"))?;
    }
    drop(src_conn);

    let new_incarnation = generate_prefixed_id("store_")?;
    {
        let mut staging_conn = Connection::open(&staging_path)
            .map_err(|e| map_sqlite_err(e, "open staging for incarnation rotation"))?;
        configure_rw_connection(&staging_conn)?;
        enable_wal_mode(&staging_conn)?;
        let meta = validate_existing_store(&staging_conn, false)?;
        if meta.schema_version < SCHEMA_VERSION {
            apply_migrations_to_current_on_conn(&mut staging_conn)?;
        }
        let tx = staging_conn
            .transaction_with_behavior(rusqlite::TransactionBehavior::Immediate)
            .map_err(|e| map_sqlite_err(e, "rotate incarnation begin"))?;
        tx.execute(
            "UPDATE store_meta SET store_incarnation_id = ?1 WHERE singleton = 1",
            params![&new_incarnation],
        )
        .map_err(|e| map_sqlite_err(e, "rotate store_meta incarnation"))?;
        let revoked_at = format_utc_rfc3339(Utc::now());
        tx.execute(
            "UPDATE resume_grants SET state = 'revoked', revoked_at = ?1, revoke_reason = 'store_restored' WHERE state = 'active'",
            params![&revoked_at],
        )
        .map_err(|e| map_sqlite_err(e, "revoke resume grants on restore"))?;
        // Detach backup-captured live leases/attachments and expire unused handoffs on restore so
        // pre-backup live attachments cannot appear to own sessions in the new store incarnation.
        tx.execute(
            "UPDATE session_leases SET owner_attachment_id = NULL, owner_lease_expires_at = NULL, owner_lease_expires_at_ms = NULL, updated_at = ?1",
            params![&revoked_at],
        )
        .map_err(|e| map_sqlite_err(e, "clear live session leases on restore"))?;
        tx.execute(
            "UPDATE attachments SET state = 'detached', detached_at = ?1, updated_at = ?1 WHERE state = 'active'",
            params![&revoked_at],
        )
        .map_err(|e| map_sqlite_err(e, "detach live attachments on restore"))?;
        // Reconcile backup-captured wake attempts so restored sessions are never wedged in flight:
        // - `claimed` (never dispatched) returns to `deferred` + deliveries `pending`;
        // - `dispatching`/`admitted` fails closed to `interrupted` + deliveries `interrupted`
        //   for explicit operator `wake.recover`;
        // - `confirmed` with NULL `turn_outcome` records `unknown` while keeping duplicate suppression.
        tx.execute(
            "UPDATE deliveries SET wake_status = 'pending' \
             WHERE acked_at IS NULL AND delivery_id IN ( \
               SELECT d.delivery_id FROM wake_attempt_deliveries d \
               JOIN wake_attempts a ON a.attempt_id = d.attempt_id \
               WHERE a.state = 'claimed' \
             )",
            [],
        )
        .map_err(|e| map_sqlite_err(e, "requeue claimed deliveries on restore"))?;
        tx.execute(
            "UPDATE wake_attempts \
             SET state = 'deferred', claim_expires_at = NULL, claim_expires_at_ms = NULL, \
                 confirmation_deadline_at = NULL, confirmation_deadline_at_ms = NULL, \
                 reason = 'store_restored', settled_at = ?1, updated_at = ?1 \
             WHERE state = 'claimed'",
            params![&revoked_at],
        )
        .map_err(|e| map_sqlite_err(e, "defer claimed attempts on restore"))?;
        tx.execute(
            "UPDATE deliveries SET wake_status = 'interrupted' \
             WHERE acked_at IS NULL AND delivery_id IN ( \
               SELECT d.delivery_id FROM wake_attempt_deliveries d \
               JOIN wake_attempts a ON a.attempt_id = d.attempt_id \
               WHERE a.state IN ('dispatching', 'admitted') \
             )",
            [],
        )
        .map_err(|e| map_sqlite_err(e, "interrupt dispatching deliveries on restore"))?;
        tx.execute(
            "UPDATE wake_attempts \
             SET state = 'interrupted', confirmation_deadline_at = NULL, confirmation_deadline_at_ms = NULL, \
                 reason = 'store_restored', settled_at = ?1, updated_at = ?1 \
             WHERE state IN ('dispatching', 'admitted')",
            params![&revoked_at],
        )
        .map_err(|e| map_sqlite_err(e, "interrupt dispatching attempts on restore"))?;
        tx.execute(
            "UPDATE wake_attempts \
             SET turn_outcome = 'unknown', reason = COALESCE(reason, 'store_restored'), \
                 settled_at = COALESCE(settled_at, ?1), updated_at = ?1 \
             WHERE state = 'confirmed' AND turn_outcome IS NULL",
            params![&revoked_at],
        )
        .map_err(|e| map_sqlite_err(e, "settle confirmed unknown attempts on restore"))?;
        tx.execute(
            "UPDATE deliveries SET wake_status = 'not_eligible' \
             WHERE acked_at IS NOT NULL AND wake_status = 'claimed'",
            [],
        )
        .map_err(|e| map_sqlite_err(e, "clean acked claimed deliveries on restore"))?;
        tx.execute(
            "UPDATE deliveries SET wake_status = 'suppressed_unconfirmed' \
             WHERE acked_at IS NOT NULL AND wake_status IN ('dispatching', 'admitted')",
            [],
        )
        .map_err(|e| map_sqlite_err(e, "clean acked dispatching deliveries on restore"))?;
        tx.execute("DELETE FROM wake_retry_exemptions", [])
            .map_err(|e| map_sqlite_err(e, "clear wake_retry_exemptions on restore"))?;
        tx.execute("DELETE FROM wake_handoffs WHERE consumed_at IS NULL", [])
            .map_err(|e| map_sqlite_err(e, "clear unconsumed wake handoffs on restore"))?;
        tx.execute(
            "UPDATE resume_detached_launches \
             SET state = 'canceled', reason = 'store_restored', updated_at = ?1, finished_at = ?1 \
             WHERE state IN ('spawning', 'awaiting_attach')",
            params![&revoked_at],
        )
        .map_err(|e| map_sqlite_err(e, "cancel in-flight detached launches on restore"))?;
        tx.commit()
            .map_err(|e| map_sqlite_err(e, "rotate incarnation commit"))?;
        let _ = staging_conn.execute_batch("PRAGMA wal_checkpoint(TRUNCATE);");
    }

    // Remove stale WAL/SHM sidecars of the replaced store before atomic rename.
    let wal = Path::new(&format!("{}-wal", paths.db_path.display())).to_path_buf();
    let shm = Path::new(&format!("{}-shm", paths.db_path.display())).to_path_buf();
    let _ = fs::remove_file(&wal);
    let _ = fs::remove_file(&shm);
    let staging_wal = Path::new(&format!("{}-wal", staging_path.display())).to_path_buf();
    let staging_shm = Path::new(&format!("{}-shm", staging_path.display())).to_path_buf();
    let _ = fs::remove_file(&staging_wal);
    let _ = fs::remove_file(&staging_shm);

    fs::rename(&staging_path, &paths.db_path).map_err(|e| {
        ApiError::new(
            ErrorCode::StoreUnreadable,
            format!("Failed to swap restored store into place: {}", e),
        )
    })?;
    tighten_db_sidecar_perms(&paths.db_path)?;

    Ok(RestoreResult {
        previous_store_incarnation_id: previous,
        store_incarnation_id: new_incarnation,
    })
}

/// Compacts ACKed deliveries older than `retention_days` (optional) and prunes expired deduplication
/// receipts while strictly upholding D7:
/// - `retention_days` MUST be >= 30 days;
/// - receipts whose referenced delivery row still exists are NEVER pruned;
/// - `consumer_cursors` and `sequences` NEVER regress even if the latest delivery row is compacted;
/// - `dedupe_retained_since` advances cleanly to the prune cutoff (never ahead of `now - 30d`).
pub fn prune_dedupe(
    paths: &ProfilePaths,
    retention_days: i64,
    compact_acked_deliveries: bool,
    now: DateTime<Utc>,
) -> Result<PruneResult> {
    if retention_days < MIN_DEDUPE_RETENTION_DAYS {
        return Err(ApiError::new(
            ErrorCode::InvalidPayload,
            format!(
                "Deduplication retention must be at least {} days (got {}).",
                MIN_DEDUPE_RETENTION_DAYS, retention_days
            ),
        ));
    }
    if !path_exists_checked(&paths.db_path)? {
        return Err(ApiError::new(
            ErrorCode::NotFound,
            "Cannot prune an uninitialized profile store.",
        ));
    }

    let _shared_lock = paths.acquire_shared_migrate_lock()?;
    let (mut conn, meta) = open_existing_rw_checked(&paths.db_path, false)?;
    let tx = conn
        .transaction_with_behavior(rusqlite::TransactionBehavior::Immediate)
        .map_err(|e| map_sqlite_err(e, "prune begin immediate"))?;

    let (store_incarnation_id, current_floor_str): (String, String) = tx
        .query_row(
            "SELECT store_incarnation_id, dedupe_retained_since FROM store_meta WHERE singleton = 1",
            [],
            |row| Ok((row.get(0)?, row.get(1)?)),
        )
        .map_err(|e| map_sqlite_err(e, "prune read store_meta"))?;

    let cutoff = now - Duration::days(retention_days);
    let cutoff_ms = cutoff.timestamp_millis();

    let deliveries_compacted = if compact_acked_deliveries {
        tx.execute(
            "DELETE FROM deliveries WHERE acked_at IS NOT NULL AND accepted_at_unix_ms < ?1",
            params![cutoff_ms],
        )
        .map_err(|e| map_sqlite_err(e, "compact acked deliveries"))? as u64
    } else {
        0
    };

    if meta.schema_version >= 3 {
        tx.execute(
            "DELETE FROM wake_suppressions WHERE recorded_at_ms < ?1",
            params![cutoff_ms],
        )
        .map_err(|e| map_sqlite_err(e, "prune expired wake_suppressions"))?;
    }
    if meta.schema_version >= 4 {
        tx.execute(
            "DELETE FROM resume_launch_log WHERE launched_at_unix_ms < ?1",
            params![cutoff_ms],
        )
        .map_err(|e| map_sqlite_err(e, "prune expired resume_launch_log"))?;
    }
    if meta.schema_version >= 5 {
        tx.execute(
            "DELETE FROM resume_detached_launches \
             WHERE created_at_unix_ms < ?1 AND state NOT IN ('spawning', 'awaiting_attach')",
            params![cutoff_ms],
        )
        .map_err(|e| map_sqlite_err(e, "prune expired resume_detached_launches"))?;
    }

    // Only prune receipts whose acceptance AND occurred_at are strictly older than `cutoff_ms`,
    // guaranteeing that any retry of a pruned receipt has `occurred_at < dedupe_retained_since`
    // and is quarantined rather than waking freshly.
    let receipts_pruned = tx
        .execute(
            "DELETE FROM dedupe_receipts \
             WHERE accepted_at_unix_ms < ?1 \
               AND occurred_at_unix_ms < ?1 \
               AND NOT EXISTS (SELECT 1 FROM deliveries d WHERE d.delivery_id = dedupe_receipts.delivery_id)",
            params![cutoff_ms],
        )
        .map_err(|e| map_sqlite_err(e, "prune expired dedupe receipts"))? as u64;

    let current_floor = DateTime::parse_from_rfc3339(&current_floor_str)
        .map_err(|_| {
            ApiError::new(
                ErrorCode::CorruptStore,
                "Corrupt dedupe_retained_since in store_meta.",
            )
        })?
        .with_timezone(&Utc);
    let max_allowed_floor = now - Duration::days(MIN_DEDUPE_RETENTION_DAYS);
    let effective_cutoff = cutoff.min(max_allowed_floor);
    let new_floor = if receipts_pruned > 0 || effective_cutoff > current_floor {
        current_floor.max(effective_cutoff)
    } else {
        current_floor
    };
    let new_floor_str = format_utc_rfc3339(new_floor);

    tx.execute(
        "UPDATE store_meta SET dedupe_retained_since = ?1 WHERE singleton = 1",
        params![&new_floor_str],
    )
    .map_err(|e| map_sqlite_err(e, "update dedupe_retained_since"))?;

    tx.commit().map_err(|e| map_sqlite_err(e, "prune commit"))?;
    tighten_db_sidecar_perms(&paths.db_path)?;

    Ok(PruneResult {
        store_incarnation_id,
        deliveries_compacted,
        receipts_pruned,
        dedupe_retained_since: new_floor_str,
    })
}

fn row_to_summary(row: &Row<'_>) -> rusqlite::Result<Result<DeliverySummary>> {
    let delivery_id: i64 = row.get(0)?;
    let event_id: String = row.get(1)?;
    let producer_namespace: String = row.get(2)?;
    let requested_policy_s: String = row.get(3)?;
    let effective_policy_s: String = row.get(4)?;
    let target_kind_s: String = row.get(5)?;
    let pinned_harness: Option<String> = row.get(6)?;
    let pinned_host_profile: Option<String> = row.get(7)?;
    let pinned_session_id: Option<String> = row.get(8)?;
    let quarantine_reason: Option<String> = row.get(9)?;
    let downgrade_reason: Option<String> = row.get(10)?;
    let occurrence_id: Option<String> = row.get(11)?;
    let wake_status_s: String = row.get(12)?;
    let kind: String = row.get(13)?;
    let occurred_at: String = row.get(14)?;
    let subject_ref: String = row.get(15)?;
    let summary: String = row.get(16)?;
    let acked_at: Option<String> = row.get(17)?;

    let parsed = (|| -> Result<DeliverySummary> {
        let target_kind = TargetKind::from_str(&target_kind_s)?;
        let pinned_session_ref = match (
            target_kind,
            pinned_harness,
            pinned_host_profile,
            pinned_session_id,
        ) {
            (TargetKind::Session, Some(h), Some(hp), Some(sid)) => Some(SessionRef {
                harness: h,
                host_profile: hp,
                session_id: sid,
            }),
            (TargetKind::Consumer, None, None, None) => None,
            _ => {
                return Err(ApiError::new(
                    ErrorCode::CorruptStore,
                    "Inconsistent target_kind / pinned_session_ref columns in deliveries table.",
                ));
            }
        };
        Ok(DeliverySummary {
            delivery_id: delivery_id as u64,
            event_id,
            producer_namespace,
            requested_policy: Policy::from_str(&requested_policy_s)?,
            effective_policy: Policy::from_str(&effective_policy_s)?,
            target_kind,
            pinned_session_ref,
            quarantine_reason,
            downgrade_reason,
            occurrence_id,
            wake_status: WakeStatus::from_str(&wake_status_s)?,
            kind,
            occurred_at,
            subject_ref,
            summary,
            acked_at,
        })
    })();
    Ok(parsed)
}

fn row_to_detail(row: &Row<'_>) -> rusqlite::Result<Result<DeliveryDetail>> {
    let delivery_id: i64 = row.get(0)?;
    let event_id: String = row.get(1)?;
    let consumer_id: String = row.get(2)?;
    let producer_namespace: String = row.get(3)?;
    let requested_policy_s: String = row.get(4)?;
    let effective_policy_s: String = row.get(5)?;
    let target_kind_s: String = row.get(6)?;
    let pinned_harness: Option<String> = row.get(7)?;
    let pinned_host_profile: Option<String> = row.get(8)?;
    let pinned_session_id: Option<String> = row.get(9)?;
    let quarantine_reason: Option<String> = row.get(10)?;
    let downgrade_reason: Option<String> = row.get(11)?;
    let occurrence_id: Option<String> = row.get(12)?;
    let wake_status_s: String = row.get(13)?;
    let kind: String = row.get(14)?;
    let occurred_at: String = row.get(15)?;
    let subject_ref: String = row.get(16)?;
    let summary: String = row.get(17)?;
    let details_json: String = row.get(18)?;
    let acked_at: Option<String> = row.get(19)?;

    let parsed = (|| -> Result<DeliveryDetail> {
        let target_kind = TargetKind::from_str(&target_kind_s)?;
        let pinned_session_ref = match (
            target_kind,
            pinned_harness,
            pinned_host_profile,
            pinned_session_id,
        ) {
            (TargetKind::Session, Some(h), Some(hp), Some(sid)) => Some(SessionRef {
                harness: h,
                host_profile: hp,
                session_id: sid,
            }),
            (TargetKind::Consumer, None, None, None) => None,
            _ => {
                return Err(ApiError::new(
                    ErrorCode::CorruptStore,
                    "Inconsistent target_kind / pinned_session_ref columns in deliveries table.",
                ));
            }
        };
        let details_val: Value = serde_json::from_str(&details_json).map_err(|_| {
            ApiError::new(
                ErrorCode::CorruptStore,
                "Corrupt details_json in deliveries table.",
            )
        })?;
        let details: Map<String, Value> = match details_val {
            Value::Object(m) => m,
            _ => {
                return Err(ApiError::new(
                    ErrorCode::CorruptStore,
                    "Expected JSON object in details_json column.",
                ));
            }
        };
        Ok(DeliveryDetail {
            delivery_id: delivery_id as u64,
            event_id,
            consumer_id,
            producer_namespace,
            requested_policy: Policy::from_str(&requested_policy_s)?,
            effective_policy: Policy::from_str(&effective_policy_s)?,
            target_kind,
            pinned_session_ref,
            quarantine_reason,
            downgrade_reason,
            occurrence_id,
            wake_status: WakeStatus::from_str(&wake_status_s)?,
            kind,
            occurred_at,
            subject_ref,
            summary,
            details,
            acked_at,
        })
    })();
    Ok(parsed)
}
