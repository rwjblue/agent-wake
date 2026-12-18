use chrono::{DateTime, Utc};
use rusqlite::{OptionalExtension, params};
use serde::{Deserialize, Serialize};
use serde_json::{Map, Value};
use std::fs;
use std::io::Write;
use std::process::{Command, Stdio};
use std::str::FromStr;
#[cfg(unix)]
use std::sync::atomic::AtomicI32;
use std::sync::atomic::{AtomicBool, Ordering};
use std::thread;
use std::time::{Duration as StdDuration, Instant};

use crate::error::{ApiError, ErrorCode, Result};
use crate::jcs::{canonical_publish_digest, canonicalize_jcs};
use crate::model::{
    DaemonPhase, EventInput, MAX_SAFE_INT, PROTOCOL_VERSION, Policy, TargetKind, TargetScope,
};
use crate::paths::{
    ProfilePaths, ReadLockState, open_private_rw, path_exists_checked, set_file_private_perms,
};
use crate::store::{
    format_utc_rfc3339, generate_prefixed_id, map_sqlite_err, open_existing_latest_rw,
    open_readonly_checked, tighten_db_sidecar_perms,
};
use crate::timers::reconstruct_session_ref;

pub const DEFAULT_POLL_INTERVAL_MS: u64 = 1000;
pub const MIN_POLL_INTERVAL_MS: u64 = 50;
pub const MAX_POLL_INTERVAL_MS: u64 = 60_000;
const SCHEDULER_PRODUCER_NAMESPACE: &str = "agent-wake:scheduler";

static STOP_REQUESTED: AtomicBool = AtomicBool::new(false);

#[cfg(unix)]
static STOP_PIPE_WRITE_FD: AtomicI32 = AtomicI32::new(-1);

#[cfg(unix)]
#[inline]
unsafe fn get_errno() -> libc::c_int {
    #[cfg(any(target_os = "linux", target_os = "android"))]
    unsafe {
        *libc::__errno_location()
    }
    #[cfg(any(
        target_os = "macos",
        target_os = "ios",
        target_os = "freebsd",
        target_os = "openbsd",
        target_os = "netbsd",
        target_os = "dragonfly"
    ))]
    unsafe {
        *libc::__error()
    }
}

#[cfg(unix)]
#[inline]
unsafe fn set_errno(val: libc::c_int) {
    #[cfg(any(target_os = "linux", target_os = "android"))]
    unsafe {
        *libc::__errno_location() = val;
    }
    #[cfg(any(
        target_os = "macos",
        target_os = "ios",
        target_os = "freebsd",
        target_os = "openbsd",
        target_os = "netbsd",
        target_os = "dragonfly"
    ))]
    unsafe {
        *libc::__error() = val;
    }
}

#[cfg(unix)]
extern "C" fn handle_stop_signal(_sig: libc::c_int) {
    let saved_errno = unsafe { get_errno() };
    STOP_REQUESTED.store(true, Ordering::SeqCst);
    let fd = STOP_PIPE_WRITE_FD.load(Ordering::Acquire);
    if fd >= 0 {
        let byte: u8 = b's';
        unsafe {
            let _ = libc::write(fd, (&byte as *const u8).cast(), 1);
        }
    }
    unsafe { set_errno(saved_errno) };
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct FiredTimerOutcome {
    pub timer_id: String,
    pub occurrence_id: String,
    pub consumer_id: String,
    pub delivery_id: u64,
    pub event_id: String,
    pub requested_policy: Policy,
    pub effective_policy: Policy,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub downgrade_reason: Option<String>,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct ExpiredTimerOutcome {
    pub timer_id: String,
    pub occurrence_id: String,
    pub consumer_id: String,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct SkippedTimerError {
    pub timer_id: String,
    pub code: String,
    pub message: String,
}

#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct TickResult {
    pub protocol_version: u64,
    pub ok: bool,
    pub observed_at: String,
    pub fired: Vec<FiredTimerOutcome>,
    pub expired: Vec<ExpiredTimerOutcome>,
    pub grants_revoked: u64,
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub errors: Vec<SkippedTimerError>,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct SchedulerStatusResponse {
    pub protocol_version: u64,
    pub ok: bool,
    pub wake_profile: String,
    pub daemon_phase: DaemonPhase,
    pub lock_held: bool,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub pid: Option<u32>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub next_fire_at: Option<String>,
    pub active_timers: u64,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct SchedulerStartResponse {
    pub protocol_version: u64,
    pub ok: bool,
    pub wake_profile: String,
    pub started: bool,
    pub pid: u32,
    pub daemon_phase: DaemonPhase,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct SchedulerStopResponse {
    pub protocol_version: u64,
    pub ok: bool,
    pub wake_profile: String,
    pub stopped: bool,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub pid: Option<u32>,
    pub daemon_phase: DaemonPhase,
}

#[derive(Debug, Clone, Copy)]
pub struct RunOptions {
    pub poll_interval_ms: u64,
    pub max_runtime_ms: Option<u64>,
}

impl Default for RunOptions {
    fn default() -> Self {
        Self {
            poll_interval_ms: DEFAULT_POLL_INTERVAL_MS,
            max_runtime_ms: None,
        }
    }
}

/// Evaluates and settles all currently due or expired one-shot timers at `now`.
///
/// Each timer settles inside its own `BEGIN IMMEDIATE` SQLite transaction using a conditional
/// `UPDATE timers SET state = ? WHERE timer_id = ? AND state = 'scheduled'`, guaranteeing exact
/// once-only firing/expiry and atomic serialization against concurrent `timers.cancel` or a
/// second scheduler contender.
///
/// Creates zero files when the store is uninitialized.
pub fn tick_due_timers(paths: &ProfilePaths, now: DateTime<Utc>) -> Result<TickResult> {
    tick_due_timers_with_before_settle_hook(paths, now, |_| Ok(()))
}

/// Same as [`tick_due_timers`], invoking `before_settle` with each candidate `timer_id` immediately
/// before opening its `BEGIN IMMEDIATE` settle transaction (used by tests to inject races).
pub fn tick_due_timers_with_before_settle_hook<F>(
    paths: &ProfilePaths,
    now: DateTime<Utc>,
    mut before_settle: F,
) -> Result<TickResult>
where
    F: FnMut(&str) -> Result<()>,
{
    let now_str = format_utc_rfc3339(now);
    let now_ms = now.timestamp_millis();

    if !path_exists_checked(&paths.db_path)? {
        return Ok(TickResult {
            protocol_version: PROTOCOL_VERSION,
            ok: true,
            observed_at: now_str,
            fired: Vec::new(),
            expired: Vec::new(),
            grants_revoked: 0,
            errors: Vec::new(),
        });
    }

    let (_shared_lock, mut conn, _meta) = open_existing_latest_rw(paths)?;

    let candidate_ids: Vec<String> = {
        let mut stmt = conn
            .prepare(
                "SELECT timer_id FROM timers \
                 WHERE state = 'scheduled' \
                   AND (fire_at_unix_ms <= ?1 OR (expires_at_unix_ms IS NOT NULL AND expires_at_unix_ms < ?1)) \
                 ORDER BY fire_at_unix_ms ASC, created_at_unix_ms ASC, timer_id ASC",
            )
            .map_err(|e| map_sqlite_err(e, "scheduler query due candidates"))?;
        let rows = stmt
            .query_map(params![now_ms], |r| r.get::<_, String>(0))
            .map_err(|e| map_sqlite_err(e, "scheduler map due candidates"))?;
        let mut out = Vec::new();
        for r in rows {
            out.push(r.map_err(|e| map_sqlite_err(e, "scheduler read due candidate"))?);
        }
        out
    };

    let mut fired = Vec::new();
    let mut expired = Vec::new();
    let mut errors = Vec::new();

    for timer_id in candidate_ids {
        before_settle(&timer_id)?;
        match settle_single_timer(&mut conn, &timer_id, now, &now_str, now_ms) {
            Ok(SettleOutcome::Skipped) => {}
            Ok(SettleOutcome::Fired(outcome)) => fired.push(outcome),
            Ok(SettleOutcome::Expired(outcome)) => expired.push(outcome),
            Err(err) if err.code == ErrorCode::CorruptStore && err.details.is_none() => {
                // Row-level corrupt column data: isolate this timer so healthy reminders behind it
                // continue firing and the resident scheduler never crash-loops.
                eprintln!(
                    "agent-wake scheduler skipping corrupt timer '{}': {}",
                    timer_id, err.message
                );
                errors.push(SkippedTimerError {
                    timer_id,
                    code: err.code.as_str().to_string(),
                    message: err.message,
                });
            }
            Err(err) => return Err(err),
        }
    }

    // Revoke any active resume grants whose grace window has elapsed (`docs/protocol.md` §6.3.3).
    // Check read-only first so idle ticks perform zero write transactions.
    let has_expired_grants: bool = conn
        .query_row(
            "SELECT 1 FROM resume_grants WHERE state = 'active' AND grant_expires_at_unix_ms < ?1 LIMIT 1",
            params![now_ms],
            |_| Ok(true),
        )
        .optional()
        .map_err(|e| map_sqlite_err(e, "scheduler check expired grants"))?
        .unwrap_or(false);

    let grants_revoked = if has_expired_grants {
        let tx = conn
            .transaction_with_behavior(rusqlite::TransactionBehavior::Immediate)
            .map_err(|e| map_sqlite_err(e, "scheduler revoke grants begin"))?;
        let n = tx
            .execute(
                "UPDATE resume_grants SET state = 'revoked', revoked_at = ?1, revoke_reason = 'grant_expired' \
                 WHERE state = 'active' AND grant_expires_at_unix_ms < ?2",
                params![&now_str, now_ms],
            )
            .map_err(|e| map_sqlite_err(e, "scheduler revoke expired grants"))? as u64;
        tx.commit()
            .map_err(|e| map_sqlite_err(e, "scheduler revoke grants commit"))?;
        n
    } else {
        0
    };

    if !fired.is_empty() || !expired.is_empty() || grants_revoked > 0 {
        tighten_db_sidecar_perms(&paths.db_path)?;
    }
    drop(conn);
    drop(_shared_lock);

    // Also sweep any detached interactive launches whose attach timeout has elapsed so both
    // `scheduler tick` and `scheduler run` release stale in-flight locks cleanly.
    let _ = crate::resume::sweep_timed_out_detached_launches(paths, now);

    Ok(TickResult {
        protocol_version: PROTOCOL_VERSION,
        ok: true,
        observed_at: now_str,
        fired,
        expired,
        grants_revoked,
        errors,
    })
}

enum SettleOutcome {
    Skipped,
    Fired(FiredTimerOutcome),
    Expired(ExpiredTimerOutcome),
}

struct TimerRowForSettle {
    occurrence_id: String,
    consumer_id: String,
    target_kind: String,
    pinned_harness: Option<String>,
    pinned_host_profile: Option<String>,
    pinned_session_id: Option<String>,
    requested_policy: String,
    allow_late_open_wake: i64,
    resume_grant_id: Option<String>,
    payload_kind: String,
    payload_subject_ref: String,
    payload_summary: String,
    payload_details_json: String,
    fire_at_unix_ms: i64,
    grace_until_unix_ms: i64,
    expires_at_unix_ms: Option<i64>,
    state: String,
}

fn settle_single_timer(
    conn: &mut rusqlite::Connection,
    timer_id: &str,
    now: DateTime<Utc>,
    now_str: &str,
    now_ms: i64,
) -> Result<SettleOutcome> {
    let tx = conn
        .transaction_with_behavior(rusqlite::TransactionBehavior::Immediate)
        .map_err(|e| map_sqlite_err(e, "scheduler settle begin immediate"))?;

    let row_opt: Option<TimerRowForSettle> = tx
        .query_row(
            "SELECT occurrence_id, consumer_id, target_kind, pinned_harness, pinned_host_profile, \
                    pinned_session_id, requested_policy, allow_late_open_wake, resume_grant_id, \
                    payload_kind, payload_subject_ref, payload_summary, payload_details_json, \
                    fire_at_unix_ms, grace_until_unix_ms, expires_at_unix_ms, state \
             FROM timers WHERE timer_id = ?1",
            params![timer_id],
            |r| {
                Ok(TimerRowForSettle {
                    occurrence_id: r.get(0)?,
                    consumer_id: r.get(1)?,
                    target_kind: r.get(2)?,
                    pinned_harness: r.get(3)?,
                    pinned_host_profile: r.get(4)?,
                    pinned_session_id: r.get(5)?,
                    requested_policy: r.get(6)?,
                    allow_late_open_wake: r.get(7)?,
                    resume_grant_id: r.get(8)?,
                    payload_kind: r.get(9)?,
                    payload_subject_ref: r.get(10)?,
                    payload_summary: r.get(11)?,
                    payload_details_json: r.get(12)?,
                    fire_at_unix_ms: r.get(13)?,
                    grace_until_unix_ms: r.get(14)?,
                    expires_at_unix_ms: r.get(15)?,
                    state: r.get(16)?,
                })
            },
        )
        .optional()
        .map_err(|e| map_sqlite_err(e, "scheduler read timer row"))?;

    let Some(row) = row_opt else {
        tx.commit()
            .map_err(|e| map_sqlite_err(e, "scheduler skip missing commit"))?;
        return Ok(SettleOutcome::Skipped);
    };

    if row.state != "scheduled" {
        tx.commit()
            .map_err(|e| map_sqlite_err(e, "scheduler skip settled commit"))?;
        return Ok(SettleOutcome::Skipped);
    }

    // 1. Expired: `expires_at IS NOT NULL AND now > expires_at` (strictly greater; inclusive boundary).
    if let Some(exp_ms) = row.expires_at_unix_ms
        && now_ms > exp_ms
    {
        let changed = tx
            .execute(
                "UPDATE timers SET state = 'expired', settled_at = ?1, settled_at_unix_ms = ?2 \
                 WHERE timer_id = ?3 AND state = 'scheduled'",
                params![now_str, now_ms, timer_id],
            )
            .map_err(|e| map_sqlite_err(e, "scheduler expire timer"))?;
        if changed == 0 {
            tx.commit()
                .map_err(|e| map_sqlite_err(e, "scheduler expire race commit"))?;
            return Ok(SettleOutcome::Skipped);
        }
        if let Some(grant_id) = &row.resume_grant_id {
            tx.execute(
                "UPDATE resume_grants SET state = 'revoked', revoked_at = ?1, revoke_reason = 'timer_expired' \
                 WHERE grant_id = ?2 AND state = 'active'",
                params![now_str, grant_id],
            )
            .map_err(|e| map_sqlite_err(e, "scheduler revoke grant on expire"))?;
        }
        tx.commit()
            .map_err(|e| map_sqlite_err(e, "scheduler expire commit"))?;
        return Ok(SettleOutcome::Expired(ExpiredTimerOutcome {
            timer_id: timer_id.to_string(),
            occurrence_id: row.occurrence_id,
            consumer_id: row.consumer_id,
        }));
    }

    // 2. Not yet due: `now < fire_at`.
    if now_ms < row.fire_at_unix_ms {
        tx.commit()
            .map_err(|e| map_sqlite_err(e, "scheduler not due commit"))?;
        return Ok(SettleOutcome::Skipped);
    }

    // 3. Due (`now >= fire_at` and not expired): evaluate grace window (`now <= grace_until` inclusive)
    //    and verify any required resume grant is still active (e.g., not revoked by store restore).
    let requested_policy = Policy::from_str(&row.requested_policy).map_err(|_| {
        ApiError::new(
            ErrorCode::CorruptStore,
            "Corrupt requested_policy column in timers table.",
        )
    })?;
    let allow_late_open_wake = row.allow_late_open_wake != 0;
    let within_grace = now_ms <= row.grace_until_unix_ms;

    let grant_is_active = if requested_policy == Policy::ResumeIfClosed {
        match &row.resume_grant_id {
            Some(gid) => {
                let st: Option<String> = tx
                    .query_row(
                        "SELECT state FROM resume_grants WHERE grant_id = ?1",
                        params![gid],
                        |r| r.get(0),
                    )
                    .optional()
                    .map_err(|e| map_sqlite_err(e, "scheduler check resume_grant state"))?;
                st.as_deref() == Some("active")
            }
            None => false,
        }
    } else {
        false
    };

    let (effective_policy, downgrade_reason, revoke_grant): (Policy, Option<&'static str>, bool) =
        if within_grace {
            if requested_policy == Policy::ResumeIfClosed && !grant_is_active {
                (Policy::WakeIfOpen, Some("resume_grant_revoked"), false)
            } else {
                (requested_policy, None, false)
            }
        } else {
            match requested_policy {
                Policy::InboxOnly => (Policy::InboxOnly, None, false),
                Policy::Notify => (Policy::Notify, None, false),
                Policy::WakeIfOpen => {
                    if allow_late_open_wake {
                        (Policy::WakeIfOpen, None, false)
                    } else {
                        (Policy::Notify, Some("late_beyond_grace"), false)
                    }
                }
                Policy::ResumeIfClosed => {
                    if allow_late_open_wake {
                        (Policy::WakeIfOpen, Some("late_beyond_grace"), true)
                    } else {
                        (Policy::Notify, Some("late_beyond_grace"), true)
                    }
                }
            }
        };

    let changed = tx
        .execute(
            "UPDATE timers SET state = 'fired', settled_at = ?1, settled_at_unix_ms = ?2, downgrade_reason = ?3 \
             WHERE timer_id = ?4 AND state = 'scheduled'",
            params![now_str, now_ms, downgrade_reason, timer_id],
        )
        .map_err(|e| map_sqlite_err(e, "scheduler mark fired"))?;
    if changed == 0 {
        tx.commit()
            .map_err(|e| map_sqlite_err(e, "scheduler fire race commit"))?;
        return Ok(SettleOutcome::Skipped);
    }

    let pinned_session_ref = reconstruct_session_ref(
        &row.target_kind,
        row.pinned_harness.clone(),
        row.pinned_host_profile.clone(),
        row.pinned_session_id.clone(),
    )?;
    let target_scope = match &pinned_session_ref {
        None => TargetScope::Consumer,
        Some(sr) => TargetScope::Session(sr.clone()),
    };
    let target_kind = TargetKind::from_str(&row.target_kind).map_err(|_| {
        ApiError::new(
            ErrorCode::CorruptStore,
            "Corrupt target_kind column in timers table.",
        )
    })?;

    let mut details: Map<String, Value> = match serde_json::from_str(&row.payload_details_json) {
        Ok(Value::Object(m)) => m,
        _ => {
            return Err(ApiError::new(
                ErrorCode::CorruptStore,
                "Corrupt payload_details_json in timers table.",
            ));
        }
    };
    details.insert("timer_id".into(), Value::String(timer_id.to_string()));
    details.insert(
        "occurrence_id".into(),
        Value::String(row.occurrence_id.clone()),
    );

    let event = EventInput {
        kind: row.payload_kind.clone(),
        occurred_at: now_str.to_string(),
        subject_ref: row.payload_subject_ref.clone(),
        summary: row.payload_summary.clone(),
        details,
    };

    let (_canonical_jcs, canonical_sha256) =
        canonical_publish_digest(&event, requested_policy, &target_scope)?;
    let details_json = canonicalize_jcs(&Value::Object(event.details.clone()))?;
    let idempotency_key = format!("timer:{}", row.occurrence_id);
    let wake_status = effective_policy.initial_wake_status();

    let next_id: i64 = tx
        .query_row(
            "UPDATE sequences SET last_value = last_value + 1 WHERE name = 'delivery_id' RETURNING last_value",
            [],
            |r| r.get(0),
        )
        .map_err(|e| map_sqlite_err(e, "scheduler allocate delivery_id"))?;
    if next_id <= 0 || (next_id as u64) > MAX_SAFE_INT {
        return Err(ApiError::new(
            ErrorCode::CorruptStore,
            "Monotonic delivery_id sequence exceeded safe integer bounds.",
        ));
    }

    let event_id = generate_prefixed_id("evt_")?;
    let accepted_at_unix_ms = now.timestamp_millis();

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
            NULL, ?9, ?10, ?11,
            ?12, ?13, ?14, ?15,
            ?16, ?17, ?18, ?19, ?20, ?21,
            ?22, ?23, NULL
        )",
        params![
            next_id,
            &event_id,
            &row.consumer_id,
            SCHEDULER_PRODUCER_NAMESPACE,
            &idempotency_key,
            &canonical_sha256,
            requested_policy.as_str(),
            effective_policy.as_str(),
            downgrade_reason,
            target_kind.as_str(),
            row.pinned_harness.as_deref(),
            row.pinned_host_profile.as_deref(),
            row.pinned_session_id.as_deref(),
            &row.occurrence_id,
            wake_status.as_str(),
            &event.kind,
            &event.occurred_at,
            accepted_at_unix_ms,
            &event.subject_ref,
            &event.summary,
            &details_json,
            now_str,
            accepted_at_unix_ms,
        ],
    )
    .map_err(|e| map_sqlite_err(e, "scheduler insert delivery"))?;

    tx.execute(
        "INSERT INTO dedupe_receipts (
            producer_namespace, idempotency_key, consumer_id,
            canonical_sha256, delivery_id, event_id, requested_policy, effective_policy,
            quarantine_reason, occurred_at_unix_ms, accepted_at, accepted_at_unix_ms
        ) VALUES (?1, ?2, ?3, ?4, ?5, ?6, ?7, ?8, NULL, ?9, ?10, ?11)",
        params![
            SCHEDULER_PRODUCER_NAMESPACE,
            &idempotency_key,
            &row.consumer_id,
            &canonical_sha256,
            next_id,
            &event_id,
            requested_policy.as_str(),
            effective_policy.as_str(),
            accepted_at_unix_ms,
            now_str,
            accepted_at_unix_ms,
        ],
    )
    .map_err(|e| map_sqlite_err(e, "scheduler insert dedupe_receipt"))?;

    tx.execute(
        "INSERT INTO consumer_cursors (consumer_id, high_water_delivery_id, updated_at) \
         VALUES (?1, ?2, ?3) \
         ON CONFLICT(consumer_id) DO UPDATE SET \
         high_water_delivery_id = MAX(consumer_cursors.high_water_delivery_id, excluded.high_water_delivery_id), \
         updated_at = excluded.updated_at",
        params![&row.consumer_id, next_id, now_str],
    )
    .map_err(|e| map_sqlite_err(e, "scheduler upsert consumer_cursors"))?;

    tx.execute(
        "UPDATE timers SET delivery_id = ?1 WHERE timer_id = ?2",
        params![next_id, timer_id],
    )
    .map_err(|e| map_sqlite_err(e, "scheduler record delivery_id on timer"))?;

    if revoke_grant && let Some(grant_id) = &row.resume_grant_id {
        tx.execute(
            "UPDATE resume_grants SET state = 'revoked', revoked_at = ?1, revoke_reason = 'late_beyond_grace' \
             WHERE grant_id = ?2 AND state = 'active'",
            params![now_str, grant_id],
        )
        .map_err(|e| map_sqlite_err(e, "scheduler revoke late grant"))?;
    }

    tx.commit()
        .map_err(|e| map_sqlite_err(e, "scheduler fire commit"))?;

    Ok(SettleOutcome::Fired(FiredTimerOutcome {
        timer_id: timer_id.to_string(),
        occurrence_id: row.occurrence_id,
        consumer_id: row.consumer_id,
        delivery_id: next_id as u64,
        event_id,
        requested_policy,
        effective_policy,
        downgrade_reason: downgrade_reason.map(str::to_string),
    }))
}

/// Read-only inspection of the earliest pending deadline (`fire_at_unix_ms` and formatted `fire_at`)
/// plus count of scheduled timers. Creates zero files.
pub fn next_scheduled_deadline(paths: &ProfilePaths) -> Result<(Option<(i64, String)>, u64)> {
    let _read_guard = match paths.try_acquire_read_migrate_lock()? {
        ReadLockState::Updating => return Ok((None, 0)),
        ReadLockState::Acquired(g) => Some(g),
        ReadLockState::NoLockFile => None,
    };
    if !path_exists_checked(&paths.db_path)? {
        return Ok((None, 0));
    }
    let (conn, meta) = open_readonly_checked(&paths.db_path, false)?;
    if meta.schema_version < 2 {
        return Ok((None, 0));
    }
    let active_timers: i64 = conn
        .query_row(
            "SELECT COUNT(*) FROM timers WHERE state = 'scheduled'",
            [],
            |r| r.get(0),
        )
        .map_err(|e| map_sqlite_err(e, "scheduler count active timers"))?;
    let next: Option<(i64, String)> = conn
        .query_row(
            "SELECT fire_at_unix_ms, fire_at FROM timers \
             WHERE state = 'scheduled' \
             ORDER BY fire_at_unix_ms ASC, created_at_unix_ms ASC, timer_id ASC LIMIT 1",
            [],
            |r| Ok((r.get(0)?, r.get(1)?)),
        )
        .optional()
        .map_err(|e| map_sqlite_err(e, "scheduler query next fire_at"))?;
    Ok((next, active_timers.max(0) as u64))
}

/// Read-only scheduler status. Creates zero directories, files, or processes.
pub fn status(paths: &ProfilePaths) -> Result<SchedulerStatusResponse> {
    let lock_held = paths.is_scheduler_lock_held()?;
    let daemon_phase = paths.observe_daemon_phase();
    let pid = if lock_held {
        read_scheduler_pid(paths)
    } else {
        None
    };
    let (next, active_timers) = next_scheduled_deadline(paths)?;
    Ok(SchedulerStatusResponse {
        protocol_version: PROTOCOL_VERSION,
        ok: true,
        wake_profile: paths.wake_profile.clone(),
        daemon_phase,
        lock_held,
        pid,
        next_fire_at: next.map(|(_, s)| s),
        active_timers,
    })
}

fn read_scheduler_pid(paths: &ProfilePaths) -> Option<u32> {
    let contents = fs::read_to_string(&paths.daemon_phase_path).ok()?;
    let val: Value = serde_json::from_str(&contents).ok()?;
    if val.get("managed_by").and_then(|v| v.as_str()) != Some("scheduler") {
        return None;
    }
    val.get("pid").and_then(|v| v.as_u64()).map(|p| p as u32)
}

fn write_scheduler_phase(paths: &ProfilePaths, phase: &str, pid: Option<u32>) -> Result<()> {
    paths.ensure_private_dirs()?;
    let mut obj = Map::new();
    obj.insert("phase".into(), Value::String(phase.to_string()));
    obj.insert("managed_by".into(), Value::String("scheduler".to_string()));
    if let Some(p) = pid {
        obj.insert("pid".into(), Value::from(p));
    }
    obj.insert(
        "updated_at".into(),
        Value::String(format_utc_rfc3339(Utc::now())),
    );
    let encoded = serde_json::to_string(&Value::Object(obj)).map_err(|e| {
        ApiError::new(
            ErrorCode::InvalidPayload,
            format!("Failed to serialize daemon-phase.json: {}", e),
        )
    })?;
    let tmp_path = paths.profile_dir.join("daemon-phase.json.tmp");
    {
        let mut file = open_private_rw(&tmp_path)?;
        file.set_len(0).map_err(|e| {
            ApiError::new(
                ErrorCode::StoreUnreadable,
                format!("Failed to truncate daemon-phase.json.tmp: {}", e),
            )
        })?;
        file.write_all(encoded.as_bytes()).map_err(|e| {
            ApiError::new(
                ErrorCode::StoreUnreadable,
                format!("Failed to write daemon-phase.json.tmp: {}", e),
            )
        })?;
        file.sync_all().map_err(|e| {
            ApiError::new(
                ErrorCode::StoreUnreadable,
                format!("Failed to sync daemon-phase.json.tmp: {}", e),
            )
        })?;
    }
    fs::rename(&tmp_path, &paths.daemon_phase_path).map_err(|e| {
        ApiError::new(
            ErrorCode::StoreUnreadable,
            format!("Failed to update daemon-phase.json: {}", e),
        )
    })?;
    set_file_private_perms(&paths.daemon_phase_path)?;
    Ok(())
}

struct SchedulerCleanupGuard {
    paths: ProfilePaths,
}

impl Drop for SchedulerCleanupGuard {
    fn drop(&mut self) {
        let _ = fs::remove_file(&self.paths.scheduler_wake_sock_path);
        let _ = write_scheduler_phase(&self.paths, "offline", None);
    }
}

/// Runs the portable single-profile foreground scheduler loop (`agent-wake scheduler run`).
///
/// Acquires exclusive non-blocking `scheduler.lock` (`lease_held_by_other` if another scheduler
/// already owns this profile), performs an immediate startup recovery sweep, and sleeps on a
/// private `0o600` Unix wake socket capped by `poll_interval_ms` so new CLI schedules wake it
/// promptly while wall-clock jumps and sleep/wake resume are recovered automatically.
pub fn run_foreground(paths: &ProfilePaths, opts: RunOptions) -> Result<()> {
    let poll_ms = opts
        .poll_interval_ms
        .clamp(MIN_POLL_INTERVAL_MS, MAX_POLL_INTERVAL_MS);

    let Some(_lock_guard) = paths.try_acquire_scheduler_lock()? else {
        return Err(ApiError::new(
            ErrorCode::LeaseHeldByOther,
            format!(
                "Another scheduler process already holds '{}' for profile '{}'.",
                paths.scheduler_lock_path.display(),
                paths.wake_profile
            ),
        ));
    };

    #[cfg(unix)]
    let stop_pipe = StopSignalPipe::install()?;
    #[cfg(not(unix))]
    STOP_REQUESTED.store(false, Ordering::SeqCst);

    let _cleanup = SchedulerCleanupGuard {
        paths: paths.clone(),
    };

    #[cfg(unix)]
    let wake_sock = bind_wake_socket(paths);

    write_scheduler_phase(paths, "ready", Some(std::process::id()))?;

    let started = Instant::now();
    let max_runtime = opts.max_runtime_ms.map(StdDuration::from_millis);
    let shutdown_cancel = std::sync::Arc::new(AtomicBool::new(false));
    let mut active_resume_workers: std::collections::HashMap<
        (String, String, String),
        thread::JoinHandle<()>,
    > = std::collections::HashMap::new();

    while !STOP_REQUESTED.load(Ordering::SeqCst) {
        let now = Utc::now();
        let mut had_skipped_errors = false;
        match tick_due_timers(paths, now) {
            Ok(tick) => {
                had_skipped_errors = !tick.errors.is_empty();
            }
            Err(err) if err.retryable => {
                eprintln!(
                    "agent-wake scheduler retryable error ({}): {}",
                    err.code.as_str(),
                    err.message
                );
            }
            Err(err) => {
                shutdown_cancel.store(true, Ordering::SeqCst);
                for (_, handle) in active_resume_workers {
                    let _ = handle.join();
                }
                return Err(err);
            }
        }

        // Reap completed resume workers and dispatch any ready closed-session resumes on
        // per-session threads so long-running child launches never stall timer ticks.
        let finished_keys: Vec<(String, String, String)> = active_resume_workers
            .iter()
            .filter(|(_, h)| h.is_finished())
            .map(|(k, _)| k.clone())
            .collect();
        for key in finished_keys {
            if let Some(handle) = active_resume_workers.remove(&key) {
                let _ = handle.join();
            }
        }
        if !STOP_REQUESTED.load(Ordering::SeqCst) {
            let _ = crate::resume::sweep_timed_out_detached_launches(paths, now);
            dispatch_ready_resumes(
                paths,
                now,
                &mut active_resume_workers,
                std::sync::Arc::clone(&shutdown_cancel),
            );
        }

        if STOP_REQUESTED.load(Ordering::SeqCst) {
            break;
        }
        if let Some(limit) = max_runtime
            && started.elapsed() >= limit
        {
            break;
        }

        let mut wait_ms = poll_ms;
        if !had_skipped_errors
            && let Ok((Some((next_fire_ms, _)), _)) = next_scheduled_deadline(paths)
        {
            let now_ms = Utc::now().timestamp_millis();
            let remaining = (next_fire_ms - now_ms).max(0) as u64;
            wait_ms = wait_ms.min(remaining);
        }
        if let Ok(Some(next_attach_ms)) = crate::resume::next_detached_attach_deadline_ms(paths) {
            let now_ms = Utc::now().timestamp_millis();
            let remaining = (next_attach_ms - now_ms).max(0) as u64;
            wait_ms = wait_ms.min(remaining);
        }
        if let Some(limit) = max_runtime {
            let rem = limit.saturating_sub(started.elapsed()).as_millis() as u64;
            wait_ms = wait_ms.min(rem);
        }

        if wait_ms == 0 {
            continue;
        }

        #[cfg(unix)]
        wait_on_wake_socket(wake_sock.as_ref(), stop_pipe.read_fd, wait_ms);
        #[cfg(not(unix))]
        thread::sleep(StdDuration::from_millis(wait_ms));
    }

    shutdown_cancel.store(true, Ordering::SeqCst);
    for (_, handle) in active_resume_workers {
        let _ = handle.join();
    }

    Ok(())
}

fn dispatch_ready_resumes(
    paths: &ProfilePaths,
    now: DateTime<Utc>,
    active_workers: &mut std::collections::HashMap<
        (String, String, String),
        thread::JoinHandle<()>,
    >,
    shutdown_cancel: std::sync::Arc<AtomicBool>,
) {
    let cfg = match crate::config::ProfileConfig::load_optional(&paths.config_path) {
        Ok(c) => c,
        Err(err) => {
            eprintln!(
                "agent-wake scheduler failed to load config for resume dispatch ({}): {}",
                err.code.as_str(),
                err.message
            );
            return;
        }
    };
    if !cfg.has_enabled_resume_launchers() {
        return;
    }
    let (store_incarnation_id, candidates) =
        match crate::resume::list_ready_resume_candidates(paths, now) {
            Ok(Some(v)) => v,
            Ok(None) => return,
            Err(err) => {
                eprintln!(
                    "agent-wake scheduler failed to inspect pending resumes ({}): {}",
                    err.code.as_str(),
                    err.message
                );
                return;
            }
        };
    for candidate in candidates {
        let key = (
            candidate.session_ref.harness.clone(),
            candidate.session_ref.host_profile.clone(),
            candidate.session_ref.session_id.clone(),
        );
        if active_workers.contains_key(&key) {
            continue;
        }
        let worker_paths = paths.clone();
        let worker_caller = crate::config::CallerContext::InternalScheduler;
        let worker_inc = store_incarnation_id.clone();
        let worker_cancel = std::sync::Arc::clone(&shutdown_cancel);
        let handle = thread::spawn(move || {
            let cancel_check =
                || STOP_REQUESTED.load(Ordering::SeqCst) || worker_cancel.load(Ordering::SeqCst);
            match crate::resume::run_single_candidate_with_cancel(
                &worker_paths,
                &worker_caller,
                &worker_inc,
                &candidate,
                &cancel_check,
            ) {
                Ok(outcome) => {
                    if outcome.outcome != "launched_confirmed"
                        && outcome.outcome != "detached_launched"
                    {
                        eprintln!(
                            "agent-wake scheduler resume delivery #{} ({}): {} ({})",
                            outcome.delivery_id,
                            outcome.occurrence_id,
                            outcome.outcome,
                            outcome.reason.as_deref().unwrap_or("none")
                        );
                    }
                }
                Err(err) => {
                    eprintln!(
                        "agent-wake scheduler resume worker error ({}): {}",
                        err.code.as_str(),
                        err.message
                    );
                }
            }
        });
        active_workers.insert(key, handle);
    }
}

/// Spawns `agent-wake scheduler run` detached in the background for the active profile and waits
/// until `scheduler.lock` is held and `daemon_phase` is `ready`.
pub fn start_background(
    paths: &ProfilePaths,
    poll_interval_ms: u64,
) -> Result<SchedulerStartResponse> {
    if paths.is_scheduler_lock_held()? {
        return Err(ApiError::new(
            ErrorCode::LeaseHeldByOther,
            format!(
                "Scheduler is already running for profile '{}'.",
                paths.wake_profile
            ),
        ));
    }
    paths.ensure_private_dirs()?;
    let exe = std::env::current_exe().map_err(|e| {
        ApiError::new(
            ErrorCode::StoreUnreadable,
            format!("Failed to locate current agent-wake executable: {}", e),
        )
    })?;

    let mut log_file = open_private_rw(&paths.scheduler_log_path)?;
    use std::io::Seek;
    let _ = log_file.seek(std::io::SeekFrom::End(0));
    let mut cmd = Command::new(exe);
    cmd.arg("--state-dir")
        .arg(&paths.state_root)
        .arg("--profile")
        .arg(&paths.wake_profile)
        .arg("scheduler")
        .arg("run")
        .arg("--poll-interval-ms")
        .arg(poll_interval_ms.to_string())
        .stdin(Stdio::null())
        .stdout(Stdio::null())
        .stderr(Stdio::from(log_file));

    #[cfg(unix)]
    {
        use std::os::unix::process::CommandExt;
        unsafe {
            cmd.pre_exec(|| {
                if libc::setsid() == -1 {
                    return Err(std::io::Error::last_os_error());
                }
                // Mark every inherited FD >= 3 FD_CLOEXEC so execve closes leaked pipes/sockets
                // atomically without closing Rust's own CLOEXEC exec-error reporting pipe.
                mark_fds_cloexec_from(3);
                Ok(())
            });
        }
    }

    let mut child = cmd.spawn().map_err(|e| {
        ApiError::new(
            ErrorCode::ServiceUnavailable,
            format!("Failed to spawn background scheduler process: {}", e),
        )
    })?;
    let pid = child.id();

    let deadline = Instant::now() + StdDuration::from_secs(5);
    loop {
        if let Ok(Some(exit_status)) = child.try_wait() {
            if paths.is_scheduler_lock_held()? {
                return Err(ApiError::new(
                    ErrorCode::LeaseHeldByOther,
                    format!(
                        "Another scheduler won scheduler.lock while starting profile '{}'.",
                        paths.wake_profile
                    ),
                ));
            }
            return Err(ApiError::new(
                ErrorCode::ServiceUnavailable,
                format!(
                    "Background scheduler exited prematurely with status {}.",
                    exit_status
                ),
            ));
        }
        // Check our own child's PID in daemon-phase.json first so concurrent `scheduler start`
        // callers never claim success for another winner's PID and don't contend on scheduler.lock
        // while our child is acquiring it.
        if read_scheduler_pid(paths) == Some(pid)
            && paths.is_scheduler_lock_held()?
            && paths.observe_daemon_phase() == DaemonPhase::Ready
        {
            return Ok(SchedulerStartResponse {
                protocol_version: PROTOCOL_VERSION,
                ok: true,
                wake_profile: paths.wake_profile.clone(),
                started: true,
                pid,
                daemon_phase: DaemonPhase::Ready,
            });
        }
        if Instant::now() >= deadline {
            return Err(ApiError::new(
                ErrorCode::ServiceUnavailable,
                "Timed out waiting for background scheduler to acquire scheduler.lock.",
            ));
        }
        thread::sleep(StdDuration::from_millis(25));
    }
}

/// Stops the running scheduler for this profile via `SIGTERM` and waits until `scheduler.lock`
/// is released.
pub fn stop_background(paths: &ProfilePaths) -> Result<SchedulerStopResponse> {
    if !paths.is_scheduler_lock_held()? {
        return Ok(SchedulerStopResponse {
            protocol_version: PROTOCOL_VERSION,
            ok: true,
            wake_profile: paths.wake_profile.clone(),
            stopped: false,
            pid: None,
            daemon_phase: paths.observe_daemon_phase(),
        });
    }

    let Some(pid) = read_scheduler_pid(paths) else {
        return Err(ApiError::new(
            ErrorCode::ServiceUnavailable,
            "scheduler.lock is held, but daemon-phase.json has no managed scheduler PID to stop.",
        ));
    };

    #[cfg(unix)]
    {
        let ret = unsafe { libc::kill(pid as libc::pid_t, libc::SIGTERM) };
        if ret != 0 {
            let err = std::io::Error::last_os_error();
            if err.raw_os_error() != Some(libc::ESRCH) {
                return Err(ApiError::new(
                    ErrorCode::ServiceUnavailable,
                    format!("Failed to signal scheduler PID {}: {}", pid, err),
                ));
            }
        }
    }

    let deadline = Instant::now() + StdDuration::from_secs(5);
    while paths.is_scheduler_lock_held()? {
        if Instant::now() >= deadline {
            return Err(ApiError::new(
                ErrorCode::ServiceUnavailable,
                format!(
                    "Timed out waiting for scheduler PID {} to release scheduler.lock.",
                    pid
                ),
            ));
        }
        thread::sleep(StdDuration::from_millis(20));
    }

    Ok(SchedulerStopResponse {
        protocol_version: PROTOCOL_VERSION,
        ok: true,
        wake_profile: paths.wake_profile.clone(),
        stopped: true,
        pid: Some(pid),
        daemon_phase: paths.observe_daemon_phase(),
    })
}

#[cfg(unix)]
struct StopSignalPipe {
    read_fd: libc::c_int,
    write_fd: libc::c_int,
    prev_sigterm: libc::sigaction,
    prev_sigint: libc::sigaction,
}

#[cfg(unix)]
impl StopSignalPipe {
    fn install() -> Result<Self> {
        let mut fds = [-1 as libc::c_int; 2];
        if unsafe { libc::pipe(fds.as_mut_ptr()) } != 0 {
            let err = std::io::Error::last_os_error();
            return Err(ApiError::new(
                ErrorCode::ServiceUnavailable,
                format!("Failed to create scheduler stop self-pipe: {}", err),
            ));
        }
        let read_fd = fds[0];
        let write_fd = fds[1];
        for &fd in &[read_fd, write_fd] {
            if unsafe { configure_nonblock_cloexec(fd) }.is_err() {
                let err = std::io::Error::last_os_error();
                unsafe {
                    libc::close(read_fd);
                    libc::close(write_fd);
                }
                return Err(ApiError::new(
                    ErrorCode::ServiceUnavailable,
                    format!("Failed to configure scheduler stop self-pipe: {}", err),
                ));
            }
        }

        STOP_REQUESTED.store(false, Ordering::SeqCst);
        STOP_PIPE_WRITE_FD.store(write_fd, Ordering::Release);

        let mut prev_sigterm: libc::sigaction = unsafe { std::mem::zeroed() };
        let mut prev_sigint: libc::sigaction = unsafe { std::mem::zeroed() };
        unsafe {
            let mut sa: libc::sigaction = std::mem::zeroed();
            sa.sa_sigaction = handle_stop_signal as *const () as usize;
            libc::sigemptyset(&mut sa.sa_mask);
            sa.sa_flags = 0;
            libc::sigaction(libc::SIGTERM, &sa, &mut prev_sigterm);
            libc::sigaction(libc::SIGINT, &sa, &mut prev_sigint);
        }

        Ok(Self {
            read_fd,
            write_fd,
            prev_sigterm,
            prev_sigint,
        })
    }
}

#[cfg(unix)]
impl Drop for StopSignalPipe {
    fn drop(&mut self) {
        unsafe {
            libc::sigaction(libc::SIGTERM, &self.prev_sigterm, std::ptr::null_mut());
            libc::sigaction(libc::SIGINT, &self.prev_sigint, std::ptr::null_mut());
        }
        STOP_PIPE_WRITE_FD.swap(-1, Ordering::AcqRel);
        unsafe {
            libc::close(self.read_fd);
            libc::close(self.write_fd);
        }
    }
}

#[cfg(unix)]
unsafe fn configure_nonblock_cloexec(fd: libc::c_int) -> std::result::Result<(), ()> {
    if unsafe { libc::fcntl(fd, libc::F_SETFD, libc::FD_CLOEXEC) } == -1 {
        return Err(());
    }
    let flags = unsafe { libc::fcntl(fd, libc::F_GETFL) };
    if flags == -1 {
        return Err(());
    }
    if unsafe { libc::fcntl(fd, libc::F_SETFL, flags | libc::O_NONBLOCK) } == -1 {
        return Err(());
    }
    Ok(())
}

/// Async-signal-safe helper called in `pre_exec` to mark all inherited FDs >= `min_fd` with
/// `FD_CLOEXEC` so they close atomically on `execve` without closing Rust's exec-error pipe.
#[cfg(unix)]
unsafe fn mark_fds_cloexec_from(min_fd: libc::c_int) {
    #[cfg(target_os = "linux")]
    {
        const CLOSE_RANGE_CLOEXEC: libc::c_uint = 1 << 2;
        let ret = unsafe {
            libc::syscall(
                libc::SYS_close_range,
                min_fd as libc::c_uint,
                libc::c_uint::MAX,
                CLOSE_RANGE_CLOEXEC,
            )
        };
        if ret == 0 {
            return;
        }
    }
    unsafe { mark_fds_cloexec_via_rlimit(min_fd) };
}

#[cfg(unix)]
unsafe fn mark_fds_cloexec_via_rlimit(min_fd: libc::c_int) {
    let limit = unsafe { bounded_nofile_limit(65_536) };
    for fd in min_fd..limit {
        let flags = unsafe { libc::fcntl(fd, libc::F_GETFD) };
        if flags != -1 && (flags & libc::FD_CLOEXEC) == 0 {
            unsafe {
                let _ = libc::fcntl(fd, libc::F_SETFD, flags | libc::FD_CLOEXEC);
            }
        }
    }
}

#[cfg(unix)]
unsafe fn bounded_nofile_limit(cap: libc::c_int) -> libc::c_int {
    let mut rl: libc::rlimit = unsafe { std::mem::zeroed() };
    if unsafe { libc::getrlimit(libc::RLIMIT_NOFILE, &mut rl) } != 0 {
        return 1024.min(cap);
    }
    if rl.rlim_cur == libc::RLIM_INFINITY {
        return cap;
    }
    let cur = i32::try_from(rl.rlim_cur).unwrap_or(cap);
    cur.clamp(3, cap)
}

/// Closes all open file descriptors `>= min_fd` in the current process.
/// Intended for the standalone `agent-wake scheduler run` CLI entrypoint after `execve` so
/// inherited pipes/sockets cannot remain open in a detached background daemon.
#[cfg(unix)]
pub(crate) fn close_inherited_fds_from(min_fd: libc::c_int) {
    let fd_dir = if cfg!(target_os = "linux") {
        "/proc/self/fd"
    } else {
        "/dev/fd"
    };
    if let Ok(entries) = fs::read_dir(fd_dir) {
        let mut to_close = Vec::new();
        for entry in entries.flatten() {
            if let Some(name) = entry.file_name().to_str()
                && let Ok(fd) = name.parse::<libc::c_int>()
                && fd >= min_fd
            {
                to_close.push(fd);
            }
        }
        // Drop the ReadDir handle before closing collected FDs so its own directory FD is closed
        // cleanly first (a subsequent close on that FD simply returns EBADF).
        for fd in to_close {
            unsafe {
                let _ = libc::close(fd);
            }
        }
        return;
    }

    let limit = unsafe { bounded_nofile_limit(65_536) };
    for fd in min_fd..limit {
        unsafe {
            let _ = libc::close(fd);
        }
    }
}

#[cfg(not(unix))]
pub(crate) fn close_inherited_fds_from(_min_fd: i32) {}

#[cfg(unix)]
fn bind_wake_socket(paths: &ProfilePaths) -> Option<std::os::unix::net::UnixDatagram> {
    let _ = fs::remove_file(&paths.scheduler_wake_sock_path);
    match std::os::unix::net::UnixDatagram::bind(&paths.scheduler_wake_sock_path) {
        Ok(sock) => {
            let _ = set_file_private_perms(&paths.scheduler_wake_sock_path);
            let _ = sock.set_nonblocking(true);
            Some(sock)
        }
        Err(_) => {
            // Gracefully fall back to bounded poll sleep (e.g. if state_dir path exceeds SUN_LEN).
            None
        }
    }
}

#[cfg(unix)]
fn wait_on_wake_socket(
    sock: Option<&std::os::unix::net::UnixDatagram>,
    stop_read_fd: libc::c_int,
    timeout_ms: u64,
) {
    use std::os::unix::io::AsRawFd;
    let timeout = i32::try_from(timeout_ms).unwrap_or(i32::MAX);
    let mut pfds = [
        libc::pollfd {
            fd: stop_read_fd,
            events: libc::POLLIN,
            revents: 0,
        },
        libc::pollfd {
            fd: sock.map_or(-1, |s| s.as_raw_fd()),
            events: libc::POLLIN,
            revents: 0,
        },
    ];
    let nfds: libc::nfds_t = if sock.is_some() { 2 } else { 1 };
    let ret = unsafe { libc::poll(pfds.as_mut_ptr(), nfds, timeout) };
    if ret <= 0 {
        return;
    }
    if (pfds[0].revents & libc::POLLIN) != 0 {
        let mut buf = [0u8; 64];
        loop {
            let n = unsafe { libc::read(stop_read_fd, buf.as_mut_ptr().cast(), buf.len()) };
            if n <= 0 {
                break;
            }
        }
    }
    if let Some(sock) = sock
        && (pfds[1].revents & libc::POLLIN) != 0
    {
        let mut buf = [0u8; 64];
        while sock.recv(&mut buf).is_ok() {}
    }
}
