use chrono::Utc;
use clap::{Args, Subcommand};
use std::str::FromStr;

use crate::config::CallerContext;
use crate::error::{ApiError, ErrorCode, Result};
use crate::model::{
    ExclusionMechanism, LockHandoffMode, ResumeClaimRequest, ResumeRegisterRequest,
    ResumeUnregisterRequest, SessionRef, WriterExclusionInfo,
};
use crate::paths::ProfilePaths;
use crate::resume::{self, ResumeRunOptions};

#[derive(Debug, Subcommand)]
pub enum ResumeCommand {
    /// Register local trusted metadata for a managed resumable session.
    Register(ResumeRegisterArgs),
    /// Remove or archive a local trusted session registration.
    Unregister(ResumeUnregisterArgs),
    /// List locally registered resumable sessions (read-only).
    List(ResumeListArgs),
    /// Inspect due resume_if_closed deliveries and their current eligibility/block status (read-only).
    Pending,
    /// Atomically claim a single-use resume grant and mint a single-use handoff_token.
    Claim(ResumeClaimArgs),
    /// Evaluate due closed-session resume deliveries and supervise safe launches.
    Run(ResumeRunArgs),
}

#[derive(Debug, Args)]
pub struct ResumeRegisterArgs {
    #[arg(long)]
    pub harness: String,
    #[arg(long)]
    pub host_profile: String,
    #[arg(long)]
    pub session_id: String,
    #[arg(long)]
    pub consumer: String,
    /// Exact absolute workspace directory path for this saved session.
    #[arg(long)]
    pub workspace: String,
    /// Exact absolute session file/artifact path for this saved session (optional for detached launchers that resume by {session_id}).
    #[arg(long, default_value = "")]
    pub session_path: String,
    /// Canonical writable-history single-writer exclusion key.
    #[arg(long)]
    pub exclusion_key: String,
    /// Continuous single-writer exclusion mechanism (sqlite_delete_shared_exclusive or flock_continuous).
    #[arg(long, default_value = "sqlite_delete_shared_exclusive")]
    pub exclusion_mechanism: String,
    /// Optional explicit local launcher ID from config.json.
    #[arg(long)]
    pub launcher_id: Option<String>,
    /// Optional opaque terminal surface hint kind (e.g. rex, tmux, zellij, ghostty).
    #[arg(long)]
    pub surface_kind: Option<String>,
    /// Optional JSON object string containing opaque terminal surface hints.
    #[arg(long)]
    pub surface_context: Option<String>,
    /// Mark this session archived (refuses closed-session resume).
    #[arg(long)]
    pub archived: bool,
}

#[derive(Debug, Args)]
pub struct ResumeUnregisterArgs {
    #[arg(long)]
    pub expected_store_incarnation_id: String,
    #[arg(long)]
    pub harness: String,
    #[arg(long)]
    pub host_profile: String,
    #[arg(long)]
    pub session_id: String,
    /// Mark archived instead of deleting the registration row.
    #[arg(long)]
    pub archive: bool,
}

#[derive(Debug, Args)]
pub struct ResumeListArgs {
    #[arg(long)]
    pub harness: Option<String>,
    #[arg(long)]
    pub consumer: Option<String>,
}

#[derive(Debug, Args)]
pub struct ResumeClaimArgs {
    #[arg(long)]
    pub expected_store_incarnation_id: String,
    #[arg(long)]
    pub launcher_id: String,
    #[arg(long)]
    pub occurrence_id: String,
    #[arg(long)]
    pub resume_grant_id: String,
    #[arg(long)]
    pub harness: String,
    #[arg(long)]
    pub host_profile: String,
    #[arg(long)]
    pub session_id: String,
    #[arg(long)]
    pub exclusion_key: Option<String>,
    #[arg(long)]
    pub exclusion_mechanism: Option<String>,
    #[arg(long)]
    pub held_by_launcher: bool,
    #[arg(long, default_value = "launcher_held_exclusive")]
    pub handoff_mode: String,
    #[arg(long)]
    pub handoff_ttl_seconds: Option<u64>,
}

#[derive(Debug, Args)]
pub struct ResumeRunArgs {
    /// Optional specific occurrence_id to evaluate and launch.
    #[arg(long)]
    pub occurrence: Option<String>,
}

pub fn execute_resume_command(
    paths: &ProfilePaths,
    caller: &CallerContext,
    command: ResumeCommand,
) -> Result<(serde_json::Value, String)> {
    let now = Utc::now();
    match command {
        ResumeCommand::Register(a) => {
            let surface_context = match a.surface_context {
                Some(raw) => {
                    let parsed: serde_json::Value = serde_json::from_str(&raw).map_err(|e| {
                        ApiError::new(
                            ErrorCode::InvalidPayload,
                            format!("Invalid --surface-context JSON: {}", e),
                        )
                    })?;
                    match parsed {
                        serde_json::Value::Object(map) => Some(map),
                        _ => {
                            return Err(ApiError::new(
                                ErrorCode::InvalidPayload,
                                "Field --surface-context must be a JSON object.",
                            ));
                        }
                    }
                }
                None => None,
            };
            let req = ResumeRegisterRequest {
                session_ref: SessionRef {
                    harness: a.harness,
                    host_profile: a.host_profile,
                    session_id: a.session_id,
                },
                consumer_id: a.consumer,
                workspace_path: a.workspace,
                session_path: a.session_path,
                exclusion_key: a.exclusion_key,
                exclusion_mechanism: ExclusionMechanism::from_str(&a.exclusion_mechanism)?,
                launcher_id: a.launcher_id,
                surface_kind: a.surface_kind,
                surface_context,
                archived: a.archived,
            };
            let resp = resume::resume_register(paths, caller, &req, now)?;
            let human = format!(
                "Registered resumable session {}/{}/{} (consumer={}, mechanism={}, surface={})\n",
                resp.registration.session_ref.harness,
                resp.registration.session_ref.host_profile,
                resp.registration.session_ref.session_id,
                resp.registration.consumer_id,
                resp.registration.exclusion_mechanism,
                resp.registration.surface_kind.as_deref().unwrap_or("-"),
            );
            Ok((to_json(&resp)?, human))
        }
        ResumeCommand::Unregister(a) => {
            let req = ResumeUnregisterRequest {
                expected_store_incarnation_id: a.expected_store_incarnation_id,
                session_ref: SessionRef {
                    harness: a.harness,
                    host_profile: a.host_profile,
                    session_id: a.session_id,
                },
                archive_only: a.archive,
            };
            let resp = resume::resume_unregister(paths, caller, &req, now)?;
            let human = format!(
                "Updated registration {}/{}/{} (removed={}, archived={})\n",
                resp.session_ref.harness,
                resp.session_ref.host_profile,
                resp.session_ref.session_id,
                resp.removed,
                resp.archived
            );
            Ok((to_json(&resp)?, human))
        }
        ResumeCommand::List(a) => {
            let resp =
                resume::resume_list(paths, caller, a.consumer.as_deref(), a.harness.as_deref())?;
            let mut human = format!(
                "Registered sessions ({}): {}\n",
                resp.store_health,
                resp.registrations.len()
            );
            for reg in &resp.registrations {
                human.push_str(&format!(
                    "  {}/{}/{} consumer={} mechanism={} archived={} launcher={} surface={}\n",
                    reg.session_ref.harness,
                    reg.session_ref.host_profile,
                    reg.session_ref.session_id,
                    reg.consumer_id,
                    reg.exclusion_mechanism,
                    reg.archived,
                    reg.launcher_id.as_deref().unwrap_or("auto"),
                    reg.surface_kind.as_deref().unwrap_or("-"),
                ));
            }
            Ok((to_json(&resp)?, human))
        }
        ResumeCommand::Pending => {
            let resp = resume::resume_pending(paths, caller, now)?;
            let mut human = format!(
                "Pending closed-session resumes ({}): {}\n",
                resp.store_health,
                resp.candidates.len()
            );
            for c in &resp.candidates {
                human.push_str(&format!(
                    "  delivery=#{} occ={} session={}/{}/{} status={} reason={}\n",
                    c.delivery_id,
                    c.occurrence_id,
                    c.session_ref.harness,
                    c.session_ref.host_profile,
                    c.session_ref.session_id,
                    c.status,
                    c.reason.as_deref().unwrap_or("-"),
                ));
            }
            Ok((to_json(&resp)?, human))
        }
        ResumeCommand::Claim(a) => {
            let writer_exclusion = match (a.exclusion_key, a.exclusion_mechanism) {
                (Some(key), Some(mech)) => Some(WriterExclusionInfo {
                    exclusion_key: key,
                    mechanism: ExclusionMechanism::from_str(&mech)?,
                    held_by_launcher: a.held_by_launcher,
                    handoff_mode: LockHandoffMode::from_str(&a.handoff_mode)?,
                }),
                (None, None) => None,
                _ => {
                    return Err(ApiError::new(
                        ErrorCode::InvalidPayload,
                        "Provide both --exclusion-key and --exclusion-mechanism together.",
                    ));
                }
            };
            let req = ResumeClaimRequest {
                expected_store_incarnation_id: a.expected_store_incarnation_id,
                launcher_id: a.launcher_id,
                occurrence_id: a.occurrence_id,
                resume_grant_id: a.resume_grant_id,
                session_ref: SessionRef {
                    harness: a.harness,
                    host_profile: a.host_profile,
                    session_id: a.session_id,
                },
                writer_exclusion,
                handoff_ttl_seconds: a.handoff_ttl_seconds,
            };
            let resp = resume::resume_claim(paths, caller, &req, now)?;
            let human = format!(
                "Claimed closed-session resume attempt={} epoch={} deliveries={:?}\n",
                resp.attempt_id, resp.owner_epoch, resp.delivery_ids
            );
            Ok((to_json(&resp)?, human))
        }
        ResumeCommand::Run(a) => {
            let resp = resume::run_pending_resumes(
                paths,
                caller,
                &ResumeRunOptions {
                    occurrence_id: a.occurrence,
                },
                now,
            )?;
            let mut human = format!(
                "Resume run at {}: {} candidate(s)\n",
                resp.observed_at,
                resp.results.len()
            );
            for r in &resp.results {
                let target_id = r
                    .attempt_id
                    .as_deref()
                    .or(r.launch_id.as_deref())
                    .unwrap_or("-");
                human.push_str(&format!(
                    "  delivery=#{} occ={} session={}/{}/{} outcome={} id={} reason={}\n",
                    r.delivery_id,
                    r.occurrence_id,
                    r.session_ref.harness,
                    r.session_ref.host_profile,
                    r.session_ref.session_id,
                    r.outcome,
                    target_id,
                    r.reason.as_deref().unwrap_or("-"),
                ));
            }
            Ok((to_json(&resp)?, human))
        }
    }
}

fn to_json<T: serde::Serialize>(val: &T) -> Result<serde_json::Value> {
    serde_json::to_value(val).map_err(|e| {
        ApiError::new(
            ErrorCode::InvalidPayload,
            format!("Failed to serialize JSON output: {}", e),
        )
    })
}
