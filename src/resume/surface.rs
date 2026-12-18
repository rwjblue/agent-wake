use serde::Serialize;
use serde_json::{Map, Value};
use std::collections::BTreeMap;
use std::io::{Read, Write as IoWrite};
use std::path::{Path, PathBuf};
use std::process::{Command, Stdio};
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, Mutex};
use std::thread;
use std::time::{Duration as StdDuration, Instant};

use crate::config::ResumeLauncherConfig;
use crate::error::{ApiError, ErrorCode, Result};
use crate::model::{PROTOCOL_VERSION, SessionRef, TerminalSurfaceKind};
use crate::validate::sanitize_for_display;

const MAX_CAPTURED_OUTPUT_BYTES: usize = 8 * 1024;
const MAX_SURFACE_HINT_LEN: usize = 512;

const SCRUBBED_AMBIENT_ENV_VARS: &[&str] = &[
    "AGENT_WAKE_AS_PRODUCER",
    "AGENT_WAKE_AS_BOUND_CALLER",
    "AGENT_WAKE_AS_BOUND_ADAPTER",
    "AGENT_WAKE_BOUND_CONSUMER",
    "AGENT_WAKE_BOUND_HARNESS",
    "AGENT_WAKE_BOUND_HOST_PROFILE",
    "AGENT_WAKE_BOUND_SESSION_ID",
    "AGENT_WAKE_RESUME_HANDOFF_TOKEN",
    "AGENT_WAKE_RESUME_ATTEMPT_ID",
    "AGENT_WAKE_RESUME_TARGET_SESSION_ID",
    "AGENT_WAKE_RESUME_EXCLUSION_KEY",
    "AGENT_WAKE_RESUME_LOCK_HELD",
    "AGENT_WAKE_RESUME_LOCK_FD",
    "AGENT_WAKE_RESUME_CHILD_LOCK_PATH",
    "AGENT_WAKE_RESUME_LIFELINE_FD",
];

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct SurfaceLaunchRequest {
    pub launch_id: String,
    pub cwd: PathBuf,
    pub title: String,
    pub argv: Vec<String>,
    pub env: BTreeMap<String, String>,
    pub surface_kind: Option<String>,
    pub surface_context: Option<Map<String, Value>>,
    pub session_ref: SessionRef,
    pub consumer_id: String,
    pub session_path: Option<String>,
    pub spawn_timeout: StdDuration,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct SurfaceLaunchResult {
    pub exit_code: i32,
    pub stdout: String,
    pub stderr: String,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct SurfaceLaunchError {
    pub reason: String,
    pub message: String,
    pub exit_code: Option<i32>,
}

/// Pluggable terminal surface adapter interface for detached interactive resume.
///
/// Implementations open a terminal tab or window executing `req.argv` in `req.cwd`
/// and exit promptly without holding any OS child lock or supervising the interactive session.
pub trait TerminalSurface: Send + Sync {
    fn kind(&self) -> TerminalSurfaceKind;

    fn launch(
        &self,
        req: &SurfaceLaunchRequest,
        should_cancel: &dyn Fn() -> bool,
    ) -> std::result::Result<SurfaceLaunchResult, SurfaceLaunchError>;
}

#[derive(Debug, Clone, Serialize)]
struct CustomSurfaceStdinPayload<'a> {
    protocol_version: u64,
    launch_id: &'a str,
    cwd: String,
    title: &'a str,
    argv: &'a [String],
    env: &'a BTreeMap<String, String>,
    session_ref: &'a SessionRef,
    consumer_id: &'a str,
    #[serde(skip_serializing_if = "Option::is_none")]
    session_path: Option<&'a str>,
    #[serde(skip_serializing_if = "Option::is_none")]
    surface_kind: Option<&'a str>,
    #[serde(skip_serializing_if = "Option::is_none")]
    surface_context: Option<&'a Map<String, Value>>,
}

pub fn build_surface_adapter(launcher: &ResumeLauncherConfig) -> Result<Box<dyn TerminalSurface>> {
    let surface = launcher.surface.ok_or_else(|| {
        ApiError::new(
            ErrorCode::InvalidPayload,
            "Detached resume launcher is missing required 'surface' configuration.",
        )
    })?;
    let exe = launcher.surface_executable.clone();
    let extra_args = launcher.surface_args.clone();
    match surface {
        TerminalSurfaceKind::Rex => Ok(Box::new(RexSurface::new(exe, extra_args))),
        TerminalSurfaceKind::Tmux => Ok(Box::new(TmuxSurface::new(exe, extra_args))),
        TerminalSurfaceKind::Zellij => Ok(Box::new(ZellijSurface::new(exe, extra_args))),
        TerminalSurfaceKind::Ghostty => Ok(Box::new(GhosttySurface::new(
            exe,
            extra_args,
            GhosttyPlatform::current(),
        ))),
        TerminalSurfaceKind::Custom => {
            let path = exe.ok_or_else(|| {
                ApiError::new(
                    ErrorCode::InvalidPayload,
                    "Custom terminal surface requires 'surface_executable'.",
                )
            })?;
            Ok(Box::new(CustomSurface::new(path, extra_args)))
        }
    }
}

/// Checks whether the configured (or default) terminal surface binary is available and executable.
pub fn resolve_surface_executable(launcher: &ResumeLauncherConfig) -> Option<PathBuf> {
    let surface = launcher.surface?;
    if let Some(explicit) = &launcher.surface_executable {
        let p = PathBuf::from(explicit);
        return is_executable_file(&p).then_some(p);
    }
    match surface {
        TerminalSurfaceKind::Rex => find_in_path("rex"),
        TerminalSurfaceKind::Tmux => find_in_path("tmux"),
        TerminalSurfaceKind::Zellij => find_in_path("zellij"),
        TerminalSurfaceKind::Ghostty => match GhosttyPlatform::current() {
            GhosttyPlatform::MacOs => {
                let open = PathBuf::from("/usr/bin/open");
                if is_executable_file(&open) {
                    Some(open)
                } else {
                    find_in_path("open")
                }
            }
            GhosttyPlatform::Linux => find_in_path("ghostty"),
        },
        TerminalSurfaceKind::Custom => None,
    }
}

pub(crate) fn is_executable_file(path: &Path) -> bool {
    let Ok(meta) = std::fs::metadata(path) else {
        return false;
    };
    if !meta.is_file() {
        return false;
    }
    #[cfg(unix)]
    {
        use std::os::unix::fs::PermissionsExt;
        meta.permissions().mode() & 0o111 != 0
    }
    #[cfg(not(unix))]
    {
        true
    }
}

fn find_in_path(binary: &str) -> Option<PathBuf> {
    let path_var = std::env::var_os("PATH")?;
    for dir in std::env::split_paths(&path_var) {
        let candidate = dir.join(binary);
        if is_executable_file(&candidate) {
            return Some(candidate);
        }
    }
    None
}

fn clean_context_str<'a>(
    ctx: Option<&'a Map<String, Value>>,
    key: &str,
    allow_leading_dash: bool,
) -> Option<&'a str> {
    let raw = ctx?.get(key)?.as_str()?.trim();
    if raw.is_empty()
        || raw.len() > MAX_SURFACE_HINT_LEN
        || raw.chars().any(|c| c == '\0' || c.is_control())
    {
        return None;
    }
    if !allow_leading_dash && raw.starts_with('-') {
        return None;
    }
    Some(raw)
}

/// Builds a direct argv slice that injects `env` via `env KEY=VALUE ... <argv...>` when `env`
/// is non-empty, avoiding any shell interpolation while working across macOS and Linux.
fn argv_with_env(argv: &[String], env: &BTreeMap<String, String>) -> Vec<String> {
    if env.is_empty() {
        return argv.to_vec();
    }
    let mut out = Vec::with_capacity(argv.len() + env.len() + 1);
    out.push("env".to_string());
    for (k, v) in env {
        out.push(format!("{}={}", k, v));
    }
    out.extend(argv.iter().cloned());
    out
}

fn sanitized_title(title: &str) -> Option<String> {
    let cleaned: String = title
        .chars()
        .filter(|c| !c.is_control() && *c != '\0')
        .take(120)
        .collect();
    let trimmed = cleaned.trim();
    if trimmed.is_empty() {
        None
    } else if trimmed.starts_with('-') {
        Some(format!("wake {}", trimmed))
    } else {
        Some(trimmed.to_string())
    }
}

fn spawn_bounded_reader<R: Read + Send + 'static>(
    mut reader: R,
) -> (Arc<Mutex<Vec<u8>>>, Arc<AtomicBool>) {
    let buf = Arc::new(Mutex::new(Vec::new()));
    let done = Arc::new(AtomicBool::new(false));
    let buf_clone = Arc::clone(&buf);
    let done_clone = Arc::clone(&done);
    thread::spawn(move || {
        let mut chunk = [0u8; 1024];
        loop {
            match reader.read(&mut chunk) {
                Ok(0) => break,
                Ok(n) => {
                    if let Ok(mut guard) = buf_clone.lock() {
                        let remaining = MAX_CAPTURED_OUTPUT_BYTES.saturating_sub(guard.len());
                        if remaining > 0 {
                            guard.extend_from_slice(&chunk[..n.min(remaining)]);
                        }
                    }
                }
                Err(_) => break,
            }
        }
        done_clone.store(true, Ordering::Release);
    });
    (buf, done)
}

fn snapshot_captured(buf: Option<&Arc<Mutex<Vec<u8>>>>) -> String {
    let Some(buf) = buf else {
        return String::new();
    };
    let Ok(guard) = buf.lock() else {
        return String::new();
    };
    String::from_utf8_lossy(&guard).trim().to_string()
}

fn run_command_bounded(
    program: &str,
    args: &[String],
    cwd: &Path,
    extra_env: &[(String, String)],
    stdin_bytes: Option<&[u8]>,
    timeout: StdDuration,
    should_cancel: &dyn Fn() -> bool,
) -> std::result::Result<SurfaceLaunchResult, SurfaceLaunchError> {
    let mut cmd = Command::new(program);
    cmd.args(args)
        .current_dir(cwd)
        .stdout(Stdio::piped())
        .stderr(Stdio::piped());
    if stdin_bytes.is_some() {
        cmd.stdin(Stdio::piped());
    } else {
        cmd.stdin(Stdio::null());
    }
    for key in SCRUBBED_AMBIENT_ENV_VARS {
        cmd.env_remove(key);
    }
    for (k, v) in extra_env {
        cmd.env(k, v);
    }

    let start = Instant::now();
    let mut child = {
        let mut attempts = 0u8;
        loop {
            match cmd.spawn() {
                Ok(c) => break c,
                Err(e) if e.kind() == std::io::ErrorKind::ExecutableFileBusy && attempts < 5 => {
                    attempts += 1;
                    thread::sleep(StdDuration::from_millis(10));
                }
                Err(e) => {
                    return Err(SurfaceLaunchError {
                        reason: "surface_spawn_failed".to_string(),
                        message: format!(
                            "Failed to spawn terminal surface executable '{}': {}",
                            sanitize_for_display(program),
                            e
                        ),
                        exit_code: None,
                    });
                }
            }
        }
    };

    // Drain stdout and stderr concurrently before writing stdin so a surface process
    // that emits diagnostic output before reading stdin cannot deadlock the pipes.
    let stdout_pipe = child.stdout.take().map(spawn_bounded_reader);
    let stderr_pipe = child.stderr.take().map(spawn_bounded_reader);

    // Write stdin payload on a background thread so large payloads that exceed pipe
    // capacity remain bounded by `timeout` and responsive to `should_cancel()`.
    let stdin_state = if let Some(payload) = stdin_bytes
        && let Some(mut stdin) = child.stdin.take()
    {
        let owned = payload.to_vec();
        let err_slot: Arc<Mutex<Option<String>>> = Arc::new(Mutex::new(None));
        let done = Arc::new(AtomicBool::new(false));
        let err_clone = Arc::clone(&err_slot);
        let done_clone = Arc::clone(&done);
        thread::spawn(move || {
            let res = stdin.write_all(&owned);
            drop(stdin);
            if let Err(e) = res
                && let Ok(mut guard) = err_clone.lock()
            {
                *guard = Some(e.to_string());
            }
            done_clone.store(true, Ordering::Release);
        });
        Some((err_slot, done))
    } else {
        None
    };

    let status = loop {
        match child.try_wait() {
            Ok(Some(status)) => break status,
            Ok(None) => {
                if should_cancel() {
                    let _ = child.kill();
                    let _ = child.wait();
                    return Err(SurfaceLaunchError {
                        reason: "surface_launch_canceled".to_string(),
                        message: "Terminal surface launch was canceled before completion."
                            .to_string(),
                        exit_code: None,
                    });
                }
                if start.elapsed() >= timeout {
                    let _ = child.kill();
                    let _ = child.wait();
                    return Err(SurfaceLaunchError {
                        reason: "surface_spawn_timeout".to_string(),
                        message: format!(
                            "Terminal surface executable '{}' did not exit within {}s.",
                            sanitize_for_display(program),
                            timeout.as_secs()
                        ),
                        exit_code: None,
                    });
                }
                thread::sleep(StdDuration::from_millis(20));
            }
            Err(e) => {
                let _ = child.kill();
                let _ = child.wait();
                return Err(SurfaceLaunchError {
                    reason: "surface_wait_failed".to_string(),
                    message: format!("Failed waiting for terminal surface process: {}", e),
                    exit_code: None,
                });
            }
        }
    };

    // Wait briefly for output/stdin threads to observe EOF, bounded strictly by the
    // remaining launch deadline (and capped at 100ms post-exit) so a backgrounded
    // descendant inheriting stdout/stderr can never hang launch completion.
    let remaining = timeout.saturating_sub(start.elapsed());
    let drain_budget = remaining.min(StdDuration::from_millis(100));
    let drain_start = Instant::now();
    loop {
        let out_done = stdout_pipe
            .as_ref()
            .is_none_or(|(_, d)| d.load(Ordering::Acquire));
        let err_done = stderr_pipe
            .as_ref()
            .is_none_or(|(_, d)| d.load(Ordering::Acquire));
        let in_done = stdin_state
            .as_ref()
            .is_none_or(|(_, d)| d.load(Ordering::Acquire));
        if out_done && err_done && in_done {
            break;
        }
        if should_cancel() {
            return Err(SurfaceLaunchError {
                reason: "surface_launch_canceled".to_string(),
                message: "Terminal surface launch was canceled before completion.".to_string(),
                exit_code: None,
            });
        }
        if drain_start.elapsed() >= drain_budget {
            break;
        }
        thread::sleep(StdDuration::from_millis(5));
    }

    let stdout = snapshot_captured(stdout_pipe.as_ref().map(|(b, _)| b));
    let stderr = snapshot_captured(stderr_pipe.as_ref().map(|(b, _)| b));
    let exit_code = status.code().unwrap_or(-1);

    if !status.success() {
        let detail = if !stderr.is_empty() {
            sanitize_for_display(&stderr)
        } else if !stdout.is_empty() {
            sanitize_for_display(&stdout)
        } else {
            format!("exit code {}", exit_code)
        };
        return Err(SurfaceLaunchError {
            reason: "surface_nonzero_exit".to_string(),
            message: format!(
                "Terminal surface '{}' exited with status {}: {}",
                sanitize_for_display(program),
                exit_code,
                detail
            ),
            exit_code: Some(exit_code),
        });
    }

    if let Some((err_slot, _)) = &stdin_state
        && let Ok(guard) = err_slot.lock()
        && let Some(err_msg) = guard.as_ref()
    {
        return Err(SurfaceLaunchError {
            reason: "surface_stdin_write_failed".to_string(),
            message: format!("Failed to write JSON payload to surface stdin: {}", err_msg),
            exit_code: None,
        });
    }

    Ok(SurfaceLaunchResult {
        exit_code,
        stdout,
        stderr,
    })
}

/// First-party Rex terminal surface adapter.
///
/// Uses `rex --autostart=false window new [-s <session|block>] -c <cwd> [<title>] -- <argv...>`.
/// If a captured Rex session/block target no longer exists (Rex exit code 3), falls back to
/// opening a window in the active/default Rex session without `-s`.
pub struct RexSurface {
    executable: String,
    extra_args: Vec<String>,
}

impl RexSurface {
    pub fn new(executable: Option<String>, extra_args: Vec<String>) -> Self {
        Self {
            executable: executable.unwrap_or_else(|| "rex".to_string()),
            extra_args,
        }
    }

    fn build_args(&self, req: &SurfaceLaunchRequest, target: Option<&str>) -> Vec<String> {
        let mut args = vec!["--autostart=false".to_string()];
        args.extend(self.extra_args.iter().cloned());
        args.push("window".to_string());
        args.push("new".to_string());
        if let Some(session_target) = target {
            args.push("-s".to_string());
            args.push(session_target.to_string());
        }
        args.push("-c".to_string());
        args.push(req.cwd.to_string_lossy().to_string());
        if let Some(title) = sanitized_title(&req.title) {
            args.push(title);
        }
        args.push("--".to_string());
        args.extend(argv_with_env(&req.argv, &req.env));
        args
    }
}

impl TerminalSurface for RexSurface {
    fn kind(&self) -> TerminalSurfaceKind {
        TerminalSurfaceKind::Rex
    }

    fn launch(
        &self,
        req: &SurfaceLaunchRequest,
        should_cancel: &dyn Fn() -> bool,
    ) -> std::result::Result<SurfaceLaunchResult, SurfaceLaunchError> {
        let ctx = req.surface_context.as_ref();
        let target = clean_context_str(ctx, "session_id", false)
            .or_else(|| clean_context_str(ctx, "block_id", false));
        let mut extra_env = Vec::new();
        if let Some(server) = clean_context_str(ctx, "server", false) {
            extra_env.push(("REX_SERVER".to_string(), server.to_string()));
        }

        let primary_args = self.build_args(req, target);
        match run_command_bounded(
            &self.executable,
            &primary_args,
            &req.cwd,
            &extra_env,
            None,
            req.spawn_timeout,
            should_cancel,
        ) {
            Ok(res) => Ok(res),
            Err(err) if target.is_some() && err.exit_code == Some(3) => {
                // Rex exit code 3 indicates the captured session/block target no longer exists.
                let fallback_args = self.build_args(req, None);
                run_command_bounded(
                    &self.executable,
                    &fallback_args,
                    &req.cwd,
                    &extra_env,
                    None,
                    req.spawn_timeout,
                    should_cancel,
                )
            }
            Err(err) => Err(err),
        }
    }
}

/// First-party tmux terminal surface adapter.
///
/// Opens a detached window via `tmux [-S <socket>] new-window [-t <session>:] [-n <title>] -c <cwd> [-e K=V]... -- <argv...>`.
pub struct TmuxSurface {
    executable: String,
    extra_args: Vec<String>,
}

impl TmuxSurface {
    pub fn new(executable: Option<String>, extra_args: Vec<String>) -> Self {
        Self {
            executable: executable.unwrap_or_else(|| "tmux".to_string()),
            extra_args,
        }
    }

    fn resolve_session_from_pane(
        &self,
        socket_path: Option<&str>,
        pane_id: &str,
        cwd: &Path,
        timeout: StdDuration,
        should_cancel: &dyn Fn() -> bool,
    ) -> Option<String> {
        let mut args = Vec::new();
        if let Some(socket) = socket_path {
            args.push("-S".to_string());
            args.push(socket.to_string());
        }
        args.extend([
            "display-message".to_string(),
            "-p".to_string(),
            "-t".to_string(),
            pane_id.to_string(),
            "#{session_name}".to_string(),
        ]);
        let probe_timeout = timeout.min(StdDuration::from_secs(2));
        let res = run_command_bounded(
            &self.executable,
            &args,
            cwd,
            &[],
            None,
            probe_timeout,
            should_cancel,
        )
        .ok()?;
        let name = res.stdout.trim();
        if name.is_empty()
            || name.len() > MAX_SURFACE_HINT_LEN
            || name.starts_with('-')
            || name.chars().any(|c| c == '\0' || c.is_control())
        {
            None
        } else {
            Some(name.to_string())
        }
    }

    fn build_args(
        &self,
        req: &SurfaceLaunchRequest,
        socket_path: Option<&str>,
        target_session: Option<&str>,
    ) -> Vec<String> {
        let mut args = Vec::new();
        if let Some(socket) = socket_path {
            args.push("-S".to_string());
            args.push(socket.to_string());
        }
        args.extend(self.extra_args.iter().cloned());
        args.push("new-window".to_string());
        if let Some(session) = target_session {
            args.push("-t".to_string());
            args.push(format!("{}:", session));
        }
        if let Some(title) = sanitized_title(&req.title) {
            args.push("-n".to_string());
            args.push(title);
        }
        args.push("-c".to_string());
        args.push(req.cwd.to_string_lossy().to_string());
        for (k, v) in &req.env {
            args.push("-e".to_string());
            args.push(format!("{}={}", k, v));
        }
        args.push("--".to_string());
        args.extend(req.argv.iter().cloned());
        args
    }
}

impl TerminalSurface for TmuxSurface {
    fn kind(&self) -> TerminalSurfaceKind {
        TerminalSurfaceKind::Tmux
    }

    fn launch(
        &self,
        req: &SurfaceLaunchRequest,
        should_cancel: &dyn Fn() -> bool,
    ) -> std::result::Result<SurfaceLaunchResult, SurfaceLaunchError> {
        let ctx = req.surface_context.as_ref();
        let socket_path =
            clean_context_str(ctx, "socket_path", false).filter(|p| Path::new(p).is_absolute());
        let captured_session = clean_context_str(ctx, "session_name", false)
            .map(|s| s.to_string())
            .or_else(|| {
                let pane_id = clean_context_str(ctx, "pane_id", false)?;
                self.resolve_session_from_pane(
                    socket_path,
                    pane_id,
                    &req.cwd,
                    req.spawn_timeout,
                    should_cancel,
                )
            });

        let primary_args = self.build_args(req, socket_path, captured_session.as_deref());
        match run_command_bounded(
            &self.executable,
            &primary_args,
            &req.cwd,
            &[],
            None,
            req.spawn_timeout,
            should_cancel,
        ) {
            Ok(res) => Ok(res),
            Err(err)
                if captured_session.is_some()
                    && err.exit_code.is_some()
                    && err
                        .message
                        .to_ascii_lowercase()
                        .contains("can't find session") =>
            {
                let fallback_args = self.build_args(req, socket_path, None);
                run_command_bounded(
                    &self.executable,
                    &fallback_args,
                    &req.cwd,
                    &[],
                    None,
                    req.spawn_timeout,
                    should_cancel,
                )
            }
            Err(err) => Err(err),
        }
    }
}

/// First-party Zellij terminal surface adapter.
///
/// Opens a new tab (`zellij [--session <name>] action new-tab --cwd <cwd> [--name <title>]`)
/// and replaces its initial pane in place with the resumed agent via
/// `zellij [--session <name>] run --in-place --cwd <cwd> [--name <title>] -- <argv...>`.
pub struct ZellijSurface {
    executable: String,
    extra_args: Vec<String>,
}

impl ZellijSurface {
    pub fn new(executable: Option<String>, extra_args: Vec<String>) -> Self {
        Self {
            executable: executable.unwrap_or_else(|| "zellij".to_string()),
            extra_args,
        }
    }

    fn base_args(&self, session_name: Option<&str>) -> Vec<String> {
        let mut args = Vec::new();
        if let Some(session) = session_name {
            args.push("--session".to_string());
            args.push(session.to_string());
        }
        args.extend(self.extra_args.iter().cloned());
        args
    }

    fn build_new_tab_args(
        &self,
        req: &SurfaceLaunchRequest,
        session_name: Option<&str>,
    ) -> Vec<String> {
        let mut args = self.base_args(session_name);
        args.push("action".to_string());
        args.push("new-tab".to_string());
        args.push("--cwd".to_string());
        args.push(req.cwd.to_string_lossy().to_string());
        if let Some(title) = sanitized_title(&req.title) {
            args.push("--name".to_string());
            args.push(title);
        }
        args
    }

    fn build_run_args(
        &self,
        req: &SurfaceLaunchRequest,
        session_name: Option<&str>,
    ) -> Vec<String> {
        let mut args = self.base_args(session_name);
        args.push("run".to_string());
        args.push("--in-place".to_string());
        args.push("--cwd".to_string());
        args.push(req.cwd.to_string_lossy().to_string());
        if let Some(title) = sanitized_title(&req.title) {
            args.push("--name".to_string());
            args.push(title);
        }
        args.push("--".to_string());
        args.extend(argv_with_env(&req.argv, &req.env));
        args
    }
}

impl TerminalSurface for ZellijSurface {
    fn kind(&self) -> TerminalSurfaceKind {
        TerminalSurfaceKind::Zellij
    }

    fn launch(
        &self,
        req: &SurfaceLaunchRequest,
        should_cancel: &dyn Fn() -> bool,
    ) -> std::result::Result<SurfaceLaunchResult, SurfaceLaunchError> {
        let session_name = clean_context_str(req.surface_context.as_ref(), "session_name", false);
        let start = Instant::now();

        let new_tab_args = self.build_new_tab_args(req, session_name);
        run_command_bounded(
            &self.executable,
            &new_tab_args,
            &req.cwd,
            &[],
            None,
            req.spawn_timeout,
            should_cancel,
        )?;

        let remaining = req
            .spawn_timeout
            .saturating_sub(start.elapsed())
            .max(StdDuration::from_secs(1));
        let run_args = self.build_run_args(req, session_name);
        run_command_bounded(
            &self.executable,
            &run_args,
            &req.cwd,
            &[],
            None,
            remaining,
            should_cancel,
        )
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum GhosttyPlatform {
    MacOs,
    Linux,
}

impl GhosttyPlatform {
    pub fn current() -> Self {
        if cfg!(target_os = "macos") {
            Self::MacOs
        } else {
            Self::Linux
        }
    }
}

/// First-party Ghostty terminal surface adapter (OS-aware).
///
/// - On Linux (GTK, Ghostty >= 1.2.0): invokes `ghostty +new-window [--class=<class>]
///   --working-directory=<cwd> [--title=<title>] -e <argv...>`, opening a detached window via
///   GTK D-Bus IPC and exiting immediately.
/// - On macOS: invokes `/usr/bin/open -na Ghostty.app --args --working-directory=<cwd>
///   [--title=<title>] -e <argv...>` (or the configured `surface_executable` directly when overridden).
pub struct GhosttySurface {
    executable: Option<String>,
    extra_args: Vec<String>,
    platform: GhosttyPlatform,
}

impl GhosttySurface {
    pub fn new(
        executable: Option<String>,
        extra_args: Vec<String>,
        platform: GhosttyPlatform,
    ) -> Self {
        Self {
            executable,
            extra_args,
            platform,
        }
    }

    fn build_invocation(&self, req: &SurfaceLaunchRequest) -> (String, Vec<String>) {
        let mut inner_flags = Vec::new();
        inner_flags.extend(self.extra_args.iter().cloned());
        if self.platform == GhosttyPlatform::Linux
            && let Some(class_name) =
                clean_context_str(req.surface_context.as_ref(), "class", false)
        {
            inner_flags.push(format!("--class={}", class_name));
        }
        inner_flags.push(format!("--working-directory={}", req.cwd.to_string_lossy()));
        if let Some(title) = sanitized_title(&req.title) {
            inner_flags.push(format!("--title={}", title));
        }
        inner_flags.push("-e".to_string());
        inner_flags.extend(argv_with_env(&req.argv, &req.env));

        match self.platform {
            GhosttyPlatform::Linux => {
                let exe = self
                    .executable
                    .clone()
                    .unwrap_or_else(|| "ghostty".to_string());
                let mut args = vec!["+new-window".to_string()];
                args.extend(inner_flags);
                (exe, args)
            }
            GhosttyPlatform::MacOs => {
                if let Some(explicit) = &self.executable {
                    (explicit.clone(), inner_flags)
                } else {
                    let mut args = vec![
                        "-na".to_string(),
                        "Ghostty.app".to_string(),
                        "--args".to_string(),
                    ];
                    args.extend(inner_flags);
                    ("/usr/bin/open".to_string(), args)
                }
            }
        }
    }
}

impl TerminalSurface for GhosttySurface {
    fn kind(&self) -> TerminalSurfaceKind {
        TerminalSurfaceKind::Ghostty
    }

    fn launch(
        &self,
        req: &SurfaceLaunchRequest,
        should_cancel: &dyn Fn() -> bool,
    ) -> std::result::Result<SurfaceLaunchResult, SurfaceLaunchError> {
        let (program, args) = self.build_invocation(req);
        run_command_bounded(
            &program,
            &args,
            &req.cwd,
            &[],
            None,
            req.spawn_timeout,
            should_cancel,
        )
    }
}

/// User-configured detached executable/script surface adapter (`--surface custom`).
///
/// Passes a structured JSON object (`protocol_version`, `launch_id`, `cwd`, `title`, `argv`,
/// `env`, `session_ref`, `consumer_id`, `session_path`, `surface_kind`, `surface_context`) on
/// stdin and expects exit code `0` within `req.spawn_timeout`.
pub struct CustomSurface {
    executable: String,
    extra_args: Vec<String>,
}

impl CustomSurface {
    pub fn new(executable: String, extra_args: Vec<String>) -> Self {
        Self {
            executable,
            extra_args,
        }
    }
}

impl TerminalSurface for CustomSurface {
    fn kind(&self) -> TerminalSurfaceKind {
        TerminalSurfaceKind::Custom
    }

    fn launch(
        &self,
        req: &SurfaceLaunchRequest,
        should_cancel: &dyn Fn() -> bool,
    ) -> std::result::Result<SurfaceLaunchResult, SurfaceLaunchError> {
        let payload = CustomSurfaceStdinPayload {
            protocol_version: PROTOCOL_VERSION,
            launch_id: &req.launch_id,
            cwd: req.cwd.to_string_lossy().to_string(),
            title: &req.title,
            argv: &req.argv,
            env: &req.env,
            session_ref: &req.session_ref,
            consumer_id: &req.consumer_id,
            session_path: req.session_path.as_deref(),
            surface_kind: req.surface_kind.as_deref(),
            surface_context: req.surface_context.as_ref(),
        };
        let encoded = serde_json::to_vec(&payload).map_err(|e| SurfaceLaunchError {
            reason: "surface_payload_encode_failed".to_string(),
            message: format!("Failed to serialize custom surface JSON payload: {}", e),
            exit_code: None,
        })?;
        run_command_bounded(
            &self.executable,
            &self.extra_args,
            &req.cwd,
            &[],
            Some(&encoded),
            req.spawn_timeout,
            should_cancel,
        )
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::fs;
    #[cfg(unix)]
    use std::os::unix::fs::PermissionsExt;

    fn write_shim(dir: &Path, name: &str, body: &str) -> PathBuf {
        let p = dir.join(name);
        fs::write(&p, body).unwrap();
        #[cfg(unix)]
        {
            let mut perms = fs::metadata(&p).unwrap().permissions();
            perms.set_mode(0o755);
            fs::set_permissions(&p, perms).unwrap();
        }
        p
    }

    fn sample_request(cwd: &Path, ctx: Option<Map<String, Value>>) -> SurfaceLaunchRequest {
        let mut env = BTreeMap::new();
        env.insert(
            "AGENT_WAKE_STATE_DIR".to_string(),
            "/tmp/wake-state".to_string(),
        );
        env.insert("AGENT_WAKE_PROFILE".to_string(), "default".to_string());
        SurfaceLaunchRequest {
            launch_id: "dln_test123".to_string(),
            cwd: cwd.to_path_buf(),
            title: "agent-wake: pi (sess-1)".to_string(),
            argv: vec![
                "/usr/local/bin/pi".to_string(),
                "--session".to_string(),
                "/tmp/sess-1.jsonl".to_string(),
            ],
            env,
            surface_kind: Some("rex".to_string()),
            surface_context: ctx,
            session_ref: SessionRef {
                harness: "pi".to_string(),
                host_profile: "default".to_string(),
                session_id: "sess-1".to_string(),
            },
            consumer_id: "pi:sess-1".to_string(),
            session_path: Some("/tmp/sess-1.jsonl".to_string()),
            spawn_timeout: StdDuration::from_secs(5),
        }
    }

    #[test]
    fn rex_surface_targets_captured_session_and_falls_back_on_exit_3() {
        let tmp = tempfile::tempdir().unwrap();
        let log = tmp.path().join("rex.log");
        let shim = write_shim(
            tmp.path(),
            "fake-rex",
            &format!(
                "#!/bin/sh\n\
                 printf 'CALL|SERVER=%s|PWD=%s|ARGS=' \"$REX_SERVER\" \"$PWD\" >> '{log}'\n\
                 for a in \"$@\"; do printf '[%s]' \"$a\" >> '{log}'; done\n\
                 printf '\\n' >> '{log}'\n\
                 for a in \"$@\"; do\n\
                   if [ \"$a\" = 'session:gone' ]; then exit 3; fi\n\
                 done\n\
                 exit 0\n",
                log = log.display()
            ),
        );

        let mut ctx = Map::new();
        ctx.insert("session_id".into(), Value::String("session:gone".into()));
        ctx.insert(
            "server".into(),
            Value::String("unix:///tmp/rex.sock".into()),
        );
        let req = sample_request(tmp.path(), Some(ctx));
        let surface = RexSurface::new(Some(shim.to_string_lossy().to_string()), vec![]);
        let res = surface.launch(&req, &|| false).unwrap();
        assert_eq!(res.exit_code, 0);

        let recorded = fs::read_to_string(&log).unwrap();
        let lines: Vec<&str> = recorded.lines().collect();
        assert_eq!(lines.len(), 2, "expected primary call + exit-3 fallback");
        assert!(lines[0].contains("SERVER=unix:///tmp/rex.sock"));
        assert!(lines[0].contains("[--autostart=false][window][new][-s][session:gone][-c]"));
        assert!(lines[0].contains("[--][env][AGENT_WAKE_PROFILE=default][AGENT_WAKE_STATE_DIR=/tmp/wake-state][/usr/local/bin/pi][--session][/tmp/sess-1.jsonl]"));
        assert!(!lines[1].contains("[-s]"));
        assert!(lines[1].contains("[--autostart=false][window][new][-c]"));
    }

    #[test]
    fn tmux_surface_passes_socket_target_env_and_direct_argv() {
        let tmp = tempfile::tempdir().unwrap();
        let log = tmp.path().join("tmux.log");
        let shim = write_shim(
            tmp.path(),
            "fake-tmux",
            &format!(
                "#!/bin/sh\n\
                 for a in \"$@\"; do printf '[%s]' \"$a\" >> '{log}'; done\n\
                 printf '\\n' >> '{log}'\n\
                 exit 0\n",
                log = log.display()
            ),
        );

        let mut ctx = Map::new();
        ctx.insert(
            "socket_path".into(),
            Value::String("/tmp/tmux-1000/default".into()),
        );
        ctx.insert("session_name".into(), Value::String("work".into()));
        let req = sample_request(tmp.path(), Some(ctx));
        let surface = TmuxSurface::new(Some(shim.to_string_lossy().to_string()), vec![]);
        surface.launch(&req, &|| false).unwrap();

        let recorded = fs::read_to_string(&log).unwrap();
        assert!(recorded.contains(
            "[-S][/tmp/tmux-1000/default][new-window][-t][work:][-n][agent-wake: pi (sess-1)][-c]"
        ));
        assert!(recorded.contains("[-e][AGENT_WAKE_PROFILE=default][-e][AGENT_WAKE_STATE_DIR=/tmp/wake-state][--][/usr/local/bin/pi][--session][/tmp/sess-1.jsonl]"));
    }

    #[test]
    fn zellij_surface_opens_new_tab_and_runs_in_place() {
        let tmp = tempfile::tempdir().unwrap();
        let log = tmp.path().join("zellij.log");
        let shim = write_shim(
            tmp.path(),
            "fake-zellij",
            &format!(
                "#!/bin/sh\n\
                 for a in \"$@\"; do printf '[%s]' \"$a\" >> '{log}'; done\n\
                 printf '\\n' >> '{log}'\n\
                 exit 0\n",
                log = log.display()
            ),
        );

        let mut ctx = Map::new();
        ctx.insert("session_name".into(), Value::String("dev".into()));
        let req = sample_request(tmp.path(), Some(ctx));
        let surface = ZellijSurface::new(Some(shim.to_string_lossy().to_string()), vec![]);
        surface.launch(&req, &|| false).unwrap();

        let recorded = fs::read_to_string(&log).unwrap();
        let lines: Vec<&str> = recorded.lines().collect();
        assert_eq!(lines.len(), 2);
        assert!(lines[0].contains("[--session][dev][action][new-tab][--cwd]"));
        assert!(lines[0].contains("[--name][agent-wake: pi (sess-1)]"));
        assert!(lines[1].contains("[--session][dev][run][--in-place][--cwd]"));
        assert!(lines[1].contains("[--][env][AGENT_WAKE_PROFILE=default][AGENT_WAKE_STATE_DIR=/tmp/wake-state][/usr/local/bin/pi][--session][/tmp/sess-1.jsonl]"));
    }

    #[test]
    fn ghostty_surface_linux_and_macos_invocations() {
        let tmp = tempfile::tempdir().unwrap();
        let log = tmp.path().join("ghostty.log");
        let shim = write_shim(
            tmp.path(),
            "fake-ghostty",
            &format!(
                "#!/bin/sh\n\
                 for a in \"$@\"; do printf '[%s]' \"$a\" >> '{log}'; done\n\
                 printf '\\n' >> '{log}'\n\
                 exit 0\n",
                log = log.display()
            ),
        );

        let mut ctx = Map::new();
        ctx.insert("class".into(), Value::String("com.example.ghostty".into()));
        let req = sample_request(tmp.path(), Some(ctx));

        let linux = GhosttySurface::new(
            Some(shim.to_string_lossy().to_string()),
            vec![],
            GhosttyPlatform::Linux,
        );
        linux.launch(&req, &|| false).unwrap();
        let recorded = fs::read_to_string(&log).unwrap();
        assert!(
            recorded.contains("[+new-window][--class=com.example.ghostty][--working-directory=")
        );
        assert!(recorded.contains("[--title=agent-wake: pi (sess-1)][-e][env][AGENT_WAKE_PROFILE=default][AGENT_WAKE_STATE_DIR=/tmp/wake-state][/usr/local/bin/pi][--session][/tmp/sess-1.jsonl]"));

        let macos = GhosttySurface::new(None, vec![], GhosttyPlatform::MacOs);
        let (mac_prog, mac_args) = macos.build_invocation(&req);
        assert_eq!(mac_prog, "/usr/bin/open");
        assert_eq!(&mac_args[0..3], &["-na", "Ghostty.app", "--args"]);
        assert!(
            mac_args
                .iter()
                .any(|a| a.starts_with("--working-directory="))
        );
        assert!(mac_args.iter().any(|a| a == "-e"));
    }

    #[test]
    fn custom_surface_passes_structured_json_stdin_and_handles_errors() {
        let tmp = tempfile::tempdir().unwrap();
        let out_json = tmp.path().join("payload.json");
        let args_log = tmp.path().join("args.log");
        let shim = write_shim(
            tmp.path(),
            "fake-custom",
            &format!(
                "#!/bin/sh\n\
                 printf '%s\\n' \"$*\" > '{args_log}'\n\
                 cat > '{out_json}'\n\
                 exit 0\n",
                args_log = args_log.display(),
                out_json = out_json.display()
            ),
        );

        let mut ctx = Map::new();
        ctx.insert("workspace".into(), Value::String("ops".into()));
        let req = sample_request(tmp.path(), Some(ctx));
        let surface = CustomSurface::new(
            shim.to_string_lossy().to_string(),
            vec!["--profile".to_string(), "main".to_string()],
        );
        surface.launch(&req, &|| false).unwrap();

        assert_eq!(
            fs::read_to_string(&args_log).unwrap().trim(),
            "--profile main"
        );
        let parsed: Value = serde_json::from_str(&fs::read_to_string(&out_json).unwrap()).unwrap();
        assert_eq!(parsed["protocol_version"], 1);
        assert_eq!(parsed["launch_id"], "dln_test123");
        assert_eq!(parsed["consumer_id"], "pi:sess-1");
        assert_eq!(parsed["argv"][0], "/usr/local/bin/pi");
        assert_eq!(parsed["surface_context"]["workspace"], "ops");

        let failing = write_shim(
            tmp.path(),
            "fake-fail",
            "#!/bin/sh\necho 'mux unavailable' >&2\nexit 17\n",
        );
        let fail_surface = CustomSurface::new(failing.to_string_lossy().to_string(), vec![]);
        let err = fail_surface.launch(&req, &|| false).unwrap_err();
        assert_eq!(err.reason, "surface_nonzero_exit");
        assert_eq!(err.exit_code, Some(17));
        assert!(err.message.contains("mux unavailable"));
    }

    #[test]
    fn surface_spawn_timeout_kills_hanging_process() {
        let tmp = tempfile::tempdir().unwrap();
        let hang = write_shim(tmp.path(), "fake-hang", "#!/bin/sh\nsleep 30\n");
        let mut req = sample_request(tmp.path(), None);
        req.spawn_timeout = StdDuration::from_millis(150);
        let surface = CustomSurface::new(hang.to_string_lossy().to_string(), vec![]);
        let err = surface.launch(&req, &|| false).unwrap_err();
        assert_eq!(err.reason, "surface_spawn_timeout");
        assert_eq!(err.exit_code, None);
    }

    #[test]
    fn surface_backgrounded_descendant_does_not_block_after_exit() {
        let tmp = tempfile::tempdir().unwrap();
        // Wrapper consumes stdin, backgrounds a descendant that inherits stdout/stderr, and exits 0.
        let bg = write_shim(
            tmp.path(),
            "fake-bg",
            "#!/bin/sh\ncat > /dev/null\nsleep 5 &\nexit 0\n",
        );
        let mut req = sample_request(tmp.path(), None);
        req.spawn_timeout = StdDuration::from_millis(120);
        let surface = CustomSurface::new(bg.to_string_lossy().to_string(), vec![]);
        let started = Instant::now();
        let res = surface.launch(&req, &|| false).unwrap();
        assert_eq!(res.exit_code, 0);
        assert!(
            started.elapsed() < StdDuration::from_millis(800),
            "backgrounded descendant inheriting stdout/stderr must not hang launch completion (elapsed: {:?})",
            started.elapsed()
        );
    }

    #[test]
    fn custom_surface_large_payload_respects_spawn_timeout_when_stdin_unread() {
        let tmp = tempfile::tempdir().unwrap();
        // Wrapper ignores stdin while sleeping; payload > pipe buffer (128 KiB) must not deadlock write_all.
        let ignore = write_shim(tmp.path(), "fake-ignore-stdin", "#!/bin/sh\nsleep 30\n");
        let mut ctx = Map::new();
        ctx.insert("blob".into(), Value::String("x".repeat(128 * 1024)));
        let mut req = sample_request(tmp.path(), Some(ctx));
        req.spawn_timeout = StdDuration::from_millis(150);
        let surface = CustomSurface::new(ignore.to_string_lossy().to_string(), vec![]);
        let started = Instant::now();
        let err = surface.launch(&req, &|| false).unwrap_err();
        assert_eq!(err.reason, "surface_spawn_timeout");
        assert!(
            started.elapsed() < StdDuration::from_secs(2),
            "large unread stdin payload must time out promptly (elapsed: {:?})",
            started.elapsed()
        );
    }
}
