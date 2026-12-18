use serde::Serialize;
use serde_json::{Map, Value};
use std::collections::BTreeMap;
use std::fs::{File, OpenOptions};
use std::io::{Read, Write as IoWrite};
use std::path::{Path, PathBuf};
use std::process::{Command, Stdio};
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

fn should_scrub_surface_env(name: &str) -> bool {
    matches!(name, "TMUX" | "TMUX_PANE" | "TMUX_SESSION" | "ZELLIJ")
        || name.starts_with("ZELLIJ_")
        || name.starts_with("REX_")
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct SurfaceLaunchRequest {
    pub launch_id: String,
    pub delivery_id: u64,
    pub occurrence_id: String,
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
    delivery_id: u64,
    occurrence_id: &'a str,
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

struct PrivateTempFile {
    file: File,
    #[cfg(not(unix))]
    path: PathBuf,
}

#[cfg(not(unix))]
impl Drop for PrivateTempFile {
    fn drop(&mut self) {
        let _ = std::fs::remove_file(&self.path);
    }
}

/// Write bounded stdin payload bytes to a private `0o600` temp file and return a strictly
/// read-only handle (unlinked immediately on Unix) so the child cannot grow the file and
/// zero temp files remain on disk.
fn create_readonly_stdin_file(payload: &[u8]) -> std::io::Result<PrivateTempFile> {
    let dir = std::env::temp_dir();
    for _ in 0..16 {
        let mut bytes = [0u8; 16];
        getrandom::getrandom(&mut bytes)
            .map_err(|e| std::io::Error::other(format!("getrandom failed: {}", e)))?;
        let mut hex = String::with_capacity(32);
        for b in bytes {
            use std::fmt::Write;
            let _ = write!(&mut hex, "{:02x}", b);
        }
        let path = dir.join(format!("agent-wake-surface-in-{}.tmp", hex));
        let mut opts = OpenOptions::new();
        opts.write(true).create_new(true);
        #[cfg(unix)]
        {
            use std::os::unix::fs::OpenOptionsExt;
            opts.mode(0o600);
        }
        match opts.open(&path) {
            Ok(mut write_file) => {
                let write_res = write_file.write_all(payload);
                drop(write_file);
                if let Err(e) = write_res {
                    let _ = std::fs::remove_file(&path);
                    return Err(e);
                }
                let ro_res = File::open(&path);
                #[cfg(unix)]
                let _ = std::fs::remove_file(&path);
                match ro_res {
                    Ok(file) => {
                        #[cfg(unix)]
                        return Ok(PrivateTempFile { file });
                        #[cfg(not(unix))]
                        return Ok(PrivateTempFile { file, path });
                    }
                    Err(e) => {
                        #[cfg(not(unix))]
                        let _ = std::fs::remove_file(&path);
                        return Err(e);
                    }
                }
            }
            Err(e) if e.kind() == std::io::ErrorKind::AlreadyExists => continue,
            Err(e) => return Err(e),
        }
    }
    Err(std::io::Error::new(
        std::io::ErrorKind::AlreadyExists,
        "Failed to allocate unique temporary file for terminal surface stdin",
    ))
}

#[cfg(unix)]
struct PipeCapture<R> {
    reader: Option<R>,
    captured: Vec<u8>,
    eof: bool,
}

#[cfg(unix)]
impl<R: Read + std::os::unix::io::AsRawFd> PipeCapture<R> {
    fn new(reader: Option<R>) -> Self {
        if let Some(ref r) = reader {
            let _ = set_fd_nonblock(r.as_raw_fd(), true);
        }
        let eof = reader.is_none();
        Self {
            reader,
            captured: Vec::new(),
            eof,
        }
    }

    fn raw_fd(&self) -> Option<libc::c_int> {
        if self.eof {
            None
        } else {
            self.reader.as_ref().map(|r| r.as_raw_fd())
        }
    }

    fn drain_nonblocking(&mut self) {
        let Some(ref mut reader) = self.reader else {
            self.eof = true;
            return;
        };
        let mut scratch = [0u8; 4096];
        loop {
            match reader.read(&mut scratch) {
                Ok(0) => {
                    self.eof = true;
                    self.reader = None;
                    break;
                }
                Ok(n) => {
                    if self.captured.len() < MAX_CAPTURED_OUTPUT_BYTES {
                        let remaining = MAX_CAPTURED_OUTPUT_BYTES - self.captured.len();
                        let take = n.min(remaining);
                        self.captured.extend_from_slice(&scratch[..take]);
                    }
                }
                Err(e) if e.kind() == std::io::ErrorKind::WouldBlock => break,
                Err(e) if e.kind() == std::io::ErrorKind::Interrupted => continue,
                Err(_) => {
                    self.eof = true;
                    self.reader = None;
                    break;
                }
            }
        }
    }

    fn into_string(self) -> String {
        String::from_utf8_lossy(&self.captured).trim().to_string()
    }
}

#[cfg(unix)]
fn set_fd_nonblock(fd: libc::c_int, nonblock: bool) -> std::io::Result<()> {
    let flags = unsafe { libc::fcntl(fd, libc::F_GETFL) };
    if flags < 0 {
        return Err(std::io::Error::last_os_error());
    }
    let new_flags = if nonblock {
        flags | libc::O_NONBLOCK
    } else {
        flags & !libc::O_NONBLOCK
    };
    if unsafe { libc::fcntl(fd, libc::F_SETFL, new_flags) } < 0 {
        return Err(std::io::Error::last_os_error());
    }
    Ok(())
}

#[cfg(unix)]
fn poll_pipes(fds: &[libc::c_int], timeout_ms: libc::c_int) {
    if fds.is_empty() {
        thread::sleep(StdDuration::from_millis(timeout_ms.max(1) as u64));
        return;
    }
    let mut pollfds: Vec<libc::pollfd> = fds
        .iter()
        .map(|&fd| libc::pollfd {
            fd,
            events: libc::POLLIN,
            revents: 0,
        })
        .collect();
    let _ = unsafe {
        libc::poll(
            pollfds.as_mut_ptr(),
            pollfds.len() as libc::nfds_t,
            timeout_ms,
        )
    };
}

/// If a custom wrapper exited 0 while leaving a backgrounded descendant attached to stdout or
/// stderr, hand that still-open pipe read end to a detached `cat >/dev/null` sink so the
/// descendant never dies from SIGPIPE after `agent-wake` exits AND excess output consumes zero
/// disk storage. The sink exits automatically on EOF when the last descendant closes the pipe.
#[cfg(unix)]
fn handoff_open_pipe_to_null_sink<R: Into<Stdio> + std::os::unix::io::AsRawFd>(reader: R) {
    use std::os::unix::process::CommandExt;

    if set_fd_nonblock(reader.as_raw_fd(), false).is_err() {
        return;
    }
    let cat_bin = if Path::new("/bin/cat").exists() {
        "/bin/cat"
    } else if Path::new("/usr/bin/cat").exists() {
        "/usr/bin/cat"
    } else {
        "cat"
    };
    let mut cmd = Command::new(cat_bin);
    cmd.current_dir("/")
        .stdin(reader.into())
        .stdout(Stdio::null())
        .stderr(Stdio::null());
    // SAFETY: `setsid` is async-signal-safe (POSIX.1-2008) and isolates the drain sink from
    // signals sent to `agent-wake`'s process group (e.g. `scheduler stop`).
    unsafe {
        cmd.pre_exec(|| {
            let _ = libc::setsid();
            Ok(())
        });
    }
    if let Ok(mut sink) = cmd.spawn() {
        // Reap the sink if `agent-wake` stays resident (e.g. `scheduler start`); for one-shot
        // `resume run` invocations the OS reparents and reaps `cat` automatically on EOF.
        let _ = thread::Builder::new()
            .name("aw-surface-sink-reap".to_string())
            .spawn(move || {
                let _ = sink.wait();
            });
    }
}

#[cfg(not(unix))]
fn spawn_bounded_reader<R: Read + Send + 'static>(
    mut reader: R,
) -> std::sync::mpsc::Receiver<String> {
    let (tx, rx) = std::sync::mpsc::sync_channel(1);
    let _ = thread::spawn(move || {
        let mut captured = Vec::new();
        let mut scratch = [0u8; 4096];
        loop {
            match reader.read(&mut scratch) {
                Ok(0) | Err(_) => break,
                Ok(n) => {
                    if captured.len() < MAX_CAPTURED_OUTPUT_BYTES {
                        let remaining = MAX_CAPTURED_OUTPUT_BYTES - captured.len();
                        let take = n.min(remaining);
                        captured.extend_from_slice(&scratch[..take]);
                    }
                }
            }
        }
        let _ = tx.send(String::from_utf8_lossy(&captured).trim().to_string());
    });
    rx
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
    // Keep the stdin temp file guard alive until the child exits (needed on non-Unix).
    let _stdin_tmp = if let Some(payload) = stdin_bytes {
        let tmp = create_readonly_stdin_file(payload).map_err(|e| SurfaceLaunchError {
            reason: "surface_stdin_write_failed".to_string(),
            message: format!("Failed to prepare stdin payload for surface: {}", e),
            exit_code: None,
        })?;
        Some(tmp)
    } else {
        None
    };

    let mut cmd = Command::new(program);
    cmd.args(args)
        .current_dir(cwd)
        .stdout(Stdio::piped())
        .stderr(Stdio::piped());
    if let Some(ref tmp) = _stdin_tmp {
        let stdin_child = tmp.file.try_clone().map_err(|e| SurfaceLaunchError {
            reason: "surface_stdin_write_failed".to_string(),
            message: format!("Failed to clone stdin handle for surface: {}", e),
            exit_code: None,
        })?;
        cmd.stdin(Stdio::from(stdin_child));
    } else {
        cmd.stdin(Stdio::null());
    }
    for key in SCRUBBED_AMBIENT_ENV_VARS {
        cmd.env_remove(key);
    }
    for (key, _) in std::env::vars_os() {
        if let Some(name) = key.to_str()
            && should_scrub_surface_env(name)
        {
            cmd.env_remove(name);
        }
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

    #[cfg(unix)]
    let (status, stdout, stderr) = {
        let mut stdout_cap = PipeCapture::new(child.stdout.take());
        let mut stderr_cap = PipeCapture::new(child.stderr.take());

        let status = loop {
            stdout_cap.drain_nonblocking();
            stderr_cap.drain_nonblocking();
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
                    let mut fds = Vec::with_capacity(2);
                    if let Some(fd) = stdout_cap.raw_fd() {
                        fds.push(fd);
                    }
                    if let Some(fd) = stderr_cap.raw_fd() {
                        fds.push(fd);
                    }
                    poll_pipes(&fds, 15);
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

        // Once the surface child has exited, drain any remaining buffered pipe output briefly
        // without honoring late cancellation (the tab/window is already open on exit 0).
        let post_exit_deadline = Instant::now() + StdDuration::from_millis(30);
        loop {
            stdout_cap.drain_nonblocking();
            stderr_cap.drain_nonblocking();
            if stdout_cap.eof && stderr_cap.eof {
                break;
            }
            let now = Instant::now();
            if now >= post_exit_deadline {
                break;
            }
            let mut fds = Vec::with_capacity(2);
            if let Some(fd) = stdout_cap.raw_fd() {
                fds.push(fd);
            }
            if let Some(fd) = stderr_cap.raw_fd() {
                fds.push(fd);
            }
            let rem_ms = post_exit_deadline
                .saturating_duration_since(now)
                .as_millis()
                .clamp(1, 15) as libc::c_int;
            poll_pipes(&fds, rem_ms);
        }

        // If the surface exited 0 while a backgrounded descendant still holds stdout or stderr
        // open, hand that pipe off to a detached `/dev/null` sink so the descendant never receives
        // SIGPIPE and cannot grow any temp file on disk.
        if status.success() {
            if let Some(open_stdout) = stdout_cap.reader.take() {
                handoff_open_pipe_to_null_sink(open_stdout);
            }
            if let Some(open_stderr) = stderr_cap.reader.take() {
                handoff_open_pipe_to_null_sink(open_stderr);
            }
        }

        (status, stdout_cap.into_string(), stderr_cap.into_string())
    };

    #[cfg(not(unix))]
    let (status, stdout, stderr) = {
        let stdout_rx = child.stdout.take().map(spawn_bounded_reader);
        let stderr_rx = child.stderr.take().map(spawn_bounded_reader);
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
        let drain_budget = StdDuration::from_millis(50);
        let stdout = stdout_rx
            .and_then(|rx| rx.recv_timeout(drain_budget).ok())
            .unwrap_or_default();
        let stderr = stderr_rx
            .and_then(|rx| rx.recv_timeout(drain_budget).ok())
            .unwrap_or_default();
        (status, stdout, stderr)
    };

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

#[derive(Debug, Clone, PartialEq, Eq)]
enum TmuxTarget {
    SessionId(String),
    SessionName(String),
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

    fn probe_display_message(
        &self,
        socket_path: Option<&str>,
        target: &str,
        format: &str,
        cwd: &Path,
        timeout: StdDuration,
        should_cancel: &dyn Fn() -> bool,
    ) -> Option<String> {
        let mut args = vec!["-u".to_string()];
        if let Some(socket) = socket_path {
            args.push("-S".to_string());
            args.push(socket.to_string());
        }
        args.extend([
            "display-message".to_string(),
            "-p".to_string(),
            "-t".to_string(),
            target.to_string(),
            format.to_string(),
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
        let resolved = res.stdout.trim();
        // Treat empty display-message output (returned with exit 0 by tmux when the target
        // pane/session is stale) as absent rather than a usable target.
        if resolved.is_empty()
            || resolved.len() > MAX_SURFACE_HINT_LEN
            || resolved.starts_with('-')
            || resolved.chars().any(|c| c == '\0' || c.is_control())
        {
            None
        } else {
            Some(resolved.to_string())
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
        self.probe_display_message(
            socket_path,
            pane_id,
            "#{session_id}",
            cwd,
            timeout,
            should_cancel,
        )
    }

    fn resolve_session_name_for_id(
        &self,
        socket_path: Option<&str>,
        session_id: &str,
        cwd: &Path,
        timeout: StdDuration,
        should_cancel: &dyn Fn() -> bool,
    ) -> Option<String> {
        self.probe_display_message(
            socket_path,
            &format!("{}:", session_id),
            "#{session_name}",
            cwd,
            timeout,
            should_cancel,
        )
    }

    fn build_args(
        &self,
        req: &SurfaceLaunchRequest,
        socket_path: Option<&str>,
        target_session: Option<&TmuxTarget>,
    ) -> Vec<String> {
        let mut args = Vec::new();
        if let Some(socket) = socket_path {
            args.push("-S".to_string());
            args.push(socket.to_string());
        }
        args.extend(self.extra_args.iter().cloned());
        args.push("new-window".to_string());
        if let Some(target) = target_session {
            args.push("-t".to_string());
            match target {
                TmuxTarget::SessionId(id) => args.push(format!("{}:", id)),
                // Prefix `=` enforces exact session-name matching so `work` never
                // prefix-matches another session such as `workshop`.
                TmuxTarget::SessionName(name) => args.push(format!("={}:", name)),
            }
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
        if req.argv.len() == 1 {
            // tmux executes a single command argument via `sh -c`; wrapping in
            // `env -- <exe>` ensures >= 2 argv elements so tmux uses direct execvp.
            args.push("env".to_string());
            args.push("--".to_string());
        }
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
        let captured_session_id = clean_context_str(ctx, "session_id", false);
        let captured_session_name = clean_context_str(ctx, "session_name", false);

        let mut targets: Vec<Option<TmuxTarget>> = Vec::new();
        if let Some(sid) = captured_session_id {
            // When both session_id and session_name were captured, verify the ID still
            // resolves to the captured name before targeting it so a tmux server restart
            // that reuses `$0` falls back to exact name matching instead of opening in
            // an unrelated session.
            let id_matches_name = match captured_session_name {
                Some(expected_name) => {
                    self.resolve_session_name_for_id(
                        socket_path,
                        sid,
                        &req.cwd,
                        req.spawn_timeout,
                        should_cancel,
                    )
                    .as_deref()
                        == Some(expected_name)
                }
                None => true,
            };
            if id_matches_name {
                targets.push(Some(TmuxTarget::SessionId(sid.to_string())));
            }
        }
        if let Some(sname) = captured_session_name {
            targets.push(Some(TmuxTarget::SessionName(sname.to_string())));
        }
        if targets.is_empty()
            && let Some(pane_id) = clean_context_str(ctx, "pane_id", false)
            && let Some(resolved) = self.resolve_session_from_pane(
                socket_path,
                pane_id,
                &req.cwd,
                req.spawn_timeout,
                should_cancel,
            )
        {
            targets.push(Some(TmuxTarget::SessionId(resolved)));
        }
        targets.push(None);

        let mut last_err: Option<SurfaceLaunchError> = None;
        for (idx, target) in targets.iter().enumerate() {
            let args = self.build_args(req, socket_path, target.as_ref());
            match run_command_bounded(
                &self.executable,
                &args,
                &req.cwd,
                &[],
                None,
                req.spawn_timeout,
                should_cancel,
            ) {
                Ok(res) => return Ok(res),
                Err(err)
                    if target.is_some()
                        && idx + 1 < targets.len()
                        && err.exit_code.is_some()
                        && err
                            .message
                            .to_ascii_lowercase()
                            .contains("can't find session") =>
                {
                    last_err = Some(err);
                    continue;
                }
                Err(err) => return Err(err),
            }
        }
        Err(last_err.unwrap_or_else(|| SurfaceLaunchError {
            reason: "surface_spawn_failed".to_string(),
            message: "tmux launch failed without a recorded error.".to_string(),
            exit_code: None,
        }))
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
/// Passes a structured JSON object (`protocol_version`, `launch_id`, `delivery_id`,
/// `occurrence_id`, `cwd`, `title`, `argv`, `env`, `session_ref`, `consumer_id`,
/// `session_path`, `surface_kind`, `surface_context`) on stdin and expects exit code `0`
/// within `req.spawn_timeout`.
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
            delivery_id: req.delivery_id,
            occurrence_id: &req.occurrence_id,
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
            delivery_id: 42,
            occurrence_id: "occ_test42".to_string(),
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
            "[-S][/tmp/tmux-1000/default][new-window][-t][=work:][-n][agent-wake: pi (sess-1)][-c]"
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
        assert_eq!(parsed["delivery_id"], 42);
        assert_eq!(parsed["occurrence_id"], "occ_test42");
        assert_eq!(parsed["consumer_id"], "pi:sess-1");
        assert_eq!(parsed["session_path"], "/tmp/sess-1.jsonl");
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

    #[test]
    fn tmux_surface_prefers_captured_session_id_and_falls_back_cleanly() {
        let tmp = tempfile::tempdir().unwrap();
        let log = tmp.path().join("tmux-fallback.log");
        let shim = write_shim(
            tmp.path(),
            "fake-tmux-fallback",
            &format!(
                "#!/bin/sh\n\
                 for a in \"$@\"; do printf '[%s]' \"$a\" >> '{log}'; done\n\
                 printf '\\n' >> '{log}'\n\
                 for a in \"$@\"; do\n\
                   if [ \"$a\" = 'display-message' ]; then\n\
                     printf 'stale-name\\n'\n\
                     exit 0\n\
                   fi\n\
                 done\n\
                 for a in \"$@\"; do\n\
                   if [ \"$a\" = '$9:' ]; then\n\
                     echo \"can't find session: $9\" >&2\n\
                     exit 1\n\
                   fi\n\
                   if [ \"$a\" = '=stale-name:' ]; then\n\
                     echo \"can't find session: stale-name\" >&2\n\
                     exit 1\n\
                   fi\n\
                 done\n\
                 exit 0\n",
                log = log.display()
            ),
        );

        let mut ctx = Map::new();
        ctx.insert(
            "socket_path".into(),
            Value::String("/tmp/tmux-1000/default".into()),
        );
        ctx.insert("session_id".into(), Value::String("$9".into()));
        ctx.insert("session_name".into(), Value::String("stale-name".into()));
        ctx.insert("pane_id".into(), Value::String("%2".into()));
        let req = sample_request(tmp.path(), Some(ctx));
        let surface = TmuxSurface::new(Some(shim.to_string_lossy().to_string()), vec![]);
        surface.launch(&req, &|| false).unwrap();

        let recorded = fs::read_to_string(&log).unwrap();
        let lines: Vec<&str> = recorded.lines().collect();
        assert_eq!(
            lines.len(),
            4,
            "expected display-message verify -> session_id -> exact session_name -> no -t fallback: {}",
            recorded
        );
        assert!(lines[0].contains(
            "[-u][-S][/tmp/tmux-1000/default][display-message][-p][-t][$9:][#{session_name}]"
        ));
        assert!(lines[1].contains("[-t][$9:]"));
        assert!(lines[2].contains("[-t][=stale-name:]"));
        assert!(!lines[3].contains("[-t]"));
    }

    #[test]
    fn tmux_surface_skips_reused_session_id_when_name_mismatches_and_uses_exact_name() {
        let tmp = tempfile::tempdir().unwrap();
        let log = tmp.path().join("tmux-reused-id.log");
        // Simulates a tmux server restart where `$0` now belongs to `other`, while the
        // originally captured session was `work` (now under a different ID).
        let shim = write_shim(
            tmp.path(),
            "fake-tmux-reused-id",
            &format!(
                "#!/bin/sh\n\
                 for a in \"$@\"; do printf '[%s]' \"$a\" >> '{log}'; done\n\
                 printf '\\n' >> '{log}'\n\
                 for a in \"$@\"; do\n\
                   if [ \"$a\" = 'display-message' ]; then\n\
                     printf 'other\\n'\n\
                     exit 0\n\
                   fi\n\
                 done\n\
                 exit 0\n",
                log = log.display()
            ),
        );

        let mut ctx = Map::new();
        ctx.insert(
            "socket_path".into(),
            Value::String("/tmp/tmux-1000/default".into()),
        );
        ctx.insert("session_id".into(), Value::String("$0".into()));
        ctx.insert("session_name".into(), Value::String("work".into()));
        let req = sample_request(tmp.path(), Some(ctx));
        let surface = TmuxSurface::new(Some(shim.to_string_lossy().to_string()), vec![]);
        surface.launch(&req, &|| false).unwrap();

        let recorded = fs::read_to_string(&log).unwrap();
        let lines: Vec<&str> = recorded.lines().collect();
        assert_eq!(
            lines.len(),
            2,
            "expected display-message check followed directly by exact =work: launch: {}",
            recorded
        );
        assert!(lines[0].contains("[display-message][-p][-t][$0:][#{session_name}]"));
        assert!(
            lines[1].contains("[new-window][-t][=work:]"),
            "must skip reused $0 and target exact =work: instead: {}",
            lines[1]
        );
    }

    #[test]
    fn tmux_surface_treats_empty_display_message_as_stale_and_wraps_single_argv() {
        let tmp = tempfile::tempdir().unwrap();
        let log = tmp.path().join("tmux-empty-pane.log");
        let shim = write_shim(
            tmp.path(),
            "fake-tmux-empty-pane",
            &format!(
                "#!/bin/sh\n\
                 for a in \"$@\"; do printf '[%s]' \"$a\" >> '{log}'; done\n\
                 printf '\\n' >> '{log}'\n\
                 for a in \"$@\"; do\n\
                   if [ \"$a\" = 'display-message' ]; then\n\
                     exit 0\n\
                   fi\n\
                 done\n\
                 exit 0\n",
                log = log.display()
            ),
        );

        let mut ctx = Map::new();
        ctx.insert(
            "socket_path".into(),
            Value::String("/tmp/tmux-1000/default".into()),
        );
        ctx.insert("pane_id".into(), Value::String("%99".into()));
        let mut req = sample_request(tmp.path(), Some(ctx));
        req.argv = vec!["/usr/local/bin/single-arg-agent".to_string()];

        let surface = TmuxSurface::new(Some(shim.to_string_lossy().to_string()), vec![]);
        surface.launch(&req, &|| false).unwrap();

        let recorded = fs::read_to_string(&log).unwrap();
        let lines: Vec<&str> = recorded.lines().collect();
        assert_eq!(
            lines.len(),
            2,
            "expected display-message probe followed by new-window"
        );
        assert!(lines[0].contains(
            "[-u][-S][/tmp/tmux-1000/default][display-message][-p][-t][%99][#{session_id}]"
        ));
        assert!(
            !lines[1].contains("[-t]"),
            "empty display-message stdout must be treated as stale, not passed to -t"
        );
        assert!(
            lines[1].contains("[--][env][--][/usr/local/bin/single-arg-agent]"),
            "single-element argv must be wrapped with env -- to avoid tmux sh -c: {}",
            lines[1]
        );
    }

    #[test]
    fn surface_env_scrub_matches_multiplexer_vars() {
        assert!(should_scrub_surface_env("TMUX"));
        assert!(should_scrub_surface_env("TMUX_PANE"));
        assert!(should_scrub_surface_env("TMUX_SESSION"));
        assert!(should_scrub_surface_env("ZELLIJ"));
        assert!(should_scrub_surface_env("ZELLIJ_SESSION_NAME"));
        assert!(should_scrub_surface_env("ZELLIJ_PANE_ID"));
        assert!(should_scrub_surface_env("REX_SESSION"));
        assert!(should_scrub_surface_env("REX_BLOCK"));
        assert!(should_scrub_surface_env("REX_SERVER"));
        assert!(!should_scrub_surface_env("PATH"));
        assert!(!should_scrub_surface_env("HOME"));
        assert!(!should_scrub_surface_env("TERM_PROGRAM"));
    }

    #[test]
    fn surface_ignores_cancellation_once_child_has_exited_zero() {
        let tmp = tempfile::tempdir().unwrap();
        let done_marker = tmp.path().join("child-exited.flag");
        // Child backgrounds a sleeper holding stdout open so post-exit drain runs for its full
        // 30ms window, writes its marker right before exiting 0, and our cancel callback returns
        // true once the marker exists. Launch must still succeed because the child exited 0.
        let fast = write_shim(
            tmp.path(),
            "fake-fast-exit",
            &format!(
                "#!/bin/sh\n\
                 cat > /dev/null\n\
                 sleep 0.2 &\n\
                 : > '{marker}'\n\
                 exit 0\n",
                marker = done_marker.display()
            ),
        );
        let req = sample_request(tmp.path(), None);
        let surface = CustomSurface::new(fast.to_string_lossy().to_string(), vec![]);
        let res = surface.launch(&req, &|| done_marker.exists());
        assert!(
            res.is_ok(),
            "expected Ok after child exits 0 even if cancel flips during post-exit drain, got: {:?}",
            res
        );
    }

    #[test]
    fn custom_surface_backgrounded_descendant_survives_writes_without_sigpipe() {
        let tmp = tempfile::tempdir().unwrap();
        let marker = tmp.path().join("descendant-alive.txt");
        let bg = write_shim(
            tmp.path(),
            "fake-bg-writer",
            &format!(
                "#!/bin/sh\n\
                 cat > /dev/null\n\
                 (sleep 0.15; printf 'after-exit-out\\n'; printf 'after-exit-err\\n' >&2; rc=$?; printf 'rc=%d\\n' \"$rc\" > '{marker}') &\n\
                 exit 0\n",
                marker = marker.display()
            ),
        );
        let req = sample_request(tmp.path(), None);
        let surface = CustomSurface::new(bg.to_string_lossy().to_string(), vec![]);
        let res = surface.launch(&req, &|| false).unwrap();
        assert_eq!(res.exit_code, 0);

        // Wait for the backgrounded descendant to write after launch() returned and temp handles dropped.
        let deadline = Instant::now() + StdDuration::from_secs(3);
        while !marker.exists() && Instant::now() < deadline {
            thread::sleep(StdDuration::from_millis(25));
        }
        assert_eq!(
            fs::read_to_string(&marker).unwrap_or_default().trim(),
            "rc=0",
            "backgrounded descendant must survive stdout/stderr writes without SIGPIPE"
        );
    }

    #[test]
    fn custom_surface_large_output_is_bounded_and_descendant_large_writes_survive() {
        let tmp = tempfile::tempdir().unwrap();
        let marker = tmp.path().join("large-bg-alive.txt");
        // Wrapper emits >128 KiB to stdout & stderr before exiting, and a backgrounded
        // descendant emits another >128 KiB after `launch()` returns (larger than OS pipe buffers).
        let loud = write_shim(
            tmp.path(),
            "fake-loud-wrapper",
            &format!(
                "#!/bin/sh\n\
                 cat > /dev/null\n\
                 dd if=/dev/zero bs=4096 count=36 2>/dev/null | tr '\\0' 'A'\n\
                 dd if=/dev/zero bs=4096 count=36 2>/dev/null | tr '\\0' 'B' >&2\n\
                 (\n\
                   sleep 0.15\n\
                   dd if=/dev/zero bs=4096 count=36 2>/dev/null | tr '\\0' 'C'\n\
                   rc1=$?\n\
                   dd if=/dev/zero bs=4096 count=36 2>/dev/null | tr '\\0' 'D' >&2\n\
                   rc2=$?\n\
                   printf 'out=%d err=%d\\n' \"$rc1\" \"$rc2\" > '{marker}'\n\
                 ) &\n\
                 exit 0\n",
                marker = marker.display()
            ),
        );
        let req = sample_request(tmp.path(), None);
        let surface = CustomSurface::new(loud.to_string_lossy().to_string(), vec![]);
        let res = surface.launch(&req, &|| false).unwrap();
        assert_eq!(res.exit_code, 0);
        assert!(
            res.stdout.len() <= MAX_CAPTURED_OUTPUT_BYTES,
            "stdout capture must stay bounded (got {} bytes)",
            res.stdout.len()
        );
        assert!(
            res.stderr.len() <= MAX_CAPTURED_OUTPUT_BYTES,
            "stderr capture must stay bounded (got {} bytes)",
            res.stderr.len()
        );

        let deadline = Instant::now() + StdDuration::from_secs(4);
        while !marker.exists() && Instant::now() < deadline {
            thread::sleep(StdDuration::from_millis(25));
        }
        assert_eq!(
            fs::read_to_string(&marker).unwrap_or_default().trim(),
            "out=0 err=0",
            "backgrounded descendant writing >pipe-buffer bytes must survive via detached /dev/null sink"
        );
    }
}
