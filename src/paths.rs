use sha2::{Digest, Sha256};
use std::fs::{self, File, OpenOptions};
use std::io;
use std::path::{Path, PathBuf};

use crate::error::{ApiError, ErrorCode, Result};
use crate::model::DaemonPhase;
use crate::validate::validate_wake_profile;

pub const STATE_DIR_ENV: &str = "AGENT_WAKE_STATE_DIR";

#[derive(Debug, Clone)]
pub struct ProfilePaths {
    pub state_root: PathBuf,
    pub wake_profile: String,
    pub profile_dir: PathBuf,
    pub db_path: PathBuf,
    pub config_path: PathBuf,
    pub migrate_lock_path: PathBuf,
    pub daemon_phase_path: PathBuf,
    pub scheduler_lock_path: PathBuf,
    pub scheduler_wake_sock_path: PathBuf,
    pub scheduler_log_path: PathBuf,
}

impl ProfilePaths {
    pub fn resolve(state_root: Option<&Path>, wake_profile: &str) -> Result<Self> {
        validate_wake_profile(wake_profile)?;
        let root = match state_root {
            Some(p) => p.to_path_buf(),
            None => default_state_root()?,
        };
        let profile_dir = root.join("profiles").join(wake_profile);
        Ok(Self {
            db_path: profile_dir.join("inbox.sqlite3"),
            config_path: profile_dir.join("config.json"),
            migrate_lock_path: profile_dir.join("migrate.lock"),
            daemon_phase_path: profile_dir.join("daemon-phase.json"),
            scheduler_lock_path: profile_dir.join("scheduler.lock"),
            scheduler_wake_sock_path: profile_dir.join("scheduler.wake.sock"),
            scheduler_log_path: profile_dir.join("scheduler.log"),
            state_root: root,
            wake_profile: wake_profile.to_string(),
            profile_dir,
        })
    }

    /// Creates private state directories (`0o700` on Unix) owned by `agent-wake`.
    /// Never modifies permissions on a pre-existing `state_root` directory (e.g. `--state-dir .`).
    /// Must only be called on write/init paths.
    pub fn ensure_private_dirs(&self) -> Result<()> {
        let profiles_dir = self.state_root.join("profiles");
        if !path_exists_checked(&self.state_root)? {
            create_private_dir(&self.state_root)?;
        } else {
            let meta = fs::metadata(&self.state_root).map_err(|e| {
                ApiError::new(
                    ErrorCode::StoreUnreadable,
                    format!(
                        "Unable to inspect state root '{}': {}",
                        self.state_root.display(),
                        e
                    ),
                )
            })?;
            if !meta.is_dir() {
                return Err(ApiError::new(
                    ErrorCode::StoreUnreadable,
                    format!(
                        "State root '{}' exists and is not a directory.",
                        self.state_root.display()
                    ),
                ));
            }
        }
        create_private_dir(&profiles_dir)?;
        create_private_dir(&self.profile_dir)?;
        Ok(())
    }

    /// Ensures the private `locks/` directory under `state_root` exists (`0o700` on Unix).
    /// Writer exclusion locks live under `state_root/locks/` so two profiles sharing the same
    /// `state_root` and targeting the same canonical writable history share one OS lock file.
    pub fn ensure_locks_dir(&self) -> Result<PathBuf> {
        if !path_exists_checked(&self.state_root)? {
            create_private_dir(&self.state_root)?;
        }
        let locks_dir = self.state_root.join("locks");
        create_private_dir(&locks_dir)?;
        Ok(locks_dir)
    }

    /// Deterministic private path for a continuous single-writer exclusion lock keyed strictly by
    /// the SHA-256 digest of `exclusion_key`.
    pub fn writer_lock_path(&self, exclusion_key: &str, ext: &str) -> PathBuf {
        let mut hasher = Sha256::new();
        hasher.update(exclusion_key.as_bytes());
        let digest = hasher.finalize();
        let mut hex = String::with_capacity(64);
        for b in digest {
            use std::fmt::Write as _;
            let _ = write!(&mut hex, "{:02x}", b);
        }
        self.state_root
            .join("locks")
            .join(format!("writer-{}.{}", hex, ext))
    }

    /// Deterministic private companion lock path held exclusively by a spawned resume child so
    /// writer exclusion survives unexpected launcher death without any gap.
    pub fn writer_child_lock_path(&self, exclusion_key: &str, ext: &str) -> PathBuf {
        let mut hasher = Sha256::new();
        hasher.update(exclusion_key.as_bytes());
        let digest = hasher.finalize();
        let mut hex = String::with_capacity(64);
        for b in digest {
            use std::fmt::Write as _;
            let _ = write!(&mut hex, "{:02x}", b);
        }
        self.state_root
            .join("locks")
            .join(format!("writer-{}.child.{}", hex, ext))
    }

    /// Acquires a non-blocking shared lock on `migrate.lock` if the lock file already exists,
    /// without creating any file. Readers hold the returned guard across the entire read so
    /// concurrent `restore_store` / migrations cannot replace the database or unlink its WAL
    /// underneath an active reader.
    pub fn try_acquire_read_migrate_lock(&self) -> Result<ReadLockState> {
        if !path_exists_checked(&self.migrate_lock_path)? {
            return Ok(ReadLockState::NoLockFile);
        }
        let file = match OpenOptions::new().read(true).open(&self.migrate_lock_path) {
            Ok(f) => f,
            Err(e) if e.kind() == io::ErrorKind::NotFound => return Ok(ReadLockState::NoLockFile),
            Err(e) => {
                return Err(ApiError::new(
                    ErrorCode::StoreUnreadable,
                    format!(
                        "Unable to inspect maintenance lock '{}': {}",
                        self.migrate_lock_path.display(),
                        e
                    ),
                ));
            }
        };
        match try_flock(&file, false) {
            Ok(true) => Ok(ReadLockState::Acquired(FileLockGuard { file })),
            Ok(false) => Ok(ReadLockState::Updating),
            Err(e) => Err(ApiError::new(
                ErrorCode::StoreUnreadable,
                format!("Unable to check maintenance lock: {}", e),
            )),
        }
    }

    /// Acquires an exclusive migration/maintenance lock (blocking). Write/init path only.
    pub fn acquire_exclusive_migrate_lock(&self) -> Result<FileLockGuard> {
        self.ensure_private_dirs()?;
        let file = open_private_rw(&self.migrate_lock_path)?;
        flock_blocking(&file, true).map_err(|e| {
            ApiError::new(
                ErrorCode::StoreUnreadable,
                format!("Failed to acquire exclusive migrate.lock: {}", e),
            )
        })?;
        Ok(FileLockGuard { file })
    }

    /// Acquires a shared lock on `migrate.lock` (blocking) so normal writes serialize
    /// cleanly behind concurrent `init_store` or `restore_store` without blocking each other.
    pub fn acquire_shared_migrate_lock(&self) -> Result<FileLockGuard> {
        let file = open_private_rw(&self.migrate_lock_path)?;
        flock_blocking(&file, false).map_err(|e| {
            ApiError::new(
                ErrorCode::StoreUnreadable,
                format!("Failed to acquire shared migrate.lock: {}", e),
            )
        })?;
        Ok(FileLockGuard { file })
    }

    /// Acquires a non-blocking exclusive lock on `scheduler.lock`, electing at most one active
    /// resident scheduler process for this profile without blocking direct CLI SQLite access.
    ///
    /// Retries briefly (up to 150 ms) on `WouldBlock` so transient shared lock probes from
    /// concurrent read-only CLI commands never cause a false `lease_held_by_other`.
    pub fn try_acquire_scheduler_lock(&self) -> Result<Option<FileLockGuard>> {
        self.ensure_private_dirs()?;
        let file = open_private_rw(&self.scheduler_lock_path)?;
        let deadline = std::time::Instant::now() + std::time::Duration::from_millis(150);
        loop {
            match try_flock(&file, true) {
                Ok(true) => return Ok(Some(FileLockGuard { file })),
                Ok(false) => {
                    if std::time::Instant::now() >= deadline {
                        return Ok(None);
                    }
                    std::thread::sleep(std::time::Duration::from_millis(2));
                }
                Err(e) => {
                    return Err(ApiError::new(
                        ErrorCode::StoreUnreadable,
                        format!("Failed to acquire scheduler.lock: {}", e),
                    ));
                }
            }
        }
    }

    /// Read-only check of whether an active scheduler holds `scheduler.lock`.
    /// Never creates files or directories.
    pub fn is_scheduler_lock_held(&self) -> Result<bool> {
        if !path_exists_checked(&self.scheduler_lock_path)? {
            return Ok(false);
        }
        let file = match OpenOptions::new()
            .read(true)
            .open(&self.scheduler_lock_path)
        {
            Ok(f) => f,
            Err(e) if e.kind() == io::ErrorKind::NotFound => return Ok(false),
            Err(e) => {
                return Err(ApiError::new(
                    ErrorCode::StoreUnreadable,
                    format!(
                        "Unable to inspect scheduler lock '{}': {}",
                        self.scheduler_lock_path.display(),
                        e
                    ),
                ));
            }
        };
        match try_flock(&file, false) {
            Ok(true) => {
                let _ = unlock_flock(&file);
                Ok(false)
            }
            Ok(false) => Ok(true),
            Err(e) => Err(ApiError::new(
                ErrorCode::StoreUnreadable,
                format!("Unable to check scheduler lock: {}", e),
            )),
        }
    }

    /// Best-effort non-blocking wakeup nudge to an active scheduler listening on `scheduler.wake.sock`.
    pub fn notify_scheduler_wake(&self) {
        #[cfg(unix)]
        {
            if let Ok(sock) = std::os::unix::net::UnixDatagram::unbound() {
                let _ = sock.set_nonblocking(true);
                let _ = sock.send_to(b"w", &self.scheduler_wake_sock_path);
            }
        }
    }

    /// Reads optional daemon phase state without creating any files or spawning any daemon.
    /// Cross-checks `scheduler.lock` so a `SIGKILL`ed scheduler does not leave a stale `"ready"` phase.
    pub fn observe_daemon_phase(&self) -> DaemonPhase {
        let lock_held = self.is_scheduler_lock_held().unwrap_or(false);
        let parsed = fs::read_to_string(&self.daemon_phase_path)
            .ok()
            .and_then(|c| serde_json::from_str::<serde_json::Value>(&c).ok());

        if let Some(val) = parsed {
            let phase = val.get("phase").and_then(|v| v.as_str());
            let managed_by_scheduler =
                val.get("managed_by").and_then(|v| v.as_str()) == Some("scheduler");
            return match phase {
                Some("paused") => DaemonPhase::Paused,
                Some("updating") => DaemonPhase::Updating,
                Some("ready") => {
                    if managed_by_scheduler && !lock_held {
                        DaemonPhase::Offline
                    } else {
                        DaemonPhase::Ready
                    }
                }
                _ => {
                    if lock_held {
                        DaemonPhase::Ready
                    } else {
                        DaemonPhase::Offline
                    }
                }
            };
        }

        if lock_held {
            DaemonPhase::Ready
        } else {
            DaemonPhase::Offline
        }
    }
}

pub enum ReadLockState {
    NoLockFile,
    Acquired(FileLockGuard),
    Updating,
}

pub struct FileLockGuard {
    file: File,
}

impl Drop for FileLockGuard {
    fn drop(&mut self) {
        let _ = unlock_flock(&self.file);
    }
}

pub fn default_state_root() -> Result<PathBuf> {
    if let Ok(env_dir) = std::env::var(STATE_DIR_ENV)
        && !env_dir.is_empty()
    {
        return Ok(PathBuf::from(env_dir));
    }
    if let Ok(xdg) = std::env::var("XDG_STATE_HOME")
        && !xdg.is_empty()
    {
        return Ok(PathBuf::from(xdg).join("agent-wake"));
    }
    if let Ok(home) = std::env::var("HOME")
        && !home.is_empty()
    {
        return Ok(PathBuf::from(home)
            .join(".local")
            .join("state")
            .join("agent-wake"));
    }
    Err(ApiError::new(
        ErrorCode::StoreUnreadable,
        "Unable to resolve state directory: set --state-dir, AGENT_WAKE_STATE_DIR, XDG_STATE_HOME, or HOME.",
    ))
}

/// Distinguishes genuinely missing paths (`Ok(false)`) from unreadable/inaccessible parent
/// directories (`Err(StoreUnreadable)`), preventing silent fallback to `uninitialized`.
pub fn path_exists_checked(path: &Path) -> Result<bool> {
    fs::exists(path).map_err(|e| {
        ApiError::new(
            ErrorCode::StoreUnreadable,
            format!("Unable to access path '{}': {}", path.display(), e),
        )
    })
}

pub fn create_private_dir(path: &Path) -> Result<()> {
    if !path.exists() {
        fs::create_dir_all(path).map_err(|e| {
            ApiError::new(
                ErrorCode::StoreUnreadable,
                format!("Failed to create directory '{}': {}", path.display(), e),
            )
        })?;
    }
    set_dir_private_perms(path)
}

pub fn set_dir_private_perms(path: &Path) -> Result<()> {
    #[cfg(unix)]
    {
        use std::os::unix::fs::PermissionsExt;
        fs::set_permissions(path, fs::Permissions::from_mode(0o700)).map_err(|e| {
            ApiError::new(
                ErrorCode::StoreUnreadable,
                format!(
                    "Failed to set 0700 permissions on directory '{}': {}",
                    path.display(),
                    e
                ),
            )
        })?;
    }
    #[cfg(not(unix))]
    {
        let _ = path;
    }
    Ok(())
}

pub fn set_file_private_perms(path: &Path) -> Result<()> {
    #[cfg(unix)]
    {
        use std::os::unix::fs::PermissionsExt;
        if path.exists() {
            fs::set_permissions(path, fs::Permissions::from_mode(0o600)).map_err(|e| {
                ApiError::new(
                    ErrorCode::StoreUnreadable,
                    format!(
                        "Failed to set 0600 permissions on file '{}': {}",
                        path.display(),
                        e
                    ),
                )
            })?;
        }
    }
    #[cfg(not(unix))]
    {
        let _ = path;
    }
    Ok(())
}

pub fn open_private_rw(path: &Path) -> Result<File> {
    #[cfg(unix)]
    let file = {
        use std::os::unix::fs::OpenOptionsExt;
        OpenOptions::new()
            .create(true)
            .read(true)
            .write(true)
            .truncate(false)
            .mode(0o600)
            .open(path)
            .map_err(|e| {
                ApiError::new(
                    ErrorCode::StoreUnreadable,
                    format!("Failed to open '{}': {}", path.display(), e),
                )
            })?
    };
    #[cfg(not(unix))]
    let file = OpenOptions::new()
        .create(true)
        .read(true)
        .write(true)
        .truncate(false)
        .open(path)
        .map_err(|e| {
            ApiError::new(
                ErrorCode::StoreUnreadable,
                format!("Failed to open '{}': {}", path.display(), e),
            )
        })?;
    set_file_private_perms(path)?;
    Ok(file)
}

#[cfg(unix)]
fn try_flock(file: &File, exclusive: bool) -> io::Result<bool> {
    use std::os::unix::io::AsRawFd;
    let flags = if exclusive {
        libc::LOCK_EX | libc::LOCK_NB
    } else {
        libc::LOCK_SH | libc::LOCK_NB
    };
    loop {
        let ret = unsafe { libc::flock(file.as_raw_fd(), flags) };
        if ret == 0 {
            return Ok(true);
        }
        let err = io::Error::last_os_error();
        if err.kind() == io::ErrorKind::Interrupted {
            continue;
        }
        if err.kind() == io::ErrorKind::WouldBlock {
            return Ok(false);
        }
        return Err(err);
    }
}

#[cfg(unix)]
fn flock_blocking(file: &File, exclusive: bool) -> io::Result<()> {
    use std::os::unix::io::AsRawFd;
    let flags = if exclusive {
        libc::LOCK_EX
    } else {
        libc::LOCK_SH
    };
    loop {
        let ret = unsafe { libc::flock(file.as_raw_fd(), flags) };
        if ret == 0 {
            return Ok(());
        }
        let err = io::Error::last_os_error();
        if err.kind() == io::ErrorKind::Interrupted {
            continue;
        }
        return Err(err);
    }
}

#[cfg(unix)]
fn unlock_flock(file: &File) -> io::Result<()> {
    use std::os::unix::io::AsRawFd;
    loop {
        let ret = unsafe { libc::flock(file.as_raw_fd(), libc::LOCK_UN) };
        if ret == 0 {
            return Ok(());
        }
        let err = io::Error::last_os_error();
        if err.kind() == io::ErrorKind::Interrupted {
            continue;
        }
        return Err(err);
    }
}

#[cfg(not(unix))]
fn try_flock(_file: &File, _exclusive: bool) -> io::Result<bool> {
    Ok(true)
}

#[cfg(not(unix))]
fn flock_blocking(_file: &File, _exclusive: bool) -> io::Result<()> {
    Ok(())
}

#[cfg(not(unix))]
fn unlock_flock(_file: &File) -> io::Result<()> {
    Ok(())
}
