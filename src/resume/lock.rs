use rusqlite::{Connection, ErrorCode as SqliteErrorCode, OpenFlags};
use std::fs::{File, OpenOptions};
use std::path::{Path, PathBuf};

use crate::error::{ApiError, ErrorCode, Result};
use crate::model::ExclusionMechanism;
use crate::paths::{ProfilePaths, open_private_rw, set_file_private_perms};
use crate::store::map_sqlite_err;

/// Kernel-enforced continuous single-writer exclusion lock held for a canonical `exclusion_key`.
///
/// Enforces `docs/protocol.md` §6.4 (D5): each writable history uses exactly one OS lock
/// mechanism (`sqlite_delete_shared_exclusive` or `flock_continuous`), never mixed.
pub enum WriterLockGuard {
    Sqlite(SqliteWriterLock),
    Flock(FlockWriterLock),
}

impl WriterLockGuard {
    pub fn lock_path(&self) -> &Path {
        match self {
            Self::Sqlite(l) => &l.path,
            Self::Flock(l) => &l.path,
        }
    }

    pub fn mechanism(&self) -> ExclusionMechanism {
        match self {
            Self::Sqlite(_) => ExclusionMechanism::SqliteDeleteSharedExclusive,
            Self::Flock(_) => ExclusionMechanism::FlockContinuous,
        }
    }
}

pub struct SqliteWriterLock {
    conn: Option<Connection>,
    path: PathBuf,
}

impl Drop for SqliteWriterLock {
    fn drop(&mut self) {
        if let Some(conn) = self.conn.take() {
            let _ = conn.execute_batch("ROLLBACK;");
            let _ = conn.close();
        }
    }
}

pub struct FlockWriterLock {
    file: File,
    path: PathBuf,
}

impl Drop for FlockWriterLock {
    fn drop(&mut self) {
        #[cfg(unix)]
        {
            use std::os::unix::io::AsRawFd;
            unsafe {
                let _ = libc::flock(self.file.as_raw_fd(), libc::LOCK_UN);
            }
        }
        let _ = &self.file;
    }
}

fn is_sqlite_busy(err: &rusqlite::Error) -> bool {
    matches!(
        err.sqlite_error_code(),
        Some(SqliteErrorCode::DatabaseBusy | SqliteErrorCode::DatabaseLocked)
    )
}

/// Acquires an exclusive non-blocking kernel lock matching `mechanism` on the canonical
/// lock file for `exclusion_key`.
///
/// Returns `Ok(None)` when a live reader/writer or competing launcher holds the lock.
pub fn try_acquire_exclusive_writer_lock(
    paths: &ProfilePaths,
    exclusion_key: &str,
    mechanism: ExclusionMechanism,
) -> Result<Option<WriterLockGuard>> {
    paths.ensure_locks_dir()?;
    match mechanism {
        ExclusionMechanism::SqliteDeleteSharedExclusive => {
            let path = paths.writer_lock_path(exclusion_key, "sqlite3");
            try_acquire_sqlite_exclusive(&path).map(|opt| opt.map(WriterLockGuard::Sqlite))
        }
        ExclusionMechanism::FlockContinuous => {
            let path = paths.writer_lock_path(exclusion_key, "flock");
            try_acquire_flock(&path, true).map(|opt| opt.map(WriterLockGuard::Flock))
        }
    }
}

/// Acquires a shared non-blocking kernel lock matching `mechanism` on the canonical
/// lock file for `exclusion_key` (used by cooperating live views and tests).
///
/// Returns `Ok(None)` when an exclusive launcher lock is currently held.
pub fn try_acquire_shared_writer_lock(
    paths: &ProfilePaths,
    exclusion_key: &str,
    mechanism: ExclusionMechanism,
) -> Result<Option<WriterLockGuard>> {
    paths.ensure_locks_dir()?;
    match mechanism {
        ExclusionMechanism::SqliteDeleteSharedExclusive => {
            let path = paths.writer_lock_path(exclusion_key, "sqlite3");
            try_acquire_sqlite_shared(&path).map(|opt| opt.map(WriterLockGuard::Sqlite))
        }
        ExclusionMechanism::FlockContinuous => {
            let path = paths.writer_lock_path(exclusion_key, "flock");
            try_acquire_flock(&path, false).map(|opt| opt.map(WriterLockGuard::Flock))
        }
    }
}

fn open_sqlite_lock_conn(path: &Path) -> Result<Connection> {
    if !path.exists() {
        let _ = open_private_rw(path)?;
    }
    let flags = OpenFlags::SQLITE_OPEN_READ_WRITE
        | OpenFlags::SQLITE_OPEN_CREATE
        | OpenFlags::SQLITE_OPEN_NO_MUTEX;
    let conn = Connection::open_with_flags(path, flags)
        .map_err(|e| map_sqlite_err(e, "open writer lock sqlite"))?;
    set_file_private_perms(path)?;
    conn.execute_batch("PRAGMA busy_timeout = 0;")
        .map_err(|e| map_sqlite_err(e, "set writer lock busy_timeout"))?;
    Ok(conn)
}

fn try_acquire_sqlite_exclusive(path: &Path) -> Result<Option<SqliteWriterLock>> {
    let conn = open_sqlite_lock_conn(path)?;
    // Ensure page 1 exists in DELETE journal mode before entering BEGIN EXCLUSIVE so
    // concurrent SHARED readers always contend on a real non-empty database file.
    let needs_init = std::fs::metadata(path)
        .map(|m| m.len() == 0)
        .unwrap_or(true);
    if needs_init {
        match conn.execute_batch(
            "PRAGMA journal_mode = DELETE; \
             CREATE TABLE IF NOT EXISTS lock_anchor (singleton INTEGER PRIMARY KEY CHECK (singleton = 1));",
        ) {
            Ok(()) => {}
            Err(err) if is_sqlite_busy(&err) => return Ok(None),
            Err(err) => return Err(map_sqlite_err(err, "initialize sqlite writer lock anchor")),
        }
    }
    // Acquire EXCLUSIVE immediately under busy_timeout = 0; fails with SQLITE_BUSY if ANY
    // cooperating live view holds SHARED or another launcher holds EXCLUSIVE.
    match conn.execute_batch("BEGIN EXCLUSIVE;") {
        Ok(()) => Ok(Some(SqliteWriterLock {
            conn: Some(conn),
            path: path.to_path_buf(),
        })),
        Err(err) if is_sqlite_busy(&err) => Ok(None),
        Err(err) => Err(map_sqlite_err(err, "acquire sqlite exclusive writer lock")),
    }
}

fn try_acquire_sqlite_shared(path: &Path) -> Result<Option<SqliteWriterLock>> {
    let conn = open_sqlite_lock_conn(path)?;
    // Ensure page 1 exists (DELETE journal mode) so BEGIN DEFERRED + SELECT holds a real
    // kernel POSIX SHARED lock across processes (SQLite does not lock a 0-byte file on read).
    let needs_init = std::fs::metadata(path)
        .map(|m| m.len() == 0)
        .unwrap_or(true);
    if needs_init {
        match conn.execute_batch(
            "PRAGMA journal_mode = DELETE; \
             CREATE TABLE IF NOT EXISTS lock_anchor (singleton INTEGER PRIMARY KEY CHECK (singleton = 1));",
        ) {
            Ok(()) => {}
            Err(err) if is_sqlite_busy(&err) => return Ok(None),
            Err(err) => return Err(map_sqlite_err(err, "initialize sqlite writer lock anchor")),
        }
    }
    match conn.execute_batch("BEGIN DEFERRED;") {
        Ok(()) => {}
        Err(err) if is_sqlite_busy(&err) => return Ok(None),
        Err(err) => return Err(map_sqlite_err(err, "begin sqlite shared writer lock")),
    }
    let count_res: rusqlite::Result<i64> =
        conn.query_row("SELECT count(*) FROM sqlite_master", [], |r| r.get(0));
    match count_res {
        Ok(_) => Ok(Some(SqliteWriterLock {
            conn: Some(conn),
            path: path.to_path_buf(),
        })),
        Err(err) if is_sqlite_busy(&err) => {
            let _ = conn.execute_batch("ROLLBACK;");
            Ok(None)
        }
        Err(err) => {
            let _ = conn.execute_batch("ROLLBACK;");
            Err(map_sqlite_err(err, "acquire sqlite shared writer lock"))
        }
    }
}

fn try_acquire_flock(path: &Path, exclusive: bool) -> Result<Option<FlockWriterLock>> {
    #[cfg(unix)]
    {
        use std::os::unix::fs::OpenOptionsExt;
        use std::os::unix::io::AsRawFd;

        let file = OpenOptions::new()
            .create(true)
            .read(true)
            .write(true)
            .truncate(false)
            .mode(0o600)
            .open(path)
            .map_err(|e| {
                ApiError::new(
                    ErrorCode::StoreUnreadable,
                    format!(
                        "Failed to open flock writer lock '{}': {}",
                        path.display(),
                        e
                    ),
                )
            })?;
        set_file_private_perms(path)?;
        let op = if exclusive {
            libc::LOCK_EX | libc::LOCK_NB
        } else {
            libc::LOCK_SH | libc::LOCK_NB
        };
        let rc = unsafe { libc::flock(file.as_raw_fd(), op) };
        if rc == 0 {
            Ok(Some(FlockWriterLock {
                file,
                path: path.to_path_buf(),
            }))
        } else {
            let err = std::io::Error::last_os_error();
            if err.kind() == std::io::ErrorKind::WouldBlock {
                Ok(None)
            } else {
                Err(ApiError::new(
                    ErrorCode::StoreUnreadable,
                    format!("Failed to acquire flock '{}': {}", path.display(), err),
                ))
            }
        }
    }
    #[cfg(not(unix))]
    {
        let _ = (path, exclusive);
        Err(ApiError::new(
            ErrorCode::ResumeUnsupported,
            "flock_continuous exclusion mechanism is only supported on Unix platforms.",
        ))
    }
}
