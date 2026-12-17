import { createHash } from "node:crypto";
import { chmodSync, closeSync, fstatSync, mkdirSync, readSync, realpathSync, statSync } from "node:fs";
import { dirname, join, resolve } from "node:path";
import { DatabaseSync } from "node:sqlite";

export const EXCLUSION_MECHANISM_SQLITE = "sqlite_delete_shared_exclusive" as const;
export const SHARED_LOCK_SYMBOL = Symbol.for("agent-wake.pi.shared-lock.v1");

export function resolveStateRoot(explicitStateDir?: string): string {
  if (explicitStateDir?.trim()) {
    return resolve(explicitStateDir.trim());
  }
  const envDir = process.env.AGENT_WAKE_STATE_DIR?.trim();
  if (envDir) {
    return resolve(envDir);
  }
  const xdg = process.env.XDG_STATE_HOME?.trim();
  if (xdg) {
    return join(resolve(xdg), "agent-wake");
  }
  const home = process.env.HOME?.trim();
  if (home) {
    return join(resolve(home), ".local", "state", "agent-wake");
  }
  throw new Error(
    "Unable to resolve Agent Wake state directory: set AGENT_WAKE_STATE_DIR, XDG_STATE_HOME, or HOME.",
  );
}

export function canonicalSessionPath(sessionFile: string): string {
  const abs = resolve(sessionFile);
  try {
    return realpathSync(abs);
  } catch {
    return abs;
  }
}

export function exclusionKeyForSessionFile(sessionFile: string, sessionId: string): string {
  const canonical = canonicalSessionPath(sessionFile);
  const digest = createHash("sha256").update(canonical).digest("hex");
  return `pi:${digest}:${sessionId}`;
}

export function writerLockPath(stateRoot: string, exclusionKey: string): string {
  const digest = createHash("sha256").update(exclusionKey).digest("hex");
  return join(stateRoot, "locks", `writer-${digest}.sqlite3`);
}

export function writerChildLockPath(stateRoot: string, exclusionKey: string): string {
  const digest = createHash("sha256").update(exclusionKey).digest("hex");
  return join(stateRoot, "locks", `writer-${digest}.child.sqlite3`);
}

function isSqliteBusyError(error: unknown): boolean {
  if (!error || typeof error !== "object") return false;
  const err = error as { errcode?: number; errstr?: string; message?: string; code?: string };
  if (err.errcode === 5 || err.errcode === 6) return true;
  const text = `${err.errstr ?? ""} ${err.message ?? ""} ${err.code ?? ""}`.toLowerCase();
  return text.includes("database is locked") || text.includes("sqlite_busy") || text.includes("database table is locked");
}

function ensurePrivateDir(dir: string): void {
  mkdirSync(dir, { recursive: true, mode: 0o700 });
  try {
    chmodSync(dir, 0o700);
  } catch {
    // Ignore permission tweaks on pre-existing directories we don't own.
  }
}

function openLockDb(lockPath: string): DatabaseSync {
  ensurePrivateDir(dirname(lockPath));
  const db = new DatabaseSync(lockPath);
  try {
    chmodSync(lockPath, 0o600);
  } catch {
    // Ignore if file not yet materialized on disk or permission tweak unsupported.
  }
  db.exec("PRAGMA busy_timeout = 0;");

  let needsInit = true;
  try {
    needsInit = statSync(lockPath).size === 0;
  } catch {
    needsInit = true;
  }
  if (needsInit) {
    db.exec(
      "PRAGMA journal_mode = DELETE; " +
        "CREATE TABLE IF NOT EXISTS lock_anchor (singleton INTEGER PRIMARY KEY CHECK (singleton = 1));",
    );
  }
  return db;
}

function closeLockDb(db: DatabaseSync | undefined): void {
  if (!db) return;
  try {
    db.exec("ROLLBACK;");
  } catch {
    // Ignore rollback error if transaction never started.
  }
  try {
    db.close();
  } catch {
    // Ignore close error on teardown.
  }
}

export interface SharedLockAcquireOptions {
  maxAttempts?: number;
  retryDelayMs?: number;
}

const DEFAULT_SHARED_LOCK_MAX_ATTEMPTS = 5;
const DEFAULT_SHARED_LOCK_RETRY_DELAY_MS = 30;
const SLEEP_BUFFER = new Int32Array(new SharedArrayBuffer(4));

function sleepSyncMs(ms: number): void {
  if (ms <= 0) return;
  Atomics.wait(SLEEP_BUFFER, 0, 0, ms);
}

/**
 * Verifies that an inherited `flock` lock file descriptor passed via `AGENT_WAKE_RESUME_LOCK_FD`
 * is actually open and refers to a regular file (fails closed on EBADF or non-file fds).
 */
export function verifyInheritedFlockFd(fd: number): { valid: boolean; reason?: string } {
  if (!Number.isInteger(fd) || fd < 3) {
    return { valid: false, reason: "invalid_flock_fd" };
  }
  try {
    const stat = fstatSync(fd);
    if (!stat.isFile()) {
      return { valid: false, reason: "flock_fd_not_regular_file" };
    }
    return { valid: true };
  } catch (error) {
    const code = (error as NodeJS.ErrnoException | undefined)?.code;
    return { valid: false, reason: code ? `flock_fd_${code.toLowerCase()}` : "flock_fd_invalid" };
  }
}

export interface SharedLockAcquireResult {
  acquired: boolean;
  lock?: PiSessionSharedLock;
  reason?: string;
}

/**
 * Multi-view cooperative SQLite `DELETE`-mode `SHARED` live lock matching Rust's
 * `ExclusionMechanism::SqliteDeleteSharedExclusive`.
 *
 * Multiple live Pi views of the same `.jsonl` history hold `SHARED` concurrently on both the
 * primary lock and companion child lock; a closed-session resume launcher holds `EXCLUSIVE` on
 * the primary lock while its spawned child holds `EXCLUSIVE` on the companion child lock so
 * exclusion survives unexpected launcher death without any gap.
 */
export class PiSessionSharedLock {
  readonly lockPath: string;
  readonly childLockPath: string;
  readonly exclusionKey: string;
  private db: DatabaseSync | undefined;
  private childDb: DatabaseSync | undefined;

  private constructor(
    db: DatabaseSync,
    childDb: DatabaseSync,
    lockPath: string,
    childLockPath: string,
    exclusionKey: string,
  ) {
    this.db = db;
    this.childDb = childDb;
    this.lockPath = lockPath;
    this.childLockPath = childLockPath;
    this.exclusionKey = exclusionKey;
  }

  static tryAcquire(
    stateRoot: string,
    exclusionKey: string,
    options?: SharedLockAcquireOptions,
  ): SharedLockAcquireResult {
    const lockPath = writerLockPath(stateRoot, exclusionKey);
    const childLockPath = writerChildLockPath(stateRoot, exclusionKey);
    const maxAttempts = Math.max(1, options?.maxAttempts ?? DEFAULT_SHARED_LOCK_MAX_ATTEMPTS);
    const retryDelayMs = Math.max(0, options?.retryDelayMs ?? DEFAULT_SHARED_LOCK_RETRY_DELAY_MS);

    for (let attempt = 0; attempt < maxAttempts; attempt++) {
      let db: DatabaseSync | undefined;
      let childDb: DatabaseSync | undefined;
      try {
        db = openLockDb(lockPath);
        db.exec("BEGIN DEFERRED;");
        db.prepare("SELECT count(*) FROM sqlite_master").get();

        childDb = openLockDb(childLockPath);
        childDb.exec("BEGIN DEFERRED;");
        childDb.prepare("SELECT count(*) FROM sqlite_master").get();

        return {
          acquired: true,
          lock: new PiSessionSharedLock(db, childDb, lockPath, childLockPath, exclusionKey),
        };
      } catch (error) {
        closeLockDb(childDb);
        closeLockDb(db);
        if (isSqliteBusyError(error)) {
          // Bounded retry absorbs transient SQLITE_BUSY flickers when a concurrent failing
          // EXCLUSIVE probe briefly holds PENDING or races first-open lock_anchor creation.
          if (attempt + 1 < maxAttempts) {
            sleepSyncMs(retryDelayMs);
            continue;
          }
          return {
            acquired: false,
            reason: "session_locked_exclusive",
          };
        }
        return {
          acquired: false,
          reason: error instanceof Error ? error.message : String(error),
        };
      }
    }

    return {
      acquired: false,
      reason: "session_locked_exclusive",
    };
  }

  get held(): boolean {
    return this.db !== undefined && this.childDb !== undefined;
  }

  release(): void {
    const childDb = this.childDb;
    const db = this.db;
    this.childDb = undefined;
    this.db = undefined;
    closeLockDb(childDb);
    closeLockDb(db);
  }
}

export interface ChildExclusiveLockAcquireResult {
  acquired: boolean;
  lock?: PiSessionChildExclusiveLock;
  reason?: string;
}

/**
 * Child-owned SQLite `DELETE`-mode `EXCLUSIVE` lock acquired by a resumed Pi process on
 * `AGENT_WAKE_RESUME_CHILD_LOCK_PATH` while proving zero-gap overlap with the launcher via
 * `AGENT_WAKE_RESUME_LIFELINE_FD`.
 */
export class PiSessionChildExclusiveLock {
  readonly lockPath: string;
  private db: DatabaseSync | undefined;

  private constructor(db: DatabaseSync, lockPath: string) {
    this.db = db;
    this.lockPath = lockPath;
  }

  static tryAcquire(childLockPath: string, lifelineFd?: number): ChildExclusiveLockAcquireResult {
    let db: DatabaseSync | undefined;
    const closeLifeline = () => {
      if (lifelineFd !== undefined) {
        try {
          closeSync(lifelineFd);
        } catch {
          // Ignore close errors if fd was already closed.
        }
      }
    };

    try {
      db = openLockDb(childLockPath);
      db.exec("BEGIN EXCLUSIVE;");

      if (lifelineFd !== undefined) {
        const probe = Buffer.alloc(1);
        let parentStillAlive = false;
        try {
          const bytes = readSync(lifelineFd, probe, 0, 1, null);
          // bytes === 0 means EOF (launcher exited/died before we acquired child EXCLUSIVE).
          parentStillAlive = bytes > 0;
        } catch (err) {
          const code = (err as NodeJS.ErrnoException | undefined)?.code;
          if (code === "EAGAIN" || code === "EWOULDBLOCK") {
            // Non-blocking pipe still has an open writer in the launcher, proving overlap
            // between parent's primary EXCLUSIVE lock and our newly acquired child EXCLUSIVE lock.
            parentStillAlive = true;
          } else {
            parentStillAlive = false;
          }
        }
        closeLifeline();
        if (!parentStillAlive) {
          closeLockDb(db);
          return {
            acquired: false,
            reason: "launcher_exited_before_handoff",
          };
        }
      }

      return {
        acquired: true,
        lock: new PiSessionChildExclusiveLock(db, childLockPath),
      };
    } catch (error) {
      closeLifeline();
      closeLockDb(db);
      if (isSqliteBusyError(error)) {
        return {
          acquired: false,
          reason: "session_locked_live",
        };
      }
      return {
        acquired: false,
        reason: error instanceof Error ? error.message : String(error),
      };
    }
  }

  get held(): boolean {
    return this.db !== undefined;
  }

  release(): void {
    const db = this.db;
    if (!db) return;
    this.db = undefined;
    closeLockDb(db);
  }
}

export interface SharedLockEntry {
  sessionId: string;
  exclusionKey: string;
  lock: PiSessionSharedLock;
}

export function getSharedLockMap(): WeakMap<object, SharedLockEntry> {
  const g = globalThis as Record<symbol, unknown>;
  let map = g[SHARED_LOCK_SYMBOL] as WeakMap<object, SharedLockEntry> | undefined;
  if (!map) {
    map = new WeakMap<object, SharedLockEntry>();
    g[SHARED_LOCK_SYMBOL] = map;
  }
  return map;
}
