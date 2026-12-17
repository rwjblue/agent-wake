import { createHash } from "node:crypto";
import { chmodSync, mkdirSync, realpathSync, statSync } from "node:fs";
import { join, resolve } from "node:path";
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

function isSqliteBusyError(error: unknown): boolean {
  if (!error || typeof error !== "object") return false;
  const err = error as { errcode?: number; errstr?: string; message?: string; code?: string };
  if (err.errcode === 5 || err.errcode === 6) return true;
  const text = `${err.errstr ?? ""} ${err.message ?? ""} ${err.code ?? ""}`.toLowerCase();
  return text.includes("database is locked") || text.includes("sqlite_busy") || text.includes("database table is locked");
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
 * Multiple live Pi views of the same `.jsonl` history hold `SHARED` concurrently;
 * a closed-session resume launcher acquires `BEGIN EXCLUSIVE` with `busy_timeout = 0`
 * and fails closed (`SQLITE_BUSY`) while any live view holds `SHARED`.
 */
export class PiSessionSharedLock {
  readonly lockPath: string;
  readonly exclusionKey: string;
  private db: DatabaseSync | undefined;

  private constructor(db: DatabaseSync, lockPath: string, exclusionKey: string) {
    this.db = db;
    this.lockPath = lockPath;
    this.exclusionKey = exclusionKey;
  }

  static tryAcquire(stateRoot: string, exclusionKey: string): SharedLockAcquireResult {
    const locksDir = join(stateRoot, "locks");
    mkdirSync(locksDir, { recursive: true, mode: 0o700 });
    try {
      chmodSync(locksDir, 0o700);
    } catch {
      // Ignore permission tweaks on pre-existing directories we don't own.
    }

    const lockPath = writerLockPath(stateRoot, exclusionKey);
    let db: DatabaseSync | undefined;
    try {
      db = new DatabaseSync(lockPath);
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

      db.exec("BEGIN DEFERRED;");
      db.prepare("SELECT count(*) FROM sqlite_master").get();
      return {
        acquired: true,
        lock: new PiSessionSharedLock(db, lockPath, exclusionKey),
      };
    } catch (error) {
      if (db) {
        try {
          db.exec("ROLLBACK;");
        } catch {
          // Ignore rollback error if transaction never started.
        }
        try {
          db.close();
        } catch {
          // Ignore close error on failed acquire.
        }
      }
      if (isSqliteBusyError(error)) {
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

  get held(): boolean {
    return this.db !== undefined;
  }

  release(): void {
    const db = this.db;
    if (!db) return;
    this.db = undefined;
    try {
      db.exec("ROLLBACK;");
    } catch {
      // Ignore if already rolled back.
    }
    try {
      db.close();
    } catch {
      // Ignore close errors on teardown.
    }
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
