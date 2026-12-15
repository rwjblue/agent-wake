import { createHash } from "node:crypto";
import { mkdirSync, statSync } from "node:fs";
import { join } from "node:path";
import { DatabaseSync } from "node:sqlite";

/**
 * Minimal generic synthetic inbox stored in SQLite (zero GitHub dependency).
 * Models the read-only snapshot, publish, inbox list, and ack primitives that
 * belong in the generic Agent Wake service.
 */
export function openInboxStore(stateDir) {
  mkdirSync(stateDir, { recursive: true });
  const dbPath = join(stateDir, "inbox.sqlite3");
  const db = new DatabaseSync(dbPath);
  db.exec(`
    PRAGMA journal_mode = WAL;
    PRAGMA busy_timeout = 2000;
    CREATE TABLE IF NOT EXISTS deliveries (
      id INTEGER PRIMARY KEY AUTOINCREMENT,
      consumer TEXT NOT NULL,
      marker TEXT NOT NULL,
      payload TEXT NOT NULL,
      acked INTEGER NOT NULL DEFAULT 0,
      created_at INTEGER NOT NULL
    );
  `);

  const insertStmt = db.prepare(
    "INSERT INTO deliveries (consumer, marker, payload, created_at) VALUES (?, ?, ?, ?)",
  );
  const unreadCountStmt = db.prepare(
    "SELECT COUNT(*) AS count FROM deliveries WHERE consumer = ? AND acked = 0",
  );
  const maxIdStmt = db.prepare(
    "SELECT COALESCE(MAX(id), 0) AS cursor FROM deliveries WHERE consumer = ?",
  );
  const newUnreadStmt = db.prepare(
    "SELECT COUNT(*) AS count FROM deliveries WHERE consumer = ? AND acked = 0 AND id > ?",
  );
  const listUnreadStmt = db.prepare(
    "SELECT id, consumer, marker, payload, acked, created_at FROM deliveries WHERE consumer = ? AND acked = 0 AND id > ? ORDER BY id ASC LIMIT ?",
  );
  const ackStmt = db.prepare(
    "UPDATE deliveries SET acked = 1 WHERE consumer = ? AND id = ?",
  );

  return {
    dbPath,
    publish(consumer, marker, payload = {}) {
      const info = insertStmt.run(consumer, marker, JSON.stringify(payload), Date.now());
      return Number(info.lastInsertRowid);
    },
    snapshot(consumer, after = 0) {
      const unread = Number(unreadCountStmt.get(consumer).count);
      const cursor = Number(maxIdStmt.get(consumer).cursor);
      const new_unread = Number(newUnreadStmt.get(consumer, after).count);
      return { unread, cursor, new_unread, paused: false };
    },
    listUnread(consumer, after = 0, limit = 20) {
      return listUnreadStmt.all(consumer, after, limit).map((row) => ({
        id: Number(row.id),
        consumer: row.consumer,
        marker: row.marker,
        payload: JSON.parse(row.payload),
      }));
    },
    ack(consumer, ids) {
      const acked = [];
      for (const id of ids) {
        const res = ackStmt.run(consumer, id);
        if (res.changes > 0) acked.push(id);
      }
      return acked;
    },
    close() {
      db.close();
    },
  };
}

export function filesystemIdentity(filePath) {
  try {
    const st = statSync(filePath, { bigint: true });
    return `${st.dev}:${st.ino}`;
  } catch (err) {
    if (err && err.code === "ENOENT") return undefined;
    throw err;
  }
}

export function sessionLiveLockPath(stateDir, sessionFile) {
  const hash = createHash("sha256").update(sessionFile).digest("hex");
  return join(stateDir, `session-live-${hash}.sqlite3`);
}

/**
 * Cooperative OS-released live-session locks.
 * - Live Pi views hold a SQLite DELETE-mode SHARED lock (multiple live OS
 *   processes can hold SHARED concurrently; exiting or crashing releases only
 *   that process's lock while surviving views keep blocking EXCLUSIVE).
 * - A closed-session resume launcher acquires BEGIN EXCLUSIVE on the same lock
 *   file (fails with SQLITE_BUSY if ANY live view holds SHARED, and blocks late
 *   views while the cold resume owns the session).
 */
export function tryAcquireExclusiveSqliteLock(lockPath) {
  const db = new DatabaseSync(lockPath);
  try {
    db.exec("PRAGMA busy_timeout = 0; BEGIN EXCLUSIVE");
    return {
      release() {
        try {
          db.close();
        } catch {
          // Best-effort close on teardown.
        }
      },
    };
  } catch (err) {
    db.close();
    if (err && err.errcode === 5) return undefined; // SQLITE_BUSY
    throw err;
  }
}

export function tryAcquireSharedSqliteLock(lockPath) {
  const db = new DatabaseSync(lockPath);
  try {
    db.exec("PRAGMA busy_timeout = 0; BEGIN DEFERRED");
    db.prepare("SELECT count(*) FROM sqlite_master").get();
    return {
      release() {
        try {
          db.close();
        } catch {
          // Best-effort close on teardown.
        }
      },
    };
  } catch (err) {
    db.close();
    if (err && err.errcode === 5) return undefined; // SQLITE_BUSY
    throw err;
  }
}

export function isExclusiveSqliteLockHeld(lockPath) {
  const lease = tryAcquireExclusiveSqliteLock(lockPath);
  if (!lease) return true;
  lease.release();
  return false;
}
