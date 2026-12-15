import { createHash, randomUUID } from "node:crypto";
import { appendFileSync, existsSync, readFileSync, renameSync, unlinkSync, writeFileSync } from "node:fs";
import { join } from "node:path";
import { Type } from "typebox";
import {
  filesystemIdentity,
  openInboxStore,
  sessionLiveLockPath,
  tryAcquireExclusiveSqliteLock,
  tryAcquireSharedSqliteLock,
} from "./synthetic-inbox.mjs";

const customType = "agent-wake-probe";
const consumerEntryKey = `${customType}:consumer`;
const idleWakeSymbol = Symbol.for("pi.idle-wake.v1");
const sessionConsumerHistorySymbol = Symbol.for("agent-wake-probe.session-consumer-history.v1");
const idleWakePendingMs = 10_000;

function getIdleWakeReservations() {
  const g = globalThis;
  let map = g[idleWakeSymbol];
  if (!(map instanceof WeakMap)) {
    map = new WeakMap();
    g[idleWakeSymbol] = map;
  }
  return map;
}

function getSessionConsumerHistory() {
  const g = globalThis;
  let map = g[sessionConsumerHistorySymbol];
  if (!(map instanceof WeakMap)) {
    map = new WeakMap();
    g[sessionConsumerHistorySymbol] = map;
  }
  return map;
}

function readCursorFile(cursorPath, expectedIdentity) {
  try {
    const [recordedIdentity, raw] = readFileSync(cursorPath, "utf8").trim().split(" ");
    const value = Number(raw);
    if (recordedIdentity === expectedIdentity && Number.isSafeInteger(value) && value >= 0) {
      return value;
    }
  } catch (err) {
    if (err && err.code !== "ENOENT") throw err;
  }
  return 0;
}

function readPendingRecord(pendingPath) {
  let raw;
  try {
    raw = readFileSync(pendingPath, "utf8").trim();
  } catch (err) {
    if (err && err.code === "ENOENT") return undefined;
    throw err;
  }
  const [phase, identity, value, ...extra] = raw.split(" ");
  const cursor = Number(value);
  if (
    (phase !== "starting" && phase !== "unconfirmed") ||
    !/^\d+:\d+$/.test(identity ?? "") ||
    !/^[1-9]\d*$/.test(value ?? "") ||
    !Number.isSafeInteger(cursor) ||
    extra.length > 0
  ) {
    return "interrupted";
  }
  return { phase, identity, cursor };
}

function writeAtomic(filePath, content) {
  const tmp = `${filePath}.tmp`;
  writeFileSync(tmp, content, { mode: 0o600 });
  renameSync(tmp, filePath);
}

function wakeNoticeText(marker) {
  return `Agent Wake probe: new event available (${marker}). Check wake_inbox.`;
}

function requestWakeText(marker, wakeId) {
  return `${wakeNoticeText(marker)}\nWake reference: ${wakeId}`;
}

function payloadIncludesReference(payload, wakeId) {
  const needle = `Wake reference: ${wakeId}`;
  try {
    return JSON.stringify(payload).includes(needle);
  } catch {
    return false;
  }
}

/**
 * Minimal Pi Agent Wake capability probe extension.
 * Configured via `options` (for SDK runs) or env vars (for CLI/PTY runs):
 *   AGENT_WAKE_STATE_DIR, AGENT_WAKE_TRACE_FILE, AGENT_WAKE_POLL_MS,
 *   AGENT_WAKE_WAKE_INTERVAL_MS, AGENT_WAKE_CONSUMER, AGENT_WAKE_LIVE_LOCK,
 *   AGENT_WAKE_LIVE_LOCK_MODE ("shared" | "exclusive"),
 *   AGENT_WAKE_CRASH_BEFORE_CONFIRM, AGENT_WAKE_BEFORE_SEND_DELAY_MS
 */
export function createWakeProbeExtension(options = {}) {
  const stateDir = options.stateDir ?? process.env.AGENT_WAKE_STATE_DIR;
  const traceFile = options.traceFile ?? process.env.AGENT_WAKE_TRACE_FILE;
  const pollMs = Number(options.pollMs ?? process.env.AGENT_WAKE_POLL_MS ?? 60);
  const wakeIntervalMs = Number(options.wakeIntervalMs ?? process.env.AGENT_WAKE_WAKE_INTERVAL_MS ?? 0);
  const explicitConsumer = options.consumer ?? process.env.AGENT_WAKE_CONSUMER;
  const holdLiveLock = options.holdLiveLock ?? process.env.AGENT_WAKE_LIVE_LOCK === "1";
  const liveLockMode = options.liveLockMode ?? process.env.AGENT_WAKE_LIVE_LOCK_MODE ?? "shared";
  const crashBeforeConfirm =
    options.crashBeforeConfirm ?? process.env.AGENT_WAKE_CRASH_BEFORE_CONFIRM === "1";
  const beforeSendDelayMs = Number(
    options.beforeSendDelayMs ?? process.env.AGENT_WAKE_BEFORE_SEND_DELAY_MS ?? 0,
  );
  const onTrace = options.onTrace;

  const trace = (event, data = {}) => {
    const entry = { ts: Date.now(), event, ...data };
    onTrace?.(entry);
    if (traceFile) appendFileSync(traceFile, `${JSON.stringify(entry)}\n`);
  };

  let controller = {};

  const factory = (pi) => {
    let store;
    let current;

    const wakePaths = (consumer) => {
      const stem = `pi-wake-${createHash("sha256").update(consumer).digest("hex")}`;
      return {
        inbox: join(stateDir, "inbox.sqlite3"),
        lease: join(stateDir, `${stem}.sqlite3`),
        cursor: join(stateDir, `${stem}.cursor`),
        pending: join(stateDir, `${stem}.pending`),
      };
    };

    const resolveConsumer = (ctx, sessionId) => {
      let persisted;
      for (const entry of ctx.sessionManager.getEntries()) {
        if (entry.type !== "custom" || entry.customType !== consumerEntryKey) continue;
        const data = entry.data;
        if (data?.id !== sessionId) continue;
        persisted = typeof data.consumer === "string" ? data.consumer : undefined;
      }
      return persisted ?? explicitConsumer ?? `pi:${sessionId}`;
    };

    const idleReservation = (b) => {
      const map = getIdleWakeReservations();
      const existing = map.get(b.ctx.sessionManager);
      if (existing?.sessionId === b.id) return existing;
      const next = { sessionId: b.id };
      map.set(b.ctx.sessionManager, next);
      return next;
    };

    const clearIdleReservation = (b, ownedOnly = false) => {
      const res = getIdleWakeReservations().get(b.ctx.sessionManager);
      const owned = b.ownedIdleReservation;
      if (
        res?.sessionId === b.id &&
        (!ownedOnly || (owned?.reservation === res && owned.sentAt === res.sentAt))
      ) {
        res.sentAt = undefined;
      }
      b.ownedIdleReservation = undefined;
    };

    const wakeAfter = (b) =>
      b.attemptedCursor === undefined ? b.cursor : Math.max(b.cursor ?? 0, b.attemptedCursor);

    const finishWake = (b) => {
      const lease = b.lease;
      const marker = lease?.marker;
      if (!lease || !marker) return true;
      const unconfirmed = marker.triggerTurn && lease.admittedCursor === undefined;
      if (lease.admittedCursor !== undefined) {
        writeAtomic(b.paths.cursor, `${b.inboxIdentity} ${lease.admittedCursor}\n`);
        try {
          unlinkSync(b.paths.pending);
        } catch {
          // Already removed.
        }
        b.attemptedCursor = undefined;
        trace("wake_confirmed_durable", {
          sessionId: b.id,
          consumer: b.consumer,
          cursor: lease.admittedCursor,
        });
      } else {
        const attempted = marker.triggerTurn ? marker.cursor : b.attemptedCursor;
        if (attempted === undefined) {
          try {
            unlinkSync(b.paths.pending);
          } catch {
            // Already removed.
          }
        } else {
          writeAtomic(b.paths.pending, `unconfirmed ${b.inboxIdentity} ${attempted}\n`);
          b.attemptedCursor = attempted;
          trace("wake_unconfirmed_recorded", {
            sessionId: b.id,
            consumer: b.consumer,
            attemptedCursor: attempted,
          });
        }
      }
      lease.marker = undefined;
      if (unconfirmed) {
        b.ctx.ui.notify("Agent Wake probe could not confirm a wake; check inbox.", "warning");
      }
      return true;
    };

    const releaseLease = (b) => {
      finishWake(b);
      const lease = b.lease;
      b.lease = undefined;
      b.pendingWake = undefined;
      lease?.lock.release();
    };

    const canWake = (b) =>
      !b.requiresReopen &&
      !b.liveLockFailed &&
      !b.stopped &&
      !b.awaitingSettlement &&
      !b.inputPreflight &&
      b.prompts === 0 &&
      !!b.ctx.model &&
      b.ctx.isIdle() &&
      !b.ctx.hasPendingMessages() &&
      b.ctx.ui.getEditorText().length === 0 &&
      (b.lastWake === undefined || Date.now() - b.lastWake >= wakeIntervalMs);

    const updateStatus = (b) => {
      if (b.requiresReopen) {
        b.ctx.ui.setStatus(
          customType,
          `Wake inbox: ${b.unread} unread · inbox changed; close and reopen chat for tools and wakes`,
        );
        return;
      }
      b.ctx.ui.setStatus(customType, b.unread > 0 ? `Wake inbox: ${b.unread} unread` : undefined);
    };

    const ensureLiveLock = (b) => {
      if (!holdLiveLock || b.liveLock || b.liveLockFailed) return;
      const sessionFile = b.ctx.sessionManager.getSessionFile();
      if (!sessionFile || !existsSync(sessionFile)) return;
      const lockPath = sessionLiveLockPath(stateDir, sessionFile);
      const lock =
        liveLockMode === "exclusive"
          ? tryAcquireExclusiveSqliteLock(lockPath)
          : tryAcquireSharedSqliteLock(lockPath);
      if (lock) {
        b.liveLock = lock;
        b.liveLockFailed = false;
        trace("live_lock_result", { sessionId: b.id, mode: liveLockMode, acquired: true });
      } else if (!b.liveLockFailed) {
        b.liveLockFailed = true;
        b.ctx.ui.notify(
          `Agent Wake probe could not acquire ${liveLockMode} live-session lock; wakes fenced.`,
          "warning",
        );
        trace("live_lock_result", { sessionId: b.id, mode: liveLockMode, acquired: false });
      }
    };

    const detach = () => {
      if (!current) return;
      const b = current;
      current = undefined;
      clearTimeout(b.timer);
      clearIdleReservation(b, true);
      releaseLease(b);
      b.liveLock?.release();
      b.liveLock = undefined;
      b.ctx.ui.setStatus(customType, undefined);
      trace("detached", { sessionId: b.id, consumer: b.consumer });
    };

    const schedule = (b, ms = pollMs) => {
      if (current !== b) return;
      clearTimeout(b.timer);
      b.timer = setTimeout(() => void refresh(b), ms);
      b.timer.unref?.();
    };

    const refresh = async (b) => {
      if (current !== b || b.refreshing) return;
      b.refreshing = true;
      try {
        ensureLiveLock(b);
        if (!store) store = openInboxStore(stateDir);
        const identity = filesystemIdentity(b.paths.inbox);
        if (identity !== b.inboxIdentity) {
          releaseLease(b);
          b.attemptedCursor = undefined;
          if (b.inboxIdentity !== undefined) b.cursor = undefined;
          b.inboxIdentity = identity;
        }

        const after = wakeAfter(b);
        const snap = store.snapshot(b.consumer, after ?? 0);
        b.unread = snap.unread;
        updateStatus(b);

        if (b.stopped) {
          if (b.cursor !== undefined && snap.new_unread > 0) {
            trace("wake_deferred", {
              sessionId: b.id,
              consumer: b.consumer,
              stopped: b.stopped,
              newUnread: snap.new_unread,
            });
          }
          b.cursor = snap.cursor;
          releaseLease(b);
          schedule(b);
          return;
        }

        if (b.cursor === undefined) {
          // Baseline on open: show unread count passively without replaying backlog.
          b.cursor = snap.cursor;
          const record = readPendingRecord(b.paths.pending);
          if (record && record !== "interrupted" && record.phase === "unconfirmed" && record.identity === identity) {
            b.attemptedCursor = record.cursor;
          }
          trace("baseline_established", {
            sessionId: b.id,
            consumer: b.consumer,
            cursor: b.cursor,
            unread: snap.unread,
            attemptedCursor: b.attemptedCursor,
            requiresReopen: b.requiresReopen,
          });
          schedule(b);
          return;
        }

        if (snap.new_unread === 0 || !identity) {
          if (!b.pendingWake) releaseLease(b);
          schedule(b);
          return;
        }

        if (!canWake(b)) {
          trace("wake_deferred", {
            sessionId: b.id,
            consumer: b.consumer,
            requiresReopen: b.requiresReopen,
            liveLockFailed: b.liveLockFailed,
            stopped: b.stopped,
            prompts: b.prompts,
            editorLen: b.ctx.ui.getEditorText().length,
            idle: b.ctx.isIdle(),
            hasPending: b.ctx.hasPendingMessages(),
            inputPreflight: b.inputPreflight,
          });
          if (!b.pendingWake) releaseLease(b);
          schedule(b);
          return;
        }

        const sessionFile = b.ctx.sessionManager.getSessionFile();
        if (!sessionFile || !existsSync(sessionFile)) {
          schedule(b);
          return;
        }

        const alreadyOwned = !!b.lease;
        if (!alreadyOwned) {
          const lock = tryAcquireExclusiveSqliteLock(b.paths.lease);
          if (!lock) {
            trace("lease_busy", { sessionId: b.id, consumer: b.consumer });
            schedule(b);
            return;
          }
          b.lease = { lock };
          let record = readPendingRecord(b.paths.pending);
          if (record && record !== "interrupted" && record.identity !== identity) {
            unlinkSync(b.paths.pending);
            record = undefined;
          }
          if (record === "interrupted" || record?.phase === "starting") {
            releaseLease(b);
            b.wakeProblem = `Interrupted wake at ${b.paths.pending} requires manual recovery`;
            b.ctx.ui.notify(b.wakeProblem, "warning");
            trace("wake_interrupted_blocked", {
              sessionId: b.id,
              consumer: b.consumer,
              pendingPath: b.paths.pending,
            });
            schedule(b);
            return;
          }
          b.cursor = Math.max(b.cursor, readCursorFile(b.paths.cursor, identity));
          b.attemptedCursor = record?.cursor;
          // Re-check snapshot under the lease.
          schedule(b, 0);
          return;
        }

        if (beforeSendDelayMs > 0) {
          await new Promise((r) => setTimeout(r, beforeSendDelayMs));
          if (current !== b) return;
        }

        const freshAfter = wakeAfter(b) ?? 0;
        const fresh = store.snapshot(b.consumer, freshAfter);
        if (fresh.new_unread === 0) {
          releaseLease(b);
          schedule(b);
          return;
        }
        if (!canWake(b)) {
          trace("wake_aborted_during_claim", {
            sessionId: b.id,
            consumer: b.consumer,
            editorLen: b.ctx.ui.getEditorText().length,
            inputPreflight: b.inputPreflight,
          });
          releaseLease(b);
          schedule(b);
          return;
        }
        if (b.pendingWake?.triggerTurn) {
          schedule(b);
          return;
        }

        const items = store.listUnread(b.consumer, freshAfter, 1);
        const marker = items[0]?.marker ?? `cursor-${fresh.cursor}`;
        const now = Date.now();
        const reservation = idleReservation(b);
        const triggerTurn =
          reservation.sentAt === undefined || now - reservation.sentAt >= idleWakePendingMs;
        if (!triggerTurn && b.pendingWake) {
          schedule(b);
          return;
        }

        const pendingLine = `starting ${identity} ${fresh.cursor}\n`;
        if (b.lease.marker || b.attemptedCursor !== undefined) {
          writeAtomic(b.paths.pending, pendingLine);
        } else {
          writeFileSync(b.paths.pending, pendingLine, { flag: "wx", mode: 0o600 });
        }
        b.lease.marker = { cursor: fresh.cursor, triggerTurn };
        const wakeId = randomUUID();
        b.pendingWake = { id: wakeId, cursor: fresh.cursor, marker, sentAt: now, triggerTurn };
        if (triggerTurn) {
          reservation.sentAt = now;
          b.ownedIdleReservation = { reservation, sentAt: now };
        }

        trace("wake_dispatching", {
          sessionId: b.id,
          consumer: b.consumer,
          wakeId,
          cursor: fresh.cursor,
          marker,
          triggerTurn,
        });

        pi.sendMessage(
          {
            customType,
            content: wakeNoticeText(marker),
            display: true,
            details: { id: wakeId, consumer: b.consumer, marker },
          },
          triggerTurn ? { triggerTurn: true, deliverAs: "followUp" } : { triggerTurn: false },
        );

        trace("wake_message_accepted", {
          sessionId: b.id,
          consumer: b.consumer,
          wakeId,
          triggerTurn,
        });
        schedule(b);
      } finally {
        b.refreshing = false;
      }
    };

    const bind = (ctx) => {
      detach();
      if (ctx.mode !== "tui" && !options.allowNonTui) return;
      const sessionFile = ctx.sessionManager.getSessionFile();
      if (!sessionFile) return;
      const id = ctx.sessionManager.getSessionId();
      const consumer = resolveConsumer(ctx, id);
      const history = getSessionConsumerHistory();
      const previous = history.get(ctx.sessionManager);
      // Mirror agent-pr-alerts: /reload reuses the same SessionManager instance,
      // so the requiresReopen fence must survive reload until the chat is closed and reopened.
      const requiresReopen = !!previous && (previous.requiresReopen || previous.consumer !== consumer);
      const b = {
        id,
        consumer,
        requiresReopen,
        liveLockFailed: false,
        ctx,
        paths: wakePaths(consumer),
        prompts: 0,
        unread: 0,
        inputPreflight: false,
        awaitingSettlement: false,
        stopped: undefined,
      };
      history.set(ctx.sessionManager, { consumer, requiresReopen });
      ensureLiveLock(b);
      current = b;
      if (requiresReopen) updateStatus(b);
      trace("bound", { sessionId: id, consumer, mode: ctx.mode, sessionFile, requiresReopen });
      void refresh(b);
    };

    let initializing = undefined;
    pi.on("session_start", (_event, ctx) => {
      detach();
      if (options.bindOnSessionStart) {
        initializing = undefined;
        bind(ctx);
      } else {
        initializing = ctx.sessionManager;
      }
    });
    pi.on("resources_discover", (_event, ctx) => {
      if (initializing !== ctx.sessionManager) return;
      initializing = undefined;
      bind(ctx);
    });
    pi.on("session_shutdown", () => {
      detach();
      store?.close();
      store = undefined;
    });

    pi.on("input", (_event, ctx) => {
      if (!current || current.requiresReopen || current.ctx.sessionManager !== ctx.sessionManager) return;
      current.inputPreflight = true;
      trace("input_observed", { sessionId: current.id, idle: ctx.isIdle() });
    });

    pi.on("before_agent_start", (event, ctx) => {
      if (!current || current.ctx.sessionManager !== ctx.sessionManager) return;
      trace("before_agent_start", { sessionId: current.id, messageType: event.messageType });
      if (event.messageType === "user") {
        current.inputPreflight = false;
        if (current.stopped && !current.requiresReopen) {
          current.stopped = undefined;
          current.cursor = undefined;
          schedule(current, 0);
        }
      }
      if (crashBeforeConfirm && event.messageType === "custom") {
        trace("simulating_crash_before_confirm", { sessionId: current.id });
        process.kill(process.pid, "SIGKILL");
      }
    });

    pi.on("agent_start", (_event, ctx) => {
      if (!current || current.ctx.sessionManager !== ctx.sessionManager) return;
      ensureLiveLock(current);
      current.awaitingSettlement = true;
      clearIdleReservation(current);
      trace("agent_start", { sessionId: current.id });
    });

    pi.on("context", (event, ctx) => {
      const b = current && current.ctx.sessionManager === ctx.sessionManager ? current : undefined;
      const candidate = b?.pendingWake;
      const out = [];
      let changed = false;
      let includesPending = false;
      for (const message of event.messages) {
        if (message.role !== "custom" || message.customType !== customType) {
          out.push(message);
          continue;
        }
        const details = message.details;
        if (!b || details?.consumer !== b.consumer || !details?.id) {
          changed = true;
          continue;
        }
        if (candidate && details.id === candidate.id) {
          candidate.inContext = true;
          includesPending = true;
          changed = true;
          out.push({ ...message, content: requestWakeText(details.marker, details.id) });
        } else if (details.id === b.admittedWakeId) {
          changed = true;
          out.push({ ...message, content: requestWakeText(details.marker, details.id) });
        } else {
          changed = true;
        }
      }
      if (b?.pendingWake && !includesPending) {
        releaseLease(b);
      }
      if (changed) return { messages: out };
    });

    pi.on("before_provider_request", (event, ctx) => {
      const b = current;
      if (!b || b.ctx.sessionManager !== ctx.sessionManager) return;
      const candidate = b.pendingWake;
      const hasRef = candidate ? payloadIncludesReference(event.payload, candidate.id) : false;
      trace("before_provider_request", {
        sessionId: b.id,
        hasCandidate: !!candidate,
        inContext: !!candidate?.inContext,
        hasRef,
      });
      if (!candidate?.inContext || !b.lease || !hasRef) return;
      b.pendingWake = undefined;
      b.admittedWakeId = candidate.id;
      b.lastWake = Date.now();
      b.cursor = candidate.cursor;
      b.lease.admittedCursor = candidate.cursor;
      if (finishWake(b)) releaseLease(b);
    });

    pi.on("after_provider_response", (event, ctx) => {
      if (!current || current.ctx.sessionManager !== ctx.sessionManager) return;
      trace("after_provider_response", { sessionId: current.id, status: event.status });
    });

    pi.on("ui_prompt_start", (event) => {
      if (!current) return;
      current.prompts++;
      trace("ui_prompt_start", { sessionId: current.id, kind: event.kind, prompts: current.prompts });
    });

    pi.on("ui_prompt_end", (event) => {
      if (!current) return;
      current.prompts = Math.max(0, current.prompts - 1);
      trace("ui_prompt_end", { sessionId: current.id, kind: event.kind, prompts: current.prompts });
    });

    pi.on("agent_settled", (event, ctx) => {
      if (!current || current.ctx.sessionManager !== ctx.sessionManager) return;
      const b = current;
      ensureLiveLock(b);
      b.admittedWakeId = undefined;
      if (event.aborted) {
        b.stopped = "aborted";
        releaseLease(b);
        b.cursor = undefined;
        schedule(b, 0);
      } else if (b.pendingWake?.inContext) {
        // Notice reached context but was dropped before before_provider_request confirmed it.
        releaseLease(b);
      }
      b.awaitingSettlement = false;
      trace("agent_settled", { sessionId: b.id, aborted: event.aborted, stopped: b.stopped });
    });

    const assertToolsAllowed = (ctx) => {
      if (current && current.ctx.sessionManager === ctx.sessionManager && current.requiresReopen) {
        throw new Error(
          "Agent Wake inbox changed in this chat. Close and reopen the chat before using wake tools.",
        );
      }
    };

    pi.registerTool({
      name: "wake_inbox",
      label: "Read wake inbox",
      description: "Read unread deliveries for this session's wake consumer without acknowledging.",
      parameters: Type.Object({}),
      async execute(_toolCallId, _args, _signal, _update, ctx) {
        assertToolsAllowed(ctx);
        if (!store) store = openInboxStore(stateDir);
        const consumer = current?.consumer ?? resolveConsumer(ctx, ctx.sessionManager.getSessionId());
        const items = store.listUnread(consumer, 0, 50);
        trace("tool_executed", { tool: "wake_inbox", consumer, count: items.length });
        return { content: [{ type: "text", text: JSON.stringify({ consumer, items }) }], details: null };
      },
    });

    pi.registerTool({
      name: "wake_ack",
      label: "Acknowledge wake deliveries",
      description: "Acknowledge delivery IDs for this session's wake consumer.",
      parameters: Type.Object({
        ids: Type.Array(Type.Integer({ minimum: 1 }), { minItems: 1 }),
      }),
      async execute(_toolCallId, args, _signal, _update, ctx) {
        assertToolsAllowed(ctx);
        if (!store) store = openInboxStore(stateDir);
        const consumer = current?.consumer ?? resolveConsumer(ctx, ctx.sessionManager.getSessionId());
        const acked = store.ack(consumer, args.ids);
        trace("tool_executed", { tool: "wake_ack", consumer, acked });
        return { content: [{ type: "text", text: JSON.stringify({ consumer, acked }) }], details: null };
      },
    });

    controller = {
      get binding() {
        return current;
      },
      triggerRefresh: () => (current ? refresh(current) : Promise.resolve()),
      persistConsumer: (consumer) => {
        if (!current) throw new Error("not bound");
        pi.appendEntry(consumerEntryKey, { id: current.id, consumer });
      },
      switchConsumer: (consumer) => {
        if (!current) throw new Error("not bound");
        const prev = current;
        pi.appendEntry(consumerEntryKey, { id: prev.id, consumer });
        const next = {
          id: prev.id,
          consumer,
          requiresReopen: true,
          liveLockFailed: prev.liveLockFailed,
          liveLock: prev.liveLock,
          ctx: prev.ctx,
          paths: wakePaths(consumer),
          prompts: prev.prompts,
          unread: 0,
          inputPreflight: false,
          awaitingSettlement: prev.awaitingSettlement,
          stopped: prev.stopped,
          lastWake: prev.lastWake,
        };
        current = next;
        getSessionConsumerHistory().set(prev.ctx.sessionManager, { consumer, requiresReopen: true });
        clearTimeout(prev.timer);
        releaseLease(prev);
        updateStatus(next);
        trace("consumer_switched_fenced", { sessionId: next.id, consumer, requiresReopen: true });
        void refresh(next);
      },
      sendNextTurn: (content) => {
        pi.sendMessage(
          { customType: `${customType}:next`, content, display: false },
          { deliverAs: "nextTurn" },
        );
      },
      sendPassive: (content) => {
        pi.sendMessage(
          { customType: `${customType}:passive`, content, display: true },
          { triggerTurn: false },
        );
      },
      detach,
      closeStore: () => {
        store?.close();
        store = undefined;
      },
    };
  };

  return { factory, get controller() { return controller; } };
}

export default createWakeProbeExtension().factory;
