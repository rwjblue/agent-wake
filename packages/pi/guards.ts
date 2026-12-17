import { createHash } from "node:crypto";
import { existsSync, realpathSync } from "node:fs";
import { dirname, resolve } from "node:path";
import type { ExtensionContext, ExtensionUIContext } from "@earendil-works/pi-coding-agent";

type SessionManagerLike = ExtensionContext["sessionManager"];

export const EXTENSION_KEY = "agent-wake";
export const WAKE_NOTICE_TYPE = "agent-wake:notice";
export const CONSUMER_ENTRY_TYPE = "agent-wake:consumer";
export const IDLE_WAKE_SYMBOL = Symbol.for("pi.idle-wake.v1");
export const REOPEN_FENCE_SYMBOL = Symbol.for("agent-wake.pi.reopen-fence.v1");
export const IDLE_WAKE_TTL_MS = 10_000;

const CONSUMER_ID_PATTERN = /^[A-Za-z0-9._:-]{1,128}$/;
const HOST_PROFILE_CONTROL_PATTERN = /[\u0000-\u001f\u007f]/;
const RELATIVE_DURATION_PATTERN = /^(?:\d+[smhdSMHD])+$/;
const RFC3339_PATTERN =
  /^\d{4}-\d{2}-\d{2}[Tt]\d{2}:\d{2}:\d{2}(?:\.\d+)?(?:[Zz]|[+-]\d{2}:\d{2})$/;

export interface SessionRef {
  harness: "pi";
  host_profile: string;
  session_id: string;
}

export type SavedSessionResolution =
  | {
      kind: "saved";
      sessionId: string;
      sessionFile: string;
      hostProfile: string;
      sessionRef: SessionRef;
      consumerId: string;
    }
  | {
      kind: "unsaved_memory";
      sessionId: string;
    }
  | {
      kind: "unsaved_pending";
      sessionId: string;
      sessionFile: string;
    };

export interface WakeNoticeDetails {
  version: 1;
  attemptId: string;
  consumerId: string;
  sessionId: string;
  deliveryIds: number[];
}

export interface IdleWakeReservation {
  sessionId: string;
  sentAt?: number;
}

export interface ReopenFenceEntry {
  sessionId: string;
  consumerId: string;
  requiresReopen: boolean;
  continuityToken?: string;
  storeIncarnationId?: string;
  attachmentId?: string;
}

const ANSI_ESCAPE_PATTERN =
  /\u001b\][^\u0007\u001b]*(?:\u0007|\u001b\\)|\u001b[PX^_][^\u001b]*(?:\u001b\\)?|\u001b\[[0-?]*[ -/]*[@-~]|\u001b[@-Z\\-_]|\u009b[0-?]*[ -/]*[@-~]|\u009d[^\u0007\u009c]*(?:\u0007|\u009c)/g;
const UNICODE_CONTROL_OR_FORMAT = /[\p{Cc}\p{Cf}]+/gu;

/**
 * Strip terminal escape sequences, control characters, and invisible format characters
 * from untrusted text before rendering it into Pi's TUI status bar or notifications.
 */
export function sanitizeTerminalText(value: unknown, maxLen = 200): string {
  const raw = typeof value === "string" ? value : value === undefined || value === null ? "" : String(value);
  const stripped = raw
    .replace(ANSI_ESCAPE_PATTERN, " ")
    .replace(UNICODE_CONTROL_OR_FORMAT, " ")
    .replace(/\s+/g, " ")
    .trim();
  if (maxLen > 1 && stripped.length > maxLen) {
    return `${stripped.slice(0, maxLen - 1)}…`;
  }
  return stripped;
}

export function consumerIdForSession(sessionId: string): string {
  const candidate = `pi:${sessionId}`;
  if (CONSUMER_ID_PATTERN.test(candidate)) return candidate;
  const digest = createHash("sha256").update(sessionId).digest("hex").slice(0, 32);
  return `pi:sha256:${digest}`;
}

export function isValidConsumerId(value: unknown): value is string {
  return typeof value === "string" && CONSUMER_ID_PATTERN.test(value);
}

export function hostProfileForSessionFile(sessionFile: string): string {
  const override = process.env.AGENT_WAKE_PI_HOST_PROFILE?.trim();
  if (override && override.length <= 256 && !HOST_PROFILE_CONTROL_PATTERN.test(override)) {
    return override;
  }
  const parent = dirname(resolve(sessionFile));
  let canonicalParent = parent;
  try {
    canonicalParent = realpathSync(parent);
  } catch {
    // Parent directory may not exist yet for an unsaved path; use resolved path.
  }
  const digest = createHash("sha256").update(canonicalParent).digest("hex").slice(0, 24);
  return `pi-dir:${digest}`;
}

export function resolveSessionConsumer(
  sessionManager: SessionManagerLike,
  sessionId: string,
  fallbackConsumer?: string,
): string {
  let persisted: string | undefined;
  for (const entry of sessionManager.getEntries()) {
    if (entry.type !== "custom" || entry.customType !== CONSUMER_ENTRY_TYPE) continue;
    const data = entry.data as { id?: unknown; consumer?: unknown } | undefined;
    if (data?.id !== sessionId) continue;
    if (data.consumer === null) persisted = undefined;
    else if (isValidConsumerId(data.consumer)) persisted = data.consumer;
  }
  if (persisted) return persisted;
  if (fallbackConsumer && isValidConsumerId(fallbackConsumer)) return fallbackConsumer;
  return consumerIdForSession(sessionId);
}

export function resolveSavedSession(
  sessionManager: SessionManagerLike,
  fallbackConsumer?: string,
): SavedSessionResolution {
  const sessionId = sessionManager.getSessionId();
  const sessionFile = sessionManager.getSessionFile();
  if (!sessionFile) {
    return { kind: "unsaved_memory", sessionId };
  }
  if (!existsSync(sessionFile)) {
    return { kind: "unsaved_pending", sessionId, sessionFile };
  }
  const hostProfile = hostProfileForSessionFile(sessionFile);
  const consumerId = resolveSessionConsumer(sessionManager, sessionId, fallbackConsumer);
  return {
    kind: "saved",
    sessionId,
    sessionFile,
    hostProfile,
    sessionRef: {
      harness: "pi",
      host_profile: hostProfile,
      session_id: sessionId,
    },
    consumerId,
  };
}

export function formatUnsavedSessionGuidance(resolution: Exclude<SavedSessionResolution, { kind: "saved" }>): string {
  if (resolution.kind === "unsaved_memory") {
    return [
      "This Pi chat is running without a saved session file (`--no-session`).",
      "Agent Wake requires a saved session so reminders, inbox deliveries, and wakes stay pinned to one chat.",
      "Start Pi with session persistence enabled to schedule session-bound reminders or receive automatic wakes.",
    ].join(" ");
  }
  return [
    `This new Pi chat has not been written to disk yet (${resolution.sessionFile}).`,
    "Send your first message so Pi saves the session file, then Agent Wake will automatically bind this chat.",
    "Forked chats always receive a new session ID and do not inherit reminders or wakes from the parent chat.",
  ].join(" ");
}

export function formatForkExplanation(): string {
  return "Forked sessions receive a new Pi session ID and consumer binding, so parent reminders and wakes never fire into a fork.";
}

export function formatStopControlHint(): string {
  return "Press Escape/Stop during a turn or run `/agent-wake stop` to pause automatic wakes; send a new message or run `/agent-wake resume` to re-enable them.";
}

export function getReopenFenceMap(): WeakMap<object, ReopenFenceEntry> {
  const g = globalThis as Record<symbol, unknown>;
  let map = g[REOPEN_FENCE_SYMBOL] as WeakMap<object, ReopenFenceEntry> | undefined;
  if (!(map instanceof WeakMap)) {
    map = new WeakMap<object, ReopenFenceEntry>();
    g[REOPEN_FENCE_SYMBOL] = map;
  }
  return map;
}

export function getIdleWakeReservations(): WeakMap<object, IdleWakeReservation> {
  const g = globalThis as Record<symbol, unknown>;
  let map = g[IDLE_WAKE_SYMBOL] as WeakMap<object, IdleWakeReservation> | undefined;
  if (!(map instanceof WeakMap)) {
    map = new WeakMap<object, IdleWakeReservation>();
    g[IDLE_WAKE_SYMBOL] = map;
  }
  return map;
}

export function getOrCreateIdleReservation(
  sessionManager: object,
  sessionId: string,
): IdleWakeReservation {
  const map = getIdleWakeReservations();
  const existing = map.get(sessionManager);
  if (existing && existing.sessionId === sessionId) return existing;
  const created: IdleWakeReservation = { sessionId };
  map.set(sessionManager, created);
  return created;
}

export function isIdleReservationBusy(
  sessionManager: object,
  sessionId: string,
  owned?: { reservation: IdleWakeReservation; sentAt: number },
  now = Date.now(),
): boolean {
  const res = getIdleWakeReservations().get(sessionManager);
  if (!res || res.sessionId !== sessionId || res.sentAt === undefined) return false;
  if (now - res.sentAt >= IDLE_WAKE_TTL_MS) return false;
  if (owned && owned.reservation === res && owned.sentAt === res.sentAt) return false;
  return true;
}

export function readEditorDraft(
  ui: Pick<ExtensionUIContext, "getEditorText">,
): { ok: true; text: string } | { ok: false } {
  try {
    const text = ui.getEditorText();
    if (typeof text !== "string") return { ok: false };
    return { ok: true, text };
  } catch {
    return { ok: false };
  }
}

export function parseWakeNoticeDetails(details: unknown): WakeNoticeDetails | undefined {
  if (!details || typeof details !== "object") return undefined;
  const d = details as Record<string, unknown>;
  if (
    d.version !== 1 ||
    typeof d.attemptId !== "string" ||
    typeof d.consumerId !== "string" ||
    typeof d.sessionId !== "string" ||
    !Array.isArray(d.deliveryIds)
  ) {
    return undefined;
  }
  const deliveryIds = d.deliveryIds.filter(
    (id): id is number => typeof id === "number" && Number.isSafeInteger(id) && id > 0,
  );
  if (deliveryIds.length !== d.deliveryIds.length || deliveryIds.length === 0) return undefined;
  return {
    version: 1,
    attemptId: d.attemptId,
    consumerId: d.consumerId,
    sessionId: d.sessionId,
    deliveryIds,
  };
}

export function formatTransientWakeContent(baseNotice: string, wakeNonce: string): string {
  return `${baseNotice}\n[Agent Wake correlation: ${wakeNonce}]`;
}

export function payloadContainsNonce(payload: unknown, wakeNonce: string): boolean {
  if (!wakeNonce || payload == null) return false;
  const needle = `[Agent Wake correlation: ${wakeNonce}]`;
  const maxNodes = 65_536;
  const maxDepth = 12;
  let visited = 0;
  const seen = new Set<object>();

  const roots: unknown[] = [];
  if (typeof payload === "object" && !Array.isArray(payload)) {
    const obj = payload as Record<string, unknown>;
    if (obj.messages !== undefined) roots.push(obj.messages);
    if (obj.input !== undefined) roots.push(obj.input);
    if (obj.contents !== undefined) roots.push(obj.contents);
    if (obj.context && typeof obj.context === "object") {
      const ctxObj = obj.context as Record<string, unknown>;
      if (ctxObj.messages !== undefined) roots.push(ctxObj.messages);
    }
    if (roots.length === 0) roots.push(payload);
  } else {
    roots.push(payload);
  }

  const stack: Array<{ value: unknown; depth: number }> = roots.map((value) => ({ value, depth: 0 }));
  while (stack.length > 0 && visited < maxNodes) {
    const current = stack.pop()!;
    visited++;
    const { value, depth } = current;
    if (typeof value === "string") {
      if (value.includes(needle) || value.includes(wakeNonce)) return true;
      continue;
    }
    if (!value || typeof value !== "object" || depth >= maxDepth) continue;
    if (seen.has(value)) continue;
    seen.add(value);
    if (Array.isArray(value)) {
      // Push oldest-to-newest so LIFO pop inspects the newest messages first,
      // preventing long chat histories from exhausting maxNodes before the trailing wake notice.
      for (let i = 0; i < value.length; i++) {
        stack.push({ value: value[i], depth: depth + 1 });
      }
    } else {
      for (const child of Object.values(value as Record<string, unknown>)) {
        if (child !== undefined && child !== null) {
          stack.push({ value: child, depth: depth + 1 });
        }
      }
    }
  }
  return false;
}

export type ParsedScheduleSpec =
  | { kind: "relative"; delay_seconds: number }
  | { kind: "absolute"; fire_at: string };

export function parseRelativeDurationSeconds(raw: string): number | undefined {
  const trimmed = raw.trim();
  if (!RELATIVE_DURATION_PATTERN.test(trimmed)) return undefined;
  let total = 0;
  const segment = /(\d+)([smhdSMHD])/g;
  let match: RegExpExecArray | null;
  while ((match = segment.exec(trimmed)) !== null) {
    const amount = Number(match[1]);
    if (!Number.isSafeInteger(amount)) return undefined;
    const unit = match[2].toLowerCase();
    const mult = unit === "s" ? 1 : unit === "m" ? 60 : unit === "h" ? 3600 : 86_400;
    total += amount * mult;
    if (!Number.isSafeInteger(total)) return undefined;
  }
  return total;
}

export function parseScheduleArg(raw: string): ParsedScheduleSpec | undefined {
  const trimmed = raw.trim();
  if (!trimmed) return undefined;
  const secs = parseRelativeDurationSeconds(trimmed);
  if (secs !== undefined) {
    return { kind: "relative", delay_seconds: secs };
  }
  if (RFC3339_PATTERN.test(trimmed) && !Number.isNaN(Date.parse(trimmed))) {
    return { kind: "absolute", fire_at: trimmed };
  }
  return undefined;
}

export interface RefreshDelayInput {
  explicitDelayMs?: number;
  pollMs: number;
  explicitPollMs: boolean;
  heartbeatIntervalMs: number;
  hasAttachment: boolean;
  lastHeartbeatAt: number;
  now: number;
  unreadCount: number;
  activeTimersCount: number;
  hasInFlightAttempt: boolean;
  hasLastError: boolean;
  sessionLease: "owner" | "standby";
  nextFireAtMs?: number;
}

export function computeNextRefreshDelayMs(input: RefreshDelayInput): number {
  let wait = input.explicitDelayMs ?? input.pollMs;
  if (input.explicitDelayMs === undefined) {
    if (
      !input.explicitPollMs &&
      input.unreadCount === 0 &&
      input.activeTimersCount === 0 &&
      !input.hasInFlightAttempt &&
      !input.hasLastError &&
      input.sessionLease === "owner"
    ) {
      wait = Math.min(3_000, input.pollMs * 3);
    }
    if (input.nextFireAtMs !== undefined) {
      const remaining = input.nextFireAtMs - input.now + 20;
      if (remaining > 0 && remaining < wait) {
        wait = Math.max(25, remaining);
      }
    }
  }
  if (input.hasAttachment) {
    const nextHeartbeatIn = input.lastHeartbeatAt + input.heartbeatIntervalMs - input.now;
    wait = Math.min(wait, Math.max(25, nextHeartbeatIn));
  }
  return wait;
}

export function classifyWakeTurnOutcome(input: {
  aborted: boolean;
  lastAssistantStopReason?: string;
  lastAssistantHasError?: boolean;
  lastHttpStatus?: number;
}): "completed" | "failed" | "aborted" | "unknown" {
  if (input.aborted || input.lastAssistantStopReason === "aborted") {
    return "aborted";
  }
  if (
    input.lastAssistantStopReason === "error" ||
    input.lastAssistantHasError ||
    (input.lastHttpStatus !== undefined && input.lastHttpStatus >= 400)
  ) {
    return "failed";
  }
  if (
    input.lastAssistantStopReason !== undefined ||
    (input.lastHttpStatus !== undefined && input.lastHttpStatus >= 200 && input.lastHttpStatus < 300)
  ) {
    return "completed";
  }
  return "unknown";
}
