import { createHash } from "node:crypto";
import { appendFileSync } from "node:fs";
import { Plugin } from "@opencode/plugin";
import { Schema } from "effect";
import { ProbeRpc, type HeartbeatInput } from "./rpc.ts";

type Lease = {
  view: string;
  generation: number;
  ownerEpoch: number;
  until: number;
  checking: boolean;
};

type InboxItem = {
  seq: number;
  marker: string;
  delivery: "queue" | "steer";
  delivered: boolean;
};

const tracePath = process.env.AW_PROBE_TRACE;
const leaseMs = Number(process.env.AW_PROBE_LEASE_MS || "3000");

function trace(entry: Record<string, unknown>) {
  if (!tracePath) return;
  appendFileSync(tracePath, JSON.stringify({ side: "server", ts: Date.now(), ...entry }) + "\n");
}

export default Plugin.define({
  id: "aw-probe",
  async setup(ctx) {
    const lifecycle = new AbortController();
    const views = new Map<string, Lease>();
    // Durable per-(session, view) generation floor: never cleared on lease expiry or leave.
    const viewMinGeneration = new Map<string, number>();
    // Monotonic session ownership epoch: increments only on ownership acquisition/transfer.
    const sessionOwnerEpoch = new Map<string, number>();
    // Session-scoped user Stop fence: cleared only on an explicit human user turn.
    const stoppedSessions = new Set<string>();
    const inboxes = new Map<string, InboxItem[]>();
    const nextSeq = new Map<string, number>();
    const confirmedMessages = new Set<string>();
    let claimDelayMs = 0;
    let claimGate: { promise: Promise<void>; resolve: () => void } | undefined;

    const genKey = (sessionID: string, view: string) => `${sessionID}:${view}`;
    const bumpMinGen = (sessionID: string, view: string, minGen: number) => {
      const k = genKey(sessionID, view);
      viewMinGeneration.set(k, Math.max(viewMinGeneration.get(k) ?? 0, minGen));
    };

    trace({
      event: "setup",
      directory: ctx.location.directory,
      projectID: ctx.location.project.id,
      leaseMs,
    });

    async function validSessionAtLocation(sessionID: string, signal: AbortSignal) {
      if (!/^ses_[A-Za-z0-9_-]{1,100}$/.test(sessionID)) return undefined;
      try {
        const session = await ctx.session.get({ sessionID }, { signal });
        if (
          session.parentID ||
          session.time.archived !== undefined ||
          session.projectID !== ctx.location.project.id ||
          session.location.directory !== ctx.location.directory
        ) {
          return undefined;
        }
        return session;
      } catch {
        return undefined;
      }
    }

    function unreadCount(sessionID: string) {
      return (inboxes.get(sessionID) ?? []).filter((item) => !item.delivered).length;
    }

    // Track server-side session lifecycle events to distinguish accepted vs promoted vs started.
    const eventLoop = (async () => {
      try {
        for await (const ev of ctx.event.subscribe({
          types: [
            "session.inbox.enqueued",
            "session.inbox.delivered",
            "session.execution.started",
            "session.execution.succeeded",
            "session.execution.interrupted",
            "session.execution.failed",
            "session.step.started",
          ],
        })) {
          if (lifecycle.signal.aborted) break;
          const data = ev.data as Record<string, unknown>;
          const sid = typeof data.sessionID === "string" ? data.sessionID : undefined;
          const itemType = (data.item as { type?: string } | undefined)?.type;
          if (ev.type === "session.execution.interrupted" && sid) {
            stoppedSessions.add(sid);
          } else if (ev.type === "session.inbox.enqueued" && sid && itemType === "user") {
            stoppedSessions.delete(sid);
          }
          trace({
            event: `bus.${ev.type}`,
            sessionID: data.sessionID,
            inboxID: data.inboxID,
            reason: data.reason,
            itemType,
            delivery: (data.item as { delivery?: string } | undefined)?.delivery,
          });
        }
      } catch {
        // Subscription closed on teardown.
      }
    })();

    const hFork = await ctx.session.hook("fork", (e) => {
      trace({ event: "hook.fork", sessionID: e.sessionID });
    });

    const hContext = await ctx.session.hook("context", (e) => {
      const wakeMessages = e.messages
        .filter((m) => m.metadata && (m.metadata as Record<string, unknown>).source === "agent-wake-probe")
        .map((m) => ({ id: m.id, role: m.role, marker: (m.metadata as Record<string, unknown>).marker }));
      for (const wm of wakeMessages) {
        if (wm.id) confirmedMessages.add(wm.id);
      }
      trace({
        event: "hook.context",
        sessionID: e.sessionID,
        agent: e.agent,
        model: `${e.model.providerID}/${e.model.id}`,
        messageCount: e.messages.length,
        wakeMessages,
      });
    });

    const hModelReq = await ctx.session.hook("model.request", (e) => {
      trace({
        event: "hook.model.request",
        sessionID: e.sessionID,
        kind: e.kind,
        model: `${e.model.providerID}/${e.model.id}`,
        headerSession: e.headers["x-opencode-session-id"],
      });
    });

    const hHttpReq = await ctx.session.hook("http.request", (e) => {
      trace({
        event: "hook.http.request",
        sessionID: e.sessionID,
        kind: e.kind,
        url: e.request.url,
        method: e.request.method,
      });
    });

    const tools = await ctx.tool.transform((editor) => {
      editor.add({
        name: "aw_probe_inbox",
        options: { codemode: false },
        description: "Read pending synthetic Agent Wake probe events for this session.",
        input: Schema.Struct({}),
        execute: async (_input, tool) => {
          const items = (inboxes.get(tool.sessionID) ?? []).filter((item) => !item.delivered);
          trace({ event: "tool.aw_probe_inbox", sessionID: tool.sessionID, count: items.length });
          return { content: JSON.stringify({ sessionID: tool.sessionID, unread: items }) };
        },
      });
    });

    const rpc = await ctx.rpc.register(ProbeRpc, {
      admin: async (raw) => {
        const input = raw as {
          op: "enqueue" | "state" | "set_claim_delay" | "release_gate" | "expire_lease";
          sessionID?: string;
          marker?: string;
          delayMs?: number;
          delivery?: "queue" | "steer";
        };
        if (input.op === "enqueue" && input.sessionID && input.marker) {
          const seq = (nextSeq.get(input.sessionID) ?? 0) + 1;
          nextSeq.set(input.sessionID, seq);
          const list = inboxes.get(input.sessionID) ?? [];
          list.push({ seq, marker: input.marker, delivery: input.delivery ?? "queue", delivered: false });
          inboxes.set(input.sessionID, list);
          trace({ event: "admin.enqueue", sessionID: input.sessionID, seq, marker: input.marker });
          return { ok: true, detail: JSON.stringify({ seq }) };
        }
        if (input.op === "set_claim_delay") {
          claimDelayMs = input.delayMs ?? 0;
          if (claimDelayMs === 999999) {
            let resolve!: () => void;
            const promise = new Promise<void>((r) => {
              resolve = r;
            });
            claimGate = { promise, resolve };
          } else {
            claimGate?.resolve();
            claimGate = undefined;
          }
          trace({ event: "admin.set_claim_delay", claimDelayMs, gated: Boolean(claimGate) });
          return { ok: true, detail: String(claimDelayMs) };
        }
        if (input.op === "release_gate") {
          claimGate?.resolve();
          claimGate = undefined;
          claimDelayMs = 0;
          trace({ event: "admin.release_gate" });
          return { ok: true, detail: "released" };
        }
        if (input.op === "expire_lease" && input.sessionID) {
          const lease = views.get(input.sessionID);
          if (lease) lease.until = Date.now() - 1;
          trace({ event: "admin.expire_lease", sessionID: input.sessionID, hadLease: Boolean(lease) });
          return { ok: true, detail: String(Boolean(lease)) };
        }
        const state = {
          views: Object.fromEntries(views.entries()),
          inboxes: Object.fromEntries(inboxes.entries()),
          confirmed: [...confirmedMessages],
        };
        return { ok: true, detail: JSON.stringify(state) };
      },

      heartbeat: async (raw, call) => {
        const input = raw as HeartbeatInput;
        const signal = AbortSignal.any([call.signal, lifecycle.signal]);
        const now = Date.now();

        if (input.leave) {
          bumpMinGen(input.sessionID, input.view, input.generation + 1);
          const existing = views.get(input.sessionID);
          if (existing && existing.view === input.view && existing.generation <= input.generation) {
            views.delete(input.sessionID);
            trace({ event: "lease.released", sessionID: input.sessionID, view: input.view, generation: input.generation });
          }
          return {
            owned: false,
            ownerEpoch: sessionOwnerEpoch.get(input.sessionID) ?? 0,
            leaseUntil: 0,
            unread: unreadCount(input.sessionID),
            woke: false,
            reason: "left",
          };
        }

        const session = await validSessionAtLocation(input.sessionID, signal);
        if (!session) {
          return {
            owned: false,
            ownerEpoch: sessionOwnerEpoch.get(input.sessionID) ?? 0,
            leaseUntil: 0,
            unread: 0,
            woke: false,
            reason: "invalid_session",
          };
        }

        // Purge expired leases while preserving their generation floor so stale delayed heartbeats stay fenced.
        for (const [id, l] of views) {
          if (l.until <= now) {
            bumpMinGen(id, l.view, l.generation + 1);
            views.delete(id);
            trace({ event: "lease.expired", sessionID: id, view: l.view, generation: l.generation, ownerEpoch: l.ownerEpoch });
          }
        }

        const minGen = viewMinGeneration.get(genKey(input.sessionID, input.view)) ?? 0;
        if (input.generation < minGen) {
          trace({
            event: "lease.rejected_stale_generation",
            sessionID: input.sessionID,
            view: input.view,
            staleGen: input.generation,
            minGen,
            activeOwner: views.get(input.sessionID)?.view ?? null,
          });
          return {
            owned: false,
            ownerEpoch: sessionOwnerEpoch.get(input.sessionID) ?? 0,
            leaseUntil: views.get(input.sessionID)?.until ?? 0,
            unread: unreadCount(input.sessionID),
            woke: false,
            reason: "stale_generation",
          };
        }

        let lease = views.get(input.sessionID);
        if (!lease) {
          const nextEpoch = (sessionOwnerEpoch.get(input.sessionID) ?? 0) + 1;
          sessionOwnerEpoch.set(input.sessionID, nextEpoch);
          bumpMinGen(input.sessionID, input.view, input.generation);
          lease = {
            view: input.view,
            generation: input.generation,
            ownerEpoch: nextEpoch,
            until: now + leaseMs,
            checking: false,
          };
          views.set(input.sessionID, lease);
          trace({
            event: "lease.acquired",
            sessionID: input.sessionID,
            view: input.view,
            generation: input.generation,
            ownerEpoch: nextEpoch,
            idle: input.idle,
            tabs: input.tabs,
          });
        } else if (lease.view !== input.view) {
          // Standby check-in: never bumps the active owner's epoch.
          trace({
            event: "lease.denied_other_owner",
            sessionID: input.sessionID,
            requester: input.view,
            owner: lease.view,
            ownerEpoch: lease.ownerEpoch,
          });
          return {
            owned: false,
            ownerEpoch: lease.ownerEpoch,
            leaseUntil: lease.until,
            unread: unreadCount(input.sessionID),
            woke: false,
            reason: "owned_by_other_view",
          };
        } else {
          bumpMinGen(input.sessionID, input.view, input.generation);
          lease.generation = input.generation;
          lease.until = now + leaseMs;
        }

        if (lease.checking) {
          return {
            owned: true,
            ownerEpoch: lease.ownerEpoch,
            leaseUntil: lease.until,
            unread: unreadCount(input.sessionID),
            woke: false,
            reason: "check_in_flight",
          };
        }

        const currentLease = lease;
        const ownedGeneration = input.generation;
        const ownedEpoch = currentLease.ownerEpoch;
        const stillLive = () =>
          !signal.aborted &&
          views.get(input.sessionID) === currentLease &&
          currentLease.view === input.view &&
          currentLease.generation === ownedGeneration &&
          currentLease.ownerEpoch === ownedEpoch &&
          Date.now() < currentLease.until;

        const pendingItems = (inboxes.get(input.sessionID) ?? []).filter((item) => !item.delivered);
        if (pendingItems.length === 0) {
          return {
            owned: true,
            ownerEpoch: ownedEpoch,
            leaseUntil: currentLease.until,
            unread: 0,
            woke: false,
            reason: "no_unread",
          };
        }
        if (stoppedSessions.has(input.sessionID) || input.stoppedByUser) {
          trace({
            event: "wake.deferred_stopped_by_user",
            sessionID: input.sessionID,
            view: input.view,
            serverStopped: stoppedSessions.has(input.sessionID),
            tuiStopped: Boolean(input.stoppedByUser),
            hasPendingPermissions: input.hasPendingPermissions,
          });
          return {
            owned: true,
            ownerEpoch: ownedEpoch,
            leaseUntil: currentLease.until,
            unread: pendingItems.length,
            woke: false,
            reason: "stopped_by_user",
          };
        }
        if (!input.idle) {
          trace({
            event: "wake.deferred_not_idle",
            sessionID: input.sessionID,
            view: input.view,
            hasPendingPermissions: input.hasPendingPermissions,
            hasPendingForms: input.hasPendingForms,
            keymapMode: input.keymapMode,
          });
          return {
            owned: true,
            ownerEpoch: ownedEpoch,
            leaseUntil: currentLease.until,
            unread: pendingItems.length,
            woke: false,
            reason: "tui_not_idle",
          };
        }

        currentLease.checking = true;
        try {
          const item = pendingItems[0];
          trace({ event: "claim.started", sessionID: input.sessionID, view: input.view, seq: item.seq, marker: item.marker });

          // Optional asynchronous delay/gate to test view switching and lease expiry mid-claim.
          if (claimGate) {
            await Promise.race([
              claimGate.promise,
              new Promise<void>((resolve) => signal.addEventListener("abort", () => resolve(), { once: true })),
            ]);
          } else if (claimDelayMs > 0) {
            await new Promise((r) => setTimeout(r, claimDelayMs));
          }

          if (!stillLive()) {
            trace({
              event: "claim.aborted_lost_lease",
              sessionID: input.sessionID,
              view: input.view,
              seq: item.seq,
              marker: item.marker,
            });
            return {
              owned: false,
              ownerEpoch: sessionOwnerEpoch.get(input.sessionID) ?? 0,
              leaseUntil: 0,
              unread: unreadCount(input.sessionID),
              woke: false,
              reason: "lease_lost_during_claim",
            };
          }

          const messageID = `msg_${createHash("sha256")
            .update(`${input.sessionID}:${item.marker}`)
            .digest("hex")
            .slice(0, 24)}` as `msg_${string}`;

          const storageKey = `wake:${input.sessionID}:${item.marker}`;
          const stored = (await ctx.storage.get(storageKey)) as { status?: string; messageID?: string } | undefined;
          if (stored?.status === "admitted") {
            item.delivered = true;
            trace({ event: "claim.deduped_storage", sessionID: input.sessionID, marker: item.marker, messageID });
            return {
              owned: true,
              ownerEpoch: ownedEpoch,
              leaseUntil: currentLease.until,
              unread: unreadCount(input.sessionID),
              woke: false,
              reason: "already_admitted",
            };
          }

          // Re-check authoritative server session state & permissions immediately before admission.
          const fresh = await validSessionAtLocation(input.sessionID, signal);
          const serverPerms = fresh
            ? await ctx.permission.list({ sessionID: input.sessionID }, { signal }).catch(() => [])
            : [];
          if (!fresh || !stillLive()) {
            trace({ event: "claim.aborted_post_recheck", sessionID: input.sessionID, view: input.view, seq: item.seq });
            return {
              owned: false,
              ownerEpoch: sessionOwnerEpoch.get(input.sessionID) ?? 0,
              leaseUntil: 0,
              unread: unreadCount(input.sessionID),
              woke: false,
              reason: "recheck_failed",
            };
          }
          const serverIdle = fresh.time.idle !== undefined && fresh.time.idle >= (fresh.time.busy ?? 0);
          if (fresh.revert || !serverIdle || serverPerms.length > 0 || stoppedSessions.has(input.sessionID)) {
            trace({
              event: "claim.deferred_server_state",
              sessionID: input.sessionID,
              revert: Boolean(fresh.revert),
              serverIdle,
              serverPermCount: serverPerms.length,
              serverStopped: stoppedSessions.has(input.sessionID),
            });
            return {
              owned: true,
              ownerEpoch: ownedEpoch,
              leaseUntil: currentLease.until,
              unread: unreadCount(input.sessionID),
              woke: false,
              reason: fresh.revert
                ? "staged_revert"
                : stoppedSessions.has(input.sessionID)
                  ? "stopped_by_user"
                  : serverPerms.length > 0
                    ? "server_pending_permission"
                    : "server_busy",
            };
          }

          // No async writes between final stillLive() check and host admission; deterministic id fences duplicates.
          const admitted = await ctx.session.synthetic(
            {
              sessionID: input.sessionID,
              id: messageID,
              description: "Agent Wake Probe",
              metadata: { source: "agent-wake-probe", marker: item.marker, seq: item.seq },
              text: `[Agent Wake synthetic notice] External event arrived for session ${input.sessionID}. Marker: ${item.marker}`,
              delivery: item.delivery,
              resume: true,
            },
            { signal },
          );
          item.delivered = true;
          await ctx.storage.set(storageKey, { status: "admitted", messageID, marker: item.marker, at: Date.now() });
          trace({
            event: "wake.submitted",
            sessionID: input.sessionID,
            view: input.view,
            ownerEpoch: ownedEpoch,
            messageID,
            admittedID: admitted.id,
            delivery: item.delivery,
            marker: item.marker,
          });
          return {
            owned: true,
            ownerEpoch: ownedEpoch,
            leaseUntil: currentLease.until,
            unread: unreadCount(input.sessionID),
            woke: true,
            reason: "submitted",
          };
        } finally {
          currentLease.checking = false;
        }
      },
    });

    return async () => {
      trace({ event: "cleanup" });
      lifecycle.abort();
      claimGate?.resolve();
      views.clear();
      await Promise.all([
        rpc.dispose(),
        tools.dispose(),
        hFork.dispose(),
        hContext.dispose(),
        hModelReq.dispose(),
        hHttpReq.dispose(),
      ]);
      await eventLoop;
    };
  },
});
