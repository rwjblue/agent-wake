/** @jsxImportSource @opentui/solid */
import { randomUUID } from "node:crypto";
import { appendFileSync, existsSync, readFileSync, unlinkSync } from "node:fs";
import { Plugin } from "@opencode/plugin/tui";
import { createEffect, createSignal, Show } from "solid-js";
import { ProbeRpc, type HeartbeatOutput } from "./rpc.ts";

const tracePath = process.env.AW_PROBE_TRACE;
const viewTag = process.env.AW_PROBE_VIEW_TAG || randomUUID().slice(0, 8);
const controlPath = process.env.AW_PROBE_TUI_CONTROL;
const pollMs = Number(process.env.AW_PROBE_POLL_MS || "350");

function trace(entry: Record<string, unknown>) {
  if (!tracePath) return;
  appendFileSync(tracePath, JSON.stringify({ side: "tui", viewTag, ts: Date.now(), ...entry }) + "\n");
}

export default Plugin.define({
  id: "aw-probe.tui",
  setup(ctx) {
    const viewID = `${viewTag}-${randomUUID().slice(0, 8)}`;
    const [badgeState, setBadgeState] = createSignal<{ sessionID: string; unread: number; owned: boolean }>();
    const stoppedSessions = new Set<string>();
    let activeSession: string | undefined;
    let generation = 0;
    let stopped = false;
    let timer: ReturnType<typeof setTimeout> | undefined;
    let controlTimer: ReturnType<typeof setInterval> | undefined;
    let inflight: AbortController | undefined;

    const selected = () => {
      const route = ctx.ui.router.current();
      return route.type === "session" ? route.sessionID : undefined;
    };

    const rpc = () => ctx.client.rpc(ProbeRpc);

    // Inspect TUI plugin API surface at runtime to prove whether prompt draft state is exposed.
    const ctxKeys = Object.keys(ctx);
    const uiKeys = Object.keys(ctx.ui);
    const dataSessionKeys = Object.keys(ctx.data.session);
    const hasDraftApi =
      "editor" in ctx ||
      "prompt" in ctx ||
      "draft" in ctx ||
      "editor" in ctx.ui ||
      "prompt" in ctx.ui ||
      "draft" in ctx.ui ||
      "getEditorText" in ctx.ui;

    trace({
      event: "setup",
      viewID,
      ctxKeys,
      uiKeys,
      dataSessionKeys,
      hasDraftApi,
      tabsEnabled: ctx.ui.tabs.enabled(),
      initialRoute: ctx.ui.router.current(),
    });

    function sessionFamilyIDs(sessionID: string): string[] {
      const family = ctx.data.session.family(sessionID);
      return family.includes(sessionID) ? family : [sessionID, ...family];
    }

    function computeIdle(sessionID: string) {
      const info = ctx.data.session.get(sessionID);
      const status = ctx.data.session.status(sessionID);
      const pending = ctx.data.session.pending.list(sessionID) ?? [];
      const family = sessionFamilyIDs(sessionID);
      const permissions = family.flatMap((id) => ctx.data.session.permission.list(id) ?? []);
      const forms = [
        ...family.flatMap((id) => ctx.data.session.form.list(id, ctx.location) ?? []),
        ...(ctx.data.session.form.list("global", ctx.location) ?? []),
      ];
      const mode = ctx.keymap.mode.current();
      const stoppedByUser = stoppedSessions.has(sessionID);
      const idle =
        !stoppedByUser &&
        info?.time.idle !== undefined &&
        status === "idle" &&
        pending.length === 0 &&
        permissions.length === 0 &&
        forms.length === 0 &&
        mode === "base";
      return {
        idle,
        stoppedByUser,
        hasPendingPermissions: permissions.length > 0,
        hasPendingForms: forms.length > 0,
        keymapMode: mode,
        status,
        pendingCount: pending.length,
      };
    }

    function release(sessionID: string, leavingGen: number) {
      return rpc()
        .heartbeat(
          { sessionID, view: viewID, generation: leavingGen, idle: false, leave: true },
          { signal: AbortSignal.timeout(3_000), location: ctx.location },
        )
        .catch(() => {});
    }

    async function beat(sessionID: string, gen: number) {
      if (stopped || gen !== generation || selected() !== sessionID) return;
      if (inflight) return;
      const call = (inflight = new AbortController());
      const state = computeIdle(sessionID);
      const tabs = ctx.ui.tabs.enabled() ? ctx.ui.tabs.list().map((t) => `${t.sessionID}${t.active ? "*" : ""}`) : [];
      try {
        const res = (await rpc().heartbeat(
          {
            sessionID,
            view: viewID,
            generation: gen,
            idle: state.idle,
            leave: false,
            tabs,
            hasPendingPermissions: state.hasPendingPermissions,
            hasPendingForms: state.hasPendingForms,
            stoppedByUser: state.stoppedByUser,
            keymapMode: state.keymapMode,
          },
          { signal: AbortSignal.any([call.signal, AbortSignal.timeout(15_000)]), location: ctx.location },
        )) as HeartbeatOutput;
        if (stopped || call.signal.aborted || gen !== generation || selected() !== sessionID) return;
        setBadgeState({ sessionID, unread: res.unread, owned: res.owned });
        if (res.woke || res.unread > 0 || state.hasPendingPermissions || state.hasPendingForms || state.stoppedByUser) {
          trace({
            event: "heartbeat",
            viewID,
            sessionID,
            gen,
            state,
            res,
          });
        }
        if (res.woke) {
          ctx.ui.toast.show({
            title: "Agent Wake Probe",
            message: `Woke ${sessionID}`,
            variant: "info",
            sessionID,
          });
        }
      } catch (err) {
        if (!stopped && !call.signal.aborted) {
          trace({ event: "heartbeat.error", viewID, sessionID, error: String(err) });
        }
      } finally {
        if (inflight === call) inflight = undefined;
      }
    }

    function schedule(sessionID: string, gen: number, delay = pollMs) {
      clearTimeout(timer);
      timer = setTimeout(async () => {
        if (stopped || gen !== generation) return;
        await beat(sessionID, gen);
        if (!stopped && gen === generation) schedule(sessionID, gen, pollMs);
      }, delay);
    }

    function bind(nextID: string | undefined, reason: string) {
      const prevID = activeSession;
      const prevGen = generation;
      inflight?.abort();
      inflight = undefined;
      clearTimeout(timer);
      if (prevID) void release(prevID, prevGen);
      activeSession = nextID;
      const gen = ++generation;
      setBadgeState(undefined);
      trace({ event: "bind", viewID, from: prevID, to: nextID, gen, reason });
      if (nextID) schedule(nextID, gen, 20);
    }

    createEffect(() => {
      const id = selected();
      if (id !== activeSession) bind(id, "route_change");
    });

    const offInterrupt = ctx.data.on("session.execution.interrupted", (ev) => {
      stoppedSessions.add(ev.data.sessionID);
      trace({ event: "tui.event.interrupted", viewID, sessionID: ev.data.sessionID, reason: ev.data.reason });
      if (ev.data.sessionID === activeSession) {
        // Re-bind with a fresh generation while keeping the session-scoped Stop fence active.
        bind(activeSession, "interrupted");
      }
    });

    const offEnqueued = ctx.data.on("session.inbox.enqueued", (ev) => {
      const itemType = (ev.data.item as { type?: string } | undefined)?.type;
      if (itemType === "user" && stoppedSessions.delete(ev.data.sessionID)) {
        trace({ event: "tui.stop_cleared_by_user_turn", viewID, sessionID: ev.data.sessionID });
      }
    });

    const offConnected = ctx.data.on("server.connected", () => {
      trace({ event: "tui.event.server.connected", viewID, activeSession });
      if (activeSession) bind(activeSession, "reconnected");
    });

    // Optional test-control file for deterministic programmatic route switches (never keystrokes).
    if (controlPath) {
      controlTimer = setInterval(() => {
        if (stopped || !existsSync(controlPath)) return;
        try {
          const raw = readFileSync(controlPath, "utf8").trim();
          unlinkSync(controlPath);
          if (!raw) return;
          const cmd = JSON.parse(raw) as { op: string; sessionID?: string; message?: string };
          trace({ event: "control.exec", viewID, cmd });
          if (cmd.op === "navigate" && cmd.sessionID) {
            ctx.ui.router.navigate({ type: "session", sessionID: cmd.sessionID });
          } else if (cmd.op === "navigate_home") {
            ctx.ui.router.navigate({ type: "home" });
          } else if (cmd.op === "toast" && cmd.message) {
            ctx.ui.toast.show({ title: "Agent Wake Probe", message: cmd.message, sessionID: cmd.sessionID });
          } else if (cmd.op === "rebind") {
            if (activeSession) bind(activeSession, "control_rebind");
          } else if (cmd.op === "resync_permissions" && cmd.sessionID) {
            const ids = sessionFamilyIDs(cmd.sessionID);
            for (const id of ids) {
              ctx.data.session.permission.invalidate(id);
              void ctx.data.session.permission.sync(id);
            }
          } else if (cmd.op === "stale_heartbeat" && cmd.sessionID) {
            void rpc()
              .heartbeat(
                { sessionID: cmd.sessionID, view: viewID, generation: 0, idle: true, leave: false },
                { signal: AbortSignal.timeout(3_000), location: ctx.location },
              )
              .then((res: unknown) => trace({ event: "control.stale_heartbeat.res", viewID, res }))
              .catch((err: unknown) => trace({ event: "control.stale_heartbeat.err", viewID, err: String(err) }));
          }
        } catch (err) {
          trace({ event: "control.error", viewID, err: String(err) });
        }
      }, 100);
    }

    const removeSlot = ctx.ui.slot({
      append: "prompt.footer.status",
      render: ({ sessionID }) => {
        const text = () => {
          const b = badgeState();
          if (!sessionID || b?.sessionID !== sessionID) return "";
          return b.unread > 0 ? `AW ${b.unread} unread` : b.owned ? "AW ready" : "AW standby";
        };
        return (
          <Show when={text()}>
            <text fg={ctx.theme.text.base}>{text()}</text>
          </Show>
        );
      },
    });

    return () => {
      stopped = true;
      if (controlTimer) clearInterval(controlTimer);
      clearTimeout(timer);
      if (activeSession) void release(activeSession, generation);
      inflight?.abort();
      offInterrupt();
      offEnqueued();
      offConnected();
      removeSlot();
      trace({ event: "cleanup", viewID });
    };
  },
});
