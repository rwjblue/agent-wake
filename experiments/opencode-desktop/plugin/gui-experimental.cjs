"use strict";

const { Plugin, Ipc } = require("@opencode/plugin/gui");
const { Rpc } = require("@opencode/plugin/rpc");
const { Schema } = require("effect");
const { createEffect, onCleanup } = require("solid-js");
const http = require("node:http");

const WakeProbeRpc = Rpc.define({
  id: "wake-probe",
  methods: {
    heartbeat: {
      input: {
        type: "object",
        required: ["sessionID", "view", "surface", "idle", "hasDraft", "leave"],
        additionalProperties: false,
        properties: {
          sessionID: { type: "string", maxLength: 128 },
          view: { type: "string", maxLength: 128 },
          surface: { type: "string", maxLength: 32 },
          windowId: { type: "integer" },
          windowFocused: { type: "boolean" },
          idle: { type: "boolean" },
          hasDraft: { type: "boolean" },
          leave: { type: "boolean" },
        },
      },
      output: {
        type: "object",
        required: ["owned", "ownerView", "activeLeases"],
        additionalProperties: false,
        properties: {
          owned: { type: "boolean" },
          ownerView: { type: "string" },
          activeLeases: { type: "integer" },
        },
      },
    },
  },
  events: {},
});

const ProbeBridge = Ipc.define({
  id: "wake-probe.bridge",
  methods: {
    register: {
      input: Schema.Struct({
        view: Schema.String,
        sessionID: Schema.String,
        tabs: Schema.Array(
          Schema.Struct({
            key: Schema.String,
            sessionID: Schema.String,
            active: Schema.Boolean,
          }),
        ),
        draftText: Schema.String,
        composerFocused: Schema.Boolean,
        idle: Schema.Boolean,
        status: Schema.String,
        permissionCount: Schema.Number,
        formCount: Schema.Number,
        pendingCount: Schema.Number,
        messageCount: Schema.Number,
        syntheticCount: Schema.Number,
        lastAssistantText: Schema.String,
        interruptedCount: Schema.Number,
      }),
      output: Schema.Struct({ windowId: Schema.Number }),
    },
    reply: {
      input: Schema.Struct({
        reqId: Schema.String,
        ok: Schema.Boolean,
        payloadJson: Schema.String,
      }),
    },
  },
  events: {
    command: Schema.Struct({
      reqId: Schema.String,
      action: Schema.String,
      argsJson: Schema.String,
    }),
  },
});

module.exports = {
  default: Plugin.define({
    setup(ctx) {
      const view =
        typeof globalThis.crypto?.randomUUID === "function"
          ? globalThis.crypto.randomUUID()
          : `win-${Date.now()}-${Math.random().toString(16).slice(2)}`;
      const bridge = ctx.main(ProbeBridge);
      let windowId = 0;
      let activeSession = "";
      let interruptedCount = 0;
      const interruptEvents = [];
      let heartbeatTimer;

      function readSidecar() {
        return ctx.servers.get("sidecar") ?? ctx.servers.list()[0];
      }

      function snapshot(targetSessionID) {
        const cur = ctx.sessions.current();
        const sessionID = targetSessionID || cur?.id || "";
        const sidecar = readSidecar();
        const data = sidecar?.data;
        const screen = ctx.screen.current();
        const draftText = screen?.composer ? String(screen.composer.text() ?? "") : "";
        const composerFocused = screen?.composer ? Boolean(screen.composer.focused()) : false;

        let status = "unknown";
        let pendingPermissions = [];
        let permissionCount = 0;
        let formCount = 0;
        let pendingCount = 0;
        let messageCount = 0;
        let syntheticCount = 0;
        let lastAssistantText = "";
        let lastMessage = null;

        if (data && sessionID) {
          try {
            status = String(data.session.status(sessionID) ?? "idle");
          } catch {}
          try {
            const perms = data.session.permission.list(sessionID) ?? [];
            pendingPermissions = perms.map((p) => ({ id: String(p.id ?? ""), action: String(p.action ?? "") }));
            permissionCount = perms.length;
          } catch {}
          try {
            formCount = (data.session.form.list(sessionID) ?? []).length;
          } catch {}
          try {
            pendingCount = (data.session.pending.list(sessionID) ?? []).length;
          } catch {}
          try {
            const msgs = data.session.message.list(sessionID) ?? [];
            messageCount = msgs.length;
            syntheticCount = msgs.filter((m) => m.type === "synthetic").length;
            if (msgs.length > 0) {
              const tail = msgs[msgs.length - 1];
              const tailItems = tail.content ?? tail.parts ?? [];
              const tailText =
                tail.type === "assistant"
                  ? tailItems
                      .filter((p) => p.type === "text")
                      .map((p) => p.text ?? "")
                      .join("")
                  : String(tail.text ?? "");
              lastMessage = { type: String(tail.type ?? ""), text: tailText.slice(0, 200) };
            }
            for (let i = msgs.length - 1; i >= 0; i--) {
              if (msgs[i].type === "assistant") {
                const items = msgs[i].content ?? msgs[i].parts ?? [];
                const textParts = items
                  .filter((p) => p.type === "text")
                  .map((p) => p.text ?? "");
                lastAssistantText = textParts.join("").slice(0, 200);
                break;
              }
            }
          } catch {}
        }

        const tabs = (ctx.tabs.list() ?? []).map((t) => ({
          key: String(t.key ?? ""),
          sessionID: String(t.session?.id ?? ""),
          active: Boolean(t.active),
        }));

        const idle =
          Boolean(sessionID) &&
          status === "idle" &&
          permissionCount === 0 &&
          formCount === 0 &&
          pendingCount === 0;

        return {
          view,
          sessionID: cur?.id ?? "",
          routedSession: cur?.id ?? "",
          tabs,
          draftText,
          composerFocused,
          idle,
          status,
          permissionCount,
          pendingPermissions,
          formCount,
          pendingCount,
          messageCount,
          syntheticCount,
          lastAssistantText,
          lastMessage,
          interruptedCount,
          interruptEvents: interruptEvents.slice(-10),
        };
      }

      async function sendHeartbeat(sessionID, leave) {
        if (!sessionID) return;
        const snap = snapshot(sessionID);
        try {
          await ctx.client.rpc(WakeProbeRpc).heartbeat({
            sessionID,
            view,
            surface: "desktop-electron",
            ...(windowId ? { windowId } : {}),
            idle: snap.idle,
            hasDraft: snap.draftText.trim().length > 0,
            leave,
          });
        } catch {}
      }

      async function reportToMain() {
        try {
          const res = await bridge.register(snapshot());
          if (res && typeof res.windowId === "number") windowId = res.windowId;
        } catch {}
      }

      createEffect(() => {
        const cur = ctx.sessions.current();
        const nextId = cur?.id ?? "";
        // Track reactive dependencies so changes push fresh state to main.
        void ctx.tabs.list();
        void ctx.screen.current()?.composer.text();
        const sidecar = readSidecar();
        if (sidecar?.data && nextId) {
          void sidecar.data.session.status(nextId);
          void sidecar.data.session.permission.list(nextId);
          void sidecar.data.session.pending.list(nextId);
          void sidecar.data.session.message.list(nextId);
        }

        if (nextId !== activeSession) {
          const prev = activeSession;
          activeSession = nextId;
          if (prev) void sendHeartbeat(prev, true);
          if (nextId) void sendHeartbeat(nextId, false);
        }
        void reportToMain();
      });

      createEffect(() => {
        const data = readSidecar()?.data;
        if (!data) return;
        const off = data.on("session.execution.interrupted", (event) => {
          if (event?.data?.sessionID === activeSession) {
            interruptedCount++;
            interruptEvents.push({
              sessionID: String(event?.data?.sessionID ?? ""),
              reason: String(event?.data?.reason ?? ""),
            });
            void reportToMain();
          }
        });
        onCleanup(off);
      });

      heartbeatTimer = setInterval(() => {
        if (activeSession) void sendHeartbeat(activeSession, false);
        void reportToMain();
      }, 1500);

      const offCommand = bridge.on("command", async (cmd) => {
        let args = {};
        try {
          args = JSON.parse(cmd.argsJson || "{}");
        } catch {}

        try {
          let result;
          switch (cmd.action) {
            case "snapshot": {
              const sidecar = readSidecar();
              if (args.syncSessionID && sidecar?.data) {
                try {
                  await sidecar.data.session.message.sync(args.syncSessionID);
                } catch {}
                try {
                  await sidecar.data.session.permission.sync(args.syncSessionID);
                } catch {}
                try {
                  await sidecar.data.session.pending.sync(args.syncSessionID);
                } catch {}
              }
              result = snapshot(args.sessionID);
              break;
            }
            case "open_tab": {
              const serverId = readSidecar()?.id ?? "sidecar";
              ctx.tabs.open(
                { server: serverId, id: args.sessionID },
                { focus: args.focus !== false },
              );
              await new Promise((r) => setTimeout(r, 250));
              result = snapshot();
              break;
            }
            case "set_draft": {
              const composer = ctx.screen.current()?.composer;
              if (!composer) throw new Error("no_active_composer");
              composer.setText(String(args.text ?? ""));
              await new Promise((r) => setTimeout(r, 100));
              result = snapshot();
              break;
            }
            case "notify": {
              const notifySessionId = args.sessionID ?? args.session;
              const serverId = readSidecar()?.id ?? "sidecar";
              result = await ctx.attention.notify({
                title: String(args.title ?? "Agent Wake Probe"),
                message: String(args.message ?? ""),
                ...(notifySessionId ? { session: { server: serverId, id: notifySessionId } } : {}),
                ...(args.id ? { id: String(args.id) } : {}),
                sound: false,
              });
              break;
            }
            case "toast": {
              ctx.toast.show({
                title: String(args.title ?? "Agent Wake Probe"),
                description: String(args.description ?? ""),
                duration: 3000,
              });
              result = { shown: true };
              break;
            }
            case "run_command": {
              result = { ok: ctx.commands.run(String(args.id)) };
              break;
            }
            case "heartbeat": {
              const sid = String(args.sessionID || activeSession);
              await sendHeartbeat(sid, Boolean(args.leave));
              result = { sent: true, sessionID: sid, leave: Boolean(args.leave) };
              break;
            }
            default:
              throw new Error(`unknown action: ${cmd.action}`);
          }
          await bridge.reply({
            reqId: cmd.reqId,
            ok: true,
            payloadJson: JSON.stringify(result ?? {}),
          });
        } catch (err) {
          await bridge.reply({
            reqId: cmd.reqId,
            ok: false,
            payloadJson: JSON.stringify({ error: String(err?.message ?? err) }),
          });
        }
      });

      return () => {
        clearInterval(heartbeatTimer);
        offCommand();
        if (activeSession) void sendHeartbeat(activeSession, true);
      };
    },

    main(ctx) {
      const controlPort = Number(process.env.OPENCODE_WAKE_PROBE_CONTROL_PORT || 0);
      const windowStates = new Map();
      const lifecycleEvents = [];
      const pendingReplies = new Map();

      const offOpen = ctx.windows.on("open", (win) => {
        lifecycleEvents.push({ at: Date.now(), type: "window.open", windowId: win.id });
      });
      const offClose = ctx.windows.on("close", (win) => {
        windowStates.delete(win.id);
        lifecycleEvents.push({ at: Date.now(), type: "window.close", windowId: win.id });
      });

      const provider = ctx.provide(ProbeBridge, {
        register: (input, caller) => {
          windowStates.set(caller.window, {
            ...input,
            windowId: caller.window,
            updatedAt: Date.now(),
          });
          return { windowId: caller.window };
        },
        reply: (input) => {
          const resolver = pendingReplies.get(input.reqId);
          if (resolver) {
            pendingReplies.delete(input.reqId);
            resolver(input);
          }
        },
      });

      let controlServer;
      if (controlPort > 0) {
        controlServer = http.createServer(async (req, res) => {
          const url = new URL(req.url ?? "/", "http://127.0.0.1");
          if (req.method === "GET" && url.pathname === "/status") {
            const openWindows = ctx.windows.list().map((w) => ({
              id: w.id,
              title: w.getTitle(),
              visible: w.isVisible(),
              focused: w.isFocused(),
            }));
            const focused = ctx.windows.focused();
            const sidecar = ctx.serverEndpoints.get("sidecar");
            res.writeHead(200, { "content-type": "application/json" });
            res.end(
              JSON.stringify({
                app: ctx.app,
                focusedWindowId: focused?.id ?? null,
                openWindows,
                windowStates: [...windowStates.values()],
                lifecycleEvents,
                sidecar: sidecar ? { id: sidecar.id, url: sidecar.url, sameMachine: sidecar.sameMachine } : null,
              }),
            );
            return;
          }

          if (req.method === "POST" && url.pathname === "/window-cmd") {
            const chunks = [];
            for await (const chunk of req) chunks.push(chunk);
            const body = JSON.parse(Buffer.concat(chunks).toString("utf8"));
            const targetWindowId =
              typeof body.windowId === "number"
                ? body.windowId
                : ctx.windows.focused()?.id ?? ctx.windows.list()[0]?.id;
            if (!targetWindowId) {
              res.writeHead(404, { "content-type": "application/json" });
              res.end(JSON.stringify({ error: "no_open_window" }));
              return;
            }
            const reqId = `req_${Date.now()}_${Math.random().toString(16).slice(2)}`;
            const replyPromise = new Promise((resolve, reject) => {
              const t = setTimeout(() => {
                pendingReplies.delete(reqId);
                reject(new Error("window_cmd_timeout"));
              }, 10_000);
              pendingReplies.set(reqId, (val) => {
                clearTimeout(t);
                resolve(val);
              });
            });
            provider.emit(
              "command",
              {
                reqId,
                action: String(body.action),
                argsJson: JSON.stringify(body.args ?? {}),
              },
              targetWindowId,
            );
            try {
              const reply = await replyPromise;
              res.writeHead(reply.ok ? 200 : 500, { "content-type": "application/json" });
              res.end(reply.payloadJson);
            } catch (err) {
              res.writeHead(504, { "content-type": "application/json" });
              res.end(JSON.stringify({ error: String(err?.message ?? err) }));
            }
            return;
          }

          if (req.method === "POST" && url.pathname === "/blur-all-windows") {
            const { BrowserWindow } = require("electron");
            for (const w of BrowserWindow.getAllWindows()) {
              if (!w.isDestroyed()) w.blur();
            }
            res.writeHead(200, { "content-type": "application/json" });
            res.end(JSON.stringify({ focusedWindowId: ctx.windows.focused()?.id ?? null }));
            return;
          }

          if (req.method === "POST" && url.pathname === "/new-window") {
            const { BrowserWindow, Menu } = require("electron");
            const before = BrowserWindow.getAllWindows().length;
            const menu = Menu.getApplicationMenu();
            const findNewWindow = (items) => {
              for (const item of items ?? []) {
                if (/^new window$/i.test(String(item.label ?? "").replace(/&/g, ""))) return item;
                if (item.submenu?.items) {
                  const found = findNewWindow(item.submenu.items);
                  if (found) return found;
                }
              }
              return null;
            };
            const item = findNewWindow(menu?.items);
            let method = "none";
            if (item && typeof item.click === "function") {
              method = "menu";
              item.click(item, BrowserWindow.getFocusedWindow() ?? BrowserWindow.getAllWindows()[0], {});
            } else {
              const win = BrowserWindow.getFocusedWindow() ?? BrowserWindow.getAllWindows()[0];
              if (win && !win.isDestroyed()) {
                method = "accelerator";
                win.focus();
                win.webContents.sendInputEvent({ type: "keyDown", keyCode: "N", modifiers: ["control", "shift"] });
                win.webContents.sendInputEvent({ type: "keyUp", keyCode: "N", modifiers: ["control", "shift"] });
              }
            }
            await new Promise((r) => setTimeout(r, 500));
            const afterIds = BrowserWindow.getAllWindows().map((w) => w.id);
            res.writeHead(200, { "content-type": "application/json" });
            res.end(
              JSON.stringify({
                triggered: afterIds.length > before,
                method,
                windowIds: afterIds,
              }),
            );
            return;
          }

          if (req.method === "POST" && url.pathname === "/close-all-windows") {
            const wins = ctx.windows.list();
            for (const w of wins) {
              if (!w.isDestroyed()) w.close();
            }
            res.writeHead(200, { "content-type": "application/json" });
            res.end(JSON.stringify({ closed: wins.length }));
            return;
          }

          res.writeHead(404, { "content-type": "application/json" });
          res.end(JSON.stringify({ error: "not_found" }));
        });
        controlServer.listen(controlPort, "127.0.0.1");
      }

      return () => {
        offOpen();
        offClose();
        provider.dispose();
        if (controlServer) controlServer.close();
      };
    },
  }),
};
