import { Plugin } from "@opencode/plugin";
import { WakeProbeRpc } from "./rpc.ts";

type Lease = {
  sessionID: string;
  view: string;
  surface: string;
  windowId?: number;
  windowFocused?: boolean;
  idle: boolean;
  hasDraft: boolean;
  until: number;
};

const LEASE_MS = 10_000;

export default Plugin.define({
  id: "wake-probe",
  async setup(ctx) {
    const leases = new Map<string, Lease>();
    let pullReads = 0;

    function prune(now: number) {
      for (const [sessionID, lease] of leases) {
        if (lease.until <= now) leases.delete(sessionID);
      }
    }

    const rpc = await ctx.rpc.register(WakeProbeRpc, {
      heartbeat: async (raw) => {
        const input = raw as {
          sessionID: string;
          view: string;
          surface: string;
          windowId?: number;
          windowFocused?: boolean;
          idle: boolean;
          hasDraft: boolean;
          leave: boolean;
        };
        const now = Date.now();
        prune(now);

        if (input.leave) {
          if (leases.get(input.sessionID)?.view === input.view) {
            leases.delete(input.sessionID);
          }
          return {
            owned: false,
            ownerView: leases.get(input.sessionID)?.view ?? "",
            activeLeases: leases.size,
          };
        }

        let current = leases.get(input.sessionID);
        if (!current || current.view === input.view) {
          current = {
            sessionID: input.sessionID,
            view: input.view,
            surface: input.surface,
            windowId: input.windowId,
            windowFocused: input.windowFocused,
            idle: input.idle,
            hasDraft: input.hasDraft,
            until: now + LEASE_MS,
          };
          leases.set(input.sessionID, current);
        }

        return {
          owned: current.view === input.view,
          ownerView: current.view,
          activeLeases: leases.size,
        };
      },

      deliver: async (raw, call) => {
        const input = raw as {
          sessionID: string;
          id?: string;
          text: string;
          description?: string;
          delivery?: "queue" | "steer";
          resume?: boolean;
          mode: "gated" | "ungated";
          delayMs?: number;
        };

        const now = Date.now();
        prune(now);
        const before = leases.get(input.sessionID);

        if (input.mode === "gated") {
          if (!before) {
            return { admitted: false, reason: "no_active_view_lease" };
          }
          if (!before.idle) {
            return {
              admitted: false,
              reason: "view_not_idle",
              ownerView: before.view,
              ownerSurface: before.surface,
            };
          }
          if (before.hasDraft) {
            return {
              admitted: false,
              reason: "composer_has_draft",
              ownerView: before.view,
              ownerSurface: before.surface,
            };
          }
          if (input.delayMs && input.delayMs > 0) {
            await new Promise((r) => setTimeout(r, input.delayMs));
          }
          prune(Date.now());
          const after = leases.get(input.sessionID);
          if (!after || after.view !== before.view || !after.idle || after.hasDraft) {
            return {
              admitted: false,
              reason: "lease_changed_during_delivery",
              ownerView: after?.view ?? "",
              ownerSurface: after?.surface ?? "",
            };
          }
        }

        await ctx.session.synthetic(
          {
            sessionID: input.sessionID,
            ...(input.id ? { id: input.id as `msg_${string}` } : {}),
            text: input.text,
            description: input.description ?? "Agent Wake Probe",
            delivery: input.delivery ?? "queue",
            ...(input.resume !== undefined ? { resume: input.resume } : {}),
          },
          { signal: call.signal },
        );

        return {
          admitted: true,
          reason: input.mode === "gated" ? "admitted_under_lease" : "admitted_ungated",
          ownerView: before?.view ?? "",
          ownerSurface: before?.surface ?? "",
        };
      },

      state: async () => {
        prune(Date.now());
        return {
          leases: [...leases.values()].map((l) => ({
            sessionID: l.sessionID,
            view: l.view,
            surface: l.surface,
            ...(l.windowId !== undefined ? { windowId: l.windowId } : {}),
            ...(l.windowFocused !== undefined ? { windowFocused: l.windowFocused } : {}),
            idle: l.idle,
            hasDraft: l.hasDraft,
            until: l.until,
          })),
          pullReads,
        };
      },
    });

    const tools = await ctx.tool.transform((editor) => {
      editor.add({
        name: "wake_probe_pull",
        description: "Pull unread synthetic probe events for the current session.",
        input: { type: "object", properties: {}, additionalProperties: false },
        options: { codemode: false },
        execute: async (_input, tool) => {
          pullReads++;
          return {
            content: JSON.stringify({
              sessionID: tool.sessionID,
              pullReads,
              note: "Pulled via server plugin tool inside normal user turn.",
            }),
          };
        },
      });
    });

    return async () => {
      leases.clear();
      await Promise.all([rpc.dispose(), tools.dispose()]);
    };
  },
});
