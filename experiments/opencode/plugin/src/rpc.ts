import { Rpc } from "@opencode/plugin/rpc";

const sessionID = { type: "string", maxLength: 104 } as const;
const view = { type: "string", minLength: 1, maxLength: 64 } as const;

export type HeartbeatInput = {
  sessionID: string;
  view: string;
  generation: number;
  idle: boolean;
  leave: boolean;
  tabs?: string[];
  hasPendingPermissions?: boolean;
  hasPendingForms?: boolean;
  stoppedByUser?: boolean;
  keymapMode?: string;
};

export type HeartbeatOutput = {
  owned: boolean;
  ownerEpoch: number;
  leaseUntil: number;
  unread: number;
  woke: boolean;
  reason: string;
};

export const ProbeRpc = Rpc.define({
  id: "aw-probe",
  methods: {
    heartbeat: {
      input: {
        type: "object",
        required: ["sessionID", "view", "generation", "idle", "leave"],
        additionalProperties: false,
        properties: {
          sessionID,
          view,
          generation: { type: "integer", minimum: 0 },
          idle: { type: "boolean" },
          leave: { type: "boolean" },
          tabs: { type: "array", items: { type: "string" } },
          hasPendingPermissions: { type: "boolean" },
          hasPendingForms: { type: "boolean" },
          stoppedByUser: { type: "boolean" },
          keymapMode: { type: "string" },
        },
      },
      output: {
        type: "object",
        required: ["owned", "ownerEpoch", "leaseUntil", "unread", "woke", "reason"],
        additionalProperties: false,
        properties: {
          owned: { type: "boolean" },
          ownerEpoch: { type: "integer" },
          leaseUntil: { type: "integer" },
          unread: { type: "integer" },
          woke: { type: "boolean" },
          reason: { type: "string" },
        },
      },
    },
    admin: {
      input: {
        type: "object",
        required: ["op"],
        additionalProperties: false,
        properties: {
          op: { enum: ["enqueue", "state", "set_claim_delay", "release_gate", "expire_lease"] },
          sessionID,
          marker: { type: "string" },
          delayMs: { type: "integer", minimum: 0 },
          delivery: { enum: ["queue", "steer"] },
        },
      },
      output: {
        type: "object",
        required: ["ok", "detail"],
        additionalProperties: false,
        properties: {
          ok: { type: "boolean" },
          detail: { type: "string" },
        },
      },
    },
  },
  events: {},
});
