import { Rpc } from "@opencode/plugin/rpc";

export const WakeProbeRpc = Rpc.define({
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
    deliver: {
      input: {
        type: "object",
        required: ["sessionID", "text", "mode"],
        additionalProperties: false,
        properties: {
          sessionID: { type: "string", maxLength: 128 },
          id: { type: "string", maxLength: 128 },
          text: { type: "string", maxLength: 2000 },
          description: { type: "string", maxLength: 200 },
          delivery: { enum: ["queue", "steer"] },
          resume: { type: "boolean" },
          mode: { enum: ["gated", "ungated"] },
          delayMs: { type: "integer" },
        },
      },
      output: {
        type: "object",
        required: ["admitted", "reason"],
        additionalProperties: false,
        properties: {
          admitted: { type: "boolean" },
          reason: { type: "string" },
          ownerView: { type: "string" },
          ownerSurface: { type: "string" },
        },
      },
    },
    state: {
      input: {
        type: "object",
        additionalProperties: false,
        properties: {},
      },
      output: {
        type: "object",
        required: ["leases", "pullReads"],
        additionalProperties: false,
        properties: {
          leases: {
            type: "array",
            items: {
              type: "object",
              required: ["sessionID", "view", "surface", "idle", "hasDraft", "until"],
              additionalProperties: false,
              properties: {
                sessionID: { type: "string" },
                view: { type: "string" },
                surface: { type: "string" },
                windowId: { type: "integer" },
                windowFocused: { type: "boolean" },
                idle: { type: "boolean" },
                hasDraft: { type: "boolean" },
                until: { type: "integer" },
              },
            },
          },
          pullReads: { type: "integer" },
        },
      },
    },
  },
  events: {},
});
