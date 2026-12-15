import { writeFileSync } from "node:fs";
import { join } from "node:path";
import {
  createAgentSession,
  DefaultResourceLoader,
  SessionManager,
  SettingsManager,
} from "@earendil-works/pi-coding-agent";
import { createWakeProbeExtension } from "./wake-extension.mjs";

const {
  AGENT_DIR,
  SESSION_FILE,
  WORK_DIR,
  AGENT_WAKE_STATE_DIR,
  AGENT_WAKE_TRACE_FILE,
} = process.env;

const wake = createWakeProbeExtension({
  stateDir: AGENT_WAKE_STATE_DIR,
  traceFile: AGENT_WAKE_TRACE_FILE,
  pollMs: 25,
  crashBeforeConfirm: true,
  bindOnSessionStart: true,
});

const loader = new DefaultResourceLoader({
  cwd: WORK_DIR,
  agentDir: AGENT_DIR,
  settingsManager: SettingsManager.inMemory(),
  extensionFactories: [wake.factory],
  noExtensions: true,
  noSkills: true,
  noPromptTemplates: true,
  noThemes: true,
  noContextFiles: true,
});
await loader.reload();

const { session } = await createAgentSession({
  cwd: WORK_DIR,
  agentDir: AGENT_DIR,
  sessionManager: SessionManager.open(SESSION_FILE),
  settingsManager: SettingsManager.inMemory(),
  resourceLoader: loader,
});

await session.bindExtensions({
  mode: "tui",
  uiContext: {
    select: async () => undefined,
    confirm: async () => false,
    input: async () => undefined,
    editor: async () => undefined,
    notify: () => {},
    onTerminalInput: () => () => {},
    setStatus: () => {},
    setWorkingMessage: () => {},
    setHiddenThinkingLabel: () => {},
    setWidget: () => {},
    setFooter: () => {},
    setHeader: () => {},
    setTitle: () => {},
    custom: async () => undefined,
    pasteToEditor: () => {},
    setEditorText: () => {},
    getEditorText: () => "",
    setEditorComponent: () => {},
    get theme() {
      return undefined;
    },
    getAllThemes: () => [],
    getTheme: () => undefined,
    setTheme: () => ({ success: false, error: "noop" }),
    getToolsExpanded: () => false,
    setToolsExpanded: () => {},
  },
});

// Signal parent that baseline is established.
writeFileSync(join(AGENT_WAKE_STATE_DIR, "crash-worker.ready"), "ready\n");

// Keep alive until SIGKILL fires inside before_agent_start.
await new Promise((resolve) => setTimeout(resolve, 10_000));
session.dispose();
