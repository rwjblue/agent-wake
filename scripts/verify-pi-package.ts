import assert from "node:assert/strict";
import { execFileSync } from "node:child_process";
import { mkdirSync, mkdtempSync, readFileSync, realpathSync, rmSync } from "node:fs";
import { tmpdir } from "node:os";
import { join, resolve } from "node:path";

const root = resolve(import.meta.dirname, "..");
const pkg = JSON.parse(readFileSync(resolve(root, "packages/pi/package.json"), "utf8")) as {
  name: string;
  version: string;
  pi: { extensions: string[]; skills: string[]; changelogPath: string };
};

const distDir = resolve(root, "dist");
mkdirSync(distDir, { recursive: true });
execFileSync("npm", ["pack", "--workspace", "packages/pi", "--pack-destination", distDir], {
  cwd: root,
  stdio: "inherit",
});

const tarballName = `${pkg.name.replace(/^@/, "").replace("/", "-")}-${pkg.version}.tgz`;
const tarballPath = join(distDir, tarballName);
const scratch = mkdtempSync(join(tmpdir(), "agent-wake-pi-pack-"));

try {
  execFileSync(
    "npm",
    ["install", "--offline", "--legacy-peer-deps", "--ignore-scripts", "--no-audit", "--no-fund", tarballPath],
    { cwd: scratch, stdio: "inherit" },
  );

  const installed = realpathSync(join(scratch, "node_modules", pkg.name));
  const installedPkg = JSON.parse(readFileSync(join(installed, "package.json"), "utf8")) as typeof pkg;
  assert.equal(
    readFileSync(join(installed, installedPkg.pi.changelogPath), "utf8"),
    readFileSync(resolve(root, "packages/pi/CHANGELOG.md"), "utf8"),
    "Packed Pi changelog must match packages/pi/CHANGELOG.md",
  );

  const installedSkill = readFileSync(
    join(installed, "dist/skills/agent-wake/SKILL.md"),
    "utf8",
  );
  for (const toolName of [
    "agent_wake_schedule",
    "agent_wake_timers",
    "agent_wake_cancel",
    "agent_wake_inbox",
    "agent_wake_ack",
  ]) {
    assert.ok(
      installedSkill.includes(toolName),
      `Packed Pi skill must document native tool ${toolName}`,
    );
  }
  for (const mcpOnlyName of [
    "agent_wake_inbox_snapshot",
    "agent_wake_inbox_list",
    "agent_wake_timers_schedule",
  ]) {
    assert.ok(
      !installedSkill.includes(mcpOnlyName),
      `Packed Pi skill must not direct agents to unregistered MCP tool ${mcpOnlyName}`,
    );
  }

  const piBin = resolve(root, "node_modules/.bin/pi");
  const output = execFileSync(
    process.execPath,
    [piBin, "--mode", "rpc", "--no-session", "-e", installed],
    {
      cwd: scratch,
      env: {
        ...process.env,
        HOME: scratch,
        PI_CODING_AGENT_DIR: join(scratch, "agent"),
        PI_OFFLINE: "1",
      },
      input: '{"type":"get_commands"}\n',
      encoding: "utf8",
      timeout: 30_000,
    },
  );

  const response = output
    .trim()
    .split("\n")
    .filter(Boolean)
    .map((line) => JSON.parse(line) as { type?: string; command?: string; success?: boolean; data?: { commands?: Array<{ name: string; source: string; sourceInfo: { path: string } }> } })
    .find((item) => item.type === "response" && item.command === "get_commands" && item.success);

  const commands = response?.data?.commands ?? [];
  for (const [name, source] of [
    ["agent-wake", "extension"],
    ["skill:agent-wake", "skill"],
  ] as const) {
    assert.ok(
      commands.some(
        (item) =>
          item.name === name &&
          item.source === source &&
          item.sourceInfo.path.startsWith(`${installed}/`),
      ),
      `Expected installed Pi package to load ${name} (${source}); got: ${JSON.stringify(commands)}`,
    );
  }
  console.log("Verified packed @rwjblue/pi-agent-wake loads extension and skill in Pi.");
} finally {
  rmSync(scratch, { recursive: true, force: true });
}
