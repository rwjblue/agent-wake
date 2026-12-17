import { execFileSync } from "node:child_process";
import { cpSync, rmSync } from "node:fs";
import { resolve } from "node:path";

const root = resolve(import.meta.dirname, "..");
const out = resolve(root, "packages/pi/dist");
const tscBin = resolve(root, "node_modules/.bin/tsc");

rmSync(out, { recursive: true, force: true });
execFileSync(tscBin, ["-p", "tsconfig.pack.json", "--outDir", out], {
  cwd: root,
  stdio: "inherit",
});
cpSync(resolve(root, "packages/pi/skills"), resolve(out, "skills"), { recursive: true });
cpSync(resolve(root, "packages/pi/CHANGELOG.md"), resolve(out, "CHANGELOG.md"));
