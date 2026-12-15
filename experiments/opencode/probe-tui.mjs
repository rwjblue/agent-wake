import assert from "node:assert/strict";
import { spawn } from "node:child_process";
import { existsSync, readFileSync, writeFileSync } from "node:fs";
import path from "node:path";
import { startMockProvider } from "./lib/mock-provider.mjs";
import {
  createProfile,
  ptyHelper,
  resolveOpenCodeBin,
  startServer,
  waitFor,
  waitForSessionIdle,
} from "./lib/harness.mjs";

function spawnTui(profile, baseUrl, opts) {
  const controlFile = path.join(profile.root, `ctrl-${opts.tag}.json`);
  const typeFile = path.join(profile.root, `type-${opts.tag}.json`);
  const ptyLog = path.join(profile.root, `pty-${opts.tag}.raw`);
  const args = [ptyHelper, resolveOpenCodeBin(), "--server", baseUrl];
  if (opts.sessionID) args.push("--session", opts.sessionID);
  args.push(profile.workDir);

  const proc = spawn("python3", args, {
    cwd: profile.workDir,
    env: {
      ...profile.env,
      AW_PROBE_VIEW_TAG: opts.tag,
      AW_PROBE_TUI_CONTROL: controlFile,
      AW_PROBE_POLL_MS: String(opts.pollMs ?? 250),
      AW_PTY_CWD: profile.workDir,
      AW_PTY_LOG: ptyLog,
      AW_PTY_TYPE_FILE: typeFile,
    },
  });
  let stdout = "";
  let stderr = "";
  proc.stdout.on("data", (d) => {
    stdout += d;
  });
  proc.stderr.on("data", (d) => {
    stderr += d;
  });

  return {
    tag: opts.tag,
    controlFile,
    typeFile,
    ptyLog,
    sendControl(cmd) {
      writeFileSync(controlFile, JSON.stringify(cmd));
    },
    typeInPrompt(text) {
      writeFileSync(typeFile, JSON.stringify({ text }));
    },
    readPtyText() {
      if (!existsSync(ptyLog)) return "";
      return readFileSync(ptyLog, "utf8");
    },
    async stop() {
      if (proc.exitCode === null) {
        proc.kill("SIGTERM");
        await new Promise((r) => proc.once("close", r));
      }
      return { stdout: stdout.trim(), stderr: stderr.trim() };
    },
  };
}

const noPtyInput = process.argv.includes("--no-pty-input");
const port = 19600 + Math.floor(Math.random() * 5000);
const provider = await startMockProvider();
const profile = createProfile("aw-oc-tui-", provider.baseURL, {
  permissions: [{ action: "shell", resource: "*", effect: "ask" }],
});
const results = {};

let server;
const liveTuis = [];

try {
  server = await startServer(profile, port, { AW_PROBE_LEASE_MS: "2500" });

  // Create saved Sessions A and B in the same directory and settle both.
  const createdA = await server.api("POST", "/api/session", {
    title: "TUI Session A",
    location: { directory: profile.workDir },
  });
  const createdB = await server.api("POST", "/api/session", {
    title: "TUI Session B",
    location: { directory: profile.workDir },
  });
  const sessionA = createdA.json.data.id;
  const sessionB = createdB.json.data.id;

  await server.api("POST", `/api/session/${sessionA}/prompt`, { text: "Seed A" });
  await waitForSessionIdle(server, sessionA);
  await server.api("POST", `/api/session/${sessionB}/prompt`, { text: "Seed B" });
  await waitForSessionIdle(server, sessionB);

  // --- Test 1: Attach two TUI views to Session A; verify single owner & single wake, Session B untouched. ---
  const view1 = spawnTui(profile, server.baseUrl, { tag: "view1", sessionID: sessionA });
  liveTuis.push(view1);
  await waitFor(
    () => profile.readTrace().some((e) => e.event === "lease.acquired" && e.sessionID === sessionA && String(e.view).startsWith("view1-")),
    12_000,
    80,
    "view1 acquires lease on A",
  );

  const view2 = spawnTui(profile, server.baseUrl, { tag: "view2", sessionID: sessionA });
  liveTuis.push(view2);
  await waitFor(
    () => profile.readTrace().some((e) => e.event === "lease.denied_other_owner" && e.sessionID === sessionA && String(e.requester).startsWith("view2-")),
    12_000,
    80,
    "view2 denied lease while view1 owns A",
  );

  const setupTrace1 = profile.readTrace().find((e) => e.side === "tui" && e.viewTag === "view1" && e.event === "setup");
  results.tuiApiSurface = {
    tabsEnabled: setupTrace1?.tabsEnabled,
    hasDraftApi: setupTrace1?.hasDraftApi,
    uiKeys: setupTrace1?.uiKeys,
    dataSessionKeys: setupTrace1?.dataSessionKeys,
  };

  const markerTwoViews = "TUI_WAKE_TWO_VIEWS_M1";
  const reqsBeforeTwoViews = provider.primaryRequests().length;
  await server.rpc("admin", { op: "enqueue", sessionID: sessionA, marker: markerTwoViews, delivery: "queue" });

  await waitFor(
    () => provider.primaryRequests().slice(reqsBeforeTwoViews).some((r) => r.lastText.includes(markerTwoViews)),
    10_000,
    80,
    "two-view wake reaches provider",
  );
  await waitForSessionIdle(server, sessionA);
  // Allow extra heartbeats from both views to verify no duplicate submission.
  await new Promise((r) => setTimeout(r, 800));

  const twoViewReqs = provider
    .primaryRequests()
    .slice(reqsBeforeTwoViews)
    .filter((r) => r.lastText.includes(markerTwoViews));
  const twoViewSubmits = profile
    .readTrace()
    .filter((e) => e.event === "wake.submitted" && e.marker === markerTwoViews);
  results.twoViewsSingleWake = {
    view1Owned: true,
    view2DeniedWhileView1Active: true,
    providerRequestsWithMarker: twoViewReqs.length,
    serverSubmissions: twoViewSubmits.length,
    submittingView: twoViewSubmits[0]?.view ?? null,
    sessionBTouched: provider.primaryRequests().slice(reqsBeforeTwoViews).some((r) => r.sessionHeader === sessionB),
  };

  // --- Test 2: Switch View 1 away from A to B during async claim; ensure stale claim aborts without waking A. ---
  // Stop view2 first so view1 is the sole owner of A.
  await view2.stop();
  liveTuis.splice(liveTuis.indexOf(view2), 1);

  await server.rpc("admin", { op: "set_claim_delay", delayMs: 999999 });
  const markerSwitch = "TUI_SWITCH_MID_CLAIM_M2";
  const reqsBeforeSwitch = provider.primaryRequests().length;
  await server.rpc("admin", { op: "enqueue", sessionID: sessionA, marker: markerSwitch, delivery: "queue" });

  await waitFor(
    () => profile.readTrace().some((e) => e.event === "claim.started" && e.marker === markerSwitch),
    8_000,
    50,
    "view1 enters gated async claim",
  );

  // Switch View 1 to Session B via real TUI router.navigate!
  view1.sendControl({ op: "navigate", sessionID: sessionB });
  await waitFor(
    () => profile.readTrace().some((e) => e.event === "lease.released" && e.sessionID === sessionA),
    8_000,
    50,
    "view1 releases lease on A upon navigating to B",
  );

  // Release the claim gate and verify the stale in-flight claim aborts without submitting!
  await server.rpc("admin", { op: "release_gate" });
  await waitFor(
    () => profile.readTrace().some((e) => e.event === "claim.aborted_lost_lease" && e.marker === markerSwitch),
    8_000,
    50,
    "in-flight claim aborts after view switch",
  );
  await new Promise((r) => setTimeout(r, 600));
  results.switchDuringAsyncClaim = {
    claimAbortedOnRelease: true,
    providerRequestsForMarker: provider
      .primaryRequests()
      .slice(reqsBeforeSwitch)
      .filter((r) => r.lastText.includes(markerSwitch)).length,
    view1NowOwnsB: profile
      .readTrace()
      .some((e) => e.event === "lease.acquired" && e.sessionID === sessionB && String(e.view).startsWith("view1-")),
  };

  // --- Test 3: Navigate View 1 back to A (so markerSwitch drains cleanly — proving lease loss mid-claim did NOT poison ctx.storage!),
  //     then test Expired Lease Takeover & Stale Generation Rejection BOTH while another lease exists AND after BOTH leases expire (B10). ---
  view1.sendControl({ op: "navigate", sessionID: sessionA });
  await waitFor(
    () => provider.primaryRequests().slice(reqsBeforeSwitch).some((r) => r.lastText.includes(markerSwitch)),
    10_000,
    80,
    "markerSwitch drains once view1 returns to A",
  );
  await waitForSessionIdle(server, sessionA);
  const switchWasPoisoned = profile
    .readTrace()
    .some((e) => e.event === "claim.deduped_storage" && e.marker === markerSwitch);
  results.switchDuringAsyncClaim.storagePoisonedAfterAbortedClaim = switchWasPoisoned;

  // Send a stale-generation heartbeat (gen=0) while view1 holds a higher generation.
  const staleResPromise = waitFor(
    () => profile.readTrace().find((e) => e.event === "control.stale_heartbeat.res"),
    8_000,
    50,
    "stale generation heartbeat response",
  );
  view1.sendControl({ op: "stale_heartbeat", sessionID: sessionA });
  const staleTrace = await staleResPromise;

  // Record view1's active viewID and generation before expiring its lease.
  const lastView1Acquire = profile
    .readTrace()
    .filter((e) => e.event === "lease.acquired" && e.sessionID === sessionA && String(e.view).startsWith("view1-"))
    .at(-1);
  const view1ID = String(lastView1Acquire.view);
  const view1OldGen = Number(lastView1Acquire.generation);

  // Move view1 to home so it does not interfere while we test expiry + takeover + post-both-expiry stale rejection.
  view1.sendControl({ op: "navigate_home" });
  await waitFor(
    () =>
      profile
        .readTrace()
        .some((e) => e.event === "lease.released" && e.sessionID === sessionA && e.view === view1ID && e.generation === view1OldGen),
    8_000,
    50,
    "view1 releases lease on A by navigating home",
  );

  // Acquire with view-A (gen 1), force-expire it, let view-B (gen 1) take over, confirm view-A cannot renew while view-B holds it,
  // then expire view-B as well so ZERO active leases exist and confirm BOTH view-A (gen 1) and view-B (gen 1) are STILL rejected as stale_generation!
  const acquireA = await server.rpc("heartbeat", {
    sessionID: sessionA,
    view: "view-expiry-a",
    generation: 1,
    idle: true,
    leave: false,
  });
  assert.equal(acquireA.json?.output?.owned, true);
  await server.rpc("admin", { op: "expire_lease", sessionID: sessionA });

  const takeoverB = await server.rpc("heartbeat", {
    sessionID: sessionA,
    view: "view-expiry-b",
    generation: 1,
    idle: true,
    leave: false,
  });
  assert.equal(takeoverB.json?.output?.owned, true);

  const staleAWhileBOwns = await server.rpc("heartbeat", {
    sessionID: sessionA,
    view: "view-expiry-a",
    generation: 1,
    idle: true,
    leave: false,
  });

  // Now expire view-B too so ZERO leases exist in views, then replay stale heartbeats from BOTH expired owners.
  await server.rpc("admin", { op: "expire_lease", sessionID: sessionA });
  const staleAAfterBothExpired = await server.rpc("heartbeat", {
    sessionID: sessionA,
    view: "view-expiry-a",
    generation: 1,
    idle: true,
    leave: false,
  });
  const staleBAfterBothExpired = await server.rpc("heartbeat", {
    sessionID: sessionA,
    view: "view-expiry-b",
    generation: 1,
    idle: true,
    leave: false,
  });
  const staleView1AfterLeave = await server.rpc("heartbeat", {
    sessionID: sessionA,
    view: view1ID,
    generation: view1OldGen,
    idle: true,
    leave: false,
  });

  results.expiredAndStaleOwnership = {
    staleGenerationRejectedWhileActive: staleTrace?.res?.reason === "stale_generation",
    takeoverAfterExpiryOwned: takeoverB.json?.output?.owned === true,
    takeoverBumpedOwnerEpoch: (takeoverB.json?.output?.ownerEpoch ?? 0) > (acquireA.json?.output?.ownerEpoch ?? 0),
    oldOwnerRejectedWhileNewOwnerHolds:
      staleAWhileBOwns.json?.output?.owned === false && staleAWhileBOwns.json?.output?.reason === "stale_generation",
    staleOwnerARejectedAfterBothExpired:
      staleAAfterBothExpired.json?.output?.owned === false && staleAAfterBothExpired.json?.output?.reason === "stale_generation",
    staleOwnerBRejectedAfterBothExpired:
      staleBAfterBothExpired.json?.output?.owned === false && staleBAfterBothExpired.json?.output?.reason === "stale_generation",
    staleLeftView1RejectedWithNoActiveLease:
      staleView1AfterLeave.json?.output?.owned === false && staleView1AfterLeave.json?.output?.reason === "stale_generation",
  };

  // Navigate view1 back to Session A (increments generation cleanly).
  view1.sendControl({ op: "navigate", sessionID: sessionA });
  await waitFor(
    () => {
      const acq = profile
        .readTrace()
        .filter((e) => e.event === "lease.acquired" && e.sessionID === sessionA && e.view === view1ID);
      const last = acq.at(-1);
      return last && Number(last.generation) > view1OldGen;
    },
    8_000,
    80,
    "view1 re-acquires lease on A with bumped generation",
  );

  // --- Test 4: User draft in prompt textarea during synthetic wake (B19: fixture input explicitly separated from wake transport) ---
  if (noPtyInput) {
    results.draftDuringWake = {
      skippedByFlag: "--no-pty-input",
      wakeTransportUsesKeystrokes: false,
      tuiPluginCanDetectDraft: Boolean(setupTrace1?.hasDraftApi),
      note: "Skipped PTY human-draft simulation to run in strict zero-PTY-input mode.",
    };
  } else {
    const draftString = "USER_UNSUBMITTED_DRAFT_999";
    // Fixture setup ONLY: write to PTY stdin to simulate a human typing a draft (wake transport never uses keystrokes).
    view1.typeInPrompt(draftString);
    await new Promise((r) => setTimeout(r, 600));

    const markerDuringDraft = "TUI_WAKE_DURING_DRAFT_M3";
    const reqsBeforeDraftWake = provider.primaryRequests().length;
    await server.rpc("admin", { op: "enqueue", sessionID: sessionA, marker: markerDuringDraft, delivery: "queue" });
    await waitFor(
      () => provider.primaryRequests().slice(reqsBeforeDraftWake).some((r) => r.lastText.includes(markerDuringDraft)),
      10_000,
      80,
      "wake during draft reaches provider",
    );
    await waitForSessionIdle(server, sessionA);
    await new Promise((r) => setTimeout(r, 500));

    // Fixture check ONLY: press Enter in PTY to verify the simulated human draft survived intact after the API wake.
    const reqsBeforeDraftSubmit = provider.primaryRequests().length;
    view1.typeInPrompt("\r");
    const draftSentReq = await waitFor(
      () => provider.primaryRequests().slice(reqsBeforeDraftSubmit).find((r) => r.lastText.includes(draftString)),
      8_000,
      80,
      "draft text submitted intact after wake",
    ).catch(() => null);
    if (draftSentReq) await waitForSessionIdle(server, sessionA);

    results.draftDuringWake = {
      fixtureInputMethod: "pty_keystroke_human_simulation_only",
      wakeTransportUsesKeystrokes: false,
      tuiPluginCanDetectDraft: Boolean(setupTrace1?.hasDraftApi),
      wakeFiredWhileDraftTyped: provider.primaryRequests().slice(reqsBeforeDraftWake).some((r) => r.lastText.includes(markerDuringDraft)),
      draftPreservedInPromptEditor: Boolean(draftSentReq),
    };
  }

  // --- Test 5: Pending approval (permission ask) gates wake + User Interruption/Stop fence survives permission resync (B10) ---
  provider.setMode("shell_tool_once");
  await server.api("POST", `/api/session/${sessionA}/prompt`, { text: "Run a shell command requiring approval" });
  const pendingPerm = await waitFor(
    async () => {
      const r = await server.api("GET", `/api/session/${sessionA}/permission`);
      return r.json?.data?.length > 0 ? r.json.data[0] : false;
    },
    10_000,
    80,
    "pending shell permission created",
  );

  const markerDuringPerm = "TUI_WAKE_DURING_PERM_M4";
  const reqsBeforePermWake = provider.primaryRequests().length;
  await server.rpc("admin", { op: "enqueue", sessionID: sessionA, marker: markerDuringPerm, delivery: "queue" });

  await waitFor(
    () => profile.readTrace().some((e) => e.event === "wake.deferred_not_idle" && e.hasPendingPermissions === true),
    8_000,
    80,
    "TUI defers wake while permission pending",
  );
  await new Promise((r) => setTimeout(r, 600));
  const reqsDuringPerm = provider.primaryRequests().slice(reqsBeforePermWake).filter((r) => r.lastText.includes(markerDuringPerm)).length;

  // Interrupt/Stop the session while waiting on permission.
  await server.api("POST", `/api/session/${sessionA}/interrupt`, {});
  await waitFor(
    () => profile.readTrace().some((e) => e.event === "tui.event.interrupted" && e.sessionID === sessionA),
    8_000,
    80,
    "TUI receives session.execution.interrupted",
  );
  const interruptedSession = await waitForSessionIdle(server, sessionA);

  // Check whether server cleared the permission while TUI's Solid store kept a stale entry (upstream v2.5.1 bug).
  const serverPermsAfterInterrupt = (await server.api("GET", `/api/session/${sessionA}/permission`)).json.data;
  await new Promise((r) => setTimeout(r, 600));
  const lastHbAfterInterrupt = profile
    .readTrace()
    .filter((e) => e.side === "tui" && e.event === "heartbeat" && e.sessionID === sessionA)
    .at(-1);
  const tuiPermissionCacheStaleAfterInterrupt =
    serverPermsAfterInterrupt.length === 0 && lastHbAfterInterrupt?.state?.hasPendingPermissions === true;

  // Apply the permission-cache resync workaround and confirm:
  // (a) the stale TUI permission cache clears to false, AND
  // (b) resync ALONE does NOT clear the user Stop fence or auto-drain the deferred wake!
  view1.sendControl({ op: "resync_permissions", sessionID: sessionA });
  await waitFor(
    () => {
      const hbs = profile.readTrace().filter((e) => e.side === "tui" && e.event === "heartbeat" && e.sessionID === sessionA);
      const last = hbs.at(-1);
      return last && last.state?.hasPendingPermissions === false && last.state?.stoppedByUser === true;
    },
    8_000,
    80,
    "permission resync clears stale TUI permission cache while preserving Stop fence",
  );
  await new Promise((r) => setTimeout(r, 800));
  const wokeDuringStopAfterResync = provider
    .primaryRequests()
    .slice(reqsBeforePermWake)
    .some((r) => r.lastText.includes(markerDuringPerm));
  assert.equal(wokeDuringStopAfterResync, false, "permission resync must NOT drain deferred wake without explicit human restart");

  // Only an explicit human user turn clears the Stop fence and allows subsequent wakes to proceed.
  const preHumanIdle = interruptedSession.time.idle;
  await server.api("POST", `/api/session/${sessionA}/prompt`, { text: "Explicit human restart after Stop" });
  await waitForSessionIdle(server, sessionA, preHumanIdle);
  await waitFor(
    () => provider.primaryRequests().slice(reqsBeforePermWake).some((r) => r.lastText.includes(markerDuringPerm)),
    10_000,
    80,
    "deferred event drains only after explicit human turn clears Stop fence",
  );
  await waitForSessionIdle(server, sessionA);

  results.pendingApprovalAndCancellation = {
    permissionRequestID: pendingPerm.id,
    wakeDeferredWhilePermissionPending: reqsDuringPerm === 0,
    tuiObservedPermissionPending: true,
    tuiObservedInterruptEvent: true,
    outcomeAfterInterrupt: interruptedSession.outcome ?? null,
    serverPermsAfterInterrupt: serverPermsAfterInterrupt.length,
    tuiPermissionCacheStaleAfterInterrupt,
    permissionCacheClearedByResync: true,
    wokeAfterResyncWithoutHumanRestart: wokeDuringStopAfterResync,
    wokeAfterExplicitHumanRestart: true,
  };

  // --- Test 6: Server restart & TUI Reconnect ---
  const connectEventsBefore = profile.readTrace().filter((e) => e.event === "tui.event.server.connected").length;
  await server.stop();
  await new Promise((r) => setTimeout(r, 400));
  server = await startServer(profile, port, { AW_PROBE_LEASE_MS: "2500" });

  await waitFor(
    () => profile.readTrace().filter((e) => e.event === "tui.event.server.connected").length > connectEventsBefore,
    15_000,
    100,
    "TUI reconnects and emits server.connected",
  );
  await waitFor(
    () => {
      const idx = profile.readTrace().findLastIndex((e) => e.event === "tui.event.server.connected");
      return profile.readTrace().slice(idx).some((e) => e.event === "lease.acquired" && e.sessionID === sessionA);
    },
    10_000,
    80,
    "view1 re-acquires lease after server reconnect",
  );

  // Re-enqueue M1 after restart to verify SQLite-backed ctx.storage deduplicates across server restarts.
  const reqsBeforeRestartDedup = provider.primaryRequests().length;
  await server.rpc("admin", { op: "enqueue", sessionID: sessionA, marker: markerTwoViews, delivery: "queue" });
  await waitFor(
    () => profile.readTrace().some((e) => e.event === "claim.deduped_storage" && e.marker === markerTwoViews),
    8_000,
    80,
    "replayed M1 deduplicated by ctx.storage after restart",
  );
  const restartDedupReqs = provider
    .primaryRequests()
    .slice(reqsBeforeRestartDedup)
    .filter((r) => r.lastText.includes(markerTwoViews)).length;

  const markerPostReconnect = "TUI_POST_RECONNECT_M5";
  const reqsBeforeReconnectWake = provider.primaryRequests().length;
  await server.rpc("admin", { op: "enqueue", sessionID: sessionA, marker: markerPostReconnect, delivery: "queue" });
  await waitFor(
    () => provider.primaryRequests().slice(reqsBeforeReconnectWake).some((r) => r.lastText.includes(markerPostReconnect)),
    10_000,
    80,
    "wake succeeds after TUI reconnect",
  );
  await waitForSessionIdle(server, sessionA);
  results.reconnect = {
    sawServerConnectedEvent: true,
    storageDedupSurvivedRestart: restartDedupReqs === 0,
    reacquiredLeaseAndWokeAfterReconnect: true,
  };

  // --- Test 7: Detach all TUI views while server remains alive (unattended live server vs visible open chat) ---
  await view1.stop();
  liveTuis.splice(liveTuis.indexOf(view1), 1);

  // Wait past lease TTL (2.5s) to be certain no stale lease survives even if exit skipped release.
  await new Promise((r) => setTimeout(r, 3_000));

  const markerUnattended = "UNATTENDED_SERVER_NO_VIEW_M6";
  const reqsBeforeUnattended = provider.primaryRequests().length;
  await server.rpc("admin", { op: "enqueue", sessionID: sessionA, marker: markerUnattended, delivery: "queue" });
  await new Promise((r) => setTimeout(r, 1_200));
  const unattendedPluginReqs = provider
    .primaryRequests()
    .slice(reqsBeforeUnattended)
    .filter((r) => r.lastText.includes(markerUnattended)).length;

  // Contrast: calling POST /api/session/:id/synthetic directly on the unattended server DOES run a server turn with 0 TUI views.
  const directMarker = "DIRECT_API_UNATTENDED_M7";
  const directRes = await server.api("POST", `/api/session/${sessionA}/synthetic`, {
    text: `Direct API call with zero TUI attached: ${directMarker}`,
    delivery: "queue",
    resume: true,
  });
  assert.equal(directRes.status, 200);
  await waitFor(
    () => provider.primaryRequests().slice(reqsBeforeUnattended).some((r) => r.lastText.includes(directMarker)),
    10_000,
    80,
    "direct server API runs turn without TUI",
  );
  await waitForSessionIdle(server, sessionA);

  results.unattendedServerDistinction = {
    pluginWokeWithoutTuiView: unattendedPluginReqs > 0,
    directServerApiRunsWithoutTui: true,
  };

  console.log(JSON.stringify(results, null, 2));
} catch (err) {
  console.error("=== PARTIAL RESULTS ===");
  console.error(JSON.stringify(results, null, 2));
  console.error("=== LAST 30 TRACE EVENTS ===");
  console.error(JSON.stringify(profile.readTrace().slice(-30), null, 2));
  throw err;
} finally {
  for (const tui of liveTuis) await tui.stop();
  if (server) await server.stop();
  await provider.close();
  profile.cleanup();
}
