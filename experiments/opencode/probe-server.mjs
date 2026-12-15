import assert from "node:assert/strict";
import { spawn } from "node:child_process";
import { createHash } from "node:crypto";
import { startMockProvider } from "./lib/mock-provider.mjs";
import { createProfile, resolveOpenCodeBin, startServer, waitFor, waitForSessionIdle } from "./lib/harness.mjs";

const port = 19100 + Math.floor(Math.random() * 5000);
const provider = await startMockProvider();
const profile = createProfile("aw-oc-server-", provider.baseURL);
const results = {};

let server;
try {
  server = await startServer(profile, port);

  // 1. Create saved Sessions A and B in the same directory and settle both.
  const createdA = await server.api("POST", "/api/session", {
    title: "Session A",
    location: { directory: profile.workDir },
    metadata: { customTag: "origin-A" },
  });
  const createdB = await server.api("POST", "/api/session", {
    title: "Session B",
    location: { directory: profile.workDir },
    metadata: { customTag: "origin-B" },
  });
  assert.equal(createdA.status, 200);
  assert.equal(createdB.status, 200);
  const sessionA = createdA.json.data.id;
  const sessionB = createdB.json.data.id;

  await server.api("POST", `/api/session/${sessionA}/prompt`, { text: "Initial turn for A" });
  const settledA = await waitForSessionIdle(server, sessionA);
  await server.api("POST", `/api/session/${sessionB}/prompt`, { text: "Initial turn for B" });
  const settledB = await waitForSessionIdle(server, sessionB);

  const dirQ = encodeURIComponent(profile.workDir);
  const plugins = await server.api("GET", `/api/plugin?directory=${dirQ}`);
  const pluginList = Array.isArray(plugins.json?.data) ? plugins.json.data : [];
  const probePlugin = pluginList.find(
    (p) => p.id === "aw-probe" || (p.source?.type === "local" && String(p.source.path).includes("experiments/opencode/plugin")),
  );
  results.serverPlugin = {
    id: probePlugin?.id ?? null,
    status: probePlugin?.state?.status ?? null,
    features: probePlugin?.features ?? null,
  };

  const reqCountBeforeWake = provider.primaryRequests().length;
  const msgsBBefore = (await server.api("GET", `/api/session/${sessionB}/message`)).json.data.length;

  // 2. Target Session A with an attributed, queued synthetic message from outside the client.
  const marker1 = "WAKE_MARKER_SERVER_A1";
  const wakeID1 = `msg_${createHash("sha256").update(marker1).digest("hex").slice(0, 24)}`;
  const synthRes = await server.api("POST", `/api/session/${sessionA}/synthetic`, {
    id: wakeID1,
    text: `[External wake] Event arrived. Marker: ${marker1}`,
    description: "Agent Wake Probe",
    metadata: { source: "agent-wake-probe", marker: marker1 },
    delivery: "queue",
    resume: true,
  });
  assert.equal(synthRes.status, 200);
  const afterWakeA = await waitForSessionIdle(server, sessionA, settledA.time.idle);

  const msgsA = (await server.api("GET", `/api/session/${sessionA}/message`)).json.data;
  const msgsB = (await server.api("GET", `/api/session/${sessionB}/message`)).json.data;
  const synthMsgA = msgsA.find((m) => m.id === wakeID1);
  const providerReqA = provider
    .primaryRequests()
    .slice(reqCountBeforeWake)
    .find((r) => r.sessionHeader === sessionA && r.lastText.includes(marker1));
  const providerReqB = provider.primaryRequests().slice(reqCountBeforeWake).filter((r) => r.sessionHeader === sessionB);

  assert.ok(synthMsgA, "Synthetic message stored in Session A transcript");
  assert.equal(synthMsgA.type, "synthetic");
  assert.equal(synthMsgA.description, "Agent Wake Probe");
  assert.equal(synthMsgA.metadata?.marker, marker1);
  assert.ok(providerReqA, "Mock provider received wake request for Session A");
  assert.equal(providerReqA.lastRole, "user", "Synthetic message is lowered to role=user for LLM");
  assert.equal(msgsB.length, msgsBBefore, "Session B message list untouched");
  assert.equal(providerReqB.length, 0, "Session B received zero provider requests");

  results.isolationAndAttribution = {
    sessionA,
    sessionB,
    storedType: synthMsgA.type,
    storedDescription: synthMsgA.description,
    providerRole: providerReqA.lastRole,
    providerHeaderMatchesA: providerReqA.sessionHeader === sessionA,
    pullToolAdvertisedToModel: providerReqA.toolNames.includes("aw_probe_inbox"),
    sessionBUntouched: msgsB.length === msgsBBefore && providerReqB.length === 0,
  };

  // 3. Idempotency & conflict on deterministic message ID.
  const replaySame = await server.api("POST", `/api/session/${sessionA}/synthetic`, {
    id: wakeID1,
    text: `[External wake] Event arrived. Marker: ${marker1}`,
    description: "Agent Wake Probe",
    metadata: { source: "agent-wake-probe", marker: marker1 },
    delivery: "queue",
    resume: true,
  });
  const conflictCrossSession = await server.api("POST", `/api/session/${sessionB}/synthetic`, {
    id: wakeID1,
    text: "Cross-session collision",
    delivery: "queue",
    resume: true,
  });
  results.idempotencyAndConflict = {
    sameSessionReplayStatus: replaySame.status,
    crossSessionConflictStatus: conflictCrossSession.status,
    crossSessionErrorTag: conflictCrossSession.json?._tag ?? null,
  };

  // 4. Next-turn context (resume: false): test BOTH delivery:"queue" and delivery:"steer"
  //    counting exact primary provider requests, checking whether both markers appear in the same request,
  //    and verifying clean idle boundaries (B9).
  async function probeResumeFalseMode(deliveryMode, synthMarker, userMarker, prevIdleMs) {
    const preInbox = (await server.api("GET", `/api/session/${sessionA}/inbox`)).json.data;
    assert.equal(preInbox.length, 0, `${deliveryMode}: inbox must be empty at clean idle boundary before parking`);

    const reqCountBeforePark = provider.primaryRequests().length;
    const parkRes = await server.api("POST", `/api/session/${sessionA}/synthetic`, {
      text: `[Next-turn context (${deliveryMode})] Marker: ${synthMarker}`,
      description: `Passive context (${deliveryMode})`,
      metadata: { source: "agent-wake-probe", marker: synthMarker, mode: deliveryMode },
      delivery: deliveryMode,
      resume: false,
    });
    assert.equal(parkRes.status, 200);
    await new Promise((r) => setTimeout(r, 500));
    const inboxWhileParked = (await server.api("GET", `/api/session/${sessionA}/inbox`)).json.data;
    const providerCountWhileParked = provider.primaryRequests().length;
    assert.equal(providerCountWhileParked, reqCountBeforePark, `${deliveryMode}+resume:false must not start a turn while parked`);
    assert.ok(inboxWhileParked.some((i) => i.id === parkRes.json.data.id));

    // Send a normal user prompt and wait for all resulting work (including any extra chained turn) to settle.
    const reqCountBeforeUser = provider.primaryRequests().length;
    await server.api("POST", `/api/session/${sessionA}/prompt`, {
      text: `User follow-up (${deliveryMode}): ${userMarker}`,
    });
    let settled = await waitForSessionIdle(server, sessionA, prevIdleMs);
    // Allow a drain window to catch any extra chained turn promoted at the idle boundary.
    await new Promise((r) => setTimeout(r, 800));
    settled = await waitForSessionIdle(server, sessionA);
    const postInbox = (await server.api("GET", `/api/session/${sessionA}/inbox`)).json.data;

    const primaryReqs = provider
      .primaryRequests()
      .slice(reqCountBeforeUser)
      .filter((r) => r.sessionHeader === sessionA);

    const requestSummaries = primaryReqs.map((r) => {
      const synthMsg = r.allMessages.find((m) => m.text.includes(synthMarker));
      const userMsg = r.allMessages.find((m) => m.text.includes(userMarker));
      return {
        hasSynthMarker: Boolean(synthMsg),
        synthProviderRole: synthMsg?.role ?? null,
        hasUserMarker: Boolean(userMsg),
        userProviderRole: userMsg?.role ?? null,
        bothMarkersInSameRequest: Boolean(synthMsg && userMsg),
      };
    });

    const transcriptMsgs = (await server.api("GET", `/api/session/${sessionA}/message`)).json.data;
    const storedSynth = transcriptMsgs.find((m) => m.id === parkRes.json.data.id);

    return {
      settled,
      report: {
        delivery: deliveryMode,
        acceptedStatus: parkRes.status,
        stayedIdleWhileParked: providerCountWhileParked === reqCountBeforePark,
        primaryRequestsAfterUserPrompt: primaryReqs.length,
        firstRequestHadBothMarkers: requestSummaries[0]?.bothMarkersInSameRequest ?? false,
        triggeredExtraTurn: primaryReqs.length > 1,
        requestSummaries,
        storedTranscriptType: storedSynth?.type ?? null,
        storedTranscriptDescription: storedSynth?.description ?? null,
        cleanIdleBoundaryAfterSettlement: postInbox.length === 0 && settled.time.idle >= (settled.time.busy ?? 0),
      },
    };
  }

  const queueNoResume = await probeResumeFalseMode(
    "queue",
    "NEXT_TURN_QUEUE_MARKER_A2Q",
    "USER_FOLLOWUP_QUEUE_U2Q",
    afterWakeA.time.idle,
  );
  const steerNoResume = await probeResumeFalseMode(
    "steer",
    "NEXT_TURN_STEER_MARKER_A2S",
    "USER_FOLLOWUP_STEER_U2S",
    queueNoResume.settled.time.idle,
  );

  results.nextTurnContextModes = {
    queueResumeFalse: queueNoResume.report,
    steerResumeFalse: steerNoResume.report,
  };

  // 5. delivery: "queue" vs "steer" while session is busy (hold turn 1 open at provider).
  provider.setMode("hold");
  const reqBeforeBusy = provider.primaryRequests().length;
  await server.api("POST", `/api/session/${sessionA}/prompt`, { text: "Busy turn 1" });
  await waitFor(() => provider.primaryRequests().length > reqBeforeBusy, 5_000, 30, "busy turn 1 hits provider");

  const markerQueued = "QUEUED_DURING_BUSY_A3";
  const queuedRes = await server.api("POST", `/api/session/${sessionA}/synthetic`, {
    text: `Queued while busy: ${markerQueued}`,
    description: "Queued wake",
    metadata: { source: "agent-wake-probe", marker: markerQueued },
    delivery: "queue",
    resume: true,
  });
  assert.equal(queuedRes.status, 200);
  const inboxDuringBusy = (await server.api("GET", `/api/session/${sessionA}/inbox`)).json.data;
  const queuedItemDuringBusy = inboxDuringBusy.find((i) => i.id === queuedRes.json.data.id);
  assert.equal(queuedItemDuringBusy?.delivery, "queue");

  // Release turn 1; queued synthetic item must drain AFTER turn 1 completes as its own turn.
  provider.setMode("ok");
  provider.releaseHold();
  const afterQueuedTurn = await waitFor(
    async () => {
      const pReqs = provider.primaryRequests().slice(reqBeforeBusy);
      const sawQueued = pReqs.some((r) => r.lastText.includes(markerQueued));
      if (!sawQueued) return false;
      const s = await server.api("GET", `/api/session/${sessionA}`);
      return s.json.data.time.idle >= s.json.data.time.busy ? s.json.data : false;
    },
    10_000,
    50,
    "queued wake drains after busy turn",
  );
  const busyTurnReqs = provider.primaryRequests().slice(reqBeforeBusy).filter((r) => r.sessionHeader === sessionA);
  results.queueDuringBusy = {
    parkedInInboxDuringBusy: Boolean(queuedItemDuringBusy),
    deliveryRecorded: queuedItemDuringBusy?.delivery ?? null,
    distinctTurnsAfterRelease: busyTurnReqs.length,
    firstTurnHadQueuedMarker: busyTurnReqs[0]?.lastText.includes(markerQueued) ?? false,
    secondTurnHadQueuedMarker: busyTurnReqs[1]?.lastText.includes(markerQueued) ?? false,
  };

  // 6. Accepted != Started: Staged revert accepts synthetic (200 OK) without starting a turn.
  const firstUserMsg = msgsA.find((m) => m.type === "user");
  const stageRes = await server.api("POST", `/api/session/${sessionA}/revert/stage`, {
    messageID: firstUserMsg.id,
    files: false,
  });
  assert.equal(stageRes.status, 200);
  const reqBeforeRevertSynth = provider.primaryRequests().length;
  const revertSynthRes = await server.api("POST", `/api/session/${sessionA}/synthetic`, {
    text: "Synthetic while revert staged",
    delivery: "queue",
    resume: true,
  });
  assert.equal(revertSynthRes.status, 200);
  await new Promise((r) => setTimeout(r, 500));
  const reqAfterRevertSynth = provider.primaryRequests().length;
  const revertInbox = (await server.api("GET", `/api/session/${sessionA}/inbox`)).json.data;
  // Cancel the parked item and clear revert so session A is clean again.
  await server.api("DELETE", `/api/session/${sessionA}/inbox/${revertSynthRes.json.data.id}`);
  await server.api("DELETE", `/api/session/${sessionA}/revert`);
  results.stagedRevertAcceptedNotStarted = {
    syntheticStatus: revertSynthRes.status,
    parkedInInbox: revertInbox.some((i) => i.id === revertSynthRes.json.data.id),
    providerRequestsStarted: reqAfterRevertSynth - reqBeforeRevertSynth,
  };

  // 7. Host confirmation trace check (enqueued -> execution.started -> inbox.delivered -> hook.context -> hook.model.request -> hook.http.request).
  const trace = profile.readTrace();
  const wakeTraceEvents = trace
    .filter((e) => e.sessionID === sessionA)
    .map((e) => ({ event: e.event, kind: e.kind, inboxID: e.inboxID, wakeMessages: e.wakeMessages }));
  results.hostConfirmationObserved = {
    sawEnqueued: wakeTraceEvents.some((e) => e.event === "bus.session.inbox.enqueued" && e.inboxID === wakeID1),
    sawExecutionStarted: wakeTraceEvents.some((e) => e.event === "bus.session.execution.started"),
    sawDelivered: wakeTraceEvents.some((e) => e.event === "bus.session.inbox.delivered" && e.inboxID === wakeID1),
    sawContextHookWithWakeID: wakeTraceEvents.some(
      (e) => e.event === "hook.context" && Array.isArray(e.wakeMessages) && e.wakeMessages.some((m) => m.id === wakeID1),
    ),
    sawPrimaryModelRequestHook: wakeTraceEvents.some((e) => e.event === "hook.model.request" && e.kind === "primary"),
    sawPrimaryHttpRequestHook: wakeTraceEvents.some((e) => e.event === "hook.http.request" && e.kind === "primary"),
    sawTitleHttpRequestHook: wakeTraceEvents.some((e) => e.event === "hook.http.request" && e.kind === "title"),
  };

  // 8. time.viewed watermark check: setting view persists even with zero TUI connected.
  const latestA = (await server.api("GET", `/api/session/${sessionA}`)).json.data;
  const viewRes = await server.api("POST", `/api/session/${sessionA}/view`, { idle: latestA.time.idle });
  assert.equal(viewRes.status, 204);
  const viewedA = (await server.api("GET", `/api/session/${sessionA}`)).json.data;
  results.timeViewedWatermark = {
    idle: viewedA.time.idle,
    viewed: viewedA.time.viewed,
    persistsWithNoLiveTui: viewedA.time.viewed === viewedA.time.idle,
  };

  // 9. Session identity across Fork (new ID, parentID null, fork pointer, metadata copied!) and Server Restart.
  const forkRes = await server.api("POST", `/api/session/${sessionA}/fork`, {});
  assert.equal(forkRes.status, 200);
  const forked = forkRes.json.data;
  const traceAfterFork = profile.readTrace();
  results.forkIdentity = {
    originalID: sessionA,
    forkID: forked.id,
    idChanged: forked.id !== sessionA,
    parentID: forked.parentID ?? null,
    forkRefSessionID: forked.fork?.sessionID ?? null,
    metadataCopiedFromOriginal: forked.metadata?.customTag === "origin-A",
    forkHookFired: traceAfterFork.some((e) => e.event === "hook.fork" && e.sessionID === forked.id),
  };

  // Stop server, restart against same SQLite DB, confirm Session A identity & history survive.
  await server.stop();
  server = await startServer(profile, port);
  const resumedA = (await server.api("GET", `/api/session/${sessionA}`)).json.data;
  const resumedMsgsA = (await server.api("GET", `/api/session/${sessionA}/message`)).json.data;
  results.restartPersistence = {
    sameID: resumedA.id === sessionA,
    historyPreserved: resumedMsgsA.some((m) => m.id === wakeID1),
    timeViewedSurvivedRestart: resumedA.time.viewed === viewedA.time.viewed,
  };

  // 10. Closed-session headless resume via `opencode run --session <A>` and nonexistent `--session` gotcha.
  await server.stop();
  server = null;

  const runCmd = (args) =>
    new Promise((resolve) => {
      const proc = spawn(resolveOpenCodeBin(), args, { cwd: profile.workDir, env: profile.env });
      let stdout = "";
      let stderr = "";
      proc.stdout.on("data", (d) => {
        stdout += d;
      });
      proc.stderr.on("data", (d) => {
        stderr += d;
      });
      proc.on("close", (code) => resolve({ code, stdout, stderr }));
    });

  const resumeMarker = "CLOSED_SESSION_RESUME_A4";
  const reqBeforeResume = provider.primaryRequests().length;
  const runResume = await runCmd([
    "run",
    "--standalone",
    "--session",
    sessionA,
    "--format",
    "json",
    `Closed-session resume check: ${resumeMarker}`,
  ]);
  const resumeReq = provider
    .primaryRequests()
    .slice(reqBeforeResume)
    .find((r) => r.lastText.includes(resumeMarker));

  // Verify nonexistent --session ID creates a NEW session with that caller-supplied ID!
  const missingID = "ses_probe_missing_000000000001";
  const runMissing = await runCmd([
    "run",
    "--standalone",
    "--session",
    missingID,
    "--format",
    "json",
    "Nonexistent session check",
  ]);
  const missingEvents = runMissing.stdout
    .trim()
    .split("\n")
    .filter(Boolean)
    .map((l) => {
      try {
        return JSON.parse(l);
      } catch {
        return null;
      }
    })
    .filter(Boolean);

  results.closedSessionRunResume = {
    exitCode: runResume.code,
    resumedExactSessionHeader: resumeReq?.sessionHeader === sessionA,
    priorHistoryIncludedInProviderRequest: (resumeReq?.messageCount ?? 0) > 4,
    sessionBTouched: provider.primaryRequests().slice(reqBeforeResume).some((r) => r.sessionHeader === sessionB),
    nonexistentSessionExitCode: runMissing.code,
    nonexistentSessionCreatedNewWithCallerID: missingEvents.some((e) => e.sessionID === missingID),
  };

  console.log(JSON.stringify(results, null, 2));
} finally {
  if (server) await server.stop();
  await provider.close();
  profile.cleanup();
}
