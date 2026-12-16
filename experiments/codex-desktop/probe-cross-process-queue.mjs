#!/usr/bin/env node
/**
 * Standalone `codex app-server` cross-process queue & lifecycle probe.
 *
 * IMPORTANT SCOPE BOUNDARY:
 * This tests standalone open-source `codex app-server` (`codex-cli 0.177.4`, commit `50c90d2e`)
 * processes sharing a disposable `$CODEX_HOME` on disk. It does NOT launch or verify the
 * closed-source ChatGPT desktop app GUI or its bundled runtime.
 */
import assert from 'node:assert/strict';
import crypto from 'node:crypto';
import path from 'node:path';
import { execFileSync, spawnSync } from 'node:child_process';
import {
  UdsWsJsonRpcClient,
  createDisposableHome,
  findResponsesRequestWithMarker,
  resolveCodexBin,
  spawnAppServer,
  startMockResponsesServer,
  waitForSocket,
  writeMockProviderConfig,
} from './lib/uds-ws-client.mjs';

function defer() {
  let resolve;
  const promise = new Promise((r) => {
    resolve = r;
  });
  return { promise, resolve };
}

function makeMarker(label) {
  return `aw-${label}-${crypto.randomUUID()}`;
}

function runCodexQueue(codexBin, codexHome, workdir, args) {
  return spawnSync(codexBin, ['queue', ...args], {
    cwd: workdir,
    env: {
      ...process.env,
      CODEX_HOME: codexHome,
      MOCK_OPENAI_API_KEY: 'sk-mock-local-zero-spend',
      NO_COLOR: '1',
    },
    encoding: 'utf8',
  });
}

async function main() {
  const codexBin = resolveCodexBin();
  const codexVersion = execFileSync(codexBin, ['--version'], { encoding: 'utf8' }).trim();
  const env = createDisposableHome('aw-codex-xproc-');
  const mock = await startMockResponsesServer();
  writeMockProviderConfig(env.codexHome, mock.baseUrl);

  const s1Socket = path.join(env.codexHome, 'standalone-private-1.sock');
  const s1ColdSocket = path.join(env.codexHome, 'standalone-private-2.sock');
  const s2Socket = path.join(env.codexHome, 'standalone-contender.sock');
  const daemonControlSocket = path.join(
    env.codexHome,
    'app-server-control',
    'app-server-control.sock',
  );

  // Server 1: standalone private app-server process (no local daemon socket exists yet).
  let server1 = spawnAppServer({
    codexBin,
    codexHome: env.codexHome,
    socketPath: s1Socket,
    cwd: env.workdir,
  });
  let server2 = null;
  let daemonServer = null;
  let viewerA = new UdsWsJsonRpcClient(s1Socket);
  let externalB = null;
  let daemonViewer = null;

  const results = {
    codexVersion,
    scope: 'standalone-codex-app-server-not-live-desktop',
    probe: 'cross-process-standalone-app-server',
    requiredHumanApproval: false,
    checks: {},
  };

  try {
    await waitForSocket(s1Socket);
    await viewerA.connect();
    await viewerA.initialize({
      name: 'standalone-viewer-1',
      experimentalApi: true,
      requiredHumanApproval: false,
    });

    // Materialize Thread T on standalone Server 1
    const started = await viewerA.request('thread/start', {
      cwd: env.workdir,
      approvalPolicy: 'never',
      sandbox: 'read-only',
    });
    const threadId = started.thread.id;

    mock.enqueuePlan({ text: 'turn-1-materialized' });
    const mark1 = viewerA.notifications.length;
    const t1 = await viewerA.request('turn/start', {
      threadId,
      input: [{ type: 'text', text: makeMarker('2-init') }],
    });
    const t1Done = await viewerA.waitForNotification(
      (e) => e.msg.method === 'turn/completed' && e.msg.params?.turn?.id === t1.turn.id,
      15000,
      mark1,
    );
    assert.equal(t1Done.msg.params?.turn?.status, 'completed', 'Init turn must complete');

    // 2A (no daemon): External `codex queue --thread <T> --message <marker2A>` writes ONLY to SQLite.
    // Require matched marker on mock provider, turn_trigger === 'queue', and status === 'completed'.
    const marker2A = makeMarker('2a-xproc-wake');
    const reqsBefore2A = mock.receivedRequests.length;
    mock.enqueuePlan({ text: 'turn-2-woken-via-sqlite-watcher' });
    const mark2A = viewerA.notifications.length;
    const enqueueStartMs = Date.now();
    const queueCli = runCodexQueue(codexBin, env.codexHome, env.workdir, [
      '--thread',
      threadId,
      '--message',
      marker2A,
    ]);
    assert.equal(queueCli.status, 0, `2A: codex queue must exit 0 (stderr: ${queueCli.stderr})`);

    const turnDone2A = await viewerA.waitForNotification(
      (e) => {
        if (e.msg.method !== 'turn/completed' || e.msg.params?.threadId !== threadId) return false;
        const turnId = e.msg.params?.turn?.id;
        const hit = findResponsesRequestWithMarker(mock.receivedRequests, marker2A, reqsBefore2A);
        return Boolean(hit && hit.turnMetadata?.turn_id === turnId);
      },
      18000,
      mark2A,
    );

    const wakeLatencyMs = turnDone2A.receivedAt - enqueueStartMs;
    const wokenTurnId = turnDone2A.msg.params?.turn?.id || null;
    const wokenTurnStatus = turnDone2A.msg.params?.turn?.status || null;
    const hit2A = findResponsesRequestWithMarker(mock.receivedRequests, marker2A, reqsBefore2A);
    const viewerSawQueueChanged = viewerA.notifications
      .slice(mark2A)
      .some((e) => e.msg.method === 'thread/queue/changed' && e.msg.params?.threadId === threadId);

    assert.equal(wokenTurnStatus, 'completed', '2A: woken turn must complete successfully');
    assert.ok(hit2A, '2A: unique marker must reach mock Responses API');
    assert.equal(hit2A.turnMetadata?.turn_id, wokenTurnId, '2A: marker request must match turn_id');
    assert.equal(hit2A.turnMetadata?.turn_trigger, 'queue', '2A: turn_trigger must be queue');
    assert.equal(viewerSawQueueChanged, true, '2A: viewer must observe thread/queue/changed');

    results.checks['2A_no_daemon_external_codex_queue_wakes_standalone_server'] = {
      threadId,
      cliExitCode: queueCli.status,
      cliStdout: queueCli.stdout.trim(),
      cliStderr: queueCli.stderr.trim(),
      watcherWokeLoadedThread: true,
      viewerSawQueueChanged,
      wakeLatencyMs,
      wokenTurnId,
      wokenTurnStatus,
      markerReachedMockProvider: true,
      matchedTurnTrigger: hit2A.turnMetadata?.turn_trigger || null,
    };

    // 2B: Active-writer lock test across two separate standalone app-server processes sharing $CODEX_HOME
    server2 = spawnAppServer({
      codexBin,
      codexHome: env.codexHome,
      socketPath: s2Socket,
      cwd: env.workdir,
    });
    await waitForSocket(s2Socket);
    externalB = new UdsWsJsonRpcClient(s2Socket);
    await externalB.connect();
    await externalB.initialize({
      name: 'separate-app-server-writer',
      experimentalApi: true,
      requiredHumanApproval: false,
    });

    let server2ResumeResult = null;
    try {
      const r = await externalB.request('thread/resume', { threadId });
      server2ResumeResult = { succeeded: true, threadId: r.thread.id };
    } catch (err) {
      server2ResumeResult = {
        succeeded: false,
        error: err.rpcError || { message: err.message },
      };
    }

    externalB.close();
    externalB = null;
    await server2.stop();
    server2 = null;

    assert.equal(server2ResumeResult.succeeded, false, '2B: second writer must be rejected');
    assert.match(
      server2ResumeResult.error?.message || '',
      /already has an active writer/,
      '2B: error must cite active writer lock',
    );

    results.checks['2B_separate_app_server_active_writer_lock'] = {
      server2ResumeWhileServer1Loaded: server2ResumeResult,
    };

    // 2C (no daemon, closed thread): `codex queue --resume` warns, leaves thread notLoaded,
    // persists item in SQLite, and later `thread/resume` drains that exact marker on reopen.
    viewerA.close();
    await server1.stop();

    const marker2C = makeMarker('2c-no-daemon-parked');
    const coldCli = runCodexQueue(codexBin, env.codexHome, env.workdir, [
      '--thread',
      threadId,
      '--message',
      marker2C,
      '--resume',
    ]);
    assert.equal(coldCli.status, 0, '2C: codex queue --resume without daemon exits 0 with warning');
    assert.match(
      coldCli.stderr,
      /start a local daemon or specify a server with --remote/,
      '2C: stderr must warn that no local daemon is running',
    );

    // Relaunch standalone Server 1: thread is notLoaded with 1 persisted queued item
    server1 = spawnAppServer({
      codexBin,
      codexHome: env.codexHome,
      socketPath: s1ColdSocket,
      cwd: env.workdir,
    });
    await waitForSocket(s1ColdSocket);
    viewerA = new UdsWsJsonRpcClient(s1ColdSocket);
    await viewerA.connect();
    await viewerA.initialize({
      name: 'standalone-viewer-relaunch',
      experimentalApi: true,
      requiredHumanApproval: false,
    });

    const statusOnRelaunchBeforeOpen = (
      await viewerA.request('thread/read', { threadId, includeTurns: false })
    ).thread.status;
    const queuedCountBeforeOpen = (
      await viewerA.request('thread/queue/list', { threadId })
    ).data.length;
    assert.equal(statusOnRelaunchBeforeOpen?.type, 'notLoaded', '2C: thread must stay notLoaded');
    assert.equal(queuedCountBeforeOpen, 1, '2C: parked item must remain persisted before reopen');

    const reqsBefore2C = mock.receivedRequests.length;
    mock.enqueuePlan({ text: 'turn-3-dispatched-on-reopen' });
    const mark2C = viewerA.notifications.length;
    await viewerA.request('thread/resume', { threadId });
    const reopenedTurnDone = await viewerA.waitForNotification(
      (e) => e.msg.method === 'turn/completed' && e.msg.params?.threadId === threadId,
      15000,
      mark2C,
    );
    const reopenedTurnId = reopenedTurnDone.msg.params?.turn?.id;
    const hit2C = findResponsesRequestWithMarker(mock.receivedRequests, marker2C, reqsBefore2C);
    const queuedCountAfterReopen = (
      await viewerA.request('thread/queue/list', { threadId })
    ).data.length;

    assert.equal(
      reopenedTurnDone.msg.params?.turn?.status,
      'completed',
      '2C: reopened turn must complete',
    );
    assert.ok(hit2C, '2C: parked marker must reach mock Responses API on reopen');
    assert.equal(hit2C.turnMetadata?.turn_id, reopenedTurnId, '2C: marker must match turn_id');
    assert.equal(hit2C.turnMetadata?.turn_trigger, 'queue', '2C: trigger must be queue');
    assert.equal(queuedCountAfterReopen, 0, '2C: queue must drain to 0 on reopen');

    results.checks['2C_no_daemon_closed_codex_queue_resume_and_reopen'] = {
      cliExitCode: coldCli.status,
      cliStdout: coldCli.stdout.trim(),
      cliStderr: coldCli.stderr.trim(),
      statusOnRelaunchBeforeOpen,
      queuedCountPersistedOnDisk: queuedCountBeforeOpen,
      dispatchedOnLaterResumeTurnId: reopenedTurnId,
      dispatchedOnLaterResumeStatus: reopenedTurnDone.msg.params?.turn?.status,
      parkedMarkerReachedMockProviderOnReopen: true,
      queueCountAfterReopen: queuedCountAfterReopen,
    };

    // 2D (local daemon mode + nonempty queue hazard): Stop Server 1 so Thread T is clean/notLoaded,
    // park one pre-existing unrelated item on disk, start a local daemon on the standard control
    // socket (`--listen unix://`), and verify `codex queue --resume` cold-wakes Thread T AND drains
    // BOTH the pre-existing unrelated item and the new item.
    viewerA.close();
    await server1.stop();
    server1 = null;

    const marker2DPreExisting = makeMarker('2d-preexisting-unrelated');
    const preQueueCli = runCodexQueue(codexBin, env.codexHome, env.workdir, [
      '--thread',
      threadId,
      '--message',
      marker2DPreExisting,
    ]);
    assert.equal(preQueueCli.status, 0, '2D: pre-existing queue item must persist');

    daemonServer = spawnAppServer({
      codexBin,
      codexHome: env.codexHome,
      listenUrl: 'unix://',
      cwd: env.workdir,
    });
    await waitForSocket(daemonControlSocket);
    daemonViewer = new UdsWsJsonRpcClient(daemonControlSocket);
    await daemonViewer.connect();
    await daemonViewer.initialize({
      name: 'standalone-daemon-observer',
      experimentalApi: true,
      requiredHumanApproval: false,
    });

    const statusOnDaemonBeforeResume = (
      await daemonViewer.request('thread/read', { threadId, includeTurns: false })
    ).thread.status;
    const preExistingQueueOnDaemon = (
      await daemonViewer.request('thread/queue/list', { threadId })
    ).data.length;
    assert.equal(statusOnDaemonBeforeResume?.type, 'notLoaded', '2D: thread starts notLoaded');
    assert.equal(preExistingQueueOnDaemon, 1, '2D: 1 pre-existing item on disk before resume');

    const marker2DDaemon = makeMarker('2d-daemon-cold-resume');
    const reqsBefore2D = mock.receivedRequests.length;
    mock.enqueuePlan({ text: 'daemon-drained-preexisting-item' });
    mock.enqueuePlan({ text: 'daemon-drained-new-resume-item' });

    const daemonCli = runCodexQueue(codexBin, env.codexHome, env.workdir, [
      '--thread',
      threadId,
      '--message',
      marker2DDaemon,
      '--resume',
    ]);
    assert.equal(
      daemonCli.status,
      0,
      `2D: daemon codex queue --resume must exit 0: ${daemonCli.stderr}`,
    );
    assert.doesNotMatch(
      daemonCli.stderr,
      /could not resume thread/i,
      `2D: daemon codex queue --resume must not warn about missing daemon: ${daemonCli.stderr}`,
    );

    const daemonDeadline = Date.now() + 15000;
    let hitPreExisting = null;
    let hitDaemonNew = null;
    let daemonQueueAfter = null;
    while (Date.now() < daemonDeadline) {
      hitPreExisting = findResponsesRequestWithMarker(
        mock.receivedRequests,
        marker2DPreExisting,
        reqsBefore2D,
      );
      hitDaemonNew = findResponsesRequestWithMarker(
        mock.receivedRequests,
        marker2DDaemon,
        reqsBefore2D,
      );
      daemonQueueAfter = (await daemonViewer.request('thread/queue/list', { threadId })).data
        .length;
      const st = (await daemonViewer.request('thread/read', { threadId, includeTurns: false }))
        .thread.status;
      if (hitPreExisting && hitDaemonNew && daemonQueueAfter === 0 && st?.type === 'idle') {
        break;
      }
      await new Promise((r) => setTimeout(r, 150));
    }
    const loadedOnDaemonAfter = (await daemonViewer.request('thread/loaded/list', {})).data;
    assert.ok(
      hitPreExisting,
      '2D: daemon --resume also drained the pre-existing unrelated queued item',
    );
    assert.ok(hitDaemonNew, '2D: daemon --resume delivered the new marker');
    assert.equal(daemonQueueAfter, 0, '2D: daemon queue must be empty after drain');
    assert.equal(
      loadedOnDaemonAfter.includes(threadId),
      true,
      '2D: thread must be loaded on daemon after --resume',
    );

    results.checks['2D_daemon_mode_codex_queue_resume_cold_wakes_and_drains_nonempty_queue'] = {
      cliExitCode: daemonCli.status,
      cliStdout: daemonCli.stdout.trim(),
      statusBeforeDaemonResume: statusOnDaemonBeforeResume,
      preExistingQueueCountBeforeResume: preExistingQueueOnDaemon,
      threadLoadedOnDaemonAfterResume: true,
      preExistingUnrelatedMarkerDrainedByResume: true,
      newResumeMarkerReachedMockProvider: true,
      newResumeTurnTrigger: hitDaemonNew.turnMetadata?.turn_trigger || null,
      queueCountAfterDaemonDrain: daemonQueueAfter,
    };

    // 2E (interrupted thread + restart/reopen + next turn): Interrupt an active turn, verify
    // queued item is held while interrupted AND stays held across cold restart + reopen,
    // and only drains after a subsequent completed turn clears the interrupted state.
    await daemonViewer.request('thread/resume', { threadId });
    const holdGate2E = defer();
    const activeStarted2E = defer();
    mock.enqueuePlan({
      text: 'turn-to-be-interrupted',
      onCreated: () => activeStarted2E.resolve(),
      holdPromise: holdGate2E.promise,
    });
    const mark2EInt = daemonViewer.notifications.length;
    const tInt = await daemonViewer.request('turn/start', {
      threadId,
      input: [{ type: 'text', text: makeMarker('2e-will-interrupt') }],
    });
    await activeStarted2E.promise;
    await daemonViewer.request('turn/interrupt', { threadId, turnId: tInt.turn.id });
    holdGate2E.resolve();
    const tIntDone = await daemonViewer.waitForNotification(
      (e) => e.msg.method === 'turn/completed' && e.msg.params?.turn?.id === tInt.turn.id,
      15000,
      mark2EInt,
    );
    const statusAfterInterrupt = (
      await daemonViewer.request('thread/read', { threadId, includeTurns: false })
    ).thread.status;
    assert.equal(
      tIntDone.msg.params?.turn?.status,
      'interrupted',
      '2E: interrupted turn must report status interrupted',
    );

    const marker2EHeld = makeMarker('2e-held-while-interrupted');
    const reqsBefore2EHeld = mock.receivedRequests.length;
    await daemonViewer.request('thread/queue/add', {
      threadId,
      input: [{ type: 'text', text: marker2EHeld }],
      clientUserMessageId: 'aw-interrupted-hold-1',
    });
    await new Promise((r) => setTimeout(r, 1000));
    const queueCountWhileInterrupted = (
      await daemonViewer.request('thread/queue/list', { threadId })
    ).data.length;
    const dispatchedWhileInterrupted = Boolean(
      findResponsesRequestWithMarker(mock.receivedRequests, marker2EHeld, reqsBefore2EHeld),
    );
    assert.equal(dispatchedWhileInterrupted, false, '2E: must hold queue while interrupted');
    assert.equal(queueCountWhileInterrupted, 1, '2E: 1 item must remain held while interrupted');

    // Restart daemon and reopen Thread T via thread/resume -> interrupted hold persists across reopen!
    daemonViewer.close();
    await daemonServer.stop();
    daemonServer = spawnAppServer({
      codexBin,
      codexHome: env.codexHome,
      listenUrl: 'unix://',
      cwd: env.workdir,
    });
    await waitForSocket(daemonControlSocket);
    daemonViewer = new UdsWsJsonRpcClient(daemonControlSocket);
    await daemonViewer.connect();
    await daemonViewer.initialize({
      name: 'standalone-daemon-reopen',
      experimentalApi: true,
      requiredHumanApproval: false,
    });

    await daemonViewer.request('thread/resume', { threadId });
    await new Promise((r) => setTimeout(r, 1200));
    const queueCountAfterInterruptedReopen = (
      await daemonViewer.request('thread/queue/list', { threadId })
    ).data.length;
    const dispatchedOnInterruptedReopen = Boolean(
      findResponsesRequestWithMarker(mock.receivedRequests, marker2EHeld, reqsBefore2EHeld),
    );
    assert.equal(
      dispatchedOnInterruptedReopen,
      false,
      '2E: interrupted hold must persist across restart and reopen',
    );
    assert.equal(
      queueCountAfterInterruptedReopen,
      1,
      '2E: queued item must still be held after reopening interrupted thread',
    );

    // Send a normal turn to clear interrupted state -> held queue item drains automatically after completion
    const marker2EClear = makeMarker('2e-human-clears-interrupt');
    mock.enqueuePlan({ text: 'turn-clearing-interrupt' });
    mock.enqueuePlan({ text: 'turn-draining-held-item' });
    const mark2EClear = daemonViewer.notifications.length;
    const tClear = await daemonViewer.request('turn/start', {
      threadId,
      input: [{ type: 'text', text: marker2EClear }],
    });
    const tClearDone = await daemonViewer.waitForNotification(
      (e) => e.msg.method === 'turn/completed' && e.msg.params?.turn?.id === tClear.turn.id,
      15000,
      mark2EClear,
    );
    assert.equal(tClearDone.msg.params?.turn?.status, 'completed', '2E: clearing turn must complete');

    const heldTurnDone = await daemonViewer.waitForNotification(
      (e) =>
        e.msg.method === 'turn/completed' &&
        e.msg.params?.threadId === threadId &&
        e.msg.params?.turn?.id !== tClear.turn.id,
      15000,
      mark2EClear,
    );
    const hit2EHeld = findResponsesRequestWithMarker(
      mock.receivedRequests,
      marker2EHeld,
      reqsBefore2EHeld,
    );
    const queueCountAfterClear = (
      await daemonViewer.request('thread/queue/list', { threadId })
    ).data.length;
    assert.equal(
      heldTurnDone.msg.params?.turn?.status,
      'completed',
      '2E: held queued turn must complete after clearing turn',
    );
    assert.ok(hit2EHeld, '2E: held marker must reach mock provider after clearing turn');
    assert.equal(queueCountAfterClear, 0, '2E: queue must be empty after draining held item');

    results.checks['2E_interrupted_thread_holds_queue_across_reopen'] = {
      interruptedTurnId: tInt.turn.id,
      interruptedTurnStatus: tIntDone.msg.params?.turn?.status,
      threadReadStatusAfterInterrupt: statusAfterInterrupt,
      dispatchedWhileInterrupted,
      queueCountWhileInterrupted,
      dispatchedOnInterruptedReopen,
      queueCountAfterInterruptedReopen,
      drainedAfterNextCompletedTurn: true,
      heldItemTurnStatusAfterClear: heldTurnDone.msg.params?.turn?.status,
      queueCountAfterClear,
    };

    // 2F: Delivery guarantee when model request fails permanently (HTTP 400, non-retryable) after queue dispatch
    const marker2F = makeMarker('2f-http-400-loss');
    const reqsBefore2F = mock.receivedRequests.length;
    for (let i = 0; i < 4; i++) {
      mock.enqueuePlan({ status: 400, errorMessage: 'Simulated non-retryable HTTP 400 failure' });
    }
    const mark2F = daemonViewer.notifications.length;
    const queuedForFailure = await daemonViewer.request('thread/queue/add', {
      threadId,
      input: [{ type: 'text', text: marker2F }],
      clientUserMessageId: 'aw-fail-400-1',
    });
    const failedTurnDone = await daemonViewer.waitForNotification(
      (e) => e.msg.method === 'turn/completed' && e.msg.params?.threadId === threadId,
      20000,
      mark2F,
    );
    const hit2F = findResponsesRequestWithMarker(mock.receivedRequests, marker2F, reqsBefore2F);
    const queueRemainingAfterFailure = (
      await daemonViewer.request('thread/queue/list', { threadId })
    ).data.length;

    assert.ok(hit2F, '2F: failing marker must reach mock Responses API');
    assert.equal(
      failedTurnDone.msg.params?.turn?.status,
      'failed',
      '2F: turn must report failed status on HTTP 400',
    );
    assert.equal(
      queueRemainingAfterFailure,
      0,
      '2F: Codex queue must drop item on turn start even when turn fails permanently',
    );

    results.checks['2F_queue_delivery_guarantee_on_turn_failure'] = {
      queuedSubmissionId: queuedForFailure.queuedSubmission.id,
      markerReachedMockProvider: true,
      responsesPostsDuring2F: mock.receivedRequests
        .slice(reqsBefore2F)
        .map((r) => `${r.method} ${r.url}`),
      turnStatusAfterHttp400: failedTurnDone.msg.params?.turn?.status,
      turnError: failedTurnDone.msg.params?.turn?.error?.message || null,
      queueItemsRemainingAfterFailedTurn: queueRemainingAfterFailure,
    };

    console.log(JSON.stringify(results, null, 2));
  } finally {
    viewerA.close();
    if (daemonViewer) daemonViewer.close();
    if (externalB) externalB.close();
    if (server2) await server2.stop();
    if (server1) await server1.stop();
    if (daemonServer) await daemonServer.stop();
    await mock.close();
    env.cleanup();
  }
}

main().catch((err) => {
  console.error(err);
  process.exit(1);
});
