#!/usr/bin/env node
import assert from 'node:assert/strict';
import crypto from 'node:crypto';
import path from 'node:path';
import { execFileSync } from 'node:child_process';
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

async function main() {
  const codexBin = resolveCodexBin();
  const codexVersion = execFileSync(codexBin, ['--version'], { encoding: 'utf8' }).trim();
  const env = createDisposableHome('aw-codex-proto-');
  const mock = await startMockResponsesServer();
  writeMockProviderConfig(env.codexHome, mock.baseUrl);

  const socketPath = path.join(env.codexHome, 'app-server.sock');
  let server = spawnAppServer({
    codexBin,
    codexHome: env.codexHome,
    socketPath,
    cwd: env.workdir,
  });

  let clientA = new UdsWsJsonRpcClient(socketPath);
  let clientB = new UdsWsJsonRpcClient(socketPath);
  const clientNoExp = new UdsWsJsonRpcClient(socketPath);

  const results = {
    codexVersion,
    scope: 'standalone-codex-app-server-not-live-desktop',
    probe: 'shared-app-server-protocol',
    requiredHumanApproval: false,
    checks: {},
  };

  try {
    await waitForSocket(socketPath);
    await clientA.connect();
    await clientB.connect();
    await clientNoExp.connect();

    await clientA.initialize({
      name: 'simulated-ui-viewer',
      experimentalApi: true,
      requiredHumanApproval: false,
    });
    await clientB.initialize({
      name: 'simulated-wake-producer',
      experimentalApi: true,
      requiredHumanApproval: false,
    });
    await clientNoExp.initialize({ name: 'non-experimental-client', experimentalApi: false });

    // 1A: Thread creation + turn 1 materialization + cross-client idle wake via turn/start
    const started = await clientA.request('thread/start', {
      cwd: env.workdir,
      approvalPolicy: 'never',
      sandbox: 'read-only',
    });
    const threadId = started.thread.id;
    const sessionId = started.thread.sessionId || null;

    mock.enqueuePlan({ text: 'turn-1-materialized' });
    const aMark1 = clientA.notifications.length;
    const t1 = await clientA.request('turn/start', {
      threadId,
      input: [{ type: 'text', text: makeMarker('1a-init') }],
    });
    const t1Done = await clientA.waitForNotification(
      (e) => e.msg.method === 'turn/completed' && e.msg.params?.turn?.id === t1.turn.id,
      15000,
      aMark1,
    );
    assert.equal(t1Done.msg.params?.turn?.status, 'completed', '1A init turn must complete');

    const listedByB = await clientB.request('thread/list', {});
    const loadedByB = await clientB.request('thread/loaded/list', {});

    const marker1A = makeMarker('1a-idle-wake');
    const reqsBefore1A = mock.receivedRequests.length;
    mock.enqueuePlan({ text: 'turn-2-external-wake' });
    const aMark2 = clientA.notifications.length;
    const t2 = await clientB.request('turn/start', {
      threadId,
      input: [{ type: 'text', text: marker1A }],
    });
    const aSawT2Start = await clientA.waitForNotification(
      (e) => e.msg.method === 'turn/started' && e.msg.params?.turn?.id === t2.turn.id,
      15000,
      aMark2,
    );
    const aSawT2Done = await clientA.waitForNotification(
      (e) => e.msg.method === 'turn/completed' && e.msg.params?.turn?.id === t2.turn.id,
      15000,
      aMark2,
    );
    const hit1A = findResponsesRequestWithMarker(mock.receivedRequests, marker1A, reqsBefore1A);
    const status1A = aSawT2Done.msg.params?.turn?.status;

    assert.equal(listedByB.data.some((t) => t.id === threadId), true, '1A: B must list thread');
    assert.equal(loadedByB.data.includes(threadId), true, '1A: B must see thread loaded');
    assert.equal(status1A, 'completed', '1A: idle wake turn must complete');
    assert.ok(hit1A, '1A: idle wake marker must reach mock Responses API');
    assert.equal(hit1A.turnMetadata?.turn_id, t2.turn.id, '1A: marker request must match turn_id');

    results.checks['1A_shared_server_idle_wake'] = {
      threadId,
      sessionId,
      discoveredInThreadList: true,
      discoveredInLoadedList: true,
      turnId: t2.turn.id,
      viewerObservedTurnStarted: Boolean(aSawT2Start),
      viewerObservedTurnCompletedStatus: status1A,
      markerReachedMockProvider: true,
      matchedTurnId: hit1A.turnMetadata?.turn_id || null,
    };

    // 1B: Active-turn concurrency: turn/start steers vs thread/queue/add queues safely
    const holdGate = defer();
    const activeTurnStartedOnMock = defer();
    mock.enqueuePlan({
      text: 'turn-3-long-running',
      onCreated: () => activeTurnStartedOnMock.resolve(),
      holdPromise: holdGate.promise,
    });
    mock.enqueuePlan({ text: 'turn-4-auto-drained-from-queue' });

    const reqsBefore1B = mock.receivedRequests.length;
    const aMark3 = clientA.notifications.length;
    const t3 = await clientA.request('turn/start', {
      threadId,
      input: [{ type: 'text', text: makeMarker('1b-active') }],
    });
    await activeTurnStartedOnMock.promise;

    // Call turn/start from Client B while Turn 3 is active -> proves check-idle-then-turn/start is non-atomic & steers!
    let turnStartWhileActiveResult = null;
    try {
      const steerAttempt = await clientB.request('turn/start', {
        threadId,
        input: [{ type: 'text', text: makeMarker('1b-steer') }],
      });
      turnStartWhileActiveResult = {
        succeeded: true,
        returnedTurnId: steerAttempt.turn.id,
        steeredActiveTurn: steerAttempt.turn.id === t3.turn.id,
      };
    } catch (err) {
      turnStartWhileActiveResult = {
        succeeded: false,
        error: err.rpcError || err.message,
      };
    }
    assert.equal(turnStartWhileActiveResult.succeeded, true, '1B: concurrent turn/start succeeded');
    assert.equal(
      turnStartWhileActiveResult.steeredActiveTurn,
      true,
      '1B: concurrent turn/start must steer active turn',
    );

    // Enqueue via thread/queue/add while Turn 3 is still active
    const marker1BQueued = makeMarker('1b-queued');
    const queueAddRes = await clientB.request('thread/queue/add', {
      threadId,
      input: [{ type: 'text', text: marker1BQueued }],
      clientUserMessageId: 'aw-client-msg-active-queue-1',
    });
    const aSawQueueChanged = await clientA.waitForNotification(
      (e) => e.msg.method === 'thread/queue/changed' && e.msg.params?.threadId === threadId,
      10000,
      aMark3,
    );
    const queueWhileActive = await clientB.request('thread/queue/list', { threadId });
    assert.equal(queueWhileActive.data.length, 1, '1B: queue must hold 1 item while busy');

    // thread/queue/start while active -> must reject as busy
    let queueStartWhileActiveError = null;
    try {
      await clientB.request('thread/queue/start', { threadId });
    } catch (err) {
      queueStartWhileActiveError = err.rpcError || { message: err.message };
    }
    assert.ok(queueStartWhileActiveError, '1B: thread/queue/start must reject while active');

    // Release Turn 3 -> wait for Turn 3 completion AND auto-dispatched Turn 4 completion
    holdGate.resolve();
    const t3Done = await clientA.waitForNotification(
      (e) => e.msg.method === 'turn/completed' && e.msg.params?.turn?.id === t3.turn.id,
      15000,
      aMark3,
    );
    assert.equal(t3Done.msg.params?.turn?.status, 'completed', '1B: Turn 3 must complete');

    const aSawQueuedTurnStart = await clientA.waitForNotification(
      (e) =>
        e.msg.method === 'turn/started' &&
        e.msg.params?.threadId === threadId &&
        e.msg.params?.turn?.id !== t3.turn.id,
      15000,
      aMark3,
    );
    const queuedTurnId = aSawQueuedTurnStart.msg.params.turn.id;
    const aSawQueuedTurnDone = await clientA.waitForNotification(
      (e) => e.msg.method === 'turn/completed' && e.msg.params?.turn?.id === queuedTurnId,
      15000,
      aMark3,
    );
    const queueAfterDrain = await clientB.request('thread/queue/list', { threadId });
    const hit1B = findResponsesRequestWithMarker(
      mock.receivedRequests,
      marker1BQueued,
      reqsBefore1B,
    );

    assert.equal(
      aSawQueuedTurnDone.msg.params?.turn?.status,
      'completed',
      '1B: auto-dispatched queued turn must complete',
    );
    assert.ok(hit1B, '1B: queued marker must reach mock Responses API');
    assert.equal(hit1B.turnMetadata?.turn_id, queuedTurnId, '1B: queued marker must match turn_id');
    assert.equal(hit1B.turnMetadata?.turn_trigger, 'queue', '1B: turn_trigger must be queue');
    assert.equal(queueAfterDrain.data.length, 0, '1B: queue must be empty after drain');

    results.checks['1B_active_turn_concurrency'] = {
      activeTurnId: t3.turn.id,
      turnStartWhileActive: turnStartWhileActiveResult,
      queuedSubmissionId: queueAddRes.queuedSubmission.id,
      viewerObservedQueueChanged: Boolean(aSawQueueChanged),
      queueCountWhileActive: queueWhileActive.data.length,
      queueStartWhileActiveError,
      autoDispatchedTurnId: queuedTurnId,
      autoDispatchedStatus: aSawQueuedTurnDone.msg.params?.turn?.status,
      autoDispatchedTurnTrigger: hit1B.turnMetadata?.turn_trigger || null,
      queuedMarkerReachedMockProvider: true,
      queueCountAfterDrain: queueAfterDrain.data.length,
    };

    // 1C: Next-turn context without waking (thread/inject_items) + verify delivery on next turn
    const marker1CInjected = makeMarker('1c-injected-context');
    const aMarkInject = clientA.notifications.length;
    await clientB.request('thread/inject_items', {
      threadId,
      items: [
        {
          type: 'message',
          role: 'user',
          content: [{ type: 'input_text', text: `[agent-wake passive ${marker1CInjected}]` }],
        },
      ],
    });
    await new Promise((r) => setTimeout(r, 300));
    const turnStartedDuringInject = clientA.notifications
      .slice(aMarkInject)
      .some((e) => e.msg.method === 'turn/started');
    assert.equal(turnStartedDuringInject, false, '1C: thread/inject_items must not start a turn');

    const reqsBefore1CNext = mock.receivedRequests.length;
    mock.enqueuePlan({ text: 'turn-after-inject' });
    const aMarkAfterInject = clientA.notifications.length;
    const tNext = await clientA.request('turn/start', {
      threadId,
      input: [{ type: 'text', text: makeMarker('1c-next-human-turn') }],
    });
    const tNextDone = await clientA.waitForNotification(
      (e) => e.msg.method === 'turn/completed' && e.msg.params?.turn?.id === tNext.turn.id,
      15000,
      aMarkAfterInject,
    );
    const hit1C = findResponsesRequestWithMarker(
      mock.receivedRequests,
      marker1CInjected,
      reqsBefore1CNext,
    );
    assert.equal(tNextDone.msg.params?.turn?.status, 'completed', '1C: next turn must complete');
    assert.ok(hit1C, '1C: injected passive marker must reach mock Responses API on next turn');

    const readAfterInject = await clientB.request('thread/read', { threadId, includeTurns: true });
    results.checks['1C_inject_items_without_waking'] = {
      injectSucceeded: true,
      startedTurnDuringInject: turnStartedDuringInject,
      injectedMarkerReachedNextTurn: true,
      nextTurnStatus: tNextDone.msg.params?.turn?.status,
      turnCountRead: readAfterInject.thread.turns?.length ?? null,
    };

    // 1D: Non-experimental handshake gate for thread/queue/add
    let noExpError = null;
    try {
      await clientNoExp.request('thread/queue/add', {
        threadId,
        input: [{ type: 'text', text: 'should-be-rejected' }],
        clientUserMessageId: 'aw-noexp-1',
      });
    } catch (err) {
      noExpError = err.rpcError || { message: err.message };
    }
    assert.ok(noExpError, '1D: non-experimental client must be rejected');
    assert.equal(noExpError.code, -32600, '1D: rejection code must be -32600');
    results.checks['1D_experimental_api_gate'] = {
      rejectedWithoutExperimentalApi: true,
      error: noExpError,
    };

    // 1E: Detach/unsubscribe before send (thread outlives unsubscribe) + cold restart nonempty queue drain hazard
    const unsubA = await clientA.request('thread/unsubscribe', { threadId });
    const loadedAfterUnsubA = await clientB.request('thread/loaded/list', {});
    const statusAfterUnsubA = (
      await clientB.request('thread/read', { threadId, includeTurns: false })
    ).thread.status;
    assert.equal(
      loadedAfterUnsubA.data.includes(threadId),
      true,
      '1E: thread must remain loaded after viewer unsubscribe',
    );

    // Send via queue AFTER viewer A detached/unsubscribed: thread is still loaded so it dispatches!
    const marker1EDetached = makeMarker('1e-after-unsub');
    const reqsBefore1EDetached = mock.receivedRequests.length;
    mock.enqueuePlan({ text: 'turn-dispatched-after-unsubscribe' });
    const aMarkDetached = clientA.notifications.length;
    await clientB.request('thread/queue/add', {
      threadId,
      input: [{ type: 'text', text: marker1EDetached }],
      clientUserMessageId: 'aw-after-unsub-1',
    });
    // Wait until mock provider observes the marker and thread returns to idle
    const deadline = Date.now() + 15000;
    let hit1EDetached = null;
    while (Date.now() < deadline) {
      hit1EDetached = findResponsesRequestWithMarker(
        mock.receivedRequests,
        marker1EDetached,
        reqsBefore1EDetached,
      );
      if (hit1EDetached) {
        const st = (await clientB.request('thread/read', { threadId, includeTurns: false })).thread
          .status;
        const q = (await clientB.request('thread/queue/list', { threadId })).data.length;
        if (st?.type === 'idle' && q === 0) break;
      }
      await new Promise((r) => setTimeout(r, 100));
    }
    assert.ok(
      hit1EDetached,
      '1E: queued send after viewer unsubscribe still dispatches on retained loaded thread',
    );
    const aSawTurnAfterUnsub = clientA.notifications
      .slice(aMarkDetached)
      .some((e) => e.msg.method === 'turn/completed');
    assert.equal(
      aSawTurnAfterUnsub,
      false,
      '1E: unsubscribed viewer A must not receive turn/completed for detached thread',
    );

    // Restart app-server against the same CODEX_HOME to simulate closed app / cold process restart
    clientA.close();
    clientB.close();
    clientNoExp.close();
    await server.stop();

    const coldSocketPath = path.join(env.codexHome, 'app-server-cold.sock');
    server = spawnAppServer({
      codexBin,
      codexHome: env.codexHome,
      socketPath: coldSocketPath,
      cwd: env.workdir,
    });
    await waitForSocket(coldSocketPath);

    clientA = new UdsWsJsonRpcClient(coldSocketPath);
    clientB = new UdsWsJsonRpcClient(coldSocketPath);
    await clientA.connect();
    await clientB.connect();
    await clientA.initialize({
      name: 'simulated-ui-viewer-cold',
      experimentalApi: true,
      requiredHumanApproval: false,
    });
    await clientB.initialize({
      name: 'simulated-wake-producer-cold',
      experimentalApi: true,
      requiredHumanApproval: false,
    });

    const loadedAfterRestart = await clientB.request('thread/loaded/list', {});
    const readAfterRestart = await clientB.request('thread/read', {
      threadId,
      includeTurns: false,
    });
    assert.equal(loadedAfterRestart.data.length, 0, '1E: cold restart must have 0 loaded threads');
    assert.equal(readAfterRestart.thread.status?.type, 'notLoaded', '1E: thread must be notLoaded');

    // Pre-existing unrelated queued item while notLoaded -> proves nonempty queue drain hazard on thread/resume
    const marker1EUnrelated = makeMarker('1e-nonempty-unrelated-queue');
    const coldQueued = await clientB.request('thread/queue/add', {
      threadId,
      input: [{ type: 'text', text: marker1EUnrelated }],
      clientUserMessageId: 'aw-cold-queue-1',
    });
    const loadedAfterColdQueue = await clientB.request('thread/loaded/list', {});
    const queueWhileUnloaded = await clientB.request('thread/queue/list', { threadId });
    assert.equal(loadedAfterColdQueue.data.length, 0, '1E: queueing must not load thread');
    assert.equal(queueWhileUnloaded.data.length, 1, '1E: 1 queued item persisted while unloaded');

    const reqsBefore1EResume = mock.receivedRequests.length;
    mock.enqueuePlan({ text: 'turn-dispatched-on-cold-resume' });
    const aMarkResume = clientA.notifications.length;
    const resumed = await clientA.request('thread/resume', { threadId });
    const aSawColdTurnDone = await clientA.waitForNotification(
      (e) =>
        e.msg.method === 'turn/completed' &&
        e.msg.params?.threadId === threadId &&
        e.msg.params?.turn?.status === 'completed',
      15000,
      aMarkResume,
    );
    const coldTurnId = aSawColdTurnDone.msg.params?.turn?.id;
    const hit1ECold = findResponsesRequestWithMarker(
      mock.receivedRequests,
      marker1EUnrelated,
      reqsBefore1EResume,
    );
    const queueAfterColdResume = await clientB.request('thread/queue/list', { threadId });

    assert.equal(resumed.thread.id, threadId, '1E: resumed threadId must match');
    assert.ok(hit1ECold, '1E: pre-existing queued marker must drain on thread/resume');
    assert.equal(hit1ECold.turnMetadata?.turn_id, coldTurnId, '1E: marker must match turn_id');
    assert.equal(hit1ECold.turnMetadata?.turn_trigger, 'queue', '1E: trigger must be queue');
    assert.equal(queueAfterColdResume.data.length, 0, '1E: queue must be empty after resume');

    results.checks['1E_detach_and_closed_nonempty_queue_resume'] = {
      unsubscribeAStatus: unsubA.status,
      remainedLoadedAfterUnsubscribe: true,
      statusAfterUnsubscribe: statusAfterUnsubA,
      dispatchedAfterViewerUnsubscribe: true,
      unsubscribedViewerMissedTurn: !aSawTurnAfterUnsub,
      loadedAfterColdRestart: loadedAfterRestart.data,
      statusAfterColdRestart: readAfterRestart.thread.status,
      queuedWhileNotLoadedId: coldQueued.queuedSubmission.id,
      loadedAfterColdQueue: loadedAfterColdQueue.data,
      queueCountWhileNotLoaded: queueWhileUnloaded.data.length,
      resumedThreadIdMatches: true,
      coldResumeDispatchedTurnId: coldTurnId,
      coldResumeDispatchedStatus: aSawColdTurnDone.msg.params?.turn?.status,
      unrelatedQueuedMarkerDrainedOnResume: true,
      queueCountAfterColdResume: queueAfterColdResume.data.length,
    };

    console.log(JSON.stringify(results, null, 2));
  } finally {
    clientA.close();
    clientB.close();
    clientNoExp.close();
    await server.stop();
    await mock.close();
    env.cleanup();
  }
}

main().catch((err) => {
  console.error(err);
  process.exit(1);
});
