#!/usr/bin/env node
import assert from 'node:assert/strict';
import crypto from 'node:crypto';
import fs from 'node:fs';
import path from 'node:path';
import { execFileSync } from 'node:child_process';
import {
  UdsWsJsonRpcClient,
  createDisposableHome,
  resolveCodexBin,
  spawnAppServer,
  startMockResponsesServer,
  waitForSocket,
  writeMockProviderConfig,
} from './lib/uds-ws-client.mjs';

async function runHookCheck({
  codexBin,
  codexHome,
  workdir,
  mock,
  socketName,
  sessionStartMarker,
  userPromptMarker,
}) {
  const socketPath = path.join(codexHome, socketName);
  const server = spawnAppServer({
    codexBin,
    codexHome,
    socketPath,
    cwd: workdir,
  });
  const client = new UdsWsJsonRpcClient(socketPath);

  try {
    await waitForSocket(socketPath);
    await client.connect();
    await client.initialize({
      name: `hooks-probe-${socketName}`,
      experimentalApi: true,
      requiredHumanApproval: false,
    });

    const hooksList = await client.request('hooks/list', {});
    const hooks = hooksList.data?.[0]?.hooks || [];

    const started = await client.request('thread/start', {
      cwd: workdir,
      approvalPolicy: 'never',
      sandbox: 'read-only',
    });
    const threadId = started.thread.id;

    const reqBefore = mock.receivedRequests.length;
    mock.enqueuePlan({ text: 'hook-probe-reply' });
    const mark = client.notifications.length;
    const t1 = await client.request('turn/start', {
      threadId,
      input: [{ type: 'text', text: 'trigger turn to check hook execution' }],
    });
    const t1Done = await client.waitForNotification(
      (e) => e.msg.method === 'turn/completed' && e.msg.params?.turn?.id === t1.turn.id,
      15000,
      mark,
    );
    assert.equal(t1Done.msg.params?.turn?.status, 'completed', `${socketName}: turn must complete`);

    const hookNotifications = client.notifications
      .filter((e) => e.msg.method === 'hook/started' || e.msg.method === 'hook/completed')
      .map((e) => ({
        method: e.msg.method,
        eventName: e.msg.params?.run?.eventName || null,
        status: e.msg.params?.run?.status || null,
      }));

    const modelInputText = JSON.stringify(mock.receivedRequests[reqBefore]?.body?.input || []);
    return {
      hooks,
      summary: {
        hooksCount: hooks.length,
        turnStatus: t1Done.msg.params?.turn?.status,
        trustStatuses: hooks.map((h) => ({
          eventName: h.eventName,
          trustStatus: h.trustStatus,
          isManaged: h.isManaged,
        })),
        hookNotifications,
        sessionStartContextReachedModel: modelInputText.includes(sessionStartMarker),
        userPromptSubmitContextReachedModel: modelInputText.includes(userPromptMarker),
      },
    };
  } finally {
    client.close();
    await server.stop();
  }
}

async function main() {
  const codexBin = resolveCodexBin();
  const codexVersion = execFileSync(codexBin, ['--version'], { encoding: 'utf8' }).trim();
  const env = createDisposableHome('aw-codex-schema-');
  const schemaDir = path.join(env.codexHome, 'schemas');
  fs.mkdirSync(schemaDir, { recursive: true });

  const mock = await startMockResponsesServer();
  writeMockProviderConfig(env.codexHome, mock.baseUrl);

  const sessionStartMarker = `[aw-hook-session-start-${crypto.randomUUID()}]`;
  const userPromptMarker = `[aw-hook-user-prompt-${crypto.randomUUID()}]`;

  const hooksJson = {
    hooks: {
      SessionStart: [
        {
          hooks: [
            {
              type: 'command',
              command: `printf '{"hookSpecificOutput":{"hookEventName":"SessionStart","additionalContext":"${sessionStartMarker}"}}'`,
            },
          ],
        },
      ],
      UserPromptSubmit: [
        {
          hooks: [
            {
              type: 'command',
              command: `printf '{"hookSpecificOutput":{"hookEventName":"UserPromptSubmit","additionalContext":"${userPromptMarker}"}}'`,
            },
          ],
        },
      ],
    },
  };
  fs.writeFileSync(path.join(env.codexHome, 'hooks.json'), JSON.stringify(hooksJson, null, 2), 'utf8');

  try {
    // 3A: Generate experimental JSON schemas from this exact binary and inspect wake/notify RPCs
    execFileSync(
      codexBin,
      ['app-server', 'generate-json-schema', '--experimental', '--out', schemaDir],
      { env: { ...process.env, CODEX_HOME: env.codexHome } },
    );
    const clientReqs = JSON.parse(fs.readFileSync(path.join(schemaDir, 'ClientRequest.json'), 'utf8'));
    const serverNotifs = JSON.parse(
      fs.readFileSync(path.join(schemaDir, 'ServerNotification.json'), 'utf8'),
    );
    const initParams = JSON.parse(
      fs.readFileSync(path.join(schemaDir, 'v1', 'InitializeParams.json'), 'utf8'),
    );

    const requestMethods = clientReqs.oneOf
      .map((v) => v?.properties?.method?.enum?.[0])
      .filter(Boolean)
      .sort();
    const notificationMethods = serverNotifs.oneOf
      .map((v) => v?.properties?.method?.enum?.[0])
      .filter(Boolean)
      .sort();

    const queueMethods = requestMethods.filter((m) => m.startsWith('thread/queue/'));
    const inboundBannerOrNotifyClientRequests = requestMethods.filter((m) =>
      /(notify|banner|toast|alert)/i.test(m),
    );
    const requiredHumanApprovalInSchema = Boolean(
      initParams?.definitions?.InitializeCapabilities?.properties?.requiredHumanApproval,
    );

    assert.equal(queueMethods.length, 6, '3A: expected 6 thread/queue/* methods');
    assert.equal(
      inboundBannerOrNotifyClientRequests.length,
      0,
      '3A: expected zero inbound notify/banner client request methods',
    );
    assert.equal(
      requiredHumanApprovalInSchema,
      true,
      '3A: expected InitializeCapabilities.requiredHumanApproval in schema',
    );

    // 3B: Untrusted hooks (default)
    const untrusted = await runHookCheck({
      codexBin,
      codexHome: env.codexHome,
      workdir: env.workdir,
      mock,
      socketName: 'hooks-untrusted.sock',
      sessionStartMarker,
      userPromptMarker,
    });
    assert.equal(untrusted.summary.hooksCount, 2, '3B: must discover 2 hooks');
    assert.equal(
      untrusted.summary.sessionStartContextReachedModel,
      false,
      '3B: untrusted SessionStart must be blocked',
    );
    assert.equal(
      untrusted.summary.userPromptSubmitContextReachedModel,
      false,
      '3B: untrusted UserPromptSubmit must be blocked',
    );
    assert.equal(
      untrusted.summary.hookNotifications.length,
      0,
      '3B: untrusted hooks must emit zero hook notifications',
    );

    // 3C: Trust the discovered hook hashes in $CODEX_HOME/config.toml ([hooks.state."<key>"])
    const trustLines = untrusted.hooks
      .map(
        (h) =>
          `\n[hooks.state.${JSON.stringify(h.key)}]\nenabled = true\ntrusted_hash = ${JSON.stringify(h.currentHash)}\n`,
      )
      .join('');
    writeMockProviderConfig(env.codexHome, mock.baseUrl, trustLines);

    const trusted = await runHookCheck({
      codexBin,
      codexHome: env.codexHome,
      workdir: env.workdir,
      mock,
      socketName: 'hooks-trusted.sock',
      sessionStartMarker,
      userPromptMarker,
    });
    assert.equal(
      trusted.summary.sessionStartContextReachedModel,
      true,
      '3C: trusted SessionStart context must reach model input',
    );
    assert.equal(
      trusted.summary.userPromptSubmitContextReachedModel,
      true,
      '3C: trusted UserPromptSubmit context must reach model input',
    );
    assert.equal(
      trusted.summary.hookNotifications.filter(
        (n) => n.method === 'hook/completed' && n.status === 'completed',
      ).length,
      2,
      '3C: both trusted hooks must report hook/completed',
    );

    const results = {
      codexVersion,
      scope: 'standalone-codex-app-server-not-live-desktop',
      probe: 'hooks-and-protocol-surface',
      requiredHumanApproval: false,
      checks: {
        '3A_protocol_surface': {
          totalClientRequestMethods: requestMethods.length,
          totalServerNotificationMethods: notificationMethods.length,
          queueMethods,
          turnMethods: requestMethods.filter((m) => m.startsWith('turn/')),
          threadInjectPresent: requestMethods.includes('thread/inject_items'),
          mcpEventStreamMethods: requestMethods.filter((m) => m.startsWith('mcpServer/event/stream/')),
          inboundBannerOrNotifyClientRequests,
          queueNotifications: notificationMethods.filter((m) => m.includes('queue')),
          requiredHumanApprovalInSchema,
        },
        '3B_hooks_untrusted_default': untrusted.summary,
        '3C_hooks_trusted_by_hash': trusted.summary,
      },
    };

    console.log(JSON.stringify(results, null, 2));
  } finally {
    await mock.close();
    env.cleanup();
  }
}

main().catch((err) => {
  console.error(err);
  process.exit(1);
});
