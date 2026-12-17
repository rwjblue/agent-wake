#!/usr/bin/env node
/**
 * Live loopback end-to-end verification for the native Claude Code CLI plugin
 * (`packages/claude-code`) against the unchanged `agent-wake` binary.
 *
 * Uses a local loopback mock Anthropic Messages API (`experiments/claude-code/scripts/mock-anthropic-api.mjs`),
 * a disposable `CLAUDE_CONFIG_DIR`, and a disposable `AGENT_WAKE_STATE_DIR` (zero credentials, zero spend).
 *
 * Usage:
 *   node scripts/verify-claude-code-live.mjs [--claude /path/to/claude] [--agent-wake /path/to/agent-wake]
 */
import { execFileSync, spawn } from 'node:child_process'
import crypto from 'node:crypto'
import fs from 'node:fs'
import os from 'node:os'
import path from 'node:path'
import { fileURLToPath } from 'node:url'

const __dirname = path.dirname(fileURLToPath(import.meta.url))
const repoRoot = path.resolve(__dirname, '..')
const pluginDir = path.join(repoRoot, 'packages', 'claude-code')
const mockServerScript = path.join(repoRoot, 'experiments', 'claude-code', 'scripts', 'mock-anthropic-api.mjs')

function arg(name, fallback = '') {
  const idx = process.argv.indexOf(name)
  return idx >= 0 && process.argv[idx + 1] ? process.argv[idx + 1] : fallback
}

const claudeBin = arg('--claude', process.env.CLAUDE_BIN || 'claude')
const agentWakeBin = path.resolve(
  arg('--agent-wake', process.env.AGENT_WAKE_BIN || path.join(repoRoot, 'target', 'debug', 'agent-wake')),
)
const sleep = (ms) => new Promise((r) => setTimeout(r, ms))

function run(cmd, args, opts = {}) {
  return execFileSync(cmd, args, { encoding: 'utf8', stdio: ['ignore', 'pipe', 'pipe'], ...opts })
}

function runAgentWakeJson(stateDir, args, extraArgs = []) {
  const out = run(agentWakeBin, ['--state-dir', stateDir, '--profile', 'default', '--json', ...extraArgs, ...args])
  return JSON.parse(out)
}

function tmuxArgs(args) {
  const portalConf = '/exec-daemon/tmux.portal.conf'
  return fs.existsSync(portalConf) ? ['-f', portalConf, ...args] : args
}

function sendKeys(session, keys) {
  run('tmux', tmuxArgs(['send-keys', '-t', session, ...keys]))
}

function readJsonl(filePath) {
  if (!fs.existsSync(filePath)) return []
  const raw = fs.readFileSync(filePath, 'utf8').trim()
  if (!raw) return []
  return raw.split('\n').map((line) => JSON.parse(line))
}

async function waitFor(predicate, timeoutMs, intervalMs = 150) {
  const deadline = Date.now() + timeoutMs
  while (Date.now() < deadline) {
    const val = predicate()
    if (val) return val
    await sleep(intervalMs)
  }
  return predicate()
}

function countWakeApiRequests(apiLogPath) {
  return readJsonl(apiLogPath).filter((r) => {
    const text = String(r.lastUserPreview || '')
    return (
      text.includes('mcp__agent-wake__inbox') &&
      (text.includes('The agent-wake plugin sent a message:') ||
        text.includes('a prompt a plugin submits between turns'))
    )
  }).length
}

async function main() {
  if (!fs.existsSync(agentWakeBin)) {
    throw new Error(`agent-wake binary not found at ${agentWakeBin}; run cargo build --locked first`)
  }
  const claudeVersion = run(claudeBin, ['--version']).trim()
  const agentWakeVersion = run(agentWakeBin, ['--version']).trim()

  // 1. Offline validation and Mod unit tests.
  run(claudeBin, ['plugin', 'validate', '--strict', pluginDir])
  run(claudeBin, ['plugin', 'test', pluginDir])

  const runNonce = crypto.randomBytes(4).toString('hex')
  const tmpDir = fs.mkdtempSync(path.join(os.tmpdir(), 'aw16-claude-live-'))
  const cfgDir = path.join(tmpDir, 'claude-cfg')
  const workDir = path.join(tmpDir, 'work')
  const stateDir = path.join(tmpDir, 'wake-state')
  const portFile = path.join(tmpDir, 'api-port')
  const apiLog = path.join(tmpDir, 'api-requests.jsonl')
  fs.mkdirSync(cfgDir, { recursive: true })
  fs.mkdirSync(workDir, { recursive: true })
  fs.mkdirSync(stateDir, { recursive: true })

  // Initialize disposable Agent Wake store.
  runAgentWakeJson(stateDir, ['init'])

  // Disposable pre-onboarded Claude Code profile pointing at the loopback mock API.
  const dummyKey = 'sk-ant-disposable-aw16-key'
  fs.writeFileSync(
    path.join(cfgDir, '.claude.json'),
    JSON.stringify(
      {
        hasCompletedOnboarding: true,
        theme: 'dark',
        customApiKeyResponses: { approved: [dummyKey.slice(-20)], rejected: [] },
        projects: { [workDir]: { hasTrustDialogAccepted: true, allowedTools: [] } },
      },
      null,
      2,
    ),
  )

  const mockProc = spawn(
    process.execPath,
    [mockServerScript, '--port-file', portFile, '--log-file', apiLog],
    { stdio: 'ignore' },
  )

  const tmuxSession = `aw16-live-${runNonce}`
  const summary = {
    claudeVersion,
    agentWakeVersion,
    pluginValidateStrict: true,
    pluginTestsPassed: true,
    steps: {},
  }

  try {
    const portReady = await waitFor(() => fs.existsSync(portFile), 5_000, 100)
    if (!portReady) throw new Error('Loopback mock Anthropic API failed to start')
    const port = fs.readFileSync(portFile, 'utf8').trim()

    const launchCmd = [
      `AGENT_WAKE_BIN=${agentWakeBin}`,
      `AGENT_WAKE_STATE_DIR=${stateDir}`,
      `AGENT_WAKE_PROFILE=default`,
      `AGENT_WAKE_HOST_PROFILE=default`,
      `AGENT_WAKE_CLAUDE_POLL_MS=300`,
      `CLAUDE_CONFIG_DIR=${cfgDir}`,
      `ANTHROPIC_BASE_URL=http://127.0.0.1:${port}`,
      `ANTHROPIC_API_KEY=${dummyKey}`,
      `CLAUDE_CODE_DISABLE_NONESSENTIAL_TRAFFIC=1`,
      `CLAUDE_CODE_DISABLE_TERMINAL_TITLE=1`,
      `${claudeBin} --permission-mode default --plugin-dir ${pluginDir}`,
    ].join(' ')

    run('tmux', tmuxArgs(['new-session', '-d', '-s', tmuxSession, '-x', '120', '-y', '36', '-c', workDir, launchCmd]))

    // Step 1: Wait for real Claude Code session to attach to unchanged agent-wake core.
    const attachedSession = await waitFor(() => {
      const diag = runAgentWakeJson(stateDir, ['wake', 'diagnostics'])
      return (diag.sessions || []).find(
        (s) => s.session_ref?.harness === 'claude-code' && typeof s.owner_attachment_id === 'string',
      )
    }, 20_000, 200)

    if (!attachedSession) {
      throw new Error('Claude Code plugin did not attach to agent-wake core within 20s')
    }

    const sessionId = attachedSession.session_ref.session_id
    const consumerId = `claude-code:${sessionId}`
    summary.steps.attach = {
      ok: true,
      sessionRef: `${attachedSession.session_ref.harness}/${attachedSession.session_ref.host_profile}/${sessionId}`,
      consumerId,
      ownerAttachmentId: attachedSession.owner_attachment_id,
      ownerEpoch: attachedSession.owner_epoch,
      sessionStopped: attachedSession.session_stopped,
    }

    // Register external fixture producer for this consumer.
    runAgentWakeJson(stateDir, [
      'config',
      'set-producer',
      'aw16-live-fixture',
      '--namespace',
      'conformance.fixture',
      '--policy-ceiling',
      'wake_if_open',
      '--allow-consumer',
      consumerId,
    ])

    // Seed one normal human turn so the interactive TUI is fully ready and saved on disk.
    sendKeys(tmuxSession, ['Seed conversation for live verification', 'Enter'])
    const seeded = await waitFor(() => readJsonl(apiLog).length >= 1, 15_000, 150)
    if (!seeded) throw new Error('Seed human turn did not reach loopback mock API')
    await sleep(600)

    // Step 2: Publish a due wake_if_open event while idle -> wakes ONCE, confirms host_turn_started, never auto-ACKs.
    const wakesBefore1 = countWakeApiRequests(apiLog)
    const pub1 = runAgentWakeJson(
      stateDir,
      [
        'events',
        'publish',
        '--consumer',
        consumerId,
        '--idempotency-key',
        `live-idle-${runNonce}`,
        '--policy',
        'wake_if_open',
        '--kind',
        'conformance.external',
        '--occurred-at',
        new Date().toISOString(),
        '--subject-ref',
        'pr#101',
        '--summary',
        'CI check finished on PR #101',
      ],
      ['--as-producer', 'aw16-live-fixture'],
    )

    const confirmed1 = await waitFor(() => {
      const list = runAgentWakeJson(stateDir, ['events', 'list', '--consumer', consumerId, '--include-acked'])
      return (list.deliveries || []).find((d) => d.delivery_id === pub1.delivery_id && d.wake_status === 'confirmed')
    }, 15_000, 200)

    if (!confirmed1) throw new Error('Due wake_if_open delivery did not reach wake_status=confirmed')
    await sleep(1_200) // Verify no duplicate wake across multiple poll cycles.
    const wakesAfter1 = countWakeApiRequests(apiLog)
    const listAfter1 = runAgentWakeJson(stateDir, ['events', 'list', '--consumer', consumerId, '--include-acked'])
    const row1 = (listAfter1.deliveries || []).find((d) => d.delivery_id === pub1.delivery_id)
    if (wakesAfter1 - wakesBefore1 !== 1) {
      throw new Error(`Expected exactly 1 attributed wake API request, observed ${wakesAfter1 - wakesBefore1}`)
    }
    if (row1?.acked_at !== null) {
      throw new Error(`Expected acked_at to remain null after host confirmation, got ${row1?.acked_at}`)
    }
    summary.steps.dueWakeOnce = {
      ok: true,
      deliveryId: pub1.delivery_id,
      attributedWakeRequests: wakesAfter1 - wakesBefore1,
      wakeStatus: row1.wake_status,
      ackedAt: row1.acked_at,
    }

    // Step 3: Draft deferral gate -> unsent text in composer defers wake until draft is cleared.
    sendKeys(tmuxSession, ['unsent draft blocking wake'])
    await sleep(500)
    const wakesBeforeDraft = countWakeApiRequests(apiLog)
    const pubDraft = runAgentWakeJson(
      stateDir,
      [
        'events',
        'publish',
        '--consumer',
        consumerId,
        '--idempotency-key',
        `live-draft-${runNonce}`,
        '--policy',
        'wake_if_open',
        '--kind',
        'conformance.external',
        '--occurred-at',
        new Date().toISOString(),
        '--subject-ref',
        'pr#102',
        '--summary',
        'Event while operator is typing draft',
      ],
      ['--as-producer', 'aw16-live-fixture'],
    )

    const draftDeferredDiag = await waitFor(() => {
      const diag = runAgentWakeJson(stateDir, ['wake', 'diagnostics', '--consumer', consumerId])
      return (diag.suppressed_attempts || []).find((a) => a.reason === 'draft')
    }, 8_000, 200)
    await sleep(1_000)
    const wakesDuringDraft = countWakeApiRequests(apiLog)
    const rowDraftDuring = (
      runAgentWakeJson(stateDir, ['events', 'list', '--consumer', consumerId, '--include-acked']).deliveries || []
    ).find((d) => d.delivery_id === pubDraft.delivery_id)
    if (!draftDeferredDiag || wakesDuringDraft !== wakesBeforeDraft || rowDraftDuring?.wake_status !== 'pending') {
      throw new Error(
        `Draft deferral check failed: deferred=${Boolean(draftDeferredDiag)} wakesDelta=${wakesDuringDraft - wakesBeforeDraft} status=${rowDraftDuring?.wake_status}`,
      )
    }

    // Clear composer draft -> deferred event wakes once and confirms.
    sendKeys(tmuxSession, ['C-u'])
    const confirmedDraft = await waitFor(() => {
      const list = runAgentWakeJson(stateDir, ['events', 'list', '--consumer', consumerId, '--include-acked'])
      return (list.deliveries || []).find((d) => d.delivery_id === pubDraft.delivery_id && d.wake_status === 'confirmed')
    }, 15_000, 200)
    if (!confirmedDraft) throw new Error('Deferred delivery did not wake after clearing draft')
    const wakesAfterDraftClear = countWakeApiRequests(apiLog)
    summary.steps.draftDeferralGate = {
      ok: true,
      deliveryId: pubDraft.delivery_id,
      deferredReason: draftDeferredDiag.reason,
      wakesWhileDraftPresent: wakesDuringDraft - wakesBeforeDraft,
      wakesAfterDraftCleared: wakesAfterDraftClear - wakesDuringDraft,
      finalWakeStatus: confirmedDraft.wake_status,
      ackedAt: confirmedDraft.acked_at,
    }

    // Step 4: Stop gate -> /agent-wake stop blocks wakes until a human composer turn clears Stop.
    sendKeys(tmuxSession, ['/agent-wake stop', 'Enter'])
    const stoppedDiag = await waitFor(() => {
      const diag = runAgentWakeJson(stateDir, ['wake', 'diagnostics', '--consumer', consumerId])
      return (diag.sessions || []).find((s) => s.session_stopped === true)
    }, 10_000, 200)
    if (!stoppedDiag) throw new Error('/agent-wake stop did not persist session_stopped=true')

    const wakesBeforeStop = countWakeApiRequests(apiLog)
    const pubStop = runAgentWakeJson(
      stateDir,
      [
        'events',
        'publish',
        '--consumer',
        consumerId,
        '--idempotency-key',
        `live-stop-${runNonce}`,
        '--policy',
        'wake_if_open',
        '--kind',
        'conformance.external',
        '--occurred-at',
        new Date().toISOString(),
        '--subject-ref',
        'pr#103',
        '--summary',
        'Event while session is stopped',
      ],
      ['--as-producer', 'aw16-live-fixture'],
    )
    await sleep(1_500)
    const wakesDuringStop = countWakeApiRequests(apiLog)
    const rowStopDuring = (
      runAgentWakeJson(stateDir, ['events', 'list', '--consumer', consumerId, '--include-acked']).deliveries || []
    ).find((d) => d.delivery_id === pubStop.delivery_id)
    if (wakesDuringStop !== wakesBeforeStop || rowStopDuring?.wake_status !== 'pending') {
      throw new Error(
        `Stop gate failed: wakesDelta=${wakesDuringStop - wakesBeforeStop} status=${rowStopDuring?.wake_status}`,
      )
    }

    // Human composer message clears Stop -> pending delivery wakes once and confirms.
    sendKeys(tmuxSession, ['Human message resuming after stop', 'Enter'])
    const stopCleared = await waitFor(() => {
      const diag = runAgentWakeJson(stateDir, ['wake', 'diagnostics', '--consumer', consumerId])
      return (diag.sessions || []).find((s) => s.session_stopped === false)
    }, 15_000, 200)
    const confirmedStop = await waitFor(() => {
      const list = runAgentWakeJson(stateDir, ['events', 'list', '--consumer', consumerId, '--include-acked'])
      return (list.deliveries || []).find((d) => d.delivery_id === pubStop.delivery_id && d.wake_status === 'confirmed')
    }, 15_000, 200)
    if (!stopCleared || !confirmedStop) {
      throw new Error('Human composer turn did not clear Stop and deliver pending wake')
    }
    const wakesAfterStopResume = countWakeApiRequests(apiLog)
    summary.steps.stopGateAndHumanRecovery = {
      ok: true,
      deliveryId: pubStop.delivery_id,
      wakesWhileStopped: wakesDuringStop - wakesBeforeStop,
      stopClearedByHumanTurn: true,
      wakesAfterHumanTurn: wakesAfterStopResume - wakesDuringStop,
      finalWakeStatus: confirmedStop.wake_status,
      ackedAt: confirmedStop.acked_at,
    }

    // Step 5: Clean exit detaches session lease.
    sendKeys(tmuxSession, ['/exit', 'Enter'])
    const detached = await waitFor(() => {
      const diag = runAgentWakeJson(stateDir, ['wake', 'diagnostics', '--consumer', consumerId])
      return (diag.sessions || []).every((s) => !s.owner_attachment_id)
    }, 10_000, 200)
    summary.steps.cleanDetach = { ok: Boolean(detached) }
    if (!detached) throw new Error('Clean /exit did not detach owner lease')

    console.log(JSON.stringify(summary, null, 2))
  } finally {
    try {
      run('tmux', tmuxArgs(['kill-session', '-t', tmuxSession]))
    } catch { /* already exited */ }
    try {
      mockProc.kill('SIGTERM')
    } catch { /* already exited */ }
    fs.rmSync(tmpDir, { recursive: true, force: true })
  }
}

main().catch((err) => {
  console.error(err?.stack || String(err))
  process.exit(1)
})
