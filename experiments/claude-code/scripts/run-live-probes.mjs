#!/usr/bin/env node
/**
 * Repeatable disposable-profile probe runner for AW-03 (Claude Code CLI).
 *
 * Uses a local loopback mock Anthropic Messages API and a disposable CLAUDE_CONFIG_DIR
 * so it requires zero real Anthropic credentials and incurs zero API spend.
 *
 * B19 test-control boundary:
 * - The WAKE TRANSPORT under test is strictly Mod background callback (`$.clock.every`)
 *   -> `$.prompt.submit({ text })` (zero keystrokes, zero transcript edits, zero permission bypass).
 * - In the interactive tmux section, `simulateHumanOperatorInFixture()` uses `tmux send-keys`
 *   ONLY to drive human-operator test setup and control (seeding sessions A/B, typing a draft,
 *   invoking `/branch`, `/resume`, `/clear`). Because the automated harness uses terminal input
 *   for fixture setup, it does NOT claim strict zero-keystroke manual compliance; see
 *   `experiments/claude-code/README.md` for manual zero-keystroke operator steps.
 *
 * Exits 0 only if every executed check passes; exits 1 if any assertion fails.
 *
 * Usage:
 *   node experiments/claude-code/scripts/run-live-probes.mjs [--claude /path/to/claude] [--skip-tmux]
 */
import { execFileSync, spawn } from 'node:child_process'
import crypto from 'node:crypto'
import fs from 'node:fs'
import os from 'node:os'
import path from 'node:path'
import { fileURLToPath } from 'node:url'

const __dirname = path.dirname(fileURLToPath(import.meta.url))
const expRoot = path.resolve(__dirname, '..')
const modDir = path.join(expRoot, 'mod')
const mockServerScript = path.join(__dirname, 'mock-anthropic-api.mjs')

function arg(name, fallback = '') {
  const idx = process.argv.indexOf(name)
  return idx >= 0 && process.argv[idx + 1] ? process.argv[idx + 1] : fallback
}

const claudeBin = arg('--claude', 'claude')
const skipTmux = process.argv.includes('--skip-tmux')
const sleep = (ms) => new Promise((r) => setTimeout(r, ms))

function run(cmd, args, opts = {}) {
  return execFileSync(cmd, args, { encoding: 'utf8', stdio: ['ignore', 'pipe', 'pipe'], ...opts })
}

function tmuxArgs(args) {
  const portalConf = '/exec-daemon/tmux.portal.conf'
  return fs.existsSync(portalConf) ? ['-f', portalConf, ...args] : args
}

function hasTmux() {
  try {
    run('tmux', ['-V'])
    return true
  } catch {
    return false
  }
}

function sha256File(filePath) {
  return crypto.createHash('sha256').update(fs.readFileSync(filePath)).digest('hex')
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

// B19: Used exclusively to simulate human operator actions in the test fixture
// (seeding chats, typing a draft, running slash commands) — NEVER as the wake transport.
function simulateHumanOperatorInFixture(tmuxSession, keys) {
  run('tmux', tmuxArgs(['send-keys', '-t', tmuxSession, ...keys]))
}

async function main() {
  const runNonce = crypto.randomBytes(4).toString('hex').toUpperCase()
  const version = run(claudeBin, ['--version']).trim()
  const tmpDir = fs.mkdtempSync(path.join(os.tmpdir(), 'aw03-claude-probe-'))
  const cfgDir = path.join(tmpDir, 'cfg')
  const workDir = path.join(tmpDir, 'work')
  const logDir = path.join(tmpDir, 'logs')
  const trigDir = path.join(tmpDir, 'triggers')
  const portFile = path.join(tmpDir, 'api-port')
  const apiLog = path.join(tmpDir, 'api-requests.jsonl')
  const permTarget = path.join(tmpDir, 'outside-perm.txt')
  fs.mkdirSync(cfgDir, { recursive: true })
  fs.mkdirSync(workDir, { recursive: true })
  fs.mkdirSync(logDir, { recursive: true })
  fs.mkdirSync(trigDir, { recursive: true })

  // Disposable pre-onboarded profile pointing at the local loopback mock API.
  const dummyKey = 'sk-ant-disposable-probe-key'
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

  const failures = []
  const skipped = []
  const checks = {}
  function recordCheck(group, name, ok, detail = undefined) {
    if (!checks[group]) checks[group] = {}
    checks[group][name] = detail === undefined ? Boolean(ok) : { ok: Boolean(ok), ...detail }
    if (!ok) failures.push({ group, name, detail: detail ?? null })
  }

  const mockProc = spawn(
    process.execPath,
    [mockServerScript, '--port-file', portFile, '--log-file', apiLog, '--perm-target', permTarget],
    { stdio: 'ignore' },
  )

  const tmuxSessions = []
  try {
    // 1. Offline Mod validation and unit tests (no keystrokes, no auth, no network).
    run(claudeBin, ['plugin', 'validate', '--strict', modDir])
    run(claudeBin, ['plugin', 'test', modDir])
    recordCheck('offlineMod', 'validateStrictAndUnitTests', true)

    const portReady = await waitFor(() => fs.existsSync(portFile), 5000, 100)
    if (!portReady) throw new Error('Mock Anthropic API failed to start')
    const port = fs.readFileSync(portFile, 'utf8').trim()

    const baseEnv = {
      ...process.env,
      CLAUDE_CONFIG_DIR: cfgDir,
      ANTHROPIC_BASE_URL: `http://127.0.0.1:${port}`,
      ANTHROPIC_API_KEY: dummyKey,
      CLAUDE_CODE_DISABLE_NONESSENTIAL_TRAFFIC: '1',
      CLAUDE_CODE_DISABLE_TERMINAL_TITLE: '1',
    }

    const slug = workDir.replace(/\//g, '-')

    // 2. Closed-session exact resume, fork, nonexistent UUID rejection, and B isolation.
    const closedSeedA = `CLOSED-SEED-A-${runNonce}`
    const closedSeedB = `CLOSED-SEED-B-${runNonce}`
    const closedWakeMarker = `WAKE-CLOSED-RESUME-${runNonce}`
    const forkMarker = `WAKE-FORK-${runNonce}`

    const seedA = JSON.parse(run(claudeBin, ['-p', closedSeedA, '--output-format', 'json'], { cwd: workDir, env: baseEnv }))
    const seedB = JSON.parse(run(claudeBin, ['-p', closedSeedB, '--output-format', 'json'], { cwd: workDir, env: baseEnv }))
    const idA = seedA.session_id
    const idB = seedB.session_id

    const closedBFile = path.join(cfgDir, 'projects', slug, `${idB}.jsonl`)
    const closedBHashBefore = sha256File(closedBFile)
    const closedBReqsBefore = readJsonl(apiLog).filter((r) =>
      (r.userHistoryPreviews || []).some((t) => t.includes(closedSeedB)),
    ).length

    const resumedA = JSON.parse(
      run(claudeBin, ['-p', '--resume', idA, closedWakeMarker, '--output-format', 'json'], {
        cwd: workDir,
        env: baseEnv,
      }),
    )
    const closedBHashAfter = sha256File(closedBFile)
    const apiAfterResume = readJsonl(apiLog)
    const resumeReq = apiAfterResume.find((r) => (r.lastUserPreview || '').includes(closedWakeMarker))
    const closedBReqsAfter = apiAfterResume.filter((r) =>
      (r.userHistoryPreviews || []).some((t) => t.includes(closedSeedB)),
    ).length

    recordCheck('closedSessionResume', 'exactIdPreserved', resumedA.session_id === idA && !resumedA.is_error)
    recordCheck(
      'closedSessionResume',
      'markerCorrelatedToSessionAInMockApi',
      Boolean(resumeReq) &&
        (resumeReq.userHistoryPreviews || []).some((t) => t.includes(closedSeedA)) &&
        !(resumeReq.userHistoryPreviews || []).some((t) => t.includes(closedSeedB)),
      { mockSeq: resumeReq?.seq ?? null },
    )
    recordCheck(
      'closedSessionResume',
      'sessionBUntouchedBytesAndZeroRequests',
      closedBHashBefore === closedBHashAfter && closedBReqsBefore === closedBReqsAfter,
    )

    const forkedA = JSON.parse(
      run(claudeBin, ['-p', '--resume', idA, '--fork-session', forkMarker, '--output-format', 'json'], {
        cwd: workDir,
        env: baseEnv,
      }),
    )
    recordCheck(
      'closedSessionResume',
      'forkCreatedNewId',
      forkedA.session_id !== idA && forkedA.session_id !== idB && !forkedA.is_error,
    )

    const missingUuid = '00000000-0000-4000-8000-000000000099'
    const apiCountBeforeMissing = readJsonl(apiLog).length
    let missingRc = 0
    let missingOutput = ''
    try {
      run(claudeBin, ['-p', '--resume', missingUuid, 'hi', '--output-format', 'json'], {
        cwd: workDir,
        env: baseEnv,
      })
    } catch (err) {
      missingRc = typeof err.status === 'number' ? err.status : 1
      missingOutput = `${err.stdout ?? ''}${err.stderr ?? ''}`.trim()
    }
    const apiCountAfterMissing = readJsonl(apiLog).length
    recordCheck(
      'closedSessionResume',
      'missingUuidRejectedWithoutProviderRequest',
      missingRc !== 0 &&
        missingOutput.includes(`No conversation found with session ID: ${missingUuid}`) &&
        apiCountBeforeMissing === apiCountAfterMissing,
      { exitCode: missingRc, messageMatched: missingOutput.includes(missingUuid) },
    )

    // 3. Interactive same-chat idle wake + marker/turnId/provider correlation + B isolation + live races.
    if (skipTmux) {
      skipped.push({ section: 'interactiveTmux', reason: '--skip-tmux flag passed' })
    } else if (!hasTmux()) {
      skipped.push({ section: 'interactiveTmux', reason: 'tmux binary not available on PATH' })
    } else {
      const sA = `aw03-a-${process.pid}`
      const sB = `aw03-b-${process.pid}`
      tmuxSessions.push(sA, sB)
      const launch = (sessName, tag) => {
        const cmd = [
          `WAKE_PROBE_TAG=${tag}`,
          `WAKE_PROBE_LOG_DIR=${logDir}`,
          `WAKE_PROBE_TRIGGER_DIR=${trigDir}`,
          `CLAUDE_CONFIG_DIR=${cfgDir}`,
          `ANTHROPIC_BASE_URL=http://127.0.0.1:${port}`,
          `ANTHROPIC_API_KEY=${dummyKey}`,
          `CLAUDE_CODE_DISABLE_NONESSENTIAL_TRAFFIC=1`,
          `CLAUDE_CODE_DISABLE_TERMINAL_TITLE=1`,
          `${claudeBin} --permission-mode default --plugin-dir ${modDir}`,
        ].join(' ')
        run('tmux', tmuxArgs(['new-session', '-d', '-s', sessName, '-x', '120', '-y', '36', '-c', workDir, cmd]))
      }

      launch(sA, 'procA')
      launch(sB, 'procB')
      const logA = path.join(logDir, 'procA.jsonl')
      const logB = path.join(logDir, 'procB.jsonl')
      const started = await waitFor(
        () =>
          readJsonl(logA).some((e) => e.event === 'session.start') &&
          readJsonl(logB).some((e) => e.event === 'session.start'),
        15000,
      )
      if (!started) throw new Error('Interactive Claude Code sessions failed to emit session.start')

      const liveIdA = readJsonl(logA).find((e) => e.event === 'session.start').sid
      const liveIdB = readJsonl(logB).find((e) => e.event === 'session.start').sid
      const liveSeedA = `LIVE-SEED-A-${runNonce}`
      const liveSeedB = `LIVE-SEED-B-${runNonce}`

      // Fixture setup: seed both saved sessions A and B in the same directory.
      simulateHumanOperatorInFixture(sA, [liveSeedA, 'Enter'])
      simulateHumanOperatorInFixture(sB, [liveSeedB, 'Enter'])
      await waitFor(
        () =>
          readJsonl(logA).some((e) => e.event === 'turn.complete') &&
          readJsonl(logA).filter((e) => e.event === 'session.state').at(-1)?.status === 'idle' &&
          readJsonl(logB).some((e) => e.event === 'turn.complete') &&
          readJsonl(logB).filter((e) => e.event === 'session.state').at(-1)?.status === 'idle',
        15000,
      )
      // Allow B's seed-turn transcript tail flush to settle before snapshotting B's SHA-256.
      await sleep(600)

      const liveBFile = path.join(cfgDir, 'projects', slug, `${liveIdB}.jsonl`)
      const bHashBefore = sha256File(liveBFile)
      const bReqsBefore = readJsonl(apiLog).filter((r) =>
        (r.userHistoryPreviews || []).some((t) => t.includes(liveSeedB)),
      ).length

      // 3a. Attributed idle wake targeting ONLY Session A via Mod background callback (zero keystrokes).
      const wakeA1Marker = `WAKE-IDLE-A1-${runNonce}`
      fs.writeFileSync(
        path.join(trigDir, `${liveIdA}.json`),
        JSON.stringify({ id: 'live-1', action: 'submit_guarded', text: `External event: ${wakeA1Marker}` }),
      )
      const wakeA1Turn = await waitFor(() => {
        const evs = readJsonl(logA)
        const start = evs.find((e) => e.event === 'turn.start' && (e.textPreview || '').includes(wakeA1Marker))
        if (!start) return null
        const complete = evs.find((e) => e.event === 'turn.complete' && e.turnId === start.turnId)
        return complete ? { start, complete } : null
      }, 15000)

      const evsAfterA1 = readJsonl(logA)
      const apiAfterA1 = readJsonl(apiLog)
      const bHashAfter = sha256File(liveBFile)
      const bReqsAfter = apiAfterA1.filter((r) =>
        (r.userHistoryPreviews || []).some((t) => t.includes(liveSeedB)),
      ).length
      const wakeA1Step = wakeA1Turn
        ? evsAfterA1.find((e) => e.event === 'turn.step.begin' && e.turnId === wakeA1Turn.start.turnId)
        : null
      const wakeA1Resolved = evsAfterA1.find((e) => e.event === 'submit.resolved' && e.triggerId === 'live-1')
      const wakeA1ApiReq = apiAfterA1.find((r) => (r.lastUserPreview || '').includes(wakeA1Marker))

      recordCheck(
        'interactiveTmux',
        'idleWakeCorrelatedTurnIdAndMockProviderRequest',
        Boolean(wakeA1Turn && wakeA1Step && wakeA1Resolved && !wakeA1Resolved.res?.drop && wakeA1ApiReq) &&
          (wakeA1ApiReq.lastUserPreview || '').includes('The wake-probe plugin sent a message:') &&
          (wakeA1ApiReq.userHistoryPreviews || []).some((t) => t.includes(liveSeedA)) &&
          !(wakeA1ApiReq.userHistoryPreviews || []).some((t) => t.includes(liveSeedB)),
        { turnId: wakeA1Turn?.start?.turnId ?? null, mockSeq: wakeA1ApiReq?.seq ?? null },
      )
      recordCheck(
        'interactiveTmux',
        'sessionBUntouchedBytesAndZeroRequests',
        bHashBefore === bHashAfter && bReqsBefore === bReqsAfter,
      )

      // 3b. Live input race: arm delayed wake while composer is empty, then type a draft before final pre-submit gate.
      const draftRaceMarker = `WAKE-DRAFT-RACE-${runNonce}`
      fs.writeFileSync(
        path.join(trigDir, `${liveIdA}.json`),
        JSON.stringify({
          id: 'live-draft-race',
          action: 'submit_guarded',
          delayMs: 900,
          oneShot: true,
          text: draftRaceMarker,
        }),
      )
      await sleep(350)
      simulateHumanOperatorInFixture(sA, ['draft typed mid-race'])
      const draftDeferred = await waitFor(
        () =>
          readJsonl(logA).some(
            (e) =>
              e.event === 'trigger.deferred' &&
              e.triggerId === 'live-draft-race' &&
              (e.reason === 'non_empty_draft_pre_submit' || e.reason === 'non_empty_draft'),
          ),
        8000,
      )
      const draftRaceApiReqs = readJsonl(apiLog).filter((r) => (r.lastUserPreview || '').includes(draftRaceMarker))
      recordCheck(
        'interactiveTmux',
        'inputRaceDeferredAtFinalGateWithZeroProviderRequests',
        Boolean(draftDeferred) && draftRaceApiReqs.length === 0,
      )
      simulateHumanOperatorInFixture(sA, ['C-u'])
      await sleep(400)

      // 3c. Live session-switch race: arm delayed wake on A, then /branch mid-delay -> aborted without provider request.
      const switchRaceMarker = `WAKE-SWITCH-RACE-${runNonce}`
      fs.writeFileSync(
        path.join(trigDir, `${liveIdA}.json`),
        JSON.stringify({
          id: 'live-switch-race',
          action: 'submit_guarded',
          delayMs: 900,
          oneShot: true,
          text: switchRaceMarker,
        }),
      )
      await sleep(350)
      simulateHumanOperatorInFixture(sA, ['/branch', 'Enter'])
      const switchAborted = await waitFor(
        () =>
          readJsonl(logA).some((e) => e.event === 'session.load.after') &&
          readJsonl(logA).some((e) => e.event === 'trigger.aborted_session_changed' && e.triggerId === 'live-switch-race'),
        10000,
      )
      const switchRaceApiReqs = readJsonl(apiLog).filter((r) => (r.lastUserPreview || '').includes(switchRaceMarker))
      recordCheck(
        'interactiveTmux',
        'sessionSwitchRaceAbortedWithZeroProviderRequests',
        Boolean(switchAborted) && switchRaceApiReqs.length === 0,
      )

      // 3d. Rebind across /resume <liveIdA> -> wake A again (correlated to A + turnId + mock API) -> /clear.
      const loadsBeforeResume = readJsonl(logA).filter((e) => e.event === 'session.load.after').length
      simulateHumanOperatorInFixture(sA, [`/resume ${liveIdA}`, 'Enter'])
      await waitFor(
        () => readJsonl(logA).filter((e) => e.event === 'session.load.after').length > loadsBeforeResume,
        10000,
      )
      await waitFor(() => {
        const states = readJsonl(logA).filter((e) => e.event === 'session.state')
        return states.at(-1)?.status === 'idle'
      }, 5000)

      const afterResumeMarker = `WAKE-AFTER-INPROC-RESUME-${runNonce}`
      fs.writeFileSync(
        path.join(trigDir, `${liveIdA}.json`),
        JSON.stringify({ id: 'live-after-resume', action: 'submit_guarded', text: afterResumeMarker }),
      )
      const resumedTurn = await waitFor(() => {
        const evs = readJsonl(logA)
        const start = evs.find((e) => e.event === 'turn.start' && (e.textPreview || '').includes(afterResumeMarker))
        if (!start) return null
        const complete = evs.find((e) => e.event === 'turn.complete' && e.turnId === start.turnId)
        return complete ? { start, complete } : null
      }, 15000)

      const loadsBeforeClear = readJsonl(logA).filter((e) => e.event === 'session.load.after').length
      simulateHumanOperatorInFixture(sA, ['/clear', 'Enter'])
      const cleared = await waitFor(
        () => readJsonl(logA).filter((e) => e.event === 'session.load.after').length > loadsBeforeClear,
        10000,
      )

      const afterResumeApiReq = readJsonl(apiLog).find((r) => (r.lastUserPreview || '').includes(afterResumeMarker))
      recordCheck(
        'interactiveTmux',
        'reboundAcrossBranchResumeClearWithCorrelatedWake',
        Boolean(resumedTurn && cleared && afterResumeApiReq) &&
          (afterResumeApiReq.userHistoryPreviews || []).some((t) => t.includes(liveSeedA)),
        { turnId: resumedTurn?.start?.turnId ?? null, mockSeq: afterResumeApiReq?.seq ?? null },
      )
    }

    const summary = {
      claudeVersion: version,
      runNonce,
      passed: failures.length === 0,
      fixtureControl: {
        usesTmuxSendKeysForTestSetupOnly: skipped.every((s) => s.section !== 'interactiveTmux'),
        wakeTransportUsesKeystrokes: false,
        strictZeroKeystrokeManualCompliance: false,
      },
      checks,
      skipped,
      failures,
    }
    process.stdout.write(JSON.stringify(summary, null, 2) + '\n')
    if (failures.length > 0) process.exitCode = 1
  } finally {
    for (const s of tmuxSessions) {
      try {
        run('tmux', tmuxArgs(['kill-session', '-t', s]))
      } catch {
        // Already exited.
      }
    }
    mockProc.kill('SIGTERM')
    await sleep(400)
    fs.rmSync(tmpDir, { recursive: true, force: true, maxRetries: 5, retryDelay: 100 })
  }
}

main().catch((err) => {
  console.error(err)
  process.exit(1)
})
