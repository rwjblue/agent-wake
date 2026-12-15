const POLL_INTERVAL_MS = 250

let boundSessionId = null
let procTag = 'probe'
let logDir = ''
let triggerDir = ''
let logChain = Promise.resolve()
let handled = new Set()
let inFlight = new Set()
let pollHandle = null

function record($, event, data) {
  if (!logDir) return Promise.resolve()
  const p = logChain
    .then(async () => {
      const ts = await $.clock.now()
      let sid = ''
      try {
        sid = await $.session.id()
      } catch {
        sid = ''
      }
      const path = `${logDir}/${procTag}.jsonl`
      let existing = ''
      try {
        existing = await $.fs.read(path)
      } catch {
        existing = ''
      }
      const line = JSON.stringify({ ts, proc: procTag, sid, bound: boundSessionId, event, ...data }) + '\n'
      await $.fs.write(path, existing + line)
    })
    .catch(() => {})
  logChain = p
  return p
}

async function readDraftFailClosed($) {
  try {
    const draft = await $.prompt.read()
    if (!draft || typeof draft.text !== 'string') {
      return { ok: false, reason: 'draft_read_invalid' }
    }
    return { ok: true, draft }
  } catch (err) {
    return { ok: false, reason: 'draft_read_failed', error: String(err?.message ?? err) }
  }
}

async function claimLease($, sid) {
  const key = `lease:${sid}`
  const current = await $.store.get(key, { isVersioned: true })
  if (current.value === undefined) {
    const res = await $.store.set(key, { owner: procTag }, { ifVersion: current.version })
    return { acquired: Boolean(res.isSet), owner: res.isSet ? procTag : 'contended', version: res.version }
  }
  return {
    acquired: current.value?.owner === procTag,
    owner: current.value?.owner ?? 'unknown',
    version: current.version,
  }
}

async function checkTrigger($) {
  if (!triggerDir || !boundSessionId) return
  let sid
  try {
    sid = await $.session.id()
  } catch {
    return
  }
  if (sid !== boundSessionId) return

  const triggerPath = `${triggerDir}/${sid}.json`
  if (!(await $.fs.exists(triggerPath))) return

  let cmd
  try {
    cmd = JSON.parse(await $.fs.read(triggerPath))
  } catch {
    return
  }
  if (!cmd?.id || handled.has(cmd.id) || inFlight.has(cmd.id)) return

  inFlight.add(cmd.id)
  try {
    const info = await $.session.info()
    const initialDraft = await readDraftFailClosed($)

    if (cmd.action === 'inspect') {
      handled.add(cmd.id)
      const turns = await $.session.turns()
      await record($, 'trigger.inspect', {
        triggerId: cmd.id,
        info,
        draft: initialDraft.ok ? initialDraft.draft : null,
        draftReadOk: initialDraft.ok,
        turns,
      })
      return
    }

    if (cmd.action === 'claim_lease') {
      handled.add(cmd.id)
      const lease = await claimLease($, sid)
      await record($, 'trigger.lease', { triggerId: cmd.id, lease })
      return
    }

    if (cmd.action === 'send_peer') {
      handled.add(cmd.id)
      const sent = await $.session.send({ to: { sessionId: cmd.targetSessionId }, text: cmd.text })
      await record($, 'trigger.peer_send', { triggerId: cmd.id, targetSessionId: cmd.targetSessionId, sent })
      return
    }

    if (cmd.action === 'submit_guarded') {
      if (info.state?.status !== 'idle') {
        await record($, 'trigger.deferred', { triggerId: cmd.id, reason: 'not_idle', state: info.state })
        $.ui.status(`deferred: ${info.state?.status ?? 'unknown'}`)
        return
      }
      if (!initialDraft.ok) {
        await record($, 'trigger.deferred', { triggerId: cmd.id, reason: initialDraft.reason })
        $.ui.status('deferred: draft unreadable')
        return
      }
      if (initialDraft.draft.text.length > 0) {
        await record($, 'trigger.deferred', {
          triggerId: cmd.id,
          reason: 'non_empty_draft',
          draftLength: initialDraft.draft.text.length,
        })
        $.ui.status(`deferred: draft (${initialDraft.draft.text.length} chars)`)
        return
      }
    }

    if (cmd.delayMs > 0) {
      await $.clock.sleep(cmd.delayMs)
    }

    // Re-check session identity on EVERY submission path immediately before calling $.prompt.submit.
    let sidFinal
    try {
      sidFinal = await $.session.id()
    } catch {
      await record($, 'trigger.aborted_session_changed', { triggerId: cmd.id, expected: sid, actual: null })
      if (cmd.oneShot) handled.add(cmd.id)
      return
    }
    if (sidFinal !== sid || sidFinal !== boundSessionId) {
      await record($, 'trigger.aborted_session_changed', {
        triggerId: cmd.id,
        expected: sid,
        bound: boundSessionId,
        actual: sidFinal,
      })
      if (cmd.oneShot) handled.add(cmd.id)
      return
    }

    // Re-check readiness and draft immediately before submit and gate on the final read (fail-closed).
    const finalDraft = await readDraftFailClosed($)
    if (cmd.action === 'submit_guarded') {
      const finalInfo = await $.session.info()
      if (finalInfo.state?.status !== 'idle') {
        await record($, 'trigger.deferred', {
          triggerId: cmd.id,
          reason: 'not_idle_pre_submit',
          state: finalInfo.state,
        })
        $.ui.status(`deferred: ${finalInfo.state?.status ?? 'unknown'}`)
        if (cmd.oneShot) handled.add(cmd.id)
        return
      }
      if (!finalDraft.ok) {
        await record($, 'trigger.deferred', { triggerId: cmd.id, reason: finalDraft.reason })
        $.ui.status('deferred: draft unreadable')
        if (cmd.oneShot) handled.add(cmd.id)
        return
      }
      if (finalDraft.draft.text.length > 0) {
        await record($, 'trigger.deferred', {
          triggerId: cmd.id,
          reason: 'non_empty_draft_pre_submit',
          draftLength: finalDraft.draft.text.length,
        })
        $.ui.status(`deferred: draft (${finalDraft.draft.text.length} chars)`)
        if (cmd.oneShot) handled.add(cmd.id)
        return
      }
    }

    handled.add(cmd.id)
    const draftLength = finalDraft.ok ? finalDraft.draft.text.length : -1
    await record($, 'submit.calling', { triggerId: cmd.id, state: info.state, draftLength, textPreview: String(cmd.text).slice(0, 120) })
    try {
      const res = await $.prompt.submit({ text: cmd.text })
      const afterDraft = await readDraftFailClosed($)
      await record($, 'submit.resolved', {
        triggerId: cmd.id,
        res,
        draftLengthAfter: afterDraft.ok ? afterDraft.draft.text.length : -1,
      })
    } catch (err) {
      await record($, 'submit.rejected', { triggerId: cmd.id, error: String(err?.message ?? err) })
    }
  } finally {
    inFlight.delete(cmd.id)
  }
}

export function register(on) {
  on('session.start', async ($, e, next) => {
    procTag = (await $.env.get('WAKE_PROBE_TAG')) || 'probe'
    logDir = (await $.env.get('WAKE_PROBE_LOG_DIR')) || ''
    triggerDir = (await $.env.get('WAKE_PROBE_TRIGGER_DIR')) || ''

    const result = await next(e)
    try {
      boundSessionId = await $.session.id()
      await $.store.set('boundSessionId', boundSessionId)
      await record($, 'session.start', { surface: e.surface, isInteractive: e.isInteractive, cwd: e.cwd })
      if (!pollHandle && triggerDir) {
        pollHandle = $.clock.every(POLL_INTERVAL_MS, () => {
          void checkTrigger($)
        })
      }
    } catch {
      // Never block session startup if probe telemetry fails.
    }
    return result
  })

  on('session.load', async ($, e, next) => {
    await record($, 'session.load.before', {
      targetId: e.id ?? null,
      hasMessages: e.messages !== undefined,
      messageCount: e.messages?.length ?? null,
    })
    const result = await next(e)
    try {
      boundSessionId = result?.id ?? (await $.session.id())
      await $.store.set('boundSessionId', boundSessionId)
      await record($, 'session.load.after', { newId: boundSessionId })
    } catch {
      // Never break in-process session switch.
    }
    return result
  })

  on('session.end', async ($, e, next) => {
    await record($, 'session.end', { reason: e.reason, sessionId: e.sessionId, resume: e.resume ?? null })
    if (e.reason === 'prompt_input_exit' || e.reason === 'logout' || e.reason === 'unload') {
      boundSessionId = null
      pollHandle?.clear?.()
      pollHandle = null
    }
    return next(e)
  })

  on('session.state', async ($, e, next) => {
    await record($, 'session.state', { status: e.status, waitingFor: e.waitingFor ?? null })
    return next(e)
  })

  on('session.stop', async ($, e, next) => {
    await record($, 'session.stop', { isTurnRunning: e.isTurnRunning, source: e.source, via: e.via })
    return next(e)
  })

  on('session.receive', async ($, e, next) => {
    await record($, 'session.receive', { origin: e.origin, length: e.text.length })
    return next(e)
  })

  on('prompt.submit', async ($, e, next) => {
    await record($, 'prompt.submit.enter', { origin: e.origin, wait: e.wait ?? null, isMeta: e.isMeta ?? null })
    const result = await next(e)
    await record($, 'prompt.submit.settled', { origin: e.origin, dropped: Boolean(result?.drop) })
    return result
  })

  on('turn.start', async ($, e, next) => {
    await record($, 'turn.start', { turnId: e.turnId, textPreview: e.text.slice(0, 300) })
    return next(e)
  })

  on('turn.step', async function* ($, e, next) {
    await record($, 'turn.step.begin', { turnId: e.turnId, index: e.index, model: e.model, messageCount: e.messageCount })
    const result = yield* next(e)
    await record($, 'turn.step.end', { turnId: e.turnId, index: e.index, stopReason: result.stopReason })
    return result
  })

  on('turn.complete', async ($, e, next) => {
    await record($, 'turn.complete', { turnId: e.turnId, reason: e.reason, isAborted: e.isAborted })
    return next(e)
  })

  on('command.run', async ($, e, next) => {
    if (e.command !== 'wake-probe-status') return next(e)
    const info = await $.session.info()
    const draftRes = await readDraftFailClosed($)
    const sid = await $.session.id()
    return {
      text: JSON.stringify({
        boundSessionId,
        currentSessionId: sid,
        status: info.state?.status ?? 'unknown',
        waitingFor: info.state?.waitingFor ?? null,
        draftLength: draftRes.ok ? draftRes.draft.text.length : null,
        draftReadOk: draftRes.ok,
      }),
    }
  })
}
