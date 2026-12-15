const DEFAULT_PROBE_DIR = '/tmp/aw20-desktop-probe'
const DEFAULT_POLL_MS = 1500
const COMMAND_NAME = 'wake-probe-status'
const CONFIRMED_PHASES = new Set(['submitted', 'notified', 'context_injected'])

function parsePollMs(raw) {
  const parsed = Number.parseInt(raw ?? '', 10)
  return Number.isFinite(parsed) && parsed >= 50 ? parsed : DEFAULT_POLL_MS
}

function storeKeyFor(sessionId) {
  return `wake:claim:${sessionId}`
}

function parseJsonSafe(raw) {
  try {
    return JSON.parse(raw)
  } catch {
    return null
  }
}

function createContext() {
  return {
    probeDir: DEFAULT_PROBE_DIR,
    pollMs: DEFAULT_POLL_MS,
    sessionId: '',
    entrypoint: 'unknown',
    hasMessagingSocket: false,
    startSnapshot: null,
    latestState: null,
    stoppedByUser: false,
    lastConfirmedId: null,
    lastRenderedSurface: null,
    pendingNextTurnContext: null,
    pendingByMarker: new Map(),
    activeTurnByTurnId: new Map(),
    attemptSeq: 0,
    timer: null,
    polling: false,
    logBuffer: '',
    attachedSurfaces: new Set(),
  }
}

function resetSessionState(ctx, nextSessionId) {
  ctx.sessionId = nextSessionId
  ctx.lastConfirmedId = null
  ctx.pendingNextTurnContext = null
  ctx.pendingByMarker.clear()
  ctx.activeTurnByTurnId.clear()
  ctx.stoppedByUser = false
  ctx.logBuffer = ''
}

function eventsPath(ctx, sessionId = ctx.sessionId) {
  return `${ctx.probeDir}/events/${sessionId}.jsonl`
}

function sessionPath(ctx, sessionId = ctx.sessionId) {
  return `${ctx.probeDir}/sessions/${sessionId}.json`
}

function inboxPath(ctx, sessionId = ctx.sessionId) {
  return `${ctx.probeDir}/inbox/${sessionId}.json`
}

function receiptPath(ctx, eventId) {
  return `${ctx.probeDir}/receipts/${eventId}.json`
}

function isEventSuppressed(record, eventId) {
  if (!record || typeof record !== 'object') return false
  if (record.prevConfirmedId === eventId) return true
  if (record.eventId === eventId && record.phase !== 'released') return true
  return false
}

function prevConfirmedFrom(record) {
  if (!record || typeof record !== 'object') return null
  if (CONFIRMED_PHASES.has(record.phase) && typeof record.eventId === 'string') {
    return record.eventId
  }
  return typeof record.prevConfirmedId === 'string' ? record.prevConfirmedId : null
}

async function appendLog($, ctx, kind, data) {
  if (!ctx.sessionId) return
  const ts = await $.clock.now()
  const entry = JSON.stringify({ ts, sessionId: ctx.sessionId, kind, ...data })
  ctx.logBuffer += `${entry}\n`
  try {
    await $.fs.write(eventsPath(ctx), ctx.logBuffer)
  } catch {
    // Probe logging must never break session hooks.
  }
}

async function writeReceipt($, ctx, eventId, payload, sessionId = ctx.sessionId) {
  if (!eventId) return
  const ts = await $.clock.now()
  try {
    await $.fs.write(
      receiptPath(ctx, eventId),
      JSON.stringify({ ts, sessionId, eventId, ...payload }, null, 2) + '\n',
    )
  } catch {
    // Ignore write failures in sandboxed environments.
  }
}

async function writeSessionRecord($, ctx, active, extra = {}) {
  if (!ctx.sessionId) return
  const ts = await $.clock.now()
  let surfaces = []
  try {
    surfaces = [...(await $.session.surfaces())]
  } catch {
    surfaces = [...ctx.attachedSurfaces]
  }
  try {
    await $.fs.write(
      sessionPath(ctx),
      JSON.stringify(
        {
          sessionId: ctx.sessionId,
          active,
          updatedAt: ts,
          entrypoint: ctx.entrypoint,
          hasMessagingSocket: ctx.hasMessagingSocket,
          startSnapshot: ctx.startSnapshot,
          surfaces,
          attachedSurfaces: [...ctx.attachedSurfaces],
          lastRenderedSurface: ctx.lastRenderedSurface,
          state: ctx.latestState,
          stoppedByUser: ctx.stoppedByUser,
          lastConfirmedId: ctx.lastConfirmedId,
          ...extra,
        },
        null,
        2,
      ) + '\n',
    )
  } catch {
    // Ignore write failures in sandboxed environments.
  }
}

async function readClaim($, sessionId) {
  try {
    const held = await $.store.get(storeKeyFor(sessionId), { isVersioned: true })
    return {
      ok: true,
      value: held?.value && typeof held.value === 'object' ? held.value : null,
      version: typeof held?.version === 'number' ? held.version : 0,
    }
  } catch (err) {
    return {
      ok: false,
      value: null,
      version: 0,
      error: err instanceof Error ? err.message : String(err),
    }
  }
}

async function reserveClaim($, sessionId, eventId, nonce, held) {
  const prevConfirmedId = prevConfirmedFrom(held.value)
  try {
    const res = await $.store.set(
      storeKeyFor(sessionId),
      {
        eventId,
        phase: 'reserved',
        nonce,
        prevConfirmedId,
      },
      { ifVersion: held.version },
    )
    return {
      isSet: Boolean(res?.isSet),
      version: typeof res?.version === 'number' ? res.version : held.version,
      prevConfirmedId,
    }
  } catch {
    return { isSet: false, version: held.version, prevConfirmedId }
  }
}

async function transitionClaim($, sessionId, eventId, phase, nonce, prevConfirmedId, expectedVersion) {
  try {
    const res = await $.store.set(
      storeKeyFor(sessionId),
      {
        eventId,
        phase,
        nonce,
        prevConfirmedId,
      },
      { ifVersion: expectedVersion },
    )
    return {
      isSet: Boolean(res?.isSet),
      version: typeof res?.version === 'number' ? res.version : expectedVersion,
    }
  } catch {
    return { isSet: false, version: expectedVersion }
  }
}

async function readDraftSafe($) {
  try {
    const box = await $.prompt.read()
    if (!box || typeof box !== 'object' || typeof box.text !== 'string') {
      return {
        status: 'unknown',
        text: null,
        cursor: null,
        error: 'invalid_prompt_box',
      }
    }
    const hasDraft = box.text.trim().length > 0
    return {
      status: hasDraft ? 'known_present' : 'known_empty',
      text: box.text,
      cursor: typeof box.cursor === 'number' ? box.cursor : 0,
      error: null,
    }
  } catch (err) {
    return {
      status: 'unknown',
      text: null,
      cursor: null,
      error: err instanceof Error ? err.message : String(err),
    }
  }
}

async function readInbox($, ctx, sessionId) {
  try {
    const raw = await $.fs.read(inboxPath(ctx, sessionId))
    return parseJsonSafe(raw)
  } catch {
    return null
  }
}

async function syncLiveSessionId($, ctx) {
  try {
    const liveId = await $.session.id()
    if (typeof liveId === 'string' && liveId.length > 0) {
      return liveId
    }
  } catch {
    // Fall through to null so caller fails closed.
  }
  return null
}

async function pollOnce($, ctx) {
  if (ctx.polling || !ctx.sessionId) return
  ctx.polling = true
  try {
    const preReadSessionId = await syncLiveSessionId($, ctx)
    if (!preReadSessionId) return
    if (preReadSessionId !== ctx.sessionId) {
      const previousSessionId = ctx.sessionId
      resetSessionState(ctx, preReadSessionId)
      await appendLog($, ctx, 'session.switched', {
        previousSessionId,
        liveSessionId: preReadSessionId,
      })
      await writeSessionRecord($, ctx, true)
    }

    const targetSessionId = ctx.sessionId
    const msg = await readInbox($, ctx, targetSessionId)
    if (!msg || typeof msg !== 'object') return
    const eventId = typeof msg.eventId === 'string' ? msg.eventId.trim() : ''
    const text = typeof msg.text === 'string' ? msg.text : ''
    const mode = typeof msg.mode === 'string' ? msg.mode : 'wake'
    if (!eventId || !text) return

    if (msg.targetSessionId && msg.targetSessionId !== targetSessionId) {
      await appendLog($, ctx, 'wake.ignored.wrong_session', {
        eventId,
        targetSessionId: msg.targetSessionId,
      })
      return
    }

    const held = await readClaim($, targetSessionId)
    if (!held.ok) {
      await appendLog($, ctx, 'wake.deferred.store_unreadable', {
        eventId,
        error: held.error,
      })
      await writeReceipt($, ctx, eventId, {
        status: 'deferred',
        reason: 'store_unreadable',
      }, targetSessionId)
      return
    }

    if (isEventSuppressed(held.value, eventId) || ctx.lastConfirmedId === eventId) {
      return
    }
    if (held.value?.phase === 'reserved' || held.value?.phase === 'uncertain') {
      await appendLog($, ctx, 'wake.deferred.claim_active', {
        eventId,
        blockingEventId: held.value.eventId ?? null,
        blockingPhase: held.value.phase,
      })
      return
    }

    const now = await $.clock.now()
    const nonce = `${now}-${++ctx.attemptSeq}`

    if (mode === 'notify') {
      const claim = await reserveClaim($, targetSessionId, eventId, nonce, held)
      if (!claim.isSet) {
        await appendLog($, ctx, 'notify.skipped.cas_conflict', { eventId })
        return
      }
      const title = typeof msg.title === 'string' ? msg.title : 'AW-20 Wake Probe'
      const notifyResult = await $.ui.notify(text, { title })
      if (!notifyResult.isSent) {
        $.ui.toast(`[aw20-probe] ${text}`)
        $.ui.status(`aw20-probe: ${text}`)
      }
      ctx.lastConfirmedId = eventId
      await transitionClaim(
        $,
        targetSessionId,
        eventId,
        'notified',
        nonce,
        claim.prevConfirmedId,
        claim.version,
      )
      await appendLog($, ctx, 'notify.result', { eventId, notifyResult })
      await writeReceipt($, ctx, eventId, {
        status: 'notified',
        mode,
        notifyResult,
        fallbackUsed: !notifyResult.isSent,
      }, targetSessionId)
      await writeSessionRecord($, ctx, true)
      return
    }

    if (mode === 'next-turn-context') {
      if (ctx.pendingNextTurnContext?.eventId === eventId) return
      ctx.pendingNextTurnContext = {
        eventId,
        sessionId: targetSessionId,
        text,
        nonce,
      }
      await appendLog($, ctx, 'context.stashed', { eventId })
      await writeReceipt($, ctx, eventId, {
        status: 'stashed_for_next_turn',
        mode,
      }, targetSessionId)
      return
    }

    // Default mode: "wake" (same-chat idle wake via $.prompt.submit)
    const info = await $.session.info()
    const state = info?.state ?? ctx.latestState
    ctx.latestState = state ?? ctx.latestState

    if (state && state.status !== 'idle') {
      await appendLog($, ctx, 'wake.deferred.state', {
        eventId,
        status: state.status,
        waitingFor: state.waitingFor ?? null,
      })
      await writeReceipt($, ctx, eventId, {
        status: 'deferred',
        reason: `session_${state.status}`,
        waitingFor: state.waitingFor ?? null,
      }, targetSessionId)
      return
    }

    if (ctx.stoppedByUser) {
      await appendLog($, ctx, 'wake.deferred.stopped', { eventId })
      await writeReceipt($, ctx, eventId, {
        status: 'deferred',
        reason: 'stopped_by_user',
      }, targetSessionId)
      return
    }

    const draft = await readDraftSafe($)
    await appendLog($, ctx, 'wake.draft_check', {
      eventId,
      draftStatus: draft.status,
      draftLength: draft.text === null ? null : draft.text.length,
      cursor: draft.cursor,
      error: draft.error,
    })

    if (draft.status === 'unknown') {
      await appendLog($, ctx, 'wake.deferred.draft_unknown', {
        eventId,
        error: draft.error,
      })
      await writeReceipt($, ctx, eventId, {
        status: 'deferred',
        reason: 'draft_unknown',
        error: draft.error,
      }, targetSessionId)
      return
    }

    if (draft.status === 'known_present') {
      await appendLog($, ctx, 'wake.deferred.draft', {
        eventId,
        draftLength: draft.text.length,
      })
      await writeReceipt($, ctx, eventId, {
        status: 'deferred',
        reason: 'draft_present',
        draftLength: draft.text.length,
      }, targetSessionId)
      return
    }

    // Reserve suppression claim via CAS BEFORE invoking $.prompt.submit so
    // concurrent contexts sharing $.store cannot both cross the submit boundary.
    const claim = await reserveClaim($, targetSessionId, eventId, nonce, held)
    if (!claim.isSet) {
      await appendLog($, ctx, 'wake.skipped.cas_conflict', { eventId })
      return
    }

    // Re-check live session identity and Stop latch after the reservation await.
    const liveAfterReserve = await syncLiveSessionId($, ctx)
    if (liveAfterReserve !== targetSessionId) {
      await transitionClaim(
        $,
        targetSessionId,
        eventId,
        'released',
        nonce,
        claim.prevConfirmedId,
        claim.version,
      )
      if (liveAfterReserve) {
        resetSessionState(ctx, liveAfterReserve)
      }
      await appendLog($, ctx, 'wake.deferred.session_switched', {
        eventId,
        expectedSessionId: targetSessionId,
        liveSessionId: liveAfterReserve,
      })
      await writeReceipt($, ctx, eventId, {
        status: 'deferred',
        reason: 'session_switched',
        expectedSessionId: targetSessionId,
        liveSessionId: liveAfterReserve,
      }, targetSessionId)
      return
    }

    if (ctx.stoppedByUser) {
      await transitionClaim(
        $,
        targetSessionId,
        eventId,
        'released',
        nonce,
        claim.prevConfirmedId,
        claim.version,
      )
      await appendLog($, ctx, 'wake.deferred.stopped', { eventId })
      await writeReceipt($, ctx, eventId, {
        status: 'deferred',
        reason: 'stopped_by_user',
      }, targetSessionId)
      return
    }

    const marker = `[aw20-wake:${eventId}:${nonce}]`
    const promptText = `${marker}\n${text}`
    // Probe-only option: asUser lets local testers compare Desktop's framed vs
    // bare UserMessage rendering. Do NOT copy asUser: true into a production
    // Agent Wake adapter; production wakes must keep plugin provenance.
    const submitArgs = msg.asUser === true ? { text: promptText, asUser: true } : { text: promptText }

    ctx.pendingByMarker.set(marker, { eventId, sessionId: targetSessionId, marker })
    let result
    try {
      result = await $.prompt.submit(submitArgs)
    } catch (err) {
      ctx.pendingByMarker.delete(marker)
      await transitionClaim(
        $,
        targetSessionId,
        eventId,
        'uncertain',
        nonce,
        claim.prevConfirmedId,
        claim.version,
      )
      await appendLog($, ctx, 'wake.uncertain.submit_error', {
        eventId,
        marker,
        message: err instanceof Error ? err.message : String(err),
      })
      await writeReceipt($, ctx, eventId, {
        status: 'uncertain',
        marker,
        error: err instanceof Error ? err.message : String(err),
      }, targetSessionId)
      return
    }

    if ('drop' in result && result.drop) {
      ctx.pendingByMarker.delete(marker)
      await transitionClaim(
        $,
        targetSessionId,
        eventId,
        'released',
        nonce,
        claim.prevConfirmedId,
        claim.version,
      )
      await appendLog($, ctx, 'wake.dropped', { eventId, marker, drop: result.drop })
      await writeReceipt($, ctx, eventId, {
        status: 'dropped',
        marker,
        drop: result.drop,
      }, targetSessionId)
      await writeSessionRecord($, ctx, true)
      return
    }

    const finalized = await transitionClaim(
      $,
      targetSessionId,
      eventId,
      'submitted',
      nonce,
      claim.prevConfirmedId,
      claim.version,
    )
    ctx.lastConfirmedId = eventId
    await appendLog($, ctx, 'wake.submitted', {
      eventId,
      marker,
      suppressionRecorded: finalized.isSet,
      origin: result.origin ?? null,
    })
    // Record wake confirmation / suppression telemetry only (never inbox acked_at).
    await writeReceipt($, ctx, eventId, {
      status: 'submitted',
      marker,
      suppressionRecorded: finalized.isSet,
      draftStatusObserved: draft.status,
      draftLengthObserved: draft.text.length,
      origin: result.origin ?? null,
    }, targetSessionId)
    await writeSessionRecord($, ctx, true)
  } catch (err) {
    await appendLog($, ctx, 'wake.error', {
      message: err instanceof Error ? err.message : String(err),
    })
  } finally {
    ctx.polling = false
  }
}

export function register(on) {
  const ctx = createContext()

  on('session.start', async ($, e, next) => {
    const out = await next(e)

    const envDir = await $.env.get('AGENT_WAKE_PROBE_DIR')
    if (envDir && envDir.trim()) {
      ctx.probeDir = envDir.trim().replace(/\/+$/, '')
    } else {
      const tmp = (await $.env.get('TMPDIR')) || '/tmp'
      ctx.probeDir = `${tmp.replace(/\/+$/, '')}/aw20-desktop-probe`
    }

    ctx.pollMs = parsePollMs(await $.env.get('AGENT_WAKE_PROBE_POLL_MS'))
    ctx.entrypoint = (await $.env.get('CLAUDE_CODE_ENTRYPOINT')) || 'unset'
    ctx.hasMessagingSocket = Boolean(await $.env.get('CLAUDE_CODE_MESSAGING_SOCKET'))

    resetSessionState(ctx, await $.session.id())
    if (e.surface) {
      ctx.attachedSurfaces.add(e.surface)
    }

    let surfaces = []
    let version = null
    let info = null
    try {
      surfaces = [...(await $.session.surfaces())]
      for (const s of surfaces) ctx.attachedSurfaces.add(s)
    } catch {
      surfaces = []
    }
    try {
      version = await $.session.version()
    } catch {
      version = null
    }
    try {
      info = await $.session.info()
      ctx.latestState = info?.state ?? null
    } catch {
      info = null
    }

    ctx.startSnapshot = {
      cwd: e.cwd,
      surface: e.surface,
      isInteractive: e.isInteractive,
      surfacesAtStart: surfaces,
      version,
      platform: info?.platform ?? null,
      isHosted: info?.isHosted ?? null,
      isWorkspaceRemote: info?.isWorkspaceRemote ?? null,
      stateAtStart: info?.state ?? null,
    }

    const held = await readClaim($, ctx.sessionId)
    ctx.lastConfirmedId = held.ok ? prevConfirmedFrom(held.value) : null

    await $.command.register({
      name: COMMAND_NAME,
      description: 'Show AW-20 Desktop Code tab wake probe diagnostics for this session',
      immediate: true,
    })

    await appendLog($, ctx, 'session.start', {
      entrypoint: ctx.entrypoint,
      hasMessagingSocket: ctx.hasMessagingSocket,
      ...ctx.startSnapshot,
    })
    await writeSessionRecord($, ctx, true)

    ctx.timer = $.clock.every(ctx.pollMs, () => pollOnce($, ctx))
    return out
  })

  on('session.attach', async ($, e, next) => {
    const out = await next(e)
    ctx.attachedSurfaces.add(e.surface)
    await appendLog($, ctx, 'session.attach', {
      surface: e.surface,
      clientId: e.clientId,
      viewport: e.viewport ?? null,
    })
    await writeSessionRecord($, ctx, true)
    return out
  })

  on('session.detach', async ($, e, next) => {
    const out = await next(e)
    ctx.attachedSurfaces.delete(e.surface)
    await appendLog($, ctx, 'session.detach', {
      surface: e.surface,
      clientId: e.clientId,
      reason: e.reason,
    })
    await writeSessionRecord($, ctx, true)
    return out
  })

  on('session.state', async ($, e, next) => {
    ctx.latestState = { status: e.status, waitingFor: e.waitingFor }
    const out = await next(e)
    await appendLog($, ctx, 'session.state', {
      status: e.status,
      waitingFor: e.waitingFor ?? null,
    })
    await writeSessionRecord($, ctx, true)
    return out
  })

  on('session.stop', async ($, e, next) => {
    ctx.stoppedByUser = true
    const out = await next(e)
    await appendLog($, ctx, 'session.stop', {
      isTurnRunning: e.isTurnRunning,
      source: e.source ?? null,
      via: e.via ?? null,
    })
    await writeSessionRecord($, ctx, true)
    return out
  })

  on('prompt.submit', async ($, e, next) => {
    const originKind = e.origin?.kind ?? 'unknown'
    if (originKind === 'composer' || originKind === 'sdk' || originKind === 'bridge') {
      ctx.stoppedByUser = false
    }

    let nextInput = e
    let attachedEvent = null
    let attachedClaim = null
    if (ctx.pendingNextTurnContext && originKind !== 'plugin' && !e.isMeta) {
      const candidate = ctx.pendingNextTurnContext
      const liveSessionId = await syncLiveSessionId($, ctx)
      if (liveSessionId && liveSessionId === candidate.sessionId) {
        const held = await readClaim($, candidate.sessionId)
        if (held.ok && !isEventSuppressed(held.value, candidate.eventId)) {
          const reserved = await reserveClaim(
            $,
            candidate.sessionId,
            candidate.eventId,
            candidate.nonce,
            held,
          )
          if (reserved.isSet) {
            attachedEvent = candidate
            attachedClaim = reserved
            nextInput = {
              ...e,
              context: [...(e.context ?? []), candidate.text],
            }
          }
        }
      } else {
        ctx.pendingNextTurnContext = null
      }
    }

    const out = await next(nextInput)

    await appendLog($, ctx, 'prompt.submit', {
      origin: e.origin,
      wait: e.wait,
      turnId: e.turnId ?? null,
      isMeta: Boolean(e.isMeta),
      textLength: e.text.length,
      dropped: 'drop' in out && Boolean(out.drop),
      attachedContextEventId: attachedEvent?.eventId ?? null,
    })

    if (attachedEvent && attachedClaim) {
      if ('drop' in out && out.drop) {
        await transitionClaim(
          $,
          attachedEvent.sessionId,
          attachedEvent.eventId,
          'released',
          attachedEvent.nonce,
          attachedClaim.prevConfirmedId,
          attachedClaim.version,
        )
      } else {
        ctx.pendingNextTurnContext = null
        ctx.lastConfirmedId = attachedEvent.eventId
        await transitionClaim(
          $,
          attachedEvent.sessionId,
          attachedEvent.eventId,
          'context_injected',
          attachedEvent.nonce,
          attachedClaim.prevConfirmedId,
          attachedClaim.version,
        )
        await writeReceipt($, ctx, attachedEvent.eventId, {
          status: 'context_injected',
          mode: 'next-turn-context',
          injectedOnOrigin: e.origin,
        }, attachedEvent.sessionId)
      }
    }

    return out
  }).catch((_$, e, next) => next(e))

  on('turn.start', async ($, e, next) => {
    const out = await next(e)
    if (e.agentId === undefined) {
      let matched = null
      const turnText = typeof e.text === 'string' ? e.text : ''
      for (const entry of ctx.pendingByMarker.values()) {
        if (entry.sessionId === ctx.sessionId && turnText.includes(entry.marker)) {
          matched = entry
          break
        }
      }
      await appendLog($, ctx, 'turn.start', {
        turnId: e.turnId,
        wakeEventId: matched?.eventId ?? null,
        marker: matched?.marker ?? null,
      })
      if (matched) {
        ctx.pendingByMarker.delete(matched.marker)
        ctx.activeTurnByTurnId.set(e.turnId, matched)
        await writeReceipt($, ctx, matched.eventId, {
          status: 'turn_started',
          turnId: e.turnId,
          marker: matched.marker,
        }, matched.sessionId)
      }
    }
    return out
  })

  on('turn.complete', async ($, e, next) => {
    const out = await next(e)
    if (e.agentId === undefined) {
      const matched = ctx.activeTurnByTurnId.get(e.turnId) ?? null
      if (matched) {
        ctx.activeTurnByTurnId.delete(e.turnId)
      }
      await appendLog($, ctx, 'turn.complete', {
        turnId: e.turnId,
        durationMs: e.durationMs ?? null,
        reason: e.reason ?? null,
        isAborted: Boolean(e.isAborted),
        wakeEventId: matched?.eventId ?? null,
        marker: matched?.marker ?? null,
      })
      if (matched) {
        await writeReceipt($, ctx, matched.eventId, {
          status: 'turn_completed',
          turnId: e.turnId,
          marker: matched.marker,
          durationMs: e.durationMs ?? null,
          reason: e.reason ?? null,
          isAborted: Boolean(e.isAborted),
        }, matched.sessionId)
      }
    }
    return out
  })

  on('session.end', async ($, e, next) => {
    if (ctx.timer) {
      ctx.timer.cancel()
      ctx.timer = null
    }
    ctx.pendingByMarker.clear()
    ctx.activeTurnByTurnId.clear()
    await appendLog($, ctx, 'session.end', {
      reason: e.reason,
      resumeId: e.resume?.id ?? null,
    })
    await writeSessionRecord($, ctx, false, {
      endReason: e.reason,
      resumeId: e.resume?.id ?? null,
    })
    return next(e)
  })

  on('command.run', { command: COMMAND_NAME }, async $ => {
    let surfaces = []
    let info = null
    try {
      surfaces = [...(await $.session.surfaces())]
    } catch {
      surfaces = []
    }
    try {
      info = await $.session.info()
    } catch {
      info = null
    }
    const draft = await readDraftSafe($)

    const summary = {
      sessionId: ctx.sessionId,
      entrypoint: ctx.entrypoint,
      hasMessagingSocket: ctx.hasMessagingSocket,
      probeDir: ctx.probeDir,
      pollMs: ctx.pollMs,
      surfaces,
      attachedSurfaces: [...ctx.attachedSurfaces],
      lastRenderedSurface: ctx.lastRenderedSurface,
      state: info?.state ?? ctx.latestState,
      draftStatus: draft.status,
      draftLength: draft.text === null ? null : draft.text.length,
      stoppedByUser: ctx.stoppedByUser,
      lastConfirmedId: ctx.lastConfirmedId,
      pendingNextTurnContext: ctx.pendingNextTurnContext?.eventId ?? null,
      startSnapshot: ctx.startSnapshot,
    }
    return { text: JSON.stringify(summary, null, 2) }
  })

  on('ui.render', { component: 'AbovePrompt' }, async ($, e, next) => {
    ctx.lastRenderedSurface = e.surface
    const beneath = await next(e)
    const { Box, Text } = $.ui.resolve(e)
    const shortId = ctx.sessionId ? ctx.sessionId.slice(0, 8) : 'starting'
    const statusWord = ctx.latestState?.status ?? 'unknown'
    return Box({
      flexDirection: 'column',
      children: [
        beneath,
        Text({
          dimColor: true,
          children: `aw20-probe | session=${shortId} | surface=${e.surface} | state=${statusWord} | last=${ctx.lastConfirmedId ?? 'none'}`,
        }),
      ],
    })
  })
}
