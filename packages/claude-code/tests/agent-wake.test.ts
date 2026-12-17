import { expect, mock, test } from 'claude-code/testing'

const INTERACTIVE_START = { surface: 'terminal' as const, isInteractive: true, cwd: '/work' }

interface MockCoreState {
  incarnation: string
  sessionId: string
  lease: 'owner' | 'standby'
  stopped: boolean
  unread: number
  pendingClaim: null | { attempt_id: string; wake_nonce: string; delivery_ids: number[]; notice_text: string }
  confirmedAttempts: Array<{ attemptId: string; evidence: string; turnId: string | null; nonce: string | null }>
  settledAttempts: Array<{ attemptId: string; outcome: string }>
  droppedAttempts: Array<{ attemptId: string; stopSession: boolean }>
  releasedAttempts: Array<{ attemptId: string; reason: string }>
  deferredReasons: string[]
  attachedSessions: string[]
  detachedSessions: string[]
  ackedIds: number[]
  calls: string[][]
}

function makeCoreStub(state: MockCoreState) {
  let attachmentSeq = 0
  return (_$: unknown, { argv }: { argv: string[] }) => {
    state.calls.push([...argv])
    const idx = argv.findIndex(a => a === 'session' || a === 'wake' || a === 'events' || a === 'timers' || a === 'scheduler')
    const group = idx >= 0 ? argv[idx] : ''
    const sub = idx >= 0 ? argv[idx + 1] : ''
    const flag = (name: string): string | undefined => {
      const i = argv.indexOf(name)
      return i >= 0 && i + 1 < argv.length ? argv[i + 1] : undefined
    }
    const ok = (body: Record<string, unknown>) => ({
      value: { exitCode: 0, stderr: '', stdout: JSON.stringify({ protocol_version: 1, ok: true, ...body }) },
    })

    if (group === 'session' && sub === 'attach') {
      const sid = flag('--session-id') || state.sessionId
      state.attachedSessions.push(sid)
      attachmentSeq += 1
      return ok({
        store_incarnation_id: state.incarnation,
        attachment_id: `att_${attachmentSeq}`,
        binding_revision: 1,
        owner_epoch: attachmentSeq,
        session_lease: state.lease,
        continuity_token: `ct_${attachmentSeq}`,
        lease_expires_at: '2099-01-01T00:00:00Z',
        session_stopped: state.stopped,
        requires_reopen: false,
        baselines: { [`claude-code:${sid}`]: { wake_baseline_id: 0, cursor: state.unread, unread_count: state.unread, new_unread_count: 0 } },
      })
    }
    if (group === 'session' && sub === 'heartbeat') {
      return ok({
        attachment_id: flag('--attachment-id') || 'att_1',
        binding_revision: Number(flag('--binding-revision') || '1'),
        owner_epoch: Number(flag('--owner-epoch') || '1'),
        session_lease: state.lease,
        lease_expires_at: '2099-01-01T00:00:00Z',
        local_readiness: flag('--local-readiness') || 'ready',
        session_stopped: state.stopped,
      })
    }
    if (group === 'session' && sub === 'detach') {
      state.detachedSessions.push(flag('--attachment-id') || '')
      return ok({ session_lease_released: true })
    }
    if (group === 'session' && sub === 'stop') {
      state.stopped = true
      return ok({ session_stopped: true })
    }
    if (group === 'session' && sub === 'clear-stop') {
      state.stopped = false
      return ok({ session_stopped: false })
    }
    if (group === 'events' && sub === 'snapshot') {
      return ok({
        store_health: 'ok',
        daemon_phase: 'online',
        store_incarnation_id: state.incarnation,
        cursor: state.unread,
        unread_count: state.unread,
        new_unread_count: state.pendingClaim ? state.pendingClaim.delivery_ids.length : 0,
        active_timers: 0,
      })
    }
    if (group === 'events' && sub === 'list') {
      return ok({
        store_incarnation_id: state.incarnation,
        cursor: state.unread,
        deliveries: state.unread > 0
          ? [{ delivery_id: 1, kind: 'ci.status', subject_ref: 'pr#42', summary: 'Checks passed', wake_status: 'confirmed', acked_at: null }]
          : [],
        has_more: false,
      })
    }
    if (group === 'events' && sub === 'ack') {
      const ids = argv.slice(idx + 2).filter(v => /^[1-9][0-9]*$/.test(v)).map(Number)
      state.ackedIds.push(...ids)
      state.unread = Math.max(0, state.unread - ids.length)
      return ok({
        store_incarnation_id: state.incarnation,
        acknowledged: ids,
        already_acked: [],
        not_found: [],
      })
    }
    if (group === 'timers' && sub === 'schedule') {
      return ok({
        store_incarnation_id: state.incarnation,
        timer_id: 'tmr_1',
        occurrence_id: 'occ_1',
        consumer_id: `claude-code:${state.sessionId}`,
        requested_policy: 'wake_if_open',
        fire_at: '2099-01-01T00:01:00Z',
        grace_until: '2099-01-01T00:16:00Z',
        grace_seconds: 900,
        state: 'scheduled',
        duplicate: false,
      })
    }
    if (group === 'wake' && sub === 'defer') {
      state.deferredReasons.push(flag('--reason') || '')
      return ok({ deferred: true, consumer_id: `claude-code:${state.sessionId}`, reason: flag('--reason') || '', pending_count: state.unread })
    }
    if (group === 'wake' && sub === 'claim') {
      if (!state.pendingClaim || state.stopped || state.lease !== 'owner') {
        return ok({ claimed: false, delivery_ids: [] })
      }
      const claimed = state.pendingClaim
      state.pendingClaim = null
      return ok({ claimed: true, state: 'claimed', ...claimed })
    }
    if (group === 'wake' && sub === 'mark-dispatching') {
      return ok({ attempt_id: flag('--attempt-id'), state: 'dispatching' })
    }
    if (group === 'wake' && sub === 'release-unsent') {
      state.releasedAttempts.push({ attemptId: flag('--attempt-id') || '', reason: flag('--reason') || '' })
      return ok({ attempt_id: flag('--attempt-id'), state: 'deferred', released_delivery_ids: [1] })
    }
    if (group === 'wake' && sub === 'report') {
      if (flag('--outcome') === 'dropped') {
        state.droppedAttempts.push({ attemptId: flag('--attempt-id') || '', stopSession: argv.includes('--stop-session') })
        if (argv.includes('--stop-session')) state.stopped = true
      }
      return ok({ attempt_id: flag('--attempt-id'), state: flag('--outcome') || 'admitted' })
    }
    if (group === 'wake' && sub === 'confirm') {
      state.confirmedAttempts.push({
        attemptId: flag('--attempt-id') || '',
        evidence: flag('--observed-evidence') || '',
        turnId: flag('--host-turn-id') || null,
        nonce: flag('--wake-nonce') || null,
      })
      return ok({ attempt_id: flag('--attempt-id'), state: 'confirmed', confirmed_delivery_ids: [1], unread_count: state.unread })
    }
    if (group === 'wake' && sub === 'turn-settled') {
      state.settledAttempts.push({ attemptId: flag('--attempt-id') || '', outcome: flag('--turn-outcome') || '' })
      return ok({ attempt_id: flag('--attempt-id'), state: 'settled', turn_outcome: flag('--turn-outcome') || 'completed', unread_count: state.unread })
    }
    return ok({})
  }
}

function emptyState(overrides: Partial<MockCoreState> = {}): MockCoreState {
  return {
    incarnation: 'inc_test_1',
    sessionId: 'sess-alpha',
    lease: 'owner',
    stopped: false,
    unread: 0,
    pendingClaim: null,
    confirmedAttempts: [],
    settledAttempts: [],
    droppedAttempts: [],
    releasedAttempts: [],
    deferredReasons: [],
    attachedSessions: [],
    detachedSessions: [],
    ackedIds: [],
    calls: [],
    ...overrides,
  }
}

function wrapAttributedTurnText(promptText: string): string {
  return `The agent-wake plugin sent a message:\n${promptText}\n\nThis is how Claude Code surfaces a prompt a plugin submits between turns — it starts this turn in the user's place. Address the message above.`
}

test('attaches interactive terminal session, wakes once attributed, confirms host_turn_started, never auto-ACKs', async ($, on) => {
  const clock = mock.clock(on)
  mock.store(on)
  mock.env(on, { AGENT_WAKE_BIN: '/usr/local/bin/agent-wake', AGENT_WAKE_CLAUDE_POLL_MS: '5000' })
  const core = emptyState({ unread: 1 })
  const prompts: Array<{ text: string; asUser?: boolean }> = []
  const tools: string[] = []
  let submitResolve!: () => void
  const submitted = new Promise<void>(resolve => { submitResolve = resolve })

  on('session.start', () => ({ cwd: '/work' }))
  on('session.id', () => ({ value: core.sessionId }))
  on('session.info', () => ({ value: { state: { status: 'idle' } } } as never))
  on('prompt.read', () => ({ value: { text: '', cursor: 0 } }))
  on('command.register', () => ({ value: undefined }))
  on('tool.register', (_, e) => { tools.push(e.name); return { value: undefined } })
  on('ui.status', () => ({ value: undefined }))
  on('process.run', makeCoreStub(core))
  on('turn.start', (_, e) => ({ turnId: e.turnId }))
  on('turn.complete', () => ({ text: '' }))
  on('prompt.submit', (_, e) => {
    prompts.push({ text: e.text, asUser: e.asUser })
    submitResolve()
    return { text: e.text }
  })

  await $.session.start(INTERACTIVE_START)
  await clock.advance(5)
  expect(tools).toEqual(['schedule', 'timers', 'cancel', 'inbox', 'ack'])
  expect(core.attachedSessions).toEqual(['sess-alpha'])
  expect(prompts).toHaveLength(0)

  // Publish fresh wakeable delivery.
  core.unread = 2
  core.pendingClaim = {
    attempt_id: 'attm_1',
    wake_nonce: 'nonce_1',
    delivery_ids: [2],
    notice_text: 'Agent Wake: 1 new unread event(s) for claude-code:sess-alpha.',
  }
  await clock.advance(5_000)
  await submitted
  expect(prompts).toHaveLength(1)
  expect(prompts[0].asUser).not.toBe(true)
  expect(prompts[0].text).toContain('mcp__agent-wake__inbox')

  // Host starts and finishes the woken turn.
  await $.turn.start({ turnId: 'turn-42', text: wrapAttributedTurnText(prompts[0].text) } as never)
  await $.turn.complete({ turnId: 'turn-42', reason: 'answer', answer: 'Handled.', durationMs: 25, isAborted: false })
  await clock.settle()

  expect(core.confirmedAttempts).toEqual([
    { attemptId: 'attm_1', evidence: 'host_turn_started', turnId: 'turn-42', nonce: 'nonce_1' },
  ])
  expect(core.settledAttempts).toEqual([{ attemptId: 'attm_1', outcome: 'completed' }])
  expect(core.ackedIds).toEqual([])

  // Manual ACK via bound tool explicitly acknowledges delivery 2.
  const ackRes = await $.tool.call({ tool: 'mcp__agent-wake__ack', delivery_ids: [2] } as never)
  expect(String(ackRes.result)).toContain('"acknowledged"')
  expect(core.ackedIds).toEqual([2])
})

test('defers on non-empty draft, draft read error (fail-closed), and waiting approval', async ($, on) => {
  const clock = mock.clock(on)
  mock.store(on)
  mock.env(on, { AGENT_WAKE_BIN: '/usr/local/bin/agent-wake', AGENT_WAKE_CLAUDE_POLL_MS: '5000' })
  const core = emptyState({
    unread: 1,
    pendingClaim: { attempt_id: 'attm_2', wake_nonce: 'nonce_2', delivery_ids: [1], notice_text: 'Agent Wake: 1 new unread event(s).' },
  })
  let hostStatus = 'idle'
  let draftMode: 'text' | 'error' | 'empty' = 'text'
  let submits = 0

  on('session.start', () => ({ cwd: '/work' }))
  on('session.id', () => ({ value: core.sessionId }))
  on('session.info', () => ({ value: { state: { status: hostStatus, waitingFor: hostStatus === 'waiting' ? 'permission prompt' : undefined } } } as never))
  on('prompt.read', () => {
    if (draftMode === 'error') return { deny: 'composer unavailable' }
    return { value: { text: draftMode === 'text' ? 'draft in progress' : '', cursor: draftMode === 'text' ? 17 : 0 } }
  })
  on('command.register', () => ({ value: undefined }))
  on('tool.register', () => ({ value: undefined }))
  on('ui.status', () => ({ value: undefined }))
  on('process.run', makeCoreStub(core))
  on('prompt.submit', (_, e) => { submits += 1; return { text: e.text } })

  await $.session.start(INTERACTIVE_START)
  await clock.advance(5)
  expect(submits).toBe(0)
  expect(core.deferredReasons).toContain('draft')

  // Draft read error fails closed.
  draftMode = 'error'
  await clock.advance(5_000)
  expect(submits).toBe(0)
  expect(core.deferredReasons).toContain('draft_unknown')

  // Waiting approval defers cleanly.
  draftMode = 'empty'
  hostStatus = 'waiting'
  await clock.advance(5_000)
  expect(submits).toBe(0)
  expect(core.deferredReasons).toContain('waiting_approval')

  // Clearing all gates lets the pending delivery wake once.
  hostStatus = 'idle'
  await clock.advance(5_000)
  expect(submits).toBe(1)
})

test('Stop halts automatic wakes until a human composer submit clears Stop', async ($, on) => {
  const clock = mock.clock(on)
  mock.store(on)
  mock.env(on, { AGENT_WAKE_BIN: '/usr/local/bin/agent-wake', AGENT_WAKE_CLAUDE_POLL_MS: '5000' })
  const core = emptyState({ unread: 1 })
  let pluginSubmits = 0

  on('session.start', () => ({ cwd: '/work' }))
  on('session.id', () => ({ value: core.sessionId }))
  on('session.info', () => ({ value: { state: { status: 'idle' } } } as never))
  on('prompt.read', () => ({ value: { text: '', cursor: 0 } }))
  on('command.register', () => ({ value: undefined }))
  on('tool.register', () => ({ value: undefined }))
  on('ui.status', () => ({ value: undefined }))
  on('session.stop', (_, e) => ({ isTurnRunning: e.isTurnRunning }))
  on('process.run', makeCoreStub(core))
  on('prompt.submit', (_, e) => {
    if (e.origin?.kind !== 'composer') {
      pluginSubmits += 1
    }
    return { text: e.text }
  })

  await $.session.start(INTERACTIVE_START)
  await clock.advance(5)

  // User presses Stop / Escape.
  await $.session.stop({ isTurnRunning: true, source: 'user', via: 'terminal' } as never)
  core.pendingClaim = { attempt_id: 'attm_stop', wake_nonce: 'nonce_stop', delivery_ids: [1], notice_text: 'Agent Wake: 1 new unread event(s).' }
  await clock.advance(5_000)
  expect(pluginSubmits).toBe(0)
  expect(core.stopped).toBe(true)

  // Human composer input clears Stop.
  await $.prompt.submit({ text: 'continue please', origin: { kind: 'composer' } } as never)
  await clock.advance(5_000)
  expect(core.stopped).toBe(false)
  expect(pluginSubmits).toBe(1)
})

test('rebinds consumer and detaches old session on /branch without killing poller', async ($, on) => {
  const clock = mock.clock(on)
  mock.store(on)
  mock.env(on, { AGENT_WAKE_BIN: '/usr/local/bin/agent-wake', AGENT_WAKE_CLAUDE_POLL_MS: '5000' })
  const core = emptyState({ sessionId: 'sess-a' })

  on('session.start', () => ({ cwd: '/work' }))
  on('session.id', () => ({ value: core.sessionId }))
  on('session.info', () => ({ value: { state: { status: 'idle' } } } as never))
  on('prompt.read', () => ({ value: { text: '', cursor: 0 } }))
  on('command.register', () => ({ value: undefined }))
  on('tool.register', () => ({ value: undefined }))
  on('ui.status', () => ({ value: undefined }))
  on('session.end', (_, e) => ({ sessionId: e.sessionId }))
  on('session.load', () => ({ skip: 'blocked-load-check' }))
  on('process.run', makeCoreStub(core))

  await $.session.start(INTERACTIVE_START)
  await clock.advance(5)
  expect(core.attachedSessions).toEqual(['sess-a'])

  // A skipped session.load must not rebind.
  const skipped = await $.session.load({ id: 'sess-skipped', hasMessages: true } as never)
  expect(skipped).toEqual({ skip: 'blocked-load-check' })
  expect(core.attachedSessions).toEqual(['sess-a'])

  // Non-terminal session.end(resume) detaches old lease while keeping poll timer alive for the new session.
  await $.session.end({ reason: 'resume', sessionId: 'sess-a' } as never)
  core.sessionId = 'sess-b'
  await clock.advance(5_005)
  await clock.advance(5)

  expect(core.detachedSessions).toContain('att_1')
  expect(core.attachedSessions).toEqual(['sess-a', 'sess-b'])
  const status = await $.command.run({ command: 'agent-wake', args: 'status' })
  expect(status.text).toContain('Consumer: claude-code:sess-b')
})

test('never mounts a live receiver for non-interactive or non-terminal sessions', async ($, on) => {
  const clock = mock.clock(on)
  let calls = 0
  on('session.start', () => ({ cwd: '/work' }))
  on('command.register', () => { calls += 1; return { value: undefined } })
  on('process.run', () => { calls += 1; return { deny: 'unexpected' } })

  await $.session.start({ surface: 'terminal', isInteractive: false, cwd: '/work' })
  await clock.advance(10_000)
  expect(calls).toBe(0)
})

test('reports dropped submission with stop-session without confirming or ACKing', async ($, on) => {
  const clock = mock.clock(on)
  mock.store(on)
  mock.env(on, { AGENT_WAKE_BIN: '/usr/local/bin/agent-wake', AGENT_WAKE_CLAUDE_POLL_MS: '5000' })
  const core = emptyState({
    unread: 1,
    pendingClaim: { attempt_id: 'attm_drop', wake_nonce: 'nonce_drop', delivery_ids: [1], notice_text: 'Agent Wake: 1 new unread event(s).' },
  })

  on('session.start', () => ({ cwd: '/work' }))
  on('session.id', () => ({ value: core.sessionId }))
  on('session.info', () => ({ value: { state: { status: 'idle' } } } as never))
  on('prompt.read', () => ({ value: { text: '', cursor: 0 } }))
  on('command.register', () => ({ value: undefined }))
  on('tool.register', () => ({ value: undefined }))
  on('ui.status', () => ({ value: undefined }))
  on('process.run', makeCoreStub(core))
  on('prompt.submit', () => ({ drop: 'the session was stopped and nobody has sent input since' }))

  await $.session.start(INTERACTIVE_START)
  await clock.advance(5)
  await clock.settle()

  expect(core.droppedAttempts).toEqual([{ attemptId: 'attm_drop', stopSession: true }])
  expect(core.confirmedAttempts).toEqual([])
  expect(core.ackedIds).toEqual([])
  expect(core.stopped).toBe(true)
})

test('bound tools pass strict consumer/session flags and scrub inherited caller env vars', async ($, on) => {
  const clock = mock.clock(on)
  mock.store(on)
  mock.env(on, {
    AGENT_WAKE_BIN: '/usr/local/bin/agent-wake',
    AGENT_WAKE_AS_PRODUCER: 'leaked-producer',
    AGENT_WAKE_HOST_PROFILE: 'work',
  })
  const core = emptyState({ sessionId: 'sess-scoped', unread: 1 })

  on('session.start', () => ({ cwd: '/work' }))
  on('session.id', () => ({ value: core.sessionId }))
  on('session.info', () => ({ value: { state: { status: 'idle' } } } as never))
  on('prompt.read', () => ({ value: { text: '', cursor: 0 } }))
  on('command.register', () => ({ value: undefined }))
  on('tool.register', () => ({ value: undefined }))
  on('ui.status', () => ({ value: undefined }))
  on('process.run', makeCoreStub(core))

  await $.session.start(INTERACTIVE_START)
  await clock.advance(5)

  const schedRes = await $.tool.call({
    tool: 'mcp__agent-wake__schedule',
    delay: '5m',
    summary: 'Check CI status',
  } as never)
  expect(String(schedRes.result)).toContain('"timer_id": "tmr_1"')

  const schedCall = core.calls.find(argv => argv.includes('timers') && argv.includes('schedule'))
  expect(schedCall).toBeDefined()
  expect(schedCall?.[0]).toBe('/usr/bin/env')
  expect(schedCall).toContain('AGENT_WAKE_AS_PRODUCER')
  expect(schedCall).toContain('--as-bound-consumer')
  expect(schedCall).toContain('claude-code:sess-scoped')
  expect(schedCall).toContain('--bound-harness')
  expect(schedCall).toContain('claude-code')
  expect(schedCall).toContain('--bound-host-profile')
  expect(schedCall).toContain('work')
  expect(schedCall).toContain('--bound-session-id')
  expect(schedCall).toContain('sess-scoped')
})

test('releases unsent attempt without submitting when draft appears between claim and submit', async ($, on) => {
  const clock = mock.clock(on)
  mock.store(on)
  mock.env(on, { AGENT_WAKE_BIN: '/usr/local/bin/agent-wake', AGENT_WAKE_CLAUDE_POLL_MS: '5000' })
  const core = emptyState({
    unread: 1,
    pendingClaim: { attempt_id: 'attm_race', wake_nonce: 'nonce_race', delivery_ids: [1], notice_text: 'Agent Wake: 1 new unread event(s).' },
  })
  let draftReads = 0
  let submits = 0

  on('session.start', () => ({ cwd: '/work' }))
  on('session.id', () => ({ value: core.sessionId }))
  on('session.info', () => ({ value: { state: { status: 'idle' } } } as never))
  on('prompt.read', () => {
    draftReads += 1
    // First read (heartbeat/claim) sees empty composer; second read (final pre-submit) sees user typing.
    return { value: draftReads === 1 ? { text: '', cursor: 0 } : { text: 'late draft', cursor: 10 } }
  })
  on('command.register', () => ({ value: undefined }))
  on('tool.register', () => ({ value: undefined }))
  on('ui.status', () => ({ value: undefined }))
  on('process.run', makeCoreStub(core))
  on('prompt.submit', (_, e) => { submits += 1; return { text: e.text } })

  await $.session.start(INTERACTIVE_START)
  await clock.advance(5)
  await clock.settle()

  expect(submits).toBe(0)
  expect(core.releasedAttempts).toEqual([{ attemptId: 'attm_race', reason: 'draft' }])
})

test('does not submit claimed wake into new session when session switches during mark-dispatching', async ($, on) => {
  const clock = mock.clock(on)
  mock.store(on)
  mock.env(on, { AGENT_WAKE_BIN: '/usr/local/bin/agent-wake', AGENT_WAKE_CLAUDE_POLL_MS: '5000' })
  const core = emptyState({
    sessionId: 'sess-old',
    unread: 1,
    pendingClaim: { attempt_id: 'attm_rebind', wake_nonce: 'nonce_rebind', delivery_ids: [1], notice_text: 'Agent Wake: old session notice.' },
  })
  const baseStub = makeCoreStub(core)
  let submits = 0
  let triggeredSwitch = false

  on('session.start', () => ({ cwd: '/work' }))
  on('session.id', () => ({ value: core.sessionId }))
  on('session.info', () => ({ value: { state: { status: 'idle' } } } as never))
  on('prompt.read', () => ({ value: { text: '', cursor: 0 } }))
  on('command.register', () => ({ value: undefined }))
  on('tool.register', () => ({ value: undefined }))
  on('ui.status', () => ({ value: undefined }))
  on('session.end', (_, e) => ({ sessionId: e.sessionId }))
  on('prompt.submit', (_, e) => { submits += 1; return { text: e.text } })
  on('process.run', async (_$, e) => {
    const res = baseStub(_$, e)
    if (!triggeredSwitch && e.argv.includes('mark-dispatching')) {
      triggeredSwitch = true
      core.sessionId = 'sess-branched'
      await $.session.end({ reason: 'resume', sessionId: 'sess-old' } as never)
    }
    return res
  })

  await $.session.start(INTERACTIVE_START)
  await clock.advance(5)
  await clock.settle()

  expect(triggeredSwitch).toBe(true)
  expect(submits).toBe(0)
  expect(core.releasedAttempts).toEqual([{ attemptId: 'attm_rebind', reason: 'session_changed' }])
})

test('recovers automatically when heartbeat returns stale_binding_revision or stale_owner_epoch', async ($, on) => {
  const clock = mock.clock(on)
  mock.store(on)
  mock.env(on, { AGENT_WAKE_BIN: '/usr/local/bin/agent-wake', AGENT_WAKE_CLAUDE_POLL_MS: '5000' })
  const core = emptyState({ sessionId: 'sess-stale' })
  const baseStub = makeCoreStub(core)
  let heartbeatFailsRemaining = ['stale_binding_revision', 'stale_owner_epoch']
  const attachModes: string[] = []

  on('session.start', () => ({ cwd: '/work' }))
  on('session.id', () => ({ value: core.sessionId }))
  on('session.info', () => ({ value: { state: { status: 'idle' } } } as never))
  on('prompt.read', () => ({ value: { text: '', cursor: 0 } }))
  on('command.register', () => ({ value: undefined }))
  on('tool.register', () => ({ value: undefined }))
  on('ui.status', () => ({ value: undefined }))
  on('process.run', (_$, e) => {
    const argv = e.argv
    if (argv.includes('session') && argv.includes('attach')) {
      const modeIdx = argv.indexOf('--attach-mode')
      if (modeIdx >= 0) attachModes.push(argv[modeIdx + 1] || '')
    }
    if (argv.includes('session') && argv.includes('heartbeat') && heartbeatFailsRemaining.length > 0) {
      const code = heartbeatFailsRemaining.shift()!
      return {
        value: {
          exitCode: 1,
          stdout: JSON.stringify({ protocol_version: 1, ok: false, error: { code, message: code, retryable: false } }),
          stderr: '',
          isStdoutTruncated: false,
          isStderrTruncated: false,
        },
      }
    }
    return baseStub(_$, e)
  })

  await $.session.start(INTERACTIVE_START)
  await clock.advance(5) // Initial attach (ordinary_reopen)
  await clock.advance(5_005) // Heartbeat hits stale_binding_revision -> reconnects
  await clock.advance(5_005) // Heartbeat hits stale_owner_epoch -> reconnects
  await clock.settle()

  expect(heartbeatFailsRemaining).toEqual([])
  expect(attachModes).toEqual(['ordinary_reopen', 'reconnect', 'reconnect'])
  expect(core.attachedSessions).toEqual(['sess-stale', 'sess-stale', 'sess-stale'])
})

test('retries wake confirm after a transient failure instead of marking confirmed prematurely', async ($, on) => {
  const clock = mock.clock(on)
  mock.store(on)
  mock.env(on, { AGENT_WAKE_BIN: '/usr/local/bin/agent-wake', AGENT_WAKE_CLAUDE_POLL_MS: '5000' })
  const core = emptyState({
    sessionId: 'sess-confirm-retry',
    unread: 1,
    pendingClaim: { attempt_id: 'attm_retry', wake_nonce: 'nonce_retry', delivery_ids: [1], notice_text: 'Agent Wake: 1 new unread event(s).' },
  })
  const baseStub = makeCoreStub(core)
  let confirmCalls = 0

  on('session.start', () => ({ cwd: '/work' }))
  on('session.id', () => ({ value: core.sessionId }))
  on('session.info', () => ({ value: { state: { status: 'idle' } } } as never))
  on('prompt.read', () => ({ value: { text: '', cursor: 0 } }))
  on('command.register', () => ({ value: undefined }))
  on('tool.register', () => ({ value: undefined }))
  on('ui.status', () => ({ value: undefined }))
  on('turn.start', (_, e) => e)
  on('turn.complete', () => ({ text: 'ok' }))
  on('prompt.submit', async (_, e) => {
    await $.turn.start({ turnId: 'turn-retry-1', text: wrapAttributedTurnText(e.text) } as never)
    return { text: e.text }
  })
  on('process.run', (_$, e) => {
    if (e.argv.includes('wake') && e.argv.includes('confirm')) {
      confirmCalls += 1
      if (confirmCalls === 1) {
        return {
          value: {
            exitCode: 1,
            stdout: JSON.stringify({
              protocol_version: 1,
              ok: false,
              error: { code: 'service_unavailable', message: 'sqlite busy', retryable: true },
            }),
            stderr: '',
            isStdoutTruncated: false,
            isStderrTruncated: false,
          },
        }
      }
    }
    return baseStub(_$, e)
  })

  await $.session.start(INTERACTIVE_START)
  await clock.advance(5)
  await clock.settle()

  // First wake confirm failed transiently, so it must NOT be confirmed yet.
  expect(confirmCalls).toBe(1)
  expect(core.confirmedAttempts).toEqual([])

  // Turn completion retries confirmation before settling.
  await $.turn.complete({ turnId: 'turn-retry-1', reason: 'answer', answer: 'ok', durationMs: 10, isAborted: false } as never)
  await clock.settle()

  expect(confirmCalls).toBe(2)
  expect(core.confirmedAttempts).toEqual([{ attemptId: 'attm_retry', evidence: 'host_turn_started', nonce: 'nonce_retry', turnId: 'turn-retry-1' }])
  expect(core.settledAttempts).toEqual([{ attemptId: 'attm_retry', outcome: 'completed' }])
  expect(core.ackedIds).toEqual([])
})

test('ticks offline scheduler automatically when a due reminder exists and no daemon holds the lock', async ($, on) => {
  const clock = mock.clock(on, { now: Date.parse('2026-12-17T20:00:00.000Z') })
  mock.store(on)
  mock.env(on, { AGENT_WAKE_BIN: '/usr/local/bin/agent-wake', AGENT_WAKE_CLAUDE_POLL_MS: '5000' })
  const core = emptyState({ sessionId: 'sess-offline-sched' })
  const baseStub = makeCoreStub(core)
  let tickCount = 0

  on('session.start', () => ({ cwd: '/work' }))
  on('session.id', () => ({ value: core.sessionId }))
  on('session.info', () => ({ value: { state: { status: 'idle' } } } as never))
  on('prompt.read', () => ({ value: { text: '', cursor: 0 } }))
  on('command.register', () => ({ value: undefined }))
  on('tool.register', () => ({ value: undefined }))
  on('ui.status', () => ({ value: undefined }))
  on('process.run', (_$, e) => {
    if (e.argv.includes('scheduler') && e.argv.includes('status')) {
      return {
        value: {
          exitCode: 0,
          stderr: '',
          stdout: JSON.stringify({
            protocol_version: 1,
            ok: true,
            lock_held: false,
            active_timers: tickCount === 0 ? 1 : 0,
            next_fire_at: tickCount === 0 ? '2026-12-17T19:59:59.000Z' : null,
          }),
        },
      }
    }
    if (e.argv.includes('scheduler') && e.argv.includes('tick')) {
      tickCount += 1
      return {
        value: {
          exitCode: 0,
          stderr: '',
          stdout: JSON.stringify({ protocol_version: 1, ok: true, fired: [{ timer_id: 'tmr_due' }], expired: [] }),
        },
      }
    }
    return baseStub(_$, e)
  })

  await $.session.start(INTERACTIVE_START)
  await clock.advance(5)
  await clock.settle()

  expect(tickCount).toBe(1)
})

test('fails closed when session.info omits state.status instead of waking', async ($, on) => {
  const clock = mock.clock(on)
  mock.store(on)
  mock.env(on, { AGENT_WAKE_BIN: '/usr/local/bin/agent-wake', AGENT_WAKE_CLAUDE_POLL_MS: '5000' })
  const core = emptyState({
    unread: 1,
    pendingClaim: { attempt_id: 'attm_unknown', wake_nonce: 'nonce_unknown', delivery_ids: [1], notice_text: 'Agent Wake: 1 new unread event(s).' },
  })
  let includeStatus = false
  let submits = 0

  on('session.start', () => ({ cwd: '/work' }))
  on('session.id', () => ({ value: core.sessionId }))
  on('session.info', () => ({ value: includeStatus ? { state: { status: 'idle' } } : { state: {} } } as never))
  on('prompt.read', () => ({ value: { text: '', cursor: 0 } }))
  on('command.register', () => ({ value: undefined }))
  on('tool.register', () => ({ value: undefined }))
  on('ui.status', () => ({ value: undefined }))
  on('process.run', makeCoreStub(core))
  on('prompt.submit', (_, e) => { submits += 1; return { text: e.text } })

  await $.session.start(INTERACTIVE_START)
  await clock.advance(5)
  expect(submits).toBe(0)
  expect(core.deferredReasons).toContain('session_status_unknown')
  expect(core.calls.some(argv => argv.includes('wake') && argv.includes('claim'))).toBe(false)

  // Once state.status reports idle, wake proceeds normally.
  includeStatus = true
  await clock.advance(5_000)
  expect(submits).toBe(1)
})

test('does not re-attach old session between non-terminal session.end and session.load', async ($, on) => {
  const clock = mock.clock(on)
  mock.store(on)
  mock.env(on, { AGENT_WAKE_BIN: '/usr/local/bin/agent-wake', AGENT_WAKE_CLAUDE_POLL_MS: '5000' })
  const core = emptyState({ sessionId: 'sess-old' })

  on('session.start', () => ({ cwd: '/work' }))
  on('session.id', () => ({ value: core.sessionId }))
  on('session.info', () => ({ value: { state: { status: 'idle' } } } as never))
  on('prompt.read', () => ({ value: { text: '', cursor: 0 } }))
  on('command.register', () => ({ value: undefined }))
  on('tool.register', () => ({ value: undefined }))
  on('ui.status', () => ({ value: undefined }))
  on('session.end', (_, e) => ({ sessionId: e.sessionId }))
  on('process.run', makeCoreStub(core))

  await $.session.start(INTERACTIVE_START)
  await clock.advance(5)
  expect(core.attachedSessions).toEqual(['sess-old'])

  // Non-terminal session.end detaches old session; a poll tick before session switches must NOT re-attach sess-old.
  await $.session.end({ reason: 'clear', sessionId: 'sess-old' } as never)
  await clock.advance(5_000)
  expect(core.attachedSessions).toEqual(['sess-old'])

  // Once the host switches to the new session ID, rebinding clears transitioning and attaches sess-new.
  core.sessionId = 'sess-new'
  await clock.advance(5_000)
  await clock.advance(5)
  expect(core.attachedSessions).toEqual(['sess-old', 'sess-new'])
})

test('recover retry requires explicit --verified-old-sender-stopped flag', async ($, on) => {
  const clock = mock.clock(on)
  mock.store(on)
  mock.env(on, { AGENT_WAKE_BIN: '/usr/local/bin/agent-wake', AGENT_WAKE_CLAUDE_POLL_MS: '5000' })
  const core = emptyState({ sessionId: 'sess-recover' })
  const baseStub = makeCoreStub(core)
  const recoverCalls: string[][] = []

  on('session.start', () => ({ cwd: '/work' }))
  on('session.id', () => ({ value: core.sessionId }))
  on('session.info', () => ({ value: { state: { status: 'idle' } } } as never))
  on('prompt.read', () => ({ value: { text: '', cursor: 0 } }))
  on('command.register', () => ({ value: undefined }))
  on('tool.register', () => ({ value: undefined }))
  on('ui.status', () => ({ value: undefined }))
  on('process.run', (_$, e) => {
    if (e.argv.includes('wake') && e.argv.includes('recover')) {
      recoverCalls.push([...e.argv])
      return {
        value: {
          exitCode: 0,
          stderr: '',
          stdout: JSON.stringify({ protocol_version: 1, ok: true, attempt_id: 'attm_9', state: 'deferred' }),
        },
      }
    }
    return baseStub(_$, e)
  })

  await $.session.start(INTERACTIVE_START)
  await clock.advance(5)

  const refused = await $.command.run({ command: 'agent-wake', args: 'recover attm_9 retry' })
  expect(refused.text).toContain('--verified-old-sender-stopped')
  expect(recoverCalls).toHaveLength(0)

  const allowed = await $.command.run({ command: 'agent-wake', args: 'recover attm_9 retry --verified-old-sender-stopped' })
  expect(allowed.text).toContain('Recovered attm_9')
  expect(recoverCalls).toHaveLength(1)
  expect(recoverCalls[0]).toContain('--verified-old-sender-stopped')
})

test('preserves local Stop across heartbeats if session stop fails transiently and retries persistence', async ($, on) => {
  const clock = mock.clock(on)
  mock.store(on)
  mock.env(on, { AGENT_WAKE_BIN: '/usr/local/bin/agent-wake', AGENT_WAKE_CLAUDE_POLL_MS: '5000' })
  const core = emptyState({ unread: 1 })
  const baseStub = makeCoreStub(core)
  let stopAttempts = 0
  let pluginSubmits = 0

  on('session.start', () => ({ cwd: '/work' }))
  on('session.id', () => ({ value: core.sessionId }))
  on('session.info', () => ({ value: { state: { status: 'idle' } } } as never))
  on('prompt.read', () => ({ value: { text: '', cursor: 0 } }))
  on('command.register', () => ({ value: undefined }))
  on('tool.register', () => ({ value: undefined }))
  on('ui.status', () => ({ value: undefined }))
  on('session.stop', (_, e) => ({ isTurnRunning: e.isTurnRunning }))
  on('prompt.submit', (_, e) => {
    if (e.origin?.kind !== 'composer') pluginSubmits += 1
    return { text: e.text }
  })
  on('process.run', (_$, e) => {
    if (e.argv.includes('session') && e.argv.includes('stop')) {
      stopAttempts += 1
      if (stopAttempts <= 2) {
        return {
          value: {
            exitCode: 1,
            stderr: 'transient busy',
            stdout: JSON.stringify({ protocol_version: 1, ok: false, error: { code: 'busy', message: 'busy' } }),
          },
        }
      }
    }
    return baseStub(_$, e)
  })

  await $.session.start(INTERACTIVE_START)
  await clock.advance(5)

  // Session stop write fails transiently; heartbeat returning session_stopped=false must NOT
  // clear local Stop or wake, and a later poll tick retries session stop persistence cleanly.
  await $.session.stop({ isTurnRunning: true, source: 'user', via: 'terminal' } as never)
  await clock.settle()
  expect(stopAttempts).toBe(1)
  expect(core.stopped).toBe(false)

  core.pendingClaim = {
    attempt_id: 'attm_stop_race',
    wake_nonce: 'nonce_sr',
    delivery_ids: [1],
    notice_text: 'Agent Wake: 1 new unread event(s).',
  }
  await clock.advance(5_000)
  await clock.settle()
  expect(stopAttempts).toBe(2)
  expect(core.stopped).toBe(false)
  expect(pluginSubmits).toBe(0)

  await clock.advance(5_000)
  await clock.settle()
  expect(stopAttempts).toBe(3)
  expect(core.stopped).toBe(true)
  expect(pluginSubmits).toBe(0)
})

test('escapes C1 and bidi format controls in model-facing inbox tool output', async ($, on) => {
  const clock = mock.clock(on)
  mock.store(on)
  mock.env(on, { AGENT_WAKE_BIN: '/usr/local/bin/agent-wake', AGENT_WAKE_CLAUDE_POLL_MS: '5000' })
  const core = emptyState({ unread: 1 })
  const baseStub = makeCoreStub(core)

  on('session.start', () => ({ cwd: '/work' }))
  on('session.id', () => ({ value: core.sessionId }))
  on('session.info', () => ({ value: { state: { status: 'idle' } } } as never))
  on('prompt.read', () => ({ value: { text: '', cursor: 0 } }))
  on('command.register', () => ({ value: undefined }))
  on('tool.register', () => ({ value: undefined }))
  on('ui.status', () => ({ value: undefined }))
  on('process.run', (_$, e) => {
    if (e.argv.includes('events') && e.argv.includes('list')) {
      return {
        value: {
          exitCode: 0,
          stderr: '',
          stdout: JSON.stringify({
            protocol_version: 1,
            ok: true,
            store_incarnation_id: core.incarnation,
            cursor: 1,
            deliveries: [{ delivery_id: 1, summary: 'bad\u009bcsi and \u202ebidi' }],
            has_more: false,
          }),
        },
      }
    }
    return baseStub(_$, e)
  })

  await $.session.start(INTERACTIVE_START)
  await clock.advance(5)

  const res = await $.tool.call({ tool: 'mcp__agent-wake__inbox' } as never)
  const text = String(res.result)
  expect(text).not.toContain('\u009b')
  expect(text).not.toContain('\u202e')
  expect(text).toContain('\\u009b')
  expect(text).toContain('\\u202e')
})

test('orders aborted wake turn-settled before subsequent human clear-stop', async ($, on) => {
  const clock = mock.clock(on)
  mock.store(on)
  mock.env(on, { AGENT_WAKE_BIN: '/usr/local/bin/agent-wake', AGENT_WAKE_CLAUDE_POLL_MS: '5000' })
  const core = emptyState({
    unread: 1,
    pendingClaim: { attempt_id: 'attm_abort', wake_nonce: 'nonce_abort', delivery_ids: [1], notice_text: 'Agent Wake: 1 new unread event(s).' },
  })
  const baseStub = makeCoreStub(core)
  const order: string[] = []
  let releaseTurnSettled!: () => void
  const turnSettledGate = new Promise<void>(resolve => { releaseTurnSettled = resolve })
  let pluginSubmits = 0

  on('session.start', () => ({ cwd: '/work' }))
  on('session.id', () => ({ value: core.sessionId }))
  on('session.info', () => ({ value: { state: { status: 'idle' } } } as never))
  on('prompt.read', () => ({ value: { text: '', cursor: 0 } }))
  on('command.register', () => ({ value: undefined }))
  on('tool.register', () => ({ value: undefined }))
  on('ui.status', () => ({ value: undefined }))
  on('turn.start', (_, e) => ({ turnId: e.turnId }))
  on('turn.complete', () => ({ text: '' }))
  let lastWakeText = ''
  on('prompt.submit', (_, e) => {
    if (e.origin?.kind !== 'composer') {
      pluginSubmits += 1
      lastWakeText = e.text
    }
    return { text: e.text }
  })
  on('process.run', async (_$, e) => {
    if (e.argv.includes('wake') && e.argv.includes('turn-settled')) {
      await turnSettledGate
      order.push('turn-settled')
      // Mirror src/wake/dispatch.rs: aborted turn-settled marks the session stopped in core.
      if (e.argv.includes('aborted')) core.stopped = true
      return baseStub(_$, e)
    }
    if (e.argv.includes('session') && e.argv.includes('clear-stop')) {
      order.push('clear-stop')
      return baseStub(_$, e)
    }
    return baseStub(_$, e)
  })

  await $.session.start(INTERACTIVE_START)
  await clock.advance(5)
  await clock.settle()
  expect(pluginSubmits).toBe(1)

  await $.turn.start({ turnId: 'turn-abort-1', text: wrapAttributedTurnText(lastWakeText) } as never)
  await clock.settle()

  // Abort wake turn (turn-settled is slow), then immediately send a human composer prompt.
  await $.turn.complete({ turnId: 'turn-abort-1', reason: 'aborted', answer: '', durationMs: 5, isAborted: true } as never)
  await $.prompt.submit({ text: 'carry on', origin: { kind: 'composer' } } as never)
  await clock.settle()

  // clear-stop must wait until aborted turn-settled completes.
  expect(order).toEqual([])

  releaseTurnSettled()
  await clock.settle()

  expect(order).toEqual(['turn-settled', 'clear-stop'])
  expect(core.stopped).toBe(false)

  // Next reminder wakes normally because the later human turn cleared Stop authoritatively.
  core.pendingClaim = { attempt_id: 'attm_after_abort', wake_nonce: 'nonce_after', delivery_ids: [2], notice_text: 'Agent Wake: 1 new unread event(s).' }
  await clock.advance(5_000)
  await clock.settle()
  expect(pluginSubmits).toBe(2)
})

test('retries failed human clear-stop across heartbeats and surfaces /agent-wake resume failure', async ($, on) => {
  const clock = mock.clock(on)
  mock.store(on)
  mock.env(on, { AGENT_WAKE_BIN: '/usr/local/bin/agent-wake', AGENT_WAKE_CLAUDE_POLL_MS: '5000' })
  const core = emptyState({ unread: 1, stopped: true })
  const baseStub = makeCoreStub(core)
  let clearAttempts = 0
  let failClear = true
  let pluginSubmits = 0

  on('session.start', () => ({ cwd: '/work' }))
  on('session.id', () => ({ value: core.sessionId }))
  on('session.info', () => ({ value: { state: { status: 'idle' } } } as never))
  on('prompt.read', () => ({ value: { text: '', cursor: 0 } }))
  on('command.register', () => ({ value: undefined }))
  on('tool.register', () => ({ value: undefined }))
  on('ui.status', () => ({ value: undefined }))
  on('prompt.submit', (_, e) => {
    if (e.origin?.kind !== 'composer') pluginSubmits += 1
    return { text: e.text }
  })
  on('process.run', (_$, e) => {
    if (e.argv.includes('session') && e.argv.includes('clear-stop')) {
      clearAttempts += 1
      if (failClear) {
        return {
          value: {
            exitCode: 1,
            stderr: 'transient busy',
            stdout: JSON.stringify({ protocol_version: 1, ok: false, error: { code: 'busy', message: 'store busy' } }),
          },
        }
      }
    }
    return baseStub(_$, e)
  })

  await $.session.start(INTERACTIVE_START)
  await clock.advance(5)
  await clock.settle()

  // Explicit /agent-wake resume must surface the error instead of claiming wakes resumed.
  const failedResume = await $.command.run({ command: 'agent-wake', args: 'resume' })
  expect(failedResume.text).toContain('Agent Wake error:')
  expect(core.stopped).toBe(true)
  expect(clearAttempts).toBe(1)

  // Human composer submit whose initial clear-stop fails transiently must retain clear intent
  // across heartbeats and retry on the next poll tick once the transient error clears.
  await $.prompt.submit({ text: 'resume please', origin: { kind: 'composer' } } as never)
  await clock.settle()
  expect(clearAttempts).toBe(2)
  expect(core.stopped).toBe(true)

  // Still failing on the next tick: heartbeat returns session_stopped=true, but pending clear stays alive.
  await clock.advance(5_000)
  await clock.settle()
  expect(clearAttempts).toBe(3)
  expect(core.stopped).toBe(true)

  // Once clear-stop succeeds on the following poll tick, Stop clears and pending wake delivers.
  failClear = false
  core.pendingClaim = { attempt_id: 'attm_clear_retry', wake_nonce: 'nonce_cr', delivery_ids: [1], notice_text: 'Agent Wake: 1 new unread event(s).' }
  await clock.advance(5_000)
  await clock.settle()
  expect(clearAttempts).toBe(4)
  expect(core.stopped).toBe(false)
  expect(pluginSubmits).toBe(1)
})

test('refreshes in-flight attempt binding_revision when reconnect increments revision', async ($, on) => {
  const clock = mock.clock(on)
  mock.store(on)
  mock.env(on, { AGENT_WAKE_BIN: '/usr/local/bin/agent-wake', AGENT_WAKE_CLAUDE_POLL_MS: '5000' })
  const core = emptyState({
    unread: 1,
    pendingClaim: { attempt_id: 'attm_reconn', wake_nonce: 'nonce_reconn', delivery_ids: [1], notice_text: 'Agent Wake: 1 new unread event(s).' },
  })
  const baseStub = makeCoreStub(core)
  let confirmRevs: string[] = []
  let settleRevs: string[] = []
  let failConfirmOnce = true
  let triggerReconnectOnce = true

  on('session.start', () => ({ cwd: '/work' }))
  on('session.id', () => ({ value: core.sessionId }))
  on('session.info', () => ({ value: { state: { status: 'idle' } } } as never))
  on('prompt.read', () => ({ value: { text: '', cursor: 0 } }))
  on('command.register', () => ({ value: undefined }))
  on('tool.register', () => ({ value: undefined }))
  on('ui.status', () => ({ value: undefined }))
  on('turn.start', (_, e) => ({ turnId: e.turnId }))
  on('turn.complete', () => ({ text: '' }))
  let reconnPromptText = ''
  on('prompt.submit', (_, e) => {
    reconnPromptText = e.text
    return { text: e.text }
  })
  on('process.run', (_$, e) => {
    const flag = (name: string) => {
      const i = e.argv.indexOf(name)
      return i >= 0 && i + 1 < e.argv.length ? e.argv[i + 1] : ''
    }
    if (e.argv.includes('session') && e.argv.includes('heartbeat') && triggerReconnectOnce) {
      triggerReconnectOnce = false
      return {
        value: {
          exitCode: 1,
          stderr: '',
          stdout: JSON.stringify({ protocol_version: 1, ok: false, error: { code: 'stale_binding_revision', message: 'reconnected' } }),
        },
      }
    }
    if (e.argv.includes('session') && e.argv.includes('attach') && flag('--attach-mode') === 'reconnect') {
      return {
        value: {
          exitCode: 0,
          stderr: '',
          stdout: JSON.stringify({
            protocol_version: 1,
            ok: true,
            store_incarnation_id: core.incarnation,
            attachment_id: 'att_1',
            binding_revision: 2,
            owner_epoch: 1,
            session_lease: 'owner',
            continuity_token: 'ct_2',
            lease_expires_at: '2099-01-01T00:00:00Z',
            session_stopped: false,
            requires_reopen: false,
            baselines: {},
          }),
        },
      }
    }
    if (e.argv.includes('wake') && e.argv.includes('confirm')) {
      confirmRevs.push(flag('--binding-revision'))
      if (failConfirmOnce) {
        failConfirmOnce = false
        return {
          value: {
            exitCode: 1,
            stderr: '',
            stdout: JSON.stringify({ protocol_version: 1, ok: false, error: { code: 'stale_binding_revision', message: 'old rev' } }),
          },
        }
      }
    }
    if (e.argv.includes('wake') && e.argv.includes('turn-settled')) {
      settleRevs.push(flag('--binding-revision'))
    }
    return baseStub(_$, e)
  })

  await $.session.start(INTERACTIVE_START)
  await clock.advance(5)
  await clock.settle()

  // Turn starts while rev=1 confirm fails transiently; poll reconnect bumps attachment to rev=2.
  await $.turn.start({ turnId: 'turn-reconn-1', text: wrapAttributedTurnText(reconnPromptText) } as never)
  await clock.settle()
  expect(confirmRevs).toEqual(['1'])

  await clock.advance(5_000)
  await clock.settle()

  // Turn completes after reconnect: both retried confirm and turn-settled must use refreshed rev=2.
  await $.turn.complete({ turnId: 'turn-reconn-1', reason: 'answer', answer: 'ok', durationMs: 10, isAborted: false } as never)
  await clock.settle()

  expect(confirmRevs).toEqual(['1', '2'])
  expect(settleRevs).toEqual(['2'])
})

test('defers wake dispatch out of /agent-wake resume and status to avoid command.run re-entrancy', async ($, on) => {
  const clock = mock.clock(on)
  mock.store(on)
  mock.env(on, { AGENT_WAKE_BIN: '/usr/local/bin/agent-wake', AGENT_WAKE_CLAUDE_POLL_MS: '5000' })
  const core = emptyState({ unread: 1, stopped: true })
  let insideCommand = false
  let reentrantSubmit = false
  let submits = 0

  on('session.start', () => ({ cwd: '/work' }))
  on('session.id', () => ({ value: core.sessionId }))
  on('session.info', () => ({ value: { state: { status: 'idle' } } } as never))
  on('prompt.read', () => ({ value: { text: '', cursor: 0 } }))
  on('command.register', () => ({ value: undefined }))
  on('tool.register', () => ({ value: undefined }))
  on('ui.status', () => ({ value: undefined }))
  let lastSubmittedText = ''
  on('turn.start', (_, e) => ({ turnId: e.turnId }))
  on('turn.complete', () => ({ text: '' }))
  on('process.run', makeCoreStub(core))
  on('prompt.submit', (_, e) => {
    if (insideCommand) {
      reentrantSubmit = true
      return { deny: 're-entrant prompt.submit inside command.run' }
    }
    submits += 1
    lastSubmittedText = e.text
    return { text: e.text }
  })

  await $.session.start(INTERACTIVE_START)
  await clock.advance(5)
  await clock.settle()

  // Pending wake ready once resume clears Stop.
  core.pendingClaim = { attempt_id: 'attm_resume', wake_nonce: 'nonce_res', delivery_ids: [1], notice_text: 'Agent Wake: 1 new unread event(s).' }

  insideCommand = true
  const resumeRes = await $.command.run({ command: 'agent-wake', args: 'resume' })
  insideCommand = false

  expect(resumeRes.text).toContain('Resumed automatic wakes')
  expect(reentrantSubmit).toBe(false)
  expect(submits).toBe(0)

  // Scheduled background clock callback dispatches cleanly after command.run has returned.
  await clock.advance(5)
  await clock.settle()
  expect(submits).toBe(1)

  // Complete the first wake turn before checking /agent-wake status with a second pending delivery.
  await $.turn.start({ turnId: 'turn-resume-1', text: wrapAttributedTurnText(lastSubmittedText) } as never)
  await $.turn.complete({ turnId: 'turn-resume-1', reason: 'answer', answer: 'done', durationMs: 5, isAborted: false } as never)
  await clock.settle()

  // /agent-wake status must also never submit re-entrantly while inside command.run.
  core.pendingClaim = { attempt_id: 'attm_status', wake_nonce: 'nonce_st', delivery_ids: [2], notice_text: 'Agent Wake: 1 new unread event(s).' }
  insideCommand = true
  const statusRes = await $.command.run({ command: 'agent-wake', args: 'status' })
  insideCommand = false

  expect(statusRes.text).toContain('Consumer:')
  expect(reentrantSubmit).toBe(false)
  expect(submits).toBe(1)

  await clock.advance(5)
  await clock.settle()
  expect(submits).toBe(2)
})

test('ignores unrelated human or peer-plugin turns and correlates confirmation only to the submitted wake', async ($, on) => {
  const clock = mock.clock(on)
  mock.store(on)
  mock.env(on, { AGENT_WAKE_BIN: '/usr/local/bin/agent-wake', AGENT_WAKE_CLAUDE_POLL_MS: '5000' })
  const core = emptyState({
    unread: 1,
    pendingClaim: { attempt_id: 'attm_corr', wake_nonce: 'nonce_corr', delivery_ids: [1], notice_text: 'Agent Wake: 1 new unread event(s).' },
  })
  let submittedWakeText = ''

  on('session.start', () => ({ cwd: '/work' }))
  on('session.id', () => ({ value: core.sessionId }))
  on('session.info', () => ({ value: { state: { status: 'idle' } } } as never))
  on('prompt.read', () => ({ value: { text: '', cursor: 0 } }))
  on('command.register', () => ({ value: undefined }))
  on('tool.register', () => ({ value: undefined }))
  on('ui.status', () => ({ value: undefined }))
  on('turn.start', (_, e) => ({ turnId: e.turnId }))
  on('turn.complete', () => ({ text: '' }))
  on('process.run', makeCoreStub(core))
  on('prompt.submit', (_, e) => {
    submittedWakeText = e.text
    return { text: e.text }
  })

  await $.session.start(INTERACTIVE_START)
  await clock.advance(5)
  await clock.settle()
  expect(submittedWakeText).toContain('mcp__agent-wake__inbox')

  // Unrelated human composer turn wins the race first -> must NOT confirm or clear activeAttempt.
  await $.turn.start({ turnId: 'human-turn', text: 'unrelated human prompt', origin: { kind: 'composer' } } as never)
  await $.turn.complete({ turnId: 'human-turn', reason: 'answer', answer: 'done', durationMs: 5, isAborted: false } as never)
  // Peer plugin turn -> must also NOT confirm or clear activeAttempt.
  await $.turn.start({ turnId: 'peer-turn', text: 'The other-plugin plugin sent a message:\nhello' } as never)
  await $.turn.complete({ turnId: 'peer-turn', reason: 'answer', answer: 'done', durationMs: 5, isAborted: false } as never)
  await clock.settle()

  expect(core.confirmedAttempts).toEqual([])
  expect(core.settledAttempts).toEqual([])

  // When the actual attributed agent-wake turn starts and finishes, it confirms and settles with its turnId.
  await $.turn.start({ turnId: 'wake-turn-99', text: wrapAttributedTurnText(submittedWakeText) } as never)
  await $.turn.complete({ turnId: 'wake-turn-99', reason: 'answer', answer: 'handled', durationMs: 12, isAborted: false } as never)
  await clock.settle()

  expect(core.confirmedAttempts).toEqual([
    { attemptId: 'attm_corr', evidence: 'host_turn_started', turnId: 'wake-turn-99', nonce: 'nonce_corr' },
  ])
  expect(core.settledAttempts).toEqual([{ attemptId: 'attm_corr', outcome: 'completed' }])
})

test('clears durable Stop on human composer input even when local cached stopped state is stale', async ($, on) => {
  const clock = mock.clock(on)
  mock.store(on)
  mock.env(on, { AGENT_WAKE_BIN: '/usr/local/bin/agent-wake', AGENT_WAKE_CLAUDE_POLL_MS: '5000' })
  const core = emptyState({ unread: 1, stopped: false })
  let pluginSubmits = 0

  on('session.start', () => ({ cwd: '/work' }))
  on('session.id', () => ({ value: core.sessionId }))
  on('session.info', () => ({ value: { state: { status: 'idle' } } } as never))
  on('prompt.read', () => ({ value: { text: '', cursor: 0 } }))
  on('command.register', () => ({ value: undefined }))
  on('tool.register', () => ({ value: undefined }))
  on('ui.status', () => ({ value: undefined }))
  on('process.run', makeCoreStub(core))
  on('prompt.submit', (_, e) => {
    if (e.origin?.kind !== 'composer') pluginSubmits += 1
    return { text: e.text }
  })

  await $.session.start(INTERACTIVE_START)
  await clock.advance(5)
  await clock.settle()

  // Another view stops the session in core between heartbeats; this view's local cache is still stopped=false.
  core.stopped = true

  // Human composer input must still send session clear-stop and resume wakes cleanly.
  await $.prompt.submit({ text: 'human resume', origin: { kind: 'composer' } } as never)
  await clock.settle()
  expect(core.stopped).toBe(false)
  expect(core.calls.some(argv => argv.includes('session') && argv.includes('clear-stop'))).toBe(true)

  core.pendingClaim = { attempt_id: 'attm_cross_view_clear', wake_nonce: 'nonce_cvc', delivery_ids: [1], notice_text: 'Agent Wake: 1 new unread event(s).' }
  await clock.advance(5_000)
  await clock.settle()
  expect(pluginSubmits).toBe(1)
})

test('keeps lease heartbeats running while a queued prompt.submit is pending', async ($, on) => {
  const clock = mock.clock(on)
  mock.store(on)
  mock.env(on, { AGENT_WAKE_BIN: '/usr/local/bin/agent-wake', AGENT_WAKE_CLAUDE_POLL_MS: '5000' })
  const core = emptyState({
    unread: 1,
    pendingClaim: { attempt_id: 'attm_queued', wake_nonce: 'nonce_q', delivery_ids: [1], notice_text: 'Agent Wake: 1 new unread event(s).' },
  })
  let releaseSubmit!: () => void
  const submitGate = new Promise<void>(resolve => { releaseSubmit = resolve })
  let queuedPromptText = ''

  on('session.start', () => ({ cwd: '/work' }))
  on('session.id', () => ({ value: core.sessionId }))
  on('session.info', () => ({ value: { state: { status: 'idle' } } } as never))
  on('prompt.read', () => ({ value: { text: '', cursor: 0 } }))
  on('command.register', () => ({ value: undefined }))
  on('tool.register', () => ({ value: undefined }))
  on('ui.status', () => ({ value: undefined }))
  on('turn.start', (_, e) => ({ turnId: e.turnId }))
  on('turn.complete', () => ({ text: '' }))
  on('process.run', makeCoreStub(core))
  on('prompt.submit', async (_, e) => {
    queuedPromptText = e.text
    await submitGate
    return { text: e.text }
  })

  await $.session.start(INTERACTIVE_START)
  await clock.advance(5)
  await clock.settle()
  expect(queuedPromptText).toContain('mcp__agent-wake__inbox')

  const heartbeatsBefore = core.calls.filter(argv => argv.includes('session') && argv.includes('heartbeat')).length
  const claimsBefore = core.calls.filter(argv => argv.includes('wake') && argv.includes('claim')).length

  // Advance 3 poll intervals while prompt.submit remains queued behind a competing turn:
  // heartbeats must continue renewing the lease and no duplicate wake claim may run.
  await clock.advance(5_000)
  await clock.settle()
  await clock.advance(5_000)
  await clock.settle()
  await clock.advance(5_000)
  await clock.settle()

  const heartbeatsAfter = core.calls.filter(argv => argv.includes('session') && argv.includes('heartbeat')).length
  const claimsAfter = core.calls.filter(argv => argv.includes('wake') && argv.includes('claim')).length
  expect(heartbeatsAfter - heartbeatsBefore).toBe(3)
  expect(claimsAfter).toBe(claimsBefore)

  // Once the queued prompt dequeues and starts its turn, confirmation and settlement complete cleanly.
  await $.turn.start({ turnId: 'turn-queued-1', text: wrapAttributedTurnText(queuedPromptText) } as never)
  releaseSubmit()
  await clock.settle()
  await $.turn.complete({ turnId: 'turn-queued-1', reason: 'answer', answer: 'done', durationMs: 10, isAborted: false } as never)
  await clock.settle()

  expect(core.confirmedAttempts).toEqual([
    { attemptId: 'attm_queued', evidence: 'host_turn_started', turnId: 'turn-queued-1', nonce: 'nonce_q' },
  ])
  expect(core.settledAttempts).toEqual([{ attemptId: 'attm_queued', outcome: 'completed' }])
})

test('does not submit a wake when mark-dispatching returns dropped (acked_before_dispatch)', async ($, on) => {
  const clock = mock.clock(on)
  mock.store(on)
  mock.env(on, { AGENT_WAKE_BIN: '/usr/local/bin/agent-wake', AGENT_WAKE_CLAUDE_POLL_MS: '5000' })
  const core = emptyState({
    unread: 1,
    pendingClaim: { attempt_id: 'attm_acked_race', wake_nonce: 'nonce_ar', delivery_ids: [1], notice_text: 'Agent Wake: 1 new unread event(s).' },
  })
  const baseStub = makeCoreStub(core)
  let pluginSubmits = 0

  on('session.start', () => ({ cwd: '/work' }))
  on('session.id', () => ({ value: core.sessionId }))
  on('session.info', () => ({ value: { state: { status: 'idle' } } } as never))
  on('prompt.read', () => ({ value: { text: '', cursor: 0 } }))
  on('command.register', () => ({ value: undefined }))
  on('tool.register', () => ({ value: undefined }))
  on('ui.status', () => ({ value: undefined }))
  on('process.run', (ctx, e) => {
    if (e.argv.includes('mark-dispatching')) {
      core.calls.push(e.argv)
      return {
        value: {
          exitCode: 0,
          stdout: JSON.stringify({
            protocol_version: 1,
            ok: true,
            attempt_id: 'attm_acked_race',
            state: 'dropped',
            reason: 'acked_before_dispatch',
          }),
          stderr: '',
          isStdoutTruncated: false,
          isStderrTruncated: false,
        },
      }
    }
    return baseStub(ctx, e)
  })
  on('prompt.submit', (_, e) => {
    pluginSubmits += 1
    return { text: e.text }
  })

  await $.session.start(INTERACTIVE_START)
  await clock.advance(5)
  await clock.settle()

  expect(pluginSubmits).toBe(0)
  expect(core.releasedAttempts).toEqual([])
  expect(core.confirmedAttempts).toEqual([])
})
