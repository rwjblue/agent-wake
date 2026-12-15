import { expect, mock, test } from 'claude-code/testing'

const interactiveStart = { surface: 'terminal' as const, isInteractive: true, cwd: '/tmp/probe' }

function setupBase(
  on: Parameters<Parameters<typeof test>[1]>[1],
  opts: {
    getSessionId: () => string
    getState?: () => { status: 'idle' | 'busy' | 'waiting'; waitingFor?: string }
    getDraft?: () => { text: string; cursor: number }
    trigger?: () => Record<string, unknown> | null
    onSubmit?: (e: { text: string; asUser?: boolean }) => Record<string, unknown>
    logs?: string[]
  },
) {
  const logs = opts.logs ?? []
  mock.env(on, {
    WAKE_PROBE_TAG: 'test-proc',
    WAKE_PROBE_TRIGGER_DIR: opts.trigger ? '/virtual/triggers' : '',
    WAKE_PROBE_LOG_DIR: opts.logs ? '/virtual/logs' : '',
  })
  on('session.start', () => ({ cwd: '/tmp/probe' }))
  on('session.id', () => ({ value: opts.getSessionId() }))
  on('session.end', (_, e) => ({ sessionId: e.sessionId }))
  on('session.info', () => ({
    value: {
      transcriptPath: `/tmp/probe/${opts.getSessionId()}.jsonl`,
      promptId: 'prompt-test',
      platform: 'linux',
      isHosted: false,
      state: opts.getState ? opts.getState() : { status: 'idle' },
    },
  }) as never)
  on('prompt.read', () => ({ value: opts.getDraft ? opts.getDraft() : { text: '', cursor: 0 } }))
  on('ui.status', () => ({ value: undefined }))
  on('prompt.submit', (_, e) =>
    (opts.onSubmit ? opts.onSubmit(e) : { text: e.text, origin: { kind: 'plugin', name: 'wake-probe' } }) as never,
  )
  on('fs.exists', (_, e) => {
    const trig = opts.trigger?.()
    return { value: Boolean(trig) && e.path === `/virtual/triggers/${opts.getSessionId()}.json` }
  })
  on('fs.read', (_, e) => {
    if (e.path.startsWith('/virtual/triggers/')) {
      return { value: JSON.stringify(opts.trigger?.() ?? {}) }
    }
    return { value: logs.join('') }
  })
  on('fs.write', (_, e) => {
    const rec = e as unknown as { data?: string; text?: string; content?: string }
    logs.push(String(rec.data ?? rec.text ?? rec.content ?? ''))
    return { value: undefined }
  })
  return { logs }
}

test('binds on session.start and exposes session state via wake-probe-status', async ($, on) => {
  mock.clock(on)
  mock.store(on)
  setupBase(on, {
    getSessionId: () => 'sess-initial',
    getState: () => ({ status: 'idle' }),
  })

  await $.session.start(interactiveStart)
  const status = JSON.parse((await $.command.run({ command: 'wake-probe-status', args: '' })).text)
  expect(status.boundSessionId).toBe('sess-initial')
  expect(status.currentSessionId).toBe('sess-initial')
  expect(status.status).toBe('idle')

  await $.session.end({ reason: 'prompt_input_exit', sessionId: 'sess-initial' })
})

test('defers background wake when session is waiting on a permission prompt', async ($, on) => {
  const clock = mock.clock(on)
  mock.store(on)
  const submitted: unknown[] = []
  const logs: string[] = []
  setupBase(on, {
    getSessionId: () => 'sess-perm',
    getState: () => ({ status: 'waiting', waitingFor: 'permission prompt' }),
    trigger: () => ({ id: 't-perm', action: 'submit_guarded', text: 'WAKE-PERM' }),
    onSubmit: (e) => {
      submitted.push(e)
      return { text: e.text }
    },
    logs,
  })

  await $.session.start(interactiveStart)
  await clock.advance(300)
  await $.session.end({ reason: 'prompt_input_exit', sessionId: 'sess-perm' })

  expect(submitted.length).toBe(0)
  expect(logs.some((l) => l.includes('"reason":"not_idle"') && l.includes('permission prompt'))).toBe(true)
})

test('defers background wake when user has an unsent draft in the composer', async ($, on) => {
  const clock = mock.clock(on)
  mock.store(on)
  const submitted: unknown[] = []
  const logs: string[] = []
  setupBase(on, {
    getSessionId: () => 'sess-draft',
    getDraft: () => ({ text: 'user typing draft', cursor: 17 }),
    trigger: () => ({ id: 't-draft', action: 'submit_guarded', text: 'WAKE-DRAFT' }),
    onSubmit: (e) => {
      submitted.push(e)
      return { text: e.text }
    },
    logs,
  })

  await $.session.start(interactiveStart)
  await clock.advance(300)
  await $.session.end({ reason: 'prompt_input_exit', sessionId: 'sess-draft' })

  expect(submitted.length).toBe(0)
  expect(logs.some((l) => l.includes('"reason":"non_empty_draft"') && l.includes('"draftLength":17'))).toBe(true)
})

test('submits attributed prompt when idle with empty composer and surfaces Escape drops', async ($, on) => {
  const clock = mock.clock(on)
  mock.store(on)
  const calls: Array<{ text: string; asUser?: boolean }> = []
  const logs: string[] = []
  let activeTrigger: Record<string, unknown> = { id: 't-ok', action: 'submit_guarded', text: 'WAKE-OK' }
  let dropNext = false

  setupBase(on, {
    getSessionId: () => 'sess-idle',
    trigger: () => activeTrigger,
    onSubmit: (e) => {
      calls.push({ text: e.text, asUser: e.asUser })
      if (dropNext) return { drop: 'the session was stopped and nobody has sent input since' }
      return { text: e.text, origin: { kind: 'plugin', name: 'wake-probe' } }
    },
    logs,
  })

  await $.session.start(interactiveStart)
  await clock.advance(300)
  expect(calls.length).toBe(1)
  expect(calls[0].text).toBe('WAKE-OK')
  expect(calls[0].asUser).not.toBe(true)

  dropNext = true
  activeTrigger = { id: 't-drop', action: 'submit_guarded', text: 'WAKE-AFTER-ESC' }
  await clock.advance(300)
  await $.session.end({ reason: 'prompt_input_exit', sessionId: 'sess-idle' })

  expect(calls.length).toBe(2)
  expect(logs.some((l) => l.includes('the session was stopped and nobody has sent input since'))).toBe(true)
})

test('rechecks session id immediately before submit even with zero artificial delay', async ($, on) => {
  const clock = mock.clock(on)
  mock.store(on)
  let currentId = 'sess-A'
  const submitted: unknown[] = []
  const logs: string[] = []
  setupBase(on, {
    getSessionId: () => currentId,
    getDraft: () => {
      // Simulate a session switch occurring during the async readiness check right before submit.
      currentId = 'sess-B'
      return { text: '', cursor: 0 }
    },
    trigger: () => ({ id: 't-nodelay-switch', action: 'submit_guarded', oneShot: true, text: 'STALE-WAKE-NODELAY' }),
    onSubmit: (e) => {
      submitted.push(e)
      return { text: e.text }
    },
    logs,
  })

  await $.session.start(interactiveStart)
  await clock.advance(300)
  await $.session.end({ reason: 'prompt_input_exit', sessionId: 'sess-B' })

  expect(submitted.length).toBe(0)
  expect(logs.some((l) => l.includes('trigger.aborted_session_changed'))).toBe(true)
})

test('gates on the final pre-submit draft read when user begins typing right before submit', async ($, on) => {
  const clock = mock.clock(on)
  mock.store(on)
  let draftReads = 0
  const submitted: unknown[] = []
  const logs: string[] = []
  setupBase(on, {
    getSessionId: () => 'sess-race',
    getDraft: () => {
      draftReads += 1
      // Initial check sees empty box; final pre-submit check sees user started typing.
      return draftReads === 1 ? { text: '', cursor: 0 } : { text: 'late draft', cursor: 10 }
    },
    trigger: () => ({ id: 't-draft-race', action: 'submit_guarded', oneShot: true, text: 'WAKE-RACE-DRAFT' }),
    onSubmit: (e) => {
      submitted.push(e)
      return { text: e.text }
    },
    logs,
  })

  await $.session.start(interactiveStart)
  await clock.advance(300)
  await $.session.end({ reason: 'prompt_input_exit', sessionId: 'sess-race' })

  expect(submitted.length).toBe(0)
  expect(logs.some((l) => l.includes('"reason":"non_empty_draft_pre_submit"') && l.includes('"draftLength":10'))).toBe(true)
})

test('fails closed when prompt.read throws instead of treating draft as empty', async ($, on) => {
  const clock = mock.clock(on)
  mock.store(on)
  const submitted: unknown[] = []
  const logs: string[] = []
  setupBase(on, {
    getSessionId: () => 'sess-draft-err',
    getDraft: () => {
      throw new Error('composer unavailable')
    },
    trigger: () => ({ id: 't-draft-err', action: 'submit_guarded', oneShot: true, text: 'WAKE-ERR-DRAFT' }),
    onSubmit: (e) => {
      submitted.push(e)
      return { text: e.text }
    },
    logs,
  })

  await $.session.start(interactiveStart)
  await clock.advance(300)
  await $.session.end({ reason: 'prompt_input_exit', sessionId: 'sess-draft-err' })

  expect(submitted.length).toBe(0)
  expect(logs.some((l) => l.includes('"reason":"draft_read_failed"'))).toBe(true)
})
