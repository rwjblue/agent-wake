import { expect, mock, test } from 'claude-code/testing'

type HarnessOptions = {
  sessionId?: string
  state?: { status: 'busy' | 'waiting' | 'idle'; waitingFor?: 'permission prompt' | 'input needed' }
  draft?: { text: string; cursor: number } | { deny: string } | { malformed: true }
  surfaces?: readonly ('desktop' | 'terminal')[]
  submitResponse?: { drop: string } | null
  notifyResponse?: { isSent: true; channel: 'client' } | { isSent: false; reason: 'no-surface' }
  probeDir?: string
  initialStore?: Readonly<Record<string, unknown>>
  onPromptRead?: ($: Parameters<Parameters<typeof test>[1]>[0]) => Promise<void> | void
  onSessionId?: (callCount: number) => string | void
  onSubmit?: (
    e: { text: string; origin: { kind: string; asUser?: boolean } },
  ) => Promise<{ drop?: string } | void> | { drop?: string } | void
}

function setupDesktopHarness(on: Parameters<typeof mock.clock>[0], opts: HarnessOptions = {}) {
  const probeDir = opts.probeDir ?? '/tmp/aw20-test'
  let currentSessionId = opts.sessionId ?? 'sess-desktop-a'
  let sessionIdCalls = 0
  const files = new Map<string, string>()
  const submitted: Array<{ text: string; asUser?: boolean }> = []
  const toasts: string[] = []
  const statuses: Array<string | undefined> = []
  const registeredCommands: string[] = []

  let currentState = opts.state ?? { status: 'idle' as const }
  let currentDraft = opts.draft ?? { text: '', cursor: 0 }
  let currentSurfaces = [...(opts.surfaces ?? [])]
  let submitResponse = opts.submitResponse ?? null

  const clock = mock.clock(on, { now: 1_700_000_000_000 })
  mock.store(on, opts.initialStore)
  mock.env(on, {
    AGENT_WAKE_PROBE_DIR: probeDir,
    AGENT_WAKE_PROBE_POLL_MS: '100',
    CLAUDE_CODE_ENTRYPOINT: 'claude-desktop',
    CLAUDE_CODE_MESSAGING_SOCKET: '/tmp/fake-inbox.sock',
  })

  on('session.id', () => {
    sessionIdCalls += 1
    const override = opts.onSessionId?.(sessionIdCalls)
    if (typeof override === 'string') {
      currentSessionId = override
    }
    return { value: currentSessionId }
  })
  on('session.surfaces', () => ({ value: [...currentSurfaces] }))
  on('session.version', () => ({ value: { version: '2.1.348', base: '2.1.348' } }))
  on('session.info', () => ({
    value: {
      transcriptPath: `${probeDir}/transcripts/${currentSessionId}.jsonl`,
      platform: 'macos',
      isHosted: false,
      isWorkspaceRemote: false,
      state: currentState,
    },
  }))
  on('session.start', (_$, e) => ({ cwd: e.cwd }))
  on('session.attach', (_$, e) => {
    if (!currentSurfaces.includes(e.surface as 'desktop' | 'terminal')) {
      currentSurfaces.push(e.surface as 'desktop' | 'terminal')
    }
    return { clientId: e.clientId }
  })
  on('session.detach', (_$, e) => {
    currentSurfaces = currentSurfaces.filter(s => s !== e.surface)
    return { clientId: e.clientId }
  })
  on('session.state', (_$, e) => {
    currentState = { status: e.status, waitingFor: e.waitingFor as 'permission prompt' | undefined }
    return { status: e.status }
  })
  on('session.stop', (_$, e) => ({ isTurnRunning: e.isTurnRunning }))
  on('session.end', (_$, e) => ({ sessionId: e.sessionId }))
  on('turn.start', (_$, e) => ({ turnId: e.turnId }))
  on('turn.complete', (_$, e) => ({ text: e.answer }))

  on('command.register', (_$, e) => {
    registeredCommands.push(e.name)
    return { value: { command: e.name } }
  })

  on('fs.read', (_$, e) => {
    const content = files.get(e.path)
    if (content === undefined) {
      return { deny: `ENOENT: ${e.path}` }
    }
    return { value: content }
  })
  on('fs.write', (_$, e) => {
    files.set(e.path, e.text ?? e.base64 ?? '')
    return { value: undefined }
  })

  on('prompt.read', async ($) => {
    if (opts.onPromptRead) {
      await opts.onPromptRead($)
    }
    if ('deny' in currentDraft) {
      return { deny: currentDraft.deny }
    }
    if ('malformed' in currentDraft) {
      return { value: { text: null as unknown as string, cursor: 0 } }
    }
    return { value: currentDraft }
  })

  on('prompt.submit', async (_$, e) => {
    if (e.origin.kind === 'plugin') {
      submitted.push({ text: e.text, asUser: e.origin.asUser })
      if (opts.onSubmit) {
        const custom = await opts.onSubmit(e)
        if (custom && 'drop' in custom && custom.drop) {
          return { drop: custom.drop }
        }
      }
      if (submitResponse) {
        return submitResponse
      }
    }
    return { text: e.text, context: e.context, origin: e.origin }
  })

  on('ui.notify', () => ({
    value: opts.notifyResponse ?? { isSent: false, reason: 'no-surface' },
  }))
  on('ui.toast', (_$, e) => {
    toasts.push(e.text)
    return { value: undefined }
  })
  on('ui.status', (_$, e) => {
    statuses.push(e.text)
    return { value: undefined }
  })

  return {
    probeDir,
    get sessionId() {
      return currentSessionId
    },
    clock,
    files,
    submitted,
    toasts,
    statuses,
    registeredCommands,
    setSessionId(nextId: string) {
      currentSessionId = nextId
    },
    setInbox(msg: Record<string, unknown>, targetId = currentSessionId) {
      files.set(`${probeDir}/inbox/${targetId}.json`, JSON.stringify(msg))
    },
    setState(nextState: typeof currentState) {
      currentState = nextState
    },
    setDraft(nextDraft: typeof currentDraft) {
      currentDraft = nextDraft
    },
    setSubmitResponse(nextResponse: typeof submitResponse) {
      submitResponse = nextResponse
    },
    readReceipt(eventId: string) {
      const raw = files.get(`${probeDir}/receipts/${eventId}.json`)
      return raw ? JSON.parse(raw) : null
    },
    readSessionRecord(id = currentSessionId) {
      const raw = files.get(`${probeDir}/sessions/${id}.json`)
      return raw ? JSON.parse(raw) : null
    },
  }
}

test('arms on Desktop SDK session.start (surface: null, isInteractive: false) and correlates marker-matched turns', async ($, on) => {
  const h = setupDesktopHarness(on, { sessionId: 'sess-desktop-a' })

  await $.session.start({ cwd: '/workspace/demo', surface: null, isInteractive: false })
  expect(h.registeredCommands).toContain('wake-probe-status')

  await $.session.attach({ surface: 'desktop', clientId: 'desktop:1' })
  expect(h.readSessionRecord().attachedSurfaces).toContain('desktop')

  h.setInbox({
    eventId: 'evt-001',
    targetSessionId: 'sess-desktop-a',
    mode: 'wake',
    text: 'Check synthetic alert #1',
  })

  await h.clock.advance(150)
  expect(h.submitted).toHaveLength(1)
  expect(h.submitted[0].text).toContain('[aw20-wake:evt-001:')
  expect(h.submitted[0].text).toContain('Check synthetic alert #1')
  expect(h.readReceipt('evt-001')).toMatchObject({
    status: 'submitted',
    suppressionRecorded: true,
    draftStatusObserved: 'known_empty',
    draftLengthObserved: 0,
  })

  // Second poll with the same eventId must not duplicate delivery.
  await h.clock.advance(150)
  expect(h.submitted).toHaveLength(1)

  // Correlated turn.start / turn.complete confirm execution via the unique marker + turnId.
  await $.turn.start({ turnId: 'turn-1', text: h.submitted[0].text })
  expect(h.readReceipt('evt-001')).toMatchObject({ status: 'turn_started', turnId: 'turn-1' })
  await $.turn.complete({
    turnId: 'turn-1',
    answer: 'ACK',
    durationMs: 420,
    isAborted: false,
    reason: 'answer',
  })
  expect(h.readReceipt('evt-001')).toMatchObject({
    status: 'turn_completed',
    turnId: 'turn-1',
    reason: 'answer',
    isAborted: false,
  })

  await $.session.end({ reason: 'other', sessionId: 'sess-desktop-a', resume: { id: 'sess-desktop-a' } })
  expect(h.readSessionRecord().active).toBe(false)
})

test('ignores inbox events targeting another saved conversation in the same workspace', async ($, on) => {
  const h = setupDesktopHarness(on, { sessionId: 'sess-desktop-b' })
  await $.session.start({ cwd: '/workspace/demo', surface: null, isInteractive: false })

  h.setInbox({ eventId: 'evt-a', targetSessionId: 'sess-desktop-a', text: 'For A only' }, 'sess-desktop-a')
  h.setInbox({ eventId: 'evt-wrong', targetSessionId: 'sess-desktop-a', text: 'Mismatched' }, 'sess-desktop-b')

  await h.clock.advance(150)
  expect(h.submitted).toHaveLength(0)

  await $.session.end({ reason: 'other', sessionId: 'sess-desktop-b', resume: { id: 'sess-desktop-b' } })
})

test('defers while busy or waiting on approval, and delivers once idle', async ($, on) => {
  const h = setupDesktopHarness(on, {
    sessionId: 'sess-busy',
    state: { status: 'waiting', waitingFor: 'permission prompt' },
  })
  await $.session.start({ cwd: '/workspace/demo', surface: null, isInteractive: false })

  h.setInbox({ eventId: 'evt-wait', text: 'Wake after approval' })
  await h.clock.advance(150)
  expect(h.submitted).toHaveLength(0)
  expect(h.readReceipt('evt-wait')).toMatchObject({
    status: 'deferred',
    reason: 'session_waiting',
    waitingFor: 'permission prompt',
  })

  await $.session.state({ status: 'idle' })
  await h.clock.advance(150)
  expect(h.submitted).toHaveLength(1)
  expect(h.readReceipt('evt-wait')).toMatchObject({ status: 'submitted' })

  await $.session.end({ reason: 'other', sessionId: 'sess-busy', resume: { id: 'sess-busy' } })
})

test('defers when prompt.read reports a draft and resumes when draft clears', async ($, on) => {
  const h = setupDesktopHarness(on, {
    sessionId: 'sess-draft',
    draft: { text: 'unsent user reply', cursor: 17 },
  })
  await $.session.start({ cwd: '/workspace/demo', surface: null, isInteractive: false })

  h.setInbox({ eventId: 'evt-draft', text: 'Do not clobber draft' })
  await h.clock.advance(150)
  expect(h.submitted).toHaveLength(0)
  expect(h.readReceipt('evt-draft')).toMatchObject({
    status: 'deferred',
    reason: 'draft_present',
    draftLength: 17,
  })

  h.setDraft({ text: '', cursor: 0 })
  await h.clock.advance(150)
  expect(h.submitted).toHaveLength(1)

  await $.session.end({ reason: 'other', sessionId: 'sess-draft', resume: { id: 'sess-draft' } })
})

test('fails closed when prompt.read fails or returns malformed data (unknown draft)', async ($, on) => {
  const h = setupDesktopHarness(on, {
    sessionId: 'sess-draft-unknown',
    draft: { deny: 'prompt box unavailable' },
  })
  await $.session.start({ cwd: '/workspace/demo', surface: null, isInteractive: false })

  h.setInbox({ eventId: 'evt-unknown-draft', text: 'Must not submit on unknown draft' })
  await h.clock.advance(150)
  expect(h.submitted).toHaveLength(0)
  expect(h.readReceipt('evt-unknown-draft')).toMatchObject({
    status: 'deferred',
    reason: 'draft_unknown',
  })

  // Malformed prompt box shape must also fail closed rather than look empty.
  h.setDraft({ malformed: true })
  await h.clock.advance(150)
  expect(h.submitted).toHaveLength(0)
  expect(h.readReceipt('evt-unknown-draft')).toMatchObject({
    status: 'deferred',
    reason: 'draft_unknown',
    error: 'invalid_prompt_box',
  })

  await $.session.end({
    reason: 'other',
    sessionId: 'sess-draft-unknown',
    resume: { id: 'sess-draft-unknown' },
  })
})

test(
  'aborts before $.prompt.submit when a second concurrent context wins pre-submit CAS',
  {
    plugins: [
      {
        name: 'peer-context',
        tier: 'prepend',
        register(peerOn) {
          let raced = false
          // Simulate a second concurrent context committing a versioned claim right
          // between context 1's readClaim (version 0) and reserveClaim (ifVersion: 0).
          peerOn('prompt.read', async (peer$, e, next) => {
            if (!raced) {
              raced = true
              await peer$.store.set(
                'wake:claim:sess-cas',
                {
                  eventId: 'evt-race',
                  phase: 'reserved',
                  nonce: 'peer-ctx-1',
                  prevConfirmedId: null,
                },
                { ifVersion: 0 },
              )
            }
            return next(e)
          })
        },
      },
    ],
  },
  async ($, on) => {
    const h = setupDesktopHarness(on, { sessionId: 'sess-cas' })
    await $.session.start({ cwd: '/workspace/demo', surface: null, isInteractive: false })

    // Context 2 loses the pre-submit CAS reservation to peer-ctx-1 -> 0 submits from loser.
    h.setInbox({ eventId: 'evt-race', text: 'Only one context may submit' })
    await h.clock.advance(150)
    expect(h.submitted).toHaveLength(0)
    expect(h.readReceipt('evt-race')).toBeNull()
    expect(h.files.get(`${h.probeDir}/events/sess-cas.jsonl`) ?? '').toContain('"kind":"wake.skipped.cas_conflict"')

    // While peer-ctx-1 holds a reserved claim, a different queued event also stays blocked before submit.
    h.setInbox({ eventId: 'evt-race-2', text: 'Blocked while peer reservation is active' })
    await h.clock.advance(150)
    expect(h.submitted).toHaveLength(0)
    expect(h.files.get(`${h.probeDir}/events/sess-cas.jsonl`) ?? '').toContain('"kind":"wake.deferred.claim_active"')

    await $.session.end({ reason: 'other', sessionId: 'sess-cas', resume: { id: 'sess-cas' } })
  },
)

test('does not attribute an unrelated turn starting before $.prompt.submit resolves', async ($, on) => {
  let resolveSubmit: (() => void) | null = null
  let notifySubmitEntered: (() => void) | null = null
  const submitEntered = new Promise<void>(resolve => {
    notifySubmitEntered = resolve
  })

  const h = setupDesktopHarness(on, {
    sessionId: 'sess-unrelated-turn',
    onSubmit() {
      notifySubmitEntered!()
      return new Promise<void>(resolve => {
        resolveSubmit = resolve
      })
    },
  })
  await $.session.start({ cwd: '/workspace/demo', surface: null, isInteractive: false })

  h.setInbox({ eventId: 'evt-inflight', text: 'Wake message' })
  // Kick off the poll without blocking on the held $.prompt.submit promise.
  const pollAdvance = h.clock.advance(150)
  await submitEntered
  expect(h.submitted).toHaveLength(1)
  expect(resolveSubmit).not.toBeNull()

  // An unrelated human turn starts and finishes while $.prompt.submit is still unresolved.
  await $.turn.start({ turnId: 'turn-human', text: 'unrelated user question' })
  await $.turn.complete({
    turnId: 'turn-human',
    answer: 'human reply',
    durationMs: 120,
    isAborted: false,
    reason: 'answer',
  })
  expect(h.readReceipt('evt-inflight')).toBeNull()

  // Now let $.prompt.submit resolve and fire the actual marker-matched wake turn.
  resolveSubmit!()
  await pollAdvance
  expect(h.readReceipt('evt-inflight')).toMatchObject({ status: 'submitted' })

  await $.turn.start({ turnId: 'turn-wake', text: h.submitted[0].text })
  expect(h.readReceipt('evt-inflight')).toMatchObject({
    status: 'turn_started',
    turnId: 'turn-wake',
  })
  await $.turn.complete({
    turnId: 'turn-wake',
    answer: 'wake reply',
    durationMs: 250,
    isAborted: false,
    reason: 'answer',
  })
  expect(h.readReceipt('evt-inflight')).toMatchObject({
    status: 'turn_completed',
    turnId: 'turn-wake',
    reason: 'answer',
  })

  await $.session.end({
    reason: 'other',
    sessionId: 'sess-unrelated-turn',
    resume: { id: 'sess-unrelated-turn' },
  })
})

test('aborts before $.prompt.submit and releases reservation when session switches mid-poll', async ($, on) => {
  let draftChecked = false
  let switched = false
  const h = setupDesktopHarness(on, {
    sessionId: 'sess-switch-a',
    onPromptRead() {
      draftChecked = true
    },
    onSessionId() {
      // Simulate /clear or /resume switching the active session right after pre-submit
      // CAS reservation commits and before $.prompt.submit is invoked.
      if (draftChecked && !switched) {
        switched = true
        return 'sess-switch-b'
      }
      return undefined
    },
  })
  await $.session.start({ cwd: '/workspace/demo', surface: null, isInteractive: false })

  h.setInbox({ eventId: 'evt-switch', targetSessionId: 'sess-switch-a', text: 'Only for A' }, 'sess-switch-a')
  await h.clock.advance(150)

  expect(switched).toBe(true)
  expect(h.submitted).toHaveLength(0)
  expect(h.readReceipt('evt-switch')).toMatchObject({
    status: 'deferred',
    reason: 'session_switched',
    expectedSessionId: 'sess-switch-a',
    liveSessionId: 'sess-switch-b',
  })

  // Switching back to sess-switch-a proves the earlier CAS reservation was released
  // (not left wedged in 'reserved'), allowing evt-switch to deliver cleanly to A.
  h.setSessionId('sess-switch-a')
  await h.clock.advance(150)
  expect(h.submitted).toHaveLength(1)
  expect(h.readReceipt('evt-switch')).toMatchObject({
    status: 'submitted',
    sessionId: 'sess-switch-a',
  })

  await $.session.end({
    reason: 'other',
    sessionId: 'sess-switch-a',
    resume: { id: 'sess-switch-a' },
  })
})

test('fails closed after Stop or engine drop without suppressing future retry', async ($, on) => {
  const h = setupDesktopHarness(on, { sessionId: 'sess-stop' })
  await $.session.start({ cwd: '/workspace/demo', surface: null, isInteractive: false })

  // Engine drop (e.g. post-Stop refusal from core) must release reservation, not suppress retry.
  h.setSubmitResponse({ drop: 'the session was stopped and nobody has sent input since' })
  h.setInbox({ eventId: 'evt-stop', text: 'Wake after Stop' })

  await h.clock.advance(150)
  expect(h.submitted).toHaveLength(1)
  expect(h.readReceipt('evt-stop')).toMatchObject({
    status: 'dropped',
    drop: 'the session was stopped and nobody has sent input since',
  })

  // Explicit session.stop hook defers until user sends input.
  await $.session.stop({ isTurnRunning: true, source: 'user', via: 'client' })
  h.setSubmitResponse(null)
  await h.clock.advance(150)
  expect(h.submitted).toHaveLength(1)
  expect(h.readReceipt('evt-stop')).toMatchObject({ status: 'deferred', reason: 'stopped_by_user' })

  // User sends a Desktop SDK prompt -> clears stoppedByUser -> pending event can now submit.
  await $.prompt.submit({ text: 'continue', wait: false, origin: { kind: 'sdk' } })
  await h.clock.advance(150)
  expect(h.submitted).toHaveLength(2)
  expect(h.readReceipt('evt-stop')).toMatchObject({ status: 'submitted', suppressionRecorded: true })

  await $.session.end({ reason: 'other', sessionId: 'sess-stop', resume: { id: 'sess-stop' } })
})

test('records Desktop ui.notify no-surface result and falls back to toast + status', async ($, on) => {
  const h = setupDesktopHarness(on, {
    sessionId: 'sess-notify',
    notifyResponse: { isSent: false, reason: 'no-surface' },
  })
  await $.session.start({ cwd: '/workspace/demo', surface: null, isInteractive: false })

  h.setInbox({ eventId: 'evt-notify', mode: 'notify', text: 'PR #42 checks failed' })
  await h.clock.advance(150)

  expect(h.submitted).toHaveLength(0)
  expect(h.toasts).toContain('[aw20-probe] PR #42 checks failed')
  expect(h.statuses).toContain('aw20-probe: PR #42 checks failed')
  expect(h.readReceipt('evt-notify')).toMatchObject({
    status: 'notified',
    notifyResult: { isSent: false, reason: 'no-surface' },
    fallbackUsed: true,
  })

  await $.session.end({ reason: 'other', sessionId: 'sess-notify', resume: { id: 'sess-notify' } })
})

test('injects next-turn-context onto the next non-plugin prompt without proactive wake', async ($, on) => {
  const h = setupDesktopHarness(on, { sessionId: 'sess-ctx' })
  await $.session.start({ cwd: '/workspace/demo', surface: null, isInteractive: false })

  h.setInbox({
    eventId: 'evt-ctx',
    mode: 'next-turn-context',
    text: 'Pending synthetic alert: build green.',
  })
  await h.clock.advance(150)

  expect(h.submitted).toHaveLength(0)
  expect(h.readReceipt('evt-ctx')).toMatchObject({ status: 'stashed_for_next_turn' })

  const out = await $.prompt.submit({ text: 'what next?', wait: false, origin: { kind: 'sdk' } })
  expect('drop' in out && out.drop).toBeFalsy()
  if (!('drop' in out && out.drop)) {
    expect(out.context).toContain('Pending synthetic alert: build green.')
  }
  expect(h.readReceipt('evt-ctx')).toMatchObject({ status: 'context_injected' })

  await $.session.end({ reason: 'other', sessionId: 'sess-ctx', resume: { id: 'sess-ctx' } })
})

test('renders AbovePrompt diagnostic row on desktop surface', async ($, on) => {
  const h = setupDesktopHarness(on, { sessionId: 'sess-ui-123456' })
  await $.session.start({ cwd: '/workspace/demo', surface: null, isInteractive: false })

  const ui = await $.ui.mount({
    plugin: 'aw20-desktop-probe',
    surface: 'desktop',
    component: 'AbovePrompt',
    props: {},
  })

  expect(await ui.keepsBeneath()).toBe(true)
  const textNode = await ui.find({ type: 'Text' })
  expect(textNode?.text).toContain('aw20-probe | session=sess-ui- | surface=desktop')

  await ui.unmount()
  await $.session.end({ reason: 'other', sessionId: 'sess-ui-123456', resume: { id: 'sess-ui-123456' } })
})
