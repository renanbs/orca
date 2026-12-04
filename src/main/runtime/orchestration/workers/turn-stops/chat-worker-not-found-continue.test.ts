import { afterEach, describe, expect, it, vi } from 'vitest'
import { AGENT_JOURNAL_THREAD_SCOPE } from '../../../../../shared/agent-session/journal/agent-session-journal-types'
import {
  agentJournalItemKey,
  agentJournalSubmissionKey
} from '../../../../../shared/agent-session/journal/agent-session-journal-item-key'
import { NATIVE_CHAT_USAGE_LIMIT_CONTINUE_MESSAGE } from '../../../../../shared/native-chat/transcript/continuation/native-chat-usage-limit-cut'
import { HOST_TEST_NOW as NOW } from '../../../../native-chat/agent-session-wire/host/testing/structured-agent-session-host-test-data.test-fixture'
import { eventually } from '../../../../native-chat/agent-session-wire/host/testing/structured-agent-session-queued-message-rig-provider.test-fixture'
import { escalateChatWorkerError } from './chat-worker-error-escalation'
import { ANTIGRAVITY_NOT_FOUND_WARNING } from './chat-worker-not-found-continue'
import {
  WORKER,
  appendCompletedTurnAfterPreflight,
  createSupervisedHarness,
  disposeSupervisedHarnesses,
  pauseNextTagLookup,
  translateAntigravityTurn
} from './chat-worker-not-found-continue.test-fixture'
import { observeWorker } from './worker-presence-report'

const UNAUTHENTICATED_WARNING = '\u26a0 UNAUTHENTICATED (code 401): Token expired.'
const INVALID_ARGUMENT_WARNING = '\u26a0 INVALID_ARGUMENT (code 400): Corrupted thought signature.'
const QUOTA_WARNING = '\u26a0 RESOURCE_EXHAUSTED (code 429): You exceeded your current quota.'
const OTHER_NOT_FOUND_WARNING = '\u26a0 NOT_FOUND (code 404): Model not found.'

afterEach(disposeSupervisedHarnesses)

describe('supervised Antigravity NOT_FOUND (code 404) one-shot auto-continue', () => {
  it('continues once automatically on exact NOT_FOUND (code 404), is idempotent per failed turn, and escalates a second 404 without looping', async () => {
    const h = await createSupervisedHarness()
    const first = await h.appendFailedTurnFromNotice('turn-1', ANTIGRAVITY_NOT_FOUND_WARNING)

    await escalateChatWorkerError(first.failure, h.deps)
    // Retrying the exact same failed turn is idempotent and does not send a second continue.
    await escalateChatWorkerError(first.failure, h.deps)

    const continues = await h.hostContinuations()
    expect(continues).toHaveLength(1)
    const continueId = continues[0]!.clientMessageId
    const continueBody = await h.journal.reads.submissionBody(continueId)
    expect(continueBody).toMatchObject({
      kind: 'message',
      role: 'user',
      blocks: [{ type: 'text', text: NATIVE_CHAT_USAGE_LIMIT_CONTINUE_MESSAGE }]
    })

    const firstMail = h.coordinatorMail()
    expect(firstMail).toHaveLength(1)
    expect(firstMail[0]!.type).toBe('status')
    expect(firstMail[0]!.body).toContain('Orca continued this worker once automatically')
    expect(firstMail[0]!.body).not.toContain('orchestration send --to dispatch:')
    expect(JSON.parse(firstMail[0]!.payload!)).toMatchObject({
      dispatchId: h.dispatch!.id,
      requestId: first.turnItemId,
      autoContinued: true
    })

    // Complete the continuation turn and run another turn; the one-shot budget does not reset.
    await h.rig.settleAccepted(continueId, 'resumed')
    await h.journal.appendItem(
      { provider: 'orca', clientMessageId: 'turn-2' },
      {
        kind: 'turn',
        turnId: 'turn-2',
        userItemId: agentJournalSubmissionKey(continueId),
        state: 'completed',
        outcome: 'success',
        startedAt: NOW + 20,
        completedAt: NOW + 25
      },
      { fence: h.fence(), turnScope: AGENT_JOURNAL_THREAD_SCOPE }
    )
    h.advanceClock(30)

    const second = await h.appendFailedTurnFromNotice('turn-3', ANTIGRAVITY_NOT_FOUND_WARNING)
    await escalateChatWorkerError(second.failure, h.deps)

    expect(await h.hostContinuations()).toHaveLength(0)
    const allMail = h.coordinatorMail()
    expect(allMail).toHaveLength(2)
    expect(allMail[1]!.type).toBe('escalation')
    expect(allMail[1]!.body).toContain(ANTIGRAVITY_NOT_FOUND_WARNING)
    expect(allMail[1]!.body).toContain(
      'Orca already continued this worker once automatically on this dispatch and will not continue it again.'
    )
    expect(JSON.parse(allMail[1]!.payload!)).toMatchObject({
      dispatchId: h.dispatch!.id,
      autoContinueExhausted: true
    })
  })

  it('never replenishes the budget after a manual resume and long no-output wait, escalating with the already-continued fact', async () => {
    const h = await createSupervisedHarness()
    const first = await h.appendFailedTurnFromNotice('turn-1', ANTIGRAVITY_NOT_FOUND_WARNING)
    await escalateChatWorkerError(first.failure, h.deps)

    const continues = await h.hostContinuations()
    expect(continues).toHaveLength(1)
    const continueId = continues[0]!.clientMessageId
    await h.rig.settleAccepted(continueId, 'resumed')
    await h.journal.appendItem(
      { provider: 'orca', clientMessageId: 'turn-2' },
      {
        kind: 'turn',
        turnId: 'turn-2',
        userItemId: agentJournalSubmissionKey(continueId),
        state: 'completed',
        outcome: 'success',
        startedAt: NOW + 20,
        completedAt: NOW + 25
      },
      { fence: h.fence(), turnScope: AGENT_JOURNAL_THREAD_SCOPE }
    )
    h.advanceClock(30)

    // Manual resume from the coordinator, followed by a 10+ minute no-output wait before a second 404.
    const manualResume = h.rig.send('manual resume from coordinator', undefined, {
      internal: true,
      from: { kind: 'agent', senders: [], orchestration: null }
    })
    expect(await manualResume.result).toMatchObject({ ok: true })
    await h.rig.settleAccepted(manualResume.id, 'accepted')
    h.advanceClock(10 * 60_000 + 5_000)

    const second = await h.appendFailedTurnFromNotice('turn-3', ANTIGRAVITY_NOT_FOUND_WARNING)
    await escalateChatWorkerError(second.failure, h.deps)

    expect(await h.hostContinuations()).toHaveLength(0)
    const mail = h.coordinatorMail()
    expect(mail).toHaveLength(2)
    expect(mail[1]!.type).toBe('escalation')
    expect(mail[1]!.body).toContain(ANTIGRAVITY_NOT_FOUND_WARNING)
    expect(mail[1]!.body).toContain(
      'Orca already continued this worker once automatically on this dispatch and will not continue it again.'
    )
    expect(JSON.parse(mail[1]!.payload!)).toMatchObject({
      dispatchId: h.dispatch!.id,
      requestId: second.turnItemId,
      autoContinueExhausted: true
    })
  })

  it('retains queued input and delivers it once, in order, after the automatic continuation completes', async () => {
    const h = await createSupervisedHarness()
    const currentFence = h.fence()
    const turnKey = { provider: 'orca' as const, clientMessageId: 'turn-1' }
    const turnItemId = agentJournalItemKey(turnKey)

    // Start turn-1 as running, then queue two user messages while it is active.
    await h.journal.appendItem(
      turnKey,
      {
        kind: 'turn',
        turnId: 'turn-1',
        providerTurnId: 'turn-1',
        state: 'running',
        startedAt: NOW
      },
      { fence: currentFence, turnScope: AGENT_JOURNAL_THREAD_SCOPE }
    )
    const queued1 = await h.rig.send('follow-up one', 'queue-if-active').result
    const queued2 = await h.rig.send('follow-up two', 'queue-if-active').result
    if (
      !queued1.ok ||
      !('queued' in queued1.value) ||
      !queued2.ok ||
      !('queued' in queued2.value)
    ) {
      throw new Error('Expected user input to queue while turn-1 is running')
    }
    const card1 = queued1.value.queued.messageId
    const card2 = queued2.value.queued.messageId

    // turn-1 then ends on the exact NOT_FOUND (code 404) warning.
    const failed = await h.appendFailedTurnFromNotice('turn-1', ANTIGRAVITY_NOT_FOUND_WARNING)
    expect(failed.turnItemId).toBe(turnItemId)
    expect(await h.rig.queuePause()).toEqual({ reason: 'failed' })

    await escalateChatWorkerError(failed.failure, h.deps)

    const continues = await h.hostContinuations()
    expect(continues).toHaveLength(1)
    const continueId = continues[0]!.clientMessageId
    await eventually(async () =>
      expect((await h.rig.submission(continueId))?.handedOverAt).toBeDefined()
    )
    // Neither queued card ran ahead of the continuation.
    expect(await h.rig.handoff(card1)).toBeUndefined()
    expect(await h.rig.handoff(card2)).toBeUndefined()

    // Completing the continuation lifts the failed pause and drains card1, then card2, once each.
    await h.rig.settleAccepted(continueId, 'continued')
    await h.journal.appendItem(
      { provider: 'orca', clientMessageId: 'turn-continue' },
      {
        kind: 'turn',
        turnId: 'turn-continue',
        userItemId: agentJournalSubmissionKey(continueId),
        state: 'completed',
        outcome: 'success',
        startedAt: NOW + 20,
        completedAt: NOW + 25
      },
      { fence: h.fence(), turnScope: AGENT_JOURNAL_THREAD_SCOPE }
    )
    await eventually(async () => expect((await h.rig.handoff(card1))?.handedOverAt).toBeDefined())
    expect(await h.rig.handoff(card2)).toBeUndefined()

    const handoff1 = (await h.rig.handoff(card1))!
    await h.rig.settleAccepted(handoff1.clientMessageId, 'done-1')
    await h.journal.appendItem(
      { provider: 'orca', clientMessageId: 'turn-q1' },
      {
        kind: 'turn',
        turnId: 'turn-q1',
        userItemId: agentJournalSubmissionKey(handoff1.clientMessageId),
        state: 'completed',
        outcome: 'success',
        startedAt: NOW + 30,
        completedAt: NOW + 35
      },
      { fence: h.fence(), turnScope: AGENT_JOURNAL_THREAD_SCOPE }
    )
    await eventually(async () => expect((await h.rig.handoff(card2))?.handedOverAt).toBeDefined())
  })

  it('sends nothing when the worker moved on to a newer turn or presence generation', async () => {
    const h = await createSupervisedHarness()
    const stale = await h.appendFailedTurnFromNotice('turn-1', ANTIGRAVITY_NOT_FOUND_WARNING)

    // Worker moved on to a newer turn in the journal.
    await h.journal.appendItem(
      { provider: 'orca', clientMessageId: 'turn-2' },
      {
        kind: 'turn',
        turnId: 'turn-2',
        state: 'completed',
        outcome: 'success',
        startedAt: NOW + 20,
        completedAt: NOW + 25
      },
      { fence: h.fence(), turnScope: AGENT_JOURNAL_THREAD_SCOPE }
    )
    await escalateChatWorkerError(stale.failure, h.deps)
    expect(await h.hostContinuations()).toHaveLength(0)
    expect(h.coordinatorMail()).toHaveLength(0)

    // Also test movedOnSince via worker presence advancing while the read is in flight.
    const h2 = await createSupervisedHarness()
    const failed = await h2.appendFailedTurnFromNotice('turn-1', ANTIGRAVITY_NOT_FOUND_WARNING)
    const originalRead = failed.failure.read
    await escalateChatWorkerError(
      {
        ...failed.failure,
        read: async () => {
          observeWorker(
            h2.db,
            { kind: 'local', dispatch: h2.dispatch! },
            { presence: 'working', newTurn: true },
            h2.deps
          )
          return originalRead()
        }
      },
      h2.deps
    )
    expect(await h2.hostContinuations()).toHaveLength(0)
    expect(h2.coordinatorMail()).toHaveLength(0)
  })

  it('sends nothing when the dispatch is settled, stop-requested, person-stopped, or the session is closed', async () => {
    // 1. Settled/cancelled dispatch
    const settled = await createSupervisedHarness()
    const f1 = await settled.appendFailedTurnFromNotice('turn-1', ANTIGRAVITY_NOT_FOUND_WARNING)
    settled.db.failDispatch(settled.dispatch!.id, 'cancelled by coordinator')
    await escalateChatWorkerError(f1.failure, settled.deps)
    expect(await settled.hostContinuations()).toHaveLength(0)
    expect(settled.coordinatorMail()).toHaveLength(0)

    // 2. Stop requested on dispatch
    const stopping = await createSupervisedHarness()
    const f2 = await stopping.appendFailedTurnFromNotice('turn-1', ANTIGRAVITY_NOT_FOUND_WARNING)
    stopping.db.isWorkerStopRequested = (id) => id === stopping.dispatch!.id
    await escalateChatWorkerError(f2.failure, stopping.deps)
    expect(await stopping.hostContinuations()).toHaveLength(0)
    expect(stopping.coordinatorMail()).toHaveLength(0)

    // 3. Person stopped/cancelled the chat while the turn was running
    const personStopped = await createSupervisedHarness()
    await personStopped.journal.appendItem(
      { provider: 'orca', clientMessageId: 'turn-1' },
      {
        kind: 'turn',
        turnId: 'turn-1',
        providerTurnId: 'turn-1',
        state: 'running',
        startedAt: NOW
      },
      { fence: personStopped.fence(), turnScope: AGENT_JOURNAL_THREAD_SCOPE }
    )
    expect(await personStopped.rig.stop()).toMatchObject({ ok: true })
    const f3 = await personStopped.appendFailedTurnFromNotice(
      'turn-1',
      ANTIGRAVITY_NOT_FOUND_WARNING
    )
    await escalateChatWorkerError(f3.failure, personStopped.deps)
    expect(await personStopped.hostContinuations()).toHaveLength(0)
    expect(personStopped.coordinatorMail()).toHaveLength(0)

    // 4. Session closed (tab hidden and not in background)
    const closed = await createSupervisedHarness()
    const f4 = await closed.appendFailedTurnFromNotice('turn-1', ANTIGRAVITY_NOT_FOUND_WARNING)
    await closed.store.setSessionTabVisibility(WORKER, false)
    await escalateChatWorkerError(f4.failure, closed.deps)
    expect(await closed.hostContinuations()).toHaveLength(0)
    expect(closed.coordinatorMail()).toHaveLength(0)
  })

  it('never continues human chats, non-404 status codes, other 404 messages, or other agents', async () => {
    // Human chat (no dispatch)
    const human = await createSupervisedHarness({ supervised: false })
    const humanFailure = await human.appendFailedTurnFromNotice(
      'turn-1',
      ANTIGRAVITY_NOT_FOUND_WARNING
    )
    await escalateChatWorkerError(humanFailure.failure, human.deps)
    expect(await human.hostContinuations()).toHaveLength(0)

    // 401, 400, 429, and other 404 warnings on a supervised Antigravity worker
    for (const warning of [
      UNAUTHENTICATED_WARNING,
      INVALID_ARGUMENT_WARNING,
      QUOTA_WARNING,
      OTHER_NOT_FOUND_WARNING
    ]) {
      const h = await createSupervisedHarness()
      const failed = await h.appendFailedTurnFromNotice('turn-1', warning)
      await escalateChatWorkerError(failed.failure, h.deps)
      expect(await h.hostContinuations()).toHaveLength(0)
      const mail = h.coordinatorMail()
      expect(mail).toHaveLength(1)
      expect(mail[0]!.type).toBe('escalation')
    }

    // Non-Antigravity agent with the exact same text
    const claude = await createSupervisedHarness({ agent: 'claude' })
    const claudeFailure = await claude.appendFailedTurnFromNotice(
      'turn-1',
      ANTIGRAVITY_NOT_FOUND_WARNING
    )
    await escalateChatWorkerError(claudeFailure.failure, claude.deps)
    expect(await claude.hostContinuations()).toHaveLength(0)
  })

  it('leaves a normal reply that mentions the warning untouched and ignores multi-line details for auto-continue', async () => {
    for (const chunks of [
      [`The server returned ${ANTIGRAVITY_NOT_FOUND_WARNING}`],
      [`\`\`\`\n${ANTIGRAVITY_NOT_FOUND_WARNING}\n\`\`\``],
      [`${ANTIGRAVITY_NOT_FOUND_WARNING}\n\nI retried the request.`]
    ]) {
      const { ending } = translateAntigravityTurn(chunks)
      expect(ending).toMatchObject({ state: 'completed', outcome: 'success' })
    }

    // A single-newline continuation is treated as multi-line provider detail by the dialect, not an exact 404 match.
    const h = await createSupervisedHarness()
    const multiLine = await h.appendFailedTurnFromNotice(
      'turn-multiline',
      `${ANTIGRAVITY_NOT_FOUND_WARNING}\nExtra provider detail.`
    )
    await escalateChatWorkerError(multiLine.failure, h.deps)
    expect(await h.hostContinuations()).toHaveLength(0)
    const mail = h.coordinatorMail()
    expect(mail).toHaveLength(1)
    expect(mail[0]!.type).toBe('escalation')
  })

  it('enforces the one-shot budget from the session journal even when report persistence fails', async () => {
    const h = await createSupervisedHarness()
    const first = await h.appendFailedTurnFromNotice('turn-1', ANTIGRAVITY_NOT_FOUND_WARNING)

    // Inject transient orchestration DB failure on the coordinator notice write.
    const realInsert = h.db.insertMessage.bind(h.db)
    let failInsert = true
    h.db.insertMessage = (...args) => {
      if (failInsert) {
        throw new Error('SQLITE_BUSY')
      }
      return realInsert(...args)
    }

    await escalateChatWorkerError(first.failure, h.deps)
    const continues = await h.hostContinuations()
    expect(continues).toHaveLength(1)
    expect(h.coordinatorMail()).toHaveLength(0)

    // Settle the continuation turn, then trigger a second distinct 404 while report DB is still empty.
    const continueId = continues[0]!.clientMessageId
    await h.rig.settleAccepted(continueId, 'resumed')
    await h.journal.appendItem(
      { provider: 'orca', clientMessageId: 'turn-2' },
      {
        kind: 'turn',
        turnId: 'turn-2',
        userItemId: agentJournalSubmissionKey(continueId),
        state: 'completed',
        outcome: 'success',
        startedAt: NOW + 20,
        completedAt: NOW + 25
      },
      { fence: h.fence(), turnScope: AGENT_JOURNAL_THREAD_SCOPE }
    )
    h.advanceClock(30)

    const second = await h.appendFailedTurnFromNotice('turn-3', ANTIGRAVITY_NOT_FOUND_WARNING)
    // Even with DB writes still failing (and no message row recorded), a second 404 never continues.
    await escalateChatWorkerError(second.failure, h.deps)
    expect(await h.hostContinuations()).toHaveLength(0)

    // Once DB recovers, a second 404 escalates with the already-continued-once fact and sends no second continue.
    failInsert = false
    await escalateChatWorkerError(second.failure, h.deps)
    expect(await h.hostContinuations()).toHaveLength(0)
    const mail = h.coordinatorMail()
    expect(mail).toHaveLength(1)
    expect(mail[0]!.type).toBe('escalation')
    expect(mail[0]!.body).toContain(
      'Orca already continued this worker once automatically on this dispatch and will not continue it again.'
    )
    expect(JSON.parse(mail[0]!.payload!)).toMatchObject({
      dispatchId: h.dispatch!.id,
      requestId: second.turnItemId,
      autoContinueExhausted: true
    })
  })

  it('withdraws auto-continue if unpaused coordinator mail is already queued ahead of it', async () => {
    const h = await createSupervisedHarness()
    const mailCardId = await h.enqueueQueuedCoordinatorMail('coordinator guidance')
    let deleteCalls = 0
    const realDelete = h.host.queuedMessageDelete.bind(h.host)
    h.host.queuedMessageDelete = (...args) => {
      deleteCalls += 1
      return realDelete(...args)
    }
    const failed = await h.appendFailedTurnFromNotice('turn-1', ANTIGRAVITY_NOT_FOUND_WARNING)
    try {
      await escalateChatWorkerError(failed.failure, h.deps)
    } finally {
      h.host.queuedMessageDelete = realDelete
    }

    // Admission refuses atomically when coordinator mail is queued ahead — no draft is ever created or deleted.
    expect(deleteCalls).toBe(0)
    const pendingBodies = await Promise.all(
      (await h.hostContinuations()).map((entry) =>
        h.journal.reads.submissionBody(entry.clientMessageId)
      )
    )
    expect(
      pendingBodies.some((body) =>
        body?.blocks.some(
          (block) =>
            block.type === 'text' && block.text === NATIVE_CHAT_USAGE_LIMIT_CONTINUE_MESSAGE
        )
      )
    ).toBe(false)
    expect(h.coordinatorMail()).toHaveLength(0)
    const remainingDrafts = await h.rig.drafts()
    expect(remainingDrafts.every((card) => card.messageId === mailCardId)).toBe(true)
  })

  it('still continues a coordinator-resumed turn after a prior-turn user stop', async () => {
    const h = await createSupervisedHarness()
    await h.appendTurn('turn-0', { state: 'running', startedAt: NOW })
    expect(await h.rig.stop()).toMatchObject({ ok: true })
    await h.appendTurn('turn-0', {
      state: 'completed',
      outcome: 'cancellation',
      startedAt: NOW,
      completedAt: NOW + 2
    })
    h.advanceClock(10)

    // Coordinator mail resumes the worker on turn-1 (non-person send), which then hits 404.
    const resumed = h.rig.send('resume work', undefined, {
      internal: true,
      from: { kind: 'agent', senders: [], orchestration: null }
    })
    expect(await resumed.result).toMatchObject({ ok: true })
    await h.rig.settleAccepted(resumed.id, 'accepted')
    h.advanceClock(10)

    const failed = await h.appendFailedTurnFromNotice('turn-1', ANTIGRAVITY_NOT_FOUND_WARNING)
    await escalateChatWorkerError(failed.failure, h.deps)

    expect(await h.hostContinuations()).toHaveLength(1)
    const mail = h.coordinatorMail()
    expect(mail).toHaveLength(1)
    expect(mail[0]!.type).toBe('status')
  })

  it('escalates normally instead of dropping the failure if runtimeFence changes before beforeRun', async () => {
    const h = await createSupervisedHarness()
    const failed = await h.appendFailedTurnFromNotice('turn-1', ANTIGRAVITY_NOT_FOUND_WARNING)

    // Simulate runtimeFence bumping after attemptAutoContinue captures expectedRuntimeFence, before beforeRun.
    const realGetRecord = h.store.getRecord.bind(h.store)
    const realSend = h.host.send.bind(h.host)
    let bumped = false
    h.store.getRecord = (id) => {
      const rec = realGetRecord(id)
      if (id === WORKER && rec && bumped) {
        return { ...rec, lease: { ...rec.lease, runtimeFence: rec.lease.runtimeFence + 1 } }
      }
      return rec
    }
    h.host.send = (caller, params) => {
      bumped = true
      return realSend(caller, params)
    }

    try {
      await escalateChatWorkerError(failed.failure, h.deps)
    } finally {
      h.store.getRecord = realGetRecord
      h.host.send = realSend
    }
    expect(await h.hostContinuations()).toHaveLength(0)
    const mail = h.coordinatorMail()
    expect(mail).toHaveLength(1)
    expect(mail[0]!.type).toBe('escalation')
  })

  it('aborts continuation without sending when a context-only worker-stop settles the dispatch mid-beforeRun', async () => {
    const h = await createSupervisedHarness()
    const failed = await h.appendFailedTurnFromNotice('turn-1', ANTIGRAVITY_NOT_FOUND_WARNING)
    const lookup = pauseNextTagLookup(h)
    const run = escalateChatWorkerError(failed.failure, h.deps)
    await lookup.entered
    expect(h.db.beginWorkerStop(h.dispatch!.id, 'test-runtime').disposition).toBe('context_only')
    lookup.release()
    try {
      await run
    } finally {
      lookup.restore()
    }
    expect(await h.hostContinuations()).toHaveLength(0)
    expect(h.coordinatorMail()).toHaveLength(0)
  })

  it('refuses continuation inside admitting if a context-only worker-stop settles the dispatch after beforeRun returns', async () => {
    const h = await createSupervisedHarness()
    const failed = await h.appendFailedTurnFromNotice('turn-1', ANTIGRAVITY_NOT_FOUND_WARNING)
    const realSend = h.host.send.bind(h.host)
    h.host.send = (caller, params) => {
      const originalBeforeRun = params.beforeRun
      return realSend(caller, {
        ...params,
        beforeRun: async (journal, signal) => {
          await originalBeforeRun?.(journal, signal)
          expect(h.db.beginWorkerStop(h.dispatch!.id, 'test-runtime').disposition).toBe(
            'context_only'
          )
        }
      })
    }
    try {
      await escalateChatWorkerError(failed.failure, h.deps)
    } finally {
      h.host.send = realSend
    }
    expect(await h.hostContinuations()).toHaveLength(0)
    expect(h.coordinatorMail()).toHaveLength(0)
  })

  it('sends no coordinator mail on a same-turn tag hit if a context-only worker-stop settles the dispatch mid-lookup', async () => {
    const h = await createSupervisedHarness()
    const first = await h.appendFailedTurnFromNotice('turn-1', ANTIGRAVITY_NOT_FOUND_WARNING)
    const realInsert = h.db.insertMessage.bind(h.db)
    let failInsert = true
    h.db.insertMessage = (...args) => {
      if (failInsert) {
        throw new Error('SQLITE_BUSY')
      }
      return realInsert(...args)
    }
    await escalateChatWorkerError(first.failure, h.deps)
    expect(await h.hostContinuations()).toHaveLength(1)
    expect(h.coordinatorMail()).toHaveLength(0)
    failInsert = false
    h.advanceClock(10)

    const lookup = pauseNextTagLookup(h)
    const retry = escalateChatWorkerError(first.failure, h.deps)
    await lookup.entered
    expect(h.db.beginWorkerStop(h.dispatch!.id, 'test-runtime').disposition).toBe('context_only')
    lookup.release()
    try {
      await retry
    } finally {
      lookup.restore()
      h.db.insertMessage = realInsert
    }
    expect(await h.hostContinuations()).toHaveLength(1)
    expect(h.coordinatorMail()).toHaveLength(0)
  })

  it('recovers immediately from a single transient coordinator-notice write failure', async () => {
    const h = await createSupervisedHarness()
    const first = await h.appendFailedTurnFromNotice('turn-1', ANTIGRAVITY_NOT_FOUND_WARNING)
    const realInsert = h.db.insertMessage.bind(h.db)
    let failuresLeft = 1
    h.db.insertMessage = (...args) => {
      if (failuresLeft-- > 0) {
        throw new Error('SQLITE_BUSY')
      }
      return realInsert(...args)
    }
    try {
      await escalateChatWorkerError(first.failure, h.deps)
    } finally {
      h.db.insertMessage = realInsert
    }
    expect(await h.hostContinuations()).toHaveLength(1)
    expect(h.coordinatorMail().map((m) => m.type)).toEqual(['status'])
  })

  it('still sends the coordinator notice when the worker transitions to Working before host.send returns', async () => {
    const h = await createSupervisedHarness()
    const first = await h.appendFailedTurnFromNotice('turn-1', ANTIGRAVITY_NOT_FOUND_WARNING)
    const realSend = h.host.send.bind(h.host)
    h.host.send = async (caller, params) => {
      const res = await realSend(caller, params)
      observeWorker(
        h.db,
        { kind: 'local', dispatch: h.dispatch! },
        { presence: 'working', newTurn: true },
        h.deps
      )
      return res
    }
    try {
      await escalateChatWorkerError(first.failure, h.deps)
    } finally {
      h.host.send = realSend
    }
    expect(await h.hostContinuations()).toHaveLength(1)
    const mail = h.coordinatorMail()
    expect(mail.map((m) => m.type)).toEqual(['status'])
    expect(mail[0]!.subject).toContain('continued it once')

    const second = await h.appendFailedTurnFromNotice('turn-2', ANTIGRAVITY_NOT_FOUND_WARNING)
    await escalateChatWorkerError(second.failure, h.deps)
    expect(h.coordinatorMail().map((m) => m.type)).toEqual(['status', 'escalation'])
  })

  it('releases serialization before a held reader reply returns when a dispatch-only stop settles the dispatch', async () => {
    const h = await createSupervisedHarness()
    const failed = await h.appendFailedTurnFromNotice('turn-1', ANTIGRAVITY_NOT_FOUND_WARNING)
    const lookup = pauseNextTagLookup(h)
    try {
      const escalation = escalateChatWorkerError(failed.failure, h.deps)
      await lookup.entered
      const followUp = h.rig.send('follow-up-during-held-tag-read')
      expect(h.db.beginWorkerStop(h.dispatch!.id, 'test-runtime').disposition).toBe('context_only')
      // Follow-up send must complete BEFORE the held tag read is released.
      await escalation
      expect((await followUp.result).ok).toBe(true)
      await h.rig.settleAccepted(followUp.id, 'done')
    } finally {
      lookup.release()
      lookup.restore()
    }
    expect(await h.hostContinuations()).toHaveLength(0)
  })

  it('never calls host.currentWork during auto-continue preflight', async () => {
    const h = await createSupervisedHarness()
    const failed = await h.appendFailedTurnFromNotice('turn-1', ANTIGRAVITY_NOT_FOUND_WARNING)
    const realCurrentWork = h.host.currentWork.bind(h.host)
    let workCalls = 0
    h.host.currentWork = (...args) => ((workCalls += 1), realCurrentWork(...args))
    await escalateChatWorkerError(failed.failure, h.deps)
    expect(workCalls).toBe(0)
    expect(await h.hostContinuations()).toHaveLength(1)
  })

  it('rechecks dispatch liveness before retrying admission after a needs-custody answer', async () => {
    let stopDispatch: (() => void) | undefined
    let custodyChecks = 0
    const h = await createSupervisedHarness({
      queuedAgentMessageOwed: () => (
        stopDispatch && ((custodyChecks += 1), stopDispatch()),
        'unavailable'
      )
    })
    await h.enqueueQueuedCoordinatorMail('coordinator mail')
    const failed = await h.appendFailedTurnFromNotice('turn-1', ANTIGRAVITY_NOT_FOUND_WARNING)
    stopDispatch = () => h.db.beginWorkerStop(h.dispatch!.id, 'test-runtime')
    await escalateChatWorkerError(failed.failure, h.deps)
    expect(custodyChecks).toBe(1)
    expect(await h.hostContinuations()).toHaveLength(0)
    expect(h.coordinatorMail()).toHaveLength(0)
  })

  it('aborts in-flight preflight immediately and releases serialization when orchestration DB closes', async () => {
    const h = await createSupervisedHarness()
    const failed = await h.appendFailedTurnFromNotice('turn-1', ANTIGRAVITY_NOT_FOUND_WARNING)
    const lookup = pauseNextTagLookup(h)
    const escalation = escalateChatWorkerError(failed.failure, h.deps)
    await lookup.entered
    const followUp = h.rig.send('follow-up-during-db-close')
    h.db.close()
    await escalation
    expect((await followUp.result).ok).toBe(true)
    await h.rig.settleAccepted(followUp.id, 'done')
    lookup.release()
    lookup.restore()
    expect(await h.hostContinuations()).toHaveLength(0)
  })

  it('escalates instead of swallowing 404 when queued coordinator mail is stale', async () => {
    let returnStale = false
    const h = await createSupervisedHarness({
      queuedAgentMessageOwed: () => (returnStale ? 'stale' : 'unavailable')
    })
    await h.enqueueQueuedCoordinatorMail('stale coordinator mail')
    const failed = await h.appendFailedTurnFromNotice('turn-1', ANTIGRAVITY_NOT_FOUND_WARNING)
    const realSend = h.host.send.bind(h.host)
    h.host.send = (caller, params) =>
      realSend(caller, {
        ...params,
        admitting: () => (params.admitting?.(), (returnStale = true), undefined)
      })
    await escalateChatWorkerError(failed.failure, h.deps)
    expect(await h.hostContinuations()).toHaveLength(0)
    expect(h.coordinatorMail().map((m) => m.type)).toEqual(['escalation'])
  })

  it('does not let a rejected continuation tag suppress a later 404 when the original notice failed', async () => {
    const h = await createSupervisedHarness()
    const first = await h.appendFailedTurnFromNotice('turn-1', ANTIGRAVITY_NOT_FOUND_WARNING)
    const realInsert = h.db.insertMessage.bind(h.db)
    h.db.insertMessage = () => {
      throw new Error('SQLITE_BUSY')
    }
    await escalateChatWorkerError(first.failure, h.deps)
    h.db.insertMessage = realInsert
    const [admitted] = await h.hostContinuations()
    expect(admitted).toBeDefined()
    await h.rig.settleRejected(admitted!.clientMessageId, 'provider rejected')
    h.advanceClock(10)
    const second = await h.appendFailedTurnFromNotice('turn-2', ANTIGRAVITY_NOT_FOUND_WARNING)
    await escalateChatWorkerError(second.failure, h.deps)
    expect(await h.hostContinuations()).toHaveLength(1)
    expect(h.coordinatorMail().map((m) => m.type)).toEqual(['status'])
  })

  it('aborts in-flight preflight immediately and records durable Stop when Chat Stop arrives during tag lookup', async () => {
    const h = await createSupervisedHarness()
    const failed = await h.appendFailedTurnFromNotice('turn-1', ANTIGRAVITY_NOT_FOUND_WARNING)
    const lookup = pauseNextTagLookup(h)
    const escalation = escalateChatWorkerError(failed.failure, h.deps)
    await lookup.entered
    const stopped = h.rig.stop()
    await escalation
    expect(await stopped).toMatchObject({ ok: true })
    lookup.release()
    lookup.restore()
    expect(await h.hostContinuations()).toHaveLength(0)
    // Re-reporting the same failure stays vetoed because Stop recorded its durable stop event.
    await escalateChatWorkerError(failed.failure, h.deps)
    expect(await h.hostContinuations()).toHaveLength(0)
  })

  it('refuses continuation atomically if a newer provider turn completes between preflight and writer commit', async () => {
    const h = await createSupervisedHarness()
    const failed = await h.appendFailedTurnFromNotice('turn-1', ANTIGRAVITY_NOT_FOUND_WARNING)
    appendCompletedTurnAfterPreflight(h, 'turn-2')
    await escalateChatWorkerError(failed.failure, h.deps)
    expect(await h.hostContinuations()).toHaveLength(0)
    expect(h.coordinatorMail()).toHaveLength(0)
  })

  it('aborts continuation when Chat Stop arrives during receipt preparation before beforeRun begins', async () => {
    const h = await createSupervisedHarness()
    const failed = await h.appendFailedTurnFromNotice('turn-1', ANTIGRAVITY_NOT_FOUND_WARNING)
    const realReadReceipt = h.store.readCommandReceipt.bind(h.store)
    const inReceipt = Promise.withResolvers<void>()
    const releaseReceipt = Promise.withResolvers<void>()
    vi.spyOn(h.store, 'readCommandReceipt').mockImplementationOnce(async (...args) => {
      inReceipt.resolve()
      await releaseReceipt.promise
      return realReadReceipt(...args)
    })
    const escalation = escalateChatWorkerError(failed.failure, h.deps)
    await inReceipt.promise
    const stopped = h.rig.stop()
    releaseReceipt.resolve()
    await escalation
    expect(await stopped).toMatchObject({ ok: true })
    expect(await h.hostContinuations()).toHaveLength(0)
  })

  it('rechecks liveness in beforeWrite after receipt staging before posting to the journal writer', async () => {
    const h = await createSupervisedHarness()
    const failed = await h.appendFailedTurnFromNotice('turn-1', ANTIGRAVITY_NOT_FOUND_WARNING)
    const realWrite = h.journal.write.bind(h.journal)
    h.journal.write = (operation, prepare) =>
      realWrite(operation, async (ctx) => {
        const prep = (await prepare?.(ctx)) ?? {}
        const origStage = operation.kind === 'send-admission' ? prep.receipt?.stage : undefined
        if (origStage && prep.receipt) {
          prep.receipt = {
            ...prep.receipt,
            stage: async (stageCtx) => {
              const staged = await origStage(stageCtx)
              h.db.beginWorkerStop(h.dispatch!.id, 'test-runtime')
              return staged
            }
          }
        }
        return prep
      })
    await escalateChatWorkerError(failed.failure, h.deps)
    expect(await h.hostContinuations()).toHaveLength(0)
    expect(h.coordinatorMail()).toHaveLength(0)
  })

  it('records durable Stop and vetoes continuation when Chat Stop arrives during initial error read', async () => {
    const h = await createSupervisedHarness()
    // Nonmatching Antigravity failure must not wake journal activity tracking or child-work reads.
    const nonMatching = await h.appendFailedTurnFromNotice('turn-0', '\u26a0 INTERNAL (code 500)')
    await h.host.collaboratorsForTests().sessions.get(WORKER)?.activityRead
    const setActive = vi.spyOn(h.host.deps.journalDatabase, 'setSessionActive')
    const holdActivity = vi.spyOn(h.host.deps.journalDatabase, 'holdActivity')
    await escalateChatWorkerError(nonMatching.failure, h.deps)
    expect(setActive).not.toHaveBeenCalled()
    expect(holdActivity).not.toHaveBeenCalled()
    vi.restoreAllMocks()

    const failed = await h.appendFailedTurnFromNotice('turn-1', ANTIGRAVITY_NOT_FOUND_WARNING)
    const { promise: inRead, resolve: markInRead } = Promise.withResolvers<void>()
    const { promise: releaseRead, resolve: unblockRead } = Promise.withResolvers<void>()
    const pausedFailure = {
      ...failed.failure,
      read: async () => (markInRead(), await releaseRead, failed.failure.read())
    }
    const escalation = escalateChatWorkerError(pausedFailure, h.deps)
    await inRead
    expect(await h.rig.stop()).toMatchObject({ ok: true })
    unblockRead()
    await escalation
    expect(await h.hostContinuations()).toHaveLength(0)
    await escalateChatWorkerError(failed.failure, h.deps)
    expect(await h.hostContinuations()).toHaveLength(0)
  })

  it('supersedes instead of escalating when stale queued mail coexists with a newer completed turn', async () => {
    let returnStale = false
    const h = await createSupervisedHarness({
      queuedAgentMessageOwed: () => (returnStale ? 'stale' : 'unavailable')
    })
    await h.enqueueQueuedCoordinatorMail('stale coordinator mail')
    const failed = await h.appendFailedTurnFromNotice('turn-1', ANTIGRAVITY_NOT_FOUND_WARNING)
    appendCompletedTurnAfterPreflight(h, 'turn-2', () => {
      returnStale = true
    })
    await escalateChatWorkerError(failed.failure, h.deps)
    expect(await h.hostContinuations()).toHaveLength(0)
    expect(h.coordinatorMail()).toHaveLength(0)
  })

  it('does not escalate an exhausted-budget 404 when the chat is closed or Chat-Stopped', async () => {
    const h = await createSupervisedHarness()
    const f1 = await h.appendFailedTurnFromNotice('turn-1', ANTIGRAVITY_NOT_FOUND_WARNING)
    await escalateChatWorkerError(f1.failure, h.deps)
    const f2 = await h.appendFailedTurnFromNotice('turn-2', ANTIGRAVITY_NOT_FOUND_WARNING)
    await h.store.setSessionTabVisibility(WORKER, false)
    await escalateChatWorkerError(f2.failure, h.deps)
    await h.store.setSessionTabVisibility(WORKER, true)
    expect(await h.rig.stop()).toMatchObject({ ok: true })
    await escalateChatWorkerError(f2.failure, h.deps)
    expect(h.coordinatorMail().map((m) => m.type)).toEqual(['status'])
    const h2 = await createSupervisedHarness()
    const t1 = await h2.appendFailedTurnFromNotice('turn-1', ANTIGRAVITY_NOT_FOUND_WARNING)
    await escalateChatWorkerError(t1.failure, h2.deps)
    const t2 = await h2.appendFailedTurnFromNotice('turn-2', ANTIGRAVITY_NOT_FOUND_WARNING)
    await h2.appendTurn('turn-3', { state: 'completed', outcome: 'success' })
    await escalateChatWorkerError(t2.failure, h2.deps)
    expect(h2.coordinatorMail().map((m) => m.type)).toEqual(['status'])
  })
})
