import { afterEach, expect, it, vi } from 'vitest'
import type { AgentChildWorkView } from '../../../../../shared/agent-status/child-work/agent-status-child-work-view'
import type { AgentMessageSource } from '../../../../../shared/agent-session/journal/agent-session-message-source'
import { agentSessionMessagePayload } from '../../../../../shared/agent-session/requests/structured-agent-session-send-mutation'
import { AGENT_JOURNAL_THREAD_SCOPE } from '../../../../../shared/agent-session/journal/agent-session-journal-types'
import {
  createQueuedMessageTestRig,
  QUEUED_RIG_CALLER,
  type QueuedMessageTestRig
} from './structured-agent-session-queued-message-rig.test-fixture'
import {
  HOST_TEST_NOW as NOW,
  HOST_TEST_SESSION as SESSION,
  hostTestMessage,
  hostTestOperationId
} from './structured-agent-session-host-test-data.test-fixture'
import { eventually } from './structured-agent-session-queued-message-rig-provider.test-fixture'
import { appendUsageLimitedTurn } from './structured-agent-session-usage-limited-turn.test-fixture'
import { childRecord } from '../../recovery/testing/structured-agent-session-restart-resume.test-fixture'
import { releaseIdleChatsOnOtherAccount } from '../structured-agent-session-account-switch'
import type { AdmittedMessage } from '../structured-agent-session-host-types'
import type { StructuredAgentSessionAccountMoveEdge } from '../../delivery/structured-agent-session-account-wakes'

let rig: QueuedMessageTestRig | undefined
afterEach(async () => rig?.dispose())

const home = (path: string) => ({ variable: 'CLAUDE_CONFIG_DIR', path })
const settledTask = () =>
  childRecord({ id: 'task-a', kind: 'command', state: 'done', settledAt: NOW + 60_000 })
const MAIL: AgentMessageSource = {
  kind: 'agent',
  senders: [],
  orchestration: { message: 'mail-notice', mailbox: 'term_b', dispatchId: null, messages: [] }
}

async function idleClaudeChat(autoContinueClock?: () => number) {
  await rig?.dispose()
  let selected = '/homes/a'
  let childWork: AgentChildWorkView[] = []
  const accountMoveListeners = new Set<(edge: StructuredAgentSessionAccountMoveEdge) => void>()
  const current = await createQueuedMessageTestRig({
    agent: 'claude',
    restartable: true,
    ...(autoContinueClock
      ? {
          now: autoContinueClock,
          usageLimitAutoContinue: {
            isEnabled: () => true,
            isWorkspaceAsleep: () => false,
            subscribe: () => () => {}
          }
        }
      : {}),
    acquiredAccountHome: () => home(selected),
    hostDeps: {
      accountMoveWakes: {
        dispatchKey: (id) => id,
        subscribe: (listener) => {
          accountMoveListeners.add(listener)
          return () => accountMoveListeners.delete(listener)
        }
      },
      statusSink: { publish: () => {}, forget: () => {}, readChildWork: () => childWork }
    }
  })
  rig = current
  current.host.deps.launchAccountHome = async () => home(selected)
  await current.settleAccepted(await current.workingSend(), 'one')
  await eventually(() =>
    expect(current.host.collaboratorsForTests().conversationDelivery.loop.isRunning(SESSION)).toBe(
      false
    )
  )
  const journal = () => current.host.collaboratorsForTests().sessions.get(SESSION)!.journal
  return {
    rig: current,
    child: () => current.host.collaboratorsForTests().sessions.get(SESSION)?.child,
    select: (path: string) => {
      selected = path
      accountMoveListeners.forEach((listener) => listener({ kind: 'account' }))
    },
    dispatchEnded: (id: string) =>
      accountMoveListeners.forEach((listener) => listener({ kind: 'dispatch', ended: [id] })),
    accountMoveListenerCount: () => accountMoveListeners.size,
    moveChats: () => releaseIdleChatsOnOtherAccount(current.host, 'claude', () => true),
    childWork: (next: AgentChildWorkView[]) => {
      childWork = next
    },
    hitUsageLimit: () =>
      appendUsageLimitedTurn(journal(), {
        fence: 1,
        resetsAt: NOW + 60_001,
        name: 'spent',
        at: NOW + 1
      }),
    journal
  }
}

it('does not deliver a fresh send to the outgoing account when selection and Dispatch race before delivery commitment', async () => {
  const chat = await idleClaudeChat()
  await chat.hitUsageLimit()
  let dispatchOpen = false
  const admitted: AdmittedMessage[] = []
  const { host } = chat.rig
  host.deps.hasOpenDispatch = () => dispatchOpen
  host.deps.onMessageAdmitted = (message) => {
    admitted.push(message)
  }
  const journal = chat.journal()
  const write = journal.write.bind(journal)
  vi.spyOn(journal, 'write').mockImplementation(async (operation, prepare) => {
    const result = await write(operation, prepare)
    if (operation.kind === 'send-admission') {
      chat.select('/homes/b')
      dispatchOpen = true
    }
    return result
  })
  const recipientFences = (text: string) =>
    chat.rig.dispatch.mock.calls
      .filter(([input]) => JSON.stringify(input.body.blocks).includes(text))
      .map(([input]) => input.fence)

  const sent = chat.rig.send('Update staging')
  expect(await sent.result).toMatchObject({ ok: true })
  await eventually(async () =>
    expect((await chat.rig.drafts()).length + recipientFences('Update staging').length).toBe(1)
  )
  expect(recipientFences('Update staging')).toEqual([])
  expect(admitted).toEqual([])
  expect(await chat.rig.queuePause()).toBeNull()
  expect(chat.accountMoveListenerCount()).toBe(1)

  const row = await journal.queuedMessages.get(sent.id)
  expect(row?.state).toBe('waiting')
  // Replaying the original operation receipt returns the same logical send without duplicating it.
  const body = hostTestMessage('Update staging')
  const sendFields = { body: agentSessionMessagePayload(body) }
  expect(
    await host.send(QUEUED_RIG_CALLER, {
      envelope: chat.rig.envelope(sendFields, 'agentSession.send', sent.id),
      ...sendFields,
      body,
      userSend: true
    })
  ).toMatchObject({ ok: true })
  expect(await chat.rig.drafts()).toEqual([{ messageId: sent.id, state: 'waiting' }])
  expect(admitted).toEqual([])
  const fields = {
    messageId: sent.id,
    expectedBodyFingerprint: row!.fingerprint,
    text: 'Update production'
  }
  expect(
    await host.queuedMessageUpdate(QUEUED_RIG_CALLER, {
      envelope: chat.rig.envelope(
        fields,
        'agentSession.queuedMessageUpdate',
        hostTestOperationId()
      ),
      ...fields
    })
  ).toMatchObject({ ok: true, value: { status: 'updated' } })

  dispatchOpen = false
  chat.dispatchEnded(SESSION)
  const deliveries = () =>
    chat.rig.dispatch.mock.calls
      .map(([input]) => input)
      .filter((input) => JSON.stringify(input.body.blocks).includes('Update '))
  await eventually(() => expect(deliveries()).toHaveLength(1))
  expect(deliveries()[0]).toMatchObject({
    fence: chat.child()?.fence,
    body: { blocks: [{ type: 'text', text: 'Update production' }] }
  })
  expect(chat.child()?.accountHome).toEqual(home('/homes/b'))
  expect(admitted).toHaveLength(1)
  expect(admitted[0]).toMatchObject({
    sessionId: SESSION,
    clientMessageId: deliveries()[0]!.clientMessageId,
    body: { blocks: [{ type: 'text', text: 'Update production' }] }
  })
  expect(chat.accountMoveListenerCount()).toBe(0)
})

it('queues a fresh send without announcing admission when a Dispatch opens during account lookup', async () => {
  const chat = await idleClaudeChat()
  await chat.hitUsageLimit()
  chat.select('/homes/b')
  let dispatchOpen = false
  const admitted: AdmittedMessage[] = []
  const { host } = chat.rig
  host.deps.hasOpenDispatch = () => dispatchOpen
  host.deps.onMessageAdmitted = (message) => {
    admitted.push(message)
  }
  const readHome = host.deps.launchAccountHome!
  host.deps.launchAccountHome = async (...args) => {
    const resolved = await readHome(...args)
    dispatchOpen = true
    return resolved
  }

  const sent = chat.rig.send('Ship after dispatch')
  expect(await sent.result).toMatchObject({ ok: true, value: { queued: { messageId: sent.id } } })
  expect(admitted).toEqual([])
  expect(
    chat.rig.dispatch.mock.calls.filter(([input]) =>
      JSON.stringify(input.body.blocks).includes('Ship after dispatch')
    )
  ).toEqual([])

  host.deps.launchAccountHome = readHome
  dispatchOpen = false
  chat.dispatchEnded(SESSION)
  await eventually(() =>
    expect(
      chat.rig.dispatch.mock.calls.filter(([input]) =>
        JSON.stringify(input.body.blocks).includes('Ship after dispatch')
      )
    ).toHaveLength(1)
  )
  expect(chat.child()?.accountHome).toEqual(home('/homes/b'))
  expect(admitted).toHaveLength(1)
})

it('sends a fresh message once on the selected account after a failed worker dispatch closes', async () => {
  const chat = await idleClaudeChat()
  await chat.hitUsageLimit()
  let dispatchOpen = true
  const admitted: AdmittedMessage[] = []
  chat.rig.host.deps.hasOpenDispatch = () => dispatchOpen
  chat.rig.host.deps.onMessageAdmitted = (message) => {
    admitted.push(message)
  }
  chat.select('/homes/b')
  await chat.moveChats()

  const text = 'Start the next task on the selected account'
  const moves = () =>
    chat.rig.dispatch.mock.calls
      .filter(([input]) => JSON.stringify(input.body.blocks).includes(text))
      .map(([input]) => input.fence)
  const sent = chat.rig.send(text)
  expect(await sent.result).toMatchObject({ ok: true, value: { queued: { messageId: sent.id } } })
  expect(moves()).toEqual([])
  expect(admitted).toEqual([])
  expect(await chat.rig.drafts()).toEqual([{ messageId: sent.id, state: 'waiting' }])
  expect(await chat.rig.queuePause()).toBeNull()

  dispatchOpen = false
  chat.dispatchEnded(SESSION)
  await eventually(() => expect(moves()).toEqual([chat.child()?.fence]))
  expect(chat.child()?.accountHome).toEqual(home('/homes/b'))
  expect(admitted).toHaveLength(1)
  expect(chat.accountMoveListenerCount()).toBe(0)
})

it('waits for a delayed background wake-up before sending on the selected account', async () => {
  const chat = await idleClaudeChat(() => NOW + 131_000)
  chat.childWork([{ ...settledTask(), settledAt: NOW + 1_000 }])
  chat.select('/homes/b')
  const sent = chat.rig.send('Next task after the background result')
  expect(await sent.result).toMatchObject({
    ok: true,
    value: { queued: { messageId: sent.id } }
  })
  expect(chat.child()?.accountHome).toEqual(home('/homes/a'))

  await chat.journal().appendItem(
    { provider: 'orca', clientMessageId: 'delayed-wake-up' },
    {
      kind: 'turn',
      turnId: 'delayed-wake-up',
      state: 'completed',
      outcome: 'success',
      completedAt: NOW + 131_000
    },
    { fence: chat.child()!.fence, turnScope: AGENT_JOURNAL_THREAD_SCOPE }
  )
  await eventually(async () =>
    expect((await chat.rig.handoff(sent.id))?.handedOverAt).toBeDefined()
  )
  expect(chat.child()?.accountHome).toEqual(home('/homes/b'))
})

it('lets manual Continue settle the old account’s owed wake-up ahead of the held fresh send', async () => {
  const chat = await idleClaudeChat()
  await chat.hitUsageLimit()
  chat.childWork([settledTask()])
  chat.select('/homes/b')
  const admitted: AdmittedMessage[] = []
  chat.rig.host.deps.onMessageAdmitted = (message) => {
    admitted.push(message)
  }
  const sent = chat.rig.send('Next task after settlement')
  expect(await sent.result).toMatchObject({ ok: true, value: { queued: { messageId: sent.id } } })
  const cut = await chat.journal().reads.usageLimitCut()
  expect(cut).not.toBeNull()
  const body = hostTestMessage('Continue the previous turn')
  const fields = {
    body: agentSessionMessagePayload(body),
    usageLimitContinuationOfTurnItemId: cut!.turnItemId
  }
  const id = hostTestOperationId()
  expect(
    await chat.rig.host.send(QUEUED_RIG_CALLER, {
      envelope: chat.rig.envelope(fields, 'agentSession.send', id),
      ...fields,
      body,
      userSend: true
    })
  ).toMatchObject({ ok: true, value: { clientMessageId: id } })
  await eventually(async () => expect((await chat.rig.submission(id))?.handedOverAt).toBeDefined())
  expect(chat.child()?.accountHome).toEqual(home('/homes/a'))
  expect(await chat.rig.drafts()).toEqual([{ messageId: sent.id, state: 'waiting' }])
  expect(admitted).toEqual([])
})

it('does not starve outgoing Dispatch settlement mail while a fresh send waits for the selected account', async () => {
  const chat = await idleClaudeChat()
  let dispatchOpen = true
  chat.rig.host.deps.hasOpenDispatch = () => dispatchOpen
  chat.select('/homes/b')

  const fresh = chat.rig.send('Fresh work for account B')
  expect(await fresh.result).toMatchObject({
    ok: true,
    value: { queued: { messageId: fresh.id } }
  })
  const row = await chat.journal().queuedMessages.get(fresh.id)
  // Even while the user holds an edit lease on the waiting fresh card, outgoing mail still settles.
  expect(
    await chat
      .journal()
      .queuedMessages.editLeases.acquire(
        { callerKey: QUEUED_RIG_CALLER.callerKey, editId: 'edit-1' },
        { messageId: fresh.id, fingerprint: row!.fingerprint }
      )
  ).toMatchObject({ status: 'held' })

  const mail = chat.rig.send('Worker finished dispatch', 'queue-if-active', {
    internal: true,
    from: MAIL
  })
  expect(await mail.result).toMatchObject({ ok: true })
  await eventually(() =>
    expect(
      chat.rig.dispatch.mock.calls.filter(([input]) =>
        JSON.stringify(input.body.blocks).includes('Worker finished dispatch')
      )
    ).toHaveLength(1)
  )
  const mailCall = chat.rig.dispatch.mock.calls.find(([input]) =>
    JSON.stringify(input.body.blocks).includes('Worker finished dispatch')
  )!
  expect(mailCall[0].fence).toBe(1)
  expect(chat.child()?.accountHome).toEqual(home('/homes/a'))
  expect(
    chat.rig.dispatch.mock.calls.filter(([input]) =>
      JSON.stringify(input.body.blocks).includes('Fresh work for account B')
    )
  ).toEqual([])
  dispatchOpen = false
})

it('adds no polling timers while waiting on an account move and announces one admission per send across 100 and 1,000 queued sends', async () => {
  const chat = await idleClaudeChat()
  let dispatchOpen = true
  const admitted: AdmittedMessage[] = []
  chat.rig.host.deps.hasOpenDispatch = () => dispatchOpen
  chat.rig.host.deps.onMessageAdmitted = (message) => {
    admitted.push(message)
  }
  chat.select('/homes/b')

  const setIntervalSpy = vi.spyOn(globalThis, 'setInterval')
  const first = chat.rig.send('Wait without polling')
  expect(await first.result).toMatchObject({
    ok: true,
    value: { queued: { messageId: first.id } }
  })
  const setTimeoutSpy = vi.spyOn(globalThis, 'setTimeout')
  try {
    await Promise.resolve()
    expect(setIntervalSpy).not.toHaveBeenCalled()
    expect(setTimeoutSpy).not.toHaveBeenCalled()
  } finally {
    setIntervalSpy.mockRestore()
    setTimeoutSpy.mockRestore()
  }
  expect(admitted).toEqual([])

  const journal = chat.journal()
  for (let i = 1; i < 100; i += 1) {
    await journal.queuedMessages.insert({
      messageId: `queued-100-${i}`,
      body: hostTestMessage(`batch 100 #${i}`),
      deliveryMode: 'queue',
      unattended: false
    })
  }
  expect((await journal.queuedMessages.list()).filter((c) => c.state === 'waiting')).toHaveLength(
    100
  )
  expect(admitted).toEqual([])

  for (let i = 100; i < 1_000; i += 1) {
    await journal.queuedMessages.insert({
      messageId: `queued-1000-${i}`,
      body: hostTestMessage(`batch 1000 #${i}`),
      deliveryMode: 'queue',
      unattended: false
    })
  }
  expect((await journal.queuedMessages.list()).filter((c) => c.state === 'waiting')).toHaveLength(
    1_000
  )
  expect(admitted).toEqual([])

  dispatchOpen = false
  chat.dispatchEnded(SESSION)
  await eventually(() => expect(admitted).toHaveLength(1))
  expect(chat.child()?.accountHome).toEqual(home('/homes/b'))
  expect(admitted[0]?.body).toMatchObject({
    blocks: [{ type: 'text', text: 'Wait without polling' }]
  })
  expect(chat.accountMoveListenerCount()).toBe(0)
})
