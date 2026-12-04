// One host-owned account admission decision for fresh sends, evaluated before delivery and
// before announcing admission to connector observers.

import { orchestrationMailNotice } from '../../../../shared/agent-session/journal/agent-session-message-source'
import type {
  AgentJournalMessageItem,
  AgentJournalSubmission
} from '../../../../shared/agent-session/journal/agent-session-journal-types'
import { agentJournalSubmissionKey } from '../../../../shared/agent-session/journal/agent-session-journal-item-key'
import { sameJournalCursor } from '../../agent-session-journal/replay/journal-cursor'
import type {
  StructuredAgentSessionHostDeps,
  StructuredAgentSessionHostSession as Session,
  StructuredAgentSessionProviderChild as Child
} from '../host/structured-agent-session-host-types'
import { structuredAgentSessionChildHasOpenWork } from '../termination/structured-agent-session-idle-sweep'
import {
  childAccountDiffers,
  owesWakeUp
} from '../recovery/structured-agent-session-outgrown-child'
import type { retainedStructuredAgentSessionWork } from './structured-agent-session-outgrown-retirement'
import {
  createAccountMoveWaitRegistry,
  holdAccountMoveSubmission
} from './structured-agent-session-account-wakes'

type RetainedWork = ReturnType<typeof retainedStructuredAgentSessionWork>
export type StructuredAgentSessionAccountAdmission = ReturnType<
  typeof createStructuredAgentSessionAccountAdmission
>

const admissions = new WeakMap<
  ReadonlyMap<string, Session>,
  StructuredAgentSessionAccountAdmission
>()

export const accountAdmissionFor = (sessions: ReadonlyMap<string, Session>) =>
  admissions.get(sessions)

const addWeakSet = <K extends object>(map: WeakMap<K, Set<string>>, key: K, value: string) => {
  const set = map.get(key) ?? new Set<string>()
  map.set(key, set.add(value))
}

export function createStructuredAgentSessionAccountAdmission(input: {
  deps: StructuredAgentSessionHostDeps
  sessions: ReadonlyMap<string, Session>
  retainedWork: (sessionId: string, continuingId?: string) => RetainedWork
  readStopping: (sessionId: string) => Promise<boolean>
  stopOutgrownAgent: (sessionId: string, onlyIf?: () => boolean) => Promise<void>
  wakeQueuedDrain: (sessionId: string) => void
  wakeDelivery: (sessionId: string) => void
}) {
  const { deps, sessions } = input
  const continuations = new WeakMap<Session, Set<string>>()
  const announced = new WeakMap<Session, Set<string>>()
  const waits = createAccountMoveWaitRegistry({
    wakes: () => deps.accountMoveWakes,
    onWake: (id) => {
      input.wakeQueuedDrain(id)
      input.wakeDelivery(id)
    }
  })

  const isContinuation = (s: Session, id: string) => continuations.get(s)?.has(id) === true

  const isFreshBody = async (session: Session, sub: AgentJournalSubmission) => {
    if (isContinuation(session, sub.clientMessageId) || sub.usageLimitContinuation) {
      return false
    }
    const raw = await session.journal.reads.itemBody(agentJournalSubmissionKey(sub.clientMessageId))
    return raw?.kind === 'message' && !raw.command && !orchestrationMailNotice(raw.from)
  }

  const checkChildAccount = (sessionId: string, child: Child): Promise<boolean> =>
    !child.accountHome && child.accountKey === undefined
      ? Promise.resolve(false)
      : childAccountDiffers(
          child,
          async () => {
            const record = deps.store.getRecord(sessionId)
            return record ? ((await deps.launchAccountHome?.(record, 'identity')) ?? null) : null
          },
          () => deps.adapter.launchAccountKey?.(sessionId) ?? null,
          { includeStarting: true }
        )

  const wait = (sessionId: string) => {
    waits.mark(sessionId)
    return { kind: 'wait' as const }
  }

  const decide = async (
    sessionId: string,
    opts: { expectedChild?: Child; continuingId?: string; retireIfIdle: boolean }
  ): Promise<{ kind: 'ready'; retired?: true } | { kind: 'retire-needed' } | { kind: 'wait' }> => {
    const session = sessions.get(sessionId)
    const child = opts.expectedChild ?? session?.child
    if (
      !session ||
      !child ||
      session.child !== child ||
      child.close ||
      !(await checkChildAccount(sessionId, child)) ||
      session.child !== child ||
      child.close
    ) {
      waits.remove(sessionId)
      return { kind: 'ready' }
    }
    if (child.phase === 'starting' || (await input.readStopping(sessionId))) {
      return wait(sessionId)
    }
    const work = input.retainedWork(sessionId, opts.continuingId)
    const cursor = session.journal.cursor()
    const physical = session.journal.physicalCursor()
    const revision = session.operationalRevision
    const current = await work.currentWork()
    const open = () =>
      structuredAgentSessionChildHasOpenWork(work, current) ||
      owesWakeUp(current?.newestTurnCompletedAt, work.childWork())
    if (open()) {
      return wait(sessionId)
    }
    if (!opts.retireIfIdle) {
      return { kind: 'retire-needed' }
    }
    await input
      .stopOutgrownAgent(
        sessionId,
        () =>
          session.child === child &&
          !child.close &&
          sameJournalCursor(cursor, session.journal.cursor()) &&
          sameJournalCursor(physical, session.journal.physicalCursor()) &&
          revision === session.operationalRevision &&
          !open()
      )
      .catch((error: unknown) =>
        deps.logger.warn('retiring an outgoing-account agent before send admission failed', {
          scope: 'account-admission',
          sessionId,
          error
        })
      )
    if (sessions.get(sessionId)?.child === child && !child.close) {
      return wait(sessionId)
    }
    waits.remove(sessionId)
    return { kind: 'ready', retired: true }
  }

  const decideFresh = async (
    sessionId: string,
    child: Child,
    sub: AgentJournalSubmission,
    retireIfIdle: boolean
  ) => {
    const session = sessions.get(sessionId)
    if (!session) {
      return { kind: 'missing' as const }
    }
    const fresh = await isFreshBody(session, sub)
    const opts = { expectedChild: child, continuingId: sub.clientMessageId, retireIfIdle }
    const verdict = fresh ? await decide(sessionId, opts) : { kind: 'ready' as const }
    return { ...verdict, session }
  }

  const clearContinuation = (id: string, msgId: string) => {
    const session = sessions.get(id)
    if (session) {
      continuations.get(session)?.delete(msgId)
      announced.get(session)?.delete(msgId)
    }
  }

  const admission = {
    markContinuation: (id: string, msgId: string) => {
      const session = sessions.get(id)
      if (session) {
        addWeakSet(continuations, session, msgId)
      }
    },
    clearContinuation,
    mustWait: async (id: string, retireIfIdle = true): Promise<boolean> =>
      (await decide(id, { retireIfIdle })).kind === 'wait',
    checkBeforeEnqueue: async (
      sessionId: string,
      child: Child,
      sub: AgentJournalSubmission
    ): Promise<'ready' | 'acquire' | 'hold'> => {
      const d = await decideFresh(sessionId, child, sub, false)
      return d.kind === 'ready' ? 'ready' : d.kind === 'retire-needed' ? 'acquire' : 'hold'
    },
    beginHandover: async (
      sessionId: string,
      child: Child,
      sub: AgentJournalSubmission,
      readJoining: () => Promise<boolean>
    ) => {
      const d = await decideFresh(sessionId, child, sub, true)
      if (
        d.kind === 'missing' ||
        (d.kind === 'ready' && (d.retired || d.session.child !== child))
      ) {
        return null
      }
      if (d.kind !== 'ready') {
        await holdAccountMoveSubmission(deps, d.session, sessionId, sub)
        return null
      }
      const id = sub.clientMessageId
      const raw = await d.session.journal.reads.itemBody(agentJournalSubmissionKey(id))
      const fallback = raw?.kind === 'message' ? raw : null
      let joinsRunningTurn = await readJoining()
      const onAdmitted = (body?: AgentJournalMessageItem) => {
        const resolved = body ?? fallback
        const active = sessions.get(sessionId)
        const record = deps.store.getRecord(sessionId)
        const notify = deps.onMessageAdmitted
        if (!resolved || !active || !record || !notify) {
          return
        }
        if (
          isContinuation(active, id) ||
          sub.usageLimitContinuation !== undefined ||
          announced.get(active)?.has(id)
        ) {
          return
        }
        addWeakSet(announced, active, id)
        try {
          notify({
            sessionId,
            workspaceId: record.location.workspaceId,
            clientMessageId: id,
            body: resolved,
            joinsRunningTurn
          })
        } catch (error) {
          deps.logger.warn('announcing an admitted chat message failed', {
            scope: 'account-admission',
            sessionId,
            clientMessageId: id,
            error
          })
        }
      }
      return {
        setJoining: (next: boolean) => {
          joinsRunningTurn = next
        },
        onAdmitted,
        continueAccountMove: async <T>(
          binding: Child,
          signal: AbortSignal | undefined,
          startChild: (sid: string, startedFor: string) => Promise<T>
        ): Promise<'hold' | null | T> => {
          const opts = { expectedChild: binding, continuingId: id, retireIfIdle: true }
          if ((await decide(sessionId, opts)).kind !== 'ready') {
            return 'hold'
          }
          if (sessions.get(sessionId)?.child === binding && !binding.close) {
            return null
          }
          signal?.throwIfAborted()
          return startChild(sessionId, id)
        },
        hooks: {
          holdForAccountMove: async (msgId: string, fence: number) => {
            const target = { clientMessageId: msgId, fence }
            await holdAccountMoveSubmission(deps, sessions.get(sessionId), sessionId, target, true)
          },
          onAdmitted,
          onHandoverFinished: () => clearContinuation(sessionId, id)
        }
      }
    },
    closed: waits.remove,
    dispose: () => {
      admissions.delete(sessions)
      waits.dispose()
    }
  }
  admissions.set(sessions, admission)
  return admission
}
