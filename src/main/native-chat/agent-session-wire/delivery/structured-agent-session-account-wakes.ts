// Event-driven wake registry and unsent-hold helper for fresh sends waiting on an account move.

import type { AgentJournalSubmission } from '../../../../shared/agent-session/journal/agent-session-journal-types'
import {
  restoreJournalSqlFailure,
  type JournalWriterSettled
} from '../../agent-session-journal/journal-sql-failure'
import { structuredAgentSessionConversationFence } from '../host/structured-agent-session-provider-child'
import type {
  StructuredAgentSessionHostDeps,
  StructuredAgentSessionHostSession
} from '../host/structured-agent-session-host-types'

export type StructuredAgentSessionAccountMoveEdge =
  | { kind: 'account' }
  | { kind: 'dispatch'; ended: readonly string[] }

export type StructuredAgentSessionAccountMoveWakes = {
  dispatchKey?: (sessionId: string) => string
  subscribe: (listener: (edge: StructuredAgentSessionAccountMoveEdge) => void) => () => void
}

let defaultWakes: StructuredAgentSessionAccountMoveWakes | null = null

export function setDefaultAccountMoveWakes(wakes: StructuredAgentSessionAccountMoveWakes | null) {
  defaultWakes = wakes
}

export async function holdAccountMoveSubmission(
  deps: Pick<StructuredAgentSessionHostDeps, 'store' | 'logger'>,
  session: StructuredAgentSessionHostSession | undefined,
  sessionId: string,
  only: Pick<AgentJournalSubmission, 'clientMessageId' | 'fence'>,
  handedOver = false
): Promise<boolean> {
  if (!session) {
    return false
  }
  try {
    const commit = await session.journal.write({
      kind: 'hold-unsent',
      fence: structuredAgentSessionConversationFence(deps.store, sessionId),
      ...(handedOver ? { unrun: { only } } : {}),
      hold: { cause: 'chatClosed', select: { only } }
    })
    // oxlint-disable-next-line typescript/consistent-type-assertions -- SAFETY: hold-unsent returns its settled writer result.
    const result = commit.value as JournalWriterSettled<number | null>
    if ('failure' in result) {
      throw restoreJournalSqlFailure(result.failure)
    }
    return true
  } catch (error) {
    deps.logger.warn('holding a fresh send for an account switch failed', {
      scope: 'account-admission',
      sessionId,
      clientMessageId: only.clientMessageId,
      error
    })
    return false
  }
}

export function createAccountMoveWaitRegistry(input: {
  wakes: () => StructuredAgentSessionAccountMoveWakes | undefined
  onWake: (sessionId: string) => void
}) {
  const resolveWakes = () => input.wakes() ?? defaultWakes ?? undefined
  const waiting = new Map<string, string | null>()
  const byDispatchKey = new Map<string, Set<string>>()
  let unsubscribe: (() => void) | null = null
  let disposed = false

  const remove = (sessionId: string): void => {
    const key = waiting.get(sessionId)
    if (key === undefined) {
      return
    }
    waiting.delete(sessionId)
    if (key) {
      const bucket = byDispatchKey.get(key)
      bucket?.delete(sessionId)
      if (bucket?.size === 0) {
        byDispatchKey.delete(key)
      }
    }
    if (waiting.size === 0 && unsubscribe) {
      unsubscribe()
      unsubscribe = null
    }
  }

  const mark = (sessionId: string): void => {
    const nextKey = resolveWakes()?.dispatchKey?.(sessionId) ?? null
    if (disposed || (waiting.has(sessionId) && waiting.get(sessionId) === nextKey)) {
      return
    }
    remove(sessionId)
    waiting.set(sessionId, nextKey)
    if (nextKey !== null) {
      byDispatchKey.set(nextKey, (byDispatchKey.get(nextKey) ?? new Set<string>()).add(sessionId))
    }
    const active = resolveWakes()
    if (!unsubscribe && active) {
      unsubscribe = active.subscribe((edge) => {
        if (disposed) {
          return
        }
        if (edge.kind === 'account') {
          waiting.forEach((_key, id) => input.onWake(id))
          return
        }
        const targets = new Set<string>()
        edge.ended.forEach((key) => byDispatchKey.get(key)?.forEach((id) => targets.add(id)))
        waiting.forEach((key, id) => {
          if (key === null) {
            targets.add(id)
          }
        })
        targets.forEach((id) => input.onWake(id))
      })
    }
  }

  return {
    mark,
    remove,
    dispose: (): void => {
      disposed = true
      waiting.clear()
      byDispatchKey.clear()
      unsubscribe?.()
      unsubscribe = null
    }
  }
}
