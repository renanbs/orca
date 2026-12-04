import { setImmediate } from 'node:timers/promises'
import type { JournalOutlineCache } from './journal-domain-outline'
import type { JournalSqlOwner } from './journal-sql-owner'
import type { JournalSqlPointRead } from './journal-sql-point-read'
import type { JournalSqlReaderReply } from './journal-sql-reader-protocol'

export type JournalBackfillPageKind = 'prompt-eligibility-page' | 'waiting-cards-page'

export type BackfillPromptEligibility = (
  sessionId: string,
  signal?: AbortSignal,
  kind?: JournalBackfillPageKind
) => Promise<void>

function resultNeedsWaitingBackfill(
  result: Extract<JournalSqlReaderReply, { type: 'point' }>['result']
): boolean {
  if (result.kind !== 'input-read') {
    return false
  }
  const answers = result.result.kind === 'batch' ? result.result.results : [result.result]
  return answers.some((item) => item.kind === 'failed-turn-live' && item.waitingCardsPending)
}

export async function requestJournalSqlPoint(
  read: () => Promise<JournalSqlReaderReply>,
  request: JournalSqlPointRead,
  signal?: AbortSignal,
  cacheOutline?: (cache: JournalOutlineCache) => void,
  backfillPromptEligibility?: BackfillPromptEligibility
) {
  for (;;) {
    const response = await read()
    if (response.type !== 'point') {
      throw new Error('journal reader returned no point result')
    }
    const { result } = response
    if (result.kind === 'continuation-context' && result.context.promptEligibilityPending) {
      if (!backfillPromptEligibility) {
        throw new Error('continuation requires the journal prompt index')
      }
      await backfillPromptEligibility(request.sessionId, signal, 'prompt-eligibility-page')
    } else if (resultNeedsWaitingBackfill(result)) {
      if (!backfillPromptEligibility) {
        throw new Error('continuation requires the journal waiting-card index')
      }
      await backfillPromptEligibility(request.sessionId, signal, 'waiting-cards-page')
    } else if (result.kind === 'conversation-outline' && result.cache) {
      const { cache, ...outline } = result
      cacheOutline?.(cache)
      return outline
    } else {
      return result
    }
  }
}

export const createJournalBackfillRunner =
  (
    writer: () => Pick<JournalSqlOwner, 'maintain'>,
    stopped: AbortSignal
  ): BackfillPromptEligibility =>
  (sessionId, caller, kind) =>
    completeJournalPromptEligibility(writer(), sessionId, stopped, caller, kind)

/** The waiting handoff yields between writer pages, including on a retry after cancellation. */
export async function completeJournalPromptEligibility(
  writer: Pick<JournalSqlOwner, 'maintain'>,
  sessionId: string,
  stopped: AbortSignal,
  caller?: AbortSignal,
  kind: JournalBackfillPageKind = 'prompt-eligibility-page'
): Promise<void> {
  const signal = caller ? AbortSignal.any([caller, stopped]) : stopped
  for (;;) {
    signal.throwIfAborted()
    const page = await writer.maintain({ kind, sessionId })
    if (!page || typeof page !== 'object' || !('kind' in page) || page.kind !== kind) {
      throw new Error(`journal writer returned no ${kind} page`)
    }
    if (!page.more) {
      return
    }
    await setImmediate(undefined, { signal })
    // Return after one waiting-cards page so the reader can stop early once a deciding head card is covered.
    if (kind === 'waiting-cards-page') {
      return
    }
  }
}
