// Perf contract guarding PR #53787: upgraded v2 journal_waiting_cards bounded prefix backfill and linear O(N) reader visits.
import { expect, it } from 'vitest'
import Database from '../../sqlite/sync-database'
import { migrateJournalDomainSchema } from './database/journal-domain-migrations'
import { JOURNAL_DOMAIN_SCHEMA_001 } from './database/journal-domain-schema-001'
import {
  backfillJournalWaitingCards,
  journalWaitingCardsReady
} from './database/journal-waiting-cards-index'
import { readJournalSqlInput } from './journal-sql-input-reads'
import { createJournalBackfillRunner, requestJournalSqlPoint } from './journal-sql-point-request'
import { JournalSqlScope } from './journal-sql-scope'

const SESSION = 'perf-waiting-backfill-session'
const EPOCH = 'epoch-1'
const NOW = 1_700_000_000_000

const MAIL_PAYLOAD = JSON.stringify({
  messageId: 'head-mail',
  body: {
    kind: 'message',
    role: 'user',
    blocks: [{ type: 'text', text: 'mail' }],
    from: {
      kind: 'agent',
      senders: [],
      orchestration: { message: 'mail-notice', mailbox: 'm', dispatchId: null, messages: [] }
    }
  },
  queuedAt: { epoch: EPOCH, sequence: 1 },
  deliveryMode: 'queue',
  holdReason: null
})

const HELD_PAYLOAD = JSON.stringify({
  messageId: 'held',
  body: { kind: 'message', role: 'user', blocks: [{ type: 'text', text: 'held' }] },
  queuedAt: { epoch: EPOCH, sequence: 1 },
  deliveryMode: 'queue',
  holdReason: 'user'
})

function openPreV2QueueDb(seed: (insert: Database.Statement) => void): Database.Database {
  const db = new Database(':memory:')
  db.exec(
    `${JOURNAL_DOMAIN_SCHEMA_001};
     PRAGMA user_version = 2;
     INSERT INTO journal_chat_state(session_id,workspace_id,epoch,last_sequence)
       VALUES('${SESSION}','ws-1','${EPOCH}',10);
     INSERT INTO journal_items(
       session_id,epoch,item_id,ordinal,revision,sequence,sequence_index,owner_fence,
       hidden,root,kind,turn_marker,turn_id,turn_item_id,payload_json
     ) VALUES(
       '${SESSION}','${EPOCH}','turn-failed',0,1,1,0,1,0,1,'turn',1,'turn-failed','turn-failed',
       '{"itemId":"turn-failed","kind":"turn","revision":1,"sequence":1,"sequenceIndex":0,"body":{"kind":"turn","turnId":"turn-failed","state":"completed","outcome":"failure","startedAt":1,"completedAt":2}}'
     );`
  )
  const insert = db.prepare(
    `INSERT INTO journal_queue_cards(session_id,epoch,message_id,revision,state,position,payload_json)
     VALUES(?,?,?,1,?,?,?)`
  )
  db.exec('BEGIN')
  seed(insert)
  db.exec('COMMIT')
  migrateJournalDomainSchema(db)
  return db
}

function instrumentWaitingCardVisits(db: Database.Database): () => number {
  let visits = 0
  const wrapped = new WeakSet<Database.Statement>()
  const realPrepare = db.prepare.bind(db)
  db.prepare = ((sql: string) => {
    const stmt = realPrepare(sql)
    if (!sql.includes('FROM journal_waiting_cards AS w') || wrapped.has(stmt)) {
      return stmt
    }
    wrapped.add(stmt)
    const realAll = stmt.all.bind(stmt)
    stmt.all = ((...args: Parameters<typeof realAll>) => {
      const rows = realAll(...args)
      visits += rows.length
      return rows
    }) as typeof stmt.all
    return stmt
  }) as typeof db.prepare
  return () => visits
}

it('keeps deciding head cards at 1 foreground page and no-decision held prefixes linear O(N) at 1,000 and 10,000 cards', async () => {
  for (const size of [1_000, 10_000]) {
    for (const heldPrefix of [false, true]) {
      const db = openPreV2QueueDb((insert) => {
        if (heldPrefix) {
          for (let i = 1; i <= size; i++) {
            insert.run(SESSION, EPOCH, `held-${i}`, 'waiting', i, HELD_PAYLOAD)
          }
        } else {
          insert.run(SESSION, EPOCH, 'head-mail', 'waiting', 1, MAIL_PAYLOAD)
          for (let i = 1; i <= size; i++) {
            insert.run(SESSION, EPOCH, `trail-ret-${i}`, 'returned', i + 1, 'NOT_VALID_JSON')
          }
        }
      })
      try {
        expect(journalWaitingCardsReady(db, SESSION, EPOCH)).toBe(false)
        const visits = instrumentWaitingCardVisits(db)
        const kinds: string[] = []
        const runner = createJournalBackfillRunner(
          () => ({
            maintain: async (op) => {
              kinds.push(op.kind)
              return backfillJournalWaitingCards(
                db,
                op.kind === 'waiting-cards-page' ? op.sessionId : ''
              )
            }
          }),
          new AbortController().signal
        )
        const readPoint = (operation: Parameters<typeof readJournalSqlInput>[1]) =>
          requestJournalSqlPoint(
            async (current) => ({
              type: 'point',
              id: 1,
              result: {
                kind: 'input-read',
                result: readJournalSqlInput(
                  new JournalSqlScope(db, SESSION, EPOCH),
                  current?.operation.kind === 'input-read' ? current.operation.operation : operation
                )
              }
            }),
            { sessionId: SESSION, operation: { kind: 'input-read', operation } },
            undefined,
            undefined,
            runner
          )

        // Vetoed cold batch reads waitingCardsReady=false without running any backfill or card visits.
        expect(
          await readPoint({
            kind: 'batch',
            reads: [
              { kind: 'failed-turn-live', turnItemId: 'turn-failed' },
              { kind: 'has-pending-submission' }
            ]
          })
        ).toMatchObject({
          result: { results: [{ answer: true, waitingCardsReady: false }, { answer: false }] }
        })
        expect(kinds).toEqual([])
        expect(visits()).toBe(0)

        // Even on a partially covered queue with a pending submission veto, the initial batch visits 0 cards (and repeating it still visits 0).
        if (heldPrefix) {
          backfillJournalWaitingCards(db, SESSION)
          expect(journalWaitingCardsReady(db, SESSION, EPOCH)).toBe(false)
          db.prepare(
            `INSERT INTO journal_submission_attempts(session_id,epoch,message_id,attempt_sequence,attempt_index,current,item_id,ordinal,submitted_at,fingerprint,dispatch_state,admitted_personal,payload_json)
             VALUES(?,?, 'pend-veto', 1, 0, 1, 'orca:pend-veto', 0, 1, 'fp', 'pending', 0, '{"origin":"host"}')`
          ).run(SESSION, EPOCH)
          for (let attempt = 0; attempt < 2; attempt++) {
            expect(
              await readPoint({
                kind: 'batch',
                reads: [
                  { kind: 'failed-turn-live', turnItemId: 'turn-failed' },
                  { kind: 'has-pending-submission' }
                ]
              })
            ).toMatchObject({
              result: { results: [{ answer: true, waitingCardsReady: false }, { answer: true }] }
            })
          }
          expect(visits()).toBe(0)
          expect(kinds).toEqual([])
          db.prepare("DELETE FROM journal_submission_attempts WHERE message_id='pend-veto'").run()
        }

        expect(
          await readPoint({
            kind: 'failed-turn-live',
            turnItemId: 'turn-failed',
            ensureWaitingCards: true,
            now: NOW
          })
        ).toMatchObject({ result: { answer: true, waitingCardsReady: true } })

        if (heldPrefix) {
          // Incremental afterCursor visits each prefix page once: 768 at 1,000 and 9,984 at 10,000 (never O(N^2) re-scans).
          expect(visits()).toBe(Math.floor((size - 1) / 256) * 256)
          expect(journalWaitingCardsReady(db, SESSION, EPOCH)).toBe(true)
        } else {
          // Constant 1 foreground page and 1 card visited at both 1,000 and 10,000 trailing returned cards.
          expect(kinds).toEqual(['waiting-cards-page'])
          expect(visits()).toBe(1)
          if (size === 1_000) {
            db.prepare('DELETE FROM journal_chat_state WHERE session_id=?').run(SESSION)
            expect(backfillJournalWaitingCards(db, SESSION).more).toBe(false)
            expect(
              db
                .prepare('SELECT 1 FROM journal_waiting_cards_backfill WHERE session_id=?')
                .get(SESSION)
            ).toBeUndefined()
          }
        }
      } finally {
        db.close()
      }
    }
  }
})

it('rejects immediately if stopped aborts during the final waiting-cards backfill page', async () => {
  const abortCtl = new AbortController()
  let reads = 0
  await expect(
    requestJournalSqlPoint(
      async () => {
        reads += 1
        return {
          type: 'point',
          id: 1,
          result: {
            kind: 'input-read',
            result: {
              kind: 'failed-turn-live',
              answer: true,
              waitingCardsReady: false,
              waitingCardsPending: true
            }
          }
        }
      },
      {
        sessionId: SESSION,
        operation: {
          kind: 'input-read',
          operation: {
            kind: 'failed-turn-live',
            turnItemId: 'turn-failed',
            ensureWaitingCards: true
          }
        }
      },
      undefined,
      undefined,
      createJournalBackfillRunner(
        () => ({
          maintain: async () => {
            abortCtl.abort()
            return { kind: 'waiting-cards-page', more: false }
          }
        }),
        abortCtl.signal
      )
    )
  ).rejects.toMatchObject({ name: 'AbortError' })
  expect(reads).toBe(1)
})
