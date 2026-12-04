import type Database from '../../../sqlite/sync-database'
import { runJournalTransaction } from './journal-database'

const PAGE = 256
const waitingIndexByDb = new WeakMap<Database.Database, boolean>()
const waitingTableByDb = new WeakMap<Database.Database, boolean>()

export function resetJournalWaitingIndexCache(db: Database.Database): void {
  waitingIndexByDb.delete(db)
  waitingTableByDb.delete(db)
}

function hasJournalWaitingTable(db: Database.Database): boolean {
  if (waitingTableByDb.get(db) === true) {
    return true
  }
  const has = Boolean(
    db
      .prepare(
        "SELECT 1 FROM sqlite_schema WHERE type='table' AND name='journal_waiting_cards_backfill'"
      )
      .get()
  )
  if (has) {
    waitingTableByDb.set(db, true)
  }
  return has
}

export function hasJournalWaitingIndex(db: Database.Database): boolean {
  let has = waitingIndexByDb.get(db)
  if (has === undefined) {
    has = Boolean(
      db
        .prepare("SELECT 1 FROM sqlite_schema WHERE type='index' AND name='journal_queue_waiting'")
        .get()
    )
    waitingIndexByDb.set(db, has)
  }
  return has
}

/** Upgraded v2 DBs lack journal_queue_waiting; maintain waiting cards via narrow triggers + bounded per-chat backfill. */
export function ensureJournalWaitingCards(db: Database.Database): void {
  if (hasJournalWaitingIndex(db) || hasJournalWaitingTable(db)) {
    return
  }
  runJournalTransaction(db, () =>
    db.exec(`
      CREATE TABLE IF NOT EXISTS journal_waiting_cards (
        session_id TEXT NOT NULL, epoch TEXT NOT NULL, position REAL NOT NULL, message_id TEXT NOT NULL,
        PRIMARY KEY(session_id, epoch, position, message_id)
      ) WITHOUT ROWID;
      CREATE TABLE IF NOT EXISTS journal_waiting_cards_backfill (
        session_id TEXT PRIMARY KEY, done INTEGER NOT NULL,
        epoch TEXT, position REAL, message_id TEXT
      ) WITHOUT ROWID;
      INSERT OR IGNORE INTO journal_waiting_cards_backfill(session_id, done)
        SELECT '', 1 WHERE NOT EXISTS (
          SELECT 1 FROM journal_queue_cards INDEXED BY journal_queue_order
          WHERE state IN ('waiting', 'returned') LIMIT 1
        );
      CREATE TRIGGER IF NOT EXISTS journal_waiting_card_insert
        AFTER INSERT ON journal_queue_cards WHEN new.state='waiting'
        BEGIN
          INSERT OR REPLACE INTO journal_waiting_cards(session_id, epoch, position, message_id)
          VALUES (new.session_id, new.epoch, new.position, new.message_id);
        END;
      CREATE TRIGGER IF NOT EXISTS journal_waiting_card_update
        AFTER UPDATE OF state, position, epoch ON journal_queue_cards
        WHEN (old.state='waiting' OR new.state='waiting')
          AND (old.state IS NOT new.state OR old.position IS NOT new.position OR old.epoch IS NOT new.epoch)
        BEGIN
          DELETE FROM journal_waiting_cards
            WHERE old.state='waiting' AND session_id=old.session_id AND epoch=old.epoch
              AND position=old.position AND message_id=old.message_id;
          INSERT OR REPLACE INTO journal_waiting_cards(session_id, epoch, position, message_id)
            SELECT new.session_id, new.epoch, new.position, new.message_id WHERE new.state='waiting';
        END;
      CREATE TRIGGER IF NOT EXISTS journal_waiting_card_delete
        AFTER DELETE ON journal_queue_cards WHEN old.state='waiting'
        BEGIN
          DELETE FROM journal_waiting_cards
            WHERE session_id=old.session_id AND epoch=old.epoch
              AND position=old.position AND message_id=old.message_id;
        END;
      CREATE TRIGGER IF NOT EXISTS journal_waiting_backfill_discard
        AFTER DELETE ON journal_chat_state
        BEGIN DELETE FROM journal_waiting_cards_backfill WHERE session_id=old.session_id; END;
    `)
  )
  waitingTableByDb.set(db, true)
}

export function journalWaitingCardsReady(db: Database.Database, sessionId: string): boolean {
  if (!hasJournalWaitingTable(db)) {
    return false
  }
  return (
    db
      .prepare(
        `SELECT 1 FROM journal_waiting_cards_backfill WHERE session_id IN ('',?) AND done=1 LIMIT 1`
      )
      .get(sessionId) !== undefined
  )
}

/** Migrate one chat's waiting cards in bounded 256-row pages over journal_queue_order, never blocking startup. */
export function backfillJournalWaitingCards(
  db: Database.Database,
  sessionId: string
): { kind: 'waiting-cards-page'; more: boolean } {
  const kind = 'waiting-cards-page'
  if (
    hasJournalWaitingIndex(db) ||
    journalWaitingCardsReady(db, sessionId) ||
    !db.prepare('SELECT 1 FROM journal_chat_state WHERE session_id=?').get(sessionId)
  ) {
    return { kind, more: false }
  }
  const cursor = db
    .prepare(
      'SELECT epoch,position,message_id FROM journal_waiting_cards_backfill WHERE session_id=?'
    )
    .get(sessionId)
  const hasCursor = cursor?.epoch !== null && cursor?.epoch !== undefined
  const after = hasCursor ? [cursor.epoch, cursor.position, cursor.message_id] : []
  const rows = db
    .prepare(`SELECT epoch,position,message_id,state FROM journal_queue_cards INDEXED BY journal_queue_order
      WHERE session_id=? AND state IN ('waiting','returned')
        ${hasCursor ? 'AND (epoch,position,message_id)>(?,?,?)' : ''}
      ORDER BY epoch,position,message_id LIMIT ?`)
    .all(sessionId, ...after, PAGE)
  const insert = db.prepare(
    `INSERT OR IGNORE INTO journal_waiting_cards(session_id,epoch,position,message_id) VALUES(?,?,?,?)`
  )
  for (const row of rows) {
    if (row.state === 'waiting') {
      insert.run(sessionId, row.epoch, row.position, row.message_id)
    }
  }
  const last = rows.at(-1)
  const more = rows.length === PAGE
  const through = last ? [last.epoch, last.position, last.message_id] : after
  db.prepare(`INSERT INTO journal_waiting_cards_backfill(session_id,done,epoch,position,message_id) VALUES(?,?,?,?,?)
    ON CONFLICT(session_id) DO UPDATE SET done=excluded.done,
      epoch=excluded.epoch,position=excluded.position,message_id=excluded.message_id`).run(
    sessionId,
    Number(!more),
    through[0] ?? null,
    through[1] ?? null,
    through[2] ?? null
  )
  return { kind, more }
}
