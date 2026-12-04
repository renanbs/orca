import type { CrewChanges } from '../../orchestration/crew/crew-changes'
import type { OrchestrationDb } from '../../orchestration/db/orchestration-db'
import { STRUCTURED_WORKER_INCARNATION_PREFIX } from '../../orchestration/terminal-authority/structured-sessions/structured-worker-incarnation'
import type { StructuredAgentSessionHostDeps } from '../../../native-chat/agent-session-wire/host/structured-agent-session-host-types'
import type { RuntimeStore } from '../../construction/runtime-store-contract'
import { hasAppEnvironment } from '../../../../shared/app-lifecycle/app-environment'
import { getManagedDataAccountService } from '../../../managed-data-accounts/service'
import { AGY_HOST_SELECTION } from '../../../antigravity/agy-account-selection'

/** Settings that determine which account a new provider launch selects. */
const SELECTION_KEYS = [
  'activeClaudeManagedAccountId',
  'activeClaudeManagedAccountIdsByRuntime',
  'activeCodexManagedAccountId',
  'activeCodexManagedAccountIdsByRuntime',
  'agentDefaultEnv',
  'nativeChatInheritShellEnvironment',
  'nativeChatShellEnvironmentVariables'
] as const satisfies readonly (keyof ReturnType<RuntimeStore['getSettings']>)[]

const OPEN_DISPATCH_STATUSES = "('pending', 'dispatched')"
const STRUCTURED_WORKER_PATTERN = `LIKE '${STRUCTURED_WORKER_INCARNATION_PREFIX}%'`

// Connection-local temp table/triggers only; zero persisted schema changes.
const WATCH_DISPATCH_ENDS_SQL = [
  'CREATE TEMP TABLE IF NOT EXISTS structured_worker_dispatch_ends (process_incarnation TEXT NOT NULL);',
  `CREATE TEMP TRIGGER IF NOT EXISTS structured_worker_dispatch_closed AFTER UPDATE OF status ON main.dispatch_contexts WHEN OLD.status IN ${OPEN_DISPATCH_STATUSES} AND NEW.status NOT IN ${OPEN_DISPATCH_STATUSES} AND OLD.process_incarnation ${STRUCTURED_WORKER_PATTERN} BEGIN INSERT INTO structured_worker_dispatch_ends VALUES (OLD.process_incarnation); END;`,
  `CREATE TEMP TRIGGER IF NOT EXISTS structured_worker_dispatch_reassigned AFTER UPDATE OF process_incarnation ON main.dispatch_contexts WHEN OLD.status IN ${OPEN_DISPATCH_STATUSES} AND OLD.process_incarnation ${STRUCTURED_WORKER_PATTERN} AND NEW.process_incarnation IS NOT OLD.process_incarnation BEGIN INSERT INTO structured_worker_dispatch_ends VALUES (OLD.process_incarnation); END;`,
  `CREATE TEMP TRIGGER IF NOT EXISTS structured_worker_dispatch_removed AFTER DELETE ON main.dispatch_contexts WHEN OLD.status IN ${OPEN_DISPATCH_STATUSES} AND OLD.process_incarnation ${STRUCTURED_WORKER_PATTERN} BEGIN INSERT INTO structured_worker_dispatch_ends VALUES (OLD.process_incarnation); END;`,
  `CREATE TEMP TRIGGER IF NOT EXISTS structured_worker_custody_released AFTER UPDATE OF ownership_state ON main.worker_terminal_resources WHEN OLD.ownership_state = 'owned' AND NEW.ownership_state <> 'owned' AND OLD.process_incarnation ${STRUCTURED_WORKER_PATTERN} BEGIN INSERT INTO structured_worker_dispatch_ends VALUES (OLD.process_incarnation); END;`
].join('\n')

const watchedDbs = new WeakSet<OrchestrationDb>()

export function watchStructuredWorkerDispatchEnds(db: OrchestrationDb): void {
  if (!watchedDbs.has(db)) {
    db.db.exec(WATCH_DISPATCH_ENDS_SQL)
    watchedDbs.add(db)
  }
}

export function takeStructuredWorkerDispatchEnds(db: OrchestrationDb): readonly string[] {
  if (!watchedDbs.has(db)) {
    watchStructuredWorkerDispatchEnds(db)
    return []
  }
  const rows: unknown[] = db.db
    .prepare('DELETE FROM temp.structured_worker_dispatch_ends RETURNING process_incarnation')
    .all()
  const ended = new Set<string>()
  for (const row of rows) {
    if (row && typeof row === 'object' && 'process_incarnation' in row) {
      if (typeof row.process_incarnation === 'string') {
        ended.add(row.process_incarnation)
      }
    }
  }
  return [...ended]
}

/** Event-driven wakes for chats waiting on an account move: Dispatch ends and account selection changes. */
export function accountMoveReleases(
  dispatches: Pick<CrewChanges, 'subscribe'>,
  settings: () => Pick<RuntimeStore, 'onSettingsChanged' | 'getSettings'> | null,
  dispatchEnds: { watch: () => void; take: () => readonly string[]; key: (id: string) => string }
): NonNullable<StructuredAgentSessionHostDeps['accountMoveWakes']> {
  return {
    dispatchKey: dispatchEnds.key,
    subscribe: (wake) => {
      dispatchEnds.watch()
      const stops = [
        dispatches.subscribe((facets) => {
          const ended = facets.has('topology') ? dispatchEnds.take() : []
          if (ended.length > 0) {
            wake({ kind: 'dispatch', ended })
          }
        }),
        settings()?.onSettingsChanged?.((updates) => {
          if (SELECTION_KEYS.some((key) => key in updates)) {
            wake({ kind: 'account' })
          }
        }),
        hasAppEnvironment()
          ? getManagedDataAccountService().onChanged(() => wake({ kind: 'account' }))
          : undefined,
        AGY_HOST_SELECTION.onChanged(() => wake({ kind: 'account' }))
      ]
      return () => stops.forEach((stop) => stop?.())
    }
  }
}
