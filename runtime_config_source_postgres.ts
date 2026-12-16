import { SQL } from 'bun'
import type { ActiveSource } from './runtime_config_source_observer.ts'

/** Use an authenticated primary and a read-only consistent transaction for one source observation. */
export async function readOnlyActiveSource(sql: SQL, deployment: string, expectedRole: string, timeoutMs: number): Promise<ActiveSource> {
  return sql.begin(async transaction => {
    await transaction.unsafe('SET TRANSACTION ISOLATION LEVEL REPEATABLE READ, READ ONLY')
    await transaction.unsafe('SELECT set_config($1,$2,true)', ['statement_timeout', String(timeoutMs)])
    const access = await transaction.unsafe("SELECT current_user AS role, current_setting('transaction_read_only') AS read_only, pg_is_in_recovery() AS recovery")
    if (access[0]?.role !== expectedRole || access[0]?.read_only !== 'on' || access[0]?.recovery !== false) throw new Error('runtime_config_source_access_invalid')
    const rows = await transaction.unsafe(`SELECT d.deployment_id, d.committed_revision, d.active_revision,
      r.snapshot, r.snapshot_sha256, r.state FROM alloyium_runtime_config.deployment d
      LEFT JOIN alloyium_runtime_config.revision r ON r.deployment_id=d.deployment_id AND r.revision=d.active_revision
      WHERE d.deployment_id=$1`, [deployment])
    const row = rows[0]
    if (!row) throw new Error('runtime_config_source_missing')
    return { deployment_id: String(row.deployment_id), committed_revision: row.committed_revision == null ? null : Number(row.committed_revision),
      active_revision: row.active_revision == null ? null : Number(row.active_revision), state: String(row.state),
      snapshot: typeof row.snapshot === 'string' ? JSON.parse(row.snapshot) : row.snapshot,
      stored_hash: row.snapshot_sha256 == null ? null : String(row.snapshot_sha256) }
  })
}
