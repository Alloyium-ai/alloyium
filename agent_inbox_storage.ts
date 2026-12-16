import { Database } from 'bun:sqlite'
import { createHash, randomUUID } from 'node:crypto'
import { chmodSync, closeSync, constants, fchmodSync, fstatSync, existsSync, lstatSync, mkdirSync, openSync, readFileSync, realpathSync, linkSync, rmSync, writeFileSync } from 'node:fs'
import { basename, dirname, isAbsolute, join, resolve } from 'node:path'
import { homedir } from 'node:os'
import { migrateA2AInboxDb } from './a2a_inbox_store.ts'

/** The receipt format that the offline cutover writes. A receipt without this field is the first format. */
export const INBOX_RECEIPT_VERSION = 1

/** The shared core owns this path. Worker-side paths cannot configure its filesystem. */
export function coreInboxRoot(values: Record<string, string | undefined> = process.env): string {
  return values.A2A_CORE_INBOX_ROOT?.trim() || join(values.XDG_STATE_HOME?.trim() || join(homedir(), '.local', 'state'), 'alloyium', 'inboxes')
}

/**
 * Create the configured core inbox root if absent and return its physical path.
 * A core calls this once at construction, so a HOME reached through a symlink
 * (for example /home -> /var/home) maps to one stable physical root.
 */
export function resolveCoreInboxRoot(values: Record<string, string | undefined> = process.env): string {
  const root = coreInboxRoot(values)
  if (!isAbsolute(root)) throw new Error('core_inbox_mapping_invalid')
  mkdirSync(root, { recursive: true, mode: 0o700 })
  const physical = realpathSync(root)
  if (!lstatSync(physical).isDirectory()) throw new Error('inbox_directory_custody_invalid')
  return physical
}

/** The physical form of a path that may not exist yet: realpath of the longest existing prefix. Creates nothing. */
export function physicalPath(path: string): string {
  const absolute = resolve(path)
  if (existsSync(absolute)) return realpathSync(absolute)
  const parent = dirname(absolute)
  return parent === absolute ? absolute : join(physicalPath(parent), basename(absolute))
}

/** True when two paths name the same physical location (a symlinked directory alias counts as the same). */
export function samePhysicalPath(a: string, b: string): boolean {
  return physicalPath(a) === physicalPath(b)
}

/** Refuse a path whose real location differs from its name. The caller must pass an existing path. */
function assertPhysical(path: string): void {
  if (realpathSync(path) !== path) throw new Error('inbox_directory_custody_invalid')
}

function privateDirectory(path: string): void {
  // A parent swapped for a symlink after startup must not receive a new agent directory.
  if (existsSync(dirname(path))) assertPhysical(dirname(path))
  mkdirSync(path, { recursive: true, mode: 0o700 })
  const info = lstatSync(path)
  if (!info.isDirectory() || info.isSymbolicLink() || realpathSync(path) !== path || info.uid !== process.getuid?.()) throw new Error('inbox_directory_custody_invalid')
  chmodSync(path, 0o700)
}
export { privateDirectory as preparePrivateInboxDirectory }
export function agentInboxPath(root: string, agentId: string): string {
  if (!isAbsolute(root) || resolve(root) !== root || !/^[a-z0-9-]{1,64}$/.test(agentId)) throw new Error('core_inbox_mapping_invalid')
  return join(root, agentId, 'a2a-inbox.sqlite3')
}
export function receiptPath(target: string): string { return `${target}.migration.json` }
function checkSourceSize(db: Database, agentId: string): void {
  const maxRows = Number(process.env.A2A_INBOX_MIGRATION_MAX_ROWS ?? 100000)
  const maxBytes = Number(process.env.A2A_INBOX_MIGRATION_MAX_BYTES ?? 64 * 1024 * 1024)
  if (![maxRows, maxBytes].every(value => Number.isSafeInteger(value) && value > 0)) throw new Error('inbox_migration_limit_invalid')
  const size = db.query('SELECT COUNT(*) AS rows, COALESCE(SUM(length(CAST(raw_envelope AS BLOB)) + length(CAST(body AS BLOB))), 0) AS bytes FROM a2a_inbox_message WHERE recipient=?').get(agentId) as any
  if (size.rows > maxRows || size.bytes > maxBytes) throw new Error('inbox_migration_size_limit')
}
function hasInboxTable(db: Database): boolean {
  return Boolean(db.query("SELECT name FROM sqlite_master WHERE type='table' AND name='a2a_inbox_message'").get())
}
/** Digest the identity's old rows. A receipt binds this digest; any later old-row write changes it. */
function rowsDigest(rows: unknown[]): string { return createHash('sha256').update(JSON.stringify(rows)).digest('hex') }
export function sourceSnapshot(file: string, agentId: string): { rows: number; digest: string } {
  if (!existsSync(file)) return { rows: 0, digest: '' }
  const db = new Database(file, { readonly: true })
  try {
    const table = hasInboxTable(db)
    if (table) checkSourceSize(db, agentId)
    const rows = table ? db.query('SELECT * FROM a2a_inbox_message WHERE recipient=? ORDER BY env_id').all(agentId) : []
    return { rows: rows.length, digest: rowsDigest(rows) }
  } finally { db.close() }
}
/** Count the identity's rows in a target. A target without the table (for example a 0-byte file) holds 0 rows. */
export function targetRowCount(file: string, agentId: string): number {
  const db = new Database(file, { readonly: true })
  try { return hasInboxTable(db) ? (db.query('SELECT COUNT(*) AS rows FROM a2a_inbox_message WHERE recipient=?').get(agentId) as any).rows : 0 }
  finally { db.close() }
}
/**
 * Return why the core must refuse a target for an identity with old rows, or null when the receipt is valid.
 * Reads only. Both receipt formats are valid: without `receipt_version`, or with the current version.
 */
export function receiptProblem(target: string, agentId: string, legacy: { rows: number; digest: string }): string | null {
  if (!existsSync(target)) return 'target_absent'
  if (!existsSync(receiptPath(target))) return 'receipt_absent'
  let receipt: any
  try { receipt = JSON.parse(readFileSync(receiptPath(target), 'utf8')) } catch { return 'receipt_invalid' }
  if (receipt?.receipt_version !== undefined && receipt.receipt_version !== INBOX_RECEIPT_VERSION) return 'receipt_version_unknown'
  if (receipt?.agent_id !== agentId) return 'receipt_agent_mismatch'
  if (!Number.isSafeInteger(receipt?.rows) || receipt.rows < 0) return 'receipt_invalid'
  if (receipt.source_digest !== legacy.digest) return 'receipt_stale'
  try { if (targetRowCount(target, agentId) < receipt.rows) return 'target_rows_short' } catch { return 'target_unreadable' }
  return null
}
export function prepareCoreInbox(root: string, agentId: string, legacyFile?: string): string {
  const target = agentInboxPath(root, agentId)
  const legacy = legacyFile && !samePhysicalPath(legacyFile, target) ? sourceSnapshot(legacyFile, agentId) : undefined
  // Fail before selecting a new empty store.
  if (legacy?.rows && receiptProblem(target, agentId, legacy)) throw new Error('agent_inbox_migration_required')
  privateDirectory(dirname(target))
  if (existsSync(target) && (!lstatSync(target).isFile() || lstatSync(target).isSymbolicLink() || lstatSync(target).uid !== process.getuid?.())) throw new Error('inbox_database_custody_invalid')
  // Create the private database before any channel starts its consumer or MCP tools.
  const fd = openSync(target, constants.O_CREAT | constants.O_APPEND | constants.O_WRONLY | constants.O_NOFOLLOW | constants.O_NONBLOCK, 0o600)
  try {
    const info = fstatSync(fd)
    if (!info.isFile() || info.uid !== process.getuid?.()) throw new Error('inbox_database_custody_invalid')
    fchmodSync(fd, 0o600)
  } finally { closeSync(fd) }
  return target
}

/** An in-memory copy of one identity's old rows, migrated to the current schema with all backfills. */
export type AgentInboxSnapshot = { db: Database; rows: number; digest: string; sourceVersion: number }

/** Read one identity's rows from the old inbox (read-only, one read transaction). The caller closes `db`. */
export function buildAgentSnapshot(source: string, agentId: string): AgentInboxSnapshot {
  const sourceDb = new Database(source, { readonly: true })
  const targetDb = new Database(':memory:')
  try {
    migrateA2AInboxDb(targetDb)
    sourceDb.exec('BEGIN')
    const sourceColumns = new Set((sourceDb.query('PRAGMA table_info(a2a_inbox_message)').all() as any[]).map(row => row.name))
    const columns = (targetDb.query('PRAGMA table_info(a2a_inbox_message)').all() as any[]).map(row => row.name as string).filter(name => sourceColumns.has(name))
    if (!columns.includes('recipient') || !columns.includes('raw_envelope')) throw new Error('inbox_migration_schema_invalid')
    const names = columns.map(name => `"${name.replaceAll('"', '""')}"`).join(',')
    const insert = targetDb.prepare(`INSERT INTO a2a_inbox_message (${names}) VALUES (${columns.map(() => '?').join(',')})`)
    targetDb.exec('BEGIN')
    checkSourceSize(sourceDb, agentId)
    const sourceVersion = (sourceDb.query('PRAGMA user_version').get() as any).user_version
    const targetVersion = (targetDb.query('PRAGMA user_version').get() as any).user_version
    if (sourceVersion > targetVersion) throw new Error('inbox_migration_newer_schema')
    const messages = sourceDb.query('SELECT * FROM a2a_inbox_message WHERE recipient=? ORDER BY env_id').all(agentId) as any[]
    for (const row of messages) insert.run(...columns.map(name => row[name]))
    insert.finalize()
    targetDb.exec('COMMIT')
    // Rewind the version so the normal migration applies the backfills an older source still needs.
    targetDb.exec(`PRAGMA user_version = ${sourceVersion}`)
    migrateA2AInboxDb(targetDb)
    sourceDb.exec('COMMIT')
    return { db: targetDb, rows: messages.length, digest: rowsDigest(messages), sourceVersion }
  } catch (error) {
    targetDb.close()
    throw error
  } finally { sourceDb.close() }
}

/** Install a snapshot as a new target. Never replaces an existing file: `linkSync` fails if the target exists. */
export function installSnapshotCopy(snapshot: AgentInboxSnapshot, target: string): void {
  const temp = `${target}.migrate-${randomUUID()}`
  try {
    writeFileSync(temp, snapshot.db.serialize(), { mode: 0o600, flag: 'wx' })
    linkSync(temp, target)
  } finally { rmSync(temp, { force: true }) }
}

/** Copy one idle identity's rows. Keep the source intact and preserve delivery state. */
export function migrateAgentInbox(source: string, root: string, agentId: string, lifecycle: any): { agent_id: string; rows: number; target: string } {
  if (!['idle', 'terminal', 'error'].includes(lifecycle?.state) || lifecycle?.queue_count !== 0 || lifecycle?.active_count !== 0 || lifecycle?.last_terminal?.delivered === false) throw new Error('agent_inbox_migration_requires_idle')
  const target = agentInboxPath(root, agentId)
  const info = lstatSync(source)
  if (!info.isFile() || info.isSymbolicLink() || samePhysicalPath(source, target)) throw new Error('inbox_migration_source_invalid')
  if (existsSync(target)) throw new Error('inbox_migration_target_exists')
  privateDirectory(dirname(target))
  const snapshot = buildAgentSnapshot(source, agentId)
  try { installSnapshotCopy(snapshot, target) } finally { snapshot.db.close() }
  writeFileSync(receiptPath(target), JSON.stringify({ agent_id: agentId, source: resolve(source), source_digest: snapshot.digest, rows: snapshot.rows, migrated_at: new Date().toISOString() }) + '\n', { mode: 0o600, flag: 'wx' })
  return { agent_id: agentId, rows: snapshot.rows, target }
}
