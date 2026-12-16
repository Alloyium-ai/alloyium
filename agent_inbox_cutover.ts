/**
 * Offline cutover of a core's old shared inbox (`A2A_INBOX_DB`) to the per-agent inboxes
 * (`<root>/<agent-id>/a2a-inbox.sqlite3`). Ticket 13331.
 *
 * Proof of quiet: the core that owns the old inbox is stopped (its socket is absent or refuses a connect).
 * An absent socket path cannot prove that it is the old core's path; the operator proves the unit stopped
 * independently (unit inactive, MainPID 0, no process holds the old inbox open). See probeCoreSocket.
 * The old inbox is opened read-only and is never changed. An existing target is merged in place
 * by primary key; it is never replaced or renamed. Every step is safe to re-run.
 */
import { Database } from 'bun:sqlite'
import { randomUUID } from 'node:crypto'
import { closeSync, existsSync, fsyncSync, lstatSync, openSync, renameSync, rmSync, writeSync } from 'node:fs'
import { Socket } from 'node:net'
import { dirname, isAbsolute } from 'node:path'
import { A2A_INBOX_SCHEMA_VERSION, migrateA2AInboxDb } from './a2a_inbox_store.ts'
import {
  INBOX_RECEIPT_VERSION, agentInboxPath, buildAgentSnapshot, installSnapshotCopy, preparePrivateInboxDirectory,
  physicalPath, receiptPath, receiptProblem, samePhysicalPath, sourceSnapshot, type AgentInboxSnapshot,
} from './agent_inbox_storage.ts'

export { physicalPath }

/**
 * Operator defaults for the one-shot offline tool. Both are bounded and can be changed per run with
 * `--busy-timeout-ms` and `--probe-timeout-ms`. 5000 ms equals the busy timeout of the inbox store.
 */
export const OFFLINE_DEFAULTS = { busyTimeoutMs: 5000, probeTimeoutMs: 2000 } as const
const TIMEOUT_BOUNDS = { min: 1, max: 600_000 } as const

export type CoreSocketState = 'stopped' | 'running' | 'unknown'
export type TargetState = 'absent' | 'empty_file' | 'database' | 'invalid'
export type OfflineAction = 'copy' | 'merge' | 'already_migrated' | 'no_source_rows'
export type OfflineResult = {
  ok: boolean; agent_id: string; mode?: OfflineAction; rows?: number; merged_rows?: number; target_rows?: number; target?: string; error?: string; detail?: string
}
export type VerifyResult = { ready: boolean; agent_id: string; rows: number; target?: string; reason?: string; missing_keys?: number }
export type PlanResult = {
  ok: boolean; agent_id: string; dry_run: true; rows?: number; target?: string; target_state?: TargetState
  receipt?: 'valid' | 'stale' | 'absent'; action?: OfflineAction; conflicts?: number; error?: string; detail?: string
}

/** A named error from this module, or a generic name plus the system error code (never a message with data). */
export function errorFields(error: unknown): { error: string; detail?: string } {
  if (error instanceof Error && /^[a-z0-9_]+$/.test(error.message)) return { error: error.message }
  const code = (error as { code?: unknown })?.code
  if (typeof code === 'string' && code.startsWith('SQLITE_BUSY')) return { error: 'inbox_migration_target_busy', detail: code }
  return typeof code === 'string' && /^[A-Z0-9_]+$/.test(code) ? { error: 'inbox_migration_failed', detail: code } : { error: 'inbox_migration_failed' }
}

/**
 * Truth table of the core-socket probe (ticket 13331, reviews 8861 F1 and 8867 M1). The code below transcribes
 * it row by row; tests/agent_inbox_cutover.test.ts has one test per row. "Caller" = the uid that runs the tool.
 * Bun 1.3.14 reports every failed UDS connect as ENOENT (EACCES, ENOTDIR and a regular file too), so a connect
 * error proves nothing unless rows 1-6 already exclude a permission refusal.
 *
 * | Row | lstat(path)            | Parent directory                         | Type / owner / owner mode | Connect               | Result  |
 * | 1   | ENOENT                 | real dir, not a symlink, owned by caller | -                         | not tried             | stopped |
 * | 2   | ENOENT                 | missing, symlink, not a dir, other owner | -                         | not tried             | unknown |
 * | 3   | other error            | -                                        | -                         | not tried             | unknown |
 * | 4   | exists                 | -                                        | not a socket              | not tried             | unknown |
 * | 5   | socket                 | -                                        | owner is not the caller   | not tried             | unknown |
 * | 6   | socket                 | -                                        | caller, owner lacks r or w| not tried             | unknown |
 * | 7   | socket                 | -                                        | caller, owner rw          | connected             | running |
 * | 8   | socket                 | -                                        | caller, owner rw          | ECONNREFUSED / ENOENT | stopped |
 * | 9   | socket                 | -                                        | caller, owner rw          | other error           | unknown |
 * | 10  | socket                 | -                                        | caller, owner rw          | timeout               | unknown |
 *
 * Row 8: the caller owns the socket with owner rw and could lstat it, so the refusal is not a permission
 * refusal; it is a stale socket of a stopped core (or the path vanished during the probe).
 *
 * LIMIT (row 1): an absent path cannot prove that it is the old core's socket. A wrong basename in the right
 * directory still reads as `stopped`. Take the path from the old core's config root (`A2A_UDS_SOCKET_PATH`) and
 * prove the unit stopped by an independent check (see docs/runbooks/agent-inbox-core-cutover.md).
 */
export type SocketEntry =
  | { kind: 'absent'; parent: { isDirectory: boolean; isSymbolicLink: boolean; uid: number } | null }
  | { kind: 'error' }
  | { kind: 'present'; isSocket: boolean; uid: number; mode: number }
export type ConnectOutcome = 'connected' | 'ECONNREFUSED' | 'ENOENT' | 'other' | 'timeout'

/** Rows 1-6: decide without a connect, or return `connect` for rows 7-10. Pure. */
export function socketPrecheck(entry: SocketEntry, callerUid: number): CoreSocketState | 'connect' {
  if (entry.kind === 'absent') {
    const parent = entry.parent
    return parent && parent.isDirectory && !parent.isSymbolicLink && parent.uid === callerUid ? 'stopped' : 'unknown' // rows 1, 2
  }
  if (entry.kind === 'error') return 'unknown' // row 3
  if (!entry.isSocket) return 'unknown' // row 4
  if (entry.uid !== callerUid) return 'unknown' // row 5
  if ((entry.mode & 0o600) !== 0o600) return 'unknown' // row 6
  return 'connect'
}

/** Rows 7-10: the connect outcome of a socket that passed rows 1-6. Pure. */
export function connectResult(outcome: ConnectOutcome): CoreSocketState {
  if (outcome === 'connected') return 'running' // row 7
  if (outcome === 'ECONNREFUSED' || outcome === 'ENOENT') return 'stopped' // row 8
  return 'unknown' // rows 9, 10
}

function parentFacts(path: string): { isDirectory: boolean; isSymbolicLink: boolean; uid: number } | null {
  try { const info = lstatSync(dirname(path)); return { isDirectory: info.isDirectory(), isSymbolicLink: info.isSymbolicLink(), uid: info.uid } }
  catch { return null }
}

/** Read the lstat facts of the socket path. Never follows a symlink. */
export function socketEntry(path: string): SocketEntry {
  try {
    const info = lstatSync(path)
    return { kind: 'present', isSocket: info.isSocket(), uid: info.uid, mode: info.mode }
  } catch (error) {
    return (error as NodeJS.ErrnoException)?.code === 'ENOENT' ? { kind: 'absent', parent: parentFacts(path) } : { kind: 'error' }
  }
}

/**
 * Probe the old core's UDS socket by the truth table above. `callerUid` defaults to the process uid; tests pass
 * another uid to model a foreign owner without root.
 */
export async function probeCoreSocket(path: string, timeoutMs: number, callerUid: number = process.getuid?.() ?? -1): Promise<CoreSocketState> {
  const decision = socketPrecheck(socketEntry(path), callerUid)
  return decision === 'connect' ? connectResult(await connectOutcome(path, timeoutMs)) : decision
}

function connectOutcome(path: string, timeoutMs: number): Promise<ConnectOutcome> {
  return new Promise(done => {
    const socket = new Socket()
    let timer: ReturnType<typeof setTimeout> | undefined
    let settled = false
    const finish = (outcome: ConnectOutcome) => { if (!settled) { settled = true; clearTimeout(timer); socket.destroy(); done(outcome) } }
    const code = (error: unknown): ConnectOutcome => {
      const value = (error as NodeJS.ErrnoException)?.code
      return value === 'ECONNREFUSED' || value === 'ENOENT' ? value : 'other'
    }
    // Attach the handlers before the connect starts: a runtime can report a missing path at once.
    socket.once('connect', () => finish('connected'))
    socket.once('error', error => finish(code(error)))
    timer = setTimeout(() => finish('timeout'), timeoutMs)
    try { socket.connect({ path }) } catch (error) { finish(code(error)) }
  })
}

/** Refuse the batch unless the probe proves the old core is stopped. */
export async function requireCoreStopped(path: string, timeoutMs: number): Promise<void> {
  const state = await probeCoreSocket(path, timeoutMs)
  if (state === 'running') throw new Error('inbox_migration_core_running')
  if (state !== 'stopped') throw new Error('inbox_migration_core_state_unknown')
}

/** Every distinct recipient in the old inbox, sorted. Read-only. */
export function listRecipients(source: string): string[] {
  const db = new Database(source, { readonly: true })
  try { return (db.query('SELECT DISTINCT recipient FROM a2a_inbox_message ORDER BY recipient').all() as any[]).map(row => String(row.recipient)) }
  finally { db.close() }
}

/** Classify a target file without changing it. */
export function targetState(target: string): TargetState {
  if (!existsSync(target)) return 'absent'
  const info = lstatSync(target)
  if (!info.isFile() || info.isSymbolicLink() || info.uid !== process.getuid?.()) return 'invalid'
  return info.size === 0 ? 'empty_file' : 'database'
}

function readonlyTarget(target: string): Database | undefined {
  if (targetState(target) !== 'database') return undefined
  return new Database(target, { readonly: true })
}

/** Count keys of the identity's old rows that exist in the target with a different raw envelope. */
function countConflicts(target: Database, rows: Array<{ env_id: string; raw_envelope: string }>, agentId: string): number {
  if (!target.query("SELECT name FROM sqlite_master WHERE type='table' AND name='a2a_inbox_message'").get()) return 0
  const lookup = target.prepare('SELECT raw_envelope FROM a2a_inbox_message WHERE recipient=? AND env_id=?')
  try { return rows.filter(row => { const hit = lookup.get(agentId, row.env_id) as any; return hit && hit.raw_envelope !== row.raw_envelope }).length }
  finally { lookup.finalize() }
}

/** Count keys of the identity's old rows that the target lacks. */
function countMissingKeys(target: Database, rows: Array<{ env_id: string }>, agentId: string): number {
  if (!target.query("SELECT name FROM sqlite_master WHERE type='table' AND name='a2a_inbox_message'").get()) return rows.length
  const lookup = target.prepare('SELECT 1 AS hit FROM a2a_inbox_message WHERE recipient=? AND env_id=?')
  try { return rows.filter(row => !lookup.get(agentId, row.env_id)).length }
  finally { lookup.finalize() }
}

function sourceKeys(source: string, agentId: string): Array<{ env_id: string; raw_envelope: string }> {
  const db = new Database(source, { readonly: true })
  try { return db.query('SELECT env_id, raw_envelope FROM a2a_inbox_message WHERE recipient=? ORDER BY env_id').all(agentId) as any[] }
  finally { db.close() }
}

/**
 * Report whether the core would accept the identity, and whether every old key is in the target.
 * Side-effect free: creates no file and no directory.
 */
export function verifyAgentInbox(source: string, root: string, agentId: string): VerifyResult {
  let target: string | undefined
  try {
    target = agentInboxPath(root, agentId)
    // The core skips the old-inbox check when the old inbox is the target itself.
    if (samePhysicalPath(source, target)) return { ready: true, agent_id: agentId, rows: 0, target, reason: 'source_is_target' }
    const legacy = sourceSnapshot(source, agentId)
    if (!legacy.rows) return { ready: true, agent_id: agentId, rows: 0, target, reason: 'no_source_rows' }
    if (targetState(target) === 'invalid') return { ready: false, agent_id: agentId, rows: legacy.rows, target, reason: 'target_invalid' }
    const problem = receiptProblem(target, agentId, legacy)
    if (problem) return { ready: false, agent_id: agentId, rows: legacy.rows, target, reason: problem }
    const db = readonlyTarget(target)
    if (!db) return { ready: false, agent_id: agentId, rows: legacy.rows, target, reason: 'target_keys_missing', missing_keys: legacy.rows }
    try {
      const missing = countMissingKeys(db, sourceKeys(source, agentId), agentId)
      return missing ? { ready: false, agent_id: agentId, rows: legacy.rows, target, reason: 'target_keys_missing', missing_keys: missing } : { ready: true, agent_id: agentId, rows: legacy.rows, target }
    } finally { db.close() }
  } catch (error) {
    return { ready: false, agent_id: agentId, rows: 0, ...(target ? { target } : {}), reason: errorFields(error).error }
  }
}

/** Write a receipt atomically: a private temp file in the same directory, fsync, rename, fsync of the directory. */
export function writeReceiptAtomic(target: string, receipt: Record<string, unknown>): void {
  const final = receiptPath(target)
  const temp = `${final}.tmp-${randomUUID()}`
  try {
    const fd = openSync(temp, 'wx', 0o600)
    try { writeSync(fd, JSON.stringify(receipt) + '\n'); fsyncSync(fd) } finally { closeSync(fd) }
    renameSync(temp, final)
  } finally { rmSync(temp, { force: true }) }
  const dir = openSync(dirname(final), 'r')
  try { fsyncSync(dir) } finally { closeSync(dir) }
}

/** Columns that both the snapshot and the target hold, quoted for SQL. */
function sharedColumns(snapshot: Database, target: Database): string[] {
  const own = new Set((target.query('PRAGMA table_info(a2a_inbox_message)').all() as any[]).map(row => row.name as string))
  return (snapshot.query('PRAGMA table_info(a2a_inbox_message)').all() as any[]).map(row => row.name as string).filter(name => own.has(name))
}

/** Bring a target to the current schema. A 0-byte file is an empty database. Skips DDL on a current target. */
function ensureTargetSchema(db: Database): void {
  const table = db.query("SELECT name FROM sqlite_master WHERE type='table' AND name='a2a_inbox_message'").get()
  const version = (db.query('PRAGMA user_version').get() as any).user_version
  if (table && version >= A2A_INBOX_SCHEMA_VERSION) return
  migrateA2AInboxDb(db)
}

/**
 * Merge a snapshot into an existing target in one transaction (INSERT OR IGNORE by (recipient, env_id)).
 * A key with a different raw envelope is a conflict: the transaction rolls back and nothing changes.
 * The target's own delivery state wins for identical keys.
 */
export function mergeSnapshotIntoTarget(
  snapshot: AgentInboxSnapshot, target: string, agentId: string, busyTimeoutMs: number,
  // Test seam only: runs between the conflict check and the write lock (no production caller passes it).
  betweenChecks?: () => void,
): { merged_rows: number; target_rows: number } {
  const rows = snapshot.db.query('SELECT * FROM a2a_inbox_message WHERE recipient=? ORDER BY env_id').all(agentId) as any[]
  // Check before any change (schema step included) on a read-only connection: a known conflict writes nothing.
  const reader = readonlyTarget(target)
  if (reader) try { if (countConflicts(reader, rows, agentId)) throw new Error('inbox_migration_conflict') } finally { reader.close() }
  betweenChecks?.()
  const db = new Database(target, { readwrite: true, create: false })
  try {
    db.exec(`PRAGMA busy_timeout = ${busyTimeoutMs}`)
    // A current target gets no DDL. An empty or older target gets the schema the core would give it on open.
    ensureTargetSchema(db)
    db.exec(`PRAGMA busy_timeout = ${busyTimeoutMs}`)
    const targetVersion = (db.query('PRAGMA user_version').get() as any).user_version
    if (snapshot.sourceVersion > targetVersion) throw new Error('inbox_migration_newer_schema')
    const columns = sharedColumns(snapshot.db, db)
    const names = columns.map(name => `"${name.replaceAll('"', '""')}"`).join(',')
    db.exec('BEGIN IMMEDIATE')
    try {
      // Check again inside the write lock: a live gateway can write a conflicting key after the first check.
      if (countConflicts(db, rows, agentId)) throw new Error('inbox_migration_conflict')
      const insert = db.prepare(`INSERT OR IGNORE INTO a2a_inbox_message (${names}) VALUES (${columns.map(() => '?').join(',')})`)
      let merged = 0
      try { for (const row of rows) merged += insert.run(...columns.map(name => row[name])).changes } finally { insert.finalize() }
      const targetRows = (db.query('SELECT COUNT(*) AS rows FROM a2a_inbox_message WHERE recipient=?').get(agentId) as any).rows
      db.exec('COMMIT')
      return { merged_rows: merged, target_rows: targetRows }
    } catch (error) {
      try { db.exec('ROLLBACK') } catch { /* The failed statement can end the transaction itself. */ }
      throw error
    }
  } finally { db.close() }
}

function receiptBody(source: string, agentId: string, snapshot: AgentInboxSnapshot, mode: 'copy' | 'merge', merged: number, targetRows: number) {
  return {
    receipt_version: INBOX_RECEIPT_VERSION, agent_id: agentId, source: physicalPath(source), source_digest: snapshot.digest,
    rows: snapshot.rows, mode, merged_rows: merged, target_rows: targetRows, migrated_at: new Date().toISOString(),
  }
}

/** Migrate one identity offline: skip a valid receipt, copy to an absent target, or merge into an existing one. */
export function migrateAgentInboxOffline(source: string, root: string, agentId: string, busyTimeoutMs: number): OfflineResult {
  let target: string | undefined
  try {
    target = agentInboxPath(root, agentId)
    if (samePhysicalPath(source, target)) throw new Error('inbox_migration_source_invalid')
    const legacy = sourceSnapshot(source, agentId)
    if (!legacy.rows) return { ok: true, agent_id: agentId, mode: 'no_source_rows', rows: 0, merged_rows: 0, target }
    const state = targetState(target)
    if (state === 'invalid') throw new Error('inbox_database_custody_invalid')
    if (state !== 'absent' && !receiptProblem(target, agentId, legacy)) return { ok: true, agent_id: agentId, mode: 'already_migrated', rows: legacy.rows, merged_rows: 0, target }
    preparePrivateInboxDirectory(dirname(target))
    const snapshot = buildAgentSnapshot(source, agentId)
    try {
      let mode: 'copy' | 'merge' = 'merge', merged = 0, targetRows = snapshot.rows
      if (state === 'absent') { installSnapshotCopy(snapshot, target); mode = 'copy'; merged = snapshot.rows }
      else ({ merged_rows: merged, target_rows: targetRows } = mergeSnapshotIntoTarget(snapshot, target, agentId, busyTimeoutMs))
      writeReceiptAtomic(target, receiptBody(source, agentId, snapshot, mode, merged, targetRows))
      return { ok: true, agent_id: agentId, mode, rows: snapshot.rows, merged_rows: merged, target_rows: targetRows, target }
    } finally { snapshot.db.close() }
  } catch (error) {
    return { ok: false, agent_id: agentId, ...(target ? { target } : {}), ...errorFields(error) }
  }
}

/** Describe what the offline batch would do for one identity. Writes nothing. */
export function planAgentInbox(source: string, root: string, agentId: string): PlanResult {
  let target: string | undefined
  try {
    target = agentInboxPath(root, agentId)
    if (samePhysicalPath(source, target)) throw new Error('inbox_migration_source_invalid')
    const legacy = sourceSnapshot(source, agentId)
    const state = targetState(target)
    if (!legacy.rows) return { ok: true, agent_id: agentId, dry_run: true, rows: 0, target, target_state: state, action: 'no_source_rows' }
    if (state === 'invalid') return { ok: false, agent_id: agentId, dry_run: true, rows: legacy.rows, target, target_state: state, error: 'inbox_database_custody_invalid' }
    const problem = state === 'absent' ? 'target_absent' : receiptProblem(target, agentId, legacy)
    const receipt = !problem ? 'valid' : problem === 'receipt_absent' || problem === 'target_absent' ? 'absent' : 'stale'
    if (!problem) return { ok: true, agent_id: agentId, dry_run: true, rows: legacy.rows, target, target_state: state, receipt, action: 'already_migrated', conflicts: 0 }
    const db = readonlyTarget(target)
    let conflicts = 0
    if (db) try { conflicts = countConflicts(db, sourceKeys(source, agentId), agentId) } finally { db.close() }
    const plan: PlanResult = { ok: conflicts === 0, agent_id: agentId, dry_run: true, rows: legacy.rows, target, target_state: state, receipt, action: state === 'absent' ? 'copy' : 'merge', conflicts }
    return conflicts ? { ...plan, error: 'inbox_migration_conflict' } : plan
  } catch (error) {
    return { ok: false, agent_id: agentId, dry_run: true, ...(target ? { target } : {}), ...errorFields(error) }
  }
}

export type OfflineArgs = {
  socket: string; source: string; root: string; all: boolean; ids: string[]; dryRun: boolean; busyTimeoutMs: number; probeTimeoutMs: number
}

function boundedMs(raw: string | undefined): number {
  const value = Number(raw)
  if (!Number.isSafeInteger(value) || value < TIMEOUT_BOUNDS.min || value > TIMEOUT_BOUNDS.max) throw new Error('inbox_migration_usage')
  return value
}

/**
 * Parse `--offline --core-socket <path> <source> <root> (--all | <id>...) [--dry-run]
 * [--busy-timeout-ms <n>] [--probe-timeout-ms <n>]`. Refuses any other shape with `inbox_migration_usage`.
 */
export function parseOfflineArgs(argv: string[]): OfflineArgs {
  const positional: string[] = []
  const args: OfflineArgs = { socket: '', source: '', root: '', all: false, ids: [], dryRun: false, busyTimeoutMs: OFFLINE_DEFAULTS.busyTimeoutMs, probeTimeoutMs: OFFLINE_DEFAULTS.probeTimeoutMs }
  let offline = false
  for (let i = 0; i < argv.length; i++) {
    const arg = argv[i]
    if (arg === '--offline') offline = true
    else if (arg === '--all') args.all = true
    else if (arg === '--dry-run') args.dryRun = true
    else if (arg === '--core-socket') args.socket = argv[++i] ?? ''
    else if (arg === '--busy-timeout-ms') args.busyTimeoutMs = boundedMs(argv[++i])
    else if (arg === '--probe-timeout-ms') args.probeTimeoutMs = boundedMs(argv[++i])
    else if (arg.startsWith('--')) throw new Error('inbox_migration_usage')
    else positional.push(arg)
  }
  const [source, root, ...ids] = positional
  const oneSelection = args.all !== (ids.length > 0)
  if (!offline || !isAbsolute(args.socket) || !source || !root || !isAbsolute(root) || !oneSelection) throw new Error('inbox_migration_usage')
  return { ...args, source, root, ids }
}

/** Refuse a source that is not a regular file. The tool never follows a symlink to the old inbox. */
export function requireSourceFile(source: string): void {
  const info = existsSync(source) ? lstatSync(source) : undefined
  if (!info?.isFile() || info.isSymbolicLink()) throw new Error('inbox_migration_source_invalid')
}

/** Run the offline batch. Returns the JSON lines to print and the exit code. */
export async function runOfflineBatch(args: OfflineArgs): Promise<{ lines: object[]; exitCode: number }> {
  requireSourceFile(args.source)
  const socket = await probeCoreSocket(args.socket, args.probeTimeoutMs)
  if (!args.dryRun && socket !== 'stopped') throw new Error(socket === 'running' ? 'inbox_migration_core_running' : 'inbox_migration_core_state_unknown')
  const root = physicalPath(args.root)
  const ids = args.all ? listRecipients(args.source) : args.ids
  if (args.dryRun) {
    const plans = ids.map(id => planAgentInbox(args.source, root, id))
    const failed = plans.filter(plan => !plan.ok).length
    return { lines: [...plans, { summary: true, dry_run: true, ok: failed === 0, core_socket: socket, root, ids: ids.length, failed }], exitCode: failed ? 1 : 0 }
  }
  const results = ids.map(id => migrateAgentInboxOffline(args.source, root, id, args.busyTimeoutMs))
  const checks = ids.map(id => verifyAgentInbox(args.source, root, id))
  const notReady = checks.filter(check => !check.ready)
  const count = (mode: OfflineAction) => results.filter(result => result.ok && result.mode === mode).length
  const failed = results.filter(result => !result.ok).length
  const summary = {
    summary: true, ok: failed === 0 && notReady.length === 0, root, ids: ids.length, copied: count('copy'), merged: count('merge'),
    already_migrated: count('already_migrated'), no_source_rows: count('no_source_rows'), failed, verify_ready: checks.length - notReady.length, verify_not_ready: notReady.length,
  }
  return { lines: [...results, ...notReady.map(check => ({ verify: true, ...check })), summary], exitCode: summary.ok ? 0 : 1 }
}
