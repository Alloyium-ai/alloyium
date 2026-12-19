import { z } from 'zod'
import { constants } from 'node:fs'
import { randomUUID } from 'node:crypto'
import { link, lstat, open, readlink, rename, unlink, type FileHandle } from 'node:fs/promises'
import { basename, dirname } from 'node:path'
import * as secretFile from './tunnel_secret_file.ts'
import { writeTunnelPrivateFile } from './tunnel_shim_config.ts'
import { installCommand, safePath, syncDirectory } from './companion_package.ts'
import { serviceFailureCode } from './companion_failure.ts'
import { sha256 } from './tunnel_policy.ts'
import { evidenceState, evidenceUsage, foldEvidence, recoverEvidence, lifecycleEvidence, type EvidenceUsage, type LifecycleEvidence } from './companion_evidence.ts'

const lifecycleSchema = z.strictObject({ schema: z.literal('alloyium.companion.lifecycle.v1'),
  state: z.enum(['starting', 'running', 'drain_requested', 'draining', 'drained', 'tunnel_drain_unresolved']),
  updated_at: z.string().datetime() })
export type LifecycleState = z.infer<typeof lifecycleSchema>['state']

type LifecycleMarker = z.infer<typeof lifecycleSchema>

// Format bound. A v1 marker has about 100 bytes. A larger file is not a marker and is not read.
const MARKER_MAX_BYTES = 4096

/** The name of a system error: a fixed token of the operating system, never a path or a message. */
const errnoName = (error: unknown): string | undefined => {
  const code = error && typeof error === 'object' && 'code' in error ? error.code : undefined
  return typeof code === 'string' && /^E[A-Z0-9]{1,15}$/.test(code) ? code : undefined
}

/** Give a system error of one step the lifecycle reason that names its cause. Every other error stays as it is. */
async function withReasons<T>(reasons: Record<string, string>, step: () => Promise<T>): Promise<T> {
  try { return await step() }
  catch (error) { const reason = reasons[errnoName(error) ?? '']; throw reason ? new Error(reason) : error }
}

// A marker that this user cannot open is an invalid marker: the operator reconciles by hand. A missing file is no marker.
// Every other system error (disk, descriptors, memory) is no statement about the marker.
const MARKER_OPEN_ERRORS: Record<string, string> = { EACCES: 'companion_lifecycle_invalid', ENXIO: 'companion_lifecycle_invalid' }
function markerOpenFailure(error: unknown): Error | null {
  const errno = errnoName(error)
  if (errno === 'ENOENT') return null
  return errno && !(errno in MARKER_OPEN_ERRORS) ? error as Error : new Error('companion_lifecycle_invalid')
}

/** Refuse every non-regular path before open. Descriptor checks still protect a path that changes afterwards. */
async function lifecyclePath(path: string, reason: string): Promise<void> {
  try {
    await safePath(path)
    const info = await lstat(path).catch((error: any) => { if (error.code === 'ENOENT') return null; throw error })
    if (info && !info.isFile()) throw new Error(reason)
  } catch (error) {
    if (error instanceof Error && error.message === 'companion_path_symlink') throw new Error(reason)
    throw error
  }
}

/** Read the marker bytes with a nonblocking open, a regular-file check, and a byte limit. */
async function readMarkerText(file: string): Promise<string | null> {
  await lifecyclePath(file, 'companion_lifecycle_invalid')
  try { return await secretFile.readTunnelSecretFile(file, MARKER_MAX_BYTES) }
  catch (error) { const failure = markerOpenFailure(error); if (failure) throw failure; return null }
}

function parseMarker(text: string): LifecycleMarker {
  try { return lifecycleSchema.parse(JSON.parse(text)) } catch { throw new Error('companion_lifecycle_invalid') }
}

async function readMarker(file: string): Promise<LifecycleMarker | null> {
  const text = await readMarkerText(file)
  return text === null ? null : parseMarker(text)
}

/** Read durable settlement evidence without following private directory symlinks. */
export async function readLifecycle(file: string): Promise<LifecycleState | null> {
  return (await readMarker(file))?.state ?? null
}

/** Safe for Docker health output. This snapshot alone is never proof of a live owner. */
export async function lifecycleSummary(file: string) {
  const marker = await readMarker(file)
  return { state: marker?.state ?? 'absent', updated_at: marker ? markerTime(marker.updated_at).text : null }
}

export async function writeLifecycle(file: string, state: LifecycleState): Promise<void> {
  await safePath(file)
  // The established owner of this process writes its marker only while both lock paths still name its locked inodes.
  const held = established.get(file)
  if (held) { await requireSamePath(held.claim, lifecycleLockFile(file)); await requireSamePath(held.live, lifecycleLiveFile(file)) }
  await writeTunnelPrivateFile(file, JSON.stringify({ schema: 'alloyium.companion.lifecycle.v1', state, updated_at: new Date().toISOString() }))
}

/** The strict gate: only a missing or drained marker passes. The container entrypoints first move aside the marker of an ended owner. */
export async function requireRestartSafe(file: string): Promise<void> {
  const state = await readLifecycle(file)
  if (state !== null && state !== 'drained') throw new Error('tunnel_drain_unresolved')
}

/** Request EOF drain. Timeout preserves the live process and its settlement evidence. */
export async function requestDrain(file: string, bounds: { poll_ms: number; drain_timeout_ms: number },
  sleep: (ms: number) => Promise<void> = ms => Bun.sleep(ms), now: () => number = Date.now): Promise<void> {
  const current = await readLifecycle(file)
  if (current === 'drained') return
  if (current === null || current === 'tunnel_drain_unresolved') throw new Error('tunnel_drain_unresolved')
  await writeLifecycle(file, 'drain_requested')
  const deadline = now() + bounds.drain_timeout_ms
  while (now() < deadline) {
    const state = await readLifecycle(file)
    if (state === 'drained') return
    if (state === 'tunnel_drain_unresolved') throw new Error('tunnel_drain_unresolved')
    await sleep(Math.min(bounds.poll_ms, Math.max(1, deadline - now())))
  }
  await writeLifecycle(file, 'tunnel_drain_unresolved')
  throw new Error('tunnel_drain_unresolved')
}

/** Wait for the owner's settlement evidence without changing it or admitting more work. */
export async function waitForRestartSafe(file: string, bounds: { poll_ms: number; drain_timeout_ms: number },
  sleep: (ms: number) => Promise<void> = ms => Bun.sleep(ms), now: () => number = Date.now): Promise<void> {
  lifecycleBounds(bounds.poll_ms, bounds.drain_timeout_ms)
  const deadline = now() + bounds.drain_timeout_ms
  while (true) {
    const state = await readLifecycle(file)
    if (state === null || state === 'drained') { await requireRestartSafe(file); return }
    if (state === 'tunnel_drain_unresolved' || now() >= deadline) throw new Error('tunnel_drain_unresolved')
    await sleep(Math.min(bounds.poll_ms, Math.max(1, deadline - now())))
  }
}

function lifecycleBounds(...values: number[]): void {
  for (const value of values) {
    if (!Number.isSafeInteger(value) || value <= 0 || value > 2_147_483_647) throw new Error('companion_lifecycle_bounds_invalid')
  }
}

// One fixed record, one write at offset 0. A file of another size is not a record.
const OWNER_RECORD_BYTES = 512
const ownerRecordSchema = z.strictObject({ schema: z.literal('alloyium.companion.lifecycle-owner.v2'), generation: z.string().uuid(),
  device: z.string().regex(/^[0-9]+$/), inode: z.string().regex(/^[0-9]+$/), pid: z.number().int().positive(),
  pid_namespace: z.string().regex(/^pid:\[[0-9]+\]$/) })
type OwnerRecord = z.infer<typeof ownerRecordSchema>
type OwnerFile = { handle: FileHandle; device: string; inode: string }

export const lifecycleLockFile = (file: string): string => `${file}.lock`
export const lifecycleLiveFile = (file: string): string => `${file}.live`
export const lifecycleStalePrefix = (file: string): string => `${basename(file)}.stale.`
export const LIFECYCLE_RUNBOOK = 'docs/runbooks/companion-registry-service.md#lifecycle-recovery'

export type OwnerProof = 'live' | 'gone' | 'unproven'
export type LifecycleRole = 'core' | 'client'
export type LifecycleOwner = { predecessor: boolean; serving: boolean; generation: string | null }
export type LifecycleEvent =
  | { event: 'companion_lifecycle_degraded'; role: LifecycleRole; reason: string; errno?: string; runbook: string }
  | { event: 'companion_lifecycle_resumed'; role: LifecycleRole }
  | { event: 'companion_lifecycle_reconciled'; role: LifecycleRole; state: LifecycleState; updated_at: string; archive: string }
  | { event: 'companion_lifecycle_evidence'; role: LifecycleRole; state: 'warning' | 'full'; used_bytes: number; warn_bytes: number; max_bytes: number; runbook: string }
  | { event: 'companion_lifecycle_folded'; role: LifecycleRole; files: number; bundle: string }
  | { event: 'companion_lifecycle_evidence_failed'; role: LifecycleRole; errno?: string; runbook: string }
  | { event: 'companion_lifecycle_fold_failed'; role: LifecycleRole; errno?: string; runbook: string }
export type LifecycleReport = (event: LifecycleEvent) => void
/** `evidence` gives the bounds of the stale-marker evidence. The start asks for them at each use, so a changed setting applies at the next poll. */
export type LifecycleWait = { poll_ms: number; report: LifecycleReport; sleep?: (ms: number) => Promise<void>; stopped?: () => boolean; now?: () => number
  evidence?: () => LifecycleEvidence | Promise<LifecycleEvidence> }

// The descriptors hold the kernel locks. They stay open until this process ends or the claim is released.
const ownerFiles = new Map<LifecycleOwner, OwnerFile>()
// The established owner of a marker in this process: its claim lock and its second lock.
const established = new Map<string, { claim: OwnerFile; live: OwnerFile }>()

/** One fixed line for each event. The sentinel reads the container health; this line names the cause. */
export const reportLifecycle: LifecycleReport = event => { process.stderr.write(`${JSON.stringify(event)}\n`) }

/** The kernel names the PID namespace of this process. Two containers never share it. */
const pidNamespace = (): Promise<string> => readlink('/proc/self/ns/pid')

// A directory at the lock path, or a lock file that this user cannot open, is an unsafe lock path.
const OWNER_OPEN_ERRORS: Record<string, string> = { EISDIR: 'companion_lifecycle_lock_unsafe', EACCES: 'companion_lifecycle_lock_unsafe', ENXIO: 'companion_lifecycle_lock_unsafe' }
// The marker directory refuses a change of its names: its mode is wrong.
const DIRECTORY_WRITE_ERRORS: Record<string, string> = { EACCES: 'companion_lifecycle_directory_unsafe' }

/**
 * Open one lock file as an identity, not as a name: no symbolic link in the path, a private directory of this user,
 * a nonblocking open, and then a check of the open descriptor: regular file, one link, this user, mode 0600.
 * Every later lock, read, and write uses this descriptor. Null means that a read-only open found no file.
 */
async function openOwnerFile(path: string, create: boolean): Promise<OwnerFile | null> {
  await lifecyclePath(path, 'companion_lifecycle_lock_unsafe')
  const parent = await lstat(dirname(path))
  if (!parent.isDirectory() || parent.uid !== process.getuid?.() || parent.mode & 0o077) throw new Error('companion_lifecycle_directory_unsafe')
  let handle: FileHandle
  // The open fails for some file types and modes before the descriptor check below can run. Those errors name the same cause.
  try { handle = await withReasons(OWNER_OPEN_ERRORS, () => open(path, (create ? constants.O_RDWR | constants.O_CREAT : constants.O_RDONLY) | constants.O_NOFOLLOW | constants.O_NONBLOCK, 0o600)) }
  catch (error: any) { if (!create && error.code === 'ENOENT') return null; throw error }
  try {
    const info = await handle.stat({ bigint: true })
    if (!info.isFile() || info.nlink !== 1n || Number(info.uid) !== process.getuid?.() || (info.mode & 0o077n) !== 0n) throw new Error('companion_lifecycle_lock_unsafe')
    return { handle, device: String(info.dev), inode: String(info.ino) }
  } catch (error) { await handle.close().catch(() => {}); throw error }
}

/** The path must still name the locked inode. A renamed, copied, or new file at the path is another file. */
async function requireSamePath(file: OwnerFile, path: string): Promise<void> {
  let info
  try { info = await lstat(path, { bigint: true }) }
  catch (error: any) { if (error.code === 'ENOENT') throw new Error('companion_lifecycle_lock_replaced'); throw error }
  if (String(info.dev) !== file.device || String(info.ino) !== file.inode) throw new Error('companion_lifecycle_lock_replaced')
}

/**
 * Null for a new empty file. A record of another size, another form, or another inode is invalid input:
 * it stays as it is and the caller holds. A copied lock file carries the inode of its source and fails here.
 */
async function readOwnerRecord(file: OwnerFile): Promise<OwnerRecord | null> {
  const size = (await file.handle.stat()).size
  if (size === 0) return null
  if (size !== OWNER_RECORD_BYTES) throw new Error('companion_lifecycle_lock_invalid')
  const buffer = Buffer.alloc(OWNER_RECORD_BYTES)
  const { bytesRead } = await file.handle.read(buffer, 0, buffer.length, 0)
  let record: OwnerRecord
  try { record = ownerRecordSchema.parse(JSON.parse(buffer.subarray(0, bytesRead).toString('utf8'))) }
  catch { throw new Error('companion_lifecycle_lock_invalid') }
  // The inode number is the identity. The lock file and its marker share one directory, so one filesystem: a copy or
  // a restored file there is another inode. The device number can change at a reboot; the record keeps it for diagnosis only.
  if (record.inode !== file.inode) throw new Error('companion_lifecycle_lock_invalid')
  return record
}

async function writeOwnerRecord(file: OwnerFile, record: OwnerRecord): Promise<void> {
  const text = JSON.stringify(ownerRecordSchema.parse(record))
  if (Buffer.byteLength(text) >= OWNER_RECORD_BYTES) throw new Error('companion_lifecycle_lock_failed')
  const buffer = Buffer.from(`${text.padEnd(OWNER_RECORD_BYTES - 1, ' ')}\n`)
  const { bytesWritten } = await file.handle.write(buffer, 0, buffer.length, 0)
  if (bytesWritten !== buffer.length) throw new Error('companion_lifecycle_lock_failed')
  await file.handle.sync()
}

/** flock(1) exits 0 with the lock and 1 without it. Every other result proves nothing. */
async function flock(handle: FileHandle, mode: string[]): Promise<boolean> {
  let code: number
  try { code = await installCommand('/usr/bin/flock', [...mode, '3'], handle.fd) }
  catch { throw new Error('companion_lifecycle_lock_failed') }
  if (code !== 0 && code !== 1) throw new Error('companion_lifecycle_lock_failed')
  return code === 0
}

/**
 * Take the exclusive lock, and say who holds it when this start does not get it.
 * A reader (a probe of the other role, a health check) holds a shared lock for a moment. That is no owner.
 * Only the exclusive lock of an owner refuses a shared lock, so a shared lock that this descriptor can take proves
 * that readers hold the file. The start then waits for those readers, at most `waitMs`, and asks again who holds it.
 * `owner`: another process holds the exclusive lock. `reader`: only shared locks held the file for the whole wait.
 */
async function lockExclusive(handle: FileHandle, waitMs: number): Promise<'taken' | 'owner' | 'reader'> {
  if (await flock(handle, ['--exclusive', '--nonblock'])) return 'taken'
  if (!await flock(handle, ['--shared', '--nonblock'])) return 'owner'
  if (await flock(handle, ['--exclusive', '--timeout', (waitMs / 1000).toFixed(3)])) return 'taken'
  return await flock(handle, ['--shared', '--nonblock']) ? 'reader' : 'owner'
}

/**
 * Take the claim lock for the life of this process. Null means that another process holds it.
 * A claim writes nothing: a process that then waits leaves no record, so its end proves nothing about a marker.
 * `predecessor` states that an owner recorded its generation on this inode before, and that it holds the lock no more.
 * `readerWaitMs` bounds the wait for readers of the lock file; readers that stay longer end the claim with `lock_busy`.
 */
export async function claimLifecycleOwner(file: string, readerWaitMs = 0): Promise<LifecycleOwner | null> {
  const path = lifecycleLockFile(file)
  const lock = (await openOwnerFile(path, true))!
  try {
    const held = await lockExclusive(lock.handle, readerWaitMs)
    if (held === 'owner') { await lock.handle.close(); return null }
    if (held === 'reader') throw new Error('companion_lifecycle_lock_busy')
    await requireSamePath(lock, path)
    const owner: LifecycleOwner = { predecessor: await readOwnerRecord(lock) !== null, serving: false, generation: null }
    ownerFiles.set(owner, lock)
    return owner
  } catch (error) { await lock.handle.close().catch(() => {}); throw error }
}

async function releaseOwner(owner: LifecycleOwner): Promise<void> {
  const lock = ownerFiles.get(owner)
  ownerFiles.delete(owner)
  await lock?.handle.close().catch(() => {})
}

/**
 * Establish the owner: the marker is safe, so clear the record of the ended owner, take the second lock, and then
 * record a new generation as the owner of both locks. A probe reports `live` only with both locks and a record,
 * and a reader compares the generation before and after its marker read.
 * A marker that a reader sees next to a live owner is thus a marker of that owner.
 */
export async function serveLifecycle(file: string, owner: LifecycleOwner, readerWaitMs = 0): Promise<void> {
  if (owner.serving) return
  const lock = ownerFiles.get(owner)
  if (!lock) throw new Error('companion_lifecycle_owner_unproven')
  const state = await readLifecycle(file)
  if (state !== null && state !== 'drained') throw new Error('tunnel_drain_unresolved')
  await requireSamePath(lock, lifecycleLockFile(file))
  // A record exists only for the owner of both locks. The record of the ended owner goes before the second lock comes:
  // a reader that still holds the bytes of that owner then finds no generation to match, and a start that waits at
  // the second lock, or ends there, leaves no record.
  // The clear acts on what the claim descriptor holds now, not on what the claim read: that read can be many polls old.
  // Only a valid record of this inode goes. Other bytes are no record: they stay, and the start holds with lock_invalid.
  if (await readOwnerRecord(lock) !== null) { await lock.handle.truncate(0); await lock.handle.sync() }
  const path = lifecycleLiveFile(file)
  const live = (await openOwnerFile(path, true))!
  try {
    const held = await lockExclusive(live.handle, readerWaitMs)
    if (held !== 'taken') throw new Error(held === 'owner' ? 'companion_lifecycle_owner_live' : 'companion_lifecycle_lock_busy')
    await requireSamePath(live, path)
    // The wait for the second lock can last. The claim must still be the lock of its path at the record write.
    await requireSamePath(lock, lifecycleLockFile(file))
    // The record write acts on what the claim descriptor holds now: the empty file that this start left before the wait.
    // Bytes that reached the file during the wait stay; the next check reads them as a record or holds.
    if ((await lock.handle.stat()).size !== 0) throw new Error('companion_lifecycle_lock_invalid')
    const generation = randomUUID()
    await writeOwnerRecord(lock, { schema: 'alloyium.companion.lifecycle-owner.v2', generation, device: lock.device, inode: lock.inode,
      pid: process.pid, pid_namespace: await pidNamespace() })
    owner.generation = generation
  } catch (error) { await live.handle.close().catch(() => {}); throw error }
  established.set(file, { claim: lock, live })
  owner.serving = true
}

async function liveHeld(file: string): Promise<boolean> {
  const path = lifecycleLiveFile(file)
  const live = await openOwnerFile(path, false)
  if (!live) return false
  try {
    const free = await flock(live.handle, ['--shared', '--nonblock'])
    await requireSamePath(live, path)
    return !free
  } finally { await live.handle.close() }
}

type OwnerView = { proof: OwnerProof; record: OwnerRecord | null }

/** The lock state and the record of one lock inode. The record is the last read. */
async function probeOwner(file: string): Promise<OwnerView> {
  const path = lifecycleLockFile(file)
  const lock = await openOwnerFile(path, false)
  if (!lock) return { proof: 'unproven', record: null }
  try {
    const free = await flock(lock.handle, ['--shared', '--nonblock'])
    await requireSamePath(lock, path)
    if (!free && !await liveHeld(file)) return { proof: 'unproven', record: null }
    const record = await readOwnerRecord(lock)
    return { proof: record === null ? 'unproven' : free ? 'gone' : 'live', record }
  } finally { await lock.handle.close() }
}

/**
 * Observe the owner of the other role. `gone`: an owner recorded its generation on this lock inode and holds the lock no more.
 * `live`: an established owner holds both locks. Every other case gives no proof.
 */
export async function probeLifecycleOwner(file: string): Promise<OwnerProof> {
  return (await probeOwner(file)).proof
}

async function generationHint(file: string): Promise<string | null> {
  const lock = await openOwnerFile(lifecycleLockFile(file), false)
  if (!lock) return null
  try { return (await readOwnerRecord(lock))?.generation ?? null }
  catch (error) { if (error instanceof Error && error.message === 'companion_lifecycle_lock_invalid') return 'invalid'; throw error }
  finally { await lock.handle.close() }
}

/**
 * One consistent view of a marker and its owner. The generation before the marker read must equal the generation
 * after the lock probes. An owner change between the two reads gives no proof for this poll.
 */
async function observeLifecycle(file: string): Promise<{ state: LifecycleState | null } & OwnerView> {
  const before = await generationHint(file)
  const state = await readLifecycle(file)
  const view = await probeOwner(file)
  return before === (view.record?.generation ?? null) ? { state, ...view } : { state, proof: 'unproven', record: null }
}

/** What the archive step needs to bound the evidence: the bounds now, a clock, the start of this wait, and the report line. */
export type EvidenceContext = { bounds: () => LifecycleEvidence | Promise<LifecycleEvidence>; now: () => number; elapsed: () => number; since?: number
  report: LifecycleReport; role: LifecycleRole }

/**
 * The time of a marker in a fixed form. The raw field can have a fraction of any length, so no file name and no
 * report line takes it as it is: the digits of date and time and three fraction digits make both.
 */
function markerTime(updatedAt: string): { stamp: string; text: string } {
  const match = /^(\d{4})-(\d{2})-(\d{2})T(\d{2}):(\d{2})(?::(\d{2})(?:\.(\d{1,3}))?)?/.exec(updatedAt)
  if (!match) throw new Error('companion_lifecycle_invalid')
  const [, year, month, day, hour, minute, second = '00', fraction = ''] = match, ms = fraction.padEnd(3, '0')
  return { stamp: `${year}${month}${day}T${hour}${minute}${second}${ms}Z`, text: `${year}-${month}-${day}T${hour}:${minute}:${second}.${ms}Z` }
}

/**
 * Keep the evidence inside its bounds before one more archive. Only the holder of the claim lock comes here.
 * Loose archive files fold into bundles, so a count of past recoveries holds no start and the number of files
 * stays small. Only the size holds: at `max_bytes` the start holds with archive_full. From `warn_bytes` the next archive
 * waits until `min_archive_interval_ms` passed since the last change of the evidence, and never longer than that
 * interval from the start of this wait: a system time that steps back makes no longer wait.
 */
async function boundEvidence(file: string, claim: OwnerFile, context: EvidenceContext): Promise<void> {
  const directory = dirname(file), prefix = lifecycleStalePrefix(file), bounds = await context.bounds()
  await requireSamePath(claim, lifecycleLockFile(file))
  await recoverEvidence(directory, prefix)
  let usage = await evidenceUsage(directory, prefix)
  const loose = (): string[] => usage.entries.filter(entry => entry.kind === 'archive').map(entry => entry.name)
  // A failed fold keeps evidence bytes in loose files or a synced bundle. Its report names the error; the size bound still applies.
  const fold = async (names: string[]): Promise<boolean> => {
    let files = 0
    try {
      const folded = await foldEvidence(directory, prefix, names, MARKER_MAX_BYTES, bounds.fold_at_files)
      if (folded) { files = folded.files; context.report({ event: 'companion_lifecycle_folded', role: context.role, ...folded }) }
    } catch (error) {
      const errno = errnoName(error)
      context.report({ event: 'companion_lifecycle_fold_failed', role: context.role, ...(errno ? { errno } : {}), runbook: LIFECYCLE_RUNBOOK })
    }
    usage = await evidenceUsage(directory, prefix)
    return files > 0
  }
  // Oldest names first, one bundle for each `fold_at_files` files that a fold can take.
  while (loose().length >= bounds.fold_at_files && await fold(loose())) { /* next batch */ }
  if (usage.used_bytes >= bounds.max_bytes) {
    context.report(evidenceEvent(context.role, usage, bounds))
    throw new Error('companion_lifecycle_archive_full')
  }
  if (usage.used_bytes >= bounds.warn_bytes) context.report(evidenceEvent(context.role, usage, bounds))
  if (usage.used_bytes >= bounds.warn_bytes && usage.last_change_ms !== null) {
    const now = context.now(), elapsed = context.elapsed(), interval = bounds.min_archive_interval_ms
    context.since ??= elapsed
    if (now - usage.last_change_ms < interval && elapsed - context.since < interval) throw new Error('companion_lifecycle_archive_rate')
  }
}

const evidenceEvent = (role: LifecycleRole, usage: EvidenceUsage, bounds: LifecycleEvidence): LifecycleEvent => ({ event: 'companion_lifecycle_evidence', role,
  state: evidenceState(usage.used_bytes, bounds) === 'full' ? 'full' : 'warning', used_bytes: usage.used_bytes, warn_bytes: bounds.warn_bytes,
  max_bytes: bounds.max_bytes, runbook: LIFECYCLE_RUNBOOK })

/** The bytes of an opened marker as they are now, or null when they cannot be read within the marker limit. */
const markerBytesNow = (marker: secretFile.OpenedSecretFile): Promise<Buffer | null> =>
  secretFile.readTunnelSecretHandle(marker.handle, MARKER_MAX_BYTES).catch(() => null)

/**
 * Keep the stale marker under its own name. Each step acts on the object that it checked, at the moment of the act:
 * the claim must be the lock of this path, with a valid record, at the moment the marker leaves its path; `rename`
 * then takes the inode that the path names; the taken inode must be the one that this start read, with the bytes that
 * it read; `link` gives the final name and never replaces a file. No step removes bytes that no archive holds.
 */
async function archiveStale(file: string, claim: OwnerFile, marker: secretFile.OpenedSecretFile, stamp: string, context: EvidenceContext): Promise<string> {
  const directory = dirname(file), prefix = lifecycleStalePrefix(file)
  await boundEvidence(file, claim, context)
  // The name has a fixed length: the stale prefix, the 19 characters of the time, and 16 characters of the hash.
  const pending = `${prefix}pending.${randomUUID()}`, final = `${prefix}${stamp}.${sha256(marker.bytes).slice(0, 16)}`
  await safePath(`${directory}/${final}`)
  await requireSamePath(claim, lifecycleLockFile(file))
  // The proof is the record that the claim descriptor holds at this moment, not the record that the claim read.
  // Other bytes there end the step with lock_invalid. An empty file means that this start cleared the record of the
  // ended owner before: a marker that appears after that has no owner on record, so it stays.
  if (await readOwnerRecord(claim) === null) throw new Error('companion_lifecycle_owner_unproven')
  // A marker that left its path before this rename was changed by another writer: the next poll reads the path again.
  await withReasons({ ...DIRECTORY_WRITE_ERRORS, ENOENT: 'companion_lifecycle_marker_changed' }, () => rename(file, `${directory}/${pending}`))
  const taken = await lstat(`${directory}/${pending}`, { bigint: true })
  // The taken file must be the file that this start read, with the bytes that it read. A write into the same file
  // changes no inode number, so read the bytes again now, through the marker descriptor.
  const same = taken.dev === marker.device && taken.ino === marker.inode && (await markerBytesNow(marker))?.equals(marker.bytes) === true
  if (!same) {
    // Another writer replaced or rewrote the marker after this start read it. Put that file back unless a newer marker exists.
    // The bytes stay in each case; the next poll reads the marker that the path names then.
    try { await link(`${directory}/${pending}`, file); await unlink(`${directory}/${pending}`) }
    catch (error: any) { if (error.code !== 'EEXIST') throw error }
    throw new Error('companion_lifecycle_marker_changed')
  }
  let name = final
  try { await link(`${directory}/${pending}`, `${directory}/${final}`) }
  catch (error: any) {
    if (error.code !== 'EEXIST') throw error
    // The final name is taken. Equal bytes are kept there already. Other bytes keep the pending name as their archive.
    const kept = await secretFile.openTunnelSecretFile(`${directory}/${final}`, MARKER_MAX_BYTES)
      .then(async opened => { try { return opened.bytes } finally { await opened.handle.close() } }, () => null)
    // The pending name goes only when the final name holds the bytes that the taken file holds at this moment.
    const current = await markerBytesNow(marker)
    if (kept === null || current === null || !kept.equals(current)) name = pending
  }
  if (name === final) await unlink(`${directory}/${pending}`)
  await syncDirectory(directory)
  return name
}

/** Move aside the marker of an ended owner. Only the holder of the claim lock can do this. Without proof the marker stays. */
export async function reconcileLifecycle(file: string, owner: LifecycleOwner, treeBound: boolean, context?: EvidenceContext): Promise<{ state: LifecycleState; updated_at: string; archive: string } | null> {
  const claim = ownerFiles.get(owner)
  if (!claim) throw new Error('companion_lifecycle_owner_unproven')
  await lifecyclePath(file, 'companion_lifecycle_invalid')
  let marker: secretFile.OpenedSecretFile
  try { marker = await secretFile.openTunnelSecretFile(file, MARKER_MAX_BYTES) }
  catch (error) { const failure = markerOpenFailure(error); if (failure) throw failure; return null }
  try {
    const parsed = parseMarker(marker.bytes.toString('utf8').trim())
    if (parsed.state === 'drained') return null
    if (!owner.predecessor || !treeBound) throw new Error('companion_lifecycle_owner_unproven')
    const time = markerTime(parsed.updated_at)
    const evidence = context ?? { bounds: () => lifecycleEvidence(), now: Date.now, elapsed: () => performance.now(), report: () => {}, role: 'core' as const }
    return { state: parsed.state, updated_at: time.text, archive: await archiveStale(file, claim, marker, time.stamp, evidence) }
  } finally { await marker.handle.close() }
}

/**
 * Hold a start inside the process until the check passes. One report for each distinct reason; no exit.
 * The check gets `left`, the rest of the poll interval in milliseconds.
 */
export async function waitForLifecycle(role: LifecycleRole, check: (left: () => number) => Promise<string | null>, wait: LifecycleWait): Promise<boolean> {
  lifecycleBounds(wait.poll_ms)
  const sleep = wait.sleep ?? ((ms: number) => Bun.sleep(ms)), now = wait.now ?? Date.now
  const reported = new Set<string>()
  while (true) {
    if (wait.stopped?.()) throw new Error('companion_lifecycle_wait_stopped')
    // One poll interval holds the check and the sleep. A check that waits takes its time from this interval,
    // so the stop test above runs one time in each interval. The rest is never more than one interval: a system
    // time that steps back, as after a boot, makes no longer wait.
    const began = now(), left = () => Math.min(wait.poll_ms, Math.max(0, wait.poll_ms - (now() - began)))
    let reason: string | null, errno: string | undefined
    try { reason = await check(left) }
    // An error without a lifecycle reason is reported with the name of its system error, so the runbook row is the right one.
    catch (error) { reason = serviceFailureCode(error, 'companion_lifecycle_check_failed'); errno = errnoName(error) }
    if (reason === null) {
      if (reported.size > 0) wait.report({ event: 'companion_lifecycle_resumed', role })
      return reported.size > 0
    }
    if (!reported.has(reason)) {
      reported.add(reason)
      wait.report({ event: 'companion_lifecycle_degraded', role, reason, ...(errno ? { errno } : {}), runbook: LIFECYCLE_RUNBOOK })
    }
    await sleep(left())
  }
}

/**
 * Become the single owner of a marker. A marker whose owner ended is stale by proof and moves aside.
 * `treeBound` states that the end of the prior owner also ended every process that held its admitted work.
 */
export async function ownLifecycle(role: LifecycleRole, file: string, treeBound: boolean, wait: LifecycleWait): Promise<boolean> {
  let owner: LifecycleOwner | null = null
  const now = wait.now ?? Date.now, bounds = wait.evidence ?? (() => lifecycleEvidence())
  // One line for each evidence state of this start, not one for each poll.
  const told = new Set<string>()
  const report: LifecycleReport = event => {
    const key = event.event === 'companion_lifecycle_evidence' ? `${event.event}:${event.state}` : event.event === 'companion_lifecycle_fold_failed' || event.event === 'companion_lifecycle_evidence_failed' ? event.event : null
    if (key === null || !told.has(key)) wait.report(event)
    if (key !== null) told.add(key)
  }
  // The warning line uses the bounds that the archive step read in this start, when it read them.
  let read: LifecycleEvidence | undefined
  const context: EvidenceContext = { bounds: async () => (read = await bounds()), now, elapsed: wait.now ?? (() => performance.now()), report, role }
  let noted = false
  return waitForLifecycle(role, async left => {
    // A wait for readers of a lock file takes at most the rest of this poll interval.
    read = lifecycleEvidence(await bounds())
    owner ??= await claimLifecycleOwner(file, left())
    if (!owner) return 'companion_lifecycle_owner_live'
    try {
      await requireSamePath(ownerFiles.get(owner)!, lifecycleLockFile(file))
      const stale = await reconcileLifecycle(file, owner, treeBound, context)
      if (stale) wait.report({ event: 'companion_lifecycle_reconciled', role, ...stale })
      if (!noted) noted = await noteEvidence(file, context, read)
      await serveLifecycle(file, owner, left())
    } catch (error) {
      // The claim is a lock on an inode that the path names no more. Release it; the next poll claims the file at the path.
      if (error instanceof Error && error.message === 'companion_lifecycle_lock_replaced') { await releaseOwner(owner); owner = null }
      throw error
    }
    return null
  }, wait)
}

/**
 * Report the evidence size of this start one time when it is at or above `warn_bytes`. The report holds nothing:
 * a start that cannot list its directory still serves. True when the size was read.
 */
async function noteEvidence(file: string, context: EvidenceContext, read?: LifecycleEvidence): Promise<boolean> {
  try {
    await recoverEvidence(dirname(file), lifecycleStalePrefix(file))
    const bounds = read ?? await context.bounds(), usage = await evidenceUsage(dirname(file), lifecycleStalePrefix(file))
    if (evidenceState(usage.used_bytes, bounds) !== 'ok') context.report(evidenceEvent(context.role, usage, bounds))
    return true
  } catch (error) {
    const errno = errnoName(error)
    context.report({ event: 'companion_lifecycle_evidence_failed', role: context.role, ...(errno ? { errno } : {}), runbook: LIFECYCLE_RUNBOOK })
    return false
  }
}

const settled = (state: LifecycleState | null): boolean => state === null || state === 'drained'

/** The other role is settled when its marker is safe or its owner provably ended. */
export async function ownerUnsettled(file: string): Promise<'companion_lifecycle_peer_live' | 'companion_lifecycle_peer_unproven' | null> {
  if (settled(await readLifecycle(file))) return null
  const view = await observeLifecycle(file)
  if (settled(view.state) || view.proof === 'gone') return null
  return view.proof === 'live' ? 'companion_lifecycle_peer_live' : 'companion_lifecycle_peer_unproven'
}

/** A role serves when one established live owner wrote the `running` marker that this call read. */
export async function ownerServing(file: string): Promise<boolean> {
  if (await readLifecycle(file) !== 'running') return false
  const view = await observeLifecycle(file)
  return view.state === 'running' && view.proof === 'live'
}

/** Readiness of one process: the serving owner is process `pid` of the PID namespace of the caller. */
export async function ownerServingAs(file: string, pid: number): Promise<boolean> {
  const view = await observeLifecycle(file)
  return view.state === 'running' && view.proof === 'live' && view.record?.pid === pid && view.record.pid_namespace === await pidNamespace()
}
