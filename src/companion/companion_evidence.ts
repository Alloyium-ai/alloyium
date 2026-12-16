import { randomUUID } from 'node:crypto'
import { constants } from 'node:fs'
import { link, lstat, open, readdir, unlink } from 'node:fs/promises'
import { syncDirectory } from './companion_package.ts'
import * as secretFile from './tunnel_secret_file.ts'
import { sha256 } from './tunnel_policy.ts'

export { lifecycleEvidenceSchema, lifecycleEvidence, type LifecycleEvidence } from './companion_evidence_config.ts'

export type EvidenceEntry = { name: string; bytes: number; changed_ms: number; kind: 'archive' | 'bundle' | 'fold' }
export type EvidenceUsage = { entries: EvidenceEntry[]; used_bytes: number; last_change_ms: number | null }
export type EvidenceState = 'ok' | 'warning' | 'full'

const EVIDENCE_SCHEMA = 'alloyium.companion.lifecycle-evidence.v1'
export const evidenceBundlePrefix = (prefix: string): string => `${prefix}bundle.`
const foldStagePrefix = (prefix: string): string => `${prefix}fold.`

/**
 * The evidence of one marker: each regular file in the marker directory whose name starts with the stale prefix.
 * The size is the sum of distinct inode sizes. `last_change_ms` is the newest inode change time: a rename or a link of
 * an archive sets it, and no user call can set it back.
 */
export async function evidenceUsage(directory: string, prefix: string): Promise<EvidenceUsage> {
  const entries: EvidenceEntry[] = [], seen = new Set<string>()
  for (const name of (await readdir(directory)).filter(entry => entry.startsWith(prefix)).sort()) {
    const info = await lstat(`${directory}/${name}`, { bigint: true }).catch((error: any) => { if (error.code === 'ENOENT') return null; throw error })
    if (!info?.isFile()) continue
    const identity = `${info.dev}:${info.ino}`
    if (seen.has(identity)) continue
    seen.add(identity)
    const kind = name.startsWith(evidenceBundlePrefix(prefix)) ? 'bundle' : name.startsWith(foldStagePrefix(prefix)) ? 'fold' : 'archive'
    entries.push({ name, bytes: Number(info.size), changed_ms: Number(info.ctimeMs), kind })
  }
  let used = 0, last: number | null = null
  for (const entry of entries) {
    used += entry.bytes
    if (!Number.isSafeInteger(entry.bytes) || entry.bytes < 0 || !Number.isSafeInteger(used)) throw new Error('companion_lifecycle_evidence_bounds')
    last = last === null ? entry.changed_ms : Math.max(last, entry.changed_ms)
  }
  return { entries, used_bytes: used, last_change_ms: last }
}

export const evidenceState = (usedBytes: number, bounds: { warn_bytes: number; max_bytes: number }): EvidenceState =>
  usedBytes >= bounds.max_bytes ? 'full' : usedBytes >= bounds.warn_bytes ? 'warning' : 'ok'

type Source = { name: string; opened: secretFile.OpenedSecretFile }

/** One bundle: a header line, then for each folded file one line with its name, hash and size, its exact bytes, and a line end. */
function bundleBytes(sources: Source[]): Buffer {
  const parts = [Buffer.from(`${JSON.stringify({ schema: EVIDENCE_SCHEMA, entries: sources.length })}\n`)]
  for (const { name, opened } of sources) {
    parts.push(Buffer.from(`${JSON.stringify({ name, sha256: sha256(opened.bytes), bytes: opened.bytes.length })}\n`), opened.bytes, Buffer.from('\n'))
  }
  return Buffer.concat(parts)
}

/** A missing or unsuitable source stays loose. System failures must reach the fold report. */
function unsuitable(error: unknown): null {
  const code = error && typeof error === 'object' && 'code' in error ? error.code : undefined
  if (code === 'ENOENT' || code === 'EACCES' || code === 'ELOOP'
    || error instanceof Error && ['tunnel_secret_permissions', 'tunnel_secret_size'].includes(error.message)) return null
  throw error
}

/** True when the private regular file at the path holds exactly these bytes now. */
async function holds(path: string, bytes: Buffer): Promise<boolean> {
  const opened = await secretFile.openTunnelSecretFile(path, bytes.length).catch(unsuitable)
  if (!opened) return false
  try { return opened.bytes.equals(bytes) } finally { await opened.handle.close() }
}

/**
 * Fold loose archive files into one bundle that holds their names and their exact bytes. Only the holder of the
 * claim lock calls this, so one process folds at a time. No step writes into an existing file:
 * the bundle is a new file under a new name; `link` gives it the final name, which is the hash of its bytes, and
 * replaces nothing; a loose file goes only after the bundle is synced and read back, and only while the path still
 * names the file that this step read, with the bytes that the bundle holds. A file that is no private regular file
 * within `maxFileBytes` stays as it is, and the fold takes the next name in its place: at most `limit` files go
 * into one bundle. Returns the bundle name and the count of removed files, or null when fewer than two files can be folded.
 */
export async function foldEvidence(directory: string, prefix: string, names: string[], maxFileBytes: number, limit: number): Promise<{ bundle: string; files: number } | null> {
  const sources: Source[] = []
  try {
    for (const name of names) {
      if (sources.length >= limit) break
      const opened = await secretFile.openTunnelSecretFile(`${directory}/${name}`, maxFileBytes).catch(unsuitable)
      if (opened) sources.push({ name, opened })
    }
    if (sources.length < 2) return null
    const bytes = bundleBytes(sources), bundle = await publishBundle(directory, prefix, bytes)
    const files = await removeSources(directory, `${directory}/${bundle}`, bytes, sources, maxFileBytes)
    await syncDirectory(directory)
    return { bundle, files }
  } finally { for (const { opened } of sources) await opened.handle.close().catch(() => {}) }
}

export type EvidenceHealth = { event: 'companion_lifecycle_health'; role: 'core' | 'client'; evidence: EvidenceState
  used_bytes: number; warn_bytes: number; max_bytes: number }

/** The evidence state of one role for a health command: one line of numbers, without content of a marker. */
export async function evidenceHealth(role: 'core' | 'client', directory: string, prefix: string, warnBytes: number, maxBytes: number): Promise<EvidenceHealth> {
  for (const value of [warnBytes, maxBytes]) if (!Number.isSafeInteger(value) || value <= 0) throw new Error('companion_health_bounds')
  if (warnBytes >= maxBytes) throw new Error('companion_health_bounds')
  const used = (await evidenceUsage(directory, prefix)).used_bytes
  return { event: 'companion_lifecycle_health', role, evidence: evidenceState(used, { warn_bytes: warnBytes, max_bytes: maxBytes }),
    used_bytes: used, warn_bytes: warnBytes, max_bytes: maxBytes }
}

/** Preserve an interrupted stage under its content hash. Claim holder only. */
export async function recoverEvidence(directory: string, prefix: string): Promise<void> {
  // v1 format bounds: 1024 source files, each with at most 4096 bytes and escaped metadata.
  const maxStageBytes = 128 + 1024 * (4096 + 1800)
  for (const name of (await readdir(directory)).filter(name => name.startsWith(foldStagePrefix(prefix))).sort()) {
    const path = `${directory}/${name}`
    const opened = await secretFile.openTunnelSecretFile(path, maxStageBytes).catch(unsuitable)
    if (!opened) continue
    try {
      // A partial write is opaque evidence. A one-entry bundle preserves its exact bytes.
      const bytes = completeBundle(opened.bytes) ? opened.bytes : bundleBytes([{ name, opened }])
      const bundle = `${directory}/${await publishBundle(directory, prefix, bytes)}`
      await removeSources(directory, bundle, bytes, [{ name, opened }], maxStageBytes)
      await syncDirectory(directory)
    } finally { await opened.handle.close() }
  }
}

/** Check the v1 framing and hashes before giving interrupted bytes a bundle name. */
function completeBundle(bytes: Buffer): boolean {
  try {
    let at = bytes.indexOf(10)
    const head = JSON.parse(bytes.subarray(0, at).toString('utf8'))
    if (at < 0 || head.schema !== EVIDENCE_SCHEMA || !Number.isInteger(head.entries) || head.entries < 1 || head.entries > 1024) return false
    at++
    for (let index = 0; index < head.entries; index++) {
      const end = bytes.indexOf(10, at)
      if (end < at) return false
      const entry = JSON.parse(bytes.subarray(at, end).toString('utf8'))
      if (typeof entry.name !== 'string' || !Number.isSafeInteger(entry.bytes) || entry.bytes < 0 || entry.bytes > 4096) return false
      const body = bytes.subarray(end + 1, end + 1 + entry.bytes)
      if (body.length !== entry.bytes || sha256(body) !== entry.sha256 || bytes[end + 1 + entry.bytes] !== 10) return false
      at = end + 2 + entry.bytes
    }
    return at === bytes.length
  } catch { return false }
}

/** Remove only the same source bytes and inode, while the bundle still holds their saved bytes. */
async function removeSources(directory: string, bundle: string, bytes: Buffer, sources: Source[], maxFileBytes: number): Promise<number> {
  let files = 0
  for (const { name, opened } of sources) {
      const path = `${directory}/${name}`, now = await lstat(path, { bigint: true }).catch((error: any) => { if (error.code === 'ENOENT') return null; throw error })
      if (now?.dev !== opened.device || now.ino !== opened.inode) continue
      const current = await secretFile.readTunnelSecretHandle(opened.handle, maxFileBytes).catch(unsuitable)
      if (!current?.equals(opened.bytes)) continue
      // Re-check the bundle at each deletion. A changed bundle gives no permission to remove a source.
      if (!await holds(bundle, bytes)) throw new Error('companion_lifecycle_evidence_unverified')
      await unlink(path); files++
    }
  return files
}

/** Publish complete bytes through a synced stage and an atomic link. Never write into a final bundle. */
async function publishBundle(directory: string, prefix: string, bytes: Buffer): Promise<string> {
  const bundle = `${evidenceBundlePrefix(prefix)}${sha256(bytes)}`
  const stage = `${directory}/${foldStagePrefix(prefix)}${randomUUID()}`
  const handle = await open(stage, constants.O_WRONLY | constants.O_CREAT | constants.O_EXCL | constants.O_NOFOLLOW, 0o600)
  try {
    try { await handle.writeFile(bytes); await handle.sync() } finally { await handle.close() }
    await link(stage, `${directory}/${bundle}`).catch((error: any) => { if (error.code !== 'EEXIST') throw error })
    await syncDirectory(directory)
    if (!await holds(`${directory}/${bundle}`, bytes)) throw new Error('companion_lifecycle_evidence_unverified')
  } finally { await unlink(stage).catch(() => {}) }
  await syncDirectory(directory)
  return bundle
}
