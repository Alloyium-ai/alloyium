import { Database } from 'bun:sqlite'
import { chmodSync, copyFileSync, existsSync, lstatSync, mkdirSync, renameSync, rmSync, writeFileSync } from 'node:fs'
import { dirname } from 'node:path'
import { AciArchiveStore } from '../agents/aci_archive.ts'
import { PortalEventStore } from './portal_event_store.ts'
import { PortalSendOutboxStore } from './portal_send_outbox.ts'
import type { PublicLocalStack } from '../runtime/public_local_stack.ts'

export type PublicPortalData = NonNullable<PublicLocalStack['targets']['full-codex']['services'][string]['portalData']>
// These slots identify the persisted portal formats, rather than operational defaults.
const dataSlots = ['store', 'archive', 'events', 'outbox'] as const

/** Reject symlink redirection and provision private, writable portal data parents. */
function preparePath(path: string): void {
  let ancestor = path
  for (;;) {
    if (lstatSync(ancestor, { throwIfNoEntry: false })?.isSymbolicLink()) throw new Error('public_local_portal_symlink_refused')
    const parent = dirname(ancestor)
    if (parent === ancestor) break
    ancestor = parent
  }
  mkdirSync(dirname(path), { recursive: true, mode: 0o700 })
  const file = lstatSync(path, { throwIfNoEntry: false })
  if (file && (!file.isFile() || file.uid !== process.getuid?.())) throw new Error('public_local_portal_file_required')
}

/** Own public storage and relocate consistent snapshots only between accepted requests. */
export class PublicPortalStorage {
  paths: PublicPortalData
  archive!: AciArchiveStore
  events!: PortalEventStore
  outbox!: PortalSendOutboxStore

  constructor(paths: PublicPortalData) {
    this.paths = paths
    try {
      for (const slot of dataSlots) preparePath(paths[slot])
      if (!existsSync(paths.store)) writeFileSync(paths.store, '', { mode: 0o600 })
      this.archive = new AciArchiveStore(paths.archive)
      this.events = new PortalEventStore(paths.events)
      this.outbox = new PortalSendOutboxStore(paths.outbox)
      for (const slot of dataSlots) chmodSync(paths[slot], 0o600)
    } catch (error) { this.close(); throw error }
  }

  /** Keep every outstanding send and undelivered terminal reply on its current store. */
  isIdle(): boolean {
    return !this.outbox.db.query(`SELECT 1 FROM portal_send_outbox
      WHERE status IN ('queued', 'publishing') OR pending_reply_id IS NOT NULL
        OR (status = 'published' AND json_extract(payload_json, '$.reply_tracking') = 1 AND reply_id IS NULL)
      LIMIT 1`).get()
  }

  /** Copy current history on revision and rollback; a failed staging leaves live handles intact. */
  refresh(next: PublicPortalData, idle: boolean): boolean {
    const changed = dataSlots.filter(slot => next[slot] !== this.paths[slot])
    if (!changed.length) { this.paths = next; return false }
    if (!idle || !this.isIdle()) { this.paths.refreshMs = next.refreshMs; return false }
    if (changed.some(slot => dataSlots.some(other => other !== slot && next[slot] === this.paths[other]))) {
      throw new Error('public_local_portal_path_reuse_refused')
    }
    const staged = new Map<typeof dataSlots[number], string>()
    let replacement: PublicPortalStorage | undefined
    try {
      for (const slot of changed) {
        preparePath(next[slot])
        // The unique suffix is a temporary-file format, never a configured data location.
        const temporary = `${next[slot]}.${crypto.randomUUID()}.staging`
        staged.set(slot, temporary)
        if (slot === 'store') copyFileSync(this.paths.store, temporary)
        else this[slot].db.query('VACUUM INTO ?').run(temporary)
        chmodSync(temporary, 0o600)
      }
      for (const [slot, temporary] of staged) {
        // A rollback destination can retain WAL state after an earlier process exited.
        if (slot !== 'store' && existsSync(next[slot])) {
          const destination = new Database(next[slot])
          try { destination.exec('PRAGMA wal_checkpoint(TRUNCATE)') }
          finally { destination.close() }
        }
        renameSync(temporary, next[slot])
      }
      replacement = new PublicPortalStorage(next)
      this.close()
      this.paths = replacement.paths
      this.archive = replacement.archive
      this.events = replacement.events
      this.outbox = replacement.outbox
      return true
    } catch (error) { replacement?.close(); throw error }
    finally { for (const path of staged.values()) rmSync(path, { force: true }) }
  }

  /** Close all owned SQLite handles, including a partially initialized bundle. */
  close(): void {
    this.archive?.close()
    this.events?.close()
    this.outbox?.close()
  }
}
