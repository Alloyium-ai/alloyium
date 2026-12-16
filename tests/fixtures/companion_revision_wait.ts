import { watch, type FSWatcher } from 'node:fs'
import { readFile } from 'node:fs/promises'
import { dirname } from 'node:path'
import { tunnelShimSettingsSchema } from '../../src/companion/tunnel_shim_config.ts'
import { fixtureAppliedRevision } from './companion_rpc_evidence.ts'

export interface RevisionWaitClock {
  now(): number
  setTimeout(callback: () => void, ms: number): ReturnType<typeof setTimeout>
  clearTimeout(timer: ReturnType<typeof setTimeout>): void
}

/** Wait for the bridge's atomic capsule replacement within its configured lease. */
export async function waitForFixtureRevision(file: string, expected: number | null, leaseMs: number, code: string, pollMs: number, onRead?: (raw: string) => void, options: { signal?: AbortSignal, clock?: RevisionWaitClock } = {}): Promise<void> {
  // Reuse the shim schema's JavaScript timer representation bound.
  const timerSchema = tunnelShimSettingsSchema.shape.lease_ms
  if (!timerSchema.safeParse(leaseMs).success || !timerSchema.safeParse(pollMs).success || pollMs > leaseMs
    || expected !== null && (!Number.isSafeInteger(expected) || expected < 1)) throw new Error('fixture_revision_wait_invalid')
  const clock = options.clock ?? { now: Date.now, setTimeout, clearTimeout }
  if (options.signal?.aborted) throw new Error('fixture_revision_wait_aborted')
  let abort = () => {}
  let notify = () => {}, stopped = false
  let watcher: FSWatcher
  // Watch the directory: the bridge replaces the inode with an atomic rename.
  try { watcher = watch(dirname(file), () => notify()) }
  catch { throw new Error('fixture_capsule_watch_failed') }
  let timer: ReturnType<typeof setTimeout>, poll: ReturnType<typeof setTimeout>
  const failed = new Promise<never>((_resolve, reject) => {
    abort = () => reject(new Error('fixture_revision_wait_aborted'))
    options.signal?.addEventListener('abort', abort, { once: true })
    watcher.on('error', () => reject(new Error('fixture_capsule_watch_failed')))
    timer = clock.setTimeout(() => reject(new Error(code)), leaseMs)
  })
  const applied = async () => {
    while (!stopped) {
      // Arm before reading. A replacement during the read must trigger another check.
      const changed = new Promise<void>(resolve => {
        notify = () => { clock.clearTimeout(poll); resolve() }
        // Bun can omit the final rename event; the signed poll bounds the next read.
        poll = clock.setTimeout(notify, pollMs)
      })
      let raw: string
      try { raw = await readFile(file, 'utf8') }
      catch (error: any) {
        if (error?.code !== 'ENOENT') throw new Error('fixture_capsule_read_failed')
        raw = ''
      }
      if (stopped) return
      onRead?.(raw)
      if (fixtureAppliedRevision(raw, clock.now()) === expected) return
      await changed
    }
  }
  try { await Promise.race([applied(), failed]) }
  finally {
    stopped = true
    notify()
    clock.clearTimeout(poll!)
    clock.clearTimeout(timer!)
    options.signal?.removeEventListener('abort', abort)
    watcher.close()
  }
}
