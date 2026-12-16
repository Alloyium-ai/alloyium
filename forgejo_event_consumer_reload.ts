/**
 * Settings reload of the Forgejo event consumer: event driven, and adopted only after the bus
 * holds the new consumer values.
 *
 * Triggers (no timer, no poll):
 * - A change in the directory of the settings file (`fs.watch`). The kubelet updates a ConfigMap
 *   volume by an atomic swap of the `..data` link in that directory, which raises an event there.
 *   The watch is on the directory, not the file, because the swap replaces the file's target.
 * - SIGHUP, for a config-reloader or an operator.
 *
 * Apply: a valid new revision whose durable consumer values (ack wait, maximum deliveries,
 * maximum ack pending) differ is first applied to JetStream; only a successful reconcile adopts it.
 * A failed reconcile keeps the revision in force and the candidate pending; `retryPending` (called
 * at the start of each fetch round of the consumer loop) tries it again, until the reconcile
 * succeeds or a later change notice reads another text. So the maximum deliveries
 * the handler uses always equals the value the durable consumer has. A revision that changes a
 * restart field asks the process to stop cleanly.
 */
import { watch as fsWatch } from 'node:fs'
import { dirname } from 'node:path'
import type { ConsumerSettings, Refresh, SettingsFile } from './forgejo_event_consumer_config.ts'
import type { LogFn } from './forgejo_event_consumer_handler.ts'

type Candidate = Extract<Refresh, { kind: 'candidate' }>

/** The seams of the reloader. */
export type ReloadDeps = {
  settings: SettingsFile
  /** Apply the consumer values of a revision to JetStream; returns the result word. */
  reconcile: (settings: ConsumerSettings) => Promise<string>
  log: LogFn
  /** Ask the process to stop cleanly (a restart field changed). */
  stop: () => void
}

/** True when two revisions ask for different durable consumer values. */
export function consumerValuesDiffer(a: ConsumerSettings, b: ConsumerSettings): boolean {
  return JSON.stringify(a.consumer) !== JSON.stringify(b.consumer)
}

/** Reads, applies and adopts settings revisions, one at a time. */
export class SettingsReloader {
  private pending: Candidate | null = null
  private chain: Promise<void> = Promise.resolve()

  constructor(private readonly deps: ReloadDeps) {}

  /** True while a candidate waits for a successful reconcile. */
  get hasPending(): boolean {
    return this.pending !== null
  }

  /** A change notice (watch event or SIGHUP): read the file and apply a new revision. */
  notify(): Promise<void> {
    return this.enqueue(() => this.reload())
  }

  /** Try the pending candidate again; nothing happens when none waits. */
  retryPending(): Promise<void> {
    return this.pending === null ? Promise.resolve() : this.enqueue(() => this.apply())
  }

  private enqueue(step: () => Promise<void>): Promise<void> {
    this.chain = this.chain.then(step, step)
    return this.chain
  }

  private async reload(): Promise<void> {
    const refresh = this.deps.settings.read()
    // A pending candidate is a revision the file held; once the file holds another text, it is void.
    this.pending = null
    if (refresh.kind === 'unchanged') return
    if (refresh.kind === 'rejected') {
      this.deps.log('warn', 'settings_rejected', { revision: refresh.revision, errors: refresh.errors })
      return
    }
    if (refresh.kind === 'restart_required') {
      this.deps.log('warn', 'settings_restart_required', { revision: refresh.revision, fields: refresh.fields, detail: 'stopping; the restarted process reads these fields' })
      this.deps.stop()
      return
    }
    this.pending = refresh
    await this.apply()
  }

  private async apply(): Promise<void> {
    const candidate = this.pending
    if (candidate === null) return
    let reconcile = 'not_needed'
    if (consumerValuesDiffer(candidate.settings, this.deps.settings.current)) {
      try {
        reconcile = await this.deps.reconcile(candidate.settings)
      } catch (err) {
        this.deps.log('warn', 'settings_reconcile_failed', {
          revision: candidate.revision, in_force: this.deps.settings.revision, error: String((err as Error)?.message ?? err),
        })
        return
      }
    }
    this.deps.settings.adopt(candidate)
    this.pending = null
    this.deps.log('info', 'settings_adopted', { revision: candidate.revision, reconcile })
  }
}

/** The part of a `node:fs` watcher that this module uses. */
export type Watcher = { close(): void, on(event: 'error', listener: (err: Error) => void): unknown }
/** The watch function shape of `node:fs` that this module uses. */
export type WatchFn = (path: string, listener: () => void) => Watcher

/**
 * Watch the directory of the settings file and call `onChange` on each event in it.
 *
 * Args:
 *   settingsPath: The settings file; its directory is watched.
 *   onChange: Called on each event in the directory.
 *   onError: Called when the watch fails (the watch then sees no more changes; the caller stops
 *     the process so that the restarted process watches again).
 *   watch: The watch function (`fs.watch` in production).
 *
 * Returns:
 *   A handle whose `close` ends the watch.
 */
export function watchSettings(
  settingsPath: string,
  onChange: () => void,
  onError: (err: Error) => void,
  watch: WatchFn = (path, listener) => fsWatch(path, listener),
): { close: () => void } {
  const watcher = watch(dirname(settingsPath), () => onChange())
  watcher.on('error', (err) => onError(err))
  return { close: () => watcher.close() }
}
