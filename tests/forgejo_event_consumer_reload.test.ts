import { describe, expect, test } from 'bun:test'
import { mkdirSync, mkdtempSync, readFileSync, renameSync, rmSync, symlinkSync, writeFileSync } from 'node:fs'
import { tmpdir } from 'node:os'
import { join } from 'node:path'
import { SettingsFile, type ConsumerSettings } from '../src/forgejo/forgejo_event_consumer_config.ts'
import { consumerValuesDiffer, SettingsReloader, watchSettings } from '../src/forgejo/forgejo_event_consumer_reload.ts'

const ROOT = join(import.meta.dir, '..')
const DEV_TEXT = readFileSync(join(ROOT, 'tests/fixtures/forgejo_event_consumer_settings.json'), 'utf8')
const dev = (): Record<string, any> => JSON.parse(DEV_TEXT)
const withConsumer = (consumer: Record<string, number>): string => JSON.stringify({ ...dev(), consumer: { ...dev().consumer, ...consumer } })

function harness(reconcile: (s: ConsumerSettings) => Promise<string> = async () => 'updated') {
  const box = { text: DEV_TEXT }
  const settings = new SettingsFile('/settings.json', () => box.text)
  const events: Array<{ level: string, event: string, fields?: Record<string, unknown> }> = []
  let stops = 0
  const reconciled: number[] = []
  const reloader = new SettingsReloader({
    settings,
    log: (level, event, fields) => { events.push({ level, event, fields }) },
    stop: () => { stops += 1 },
    reconcile: async (s) => { reconciled.push(s.consumer.maxDeliver); return reconcile(s) },
  })
  return { box, settings, reloader, events, reconciled, stops: () => stops, names: () => events.map((e) => e.event) }
}

describe('SettingsReloader', () => {
  test('a hot change with the same consumer values is adopted with no reconcile', async () => {
    const h = harness()
    h.box.text = JSON.stringify({ ...dev(), scope: { ...dev().scope, repos: ['*'] } })
    await h.reloader.notify()
    expect(h.settings.current.scope.repos).toEqual(['*'])
    expect(h.reconciled).toEqual([])
    expect(h.events).toEqual([{ level: 'info', event: 'settings_adopted', fields: { revision: h.settings.revision, reconcile: 'not_needed' } }])
  })

  test('a consumer change is adopted after the reconcile succeeds', async () => {
    const h = harness()
    h.box.text = withConsumer({ max_deliver: 10 })
    await h.reloader.notify()
    expect(h.reconciled).toEqual([10])
    expect(h.settings.current.consumer.maxDeliver).toBe(10)
    expect(h.events.at(-1)).toMatchObject({ event: 'settings_adopted', fields: { reconcile: 'updated' } })
  })

  test('probe P4: a failed reconcile is not adopted, is retried, and is adopted after success', async () => {
    let fail = true
    const h = harness(async () => { if (fail) throw new Error('jetstream timeout'); return 'updated' })
    const before = h.settings.revision
    h.box.text = withConsumer({ max_deliver: 10 })
    await h.reloader.notify()
    expect(h.settings.current.consumer.maxDeliver).toBe(50)
    expect(h.settings.revision).toBe(before)
    expect(h.reloader.hasPending).toBe(true)
    expect(h.names()).toEqual(['settings_reconcile_failed'])
    expect(h.events[0].fields).toMatchObject({ in_force: before, error: 'jetstream timeout' })
    await h.reloader.retryPending()
    expect(h.settings.current.consumer.maxDeliver).toBe(50)
    fail = false
    await h.reloader.retryPending()
    expect(h.settings.current.consumer.maxDeliver).toBe(10)
    expect(h.reloader.hasPending).toBe(false)
    expect(h.reconciled).toEqual([10, 10, 10])
    expect(h.names()).toEqual(['settings_reconcile_failed', 'settings_reconcile_failed', 'settings_adopted'])
    await h.reloader.retryPending()
    expect(h.reconciled).toEqual([10, 10, 10])
  })

  test('a pending candidate is dropped when the file goes back to the revision in force', async () => {
    let fail = true
    const h = harness(async () => { if (fail) throw new Error('down'); return 'updated' })
    h.box.text = withConsumer({ max_deliver: 10 })
    await h.reloader.notify()
    h.box.text = DEV_TEXT
    await h.reloader.notify()
    fail = false
    await h.reloader.retryPending()
    expect(h.reloader.hasPending).toBe(false)
    expect(h.settings.current.consumer.maxDeliver).toBe(50)
    expect(h.reconciled).toEqual([10])
  })

  test('probe P5: a connect-time change is not adopted: it is logged restart_required and stops the process', async () => {
    const h = harness()
    h.box.text = JSON.stringify({ ...dev(), nats: { ...dev().nats, connect_timeout_ms: 9000 } })
    await h.reloader.notify()
    expect(h.stops()).toBe(1)
    expect(h.names()).toEqual(['settings_restart_required'])
    expect(h.events[0].fields).toMatchObject({ fields: ['nats.connect_timeout_ms'] })
    expect(h.settings.current.nats.connectTimeoutMs).toBe(5000)
  })

  test('an invalid revision is logged rejected and nothing changes', async () => {
    const h = harness()
    h.box.text = '{'
    await h.reloader.notify()
    expect(h.names()).toEqual(['settings_rejected'])
    expect(h.stops()).toBe(0)
    expect(h.reconciled).toEqual([])
  })

  test('notices are handled one at a time, in order', async () => {
    let release: () => void = () => {}
    const gate = new Promise<void>((resolve) => { release = resolve })
    const h = harness(async () => { await gate; return 'updated' })
    h.box.text = withConsumer({ max_deliver: 10 })
    const first = h.reloader.notify()
    const second = h.reloader.notify()
    release()
    await Promise.all([first, second])
    expect(h.reconciled).toEqual([10])
    expect(h.settings.current.consumer.maxDeliver).toBe(10)
  })

  test('consumerValuesDiffer compares only the durable consumer values', () => {
    const h = harness()
    const a = h.settings.current
    expect(consumerValuesDiffer(a, { ...a, scope: { ...a.scope, repos: ['*'] } })).toBe(false)
    expect(consumerValuesDiffer(a, { ...a, consumer: { ...a.consumer, ackWaitSeconds: 61 } })).toBe(true)
  })
})

describe('watchSettings', () => {
  test('watches the directory of the settings file, not the file', () => {
    const watched: string[] = []
    let closed = 0
    const handle = watchSettings('/etc/forgejo-event-consumer/settings.json', () => {}, () => {}, (path) => {
      watched.push(path)
      return { close: () => { closed += 1 }, on: () => undefined }
    })
    handle.close()
    expect(watched).toEqual(['/etc/forgejo-event-consumer'])
    expect(closed).toBe(1)
  })

  test('a failed watch is reported to the caller, which stops the process', () => {
    let fail: (err: Error) => void = () => {}
    const errors: string[] = []
    watchSettings('/etc/forgejo-event-consumer/settings.json', () => {}, (err) => { errors.push(err.message) }, () => ({
      close: () => {},
      on: (_event, listener) => { fail = listener },
    }))
    fail(new Error('ENOENT: watch target removed'))
    expect(errors).toEqual(['ENOENT: watch target removed'])
  })

  test('a ConfigMap-style atomic ..data swap raises a change notice that adopts the new revision', async () => {
    // The kubelet layout: <dir>/settings.json -> ..data/settings.json, ..data -> ..<timestamp>/.
    const dir = mkdtempSync(join(tmpdir(), 'fec-watch-'))
    try {
      mkdirSync(join(dir, '..v1'))
      writeFileSync(join(dir, '..v1', 'settings.json'), DEV_TEXT)
      symlinkSync('..v1', join(dir, '..data'))
      symlinkSync('..data/settings.json', join(dir, 'settings.json'))
      const settings = new SettingsFile(join(dir, 'settings.json'))
      const reloader = new SettingsReloader({ settings, log: () => {}, stop: () => {}, reconcile: async () => 'updated' })
      let notices = 0
      let resolveNotice: () => void = () => {}
      const noticed = new Promise<void>((resolve) => { resolveNotice = resolve })
      // The symlink of the new ..data also raises an event before the swap; wait for the adoption.
      const handle = watchSettings(join(dir, 'settings.json'), () => {
        notices += 1
        void reloader.notify().then(() => { if (settings.current.scope.repos[0] === '*') resolveNotice() })
      }, (err) => { throw err })
      try {
        mkdirSync(join(dir, '..v2'))
        writeFileSync(join(dir, '..v2', 'settings.json'), JSON.stringify({ ...dev(), scope: { ...dev().scope, repos: ['*'] } }))
        symlinkSync('..v2', join(dir, '..data_tmp'))
        renameSync(join(dir, '..data_tmp'), join(dir, '..data'))
        await Promise.race([noticed, new Promise((_, reject) => setTimeout(() => reject(new Error('no watch event within 5 s')), 5_000))])
      } finally {
        handle.close()
      }
      expect(notices).toBeGreaterThan(0)
      expect(settings.current.scope.repos).toEqual(['*'])
    } finally {
      rmSync(dir, { recursive: true, force: true })
    }
  })
})
