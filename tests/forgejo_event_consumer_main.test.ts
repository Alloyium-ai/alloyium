import { describe, expect, mock, test } from 'bun:test'
import { mkdtempSync, readFileSync, rmSync, writeFileSync } from 'node:fs'
import { tmpdir } from 'node:os'
import { join } from 'node:path'
import * as realNats from 'nats'
import type { JsMsg } from 'nats'
import { SettingsFile } from '../src/forgejo/forgejo_event_consumer_config.ts'
import * as realHandlerModule from '../src/forgejo/forgejo_event_consumer_handler.ts'
import { SettingsReloader } from '../src/forgejo/forgejo_event_consumer_reload.ts'
import { applyOutcome, backoffSleep, createVerdictSender, handlerSettings, healthStatus, main, makeLog, reloadNotifier, runRound, verdictHandlerSettings, watchFailed, type FetchRound } from '../scripts/forgejo-event-consumer.ts'
import { changesRequestedEnvelope, handlerHarness, prEnvelope, verdictHarness } from './_forgejo_event_consumer_fixtures.ts'

/** The real module exports, captured at load time so the wiring test can restore them after mocking. */
const realNatsExports = { ...realNats }
const realHandlerExports = { ...realHandlerModule }

const ROOT = join(import.meta.dir, '..')
const DEV_TEXT = readFileSync(join(ROOT, 'tests/fixtures/forgejo_event_consumer_settings.json'), 'utf8')

/** A JetStream message stand-in that records what the loop told it. */
function message(signed: { subject: string, data: Uint8Array }, deliveryCount = 1) {
  const told: string[] = []
  const msg = {
    subject: signed.subject,
    data: signed.data,
    info: { deliveryCount },
    ack: () => { told.push('ack') },
    nak: (ms?: number) => { told.push(`nak:${ms}`) },
    term: (reason?: string) => { told.push(`term:${reason}`) },
  }
  return { msg: msg as unknown as JsMsg, told }
}

/**
 * Let the delivered signal handlers run before the test ends: a SIGTERM still undelivered at the
 * end of one test would otherwise be delivered during the next test and stop that test's main loop
 * (the stop listener is registered per main run, but the delivery is process-wide).
 */
const drainSignals = (): Promise<void> => new Promise((resolve) => setImmediate(resolve))

/**
 * A fetch result shaped like the JetStream ConsumerMessages handle: an async iterable of messages
 * plus close(), the client-supported cancel a stop signal uses to abort the round.
 */
function fetchResult(msgs: JsMsg[] = []): AsyncIterable<JsMsg> {
  const gen = (async function* () { yield* msgs })()
  Object.assign(gen, { close: async () => { await gen.return(undefined) } })
  return gen
}

function fetchOf(batches: JsMsg[][]): { fetch: FetchRound, asked: Array<[number, number]> } {
  const asked: Array<[number, number]> = []
  const fetch: FetchRound = async (batch, expiresMs) => {
    asked.push([batch, expiresMs])
    const next = batches.shift() ?? []
    return (async function* () { yield* next })()
  }
  return { fetch, asked }
}

describe('makeLog', () => {
  test('writes JSON lines and reads the level on every call', () => {
    const lines: string[] = []
    let level: 'info' | 'debug' = 'info'
    const log = makeLog((line) => lines.push(line), () => level, () => 0)
    log('debug', 'hidden')
    level = 'debug'
    log('debug', 'shown', { pr: 7 })
    expect(lines.map((line) => JSON.parse(line))).toEqual([
      { ts: '1970-01-01T00:00:00.000Z', level: 'debug', service: 'forgejo-event-consumer', event: 'shown', pr: 7 },
    ])
  })
})

describe('loop pieces', () => {
  test('applyOutcome maps ack, nak with delay and term', () => {
    const a = message({ subject: 's', data: new Uint8Array() })
    applyOutcome(a.msg, { action: 'ack', code: 'handled' })
    applyOutcome(a.msg, { action: 'nak', code: 'event_handling_failed', delayMs: 5_000 })
    applyOutcome(a.msg, { action: 'term', code: 'deliveries_spent' })
    expect(a.told).toEqual(['ack', 'nak:5000', 'term:deliveries_spent'])
  })

  test('healthStatus: liveness follows the loop, readiness follows the consumer', () => {
    expect(healthStatus('/healthz', { lastLoopAt: 1_000, ready: false }, 2_000, 5_000)).toBe(200)
    expect(healthStatus('/healthz', { lastLoopAt: 1_000, ready: true }, 7_000, 5_000)).toBe(503)
    expect(healthStatus('/readyz', { lastLoopAt: 0, ready: false }, 0, 1)).toBe(503)
    expect(healthStatus('/readyz', { lastLoopAt: 0, ready: true }, 0, 1)).toBe(200)
    expect(healthStatus('/', { lastLoopAt: 0, ready: true }, 0, 1)).toBe(404)
  })

  test('reloadNotifier logs a failed reload and throws nothing', async () => {
    const lines: string[] = []
    const log = makeLog((line) => lines.push(line), () => 'info')
    reloadNotifier({ notify: () => Promise.reject(new Error('read exploded')) }, log)()
    await Bun.sleep(0)
    expect(lines.map((line) => JSON.parse(line))).toMatchObject([{ level: 'error', event: 'settings_reload_failed', error: 'read exploded' }])
  })

  test('watchFailed logs the failed watch and stops the process', () => {
    const lines: string[] = []
    let stops = 0
    watchFailed(makeLog((line) => lines.push(line), () => 'info'), () => { stops += 1 })(new Error('ENOENT'))
    expect(stops).toBe(1)
    expect(lines.map((line) => JSON.parse(line).event)).toEqual(['settings_watch_failed'])
  })

  test('handlerSettings carries the scope, subject prefix, endpoint pool and the adopted max_deliver', () => {
    const settings = new SettingsFile('/settings.json', () => DEV_TEXT)
    const h = handlerSettings(settings.current)
    expect(h.subjectPrefix).toBe('forgejo.v1')
    expect(h.endpoint).toBe('east,west')
    expect(h.requester).toBe('forgejo-event-consumer-dev')
    expect(h.maxDeliver).toBe(50)
    expect(h.scope.excludeRepos).toEqual([])
  })
})

describe('runRound', () => {
  /** A settings file over `text`, a reloader with a counting reconcile, the handler harness and a fetch of `batches`. */
  async function round(text: { value: string }, batches: JsMsg[][], reconcile?: () => Promise<string>) {
    const h = await handlerHarness()
    let reads = 0
    const settings = new SettingsFile('/settings.json', () => { reads += 1; return text.value })
    const { fetch, asked } = fetchOf(batches)
    let reconciled = 0
    const reloader = new SettingsReloader({
      settings, log: () => {}, stop: () => {},
      reconcile: reconcile ?? (async () => { reconciled += 1; return 'updated' }),
    })
    return { h, settings, reloader, asked, deps: { settings, reloader, fetch, handler: h.deps }, reads: () => reads, reconciled: () => reconciled }
  }

  test('fetches with the settings in force and acks a handled event after its intake write', async () => {
    const r = await round({ value: DEV_TEXT }, [])
    const m = message(await r.h.message(prEnvelope()))
    const { fetch, asked } = fetchOf([[m.msg]])
    await runRound({ ...r.deps, fetch })
    expect(asked).toEqual([[10, 30_000]])
    expect(m.told).toEqual(['ack'])
    expect(r.h.redis.intake()).toHaveLength(1)
  })

  test('a failed intake write is naked, not acked', async () => {
    const r = await round({ value: DEV_TEXT }, [])
    const m = message(await r.h.message(prEnvelope()))
    r.h.redis.failXadd = true
    await runRound({ ...r.deps, fetch: fetchOf([[m.msg]]).fetch })
    expect(m.told).toEqual(['nak:5000'])
  })

  test('a round does not read the settings file: a change applies on the change notice only', async () => {
    const text = { value: DEV_TEXT }
    const r = await round(text, [[], []])
    const before = r.reads()
    text.value = JSON.stringify({ ...JSON.parse(DEV_TEXT), scope: { ...JSON.parse(DEV_TEXT).scope, repos: ['*'] } })
    await runRound(r.deps)
    await runRound(r.deps)
    expect(r.reads()).toBe(before)
    expect(r.settings.current.scope.repos).toEqual(['example-team/oneshot-sandbox', 'example-team/example-research', 'example-team/example-signal', 'example-team/disk-retention'])
    await r.reloader.notify()
    expect(r.settings.current.scope.repos).toEqual(['*'])
    expect(r.reconciled()).toBe(0)
  })

  test('a round refreshes health after the fetch and before every message, so a busy round never looks stale', async () => {
    const r = await round({ value: DEV_TEXT }, [])
    const m1 = message(await r.h.message(prEnvelope()))
    const m2 = message(await r.h.message(prEnvelope()))
    const touched: number[] = []
    const { fetch } = fetchOf([[m1.msg, m2.msg]])
    await runRound({ ...r.deps, fetch, touch: () => touched.push(Date.now()) })
    // One touch after the fetch plus one per message: all inside the round, before it returns.
    expect(touched).toHaveLength(3)
    expect(m1.told).toEqual(['ack'])
    expect(m2.told).toEqual(['ack'])
  })

  test('a stop signal aborts a round whose fetch blocks the full expires (review 10125)', async () => {
    // The legal maximum fetch.expires_ms is 300000: on a quiet stream the fetch waits that long,
    // so before the fix a SIGTERM at the start of a quiet round delayed the exit up to ~5 min --
    // a SIGKILL exit 137 under a 30 s grace period instead of the documented exit-0 clean stop.
    // The stop promise must end the round at once, and the round must cancel the in-flight fetch
    // rather than abandon it: assert a bound far below expires_ms.
    let notify!: () => void
    const stopped = new Promise<void>((resolve) => { notify = resolve })
    // A legal settings revision at the schema maximum: expires_ms 300000 with the stale window
    // widened past the round bound (expires + batch x 2 x timeout).
    const EXPIRES_MS = 300_000
    const fixture = JSON.parse(DEV_TEXT) as Record<string, any>
    const maxExpiresText = JSON.stringify({
      ...fixture,
      fetch: { ...fixture.fetch, expires_ms: EXPIRES_MS },
      health: { ...fixture.health, stale_after_seconds: 3600 },
    })
    let aborted = false
    let askedExpires = 0
    // A JetStream fetch on a quiet stream: it waits the full expires for a message. The abort
    // signal is the client-supported cancel; a client-aware fetch ends early when it fires.
    const blockingFetch: FetchRound = (_batch, expiresMs, signal) => new Promise((resolve) => {
      askedExpires = expiresMs
      const empty = (async function* () {})()
      const timer = setTimeout(() => resolve(empty), EXPIRES_MS / 60) // far below expires: the test bound
      signal?.addEventListener('abort', () => { aborted = true; clearTimeout(timer); resolve(empty) }, { once: true })
    })
    const r = await round({ value: maxExpiresText }, [])
    const start = Date.now()
    setTimeout(notify, 50)
    await runRound({ ...r.deps, fetch: blockingFetch, stopped })
    const elapsed = Date.now() - start
    expect(askedExpires).toBe(EXPIRES_MS)
    // Bounded by the stop signal, not by the fetch: well under one second, and a fraction of the
    // expires wait a pre-fix round would have sat out.
    expect(elapsed).toBeLessThan(1_000)
    expect(elapsed).toBeLessThan(EXPIRES_MS / 10)
    // The in-flight fetch was cancelled, not abandoned: the round did not simply walk away from it.
    expect(aborted).toBe(true)
  })

  test('a round retries a revision whose reconcile failed before it fetches', async () => {
    const text = { value: DEV_TEXT }
    let calls = 0
    const r = await round(text, [[]], async () => { calls += 1; if (calls === 1) throw new Error('bus timeout'); return 'updated' })
    text.value = JSON.stringify({ ...JSON.parse(DEV_TEXT), consumer: { ack_wait_seconds: 120, max_deliver: 10, max_ack_pending: 100 } })
    await r.reloader.notify()
    expect(r.settings.current.consumer.maxDeliver).toBe(50)
    await runRound(r.deps)
    expect(calls).toBe(2)
    expect(r.settings.current.consumer.maxDeliver).toBe(10)
    expect(r.asked).toEqual([[10, 30_000]])
  })
})

describe('backoffSleep', () => {
  test('refreshes health during the sleep, so a live process waiting out a backoff never looks stale', async () => {
    // A legal backoff can be base_seconds up to 3600 s, far beyond any stale window; the sleep
    // must touch health in chunks instead of going dark for its whole length.
    const start = Date.now()
    const stamps: number[] = []
    await backoffSleep(120, () => stamps.push(Date.now() - start), undefined, 40)
    expect(stamps).toHaveLength(3)
    // The last refresh comes only after the full sleep, so the gap between refreshes is one chunk.
    expect(stamps.at(-1)!).toBeGreaterThanOrEqual(100)
  })

  test('a resolved stop promise ends a long backoff at once (review 10039)', async () => {
    // A legal backoff is up to 3600 s; a stop signal must not wait it out (or even a chunk of it),
    // or the process outlives its termination grace period and is SIGKILLed with exit 137.
    let notify!: () => void
    const stopped = new Promise<void>((resolve) => { notify = resolve })
    const start = Date.now()
    const sleep = backoffSleep(600_000, () => {}, stopped, 5_000)
    setTimeout(notify, 50)
    await sleep
    expect(Date.now() - start).toBeLessThan(1_000)
  })
})

describe('main', () => {
  test('main keeps /healthz fresh from startup: the loop wiring touches health before the first round, through a failed round backoff and a busy round', async () => {
    // Review 10034: this test exercises main's own loop wiring — the touch() at the top of the
    // loop, the touch passed to runRound and the touch passed to backoffSleep — instead of
    // reimplementing it, so dropping any of the three turns the suite red. The clock is
    // controlled: a 30 s startup connect (past the 10 s stale window), one 8 s round and three
    // 4 s message handlers all pass in milliseconds.
    const realDateNow = Date.now
    let now = 0
    Date.now = () => now
    const directory = mkdtempSync(join(tmpdir(), 'forgejo-event-consumer-main-'))
    const settingsPath = join(directory, 'settings.json')
    const portProbe = Bun.serve({ port: 0, fetch: () => new Response(null, { status: 200 }) })
    const healthPort = portProbe.port as number
    portProbe.stop(true)
    const fixture = JSON.parse(DEV_TEXT) as Record<string, unknown>
    // A schema-legal settings file: the round bound (expires + batch x 2 x timeout = 3 s) stays
    // inside the 10 s stale window, and the backoff is 1 s so the whole run is quick.
    writeFileSync(settingsPath, JSON.stringify({
      ...fixture,
      fetch: { batch: 1, expires_ms: 1000 },
      forgejo: { ...(fixture.forgejo as object), timeout_ms: 1000 },
      retry: { base_seconds: 1, max_seconds: 300 },
      health: { port: healthPort, stale_after_seconds: 10 },
    }))
    const healthUrl = `http://127.0.0.1:${healthPort}/healthz`
    const observations: { startupStatus?: number, busyStatus?: number } = {}
    let handled = 0
    let round = 0
    let busyRoundDone!: () => void
    const busyRound = new Promise<void>((resolve) => { busyRoundDone = resolve })
    const fakeConsumer = {
      fetch: async () => {
        round += 1
        await Bun.sleep(1) // yield to real events (the SIGTERM stop below) between rounds
        if (round === 1) {
          now += 8_000 // one round inside the 10 s stale window, as the schema bounds
          observations.startupStatus = (await fetch(healthUrl)).status
        } else if (round === 2) {
          throw new Error('simulated_fetch_failure')
        } else if (round === 3) {
          const batch = [message({ subject: 'forgejo.v1.pr.opened', data: new Uint8Array() }),
            message({ subject: 'forgejo.v1.pr.opened', data: new Uint8Array() }),
            message({ subject: 'forgejo.v1.pr.opened', data: new Uint8Array() })]
          return fetchResult(batch.map((entry) => entry.msg))
        }
        return fetchResult()
      },
    }
    const fakeConnect = async () => {
      now += 30_000 // a startup connect of up to nats.connect_timeout_ms, past the stale window
      return {
        jetstreamManager: async () => ({ consumers: {
          info: async () => { throw { api_error: { err_code: 10_014 } } },
          add: async () => ({}),
          update: async () => ({}),
        } }),
        jetstream: () => ({ consumers: { get: async () => fakeConsumer } }),
        drain: async () => {},
        close: async () => {},
      }
    }
    const fakeHandleEvent = async () => {
      handled += 1
      now += 4_000 // handling one message takes 4 s of the stale window
      if (handled === 3) {
        observations.busyStatus = (await fetch(healthUrl)).status
        busyRoundDone()
      }
      return { action: 'ack', code: 'handled' }
    }
    const logLines: string[] = []
    const realWrite = process.stderr.write
    process.stderr.write = ((chunk: string | Uint8Array): boolean => { logLines.push(String(chunk)); return true }) as typeof process.stderr.write
    mock.module('nats', () => ({ ...realNatsExports, connect: fakeConnect }))
    mock.module('../src/forgejo/forgejo_event_consumer_handler.ts', () => ({ ...realHandlerExports, handleEvent: fakeHandleEvent }))
    const script = await import('../scripts/forgejo-event-consumer.ts')
    const exited = script.main([], { FORGEJO_EVENT_CONSUMER_SETTINGS: settingsPath })
    try {
      // The busy round ends the observation phase. A main that exits before it means the wiring
      // is gone: without the touch argument the failed round's backoff throws and main exits 1,
      // and the assertions below then fail on the exit code and the recorded probes.
      const raced = await Promise.race([exited, busyRound])
      if (raced === undefined) process.kill(process.pid, 'SIGTERM')
      expect(await exited).toBe(0)
      // Startup: the loop touched health before the first fetch, so /healthz is fresh even
      // though the connect alone outran the 10 s stale window.
      expect(observations.startupStatus).toBe(200)
      // Busy round: the touch before each message keeps /healthz fresh while three 4 s handlers
      // run back to back (12 s of handling, past the stale window without the per-message touch).
      expect(observations.busyStatus).toBe(200)
      expect(handled).toBe(3)
      expect(logLines.join('')).toContain('consumer_stopped')
    } finally {
      process.kill(process.pid, 'SIGTERM') // stop the loop even when an assertion above failed
      await exited.catch(() => {})
      await drainSignals()
      process.stderr.write = realWrite
      Date.now = realDateNow
      mock.module('nats', () => ({ ...realNatsExports }))
      mock.module('../src/forgejo/forgejo_event_consumer_handler.ts', () => ({ ...realHandlerExports }))
      rmSync(directory, { recursive: true, force: true })
    }
  })

  test('a stop signal during a long backoff ends the loop promptly with exit 0 (review 10039)', async () => {
    // The legal maximum backoff (base_seconds 3600): before the fix, SIGTERM only set running=false
    // and the loop stayed blocked in backoffSleep, so the documented clean exit-0 stop never
    // happened inside a termination grace period and the pod was SIGKILLed with exit 137. The loop
    // must exit 0 within a small bound after the signal, not after the backoff.
    const directory = mkdtempSync(join(tmpdir(), 'forgejo-event-consumer-backoff-'))
    const settingsPath = join(directory, 'settings.json')
    const portProbe = Bun.serve({ port: 0, fetch: () => new Response(null, { status: 200 }) })
    const healthPort = portProbe.port as number
    portProbe.stop(true)
    const fixture = JSON.parse(DEV_TEXT) as Record<string, unknown>
    writeFileSync(settingsPath, JSON.stringify({
      ...fixture,
      fetch: { batch: 1, expires_ms: 1000 },
      forgejo: { ...(fixture.forgejo as object), timeout_ms: 1000 },
      retry: { base_seconds: 3600, max_seconds: 86400 },
      health: { port: healthPort, stale_after_seconds: 10 },
    }))
    let round = 0
    const fakeConsumer = {
      fetch: async () => {
        round += 1
        await Bun.sleep(1)
        if (round === 2) throw new Error('simulated_fetch_failure') // the loop now backs off 3600 s
        return fetchResult()
      },
    }
    const fakeConnect = async () => ({
      jetstreamManager: async () => ({ consumers: {
        info: async () => { throw { api_error: { err_code: 10_014 } } },
        add: async () => ({}),
        update: async () => ({}),
      } }),
      jetstream: () => ({ consumers: { get: async () => fakeConsumer } }),
      drain: async () => {},
      close: async () => {},
    })
    const realWrite = process.stderr.write
    const logLines: string[] = []
    process.stderr.write = ((chunk: string | Uint8Array): boolean => { logLines.push(String(chunk)); return true }) as typeof process.stderr.write
    mock.module('nats', () => ({ ...realNatsExports, connect: fakeConnect }))
    const script = await import('../scripts/forgejo-event-consumer.ts')
    const exited = script.main([], { FORGEJO_EVENT_CONSUMER_SETTINGS: settingsPath })
    try {
      // Wait until the failed round has logged its failure and started the 3600 s backoff sleep.
      // round reaches 2 when the fetch starts, before the throw and the log line.
      const failedLogged = () => logLines.join('').includes('fetch_round_failed')
      const deadline = Date.now() + 5_000
      while ((round < 2 || !failedLogged()) && Date.now() < deadline) await Bun.sleep(5)
      expect(round).toBe(2)
      expect(logLines.join('')).toContain('fetch_round_failed')
      await Bun.sleep(50) // the loop is now inside the backoff sleep
      process.kill(process.pid, 'SIGTERM')
      const result = await Promise.race([exited, Bun.sleep(2_000).then(() => 'timeout')])
      expect(result).toBe(0) // clean exit 0, not a timeout and not exit 137
      expect(logLines.join('')).toContain('consumer_stopped')
    } finally {
      process.kill(process.pid, 'SIGTERM') // stop the loop even when an assertion above failed
      await exited.catch(() => {})
      await drainSignals()
      process.stderr.write = realWrite
      mock.module('nats', () => ({ ...realNatsExports }))
      rmSync(directory, { recursive: true, force: true })
    }
  })

  test('--help exits 0 and a missing settings path exits 2', async () => {
    expect(await main(['--help'], {})).toBe(0)
    expect(await main([], {})).toBe(2)
    expect(await main([], { FORGEJO_EVENT_CONSUMER_SETTINGS: join(ROOT, 'does-not-exist.json') })).toBe(2)
  })
})

describe('verdict delivery wiring (ticket 14643)', () => {
  /** The dev settings with the test trust keys and an enabled verdict section. */
  function verdictDevText(publicKeys: string[], enabled = 'on'): string {
    const dev = JSON.parse(DEV_TEXT)
    return JSON.stringify({
      ...dev,
      scope: { ...dev.scope, security_auditor_login: 'fixture-auditor' },
      trust: { ...dev.trust, public_keys: publicKeys },
      verdict: {
        repos: ['example-team/oneshot-sandbox'],
        enabled, environment: 'dev', requester: 'forgejo-event-consumer-dev-verdict', durable: 'forgejo-event-consumer-dev-verdict',
        signing_key_file: '/etc/forgejo-event-consumer-verdict/signing-key', bus_nats_url: 'nats://bus.test:4222', bus_redis_url: 'redis://bus.test:6379', record_ttl_days: 30,
      },
    })
  }

  test('verdictHandlerSettings maps an enabled section and stays null when absent or off', () => {
    expect(verdictHandlerSettings(new SettingsFile('/settings.json', () => DEV_TEXT).current)).toBeNull()
    const off = new SettingsFile('/settings.json', () => verdictDevText(['Zy8L5q+d/g/YLJbl9g2zIZjN723Q6AqK/Z3btOL6SwM='], 'off')).current
    expect(verdictHandlerSettings(off)).toBeNull()
    const on = new SettingsFile('/settings.json', () => verdictDevText(['Zy8L5q+d/g/YLJbl9g2zIZjN723Q6AqK/Z3btOL6SwM='])).current
    const v = verdictHandlerSettings(on)
    expect(v?.environment).toBe('dev')
    expect(v?.recordTtlDays).toBe(30)
    expect(v?.maxDeliver).toBe(50)
    expect(v?.forgejoUrl).toBe('https://forge.example.invalid')
    expect(v?.subjectPrefix).toBe('forgejo.v1')
    expect(v?.scope).toEqual(on.scope)
    expect(v?.retry).toEqual(on.retry)
  })

  test('createVerdictSender starts the channel once and pins the stable message identity', async () => {
    const started: number[] = []
    const sent: Array<Record<string, unknown>> = []
    const channel = {
      start: async () => { started.push(1) },
      sendInformational: async (args: Record<string, unknown>) => {
        sent.push(args)
        return { content: [{ type: 'text', text: JSON.stringify({ ok: true, id: args.msg_id }) }] }
      },
    }
    const sender = createVerdictSender(channel)
    expect(await sender({ to: 'agent-developer', body: 'verdict notice', messageId: 'vmsg1' })).toEqual({ ok: true })
    expect(await sender({ to: 'agent-developer', body: 'verdict notice', messageId: 'vmsg1' })).toEqual({ ok: true })
    expect(started).toHaveLength(1)
    expect(sent).toEqual([
      { to: 'agent-developer', body: 'verdict notice', msg_id: 'vmsg1' },
      { to: 'agent-developer', body: 'verdict notice', msg_id: 'vmsg1' },
    ])
  })

  test('createVerdictSender converts a typed transport failure and an unreadable result', async () => {
    const channel = {
      start: async () => {},
      sendInformational: async () => ({ content: [{ type: 'text', text: JSON.stringify({ ok: false, error: 'publish_failed' }) }], isError: true }),
    }
    expect(await createVerdictSender(channel)({ to: 'a', body: 'b', messageId: 'm' })).toEqual({ ok: false, error: 'publish_failed' })
    const unreadable = { start: async () => {}, sendInformational: async () => ({ content: [] }) }
    expect(await createVerdictSender(unreadable)({ to: 'a', body: 'b', messageId: 'm' })).toEqual({ ok: false, error: 'send_result_unreadable' })
  })

  test('a transient startup rejection leaves the next verdict delivery retryable', async () => {
    let attempts = 0
    const sender = createVerdictSender({
      start: async () => { if (++attempts === 1) throw new Error('temporarily offline') },
      sendInformational: async () => ({ content: [{ type: 'text', text: '{"ok":true}' }] }),
    })
    const notice = { to: 'agent-a', body: 'verdict', messageId: 'stable-id' }
    await expect(sender(notice)).rejects.toThrow('temporarily offline')
    expect(await sender(notice)).toEqual({ ok: true })
    expect(attempts).toBe(2)
  })

  test('runRound delivers a changes_requested verdict to the bound owner through the isolated consumer', async () => {
    const h = await verdictHarness()
    const registered = await h.deps.bindings.register('dev', { repo: 'example-team/oneshot-sandbox', pr: 7, originAgentId: 'agent-developer', ticket: '14643', source: 'direct', actor: 'test' })
    expect(registered).toBe('registered')
    const text = { value: verdictDevText([h.keys.publicKey]) }
    const settings = new SettingsFile('/settings.json', () => text.value)
    const reloader = new SettingsReloader({ settings, log: () => {}, stop: () => {}, reconcile: async () => 'updated' })
    const m = message(await h.message(changesRequestedEnvelope()))
    const mainRound = fetchOf([[]])
    const verdictRound = fetchOf([[m.msg]])
    await runRound({ settings, reloader, fetch: mainRound.fetch, handler: h.deps as unknown as HandlerDeps, verdict: { fetch: verdictRound.fetch, handler: h.deps }, touch: () => {} })
    expect(m.told).toEqual(['ack'])
    expect(h.sender.sends).toHaveLength(1)
    const [send] = h.sender.sends
    expect(send.to).toBe('agent-developer')
    expect(send.messageId).toMatch(/^verdict-[0-9a-f]{32}$/)
    expect(send.body).toContain('oneshot-sandbox')
    expect(send.body).toContain('#7')
    expect(send.body).toContain('REQUEST_CHANGES')
    // The receipt is durable on the binding and the intent is marked delivered.
    const binding = JSON.parse(((await h.redis.call('GET', ['a2a:verdict:binding:dev:example-team/oneshot-sandbox|7'])) ?? 'null') as string)
    expect(binding.receipts).toHaveLength(1)
    expect(binding.receipts[0]).toMatchObject({ verdict: 'REQUEST_CHANGES', to: 'agent-developer', messageId: send.messageId })
  })

  test('runRound never fetches the verdict consumer when the section is disabled', async () => {
    const h = await verdictHarness()
    const settings = new SettingsFile('/settings.json', () => verdictDevText([h.keys.publicKey], 'off'))
    const reloader = new SettingsReloader({ settings, log: () => {}, stop: () => {}, reconcile: async () => 'updated' })
    let verdictFetched = 0
    await runRound({
      settings, reloader, fetch: fetchOf([[]]).fetch, handler: h.deps as unknown as HandlerDeps,
      verdict: { fetch: async () => { verdictFetched += 1; return (async function* () {})() }, handler: h.deps },
      touch: () => {},
    })
    expect(verdictFetched).toBe(0)
  })
})
