// End-to-end suite of the forgejo-event-bridge with fakes for Forgejo and JetStream.
// No test reaches a live bus, a live Forgejo or a live config store.
import { afterEach, beforeEach, describe, expect, test } from 'bun:test'
import { mkdtempSync, renameSync, rmSync, writeFileSync } from 'node:fs'
import { tmpdir } from 'node:os'
import { join } from 'node:path'
import { ForgejoApiError, type ApiPull, type ApiRelease, type ApiReview, type ForgejoReader } from '../src/forgejo/forgejo_event_api.ts'
import { ForgejoEventBridgeRuntime, SignerSource, SpoolHolder } from '../src/forgejo/forgejo_event_bridge.ts'
import { BRIDGE_SETTING_KEYS, BRIDGE_TUNABLE_FIELDS, LiveBridgeConfig, SecretFile, type RawConfigRead } from '../src/forgejo/forgejo_event_config.ts'
import { forgejoEventId, verifyEnvelope, type ForgejoEventEnvelope } from '../src/forgejo/forgejo_event_envelope.ts'
import { AlertTracker, BridgeMetrics, createBridgeLog } from '../src/forgejo/forgejo_event_metrics.ts'
import type { EventBus, PublishAck, StreamEnsureResult, StreamLimits } from '../src/forgejo/forgejo_event_nats.ts'
import { computeForgejoSignature } from '../src/forgejo/forgejo_event_webhook.ts'
import { base64File, generateIdentity } from './_forgejo_event_fixtures.ts'

const HMAC_SECRET = 'hmac-secret-value-7f3a9c'
const NEXT_SECRET = 'hmac-next-value-2b8e1d'
const FORGEJO_TOKEN = 'forgejo-token-value-91ac44'
const HOOK_PATH = '/hooks/forgejo'
const REPO = { id: 123, full_name: 'sample-owner/alloyium', name: 'alloyium' }
const T0 = Date.parse('2026-11-10T04:00:00Z')

class FakeReader implements ForgejoReader {
  pulls = new Map<number, ApiPull>()
  reviews = new Map<number, ApiReview[]>()
  repos = new Map<string, { id: number; fullName: string }>([['sample-owner/alloyium', { id: 123, fullName: 'sample-owner/alloyium' }]])
  branches = new Map<string, string>()
  down = false
  calls = 0

  private check(): void {
    this.calls++
    if (this.down) throw new ForgejoApiError(502, true, 'forgejo_api_http_502')
  }
  async getPull(_o: string, _r: string, n: number) { this.check(); return this.pulls.get(n) ?? null }
  async listReviews(_o: string, _r: string, n: number) { this.check(); return this.reviews.get(n) ?? [] }
  async getRepo(o: string, r: string) { this.check(); return this.repos.get(`${o}/${r}`) ?? null }
  async getBranchSha(_o: string, _r: string, branch: string) { this.check(); return this.branches.get(branch) ?? null }
  async getTagSha() { this.check(); return null }
  async getRelease(): Promise<ApiRelease | null> { this.check(); return null }
}

class FakeBus implements EventBus {
  up = true
  streamExists = false
  failEnsure = false
  ensureCalls = 0
  publishAttempts = 0
  stored = new Map<string, { subject: string; payload: Uint8Array }>()

  connected() { return this.up }
  async ensureStream(_limits: StreamLimits, _manage: boolean): Promise<StreamEnsureResult> {
    this.ensureCalls++
    if (!this.up || this.failEnsure) throw new Error('jetstream unavailable')
    const created = !this.streamExists
    this.streamExists = true
    return created ? 'created' : 'present'
  }
  async publish(subject: string, payload: Uint8Array, msgID: string): Promise<PublishAck> {
    this.publishAttempts++
    if (!this.up || !this.streamExists) throw new Error('no responders')
    const duplicate = this.stored.has(msgID)
    if (!duplicate) this.stored.set(msgID, { subject, payload })
    return { stream: 'FORGEJO_EVENTS', streamSeq: this.stored.size, duplicate }
  }
  async close() {}
  envelopes(): ForgejoEventEnvelope[] {
    return [...this.stored.values()].map((m) => JSON.parse(new TextDecoder().decode(m.payload)))
  }
}

function pull(overrides: Partial<ApiPull> = {}): ApiPull {
  return {
    number: 825, repoId: 123, repoFullName: 'sample-owner/alloyium', state: 'open', draft: false, merged: false, author: 'agent-developer',
    baseRef: 'release-01.11.05a', baseSha: 'b'.repeat(40), headRef: 'feat/x', headSha: 'a'.repeat(40), mergeCommitSha: null, labels: [],
    createdAt: '2026-11-10T03:00:00Z', updatedAt: '2026-11-10T03:00:00Z', closedAt: null, mergedAt: null, ...overrides,
  }
}

type Harness = {
  runtime: ForgejoEventBridgeRuntime
  reader: FakeReader
  bus: FakeBus
  spool: SpoolHolder
  metrics: BridgeMetrics
  logs: string[]
  clock: { t: number }
  setConfig: (raw: Record<string, unknown>) => Promise<void>
  pub: Uint8Array
}

let dir = ''
const open: SpoolHolder[] = []
beforeEach(() => { dir = mkdtempSync(join(tmpdir(), 'forgejo-bridge-')) })
afterEach(() => {
  for (const spool of open.splice(0)) spool.close()
  rmSync(dir, { recursive: true, force: true })
})

const BASE_CONFIG: Record<string, unknown> = {
  [BRIDGE_SETTING_KEYS.forgejoUrl]: 'http://forgejo.example:3232',
  [BRIDGE_SETTING_KEYS.hookPath]: HOOK_PATH,
  [BRIDGE_SETTING_KEYS.observeOrgs]: ['sample-owner'],
}

async function harness(opts: { reader?: FakeReader; bus?: FakeBus; spoolPath?: string; config?: Record<string, unknown> } = {}): Promise<Harness> {
  const identity = await generateIdentity()
  writeFileSync(join(dir, 'hmac_current'), `${HMAC_SECRET}\n`)
  writeFileSync(join(dir, 'hmac_next'), `${NEXT_SECRET}\n`)
  writeFileSync(join(dir, 'forgejo_token'), `${FORGEJO_TOKEN}\n`)
  writeFileSync(join(dir, 'signing.seed'), base64File(identity.seed))
  writeFileSync(join(dir, 'signing.pub'), base64File(identity.pub))
  const clock = { t: T0 }
  const logs: string[] = []
  let read: RawConfigRead = { raw: { ...BASE_CONFIG, ...(opts.config ?? {}) }, revision: 1 }
  const config = new LiveBridgeConfig(async () => read)
  await config.refresh()
  const log = createBridgeLog((line) => logs.push(line), () => 'debug', () => clock.t)
  const metrics = new BridgeMetrics()
  const alerts = new AlertTracker((reason) => metrics.inc('sdlc_bridge_alerts_total', { reason }))
  const spool = new SpoolHolder(opts.spoolPath ?? join(dir, 'spool', 'spool.sqlite3'), log)
  spool.tryOpen()
  open.push(spool)
  const reader = opts.reader ?? new FakeReader()
  const bus = opts.bus ?? new FakeBus()
  const runtime = new ForgejoEventBridgeRuntime({
    bootstrap: { publisherId: 'forgejo-event-bridge' },
    config,
    spool,
    hmac: [new SecretFile(join(dir, 'hmac_current')), new SecretFile(join(dir, 'hmac_next'))],
    forgejoToken: new SecretFile(join(dir, 'forgejo_token')),
    signer: new SignerSource('forgejo-event-bridge', new SecretFile(join(dir, 'signing.seed')), new SecretFile(join(dir, 'signing.pub')), log),
    bus,
    metrics,
    log,
    alerts,
    now: () => clock.t,
    readerFactory: (c) => (c.settings.forgejoUrl ? reader : null),
  })
  const setConfig = async (raw: Record<string, unknown>) => { read = { raw: { ...BASE_CONFIG, ...raw }, revision: read.revision! + 1 }; await config.refresh() }
  return { runtime, reader, bus, spool, metrics, logs, clock, setConfig, pub: identity.pub }
}

let deliveryCounter = 0
function newDelivery(): string {
  deliveryCounter++
  return `5c0cfa7f-0000-4000-8000-${String(deliveryCounter).padStart(12, '0')}`
}

function prPayload(number = 825, repo = REPO): Record<string, unknown> {
  return { action: 'opened', number, pull_request: { number, title: 'secret title text', body: 'free text body' }, repository: repo, sender: { login: 'agent-developer' } }
}

function hookRequest(payload: unknown, opts: { delivery?: string; secret?: string; eventType?: string; headerForm?: 'forgejo' | 'hub' | 'none'; rawBody?: string; path?: string } = {}): Request {
  const body = opts.rawBody ?? JSON.stringify(payload)
  const signature = computeForgejoSignature(opts.secret ?? HMAC_SECRET, body)
  const headers: Record<string, string> = {
    'content-type': 'application/json',
    'X-Forgejo-Delivery': opts.delivery ?? newDelivery(),
    'X-Forgejo-Event': 'pull_request',
    'X-Forgejo-Event-Type': opts.eventType ?? 'pull_request',
  }
  if ((opts.headerForm ?? 'forgejo') === 'forgejo') headers['X-Forgejo-Signature'] = signature
  if (opts.headerForm === 'hub') headers['X-Hub-Signature-256'] = `sha256=${signature}`
  return new Request(`http://bridge.test${opts.path ?? HOOK_PATH}`, { method: 'POST', headers, body })
}

/** Run the worker and the publisher until both have nothing due. */
async function drain(h: Harness): Promise<void> {
  for (let i = 0; i < 50; i++) {
    const w = await h.runtime.worker.runOnce()
    const p = await h.runtime.publisher.runOnce()
    if ((w === 'idle' || w === 'not_ready') && (p === 'idle' || p === 'not_ready' || p === 'deferred')) return
  }
}

const rows = (h: Harness) => h.spool.get()!.stats(h.clock.t)

describe('receiver', () => {
  test('a signed delivery is spooled and answered 202 before any API read or publish', async () => {
    const h = await harness()
    const res = await h.runtime.route(hookRequest(prPayload()))
    expect(res.status).toBe(202)
    expect(await res.json()).toMatchObject({ ok: true, result: 'accepted' })
    expect(rows(h).inbox.pending).toBe(1)
    expect(h.reader.calls).toBe(0)
    expect(h.bus.publishAttempts).toBe(0)
  })

  test('the X-Hub-Signature-256 form and the next secret are accepted', async () => {
    const h = await harness()
    expect((await h.runtime.route(hookRequest(prPayload(), { headerForm: 'hub' }))).status).toBe(202)
    expect((await h.runtime.route(hookRequest(prPayload(), { secret: NEXT_SECRET }))).status).toBe(202)
  })

  test('a bad or missing signature is 401 with no spool row', async () => {
    const h = await harness()
    expect((await h.runtime.route(hookRequest(prPayload(), { secret: 'wrong' }))).status).toBe(401)
    const missing = await h.runtime.route(hookRequest(prPayload(), { headerForm: 'none' }))
    expect(missing.status).toBe(401)
    expect(await missing.json()).toEqual({ ok: false, error: 'missing_signature' })
    expect(rows(h).inbox).toMatchObject({ pending: 0, rejected: 0, ignored: 0 })
    expect(h.metrics.get('sdlc_bridge_webhook_total', { result: 'signature_mismatch' })).toBe(1)
  })

  test('more than the threshold of failures in the window raises one alert', async () => {
    const h = await harness()
    for (let i = 0; i < 5; i++) await h.runtime.route(hookRequest(prPayload(), { secret: 'wrong' }))
    expect(h.metrics.get('sdlc_bridge_alerts_total', { reason: 'webhook_unauthorized' })).toBe(1)
  })

  test('a body over the limit is 413 with no spool row', async () => {
    const h = await harness({ config: { [BRIDGE_TUNABLE_FIELDS.maxBodyBytes.key]: 65_536 } })
    const res = await h.runtime.route(hookRequest(null, { rawBody: JSON.stringify({ pad: 'x'.repeat(70_000), ...prPayload() }) }))
    expect(res.status).toBe(413)
    expect(rows(h).inbox.pending).toBe(0)
  })

  test('malformed JSON is 400, recorded as rejected, and never observed', async () => {
    const h = await harness()
    const res = await h.runtime.route(hookRequest(null, { rawBody: '{not json' }))
    expect(res.status).toBe(400)
    expect(rows(h).inbox.rejected).toBe(1)
    await drain(h)
    expect(h.reader.calls).toBe(0)
  })

  test('an unknown event type is recorded, counted and never observed', async () => {
    const h = await harness()
    const res = await h.runtime.route(hookRequest({ repository: REPO }, { eventType: 'wiki' }))
    expect(res.status).toBe(202)
    expect(await res.json()).toMatchObject({ result: 'unknown_event_type' })
    expect(rows(h).inbox.ignored).toBe(1)
    expect(h.metrics.get('sdlc_bridge_webhook_total', { result: 'unknown_event_type' })).toBe(1)
    await drain(h)
    expect(h.reader.calls).toBe(0)
  })

  test('a repository outside the filter is counted, keeps no body and is never observed', async () => {
    const h = await harness()
    const res = await h.runtime.route(hookRequest(prPayload(1, { id: 999, full_name: 'examplepartner/private-repo', name: 'private-repo' })))
    expect(await res.json()).toMatchObject({ result: 'repo_filtered' })
    expect(rows(h)).toMatchObject({ inbox: { ignored: 1 }, bodyBytes: 0 })
    await drain(h)
    expect(h.reader.calls).toBe(0)
  })

  test('an unknown path is 404 and a GET on the hook path is 405', async () => {
    const h = await harness()
    expect((await h.runtime.route(new Request('http://bridge.test/other', { method: 'POST' }))).status).toBe(404)
    expect((await h.runtime.route(new Request(`http://bridge.test${HOOK_PATH}`))).status).toBe(405)
  })

  test('the concurrency limit answers 503 overloaded', async () => {
    const h = await harness({ config: { [BRIDGE_TUNABLE_FIELDS.maxInflightRequests.key]: 1 } })
    let release: () => void = () => {}
    const slow = new ReadableStream<Uint8Array>({ start(c) { c.enqueue(new TextEncoder().encode('{')); release = () => { c.enqueue(new TextEncoder().encode('}')); c.close() } } })
    const pending = h.runtime.route(new Request(`http://bridge.test${HOOK_PATH}`, { method: 'POST', body: slow }))
    const second = await h.runtime.route(hookRequest(prPayload()))
    expect(second.status).toBe(503)
    release()
    await pending
  })
})

describe('worker and publisher', () => {
  test('one PR delivery gives one signed envelope on the catalog subject with Nats-Msg-Id = event id', async () => {
    const h = await harness()
    h.reader.pulls.set(825, pull())
    await h.runtime.route(hookRequest(prPayload()))
    await drain(h)
    const envelopes = h.bus.envelopes()
    expect(envelopes).toHaveLength(1)
    const [envelope] = envelopes
    expect(envelope).toMatchObject({ schema: 'forgejo.event.v1', event_type: 'pr.opened', repo: { id: 123 }, source: { via: 'webhook', instance: 'forgejo.example:3232', publisher: 'forgejo-event-bridge' } })
    expect([...h.bus.stored.keys()]).toEqual([forgejoEventId(123, 'pr:825', 'pr.opened', '2026-11-10T03:00:00Z')])
    expect([...h.bus.stored.values()][0].subject).toBe('forgejo.v1.sample-owner.alloyium.pr.825.opened')
    expect(await verifyEnvelope(envelope, h.pub)).toBe(true)
    expect(JSON.stringify(envelope)).not.toContain('secret title text')
    expect(rows(h).inbox).toMatchObject({ pending: 0, processed: 1 })
  })

  test('a duplicate delivery and a replay give one event id and one publish', async () => {
    const h = await harness()
    h.reader.pulls.set(825, pull())
    const delivery = newDelivery()
    expect((await h.runtime.route(hookRequest(prPayload(), { delivery }))).status).toBe(202)
    const dup = await h.runtime.route(hookRequest(prPayload(), { delivery }))
    expect(await dup.json()).toMatchObject({ result: 'duplicate' })
    await drain(h)
    await h.runtime.route(hookRequest(prPayload()))
    await drain(h)
    expect(h.bus.stored.size).toBe(1)
    expect(h.bus.publishAttempts).toBe(1)
    expect(rows(h).inbox.processed).toBe(2)
    // The replay was observed, found no change, and produced no outbox row.
    expect(h.metrics.get('sdlc_bridge_observe_total', { outcome: 'unchanged' })).toBe(1)
  })

  test('two bridges with separate spools emit the same event id for the same fact (one stored message)', async () => {
    const bus = new FakeBus()
    const a = await harness({ bus, spoolPath: join(dir, 'a', 'spool.sqlite3') })
    const b = await harness({ bus, spoolPath: join(dir, 'b', 'spool.sqlite3') })
    for (const h of [a, b]) {
      h.reader.pulls.set(825, pull())
      await h.runtime.route(hookRequest(prPayload()))
      await drain(h)
    }
    expect(bus.publishAttempts).toBe(2)
    expect(bus.stored.size).toBe(1)
  })

  test('a bus that drops after the stream was ensured gets no publish attempt until it is back', async () => {
    const h = await harness()
    expect(await h.runtime.publisher.runOnce()).toBe('idle')
    h.bus.up = false
    h.reader.pulls.set(825, pull())
    await h.runtime.route(hookRequest(prPayload()))
    await h.runtime.worker.runOnce()
    expect(await h.runtime.publisher.runOnce()).toBe('not_ready')
    expect(h.bus.publishAttempts).toBe(0)
    expect(h.runtime.readiness().checks).toMatchObject({ nats: false, stream: false })
    h.bus.up = true
    await drain(h)
    expect(h.bus.stored.size).toBe(1)
  })

  test('NATS down: the spool keeps the delivery and the event; after NATS is up it is published once', async () => {
    const bus = new FakeBus()
    bus.up = false
    const h = await harness({ bus })
    h.reader.pulls.set(825, pull())
    expect((await h.runtime.route(hookRequest(prPayload()))).status).toBe(202)
    await drain(h)
    expect(bus.stored.size).toBe(0)
    expect(rows(h).outboxPending).toBe(1)
    expect(h.runtime.readiness().checks.nats).toBe(false)
    bus.up = true
    h.clock.t += 60_000
    await drain(h)
    await drain(h)
    expect(bus.stored.size).toBe(1)
    expect(bus.publishAttempts).toBe(1)
    expect(rows(h).outboxPending).toBe(0)
  })

  test('a publish failure keeps the row and retries it with backoff', async () => {
    const h = await harness()
    h.reader.pulls.set(825, pull())
    expect(await h.runtime.publisher.runOnce()).toBe('idle')
    // The stream disappears after the bridge ensured it (a bus restart without its data).
    h.bus.streamExists = false
    await h.runtime.route(hookRequest(prPayload()))
    await h.runtime.worker.runOnce()
    expect(await h.runtime.publisher.runOnce()).toBe('deferred')
    expect(rows(h).outboxPending).toBe(1)
    h.clock.t += 3_600_000
    await drain(h)
    expect(h.bus.stored.size).toBe(1)
    expect(h.metrics.get('sdlc_bridge_publish_total', { result: 'fail' })).toBe(1)
  })

  test('Forgejo API down: the delivery is retried with backoff and not lost', async () => {
    const reader = new FakeReader()
    reader.down = true
    const h = await harness({ reader })
    reader.pulls.set(825, pull())
    await h.runtime.route(hookRequest(prPayload()))
    expect(await h.runtime.worker.runOnce()).toBe('deferred')
    const row = h.spool.get()!.nextDue(h.clock.t + 3_600_000)
    expect(row).toMatchObject({ attempts: 1, state: 'pending' })
    expect(await h.runtime.worker.runOnce()).toBe('idle')
    reader.down = false
    h.clock.t += 3_600_000
    await drain(h)
    expect(h.bus.stored.size).toBe(1)
    expect(rows(h).inbox).toMatchObject({ pending: 0, processed: 1 })
  })

  test('a stream that cannot be created keeps the receiver up and the spool filling; it is created later', async () => {
    const bus = new FakeBus()
    bus.failEnsure = true
    const h = await harness({ bus })
    h.reader.pulls.set(825, pull())
    expect((await h.runtime.route(hookRequest(prPayload()))).status).toBe(202)
    await drain(h)
    expect(h.runtime.readiness()).toMatchObject({ ready: false, checks: { stream: false, nats: true, spool: true } })
    expect((await h.runtime.route(new Request('http://bridge.test/readyz'))).status).toBe(503)
    bus.failEnsure = false
    h.clock.t += 3_600_000
    await drain(h)
    expect(bus.stored.size).toBe(1)
    expect(h.runtime.readiness().ready).toBe(true)
  })

  test('the spool survives a process restart: a delivery accepted before the restart is published after it', async () => {
    const spoolPath = join(dir, 'restart', 'spool.sqlite3')
    const first = await harness({ spoolPath })
    first.reader.pulls.set(825, pull())
    expect((await first.runtime.route(hookRequest(prPayload()))).status).toBe(202)
    first.spool.close()
    const reader = new FakeReader()
    reader.pulls.set(825, pull())
    const second = await harness({ spoolPath, reader })
    await drain(second)
    expect(second.bus.stored.size).toBe(1)
  })

  test('an envelope over the size bound is refused, alerted and never published', async () => {
    const h = await harness({ config: { [BRIDGE_TUNABLE_FIELDS.maxEnvelopeBytes.key]: 1_024, [BRIDGE_TUNABLE_FIELDS.maxLabels.key]: 100 } })
    h.reader.pulls.set(825, pull({ labels: Array.from({ length: 60 }, (_, i) => `label-${i}-${'x'.repeat(20)}`) }))
    await h.runtime.route(hookRequest(prPayload()))
    await drain(h)
    expect(h.bus.stored.size).toBe(0)
    expect(rows(h).outboxRefused).toBe(1)
    expect(h.metrics.get('sdlc_bridge_alerts_total', { reason: 'envelope_too_large' })).toBe(1)
  })

  test('a typical envelope stays under the default bound', async () => {
    const h = await harness()
    h.reader.pulls.set(825, pull({ labels: Array.from({ length: 20 }, (_, i) => `label-${i}`) }))
    await h.runtime.route(hookRequest(prPayload()))
    await drain(h)
    const payload = [...h.bus.stored.values()][0].payload
    expect(payload.byteLength).toBeLessThan(6_144)
  })

  test('a review delivery publishes the review with its id and reviewed commit', async () => {
    const h = await harness()
    h.reader.pulls.set(825, pull())
    await h.runtime.route(hookRequest(prPayload()))
    await drain(h)
    h.reader.reviews.set(825, [{ id: 8466, state: 'APPROVED', reviewer: 'agent-code-reviewer', commitId: 'a'.repeat(40), official: true, stale: false, dismissed: false, submittedAt: '2026-11-10T03:30:00Z', updatedAt: null }])
    await h.runtime.route(hookRequest(prPayload(), { eventType: 'pull_request_review_approved' }))
    await drain(h)
    const review = h.bus.envelopes().find((e) => e.event_type === 'review.approved')
    expect(review?.review).toMatchObject({ id: 8466, commit_id: 'a'.repeat(40), state: 'APPROVED' })
    expect([...h.bus.stored.values()].map((m) => m.subject)).toContain('forgejo.v1.sample-owner.alloyium.pr.825.review.approved')
  })

  test('a forged push body with another repository id publishes nothing and stores no state', async () => {
    const h = await harness()
    h.reader.branches.set('main', 'f'.repeat(40))
    h.reader.repos.set('sample-owner/other', { id: 456, fullName: 'sample-owner/other' })
    const forged = { ref: 'refs/heads/main', repository: { id: 123, full_name: 'sample-owner/other', name: 'other' } }
    expect((await h.runtime.route(hookRequest(forged, { eventType: 'push' }))).status).toBe(202)
    await drain(h)
    expect(h.bus.stored.size).toBe(0)
    expect(h.spool.get()!.getObserved(123, 'ref:refs/heads/main')).toBeNull()
    expect(h.metrics.get('sdlc_bridge_observe_total', { outcome: 'repo_mismatch' })).toBe(1)
    const genuine = { ref: 'refs/heads/main', repository: { id: 456, full_name: 'sample-owner/other', name: 'other' } }
    await h.runtime.route(hookRequest(genuine, { eventType: 'push' }))
    await drain(h)
    expect(h.bus.envelopes().map((e) => [e.event_type, e.repo.id, e.repo.full_name])).toEqual([['ref.pushed', 456, 'sample-owner/other']])
  })

  test('without the Forgejo URL the worker waits and the receiver still accepts', async () => {
    const h = await harness({ config: { [BRIDGE_SETTING_KEYS.forgejoUrl]: undefined } })
    expect((await h.runtime.route(hookRequest(prPayload()))).status).toBe(202)
    expect(await h.runtime.worker.runOnce()).toBe('not_ready')
    expect(h.runtime.readiness().missing_config).toEqual([BRIDGE_SETTING_KEYS.forgejoUrl])
  })
})

describe('configuration and observability', () => {
  test('a changed filter and hook path apply on refresh, with no restart', async () => {
    const h = await harness()
    const other = { id: 5, full_name: 'examplepartner/site', name: 'site' }
    expect(await (await h.runtime.route(hookRequest(prPayload(1, other)))).json()).toMatchObject({ result: 'repo_filtered' })
    await h.setConfig({ [BRIDGE_SETTING_KEYS.observeOrgs]: ['sample-owner', 'examplepartner'], [BRIDGE_SETTING_KEYS.hookPath]: '/hooks/v2' })
    expect((await h.runtime.route(hookRequest(prPayload(1, other)))).status).toBe(404)
    expect(await (await h.runtime.route(hookRequest(prPayload(1, other), { path: '/hooks/v2' }))).json()).toMatchObject({ result: 'accepted' })
  })

  test('/healthz, /readyz and /metrics answer', async () => {
    const h = await harness()
    h.reader.pulls.set(825, pull())
    await h.runtime.route(hookRequest(prPayload()))
    await drain(h)
    expect((await h.runtime.route(new Request('http://bridge.test/healthz'))).status).toBe(200)
    const ready = await h.runtime.route(new Request('http://bridge.test/readyz'))
    expect(ready.status).toBe(200)
    expect(await ready.json()).toMatchObject({ ok: true, checks: { spool: true, nats: true, stream: true, hmac_secret: true, forgejo_token: true, signing_key: true, config: true } })
    const text = await (await h.runtime.route(new Request('http://bridge.test/metrics'))).text()
    expect(text).toContain('sdlc_bridge_webhook_total{result="accepted"} 1')
    expect(text).toContain('sdlc_events_total{type="pr.opened",via="webhook"} 1')
    expect(text).toContain('sdlc_bridge_spool_rows{state="processed"} 1')
    expect(text).toMatch(/sdlc_bridge_api_latency_seconds_count|sdlc_bridge_publish_total/)
  })

  test('no secret, token or key value reaches a log line', async () => {
    const h = await harness()
    const reader = h.reader
    reader.pulls.set(825, pull())
    await h.runtime.route(hookRequest(prPayload()))
    await h.runtime.route(hookRequest(prPayload(), { secret: 'wrong' }))
    await h.runtime.route(hookRequest(null, { rawBody: '{bad' }))
    reader.down = true
    await h.runtime.route(hookRequest(prPayload(826)))
    await drain(h)
    reader.down = false
    h.clock.t += 3_600_000
    await drain(h)
    const seed = (await Bun.file(join(dir, 'signing.seed')).text()).trim()
    const all = h.logs.join('\n')
    expect(h.logs.length).toBeGreaterThan(3)
    for (const secret of [HMAC_SECRET, NEXT_SECRET, FORGEJO_TOKEN, seed, 'secret title text']) expect(all).not.toContain(secret)
  })
})

describe('signing identity', () => {
  test('a seed and a public key of two identities never sign, are logged once, and recover when fixed', async () => {
    const h = await harness()
    const other = await generateIdentity()
    writeFileSync(join(dir, 'signing.pub'), base64File(other.pub))
    const log: string[] = []
    const source = new SignerSource('forgejo-event-bridge', new SecretFile(join(dir, 'signing.seed')), new SecretFile(join(dir, 'signing.pub')), createBridgeLog((line) => log.push(line), () => 'debug'))
    expect(await source.get()).toBeNull()
    expect(await source.get()).toBeNull()
    expect(log.filter((line) => line.includes('signing_key_pair_mismatch'))).toHaveLength(1)
    // A materializer replaces the file atomically (new inode).
    writeFileSync(join(dir, 'signing.pub.new'), base64File(h.pub))
    renameSync(join(dir, 'signing.pub.new'), join(dir, 'signing.pub'))
    expect((await source.get())?.publisher).toBe('forgejo-event-bridge')
  })
})

describe('spool maintenance', () => {
  test('intake stays fast while a large over-cap prune runs (the prune yields between bounded steps)', async () => {
    const cap = 1_048_576
    const h = await harness({ config: { [BRIDGE_TUNABLE_FIELDS.spoolMaxBytes.key]: cap, [BRIDGE_TUNABLE_FIELDS.pruneBatchRows.key]: 50 } })
    const spool = h.spool.get()!
    const body = new Uint8Array(4_096)
    const db = (spool as unknown as { db: { transaction: (fn: () => void) => () => void } }).db
    db.transaction(() => {
      for (let i = 0; i < 5_000; i++) {
        spool.recordDelivery({ deliveryUuid: `00000000-0000-4000-8000-${String(i).padStart(12, '0')}`, receivedAt: T0 - 60_000 + i, event: 'push', eventType: 'push', repoId: 123, repoFullName: 'sample-owner/alloyium', object: 'ref:refs/heads/x', hintKind: 'push', body, bodyBytes: body.byteLength, state: 'processed', reason: 'changed' })
      }
    })()
    let done = false
    const pruning = h.runtime.maintain().then(() => { done = true })
    const latencies: number[] = []
    let acceptedDuringPrune = 0
    for (let i = 0; i < 10_000 && !done; i++) {
      // A delivery arrives as its own I/O task, as it does on the listener.
      await new Promise((resolve) => setTimeout(resolve, 0))
      const started = performance.now()
      const res = await h.runtime.route(hookRequest(prPayload()))
      latencies.push(performance.now() - started)
      if (res.status === 202 && !done) acceptedDuringPrune++
    }
    await pruning
    expect(acceptedDuringPrune).toBeGreaterThanOrEqual(3)
    expect(Math.max(...latencies)).toBeLessThan(2_000)
    const stats = h.spool.get()!.stats(h.clock.t)
    expect(stats.bodyBytes).toBeLessThanOrEqual(cap)
    expect(stats.inbox.pending).toBe(acceptedDuringPrune + latencies.length - acceptedDuringPrune)
  })
})
