#!/usr/bin/env bun
// forgejo-event-bridge (ticket 13658, design N6): receive Forgejo org and user webhooks, verify the
// HMAC, spool each delivery, observe the object through the Forgejo API, and publish one signed
// `forgejo.event.v1` envelope per change to the JetStream stream FORGEJO_EVENTS.
//
// The process starts its HTTP listener first and needs only its own disk to accept a delivery.
// NATS, the Forgejo API, the configuration plane and the secret files can each be absent: the
// bridge reports not ready, retries with backoff, and keeps every delivery. It does not exit for a
// recoverable fault, and no state needs an operator to clear it.
import { createResilientRedis } from '../transport/redis_client.ts'
import { runtimeConfigResolverFromRedis } from '../runtime/runtime_config_consumer.ts'
import { HttpForgejoReader, type ForgejoReader } from './forgejo_event_api.ts'
import {
  BRIDGE_TUNABLE_FIELDS,
  LiveBridgeConfig,
  SecretFile,
  missingRequiredSettings,
  planeConfigSource,
  readBridgeBootstrap,
  staticConfigSource,
  type BridgeBootstrap,
  type BridgeConfigSource,
  type SanitizedBridgeConfig,
} from './forgejo_event_config.ts'
import { createEnvelopeSigner, type EnvelopeSigner } from './forgejo_event_envelope.ts'
import { AlertTracker, BridgeMetrics, createBridgeLog, type BridgeLog } from './forgejo_event_metrics.ts'
import { NatsEventBus, backoffWithJitter, type EventBus } from './forgejo_event_nats.ts'
import { OutboxPublisher } from './forgejo_event_publisher.ts'
import { ForgejoWebhookReceiver, jsonResponse } from './forgejo_event_receiver.ts'
import { ForgejoEventSpool } from './forgejo_event_spool.ts'
import { ForgejoObserveWorker } from './forgejo_event_worker.ts'

// Probe paths are the fleet health-check convention (design 10.4), not tunables.
export const HEALTH_PATH = '/healthz'
export const READY_PATH = '/readyz'
export const METRICS_PATH = '/metrics'
// Unit conversion, not a tunable.
const MS_PER_SECOND = 1_000

/** Let pending I/O (HTTP requests) run before the next synchronous spool step. */
export function yieldToEventLoop(): Promise<void> {
  return new Promise((resolve) => setTimeout(resolve, 0))
}

/** Opens the spool, and opens it again later when the first open failed (for example a full disk). */
export class SpoolHolder {
  private spool: ForgejoEventSpool | null = null

  constructor(private readonly path: string, private readonly log: BridgeLog, private readonly open: (path: string) => ForgejoEventSpool = (p) => new ForgejoEventSpool(p)) {}

  get(): ForgejoEventSpool | null {
    return this.spool
  }

  tryOpen(): boolean {
    if (this.spool) return true
    try {
      this.spool = this.open(this.path)
      return true
    } catch (err) {
      this.log('error', 'forgejo_bridge_spool_open_failed', { error: (err as Error)?.message === 'spool_schema_mismatch' ? 'spool_schema_mismatch' : (err as Error)?.name ?? 'error' })
      return false
    }
  }

  close(): void {
    this.spool?.close()
    this.spool = null
  }
}

/** Builds the envelope signer from the identity files, and again when a file changes. */
export class SignerSource {
  private signer: EnvelopeSigner | null = null
  private seed: Uint8Array | null = null
  private pub: Uint8Array | null = null

  constructor(private readonly publisher: string, private readonly seedFile: SecretFile, private readonly pubFile: SecretFile, private readonly log: BridgeLog) {}

  /** The signer of the current files. A pair that failed once is tried again only after a file changes. */
  async get(): Promise<EnvelopeSigner | null> {
    const seed = this.seedFile.readBytes()
    const pub = this.pubFile.readBytes()
    if (!seed || !pub) {
      this.seed = this.pub = null
      return (this.signer = null)
    }
    if (seed === this.seed && pub === this.pub) return this.signer
    this.seed = seed
    this.pub = pub
    try {
      this.signer = await createEnvelopeSigner(this.publisher, seed, pub)
    } catch (err) {
      this.signer = null
      this.log('error', 'forgejo_bridge_signing_key_invalid', { error: (err as Error)?.message === 'signing_key_pair_mismatch' ? 'signing_key_pair_mismatch' : 'signing_key_unreadable' })
    }
    return this.signer
  }

  loaded(): boolean {
    return this.signer !== null
  }
}

export type ReadinessChecks = {
  spool: boolean
  nats: boolean
  stream: boolean
  hmac_secret: boolean
  forgejo_token: boolean
  signing_key: boolean
  config: boolean
}

export type BridgeRuntimeDeps = {
  bootstrap: Pick<BridgeBootstrap, 'publisherId'>
  config: LiveBridgeConfig
  spool: SpoolHolder
  hmac: SecretFile[]
  forgejoToken: SecretFile
  signer: SignerSource
  bus: EventBus
  metrics: BridgeMetrics
  log: BridgeLog
  alerts: AlertTracker
  now: () => number
  readerFactory?: (config: SanitizedBridgeConfig, token: SecretFile, metrics: BridgeMetrics) => ForgejoReader | null
}

/** Wakes a loop early (new spool row, new outbox row) or after its idle delay. */
export class Waker {
  private resolve: (() => void) | null = null
  private pending = false

  notify(): void {
    this.pending = true
    this.resolve?.()
  }

  wait(ms: number): Promise<void> {
    if (this.pending) { this.pending = false; return Promise.resolve() }
    return new Promise((resolve) => {
      const timer = setTimeout(done, ms)
      const self = this
      function done(): void { clearTimeout(timer); self.resolve = null; self.pending = false; resolve() }
      this.resolve = done
    })
  }
}

export function defaultReaderFactory(config: SanitizedBridgeConfig, token: SecretFile, metrics: BridgeMetrics): ForgejoReader | null {
  const baseUrl = config.settings.forgejoUrl
  if (!baseUrl || !token.readText()) return null
  const t = config.tunables
  return new HttpForgejoReader({
    baseUrl,
    token: () => token.readText(),
    timeoutMs: t.apiTimeoutMs,
    pageLimit: t.apiPageLimit,
    maxPages: t.apiMaxPages,
    onLatency: (ms, ok) => {
      metrics.inc('sdlc_bridge_api_requests_total', { result: ok ? 'ok' : 'error' })
      metrics.inc('sdlc_bridge_api_latency_seconds_sum', {}, ms / MS_PER_SECOND)
      metrics.inc('sdlc_bridge_api_latency_seconds_count')
      metrics.set('sdlc_bridge_api_last_latency_seconds', {}, ms / MS_PER_SECOND)
    },
  })
}

export class ForgejoEventBridgeRuntime {
  readonly receiver: ForgejoWebhookReceiver
  readonly worker: ForgejoObserveWorker
  readonly publisher: OutboxPublisher
  readonly workerWake = new Waker()
  readonly publisherWake = new Waker()
  private stopped = false

  constructor(private readonly deps: BridgeRuntimeDeps) {
    const config = () => deps.config.get()
    const spool = () => deps.spool.get()
    const shared = { config, spool, metrics: deps.metrics, log: deps.log, alerts: deps.alerts, now: deps.now }
    this.receiver = new ForgejoWebhookReceiver({ ...shared, secrets: () => this.secrets(), onAccepted: () => this.workerWake.notify() })
    const factory = deps.readerFactory ?? defaultReaderFactory
    this.worker = new ForgejoObserveWorker({ ...shared, reader: () => factory(config(), deps.forgejoToken, deps.metrics), signer: () => deps.signer.get(), onOutbox: () => this.publisherWake.notify() })
    this.publisher = new OutboxPublisher({ ...shared, bus: deps.bus })
  }

  /** The HMAC keys: the trimmed text of each readable secret file (a materialized file ends in a newline). */
  secrets(): Uint8Array[] {
    const encoder = new TextEncoder()
    return this.deps.hmac.map((file) => file.readText()).filter((text): text is string => text !== null).map((text) => encoder.encode(text))
  }

  async route(req: Request): Promise<Response> {
    const path = new URL(req.url).pathname
    if (path === HEALTH_PATH && req.method === 'GET') return jsonResponse(200, { ok: true, service: 'forgejo-event-bridge' })
    if (path === READY_PATH && req.method === 'GET') return this.readyResponse()
    if (path === METRICS_PATH && req.method === 'GET') return this.metricsResponse()
    const hookPath = this.deps.config.get().settings.hookPath
    if (!hookPath || path !== hookPath) return jsonResponse(404, { ok: false, error: 'not_found' })
    if (req.method !== 'POST') return jsonResponse(405, { ok: false, error: 'method_not_allowed' }, { allow: 'POST' })
    return this.receiver.handle(req)
  }

  readiness(): { ready: boolean; checks: ReadinessChecks; missing_config: string[] } {
    const config = this.deps.config.get()
    const missing = missingRequiredSettings(config.settings)
    const spool = this.deps.spool.get()
    const checks: ReadinessChecks = {
      spool: spool?.probeWritable(this.deps.now()) ?? false,
      nats: this.deps.bus.connected(),
      stream: this.publisher.streamPresent(),
      hmac_secret: this.secrets().length > 0,
      forgejo_token: this.deps.forgejoToken.readText() !== null,
      signing_key: this.deps.signer.loaded(),
      config: missing.length === 0,
    }
    return { ready: Object.values(checks).every(Boolean), checks, missing_config: missing }
  }

  private readyResponse(): Response {
    const state = this.readiness()
    for (const [check, ok] of Object.entries(state.checks)) this.deps.metrics.set('sdlc_bridge_ready', { check }, ok ? 1 : 0)
    return jsonResponse(state.ready ? 200 : 503, { ok: state.ready, ...state, config_revision: this.deps.config.currentRevision() })
  }

  /** Refresh the spool gauges, raise the stale-pending alert, and render the metrics. */
  refreshGauges(): void {
    const spool = this.deps.spool.get()
    if (!spool) return
    const now = this.deps.now()
    const stats = spool.stats(now)
    for (const [state, count] of Object.entries(stats.inbox)) this.deps.metrics.set('sdlc_bridge_spool_rows', { state }, count)
    this.deps.metrics.set('sdlc_bridge_spool_oldest_pending_seconds', {}, (stats.oldestPendingAgeMs ?? 0) / MS_PER_SECOND)
    this.deps.metrics.set('sdlc_bridge_spool_body_bytes', {}, stats.bodyBytes)
    this.deps.metrics.set('sdlc_bridge_outbox_rows', { state: 'pending' }, stats.outboxPending)
    this.deps.metrics.set('sdlc_bridge_outbox_rows', { state: 'refused' }, stats.outboxRefused)
    this.deps.metrics.set('sdlc_bridge_config_revision', {}, this.deps.config.currentRevision() ?? 0)
    const t = this.deps.config.get().tunables
    if ((stats.oldestPendingAgeMs ?? 0) > t.pendingAlertAgeMs) this.deps.alerts.condition('pending_stale', now, t.alertWindowMs)
    if (stats.bodyBytes > t.spoolMaxBytes) this.deps.alerts.condition('spool_over_cap', now, t.alertWindowMs)
  }

  private metricsResponse(): Response {
    this.refreshGauges()
    return new Response(this.deps.metrics.render(), { headers: { 'content-type': 'text/plain; version=0.0.4' } })
  }

  /**
   * Reopen the spool when it was unavailable, then prune it in bounded steps. Each step is one short
   * transaction of at most `sdlc.bridge.spool.prune_batch_rows` rows; between steps the loop yields to
   * the event loop, so a delivery waits for at most one step, never for the whole prune.
   */
  async maintain(): Promise<void> {
    if (!this.deps.spool.tryOpen()) return
    const spool = this.deps.spool.get() as ForgejoEventSpool
    const pruned = { inbox: 0, outbox: 0, steps: 0 }
    while (!this.stopped) {
      const t = this.deps.config.get().tunables
      const step = spool.pruneStep(this.deps.now(), t.spoolRetentionMs, t.spoolMaxBytes, t.pruneBatchRows)
      pruned.inbox += step.inbox
      pruned.outbox += step.outbox
      pruned.steps++
      if (!step.more) break
      await yieldToEventLoop()
    }
    if (pruned.inbox || pruned.outbox) this.deps.log('info', 'forgejo_bridge_spool_pruned', pruned)
    this.refreshGauges()
  }

  /** Run one loop body forever. A thrown fault is logged and retried after backoff; it never ends the loop. */
  private async loop(name: string, body: () => Promise<number>): Promise<void> {
    let faults = 0
    while (!this.stopped) {
      let delay: number
      try {
        delay = await body()
        faults = 0
      } catch (err) {
        faults++
        const t = this.deps.config.get().tunables
        delay = backoffWithJitter(faults, t.retryBaseMs, t.retryMaxMs)
        this.deps.log('error', 'forgejo_bridge_loop_fault', { loop: name, error: (err as Error)?.name ?? 'error', faults, delay_ms: delay })
        this.deps.alerts.record(`loop_fault_${name}`, this.deps.now(), t.alertWindowMs, t.alertThreshold)
      }
      if (delay > 0) await (name === 'worker' ? this.workerWake : name === 'publisher' ? this.publisherWake : new Waker()).wait(delay)
    }
  }

  start(): void {
    const tunables = () => this.deps.config.get().tunables
    void this.loop('config', async () => { await this.deps.config.refresh(); return tunables().configRefreshMs })
    void this.loop('worker', async () => {
      const result = await this.worker.runOnce()
      return result === 'idle' || result === 'not_ready' ? tunables().workerIdleMs : 0
    })
    void this.loop('publisher', async () => {
      const result = await this.publisher.runOnce()
      return result === 'published' ? 0 : tunables().workerIdleMs
    })
    void this.loop('maintenance', async () => { await this.maintain(); return tunables().pruneIntervalMs })
  }

  stop(): void {
    this.stopped = true
    this.workerWake.notify()
    this.publisherWake.notify()
  }
}

function configSource(bootstrap: BridgeBootstrap, env: Record<string, string | undefined>, log: BridgeLog): BridgeConfigSource {
  if (!bootstrap.redisUrl) {
    log('warn', 'forgejo_bridge_config_plane_absent', { reason: 'no_config_store_address' })
    return staticConfigSource({})
  }
  const redis = createResilientRedis(bootstrap.redisUrl, { label: 'forgejo-event-bridge' })
  const resolver = runtimeConfigResolverFromRedis(redis, env)
  if (!resolver) {
    log('warn', 'forgejo_bridge_config_plane_absent', { reason: 'consumer_not_enrolled' })
    return staticConfigSource({})
  }
  return planeConfigSource(resolver, bootstrap.publisherId)
}

export type StartedBridge = { server: ReturnType<typeof Bun.serve>; runtime: ForgejoEventBridgeRuntime; close: () => Promise<void> }

export type StartOptions = {
  /** Replace the configuration-plane source (tests and smoke checks); the default reads the plane. */
  configSource?: BridgeConfigSource
}

/** Wire the bridge from the bootstrap environment and start it. The listener starts before any dependency. */
export function startForgejoEventBridge(bootstrap: BridgeBootstrap, env: Record<string, string | undefined> = process.env, options: StartOptions = {}): StartedBridge {
  let config: LiveBridgeConfig | null = null
  const log = createBridgeLog((line) => process.stderr.write(`${line}\n`), () => config?.get().settings.logLevel ?? 'info')
  const metrics = new BridgeMetrics()
  const alerts = new AlertTracker((reason, count) => {
    metrics.inc('sdlc_bridge_alerts_total', { reason })
    log('error', 'forgejo_bridge_alert', { reason, count })
  })
  config = new LiveBridgeConfig(options.configSource ?? configSource(bootstrap, env, log), log)
  const live = config
  const spool = new SpoolHolder(bootstrap.spoolPath, log)
  spool.tryOpen()
  const credsFile = new SecretFile(bootstrap.natsCredsFile)
  const bus = new NatsEventBus({ url: bootstrap.natsUrl, name: bootstrap.publisherId, creds: () => credsFile.readBytes(), retry: () => ({ baseMs: live.get().tunables.retryBaseMs, maxMs: live.get().tunables.retryMaxMs }), log })
  const runtime = new ForgejoEventBridgeRuntime({
    bootstrap,
    config: live,
    spool,
    hmac: [new SecretFile(bootstrap.hmacSecretFile), new SecretFile(bootstrap.hmacSecretNextFile)],
    forgejoToken: new SecretFile(bootstrap.forgejoTokenFile),
    signer: new SignerSource(bootstrap.publisherId, new SecretFile(bootstrap.signingKeyFile), new SecretFile(bootstrap.signingPubFile), log),
    bus,
    metrics,
    log,
    alerts,
    now: Date.now,
  })
  // Backstop only: the receiver enforces the live `sdlc.bridge.max_body_bytes`; Bun refuses anything
  // above the largest value that key may take.
  const server = Bun.serve({
    hostname: bootstrap.listenHost,
    port: bootstrap.listenPort,
    maxRequestBodySize: BRIDGE_TUNABLE_FIELDS.maxBodyBytes.max,
    fetch: (req) => runtime.route(req),
  })
  log('info', 'forgejo_bridge_listening', { host: bootstrap.listenHost, port: server.port })
  bus.start()
  runtime.start()
  const close = async () => {
    runtime.stop()
    server.stop(false)
    await bus.close()
    spool.close()
  }
  return { server, runtime, close }
}

if (import.meta.main) {
  const boot = readBridgeBootstrap(process.env)
  if (!boot.ok) {
    process.stderr.write(`${JSON.stringify({ level: 'error', service: 'forgejo-event-bridge', event: 'forgejo_bridge_bootstrap_invalid', errors: boot.errors })}\n`)
    process.exit(2)
  }
  const started = startForgejoEventBridge(boot.bootstrap, process.env)
  const report = (event: string) => (err: unknown) => process.stderr.write(`${JSON.stringify({ level: 'error', service: 'forgejo-event-bridge', event, error: (err as Error)?.name ?? 'error' })}\n`)
  process.on('unhandledRejection', report('forgejo_bridge_unhandled_rejection'))
  process.on('uncaughtException', report('forgejo_bridge_uncaught_exception'))
  for (const signal of ['SIGINT', 'SIGTERM'] as const) {
    process.on(signal, async () => {
      await started.close().catch(() => {})
      process.exit(0)
    })
  }
}
