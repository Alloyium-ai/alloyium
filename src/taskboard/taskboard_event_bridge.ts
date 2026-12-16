#!/usr/bin/env bun
import { connect, credsAuthenticator, nkeyAuthenticator, type NatsConnection, type JetStreamClient } from 'nats'
import { RedisClient } from 'bun'
import {
  busRetryPolicyOf,
  classifyBusFault,
  describeFault,
  lastGoodRecoveryPolicy,
  retryBusStep,
  type BusRetryDeps,
  type PolicyReader,
  type RecoveryPolicySource,
} from '../transport/bus_startup_retry.ts'
import { runtimeConfigResolverFromRedis } from '../runtime/runtime_config_consumer.ts'
import type { RuntimeConfigRedis } from '../runtime/runtime_config_projection.ts'
import type { RuntimeConfigResolver } from '../runtime/runtime_config_plane.ts'
import { readWorkerRecoveryPolicy } from '../workers/worker_recovery_policy.ts'
import {
  DEFAULT_TASKBOARD_WEBHOOK_MAX_SKEW_MS,
  TASKBOARD_EVENT_STREAM,
  TASKBOARD_EVENT_SUBJECT,
  buildTaskboardSubject,
  normalizeTaskboardPayload,
  resolveTaskboardEventBridgeSecret,
  taskboardWebhookHeaders,
  verifyTaskboardWebhookSignature,
  type TaskboardEventEnvelope,
} from './taskboard_event_core.ts'

const enc = new TextEncoder()

/**
 * The bridge's own name: its NATS client name and its subject on the configuration plane (rows with
 * subject `*` apply to it too). An identity, not a tunable.
 */
export const TASKBOARD_EVENT_BRIDGE_COMPONENT = 'taskboard-event-bridge'

export type TaskboardPublishAck = {
  stream?: string
  seq?: number
  duplicate?: boolean
}

export interface TaskboardEventPublisher {
  ensureStream(): Promise<void>
  publish(subject: string, payload: Uint8Array, opts: { msgID: string }): Promise<TaskboardPublishAck>
  close?(): Promise<void>
}

export type TaskboardEventBridgeOptions = {
  secret: string
  publisher: TaskboardEventPublisher
  maxSkewMs?: number
  nowMs?: () => number
  taskboardUrl?: string | null
  defaultOrgId?: number
  defaultProjectId?: number
}

export class TaskboardEventBridge {
  private ready: Promise<void> | null = null
  private maxSkewMs: number
  private nowMs: () => number
  private taskboardUrl: string | null
  private defaultOrgId: number
  private defaultProjectId: number

  constructor(private opts: TaskboardEventBridgeOptions) {
    this.maxSkewMs = opts.maxSkewMs ?? envNumber('TASKBOARD_WEBHOOK_MAX_SKEW_MS', DEFAULT_TASKBOARD_WEBHOOK_MAX_SKEW_MS)
    this.nowMs = opts.nowMs ?? Date.now
    this.taskboardUrl = opts.taskboardUrl ?? process.env.TASKBOARD_URL ?? null
    this.defaultOrgId = opts.defaultOrgId ?? Number(process.env.TASKBOARD_EVENT_DEFAULT_ORG_ID ?? 1)
    this.defaultProjectId = opts.defaultProjectId ?? Number(process.env.TASKBOARD_EVENT_DEFAULT_PROJECT_ID ?? 1)
  }

  ensureReady(): Promise<void> {
    this.ready ??= this.opts.publisher.ensureStream().catch((err) => {
      this.ready = null
      throw err
    })
    return this.ready
  }

  async handleRequest(req: Request): Promise<Response> {
    const url = new URL(req.url)
    if (req.method === 'GET' && url.pathname === '/healthz') {
      return json({ ok: true, service: 'taskboard-event-bridge' })
    }
    if (req.method === 'GET' && url.pathname === '/readyz') {
      try {
        await this.ensureReady()
        return json({ ok: true, stream: TASKBOARD_EVENT_STREAM, subject: TASKBOARD_EVENT_SUBJECT })
      } catch (err) {
        return json({ ok: false, error: 'stream_unavailable', detail: describeError(err) }, { status: 503 })
      }
    }
    if (url.pathname !== '/api/webhooks/taskboard') return json({ ok: false, error: 'not_found' }, { status: 404 })
    if (req.method !== 'POST') return json({ ok: false, error: 'method_not_allowed' }, { status: 405, headers: { allow: 'POST' } })

    const rawBody = new Uint8Array(await req.arrayBuffer())
    const headers = taskboardWebhookHeaders(req.headers)
    if (!headers.eventType?.trim()) return json({ ok: false, error: 'missing_event_header' }, { status: 401 })

    const verified = verifyTaskboardWebhookSignature({
      secret: this.opts.secret,
      signature: headers.signature,
      timestamp: headers.timestamp,
      deliveryId: headers.deliveryId,
      rawBody,
      nowMs: this.nowMs,
      maxSkewMs: this.maxSkewMs,
    })
    if (!verified.ok) return json({ ok: false, error: verified.reason }, { status: verified.status })

    let decoded: unknown
    try {
      decoded = JSON.parse(new TextDecoder().decode(rawBody))
    } catch {
      return json({ ok: false, error: 'bad_json' }, { status: 400 })
    }

    let envelope: TaskboardEventEnvelope
    try {
      envelope = normalizeTaskboardPayload(decoded, {
        taskboardUrl: this.taskboardUrl,
        defaultOrgId: this.defaultOrgId,
        defaultProjectId: this.defaultProjectId,
        nowMs: this.nowMs,
      })
    } catch (err) {
      return json({ ok: false, error: 'bad_payload', detail: describeError(err) }, { status: 400 })
    }
    if (headers.eventType.trim() !== envelope.event_type) {
      return json({ ok: false, error: 'event_type_mismatch' }, { status: 400 })
    }

    const subject = buildTaskboardSubject(envelope)
    try {
      await this.ensureReady()
      const ack = await this.opts.publisher.publish(subject, enc.encode(JSON.stringify(envelope)), { msgID: envelope.event_id })
      return json({ ok: true, event_id: envelope.event_id, subject, stream: ack.stream, seq: ack.seq, duplicate: ack.duplicate === true }, { status: 202 })
    } catch (err) {
      // The stream may have vanished (NATS restarted and could not reload it): the next request
      // re-runs ensureStream instead of trusting a stale ready state.
      this.ready = null
      console.error('[taskboard-event-bridge] publish failed', describeError(err))
      return json({ ok: false, error: 'publish_failed', detail: describeError(err) }, { status: 503 })
    }
  }
}

export type NatsTaskboardEventPublisherOptions = {
  natsUrl?: string
  stream?: string
  subject?: string
  publishTimeoutMs?: number
  streamMaxAgeNs?: number
  duplicateWindowNs?: number
  maxMsgSize?: number
}

export class NatsTaskboardEventPublisher implements TaskboardEventPublisher {
  private js: JetStreamClient
  private stream: string
  private subject: string
  private publishTimeoutMs: number
  private streamMaxAgeNs: number
  private duplicateWindowNs: number
  private maxMsgSize: number

  constructor(private nc: NatsConnection, opts: NatsTaskboardEventPublisherOptions = {}) {
    this.js = nc.jetstream()
    this.stream = opts.stream ?? TASKBOARD_EVENT_STREAM
    this.subject = opts.subject ?? TASKBOARD_EVENT_SUBJECT
    this.publishTimeoutMs = opts.publishTimeoutMs ?? Number(process.env.TASKBOARD_EVENT_PUBLISH_TIMEOUT_MS ?? 10_000)
    this.streamMaxAgeNs = opts.streamMaxAgeNs ?? Number(process.env.TASKBOARD_EVENT_STREAM_MAX_AGE_NS ?? 7 * 24 * 60 * 60 * 1_000_000_000)
    this.duplicateWindowNs = opts.duplicateWindowNs ?? Number(process.env.TASKBOARD_EVENT_DUPLICATE_WINDOW_NS ?? 24 * 60 * 60 * 1_000_000_000)
    this.maxMsgSize = opts.maxMsgSize ?? Number(process.env.TASKBOARD_EVENT_MAX_MSG_SIZE ?? 262_144)
  }

  async ensureStream(): Promise<void> {
    const jsm = await this.nc.jetstreamManager()
    try {
      const info: any = await jsm.streams.info(this.stream)
      const subjects = new Set<string>(info.config?.subjects ?? [])
      if (!subjects.has(this.subject)) {
        subjects.add(this.subject)
        await jsm.streams.update(this.stream, { ...info.config, subjects: [...subjects] })
      }
    } catch (err) {
      if (!isNotFound(err)) throw err
      await jsm.streams.add({
        name: this.stream,
        subjects: [this.subject],
        storage: 'file',
        retention: 'limits',
        discard: 'old',
        max_age: this.streamMaxAgeNs,
        max_msg_size: this.maxMsgSize,
        duplicate_window: this.duplicateWindowNs,
      } as any)
    }
  }

  async publish(subject: string, payload: Uint8Array, opts: { msgID: string }): Promise<TaskboardPublishAck> {
    const ack: any = await this.js.publish(subject, payload, { msgID: opts.msgID, timeout: this.publishTimeoutMs } as any)
    return { stream: ack.stream, seq: ack.seq, duplicate: ack.duplicate === true }
  }

  async close(): Promise<void> {
    await this.nc.drain()
  }

  isClosed(): boolean {
    return this.nc.isClosed()
  }
}

/**
 * A publisher that opens its NATS connection on first use and again after the connection closed.
 * The bridge can then listen before NATS is reachable and answer 503 until it is.
 * One connect runs at a time; concurrent callers share it.
 */
export class LazyNatsTaskboardEventPublisher implements TaskboardEventPublisher {
  private current: NatsTaskboardEventPublisher | null = null
  private connecting: Promise<NatsTaskboardEventPublisher> | null = null

  constructor(
    private connectNats: () => Promise<NatsConnection>,
    private opts: NatsTaskboardEventPublisherOptions = {},
  ) {}

  private publisher(): Promise<NatsTaskboardEventPublisher> {
    if (this.current && !this.current.isClosed()) return Promise.resolve(this.current)
    this.connecting ??= this.connectNats()
      .then((nc) => (this.current = new NatsTaskboardEventPublisher(nc, this.opts)))
      .finally(() => { this.connecting = null })
    return this.connecting
  }

  async ensureStream(): Promise<void> {
    await (await this.publisher()).ensureStream()
  }

  async publish(subject: string, payload: Uint8Array, opts: { msgID: string }): Promise<TaskboardPublishAck> {
    return (await this.publisher()).publish(subject, payload, opts)
  }

  async close(): Promise<void> {
    await this.current?.close()
  }
}

/** Open the bridge's NATS connection (URL and credentials from the environment). */
export async function connectTaskboardEventNats(opts: NatsTaskboardEventPublisherOptions = {}): Promise<NatsConnection> {
  const natsUrl = opts.natsUrl ?? process.env.NATS_URL ?? 'nats://127.0.0.1:4222'
  const connOpts: any = { servers: natsUrl, name: TASKBOARD_EVENT_BRIDGE_COMPONENT, reconnect: true, maxReconnectAttempts: -1 }
  const credsPath = process.env.TASKBOARD_EVENT_BRIDGE_NATS_CREDS ?? process.env.NATS_CREDS
  const nkeyPath = process.env.TASKBOARD_EVENT_BRIDGE_NATS_NKEY ?? process.env.NATS_NKEY
  if (nkeyPath) connOpts.authenticator = nkeyAuthenticator(enc.encode((await Bun.file(nkeyPath).text()).trim()))
  else if (credsPath) connOpts.authenticator = credsAuthenticator(await Bun.file(credsPath).bytes())
  return connect(connOpts)
}

export async function createNatsTaskboardEventPublisher(opts: NatsTaskboardEventPublisherOptions = {}): Promise<NatsTaskboardEventPublisher> {
  return new NatsTaskboardEventPublisher(await connectTaskboardEventNats(opts), opts)
}

/**
 * Ensure the stream in the background until it exists. A bus fault (NATS down, err 10047, stream
 * not found) waits and retries; the HTTP server keeps answering 503 meanwhile. A fault that no
 * retry can fix is logged once; every webhook and /readyz call still retries ensureStream itself.
 */
export async function warmTaskboardEventStream(bridge: Pick<TaskboardEventBridge, 'ensureReady'>, deps: BusRetryDeps): Promise<'ready' | 'failed'> {
  try {
    await retryBusStep('ensure_stream', () => bridge.ensureReady(), deps)
    deps.log('stream_ready')
    return 'ready'
  } catch (err) {
    deps.log(`stream_unavailable kind=${classifyBusFault(err)} cause=${describeFault(err, deps.causeMaxChars)}`)
    return 'failed'
  }
}

/** Longest fault text in one bridge log line. A display bound, not an operational limit. */
const LOG_CAUSE_MAX_CHARS = 300

/**
 * The configuration-plane resolver of the bridge, on its own Redis connection (`REDIS_URL`, opened
 * on first use). Null while `REDIS_URL` is unset or the bridge is not enrolled (no deployment id);
 * then `readWorkerRecoveryPolicy` reports `source=defaults`.
 */
export function bridgePlaneResolver(
  env: Record<string, string | undefined>,
  makeRedis: (url: string) => Pick<RuntimeConfigRedis, 'get'> = (url) => new RedisClient(url),
): () => RuntimeConfigResolver | null {
  let redis: Pick<RuntimeConfigRedis, 'get'> | undefined
  return () => {
    const url = env.REDIS_URL?.trim()
    if (!url) return null
    redis ??= makeRedis(url)
    return runtimeConfigResolverFromRedis(redis, env)
  }
}

/** Read the worker recovery policy of the bridge from the plane (ticket 13656, review 8864 K1). */
export function bridgePolicyReader(resolver: () => RuntimeConfigResolver | null): PolicyReader {
  return async () => readWorkerRecoveryPolicy(resolver(), TASKBOARD_EVENT_BRIDGE_COMPONENT)
}

/**
 * Bridge retry dependencies. The bounds are the plane keys `worker.recovery.bus_retry_*`, read on
 * every retry through the last good policy: a plane change applies to the next delay without a
 * restart; a failed, hung or refused read keeps the last good bounds and logs the cause.
 */
export function bridgeBusRetryDeps(log: (line: string) => void, read: PolicyReader | null): BusRetryDeps & { recovery: RecoveryPolicySource } {
  const recovery = lastGoodRecoveryPolicy(read, log)
  return { policy: busRetryPolicyOf(recovery), recovery, log, causeMaxChars: LOG_CAUSE_MAX_CHARS }
}

export type StartTaskboardEventBridgeDeps = {
  publisher?: TaskboardEventPublisher
  retry?: BusRetryDeps
  port?: number
}

/**
 * Listen first, then ensure the stream in the background. Only a missing HMAC secret
 * still ends the process: no retry can supply it.
 */
export async function startTaskboardEventBridge(deps: StartTaskboardEventBridgeDeps = {}): Promise<{
  server: ReturnType<typeof Bun.serve>
  bridge: TaskboardEventBridge
  publisher: TaskboardEventPublisher
  warm: Promise<'ready' | 'failed'>
}> {
  const secret = await resolveTaskboardEventBridgeSecret()
  if (!secret) throw new Error('missing TASKBOARD_EVENT_BRIDGE_HMAC_SECRET or TASKBOARD_EVENT_BRIDGE_HMAC_SECRET_FILE')
  const publisher = deps.publisher ?? new LazyNatsTaskboardEventPublisher(() => connectTaskboardEventNats())
  const bridge = new TaskboardEventBridge({ secret, publisher })
  const server = Bun.serve({
    hostname: process.env.TASKBOARD_EVENT_BRIDGE_HOST ?? '0.0.0.0',
    port: deps.port ?? Number(process.env.TASKBOARD_EVENT_BRIDGE_PORT ?? 18889),
    fetch: (req) => bridge.handleRequest(req),
  })
  console.error(`[taskboard-event-bridge] listening on ${server.hostname}:${server.port}`)
  const retry = deps.retry ?? bridgeBusRetryDeps(
    (line) => console.error(`[${TASKBOARD_EVENT_BRIDGE_COMPONENT}] ${line}`),
    bridgePolicyReader(bridgePlaneResolver(process.env)),
  )
  const warm = warmTaskboardEventStream(bridge, retry)
  return { server, bridge, publisher, warm }
}

function json(body: unknown, init: ResponseInit = {}): Response {
  return new Response(JSON.stringify(body), {
    ...init,
    headers: { 'content-type': 'application/json', ...(init.headers ?? {}) },
  })
}

function isNotFound(err: unknown): boolean {
  const text = describeError(err)
  return /not\s*found|404|stream.*does not exist/i.test(text)
}

function describeError(err: unknown): string {
  if (err instanceof Error) return err.message
  return String(err)
}

function envNumber(name: string, fallback: number): number {
  const n = Number(process.env[name])
  return Number.isFinite(n) && n >= 0 ? n : fallback
}

if (import.meta.main) {
  const runtime = await startTaskboardEventBridge()
  for (const sig of ['SIGINT', 'SIGTERM'] as const) {
    process.on(sig, async () => {
      runtime.server.stop(true)
      await runtime.publisher.close?.().catch(() => {})
      process.exit(0)
    })
  }
}
