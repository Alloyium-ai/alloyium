// JetStream side of the forgejo-event-bridge (ticket 13658, design 3.7 and 10.1).
// The connection is supervised: a closed or failed connection is retried with capped backoff and
// jitter, and the process never exits for a bus fault. The stream has explicit limits from the
// configuration plane; with no `max_bytes` a stream would reserve the free disk.
import { connect, credsAuthenticator, DiscardPolicy, nanos, RetentionPolicy, StorageType, type ConnectionOptions, type NatsConnection, type StreamConfig } from 'nats'
import { FORGEJO_EVENT_STREAM, FORGEJO_EVENT_SUBJECTS } from './forgejo_event_envelope.ts'
import type { BridgeLog } from './forgejo_event_metrics.ts'

export type StreamLimits = { maxAgeMs: number; maxBytes: number; maxMsgBytes: number; duplicateWindowMs: number; replicas: number }
export type StreamEnsureResult = 'created' | 'updated' | 'present' | 'drift'
export type PublishAck = { stream: string | null; streamSeq: number | null; duplicate: boolean }

export interface EventBus {
  connected(): boolean
  ensureStream(limits: StreamLimits, manage: boolean): Promise<StreamEnsureResult>
  publish(subject: string, payload: Uint8Array, msgID: string, timeoutMs: number): Promise<PublishAck>
  close(): Promise<void>
}

/** The stream is absent and the bridge may not create it (`sdlc.bridge.stream.manage=false`). */
export class StreamAbsentError extends Error {
  constructor() {
    super('stream_absent')
    this.name = 'StreamAbsentError'
  }
}

export function desiredStreamConfig(limits: StreamLimits): Partial<StreamConfig> {
  return {
    name: FORGEJO_EVENT_STREAM,
    subjects: [FORGEJO_EVENT_SUBJECTS],
    storage: StorageType.File,
    retention: RetentionPolicy.Limits,
    discard: DiscardPolicy.Old,
    max_age: nanos(limits.maxAgeMs),
    max_bytes: limits.maxBytes,
    max_msg_size: limits.maxMsgBytes,
    duplicate_window: nanos(limits.duplicateWindowMs),
    num_replicas: limits.replicas,
  }
}

const DRIFT_FIELDS = ['storage', 'retention', 'discard', 'max_age', 'max_bytes', 'max_msg_size', 'duplicate_window', 'num_replicas'] as const

/** Fields where the live stream differs from the configured one. */
export function streamDrift(current: Partial<StreamConfig>, desired: Partial<StreamConfig>): string[] {
  const drift: string[] = DRIFT_FIELDS.filter((field) => current[field] !== desired[field])
  if (!(current.subjects ?? []).includes(FORGEJO_EVENT_SUBJECTS)) drift.push('subjects')
  return drift
}

export function isStreamNotFound(err: unknown): boolean {
  const apiCode = (err as { api_error?: { err_code?: number } })?.api_error?.err_code
  // 10059 is the JetStream API error code "stream not found".
  return apiCode === 10059 || /stream not found/i.test(String((err as Error)?.message ?? err))
}

/** Doubling delay with full jitter above the base, never above the cap. */
export function backoffWithJitter(attempt: number, baseMs: number, maxMs: number, random: () => number = Math.random): number {
  const exponent = Math.max(0, Math.min(Math.trunc(attempt) - 1, 30))
  const ceiling = Math.min(maxMs, baseMs * 2 ** exponent)
  return Math.round(baseMs + random() * Math.max(0, ceiling - baseMs))
}

export type NatsEventBusOptions = {
  url: string
  name: string
  creds: () => Uint8Array | null
  retry: () => { baseMs: number; maxMs: number }
  log: BridgeLog
  connectImpl?: (opts: ConnectionOptions) => Promise<NatsConnection>
  sleep?: (ms: number) => Promise<void>
}

export class NatsEventBus implements EventBus {
  private nc: NatsConnection | null = null
  private isConnected = false
  private stopped = false
  private readonly connectImpl: (opts: ConnectionOptions) => Promise<NatsConnection>
  private readonly sleep: (ms: number) => Promise<void>

  constructor(private readonly opts: NatsEventBusOptions) {
    this.connectImpl = opts.connectImpl ?? connect
    this.sleep = opts.sleep ?? ((ms) => new Promise((resolve) => setTimeout(resolve, ms)))
  }

  connected(): boolean {
    return this.isConnected && this.nc !== null
  }

  /** Start the connection supervisor. It runs until close(). */
  start(): void {
    void this.supervise()
  }

  private connectionOptions(): ConnectionOptions {
    const options: ConnectionOptions = { servers: this.opts.url, name: this.opts.name, reconnect: true, maxReconnectAttempts: -1, waitOnFirstConnect: true }
    const creds = this.opts.creds()
    if (creds) options.authenticator = credsAuthenticator(creds)
    return options
  }

  private async watchStatus(nc: NatsConnection): Promise<void> {
    for await (const status of nc.status()) {
      const type = String(status.type)
      if (type === 'disconnect') this.isConnected = false
      if (type === 'reconnect') this.isConnected = true
      // Transitions are worth a line; the retry ticks between them are debug detail.
      const level = type === 'disconnect' ? 'warn' : type === 'reconnect' ? 'info' : 'debug'
      this.opts.log(level, 'forgejo_bridge_nats_status', { status: type })
    }
  }

  private async supervise(): Promise<void> {
    let attempt = 0
    while (!this.stopped) {
      try {
        const nc = await this.connectImpl(this.connectionOptions())
        attempt = 0
        this.nc = nc
        this.isConnected = true
        this.opts.log('info', 'forgejo_bridge_nats_connected', {})
        void this.watchStatus(nc).catch(() => {})
        const err = await nc.closed()
        this.opts.log('warn', 'forgejo_bridge_nats_closed', { error: err ? String((err as Error).message ?? err) : null })
      } catch (err) {
        this.opts.log('warn', 'forgejo_bridge_nats_connect_failed', { error: String((err as Error)?.message ?? err) })
      }
      this.isConnected = false
      this.nc = null
      if (this.stopped) return
      attempt++
      const { baseMs, maxMs } = this.opts.retry()
      await this.sleep(backoffWithJitter(attempt, baseMs, maxMs))
    }
  }

  private connection(): NatsConnection {
    if (!this.nc || !this.isConnected) throw new Error('nats_not_connected')
    return this.nc
  }

  async ensureStream(limits: StreamLimits, manage: boolean): Promise<StreamEnsureResult> {
    const jsm = await this.connection().jetstreamManager()
    const desired = desiredStreamConfig(limits)
    let current: Partial<StreamConfig>
    try {
      current = (await jsm.streams.info(FORGEJO_EVENT_STREAM)).config
    } catch (err) {
      if (!isStreamNotFound(err)) throw err
      if (!manage) throw new StreamAbsentError()
      await jsm.streams.add(desired)
      return 'created'
    }
    const drift = streamDrift(current, desired)
    if (!drift.length) return 'present'
    if (!manage) return 'drift'
    const subjects = [...new Set([...(current.subjects ?? []), FORGEJO_EVENT_SUBJECTS])]
    await jsm.streams.update(FORGEJO_EVENT_STREAM, { ...current, ...desired, subjects })
    return 'updated'
  }

  async publish(subject: string, payload: Uint8Array, msgID: string, timeoutMs: number): Promise<PublishAck> {
    const ack = await this.connection().jetstream().publish(subject, payload, { msgID, timeout: timeoutMs })
    return { stream: ack.stream ?? null, streamSeq: ack.seq ?? null, duplicate: ack.duplicate === true }
  }

  async close(): Promise<void> {
    this.stopped = true
    const nc = this.nc
    this.nc = null
    this.isConnected = false
    if (nc) await nc.drain().catch(() => {})
  }
}
