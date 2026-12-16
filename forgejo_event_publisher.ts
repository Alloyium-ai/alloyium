// Outbox publisher of the forgejo-event-bridge (ticket 13658, design 3.4, 3.7 and 3.9).
// It sends outbox rows with `Nats-Msg-Id = event_id`, and keeps the FORGEJO_EVENTS stream at the
// configured limits. Order is kept per order key (one repository object, for example one pull
// request): only the oldest pending row of a key is sent, so a failed row moves later with backoff
// and holds back the later rows of its key, while other keys continue. The spool keeps every row.
import type { SanitizedBridgeConfig } from './forgejo_event_config.ts'
import { FORGEJO_EVENT_STREAM } from './forgejo_event_envelope.ts'
import type { AlertTracker, BridgeLog, BridgeMetrics } from './forgejo_event_metrics.ts'
import { backoffWithJitter, type EventBus, type StreamLimits } from './forgejo_event_nats.ts'
import type { ForgejoEventSpool, OutboxRow } from './forgejo_event_spool.ts'

export type PublisherDeps = {
  config: () => SanitizedBridgeConfig
  spool: () => ForgejoEventSpool | null
  bus: EventBus
  metrics: BridgeMetrics
  log: BridgeLog
  alerts: AlertTracker
  now: () => number
  random?: () => number
}

export type PublishResult = 'idle' | 'not_ready' | 'published' | 'deferred'

export function streamLimits(config: SanitizedBridgeConfig): StreamLimits {
  const t = config.tunables
  return { maxAgeMs: t.streamMaxAgeMs, maxBytes: t.streamMaxBytes, maxMsgBytes: t.streamMaxMsgBytes, duplicateWindowMs: t.streamDuplicateWindowMs, replicas: t.streamReplicas }
}

export class OutboxPublisher {
  private streamReady = false
  private appliedLimits = ''
  private ensureAttempts = 0
  private nextEnsureAt = 0
  private readonly random: () => number

  constructor(private readonly deps: PublisherDeps) {
    this.random = deps.random ?? Math.random
  }

  streamPresent(): boolean {
    return this.streamReady
  }

  /** Make sure the stream exists with the configured limits. A config change re-applies them. */
  async ensureStream(config: SanitizedBridgeConfig): Promise<boolean> {
    const limits = streamLimits(config)
    const key = JSON.stringify([limits, config.settings.streamManage])
    if (this.streamReady && key === this.appliedLimits) return true
    const now = this.deps.now()
    if (now < this.nextEnsureAt) return false
    try {
      const result = await this.deps.bus.ensureStream(limits, config.settings.streamManage)
      this.streamReady = true
      this.appliedLimits = key
      this.ensureAttempts = 0
      this.deps.log(result === 'drift' ? 'warn' : 'info', 'forgejo_bridge_stream_ensured', { stream: FORGEJO_EVENT_STREAM, result })
      if (result === 'drift') this.deps.alerts.condition('stream_drift', now, config.tunables.alertWindowMs)
      return true
    } catch (err) {
      this.streamReady = false
      this.ensureAttempts++
      this.nextEnsureAt = now + backoffWithJitter(this.ensureAttempts, config.tunables.retryBaseMs, config.tunables.retryMaxMs, this.random)
      this.deps.log('warn', 'forgejo_bridge_stream_unavailable', { stream: FORGEJO_EVENT_STREAM, error: String((err as Error)?.message ?? err), attempt: this.ensureAttempts })
      this.deps.alerts.condition('stream_unavailable', now, config.tunables.alertWindowMs)
      return false
    }
  }

  async runOnce(): Promise<PublishResult> {
    const spool = this.deps.spool()
    const config = this.deps.config()
    if (!spool || !this.deps.bus.connected()) {
      this.streamReady = false
      return 'not_ready'
    }
    if (!(await this.ensureStream(config))) return 'not_ready'
    let budget = config.tunables.publishBatch
    let published = 0
    let faults = 0
    while (budget > 0) {
      const heads = spool.pendingHeads(this.deps.now(), budget)
      if (!heads.length) break
      const before = published
      for (const row of heads) {
        budget--
        if (await this.publishRow(spool, row, config)) { published++; continue }
        faults++
        if (!this.deps.bus.connected()) return 'deferred'
      }
      if (published === before) break
    }
    if (published) return 'published'
    return faults ? 'deferred' : 'idle'
  }

  /** Send one row. A fault moves it later with backoff; its key waits for it (pendingHeads). */
  private async publishRow(spool: ForgejoEventSpool, row: OutboxRow, config: SanitizedBridgeConfig): Promise<boolean> {
    try {
      const ack = await this.deps.bus.publish(row.subject, row.payload, row.eventId, config.tunables.publishTimeoutMs)
      spool.markPublished(row.seq, { streamSeq: ack.streamSeq, duplicate: ack.duplicate }, this.deps.now())
      this.recordAck(row.eventType, row.via, ack.duplicate, ack.stream, config)
      return true
    } catch (err) {
      this.onPublishFault(spool, row.seq, row.attempts, err, config)
      return false
    }
  }

  private recordAck(eventType: string, via: string, duplicate: boolean, stream: string | null, config: SanitizedBridgeConfig): void {
    this.deps.metrics.inc('sdlc_bridge_publish_total', { result: duplicate ? 'duplicate' : 'ok' })
    if (!duplicate) this.deps.metrics.inc('sdlc_events_total', { type: eventType, via })
    if (stream !== null && stream !== FORGEJO_EVENT_STREAM) {
      // Another stream captured the subject: the event is stored, but not where consumers read.
      this.deps.alerts.condition('wrong_stream', this.deps.now(), config.tunables.alertWindowMs)
    }
  }

  private onPublishFault(spool: ForgejoEventSpool, seq: number, attempts: number, err: unknown, config: SanitizedBridgeConfig): void {
    // The stream may be gone (a NATS restart without its data); ensure it again before the next pass.
    this.streamReady = false
    const delay = backoffWithJitter(attempts + 1, config.tunables.retryBaseMs, config.tunables.retryMaxMs, this.random)
    spool.deferOutbox(seq, this.deps.now() + delay)
    this.deps.metrics.inc('sdlc_bridge_publish_total', { result: 'fail' })
    this.deps.log('warn', 'forgejo_bridge_publish_failed', { seq, attempt: attempts + 1, delay_ms: delay, error: String((err as Error)?.message ?? err) })
    this.deps.alerts.record('publish_failed', this.deps.now(), config.tunables.alertWindowMs, config.tunables.alertThreshold)
  }
}
