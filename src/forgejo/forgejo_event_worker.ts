// Worker of the forgejo-event-bridge (ticket 13658, design 3.1, 3.3 and 3.4): take the oldest due
// delivery, coalesce the pending deliveries for the same object, observe the object through the
// Forgejo API, sign one envelope per change, and commit state + outbox + inbox in one transaction.
// A recoverable fault moves the delivery later with backoff; nothing is lost and nothing latches.
import { TokenBucket } from '../transport/a2a-channel.ts'
import { ForgejoApiError, type ForgejoReader } from './forgejo_event_api.ts'
import type { SanitizedBridgeConfig } from './forgejo_event_config.ts'
import { buildEnvelope, encodeEnvelope, forgejoEventSubject, isoUtc, signEnvelope, type EnvelopeSigner, type EventVia } from './forgejo_event_envelope.ts'
import type { AlertTracker, BridgeLog, BridgeMetrics } from './forgejo_event_metrics.ts'
import { backoffWithJitter } from './forgejo_event_nats.ts'
import { observeHint, type Observation, type ObservedState } from './forgejo_event_observe.ts'
import type { ForgejoEventSpool, InboxRow, OutboxInsert } from './forgejo_event_spool.ts'
import { refTypeOf, type Hint, type HintKind } from './forgejo_event_webhook.ts'

export type WorkerDeps = {
  config: () => SanitizedBridgeConfig
  spool: () => ForgejoEventSpool | null
  /** Null while the Forgejo URL or the read token is not available. */
  reader: () => ForgejoReader | null
  /** Null while the signing identity is not available. */
  signer: () => Promise<EnvelopeSigner | null>
  metrics: BridgeMetrics
  log: BridgeLog
  alerts: AlertTracker
  now: () => number
  random?: () => number
  onOutbox: () => void
}

export type WorkerResult = 'idle' | 'not_ready' | 'processed' | 'deferred' | 'failed'

const HINT_KINDS = new Set<HintKind>(['pr', 'push', 'create', 'delete', 'release'])
const VIA: EventVia = 'webhook'
// Unit conversions, not tunables.
const MS_PER_SECOND = 1_000
const SECONDS_PER_MINUTE = 60

/** Rebuild the hint of a spooled delivery from its columns. Null for a row the receiver never wrote. */
export function hintFromRow(row: Pick<InboxRow, 'repoId' | 'repoFullName' | 'object' | 'hintKind'>): Hint | null {
  const [owner, name] = (row.repoFullName ?? '').split('/')
  if (!row.repoId || !owner || !name || !row.object || !HINT_KINDS.has(row.hintKind as HintKind)) return null
  const repo = { id: row.repoId, owner, name, fullName: `${owner}/${name}` }
  const kind = row.hintKind as HintKind
  const [family, ...rest] = row.object.split(':')
  const key = rest.join(':')
  if (kind === 'pr' && family === 'pr' && /^\d+$/.test(key)) return { kind, repo, object: row.object, number: Number(key) }
  if (kind === 'release' && family === 'release' && /^\d+$/.test(key)) return { kind, repo, object: row.object, releaseId: Number(key) }
  const refType = family === 'ref' ? refTypeOf(key) : null
  if ((kind === 'push' || kind === 'create' || kind === 'delete') && refType) return { kind, repo, object: row.object, ref: key, refType }
  return null
}

function parseObserved(raw: string | undefined): ObservedState | null {
  if (!raw) return null
  try { return JSON.parse(raw) as ObservedState } catch { return null }
}

function errorCode(err: unknown): string {
  if (err instanceof ForgejoApiError) return err.code
  return `internal_${(err as Error)?.name ?? 'error'}`.toLowerCase()
}

export class ForgejoObserveWorker {
  private readonly buckets = new Map<number, { rate: number; bucket: TokenBucket }>()
  private readonly random: () => number

  constructor(private readonly deps: WorkerDeps) {
    this.random = deps.random ?? Math.random
  }

  /** Process at most one due delivery (and the deliveries it coalesces). */
  async runOnce(): Promise<WorkerResult> {
    const spool = this.deps.spool()
    const reader = this.deps.reader()
    const signer = await this.deps.signer()
    if (!spool || !reader || !signer) return 'not_ready'
    const now = this.deps.now()
    const row = spool.nextDue(now)
    if (!row) return 'idle'
    const hint = hintFromRow(row)
    if (!hint) {
      spool.finish(row.deliveryUuid, 'failed', 'bad_spool_row', now)
      this.deps.metrics.inc('sdlc_bridge_observe_total', { outcome: 'bad_spool_row' })
      return 'failed'
    }
    const config = this.deps.config()
    if (!this.admit(hint.repo.id, config)) {
      // One token refills in 1/rate seconds; the deferred delivery is coalesced with later ones.
      spool.defer(row.deliveryUuid, now + Math.ceil(MS_PER_SECOND / config.tunables.repoHintsPerSecond), null, false)
      return 'deferred'
    }
    return this.observeAndCommit({ spool, reader, signer, row, hint, config, now })
  }

  /** Per-repository rate limit (design 3.3). A deferred delivery is coalesced with the next one. */
  private admit(repoId: number, config: SanitizedBridgeConfig): boolean {
    const rate = config.tunables.repoHintsPerSecond
    let entry = this.buckets.get(repoId)
    if (!entry || entry.rate !== rate) {
      entry = { rate, bucket: new TokenBucket(rate, rate * SECONDS_PER_MINUTE, this.deps.now) }
      this.buckets.set(repoId, entry)
    }
    return entry.bucket.take()
  }

  private async observeAndCommit(c: { spool: ForgejoEventSpool; reader: ForgejoReader; signer: EnvelopeSigner; row: InboxRow; hint: Hint; config: SanitizedBridgeConfig; now: number }): Promise<WorkerResult> {
    const upTo = c.spool.maxRowid()
    const group = c.spool.pendingForObject(c.hint.repo.id, c.hint.object, upTo)
    const kinds = new Set(group.map((row) => row.hintKind as HintKind))
    const stored = c.spool.getObserved(c.hint.repo.id, c.hint.object)
    const observedAt = isoUtc(c.now) as string
    let observation: Observation
    let outbox: OutboxInsert[]
    try {
      observation = await observeHint({ hint: c.hint, kinds, prev: parseObserved(stored?.state), reader: c.reader, maxLabels: c.config.tunables.maxLabels, observedAt })
      outbox = await this.buildOutbox(observation, c.hint, c.row, c.signer, c.config, observedAt)
      const inserted = c.spool.commitObservation({
        repoId: c.hint.repo.id,
        object: c.hint.object,
        expectedVersion: stored?.version ?? null,
        nextState: observation.next ? JSON.stringify(observation.next) : null,
        outbox,
        coalesceUpToRowid: upTo,
        reason: observation.outcome,
        now: this.deps.now(),
      })
      this.recordSuccess(observation, group.length, inserted, c)
    } catch (err) {
      return this.onFault(c.spool, c.row, err, c.config)
    }
    if (outbox.length) this.deps.onOutbox()
    return 'processed'
  }

  private async buildOutbox(observation: Observation, hint: Hint, row: InboxRow, signer: EnvelopeSigner, config: SanitizedBridgeConfig, observedAt: string): Promise<OutboxInsert[]> {
    const fullName = observation.repoFullName ?? hint.repo.fullName
    const [owner, name] = fullName.split('/')
    const instance = new URL(config.settings.forgejoUrl as string).host
    const rows: OutboxInsert[] = []
    for (const spec of observation.events) {
      const ctx = { repo: { id: hint.repo.id, full_name: fullName }, owner, name, object: hint.object, observedAt, instance, via: VIA, delivery: row.deliveryUuid, publisher: signer.publisher }
      const envelope = await signEnvelope(buildEnvelope(ctx, spec), signer)
      const payload = encodeEnvelope(envelope)
      const tooLarge = payload.byteLength > config.tunables.maxEnvelopeBytes
      if (tooLarge) this.raise('envelope_too_large', config, 'condition')
      rows.push({ eventId: envelope.event_id, eventType: spec.kind, via: VIA, orderKey: `${hint.repo.id}|${hint.object}`, subject: forgejoEventSubject(owner, name, hint.object, spec.kind), payload, state: tooLarge ? 'refused' : 'pending', reason: tooLarge ? 'envelope_too_large' : null })
    }
    return rows
  }

  private recordSuccess(observation: Observation, coalesced: number, inserted: number, c: { hint: Hint; row: InboxRow }): void {
    this.deps.metrics.inc('sdlc_bridge_observe_total', { outcome: observation.outcome })
    this.deps.log('info', 'forgejo_bridge_observed', () => ({
      delivery: c.row.deliveryUuid, repo: c.hint.repo.fullName, object: c.hint.object, outcome: observation.outcome,
      events: observation.events.map((event) => event.kind), new_outbox_rows: inserted, coalesced,
    }))
  }

  private onFault(spool: ForgejoEventSpool, row: InboxRow, err: unknown, config: SanitizedBridgeConfig): WorkerResult {
    const code = errorCode(err)
    const now = this.deps.now()
    if (err instanceof ForgejoApiError && !err.recoverable) {
      spool.finish(row.deliveryUuid, 'failed', code, now)
      this.deps.metrics.inc('sdlc_bridge_observe_total', { outcome: 'failed' })
      this.deps.log('error', 'forgejo_bridge_observe_failed', { delivery: row.deliveryUuid, object: row.object, code })
      this.raise('observe_failed', config, 'record')
      return 'failed'
    }
    const attempt = row.attempts + 1
    const delay = backoffWithJitter(attempt, config.tunables.retryBaseMs, config.tunables.retryMaxMs, this.random)
    spool.defer(row.deliveryUuid, now + delay, code, true)
    this.deps.metrics.inc('sdlc_bridge_observe_total', { outcome: 'retry' })
    this.deps.log('warn', 'forgejo_bridge_observe_retry', { delivery: row.deliveryUuid, object: row.object, code, attempt, delay_ms: delay })
    this.raise(err instanceof ForgejoApiError ? 'forgejo_api_unavailable' : 'observe_internal_error', config, 'record')
    return 'deferred'
  }

  private raise(reason: string, config: SanitizedBridgeConfig, mode: 'record' | 'condition'): void {
    const { alertWindowMs, alertThreshold } = config.tunables
    if (mode === 'record') this.deps.alerts.record(reason, this.deps.now(), alertWindowMs, alertThreshold)
    else this.deps.alerts.condition(reason, this.deps.now(), alertWindowMs)
  }
}
