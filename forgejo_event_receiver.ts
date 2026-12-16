// HTTP receiver of the forgejo-event-bridge (ticket 13658, design 3.2).
// Order of checks: concurrency limit, bounded body with a deadline, HMAC, delivery UUID, event
// headers, then one spool commit and 202. A failed check has no side effect except a counter, a log
// line and, for an authentic but unusable delivery, one recorded spool row. Nothing here waits for
// NATS or the Forgejo API.
import type { SanitizedBridgeConfig } from './forgejo_event_config.ts'
import type { AlertTracker, BridgeLog, BridgeMetrics } from './forgejo_event_metrics.ts'
import type { DeliveryRecord, ForgejoEventSpool } from './forgejo_event_spool.ts'
import { classifyDelivery, readBoundedBody, readDeliveryId, readEventHeaders, readSignature, repoObserved, signatureMatches, type EventHeaders, type Hint } from './forgejo_event_webhook.ts'

export type ReceiverDeps = {
  config: () => SanitizedBridgeConfig
  spool: () => ForgejoEventSpool | null
  /** Usable HMAC secrets (`current`, then `next`); empty when no secret file is readable. */
  secrets: () => Uint8Array[]
  metrics: BridgeMetrics
  log: BridgeLog
  alerts: AlertTracker
  now: () => number
  onAccepted: () => void
}

/** Failure classes that count toward the receiver alert (design 3.2: more than 3 in 10 minutes). */
const ALERT_CLASS: Readonly<Record<string, string>> = Object.freeze({
  missing_signature: 'webhook_unauthorized',
  bad_signature_format: 'webhook_unauthorized',
  signature_mismatch: 'webhook_unauthorized',
  body_too_large: 'webhook_bad_shape',
  body_timeout: 'webhook_bad_shape',
  body_unreadable: 'webhook_bad_shape',
  bad_delivery: 'webhook_bad_shape',
  bad_event_header: 'webhook_bad_shape',
  malformed_json: 'webhook_bad_shape',
  malformed_payload: 'webhook_bad_shape',
  unknown_event_type: 'webhook_unknown_event',
  spool_error: 'spool_error',
  spool_unavailable: 'spool_error',
  secret_unavailable: 'webhook_secret_unavailable',
  overloaded: 'webhook_overloaded',
})

export function jsonResponse(status: number, body: unknown, headers: Record<string, string> = {}): Response {
  return new Response(JSON.stringify(body), { status, headers: { 'content-type': 'application/json', ...headers } })
}

type Verified = { delivery: string; headers: EventHeaders; body: Uint8Array }

export class ForgejoWebhookReceiver {
  private inflight = 0

  constructor(private readonly deps: ReceiverDeps) {}

  inflightRequests(): number {
    return this.inflight
  }

  async handle(req: Request): Promise<Response> {
    const config = this.deps.config()
    if (this.inflight >= config.tunables.maxInflightRequests) return this.refuse(503, 'overloaded')
    this.inflight++
    try {
      const verified = await this.verify(req, config)
      return verified instanceof Response ? verified : this.spoolDelivery(verified, config)
    } finally {
      this.inflight--
    }
  }

  private async verify(req: Request, config: SanitizedBridgeConfig): Promise<Verified | Response> {
    const read = await readBoundedBody(req, config.tunables.maxBodyBytes, config.tunables.bodyReadTimeoutMs)
    if (!read.ok) return this.refuse(read.status, read.reason)
    const denied = this.authenticate(req.headers, read.body)
    if (denied) return denied
    const delivery = readDeliveryId(req.headers)
    if (!delivery) return this.refuse(400, 'bad_delivery')
    const headers = readEventHeaders(req.headers)
    if (!headers) return this.refuse(400, 'bad_event_header')
    return { delivery, headers, body: read.body }
  }

  private authenticate(headers: Headers, body: Uint8Array): Response | null {
    const secrets = this.deps.secrets()
    if (!secrets.length) return this.refuse(503, 'secret_unavailable')
    const signature = readSignature(headers)
    if (!signature.ok) return this.refuse(401, signature.reason)
    if (!signatureMatches(body, signature.hex, secrets)) return this.refuse(401, 'signature_mismatch')
    return null
  }

  private spoolDelivery(v: Verified, config: SanitizedBridgeConfig): Response {
    const base = this.baseRecord(v)
    let payload: unknown
    try {
      payload = JSON.parse(new TextDecoder('utf-8', { fatal: true }).decode(v.body))
    } catch {
      return this.record({ ...base, state: 'rejected', reason: 'malformed_json' }, 400, 'malformed_json')
    }
    const classified = classifyDelivery(v.headers.eventType, payload)
    if (!classified.ok) {
      const unknown = classified.reason === 'unknown_event_type'
      return this.record({ ...base, state: unknown ? 'ignored' : 'rejected', reason: classified.reason }, unknown ? 202 : 400, classified.reason)
    }
    const withHint = { ...base, ...this.hintFields(classified.hint) }
    if (!repoObserved(classified.hint.repo, config.settings)) {
      // An unrelated or private repository: count it, keep no body.
      return this.record({ ...withHint, body: null, bodyBytes: 0, state: 'ignored', reason: 'repo_filtered' }, 202, 'repo_filtered')
    }
    return this.record({ ...withHint, state: 'pending', reason: null }, 202, 'accepted')
  }

  private baseRecord(v: Verified): DeliveryRecord {
    return {
      deliveryUuid: v.delivery,
      receivedAt: this.deps.now(),
      event: v.headers.event,
      eventType: v.headers.eventType,
      repoId: null,
      repoFullName: null,
      object: null,
      hintKind: null,
      body: v.body,
      bodyBytes: v.body.byteLength,
      state: 'pending',
      reason: null,
    }
  }

  private hintFields(hint: Hint): Pick<DeliveryRecord, 'repoId' | 'repoFullName' | 'object' | 'hintKind'> {
    return { repoId: hint.repo.id, repoFullName: hint.repo.fullName, object: hint.object, hintKind: hint.kind }
  }

  private record(record: DeliveryRecord, status: number, result: string): Response {
    const spool = this.deps.spool()
    if (!spool) return this.refuse(503, 'spool_unavailable')
    let outcome: 'inserted' | 'duplicate'
    try {
      outcome = spool.recordDelivery(record)
    } catch {
      return this.refuse(503, 'spool_error')
    }
    const counted = outcome === 'duplicate' ? 'duplicate' : result
    this.deps.metrics.inc('sdlc_bridge_webhook_total', { result: counted })
    if (ALERT_CLASS[result] && outcome === 'inserted') this.alert(result)
    if (record.state === 'pending' && outcome === 'inserted') this.deps.onAccepted()
    this.deps.log(status < 300 ? 'info' : 'warn', 'forgejo_bridge_delivery', () => ({
      delivery: record.deliveryUuid, event_type: record.eventType, repo: record.repoFullName, object: record.object, result: counted,
    }))
    return jsonResponse(status, { ok: status < 300, delivery: record.deliveryUuid, result: counted })
  }

  private refuse(status: number, reason: string): Response {
    this.deps.metrics.inc('sdlc_bridge_webhook_total', { result: reason })
    this.alert(reason)
    this.deps.log('warn', 'forgejo_bridge_delivery_refused', { status, reason })
    return jsonResponse(status, { ok: false, error: reason })
  }

  private alert(reason: string): void {
    const alertClass = ALERT_CLASS[reason]
    if (!alertClass) return
    const { alertWindowMs, alertThreshold } = this.deps.config().tunables
    this.deps.alerts.record(alertClass, this.deps.now(), alertWindowMs, alertThreshold)
  }
}
