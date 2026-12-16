// Metrics, structured logs and alerts of the forgejo-event-bridge (ticket 13658, design 10.5).
// A log line carries ids, names, counts and reason codes only. No header, body, token or secret
// value is ever a log field.
import type { LogLevel } from './forgejo_event_config.ts'

type MetricType = 'counter' | 'gauge'
type MetricMeta = { type: MetricType; help: string }

// Metric names follow design 10.5 where it names them; they are the scrape contract.
export const BRIDGE_METRICS: Readonly<Record<string, MetricMeta>> = Object.freeze({
  sdlc_bridge_webhook_total: { type: 'counter', help: 'Webhook deliveries by result.' },
  sdlc_bridge_spool_rows: { type: 'gauge', help: 'Spool inbox rows by state.' },
  sdlc_bridge_spool_oldest_pending_seconds: { type: 'gauge', help: 'Age of the oldest pending delivery.' },
  sdlc_bridge_spool_body_bytes: { type: 'gauge', help: 'Body bytes held in the spool.' },
  sdlc_bridge_outbox_rows: { type: 'gauge', help: 'Outbox rows by state.' },
  sdlc_bridge_observe_total: { type: 'counter', help: 'Observations by outcome.' },
  sdlc_bridge_publish_total: { type: 'counter', help: 'JetStream publishes by result.' },
  sdlc_events_total: { type: 'counter', help: 'Published events by type and path.' },
  sdlc_bridge_api_requests_total: { type: 'counter', help: 'Forgejo API reads by result.' },
  sdlc_bridge_api_latency_seconds_sum: { type: 'counter', help: 'Sum of Forgejo API read latency.' },
  sdlc_bridge_api_latency_seconds_count: { type: 'counter', help: 'Number of Forgejo API reads timed.' },
  sdlc_bridge_api_last_latency_seconds: { type: 'gauge', help: 'Latency of the last Forgejo API read.' },
  sdlc_bridge_alerts_total: { type: 'counter', help: 'Alerts raised by reason.' },
  sdlc_bridge_ready: { type: 'gauge', help: 'Readiness checks; 1 is good.' },
  sdlc_bridge_config_revision: { type: 'gauge', help: 'Applied configuration-plane revision.' },
})

type Labels = Record<string, string>

function labelKey(labels: Labels): string {
  const entries = Object.entries(labels).sort(([a], [b]) => a.localeCompare(b))
  if (!entries.length) return ''
  return `{${entries.map(([k, v]) => `${k}="${String(v).replace(/\\/g, '\\\\').replace(/"/g, '\\"').replace(/\n/g, '\\n')}"`).join(',')}}`
}

export class BridgeMetrics {
  private readonly values = new Map<string, Map<string, number>>()

  private series(name: string): Map<string, number> {
    if (!BRIDGE_METRICS[name]) throw new Error(`unknown_metric:${name}`)
    let series = this.values.get(name)
    if (!series) { series = new Map(); this.values.set(name, series) }
    return series
  }

  inc(name: string, labels: Labels = {}, by = 1): void {
    const series = this.series(name)
    const key = labelKey(labels)
    series.set(key, (series.get(key) ?? 0) + by)
  }

  set(name: string, labels: Labels, value: number): void {
    this.series(name).set(labelKey(labels), value)
  }

  get(name: string, labels: Labels = {}): number {
    return this.values.get(name)?.get(labelKey(labels)) ?? 0
  }

  /** Prometheus text exposition format 0.0.4. */
  render(): string {
    const lines: string[] = []
    for (const [name, meta] of Object.entries(BRIDGE_METRICS)) {
      const series = this.values.get(name)
      if (!series?.size) continue
      lines.push(`# HELP ${name} ${meta.help}`, `# TYPE ${name} ${meta.type}`)
      for (const [key, value] of series) lines.push(`${name}${key} ${value}`)
    }
    return `${lines.join('\n')}\n`
  }
}

const LEVEL_ORDER: Readonly<Record<LogLevel, number>> = { debug: 0, info: 1, warn: 2, error: 3 }

export type BridgeLog = (level: LogLevel, event: string, fields?: Record<string, unknown> | (() => Record<string, unknown>)) => void

/**
 * One JSON line per event. Fields may be a function, so a suppressed level costs no formatting.
 * The threshold is read on each call, so a configuration change applies at once.
 */
export function createBridgeLog(sink: (line: string) => void, threshold: () => LogLevel, now: () => number = Date.now): BridgeLog {
  return (level, event, fields) => {
    if (LEVEL_ORDER[level] < LEVEL_ORDER[threshold()]) return
    const resolved = typeof fields === 'function' ? fields() : fields ?? {}
    sink(JSON.stringify({ ts: new Date(now()).toISOString(), level, service: 'forgejo-event-bridge', event, ...resolved }))
  }
}

/**
 * Counts faults by reason in a sliding window. When the count passes the threshold it raises one
 * alert for that window: an error log line and `sdlc_bridge_alerts_total{reason}`.
 */
export class AlertTracker {
  private readonly seen = new Map<string, number[]>()
  private readonly lastAlert = new Map<string, number>()

  constructor(private readonly raise: (reason: string, count: number) => void) {}

  record(reason: string, now: number, windowMs: number, threshold: number): boolean {
    const times = (this.seen.get(reason) ?? []).filter((t) => now - t < windowMs)
    times.push(now)
    this.seen.set(reason, times)
    const last = this.lastAlert.get(reason)
    if (times.length <= threshold || (last !== undefined && now - last < windowMs)) return false
    this.lastAlert.set(reason, now)
    this.raise(reason, times.length)
    return true
  }

  /** Raise at once, once per window (a condition, not a count). */
  condition(reason: string, now: number, windowMs: number): boolean {
    const last = this.lastAlert.get(reason)
    if (last !== undefined && now - last < windowMs) return false
    this.lastAlert.set(reason, now)
    this.raise(reason, 1)
    return true
  }
}
