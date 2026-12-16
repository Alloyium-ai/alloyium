// triage/watcher.ts — `triage-watcher` core (spec §2 row 1).
//
// Bridges a real ramp ops signal into A2A: consumes `polymarket.ramp.alert` from
// JetStream stream `RAMP_ALERTS`, dedupes on the durable (stream, sequence),
// assigns a deterministic `triage_id`, then (a) BROADCASTS `triage.alert.v1` on
// `topic:triage` for low-latency best-effort fan-out, and (b) sends a DURABLE
// DIRECT copy to `triage-coordinator` (the authoritative handoff that survives a
// coordinator restart). Read-only on the ops plane; it never publishes anything
// outside `alloyium.a2a.>`.
import type { Bus } from './bus.ts'
import { buildAlert, triageIdForSequence, type TriageAlert } from './schemas.ts'

export const TRIAGE_TOPIC = 'triage'
export const DEFAULT_COORDINATOR = 'triage-coordinator'

// A raw ramp alert as it lands on `polymarket.ramp.alert`, plus its durable
// JetStream sequence. Shape is intentionally loose — only `game_pk` and a
// trigger are required to mint an advisory alert; everything else is context.
export type RawRampAlert = {
  source_sequence: number
  kind?: 'RAMP_STRONG' | 'CASCADE_LAG'
  source?: string
  severity?: 'info' | 'warning' | 'critical'
  game_pk?: number
  game?: Record<string, any>
  market?: Record<string, any>
  observed_at?: string
  [k: string]: any
}

export type WatchResult = { triage_id: string; deduped: boolean; broadcast: boolean; direct: boolean }

// Map a raw ramp alert to the canonical `triage.alert.v1` body. Tolerant: pulls
// game/market context when present, defaults the trigger conservatively.
export function mapRampAlert(raw: RawRampAlert): TriageAlert {
  const game = { game_pk: raw.game_pk ?? raw.game?.game_pk ?? 0, ...(raw.game ?? {}) }
  return buildAlert({
    sourceSequence: raw.source_sequence,
    trigger: {
      kind: raw.kind ?? 'RAMP_STRONG',
      source: raw.source ?? 'ramp_fleet',
      ...(raw.severity ? { severity: raw.severity } : {}),
    },
    game,
    market: raw.market ?? {},
    rawAlert: raw.raw_alert ?? raw,
    observedAt: raw.observed_at,
  })
}

export class TriageWatcher {
  // dedupe by triage_id with a TTL window (spec §6: "Redis triage state TTL 10m").
  private seen = new Map<string, number>()
  constructor(
    private bus: Bus,
    private opts: { coordinatorId?: string; topic?: string; dedupeTtlMs?: number } = {},
  ) {}

  private get coordinatorId(): string { return this.opts.coordinatorId ?? DEFAULT_COORDINATOR }
  private get topic(): string { return this.opts.topic ?? TRIAGE_TOPIC }
  private get ttlMs(): number { return this.opts.dedupeTtlMs ?? 600_000 }

  private dedupe(triageId: string): boolean {
    const now = Date.now()
    for (const [k, exp] of this.seen) if (exp <= now) this.seen.delete(k)
    if (this.seen.has(triageId)) return true
    this.seen.set(triageId, now + this.ttlMs)
    return false
  }

  /**
   * Process one ramp alert: dedupe, broadcast to the triage topic, and send the
   * durable direct copy to the coordinator. A duplicate (same source sequence)
   * short-circuits without re-announcing — the §6 "exactly one final readout per
   * source sequence" invariant starts here.
   */
  async onRampAlert(raw: RawRampAlert): Promise<WatchResult> {
    const triage_id = triageIdForSequence(raw.source_sequence)
    if (this.dedupe(triage_id)) return { triage_id, deduped: true, broadcast: false, direct: false }
    const alert = mapRampAlert(raw)
    // Topic first (best-effort hint to all joined specialists/dashboards), then
    // the authoritative durable direct handoff to the coordinator.
    const b = await this.bus.send(`topic:${this.topic}`, alert)
    const d = await this.bus.send(this.coordinatorId, alert)
    return { triage_id, deduped: false, broadcast: !!b.ok, direct: !!d.ok }
  }
}
