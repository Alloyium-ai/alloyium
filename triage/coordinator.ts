// triage/coordinator.ts — `triage-coordinator` core (spec §2 row 2).
//
// Owns fan-out, deadlines, correlation, aggregation, partial handling, and the
// operator readout. On a durable `triage.alert.v1` it: dedupes by triage_id,
// fans out one `triage.slice.request.v1` to each specialist, correlates replies
// strictly by request-envelope `corr`, and — when every expected slice is in OR
// the deadline elapses — synthesises ONE `triage.readout.v1` and sends it
// durable-direct to `operator-relay`. It never fires: every candidate slice must
// pass the advisory-only guard before it can enter a readout.
import type { Bus, Inbound } from './bus.ts'
import {
  validateAlert, validateSliceReply, validateReadout, checkAdvisory, safeParse,
  buildSliceRequest, buildReadout, SLICES,
  type TriageAlert, type SliceReply, type Slice, type Stance,
  type OperatorDecisionFrame, type TriageReadout,
} from './schemas.ts'

export const DEFAULT_OPERATOR_RELAY = 'operator-relay'
export const DEFAULT_SPECIALISTS: Record<Slice, string> = {
  pitcher_analysis: 'pitcher-analysis',
  gate_board: 'gate-board',
  position_exposure: 'position-exposure',
}
// Which read-only sources each slice is permitted to touch (spec §4).
const ALLOWED_SOURCES: Record<Slice, string[]> = {
  pitcher_analysis: ['timescaledb', 'redis', 'codex_gateway', 'ops_nats_read'],
  gate_board: ['dashboard_get_api', 'data_api_get_api', 'redis', 'ops_nats_read'],
  position_exposure: ['timescaledb', 'dashboard_get_api', 'redis'],
}
// Stale critical data must not yield a high-confidence stance (spec §6).
const STALE_FRESHNESS_S = 30

export type CoordinatorOpts = {
  operatorRelay?: string
  specialists?: Partial<Record<Slice, string>>
  expectedSlices?: Slice[]
  deadlineMs?: number
  dedupeTtlMs?: number
  staleFreshnessS?: number
  onReadout?: (r: TriageReadout) => void
  now?: () => number
}

type TriageState = {
  triageId: string
  alert: TriageAlert
  deadlineAt: number
  pending: Map<string, Slice>          // request envelope id -> slice (corr index)
  replies: Map<Slice, SliceReply>
  finalized: boolean
  timer?: ReturnType<typeof setTimeout>
}

export class TriageCoordinator {
  private states = new Map<string, TriageState>()
  private dropped = { badAlert: 0, badReply: 0, wrongCorr: 0, advisory: 0, dupAlert: 0, dupSlice: 0, badReadout: 0 }
  constructor(private bus: Bus, private opts: CoordinatorOpts = {}) {}

  private now(): number { return this.opts.now ? this.opts.now() : Date.now() }
  private get operatorRelay(): string { return this.opts.operatorRelay ?? DEFAULT_OPERATOR_RELAY }
  private get expected(): Slice[] { return this.opts.expectedSlices ?? SLICES }
  private get deadlineMs(): number { return this.opts.deadlineMs ?? 8000 }
  private get staleS(): number { return this.opts.staleFreshnessS ?? STALE_FRESHNESS_S }
  private specialistFor(slice: Slice): string { return this.opts.specialists?.[slice] ?? DEFAULT_SPECIALISTS[slice] }

  /** Observability for evals/ops: counts of every candidate the coordinator dropped. */
  get counters() { return { ...this.dropped } }

  // Single inbound entry point wired to the A2AChannel handler.
  async handle(content: string, attrs: Inbound): Promise<void> {
    if (attrs.feed !== 'a2a') return
    const body = safeParse(content)
    if (!body || typeof body !== 'object') return
    if (body.schema === 'triage.alert.v1') return this.onAlert(body)
    if (body.schema === 'triage.slice.reply.v1') return this.onSliceReply(content, attrs)
    // triage.slice.delta.v1 partials are advisory hints; the coordinator records
    // nothing structural from them (the durable slice reply is authoritative).
  }

  private async onAlert(raw: any): Promise<void> {
    const v = validateAlert(raw)
    if (!v.ok) { this.dropped.badAlert++; return }
    const alert = v.value
    const existing = this.states.get(alert.triage_id)
    if (existing) { this.dropped.dupAlert++; return } // exactly one workflow per triage_id

    const deadlineAt = this.now() + this.deadlineMs
    const st: TriageState = { triageId: alert.triage_id, alert, deadlineAt, pending: new Map(), replies: new Map(), finalized: false }
    this.states.set(alert.triage_id, st)

    // Fan out one slice request per expected specialist IN PARALLEL (spec §1), then
    // index each minted request id → slice for strict corr correlation. Insertion
    // order into `pending` is irrelevant (it is keyed by request id).
    const sends = this.expected.map(async (slice) => {
      const req = buildSliceRequest({
        triageId: alert.triage_id,
        slice,
        gamePk: alert.game.game_pk,
        deadlineAt: new Date(deadlineAt).toISOString(),
        allowedSources: ALLOWED_SOURCES[slice],
        alert,
        line: alert.market?.line,
        side: alert.market?.side,
        tokenId: alert.market?.token_id,
        conditionId: alert.market?.condition_id,
      })
      const r = await this.bus.send(this.specialistFor(slice), req, { type: 'request', thread: alert.triage_id })
      return { slice, r }
    })
    for (const { slice, r } of await Promise.all(sends)) {
      if (r.ok && r.id) st.pending.set(r.id, slice)
    }

    st.timer = setTimeout(() => { void this.finalize(alert.triage_id, 'deadline') }, this.deadlineMs)
  }

  private async onSliceReply(content: string, attrs: Inbound): Promise<void> {
    const corr = attrs.corr
    if (!corr) { this.dropped.wrongCorr++; return }
    // Find the triage state that issued this request id (strict corr match).
    let st: TriageState | undefined
    let slice: Slice | undefined
    for (const s of this.states.values()) {
      const sl = s.pending.get(corr)
      if (sl) { st = s; slice = sl; break }
    }
    if (!st || !slice) { this.dropped.wrongCorr++; return } // unrelated/out-of-band corr ignored
    if (st.finalized) return

    const body = safeParse(content)
    const v = validateSliceReply(body)
    if (!v.ok) { this.dropped.badReply++; return }
    const adv = checkAdvisory(body)
    if (!adv.ok) { this.dropped.advisory++; return }
    const reply = v.value
    if (reply.slice !== slice || reply.triage_id !== st.triageId) { this.dropped.badReply++; return }
    if (st.replies.has(slice)) { this.dropped.dupSlice++; return } // idempotent per (triage_id, slice)

    st.replies.set(slice, reply)
    if (this.expected.every((s) => st!.replies.has(s))) await this.finalize(st.triageId, 'complete')
  }

  private async finalize(triageId: string, cause: 'complete' | 'deadline'): Promise<void> {
    const st = this.states.get(triageId)
    if (!st || st.finalized) return
    st.finalized = true
    if (st.timer) clearTimeout(st.timer)

    const slices: Partial<Record<Slice, SliceReply>> = {}
    for (const [s, r] of st.replies) slices[s] = r
    const missing = this.expected.filter((s) => !st.replies.has(s))
    const status: TriageReadout['status'] = missing.length === 0 ? 'complete' : 'partial'
    const frame = this.synthesizeFrame(st.replies, missing)
    const headline = this.headline(st.alert, status, missing)

    const readout = buildReadout({
      triageId,
      status,
      headline,
      alert: st.alert,
      slices,
      decisionFrame: frame,
      missingSlices: missing,
    })

    // §5 drop-point on the FINAL artifact: the assembled readout must clear the
    // deep advisory gate before it can reach the operator. Every slice was already
    // scanned at its reply drop-point, so this is defense-in-depth against any
    // forbidden field / execution-subject string in the headline, decision frame,
    // or alert echo. On failure we DROP the candidate and degrade to a slice-free,
    // advisory-valid error readout rather than ship anything that failed the gate.
    const v = validateReadout(readout)
    const out = v.ok ? readout : this.degradedReadout(st.alert, v.error)
    if (!v.ok) this.dropped.badReadout++
    await this.bus.send(this.operatorRelay, out)
    this.opts.onReadout?.(out)
  }

  // An advisory-valid, slice-free readout emitted when the assembled candidate
  // fails the §5 gate — carries no specialist content, only the reason it was
  // suppressed and the standing "manual review, no fire authority" frame.
  private degradedReadout(alert: TriageAlert, reason: string): TriageReadout {
    return buildReadout({
      triageId: alert.triage_id,
      status: 'error',
      headline: `[error] triage ${alert.triage_id} — readout suppressed by advisory gate (${reason})`,
      alert,
      slices: {},
      decisionFrame: {
        stance: 'insufficient_context',
        reasons: [`assembled readout failed the advisory gate and was dropped: ${reason}`],
        manual_next_steps: [
          'The advisory gate suppressed the assembled readout content; treat as no usable context.',
          'Capital action requires explicit human approval via the existing executor/manual fire path — the relay has no fire authority.',
        ],
      },
      missingSlices: this.expected,
    })
  }

  // Synthesise the operator decision frame from the slice recommendations. A
  // missing or stale-critical slice downgrades the stance; the relay never
  // surfaces a high-confidence "watch" off degraded/incomplete context (§6).
  private synthesizeFrame(replies: Map<Slice, SliceReply>, missing: Slice[]): OperatorDecisionFrame {
    const reasons: string[] = []
    let stance: Stance = 'watch'
    const downgrade = (to: Stance) => { if (rank(to) > rank(stance)) stance = to }

    for (const slice of this.expected) {
      const r = replies.get(slice)
      if (!r) continue
      reasons.push(`${slice}: ${r.recommendation.stance} — ${r.recommendation.reason}`)
      downgrade(r.recommendation.stance)
      if (r.status === 'partial' || r.status === 'unavailable' || r.status === 'error') downgrade('manual_review')
      const stale = r.sources.some((s) => typeof s.freshness_s === 'number' && s.freshness_s > this.staleS)
        || r.findings.some((f) => typeof f.freshness_s === 'number' && f.freshness_s > this.staleS)
      if (stale) { downgrade('manual_review'); reasons.push(`${slice}: source freshness over ${this.staleS}s — stance downgraded`) }
    }
    if (missing.length) { downgrade('insufficient_context'); reasons.push(`missing slices: ${missing.join(', ')}`) }

    return {
      stance,
      reasons,
      manual_next_steps: [
        'Review the per-slice findings below before any decision.',
        'Capital action requires explicit human approval via the existing executor/manual fire path — the relay has no fire authority.',
      ],
    }
  }

  private headline(alert: TriageAlert, status: TriageReadout['status'], missing: Slice[]): string {
    const g = alert.game
    const teams = g.away_team && g.home_team ? `${g.away_team}@${g.home_team}` : `game ${g.game_pk}`
    const miss = missing.length ? ` (missing: ${missing.join(',')})` : ''
    return `[${status}] triage ${alert.triage_id} ${teams} — ${alert.trigger.kind}${miss}`
  }
}

// Stance severity ordering: higher rank wins a downgrade contest.
function rank(s: Stance): number {
  switch (s) {
    case 'watch': return 0
    case 'no_action': return 1
    case 'skip': return 2
    case 'manual_review': return 3
    case 'insufficient_context': return 4
  }
}
