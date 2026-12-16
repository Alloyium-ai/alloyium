#!/usr/bin/env bun
// Corroboration middleware — Phase 0 (SHADOW).
//
// Consumes live ramp alerts off NATS, corroborates each CASCADE_LAG rung against
// the model fleet (reusing scripts/models.ts gate functions), tiers every alert
// mechanically (ACT/MANAGE/JUDGE/ROOM/DROP via the 11-gate vector), runs a
// re-surface state machine + surface floor, and writes every decision to an
// append-only JSONL log. SURFACE-ONLY / advisory — NO fire authority. In shadow
// mode it publishes NOTHING (every card carries advisory_only:true,
// fire_authority:false even so).
//
// Spec: docs/2026-06-12_corroboration_middleware_spec.md
//
//   bun src/review/corroborator.ts replay [fixture.jsonl]   # offline fixture replay (stubbed C-gates)
//   bun src/review/corroborator.ts smoke                     # safe NATS/JetStream reachability check
//   bun src/review/corroborator.ts                           # live consume loop (CORR_MODE=shadow|live)
//
// Pure functions are exported for `bun test` (no network/Redis in tests).
//
// ─── PHASE 0 RUNBOOK (shadow against tonight's live games) ───────────────────
//   CORR_MODE=shadow bun /workspaces/corroborator.ts
//     • Connects NATS, creates UNIQUE durables corroborator-ramp (deliver=new) /
//       corroborator-velo (deliver=all) on stream RAMP_ALERTS, reads game-state
//       (Redis db1) + Tier-B (:8000, docker-exec bearer) live, polls positions.sh.
//     • PUBLISHES NOTHING (shadow). Writes every decision to
//       LOG_DIR/corroborator-<ET-date>.jsonl. Stop with SIGTERM (graceful, exit 0).
//   Key env (all optional; defaults = the binding defaults, §10):
//     CORR_MODE=shadow|live  SURFACE_FLOOR=ACT|MANAGE|JUDGE|ROOM  CARD_STYLE=full|headline
//     NATS_URL  MODELS_REDIS_URL(=db1)  TIERB_URL  LOG_DIR  LOG_LEVEL
//     TIERB_CACHE_S=20 (≤3 Tier-B req/min)  CORR_RESULT_CACHE_S=30 (run-once-per-state)
//   Logs: ~/git/alloyium/logs/corroborator-YYYY-MM-DD.jsonl (live),
//         ~/git/alloyium/logs/corroborator-shadow.jsonl (replay).
//   Go-live (Phase 1, separate operator step — NO code change to the bridge):
//     1. Redis db0 (redis://127.0.0.1:6379): append
//        {"subject":"agent.corroborated.mlb.*","mode":"core"} to alloyium:subscriptions
//     2. `nats pub claude.channels.control ''`  (bridge re-reads & subscribes live)
//     3. set CORR_MODE=live and restart corroborator.
//   Operator decisions shipped as defaults (spec §16): D1 floor=MANAGE, D2 full,
//     D3 RAMP_STRONG=drop, D4 ROOM proxy accepted, D5 BOOK_STALE=drop, D6 Over-only@60s.

import { createHash } from 'node:crypto'
import { homedir } from 'node:os'
import { dirname, join } from 'node:path'
import { getState, getOU, fetchEdgeSlate, lookupOverLine, markerOk, resetBearer, getBook } from '../../scripts/models.ts'

// ════════════════════════════════════════════════════════════════════════════
// Types & constants
// ════════════════════════════════════════════════════════════════════════════
export type Tier = 'ACT' | 'MANAGE' | 'JUDGE' | 'ROOM' | 'DROP'
export type Verdict = 'CONFIRM' | 'HOLD' | 'TRIM'
export const TIER_RANK: Record<Tier, number> = { DROP: 0, ROOM: 1, JUDGE: 2, MANAGE: 3, ACT: 4 }
export const GATE_ORDER = ['C1', 'C2', 'C3', 'C4', 'F1', 'F2', 'F3', 'F4', 'F5', 'F6', 'F7'] as const
export const GATE_NAMES: Record<string, string> = {
  C1: 'fresh-state', C2: 'tierb-marker', C3: 'live-ou', C4: 'no-contra-velo',
  F1: 'age', F2: 'band', F3: 'book', F4: 'edge', F5: 'window', F6: 'need', F7: 'size',
}
export type GateResult = { pass: boolean; infra?: boolean; reason?: string; evidence?: string; supporting?: boolean; soft?: boolean; ageS?: number
  // Optional additive fields (no gate-logic change): C3 surfaces its parsed P(over)
  // so the late-game block reads it directly (no regex); C1 surfaces the live score
  // (away/home runs) + inning context piggybacked on the same game_state read.
  p?: number | null; score?: { away: number; home: number } | null; inning?: any; inningState?: any }
export type CGates = { C1: GateResult; C2: GateResult; C3: GateResult; C4: GateResult }

const resolveHome = (p: string) => (p.startsWith('~') ? join(homedir(), p.slice(1)) : p)

// ════════════════════════════════════════════════════════════════════════════
// Config (§10) — env once, defaults are the binding defaults
// ════════════════════════════════════════════════════════════════════════════
export type Config = ReturnType<typeof loadConfig>
export function loadConfig(env: Record<string, string | undefined> = process.env) {
  const n = (k: string, d: number) => Number(env[k] ?? d)
  const s = (k: string, d: string) => String(env[k] ?? d)
  return {
    mode: s('CORR_MODE', 'shadow'),
    surfaceFloor: s('SURFACE_FLOOR', 'MANAGE') as Tier,
    cardStyle: s('CARD_STYLE', 'full'),
    subjectPrefix: s('CORR_SUBJECT_PREFIX', 'agent.corroborated.mlb'),
    natsUrl: s('NATS_URL', 'nats://127.0.0.1:4222'),
    redisUrl: s('MODELS_REDIS_URL', 'redis://127.0.0.1:6379/1'),
    tierbUrl: s('TIERB_URL', 'http://127.0.0.1:8000'),
    durableRamp: s('CORR_DURABLE_RAMP', 'corroborator-ramp'),
    durableVelo: s('CORR_DURABLE_VELO', 'corroborator-velo'),
    stateMaxAgeS: n('STATE_MAX_AGE_S', 45),
    stateSoftMaxAgeS: n('STATE_SOFT_MAX_AGE_S', 120),
    packetSizeUsd: n('PACKET_SIZE_USD', 5),
    packetChaseCeiling: n('PACKET_CHASE_CEILING', 0.90),
    packetCapBump: n('PACKET_CAP_BUMP', 0.02),
    packetBookMaxAgeS: n('PACKET_BOOK_MAX_AGE_S', 30),
    bookCacheS: n('BOOK_CACHE_S', 2),
    ouMinP: n('OU_MIN_P', 0.6),
    markP: n('MARK_P', 0.6),
    markEdge: n('MARK_EDGE', 0.05),
    tierbCacheS: n('TIERB_CACHE_S', 20),
    stateCacheS: n('STATE_CACHE_S', 2),
    ouCacheS: n('OU_CACHE_S', 2),
    corrResultCacheS: n('CORR_RESULT_CACHE_S', 30),
    idempTtlS: n('IDEMP_TTL_S', 3600),
    rampDedupS: n('RAMP_STRONG_DEDUP_S', 120),
    alertMaxAgeS: n('ALERT_MAX_AGE_S', 60),
    actPBand: s('ACT_P_BAND', 'A'),
    actMaxAsk: n('ACT_MAX_ASK', 0.96),
    actNeed1MinEdge: n('ACT_NEED1_MIN_EDGE', 0.03),
    actNeed2MinEdge: n('ACT_NEED2_MIN_EDGE', 0.1),
    actNeed2MinCollapse: n('ACT_NEED2_MIN_COLLAPSE', 4),
    actMaxNeed: n('ACT_MAX_NEED', 2),
    actMinSuggested: n('ACT_MIN_SUGGESTED', 10),
    judgeMinLagEdge: n('JUDGE_MIN_LAG_EDGE', 0.08),
    judgeMinCollapse: n('JUDGE_MIN_COLLAPSE', 4),
    roomMaxAsk: n('ROOM_MAX_ASK', 0.67),
    roomMinRoom: n('ROOM_MIN_ROOM', 0.5),
    roomMinCollapse: n('ROOM_MIN_COLLAPSE', 3),
    roomMinCleared: n('ROOM_MIN_CLEARED', 2),
    resurfaceMinS: n('RESURFACE_MIN_S', 20),
    maxCardsPerGamePerMin: n('MAX_CARDS_PER_GAME_PER_MIN', 4),
    maxCardsPerHour: n('MAX_CARDS_PER_HOUR', 60),
    positionsCmd: s('POSITIONS_CMD', '~/git/OPS/example-network/scripts/positions.sh --today --live --json'),
    positionsPollS: n('POSITIONS_POLL_S', 60),
    positionsMaxAgeS: n('POSITIONS_MAX_AGE_S', 300),
    rampHeadsup: env['RAMP_STRONG_HEADSUP'] === '1',
    rampHeadsupCooldownS: n('RAMP_STRONG_HEADSUP_COOLDOWN_S', 600),
    systemCardCooldownS: n('SYSTEM_CARD_COOLDOWN_S', 600),
    gameStateGcS: n('GAME_STATE_GC_S', 21600),
    cardMaxBytes: n('CARD_MAX_BYTES', 6000),
    // ── Late-game variance signal (§6) — advisory only, no tiering effect ──
    lateExtraInnings: n('LATE_EXTRA_INNINGS', 1),
    // SPEC DEVIATION (documented): the spec's prose default is 0.5, but its §3.2
    // opps_left formula yields 2.33 opps for the documented bot-8/2-out/need-1 winner
    // (current_half_credit 0.33 + 2 future halves), i.e. runs_per_opp 0.43 — BELOW 0.5.
    // At 0.5 the §1 WINNER (TEX@BOS o10.5 @.35) would NOT trip high_pressure and would
    // fall to confidence:normal, violating the spec's own binding §9 table + AC-LG2
    // (and the operator's hard invariant that the winner flags high_variance). 0.43
    // reproduces §9 EXACTLY: winner → high_variance[high_pressure,fair_gt_ou]; both the
    // o10.5 winner and o11.5 trip high_pressure (same late state), o11.5 stays normal on
    // the 1-witness rule. Override via env to retune after live slates (§9 follow-up).
    pressureHi: n('LATE_PRESSURE_HI', 0.43),
    fairOuGapHi: n('LATE_FAIR_OU_GAP_HI', 0.10),
    ouStrong: n('LATE_OU_STRONG', 0.90),
    ouWeak: n('LATE_OU_WEAK', 0.75),
    varianceTripMin: n('LATE_VARIANCE_TRIP_MIN', 2),
    varSizeFactor: n('LATE_VAR_SIZE_FACTOR', 0.5),
    askTrajSamples: n('LATE_ASK_TRAJ_SAMPLES', 6),
    askTrajWindowS: n('LATE_ASK_TRAJ_WINDOW_S', 120),
    askTrajMinSpanS: n('LATE_ASK_TRAJ_MIN_SPAN_S', 20),
    askFallFast: n('LATE_ASK_FALL_FAST', 0.12),
    askFall: n('LATE_ASK_FALL', 0.04),
    scoreCacheS: n('LATE_SCORE_CACHE_S', 180),
    lateBaseSizeUsd: n('LATE_BASE_SIZE_USD', 10),
    logDir: resolveHome(s('LOG_DIR', '~/git/alloyium/logs')),
    logLevel: s('LOG_LEVEL', 'info'),
    clockSkewS: 5,
  }
}

// ════════════════════════════════════════════════════════════════════════════
// Structured stderr logger (same discipline as the bridge)
// ════════════════════════════════════════════════════════════════════════════
type Level = 'debug' | 'info' | 'warn' | 'error'
const LEVELS: Record<Level, number> = { debug: 10, info: 20, warn: 30, error: 40 }
let LOG_THRESHOLD = LEVELS.info
const fmt = (v: unknown): string =>
  v == null ? String(v)
    : typeof v === 'string' ? (/[\s"=]/.test(v) ? JSON.stringify(v) : v)
      : typeof v === 'object' ? JSON.stringify(v) : String(v)
export function log(level: Level, event: string, fields: Record<string, unknown> = {}): void {
  if (LEVELS[level] < LOG_THRESHOLD) return
  const kv = Object.entries(fields).filter(([, v]) => v !== undefined).map(([k, v]) => `${k}=${fmt(v)}`).join(' ')
  console.error(`${new Date().toISOString()} ${level} [corroborator] ${event}${kv ? ' ' + kv : ''}`)
}

// ════════════════════════════════════════════════════════════════════════════
// Pure helpers
// ════════════════════════════════════════════════════════════════════════════
// Slate date in America/New_York (R11): evening ET games run past 00:00 UTC.
export function etDate(now: Date = new Date()): string {
  return new Intl.DateTimeFormat('en-CA', { timeZone: 'America/New_York' }).format(now)
}
export function sha12(s: string): string {
  return createHash('sha256').update(s).digest('hex').slice(0, 12)
}
const num = (v: unknown): number | null => {
  if (v == null) return null
  const x = Number(v)
  return Number.isFinite(x) ? x : null
}

// Idempotency on (pk, kind, ts), TTL 3600 s, lazy sweep (§5.3).
export class Idempotency {
  private m = new Map<string, number>()
  constructor(private ttlMs: number) {}
  /** returns true if this (pk,kind,ts) was already seen (and still live). */
  seen(pk: string, kind: string, ts: string, nowMs: number): boolean {
    const key = `${pk}|${kind}|${ts}`
    const exp = this.m.get(key)
    if (exp != null && exp > nowMs) return true
    this.m.set(key, nowMs + this.ttlMs)
    if (this.m.size > 5000) for (const [k, v] of this.m) if (v <= nowMs) this.m.delete(k)
    return false
  }
}

// RAMP_STRONG echo dedup (§5.4.2). Key = (pk, sorted(setup), inning, outs,
// base_state). SLIDING 120 s window measured from the last OCCURRENCE — every
// occurrence (pass or echo) refreshes the timer, so a key only re-passes after a
// >=120 s gap. This reproduces the golden fixture exactly (AC3: LAD@PIT 14 pass /
// 50 echo; Appendix A: 18 policy / 67 echo). See header note on §5.4 deviation.
export function rampDedupKey(alert: any): string {
  const base = alert.men_on_base ?? JSON.stringify(alert.runners_on ?? [])
  return [String(alert.pk), JSON.stringify([...(alert.setup ?? [])].sort()), alert.inning, alert.outs, base].join('|')
}
export class RampDedup {
  private m = new Map<string, number>()
  constructor(private windowMs: number) {}
  check(alert: any, nowMs: number): { pass: boolean; key: string } {
    const key = rampDedupKey(alert)
    const last = this.m.get(key)
    const pass = last == null || nowMs - last >= this.windowMs
    this.m.set(key, nowMs)
    return { pass, key }
  }
}

// Velo index (§5.2): latest message wins per (game_pk, lc-trimmed pitcher name).
export type VeloEntry = { direction: string; severity: string; delta: number | null; z: number | null; ts: string; kind: string }
export const veloKey = (pk: string | number, name: string | undefined | null) =>
  `${pk}|${String(name ?? '').trim().toLowerCase()}`
export function evalC4(pk: string, pitcher: string | undefined, idx: Map<string, VeloEntry>): GateResult {
  const e = idx.get(veloKey(pk, pitcher))
  if (!e) return { pass: true, evidence: 'no velo for current pitcher (absence=pass)' }
  if (e.kind === 'VELO_SURGE' || e.direction === 'surge')
    return { pass: false, reason: 'contra_velo', evidence: `SURGE z=${e.z} delta=${e.delta} contradicts Over` }
  return { pass: true, supporting: true, evidence: `DECLINE z=${e.z} supports Over` }
}

// ── 11-gate vector & tiering (§7.2/§7.3) — PURE ──────────────────────────────
export function computeFGates(alert: any, rung: any, cfg: Config, nowMs: number) {
  const tsMs = Date.parse(alert.ts)
  let ageS = (nowMs - tsMs) / 1000
  const clockSkew = ageS < -cfg.clockSkewS // ts in the future (F12)
  if (ageS < 0) ageS = 0
  const ask = num(rung.best_ask)
  const bookStale = (rung.book_stale ?? alert.book_stale) === true
  const need = num(rung.runs_needed) ?? Infinity
  const lag = num(rung.lag_edge)
  const fair = num(rung.fair_value)
  const collapse = num(alert.collapse_score) ?? 0
  const f4 =
    fair != null && lag != null &&
    (need <= 1 ? lag >= cfg.actNeed1MinEdge
      : need === 2 ? lag >= cfg.actNeed2MinEdge && collapse >= cfg.actNeed2MinCollapse
        : false)
  return {
    F1: ageS <= cfg.alertMaxAgeS,
    F2: rung.p_band === cfg.actPBand,
    F3: !bookStale && ask != null && ask > 0 && ask <= cfg.actMaxAsk,
    F4: !!f4,
    F5: (num(alert.outs) ?? 99) < 3,
    F6: need <= cfg.actMaxNeed,
    F7: (num(rung.suggested_size_usd) ?? -1) >= cfg.actMinSuggested,
    ageS, clockSkew,
  }
}

export type RungResult = {
  line: number; tier: Tier; verdict: Verdict; gateBits: string; passCount: number; failCount: number
  dropReason?: string; degraded: string[]; reasons: string[]; need: number; totalRuns: number
  fgates: ReturnType<typeof computeFGates>; bits: Record<string, boolean>; rung: any; cgates: CGates
  room?: { ask: number; room_pct: number; cleared: number[] }
}

export function tierRung(alert: any, rung: any, cgates: CGates, cfg: Config, nowMs: number): RungResult {
  const f = computeFGates(alert, rung, cfg, nowMs)
  const bits: Record<string, boolean> = {
    C1: cgates.C1.pass, C2: cgates.C2.pass, C3: cgates.C3.pass, C4: cgates.C4.pass,
    F1: f.F1, F2: f.F2, F3: f.F3, F4: f.F4, F5: f.F5, F6: f.F6, F7: f.F7,
  }
  const gateBits = GATE_ORDER.map((g) => (bits[g] ? '1' : '0')).join('')
  const failCount = GATE_ORDER.filter((g) => !bits[g]).length
  const passCount = 11 - failCount
  const verdict: Verdict = bits.C1 && bits.C2 && bits.C3 && bits.C4 ? 'CONFIRM' : 'HOLD'
  const infraReasons = (['C1', 'C2', 'C3', 'C4'] as const)
    .filter((g) => !cgates[g].pass && cgates[g].infra)
    .map((g) => cgates[g].reason || `${g}_infra`)
  // Soft C-gate fails (C1 staleness band, §3) fail the gate (CONFIRM/ACT still
  // impossible) but do NOT count toward the multi-fail DROP threshold.
  const softFails = (['C1', 'C2', 'C3', 'C4'] as const).filter((g) => !cgates[g].pass && cgates[g].soft)
  const hardFailCount = failCount - softFails.length
  const lag = num(rung.lag_edge) ?? -Infinity
  const collapse = num(alert.collapse_score) ?? 0
  let tier: Tier
  let dropReason: string | undefined
  if (infraReasons.length >= 2) {
    tier = 'DROP'
    dropReason = 'infra_degraded'
  } else if (failCount === 0) {
    tier = 'ACT'
  } else if (hardFailCount <= 1 && (lag >= cfg.judgeMinLagEdge || collapse >= cfg.judgeMinCollapse)) {
    tier = 'JUDGE'
  } else {
    tier = 'DROP'
    dropReason = failCount === 1 ? 'uninteresting_fail' : 'multi_gate_fail'
  }
  const stateAge = softFails.length && !cgates.C1.pass && cgates.C1.soft ? [`state_age_${cgates.C1.ageS}s`] : []
  const degraded = tier === 'DROP' && dropReason !== 'infra_degraded' ? [] : [...infraReasons, ...stateAge]
  return {
    line: num(rung.line)!, tier, verdict, gateBits, passCount, failCount, dropReason, degraded,
    reasons: [], need: num(rung.runs_needed)!, totalRuns: num(alert.total_runs) ?? 0,
    fgates: f, bits, rung, cgates,
  }
}

// Evaluate every rung of one alert (lowest line first) + the single per-alert
// ROOM check on the highest eligible non-ACT/JUDGE rung (§7.3). Pure.
export function tierAlert(
  alert: any,
  gatesFor: (rung: any) => CGates,
  clearedLines: Set<number>,
  cfg: Config,
  nowMs: number,
): RungResult[] {
  const rungs = [...(alert.target_rungs ?? [])].sort((a, b) => (num(a.line)! - num(b.line)!))
  const results = rungs.map((r) => tierRung(alert, r, gatesFor(r), cfg, nowMs))
  const candidates = results.filter((r) => r.need <= cfg.actMaxNeed && r.tier === 'DROP')
  if (candidates.length) {
    const cand = candidates.reduce((a, b) => (b.line > a.line ? b : a))
    const ask = num(cand.rung.best_ask)
    const bookStale = (cand.rung.book_stale ?? alert.book_stale) === true
    const roomPct = ask != null && ask > 0 ? 1 / ask - 1 : -1
    const ok =
      clearedLines.size >= cfg.roomMinCleared &&
      (num(alert.collapse_score) ?? 0) >= cfg.roomMinCollapse &&
      (num(alert.outs) ?? 99) < 3 &&
      !bookStale && ask != null && ask <= cfg.roomMaxAsk &&
      roomPct >= cfg.roomMinRoom
    if (ok) {
      cand.tier = 'ROOM'
      cand.dropReason = undefined
      cand.room = { ask: ask!, room_pct: Math.round(roomPct * 1000) / 10, cleared: [...clearedLines].sort((a, b) => a - b) }
    }
  }
  return results
}

export const fingerprintOf = (r: { tier: Tier; verdict: Verdict; gateBits: string; totalRuns: number }) =>
  `${r.tier}|${r.verdict}|${r.gateBits}|${r.totalRuns}`

// ── Re-surface state machine (§7.5) — PURE, injected clock ───────────────────
type RState = { lastFp: string; lastEmitTs: number | null; lastTier: Tier }
export type SurfaceDecision = { emit: boolean; reasons: string[]; suppressReason?: string }
export class Resurface {
  state = new Map<string, RState>()
  constructor(private cfg: Config) {}
  process(key: string, r: RungResult & { fp: string }, nowMs: number): SurfaceDecision {
    const prev = this.state.get(key)
    if (r.tier === 'DROP') {
      // Remember the fingerprint (so a later recovery re-emits) but never emit.
      this.state.set(key, { lastFp: r.fp, lastEmitTs: prev?.lastEmitTs ?? null, lastTier: 'DROP' })
      return { emit: false, reasons: [], suppressReason: r.dropReason || 'drop' }
    }
    if (!prev) return this.tryEmit(key, r.fp, r.tier, nowMs, ['first'], prev)
    if (r.fp === prev.lastFp) return { emit: false, reasons: [], suppressReason: 'resurface_suppressed' }
    return this.tryEmit(key, r.fp, r.tier, nowMs, this.diff(r, prev), prev)
  }
  // MANAGE: trigger-state fingerprint (decision, at_risk, sign(edge)); re-emit on change.
  processManage(key: string, fp: string, nowMs: number): SurfaceDecision {
    const prev = this.state.get(key)
    if (!prev) return this.tryEmit(key, fp, 'MANAGE', nowMs, ['first'], prev)
    if (fp === prev.lastFp) return { emit: false, reasons: [], suppressReason: 'resurface_suppressed' }
    return this.tryEmit(key, fp, 'MANAGE', nowMs, ['manage_change'], prev)
  }
  private diff(r: RungResult & { fp: string }, prev: RState): string[] {
    const [pTier, pVerdict, pBits, pTotal] = prev.lastFp.split('|')
    const out: string[] = []
    if (r.verdict !== pVerdict) out.push('verdict_flip')
    if (r.tier !== pTier) out.push('tier_change')
    if (String(r.totalRuns) !== pTotal) out.push('state_move')
    if (r.gateBits !== pBits && r.tier === pTier) out.push('gate_change')
    return out
  }
  private tryEmit(key: string, fp: string, tier: Tier, nowMs: number, reasons: string[], prev?: RState): SurfaceDecision {
    const intoAct = tier === 'ACT' && prev?.lastTier !== 'ACT'
    if (prev?.lastEmitTs != null && (nowMs - prev.lastEmitTs) / 1000 < this.cfg.resurfaceMinS && !intoAct) {
      return { emit: false, reasons, suppressReason: 'cooldown' }
    }
    this.state.set(key, { lastFp: fp, lastEmitTs: nowMs, lastTier: tier })
    return { emit: true, reasons }
  }
}

// ── MANAGE / position-aware TRIM track (§7.4) — PURE pieces ──────────────────
export type Held = { away: string; home: string; date: string; line: number; size: number; avgPrice: number; curPrice: number; cashPnl: number; slug: string }
export function parsePositions(json: string): { ok: boolean; positions: Held[] } {
  let d: any
  try { d = JSON.parse(json) } catch { return { ok: false, positions: [] } }
  const out: Held[] = []
  for (const p of d?.positions ?? []) {
    if (p.state !== 'LIVE' || p.outcome !== 'Over') continue
    const m = String(p.slug).match(/^mlb-([a-z0-9]+)-([a-z0-9]+)-(\d{4}-\d{2}-\d{2})-total-(\d+)pt(\d+)/)
    if (!m) continue
    out.push({ away: m[1], home: m[2], date: m[3], line: Number(`${m[4]}.${m[5]}`), size: p.size, avgPrice: p.avgPrice, curPrice: p.curPrice, cashPnl: p.cashPnl, slug: p.slug })
  }
  return { ok: true, positions: out }
}
export function resolvePkFromSlate(held: { away: string; home: string; date: string }, slate: { games?: any[] }): string | null {
  const want = `mlb-${held.away}-${held.home}-${held.date}`
  const g = (slate.games ?? []).find((x: any) => String(x.slug).startsWith(want))
  return g ? String(g.game_pk) : null
}
export function manageFingerprint(lineRec: any, edge: number | null): string {
  return `${lineRec.decision}|${lineRec.position_at_risk === true}|${edge == null ? 0 : Math.sign(edge)}`
}
export function manageTrigger(lineRec: any, edge: number | null): string | null {
  if (lineRec.decision === 'sell_or_hold_review') return 'sell_or_hold_review'
  if (lineRec.position_at_risk === true) return 'position_at_risk'
  if (edge != null && edge < 0) return 'tierb_negative'
  return null
}
export function buildManageCard(pk: string, line: number, game: string, pos: Held, lineRec: any, trigger: string, emitIso: string): Card {
  const p = num(lineRec.probability)
  const g = String(game).toLowerCase().replace('@', '-')
  return {
    schema_version: 1, kind: 'CORROBORATION_CARD', card_id: 'c-' + sha12(`${pk}|${line}|MANAGE|TRIM|${trigger}|${emitIso}`),
    ts: emitIso, advisory_only: true, fire_authority: false,
    headline: `[MANAGE] ${game} o${line} TRIM ouP=${p?.toFixed(3)} decision=${lineRec.decision} pos=${pos.size}sh@${pos.avgPrice} pnl=${pos.cashPnl}`,
    tier: 'MANAGE', verdict: 'TRIM', game, pk: num(pk) ?? pk, line, side: 'over',
    resurface_reasons: [], gate_bits: null, room: null,
    fired_context: { size: pos.size, avgPrice: pos.avgPrice, curPrice: pos.curPrice, cashPnl: pos.cashPnl, trigger },
    suggested_action: `TRIM review — sells are manual: fire_slate.sh sell ${g}:o${line} <shares|all>`,
    degraded: [],
  }
}

// SYSTEM card dedup (§11): at most one per reason per cooldown.
export class SystemCardDedup {
  private last = new Map<string, number>()
  constructor(private cooldownMs: number) {}
  allow(reason: string, nowMs: number): boolean {
    const t = this.last.get(reason)
    if (t != null && nowMs - t < this.cooldownMs) return false
    this.last.set(reason, nowMs)
    return true
  }
}

// ── Surface floor + rate caps (§7.6) — PURE ──────────────────────────────────
export class SurfaceFilter {
  private perPk = new Map<string, number[]>()
  private global: number[] = []
  constructor(private cfg: Config) {}
  admit(pk: string, tier: Tier, nowMs: number): { publish: boolean; reason?: string } {
    if (TIER_RANK[tier] < TIER_RANK[this.cfg.surfaceFloor]) return { publish: false, reason: 'below_floor' }
    const pk60 = (this.perPk.get(pk) ?? []).filter((t) => nowMs - t < 60_000)
    const g1h = this.global.filter((t) => nowMs - t < 3_600_000)
    if (pk60.length >= this.cfg.maxCardsPerGamePerMin) return { publish: false, reason: 'rate_capped' }
    if (g1h.length >= this.cfg.maxCardsPerHour) return { publish: false, reason: 'rate_capped' }
    pk60.push(nowMs)
    g1h.push(nowMs)
    this.perPk.set(pk, pk60)
    this.global = g1h
    return { publish: true }
  }
}

// ── Card building (§8.1) — PURE ──────────────────────────────────────────────
const fmtAsk = (a: number | null | undefined) => (a == null ? 'na' : a.toFixed(2).replace(/^0(?=\.)/, ''))
const fmtSigned = (e: number | null | undefined) => {
  if (e == null) return 'na'
  const s = e >= 0 ? '+' : '-'
  return s + Math.abs(e).toFixed(3).replace(/^0(?=\.)/, '')
}

// ── Decision packet (§2) — PURE: a ready-to-run fire_slate.sh command + a book
// REFERENCE. Human text + reference numbers only; MUST NOT carry over_token,
// token_id, or any notional/order field (safety invariant §6.3). fire_slate
// resolves its own token and re-reads the live book at fire time. ─────────────
export type BookRef = {
  best_ask: number | null; best_bid: number | null
  source: 'wss_cache' | 'alert_rung'; age_s: number; slug: string | null
}
export type Packet = Record<string, any>
const BUDGET_NOTE = 'house: $5/rung, $10/game ladder, $30/session — spend NOT tracked here; operator owns the envelope and may override size'
const EXEC_NOTE = 'reference price only — fire_slate.sh re-reads the WSS book and applies its own cap/guards at fire time; sells are manual'
const round2 = (x: number) => Math.round(x * 100) / 100
const clamp = (x: number, lo: number, hi: number) => Math.max(lo, Math.min(hi, x))
const round3 = (x: number) => Math.round(x * 1000) / 1000

// ── Late-game variance signal (§2/§3) — PURE, advisory-only ──────────────────
// Estimates remaining scoring opportunities, surfaces where the cascade model's
// fair_value disagrees with the calibrated live-ou C3 probability and the market
// ask trajectory, and emits a confidence/variance tag + suggested size haircut.
// NEVER hard-blocks, NEVER gates surfacing — tiering is untouched. When inputs are
// missing it degrades to confidence:"unknown" (fail-open) and never throws.
export type LateGame = {
  half_innings_left: number | null
  outs_left_in_half: number
  home_bats_again: boolean | 'unknown'
  opps_left: number | null
  runs_needed: number
  runs_per_opp: number | null
  fair_value: number | null
  live_ou_p: number | null
  fair_vs_ou_gap: number | null
  ask_trend: string
  ask_drop_per_min: number | null
  confidence: 'normal' | 'high_variance' | 'unknown'
  variance_reasons: string[]
  size_factor: number
  size_hint: string
}

export type ScoreRec = { away: number; home: number } | null

// §1.4 parser contract: "Top N" | "Bottom/Bot N" | "Middle N" | "End N",
// case-insensitive. Middle/End (between halves) maps to the NEXT half about to bat
// (§3.1). Returns null on anything unparseable → block degrades to "unknown".
export function parseInning(s: any): { half: 'top' | 'bottom'; num: number } | null {
  if (s == null) return null
  const m = String(s).trim().match(/^(top|bottom|bot|middle|end)\s*(\d+)/i)
  if (!m) return null
  const word = m[1].toLowerCase()
  const num = Number(m[2])
  if (!Number.isFinite(num) || num < 1) return null
  // Middle = top just ended, bottom about to bat; End = bottom just ended, next
  // inning's top about to bat. Top/Bot/Bottom map directly to the current half.
  if (word === 'middle') return { half: 'bottom', num }
  if (word === 'end') return { half: 'top', num: num + 1 }
  if (word === 'top') return { half: 'top', num }
  return { half: 'bottom', num } // bot|bottom
}

// §3.4: home_bats_again from the LIVE score (operator directive — the score is in
// the DB at game_state state.away_score/home_score, surfaced via getState/evalC1).
// The home team does NOT bat again iff it is the middle/end of an inning >= 9 AND
// the home team leads (a complete top-9+ with home ahead ⇒ no bottom half). For any
// earlier/ambiguous state → true (a bottom half is still coming). No score → "unknown"
// (fail-open; §3.2 applies no opps_left subtraction). PURE.
export function homeBatsAgain(
  parsed: { half: 'top' | 'bottom'; num: number } | null,
  rawInningState: any,
  score: ScoreRec,
): boolean | 'unknown' {
  if (!score || !parsed) return 'unknown'
  // The bottom-9 only vanishes once the top half (of inning >=9) is COMPLETE with home
  // ahead. After parseInning() the half is already canonical for EVERY inning_state the
  // DB emits, so the parsed half alone decides "top complete":
  //   Bottom N / Middle N  → half:'bottom' (top-N done, bottom-N batting/about to)  → complete
  //   Top N                → half:'top'    (top-N in progress)                       → not complete
  //   End N                → half:'top', num N+1 (bottom-N done, top-(N+1) about to)  → NOT complete
  // NOTE: we must NOT also treat the raw word "end" as top-complete — parseInning has
  // already advanced End-N to the top of N+1, where the home team has NOT yet finished
  // its top half, so the bottom half is still coming (the live-shape correctness fix).
  void rawInningState // (kept in the signature for callers/back-compat; half is authoritative)
  const topComplete = parsed.half === 'bottom'
  if (parsed.num >= 9 && topComplete && score.home > score.away) return false
  return true
}

// §3.3: ask-trajectory trend from a (ts,ask) ring (newest last). PURE.
export function askTrend(
  askHistory: number[] | undefined,
  askHistoryTs: number[] | undefined,
  cfg: Config,
  nowMs: number,
): { ask_trend: string; ask_drop_per_min: number | null } {
  const ask = askHistory ?? []
  const ts = askHistoryTs ?? []
  const n = Math.min(ask.length, ts.length)
  if (n < 2) return { ask_trend: 'unknown', ask_drop_per_min: null }
  // keep only samples within the lookback window
  const windowMs = cfg.askTrajWindowS * 1000
  const idx: number[] = []
  for (let i = 0; i < n; i++) if (nowMs - ts[i] <= windowMs) idx.push(i)
  if (idx.length < 2) return { ask_trend: 'unknown', ask_drop_per_min: null }
  const first = idx[0], last = idx[idx.length - 1]
  const spanS = (ts[last] - ts[first]) / 1000
  if (spanS < cfg.askTrajMinSpanS) return { ask_trend: 'unknown', ask_drop_per_min: null }
  const dtMin = spanS / 60
  const drop = (ask[last] - ask[first]) / dtMin // signed; negative = ask falling
  const trend =
    drop <= -cfg.askFallFast ? 'falling_fast'
      : drop <= -cfg.askFall ? 'falling'
        : drop >= cfg.askFall ? 'rising'
          : 'flat'
  return { ask_trend: trend, ask_drop_per_min: round2(drop) }
}

export function computeLateGame(
  alert: any,
  r: RungResult,
  cgates: CGates,
  askHistory: number[] | undefined,
  askHistoryTs: number[] | undefined,
  scoreRec: ScoreRec,
  cfg: Config,
  nowMs: number = Date.now(),
): LateGame {
  const runsNeeded = num(r.rung.runs_needed) ?? num(r.need) ?? 0
  // fair_value: prefer the rung's own field; fall back to ask + lag (§3 / step 2).
  const ask = num(r.rung.best_ask)
  const lag = num(r.rung.lag_edge)
  const fairValue = num(r.rung.fair_value) ?? (ask != null && lag != null ? round3(ask + lag) : null)
  // live_ou_p: read C3's parsed p directly (preferred); else regex the evidence.
  const livOuP = cgates.C3?.p != null ? num(cgates.C3.p)
    : num(cgates.C3?.evidence?.match(/P\(over\)=([\d.]+)/)?.[1])
  const fairVsGap = fairValue != null && livOuP != null ? round3(fairValue - livOuP) : null

  // §3.3 ask trajectory (third witness)
  const { ask_trend, ask_drop_per_min } = askTrend(askHistory, askHistoryTs, cfg, nowMs)

  // §3.1 inning / half-innings-left. Prefer the live game-state inning context when
  // available (C1 read, more authoritative than the alert string), else the alert.
  // CRITICAL (live shape): evalC1/getState emit `inning` as a BARE INTEGER (e.g. 9)
  // and the half as a SEPARATE `inningState` string ("Top"/"Bottom"/"Middle"/"End").
  // parseInning() needs a "<half> <num>" STRING, so a bare int parses to null and the
  // whole block silently no-ops. Reconstruct the parseable string from C1's
  // inningState+inning when both are present; otherwise fall back to the alert's
  // already-correct "Top N"/"Bot N" string.
  const inningStateSrc = cgates.C1?.inningState
  const inningSrc =
    inningStateSrc != null && cgates.C1?.inning != null
      ? `${inningStateSrc} ${cgates.C1.inning}` // live: "Bottom 8" / "Top 9" / "Middle 9"
      : (cgates.C1?.inning ?? alert.inning) // alert already carries "Top N"/"Bot N"
  const parsed = parseInning(inningSrc)

  // §3.4 home_bats_again from the live score (C1 read score wins over passed scoreRec)
  const score: ScoreRec = (cgates.C1?.score ?? scoreRec) ?? null
  const home_bats_again = homeBatsAgain(parsed, inningStateSrc, score)

  const outsLeft = clamp(3 - (num(alert.outs) ?? 0), 0, 3)

  let halfInningsLeft: number | null
  let oppsLeft: number | null
  if (!parsed) {
    halfInningsLeft = null
    oppsLeft = null
  } else if (parsed.num >= 10) {
    // extra innings: deliberately under-count open-ended upside (§3.1)
    halfInningsLeft = cfg.lateExtraInnings
    oppsLeft = cfg.lateExtraInnings
  } else {
    const idx = (parsed.num - 1) * 2 + (parsed.half === 'top' ? 1 : 2) // 1..18
    halfInningsLeft = Math.max(0, 18 - idx + 1) // current half counts as 1 remaining
    const currentHalfCredit = outsLeft / 3
    const fullFutureHalves = Math.max(0, halfInningsLeft - 1)
    oppsLeft = currentHalfCredit + fullFutureHalves
    if (home_bats_again === false) oppsLeft = Math.max(0, oppsLeft - 1) // drop dead bottom-9 only when KNOWN
  }
  const runsPerOpp = oppsLeft != null && oppsLeft > 0 ? round2(runsNeeded / oppsLeft) : null

  // §3.5 variance sub-signals (computed only when the block parsed)
  const reasons: string[] = []
  let confidence: 'normal' | 'high_variance' | 'unknown'
  let trips = 0
  if (halfInningsLeft == null) {
    confidence = 'unknown'
  } else {
    const highPressure = runsPerOpp != null && runsPerOpp >= cfg.pressureHi && runsNeeded >= 1
    const fairGtOu = fairVsGap != null && fairVsGap >= cfg.fairOuGapHi && livOuP != null && livOuP < cfg.ouStrong
    const askFallingFast = ask_trend === 'falling_fast'
    const lowOu = livOuP != null && livOuP < cfg.ouWeak
    if (highPressure) { reasons.push('high_pressure'); trips++ }
    if (fairGtOu) { reasons.push('fair_gt_ou'); trips++ }
    if (askFallingFast) { reasons.push('ask_falling_fast'); trips++ }
    if (lowOu) { reasons.push('low_ou'); trips++ }
    // §3.4 transparency: flag the open bottom-9 question, but it does NOT count toward
    // the trip total (informational only).
    if (home_bats_again === 'unknown' && parsed.num >= 9) reasons.push('score_unknown_late')
    confidence = trips >= cfg.varianceTripMin ? 'high_variance' : 'normal'
  }

  // §3.6 size haircut (advisory text only)
  const sizeFactor = confidence === 'high_variance' ? cfg.varSizeFactor : 1.0
  const base = cfg.lateBaseSizeUsd
  const tripReasons = reasons.filter((x) => x !== 'score_unknown_late')
  const sizeHint = confidence === 'high_variance'
    ? `high-variance late-game spot (${tripReasons.join(',')}): suggest $${round2(base * sizeFactor)} (haircut from $${base}) — fire still allowed, ≤0.85 rule unchanged`
    : confidence === 'unknown'
      ? 'late-game read unknown (inning unparseable) — standard sizing, no haircut'
      : `late-game read normal: ${oppsLeft == null ? 'opps unknown' : oppsLeft.toFixed(1) + ' opps left'}, runs_per_opp=${runsPerOpp ?? '?'} — standard sizing`

  return {
    half_innings_left: halfInningsLeft,
    outs_left_in_half: outsLeft,
    home_bats_again,
    opps_left: oppsLeft == null ? null : round2(oppsLeft),
    runs_needed: runsNeeded,
    runs_per_opp: runsPerOpp,
    fair_value: fairValue,
    live_ou_p: livOuP,
    fair_vs_ou_gap: fairVsGap,
    ask_trend,
    ask_drop_per_min,
    confidence,
    variance_reasons: reasons,
    size_factor: sizeFactor,
    size_hint: sizeHint,
  }
}

export function buildPacket(alert: any, r: RungResult, book: BookRef | null, cfg: Config, lateGame?: LateGame | null): Packet | null {
  if (r.tier !== 'ACT' && r.tier !== 'JUDGE' && r.tier !== 'ROOM') return null
  const gameToken = String(alert.game ?? alert.label ?? '').toLowerCase().replace('@', '-')
  const sideLine = `o${r.line}`
  const size = cfg.packetSizeUsd
  // book is usable as cap basis only when it's a fresh WSS snapshot (§2.3).
  const usable = book && book.source === 'wss_cache' && book.best_ask != null && book.age_s <= cfg.packetBookMaxAgeS
  const refAsk = usable ? book!.best_ask! : num(r.rung.best_ask)
  const ref: BookRef = book ?? {
    best_ask: num(r.rung.best_ask), best_bid: null, source: 'alert_rung',
    age_s: Math.round(r.fgates.ageS), slug: r.rung.slug ?? null,
  }
  const capBasis: 'wss_cache' | 'alert_rung' = usable ? 'wss_cache' : 'alert_rung'

  let fireCmd: string | null = null
  let noEntry: string | null = null
  let priceCap: number | null = null
  if (refAsk == null || refAsk <= 0) {
    noEntry = 'no_usable_ask'
  } else if (refAsk > cfg.packetChaseCeiling) {
    noEntry = `ask_${refAsk}_above_chase_ceiling_${cfg.packetChaseCeiling}`
  } else {
    priceCap = Math.min(round2(refAsk + cfg.packetCapBump), cfg.packetChaseCeiling)
    fireCmd = `fire_slate.sh ${gameToken}:${sideLine} ${size} ${priceCap}`
  }
  const packet: Packet = {
    fire_cmd: fireCmd,
    no_entry: noEntry,
    game_token: gameToken,
    side_line: sideLine,
    size_usd: size,
    price_cap: priceCap,
    cap_basis: capBasis,
    book: { best_ask: ref.best_ask, best_bid: ref.best_bid, source: ref.source, age_s: ref.age_s, slug: ref.slug },
    budget_note: BUDGET_NOTE,
    exec_note: EXEC_NOTE,
  }
  // §4.2: advisory size-haircut text only — NEVER modifies fire_cmd/price_cap/size_usd.
  // Carries no over_token/token_id/notional/share (safety invariant §10.1 preserved).
  if (lateGame) packet.size_hint = lateGame.size_hint
  return packet
}

// §4.1: append one `var=` segment for CASCADE_LAG cards whose late-game confidence
// is non-normal. Omitted entirely on normal/absent (keeps the common headline
// byte-identical to today). The AC15 grammar is unchanged (token appends AFTER cmd).
function lateGameSegment(lg?: LateGame | null): string {
  if (!lg || lg.confidence === 'normal') return ''
  const tag = lg.confidence === 'high_variance' ? 'HIGH' : '?'
  if (lg.confidence === 'unknown') return ' | var=?'
  const opps = lg.opps_left == null ? '?' : lg.opps_left.toFixed(1)
  const rpo = lg.runs_per_opp == null ? '?' : String(lg.runs_per_opp)
  const gap = lg.fair_vs_ou_gap == null ? '' : ` gap=${fmtSigned(lg.fair_vs_ou_gap)}`
  const askMark = lg.ask_trend === 'falling_fast' ? ' ask↓fast'
    : lg.ask_trend === 'falling' ? ' ask↓'
      : lg.ask_trend === 'rising' ? ' ask↑' : ''
  return ` | var=${tag} opps=${opps} rpo=${rpo}${gap}${askMark}`
}

export function buildHeadline(alert: any, r: RungResult, keyEvidence: string, packet?: Packet | null, lateGame?: LateGame | null): string {
  if (r.tier === 'MANAGE') return keyEvidence // MANAGE supplies its own grammar
  const ask = fmtAsk(num(r.rung.best_ask))
  const lag = fmtSigned(num(r.rung.lag_edge))
  const cmd = packet ? (packet.fire_cmd ? ` | cmd: ${packet.fire_cmd}` : ` | cmd: none (${packet.no_entry})`) : ''
  return `[${r.tier}] ${alert.game ?? alert.label} o${r.line} need${r.need} ask=${ask} lag=${lag}` +
    ` | ${r.verdict} ${r.passCount}/11 | ${keyEvidence}` + cmd + lateGameSegment(lateGame)
}

function gateEvidence(alert: any, r: RungResult): { id: string; name: string; pass: boolean; evidence: string }[] {
  const f = r.fgates
  const ev: Record<string, string> = {
    C1: r.cgates.C1.evidence ?? '',
    C2: r.cgates.C2.evidence ?? '',
    C3: r.cgates.C3.evidence ?? '',
    C4: r.cgates.C4.evidence ?? '',
    F1: `age=${Math.round(f.ageS)}s (max ${'60'}s)${f.clockSkew ? ' clock_skew' : ''}`,
    F2: `band=${r.rung.p_band} (need A)`,
    F3: `ask=${r.rung.best_ask} book_stale=${r.rung.book_stale ?? alert.book_stale}`,
    F4: `lag=${fmtSigned(num(r.rung.lag_edge))} need=${r.need} collapse=${alert.collapse_score}`,
    F5: `outs=${alert.outs} (need <3)`,
    F6: `need=${r.need} (max 2)`,
    F7: `sugg=$${r.rung.suggested_size_usd} (min 10)`,
  }
  return GATE_ORDER.map((g) => ({ id: g, name: GATE_NAMES[g], pass: r.bits[g], evidence: ev[g] }))
}

export type Card = Record<string, any>
export function buildCard(alert: any, r: RungResult, reasons: string[], cfg: Config, emitIso: string, suggested: string, packet?: Packet | null, lateGame?: LateGame | null): Card {
  const stateAge = r.cgates.C1.ageS != null ? `${r.cgates.C1.ageS}s` : 'na'
  const keyEvidence =
    `physP=${r.cgates.C2.evidence?.match(/phys_p=([\d.]+)/)?.[1] ?? '?'}` +
    ` edge=${fmtSigned(num(r.rung.lag_edge))} ouP=${r.cgates.C3.evidence?.match(/=([\d.]+)/)?.[1] ?? '?'}` +
    ` fresh=${Math.round(r.fgates.ageS)}s state=${stateAge} velo=${r.cgates.C4.pass ? (r.cgates.C4.supporting ? 'supports' : 'ok') : 'contra'}`
  const headline = buildHeadline(alert, r, keyEvidence, packet, lateGame)
  const card_id = 'c-' + sha12(`${alert.pk}|${r.line}|${r.tier}|${r.verdict}|${r.gateBits}|${r.totalRuns}|${emitIso}`)
  const card: Card = {
    schema_version: 1,
    kind: 'CORROBORATION_CARD',
    card_id,
    ts: emitIso,
    advisory_only: true,
    fire_authority: false,
    headline,
    tier: r.tier,
    verdict: r.verdict,
    game: alert.game ?? alert.label,
    pk: num(alert.pk) ?? alert.pk,
    line: r.line,
    side: 'over',
    need: r.need,
    inning: alert.inning,
    outs: num(alert.outs),
    total_runs: r.totalRuns,
    resurface_reasons: reasons,
    gate_bits: r.gateBits,
    room: r.room ?? null,
    fired_context: null,
    suggested_action: suggested,
    packet: packet ?? null,
    late_game: lateGame ?? null,
    degraded: r.degraded,
    offenses_live: r.tier === 'ROOM' ? 'not_evaluated' : undefined,
  }
  if (cfg.cardStyle === 'full') {
    card.gates = gateEvidence(alert, r)
    card.alert = { ...alert, note: undefined, target_rungs: [r.rung] }
  }
  return card
}

// Trim ladder (§8.1 / F11): drop alert (+ late_game, §5.7) → truncate evidence →
// headline-only. late_game is advisory metadata whose essence survives in the
// headline `var=` token, so it sheds in the SAME first rung as `alert`.
export function trimCard(card: Card, max: number): { json: string; trimmed: boolean; headlineOnly?: boolean } {
  let s = JSON.stringify(card)
  if (Buffer.byteLength(s, 'utf8') <= max) return { json: s, trimmed: false }
  const c2: Card = { ...card }
  delete c2.alert
  delete c2.late_game
  s = JSON.stringify(c2)
  if (Buffer.byteLength(s, 'utf8') <= max) return { json: s, trimmed: true }
  if (c2.gates) c2.gates = c2.gates.map((g: any) => ({ ...g, evidence: String(g.evidence).slice(0, 80) }))
  s = JSON.stringify(c2)
  if (Buffer.byteLength(s, 'utf8') <= max) return { json: s, trimmed: true }
  const headlineOnly: Card = {
    schema_version: card.schema_version, kind: card.kind, card_id: card.card_id, ts: card.ts,
    advisory_only: true, fire_authority: false, headline: card.headline, tier: card.tier,
    verdict: card.verdict, pk: card.pk, line: card.line, gate_bits: card.gate_bits,
    resurface_reasons: card.resurface_reasons, suggested_action: card.suggested_action,
    packet: card.packet ?? null, degraded: [...(card.degraded ?? []), 'card_trimmed'],
  }
  return { json: JSON.stringify(headlineOnly), trimmed: true, headlineOnly: true }
}

export function suggestedAction(r: RungResult, alert: any, packet?: Packet | null): string {
  const g = String(alert.game ?? alert.label ?? '').toLowerCase().replace('@', '-')
  const cmd = packet ? (packet.fire_cmd ?? `none (${packet.no_entry})`) : null
  switch (r.tier) {
    case 'ACT':
      return `Eligible per rules §2 — operator MAY fire: ${cmd ?? `fire_slate.sh ${g}:o${r.line} $5`} (manual; fire_slate re-checks the book)`
    case 'JUDGE':
      return `Manual review — fails ${failingGate(r)}${packet?.fire_cmd ? `; if judged good: ${packet.fire_cmd}` : ''}`
    case 'ROOM':
      return `ROOM not edge — discretionary punt per §2b, ≤$5, manual only, ~coin-flip+${packet?.fire_cmd ? `: ${packet.fire_cmd}` : ''}`
    case 'MANAGE':
      return `TRIM review — sells are manual: fire_slate.sh sell ${g}:o${r.line} <shares|all>`
    default:
      return ''
  }
}
const failingGate = (r: RungResult) => {
  const g = GATE_ORDER.find((g) => !r.bits[g])
  if (!g) return '(none)'
  const reason =
    g === 'C1' ? r.cgates.C1.reason : g === 'C2' ? r.cgates.C2.reason : g === 'C3' ? r.cgates.C3.reason :
      g === 'C4' ? r.cgates.C4.reason : g
  return `${g} (${reason ?? GATE_NAMES[g]})`
}

// ── Generic TTL cache w/ negative caching (§6.2) ─────────────────────────────
export class TtlCache<V> {
  private m = new Map<string, { v: V; t: number }>()
  constructor(private ttlMs: number) {}
  get(k: string, nowMs: number): V | undefined {
    const e = this.m.get(k)
    if (!e) return undefined
    if (nowMs - e.t > this.ttlMs) { this.m.delete(k); return undefined }
    return e.v
  }
  set(k: string, v: V, nowMs: number) { this.m.set(k, { v, t: nowMs }) }
}

// ════════════════════════════════════════════════════════════════════════════
// Live gate evaluators (I/O) — wrap the imported models.ts functions in caches.
// Counters expose Tier-B fetch / full-eval counts for tests & budget assertions.
// ════════════════════════════════════════════════════════════════════════════
export class GateEvaluator {
  tierbFetches = 0
  fullEvals = 0
  private slateCache: TtlCache<any>
  private stateCache: TtlCache<any>
  private ouCache: TtlCache<any>
  private resultCache: TtlCache<CGates>
  private bookCache: TtlCache<BookRef | null>
  // deps are injectable so `bun test` can exercise the cache layer without network/Redis.
  private deps: { fetchEdgeSlate: typeof fetchEdgeSlate; getState: typeof getState; getOU: typeof getOU; resetBearer: typeof resetBearer; getBook: typeof getBook }
  constructor(public cfg: Config, public veloIndex: Map<string, VeloEntry>, private clock: () => number = Date.now, deps?: Partial<GateEvaluator['deps']>) {
    this.slateCache = new TtlCache(cfg.tierbCacheS * 1000)
    this.stateCache = new TtlCache(cfg.stateCacheS * 1000)
    this.ouCache = new TtlCache(cfg.ouCacheS * 1000)
    this.resultCache = new TtlCache(cfg.corrResultCacheS * 1000)
    this.bookCache = new TtlCache(cfg.bookCacheS * 1000)
    this.deps = { fetchEdgeSlate, getState, getOU, resetBearer, getBook, ...deps }
  }

  // Live WSS book REFERENCE for one rung (§2.3). One HGETALL on the held Redis
  // connection (~1ms), negative-cached at BOOK_CACHE_S. null when the rung has no
  // over_token, models.getBook is !ok, or any error — never throws, never blocks
  // the card. Maps to a BookRef tagged source:'wss_cache'.
  async getBook(rung: any): Promise<BookRef | null> {
    const token = rung?.over_token
    if (token == null || token === '') return null
    const now = this.clock()
    const key = String(token)
    const hit = this.bookCache.get(key, now)
    if (hit !== undefined) return hit
    let ref: BookRef | null = null
    try {
      const b = await this.deps.getBook(key)
      if (b.ok) ref = { best_ask: b.best_ask, best_bid: b.best_bid, source: 'wss_cache', age_s: Math.round(b.ageS), slug: b.slug }
    } catch { ref = null }
    this.bookCache.set(key, ref, now) // negative-cached at the same TTL
    return ref
  }

  async getSlate(date: string): Promise<any> { return this.slate(date) }
  private async slate(date: string): Promise<any> {
    const now = this.clock()
    const hit = this.slateCache.get(date, now)
    if (hit !== undefined) return hit
    this.tierbFetches++
    let res = await this.deps.fetchEdgeSlate(date)
    if (!res.ok && res.status === 401) { this.deps.resetBearer(); res = await this.deps.fetchEdgeSlate(date) } // R24
    this.slateCache.set(date, res, now)
    return res
  }

  async evalC1(pk: string): Promise<GateResult> {
    const now = this.clock()
    let s = this.stateCache.get(pk, now)
    if (s === undefined) {
      try { s = await this.deps.getState(pk) } catch (e: any) { s = { ok: false, reason: 'redis_unavailable', infra: true } }
      this.stateCache.set(pk, s, now)
    }
    if (!s.ok) return { pass: false, infra: !!s.infra, reason: s.reason ?? 'no_record', evidence: s.reason ?? 'no_record' }
    // Band locally (§3.2): models.ts computes s.fresh against its own 5s const,
    // which is structurally unattainable for statsapi's ~15-30s cadence. C1 passes
    // only on sound data ≤ stateMaxAgeS; 45-120s is a SOFT fail (HOLD, ACT
    // impossible, but not counted toward multi-fail DROP); >120s/unsound = hard fail.
    const sound = !s.stale && !s.degraded && s.auth
    const age = Math.round(s.srcAge)
    // Live score piggybacks the C1 game_state read (no new I/O on the hot path).
    // Available even on soft/hard age-fails (the score doesn't expire faster than
    // the inning context the late-game block already trusts at these ages).
    const score = num(s.away_score) != null && num(s.home_score) != null
      ? { away: num(s.away_score)!, home: num(s.home_score)! } : null
    const evidence = `age=${age}s stale=${s.stale} degraded=${s.degraded} | ${s.inning_state ?? ''} ${s.inning ?? '?'} outs=${s.outs} total=${s.total}`
    if (sound && s.srcAge <= this.cfg.stateMaxAgeS) return { pass: true, ageS: age, evidence, score, inning: s.inning, inningState: s.inning_state }
    if (sound && s.srcAge <= this.cfg.stateSoftMaxAgeS)
      return { pass: false, soft: true, ageS: age, reason: 'stale_state_soft', evidence: evidence + ' (soft ≤' + this.cfg.stateSoftMaxAgeS + 's)', score, inning: s.inning, inningState: s.inning_state }
    return { pass: false, ageS: age, reason: sound ? 'stale_state' : 'state_unsound', evidence, score, inning: s.inning, inningState: s.inning_state }
  }

  async evalC2(pk: string, line: number, date: string): Promise<GateResult> {
    const slate = await this.slate(date)
    if (!slate.ok) {
      const reason = slate.status === 401 ? 'tierb_unreachable' : slate.status === 0 ? 'tierb_unreachable' : `tierb_http_${slate.status}`
      return { pass: false, infra: true, reason, evidence: reason }
    }
    const lr = lookupOverLine(slate, pk, line)
    if (!lr) return { pass: false, reason: 'line_not_in_v4', evidence: 'line not in v4-edge' }
    return {
      pass: markerOk(lr), reason: markerOk(lr) ? undefined : 'no_marker',
      evidence: `phys_p=${lr.phys_p} ask=${lr.best_ask} edge=${lr.edge} (need p>=${this.cfg.markP} & edge>=${this.cfg.markEdge})`,
    }
  }

  async evalC3(pk: string, line: number): Promise<GateResult> {
    const now = this.clock()
    const k = `${pk}:${line}`
    let o = this.ouCache.get(k, now)
    if (o === undefined) {
      try { o = await this.deps.getOU(pk, String(line)) } catch { o = { ok: false, infra: true } }
      this.ouCache.set(k, o, now)
    }
    if (!o.ok) return { pass: false, infra: !!o.infra, reason: o.infra ? 'redis_unavailable' : 'no_live_prob', evidence: 'no live_prob record' }
    const p = num(o.probability)
    const pass = p != null && p >= this.cfg.ouMinP && !o.stale_book
    return {
      pass, reason: pass ? undefined : o.stale_book ? 'stale_book' : 'low_prob',
      evidence: `P(over)=${p?.toFixed(3)} decision=${o.decision} stale_book=${o.stale_book}`,
      p, // additive: the calibrated live-ou probability, read directly by computeLateGame
    }
  }

  // Full 4-gate evaluation for one rung, result-cached on (pk,line,total,inning,outs) (§6.2).
  async evalRung(alert: any, rung: any, date: string): Promise<CGates> {
    const now = this.clock()
    const pk = String(alert.pk)
    const line = num(rung.line)!
    const ck = `${pk}|${line}|${alert.total_runs}|${alert.inning}|${alert.outs}`
    const cached = this.resultCache.get(ck, now)
    if (cached) return cached
    this.fullEvals++
    const [C1, C2, C3] = await Promise.all([
      this.evalC1(pk).catch((e) => ({ pass: false, infra: true, reason: `eval_error:C1`, evidence: String(e) })),
      this.evalC2(pk, line, date).catch((e) => ({ pass: false, infra: true, reason: `eval_error:C2`, evidence: String(e) })),
      this.evalC3(pk, line).catch((e) => ({ pass: false, infra: true, reason: `eval_error:C3`, evidence: String(e) })),
    ])
    const C4 = evalC4(pk, alert.current_pitcher, this.veloIndex)
    const gates: CGates = { C1, C2, C3, C4 }
    this.resultCache.set(ck, gates, now)
    return gates
  }
}

// All-pass stub used by the offline fixture replay (historical model state is
// not replayable — Appendix A pins C-gates all-pass).
export const STUB_PASS: CGates = {
  C1: { pass: true, evidence: 'age=0s stale=false degraded=false | (stub all-pass)' },
  C2: { pass: true, evidence: 'phys_p=0.99 ask=stub edge=stub (stub all-pass)' },
  C3: { pass: true, evidence: 'P(over)=0.990 decision=hold stale_book=false (stub)' },
  C4: { pass: true, evidence: 'no contra-velo (stub)' },
}

// ════════════════════════════════════════════════════════════════════════════
// Decision log (append-only JSONL, R20) + pipeline orchestration
// ════════════════════════════════════════════════════════════════════════════
export type DecisionSink = (line: Record<string, unknown>) => void

export type PipelineHooks = {
  gatesFor: (alert: any, rung: any) => Promise<CGates>
  bookFor?: (rung: any) => Promise<BookRef | null> // live book ref; omitted in replay → cap_basis:alert_rung
  publish?: (subject: string, json: string) => void // omitted/no-op in shadow
  sink: DecisionSink
  clearedSeed?: Map<string, Set<number>>
}

export class Pipeline {
  idemp: Idempotency
  dedup: RampDedup
  resurface: Resurface
  surface: SurfaceFilter
  sysDedup: SystemCardDedup
  cleared = new Map<string, Set<number>>()
  veloIndex = new Map<string, VeloEntry>()
  // §5.3: per-(pk|line) ask-trajectory ring (the only new mutable state), capped to
  // askTrajSamples; fed before card-build. §5.4: best-effort RAMP_STRONG score cache
  // (fallback for home_bats_again when the live game_state score is unavailable).
  askTraj = new Map<string, { ts: number[]; ask: number[] }>()
  scoreByPk = new Map<string, { away: number; home: number; ts: number }>()
  counts = { consumed: 0, decisions: 0, published: 0, shadow: 0, suppressed: 0, byTier: {} as Record<string, number>, bySuppress: {} as Record<string, number> }
  constructor(public cfg: Config, private hooks: PipelineHooks) {
    this.idemp = new Idempotency(cfg.idempTtlS * 1000)
    this.dedup = new RampDedup(cfg.rampDedupS * 1000)
    this.resurface = new Resurface(cfg)
    this.surface = new SurfaceFilter(cfg)
    this.sysDedup = new SystemCardDedup(cfg.systemCardCooldownS * 1000)
    if (hooks.clearedSeed) this.cleared = hooks.clearedSeed
  }

  /** MANAGE/TRIM check for a held (pk,line). Triggers M1/M2/M3 (§7.4); re-surface
   *  on trigger-state change; emit a MANAGE card (published at floor MANAGE+). */
  manageCheck(pk: string, line: number, game: string, pos: Held, lineRec: any, edge: number | null, nowMs: number): SurfaceDecision & { card?: Card } {
    const trigger = manageTrigger(lineRec, edge)
    if (!trigger) return { emit: false, reasons: [], suppressReason: 'no_trigger' }
    const fp = manageFingerprint(lineRec, edge)
    const dec = this.resurface.processManage(`${pk}|${line}|manage`, fp, nowMs)
    if (!dec.emit) {
      this.emitDecision({ ts: new Date(nowMs).toISOString(), pk, kind: 'MANAGE', line, tier: 'MANAGE', verdict: 'TRIM', action: 'suppressed', reason: dec.suppressReason })
      return dec
    }
    const adm = this.surface.admit(pk, 'MANAGE', nowMs)
    const emitIso = new Date(nowMs).toISOString()
    const card = buildManageCard(pk, line, game, pos, lineRec, trigger, emitIso)
    if (!adm.publish) {
      this.emitDecision({ ts: emitIso, pk, kind: 'MANAGE', line, tier: 'MANAGE', verdict: 'TRIM', action: 'suppressed', reason: adm.reason, card_id: card.card_id })
      return { ...dec, emit: false, suppressReason: adm.reason }
    }
    const live = this.cfg.mode === 'live'
    if (live && this.hooks.publish) this.hooks.publish(`${this.cfg.subjectPrefix}.${pk}`, JSON.stringify(card))
    this.emitDecision({
      ts: emitIso, pk, kind: 'MANAGE', line, tier: 'MANAGE', verdict: 'TRIM', resurface_reasons: dec.reasons,
      card_id: card.card_id, action: live ? 'published' : 'shadow_would_publish', headline: card.headline,
    })
    return { ...dec, card }
  }

  /** Emit a SYSTEM card (operational notice). Never in shadow mode (§11). */
  systemCard(reason: string, headline: string, nowMs: number) {
    if (!this.sysDedup.allow(reason, nowMs)) return
    const emitIso = new Date(nowMs).toISOString()
    const live = this.cfg.mode === 'live'
    if (live && this.hooks.publish) {
      const card = { schema_version: 1, kind: 'SYSTEM_CARD', card_id: 'c-' + sha12(`SYSTEM|${reason}|${emitIso}`), ts: emitIso, advisory_only: true, fire_authority: false, headline, reason, since: emitIso }
      this.hooks.publish(`${this.cfg.subjectPrefix}.system`, JSON.stringify(card))
    }
    this.emitDecision({ ts: emitIso, pk: null, kind: 'SYSTEM_CARD', tier: 'DROP', action: live ? 'published' : 'suppressed', reason: `system:${reason}`, headline })
  }

  private bump(o: Record<string, number>, k: string) { o[k] = (o[k] ?? 0) + 1 }

  /** §5.3: push one (ts, best_ask) sample into the per-(pk|line) ask ring (newest
   *  last), capped to askTrajSamples. No-op when the ask isn't numeric. Returns the
   *  ring slice (within askTrajWindowS) for the late-game trend read. PURE-ish (only
   *  mutates this.askTraj). GC'd with game state (same lifecycle as `cleared`). */
  private feedAskRing(pk: string, line: number, ask: number | null, nowMs: number): { ts: number[]; ask: number[] } {
    const key = `${pk}|${line}`
    let ring = this.askTraj.get(key)
    if (!ring) { ring = { ts: [], ask: [] }; this.askTraj.set(key, ring) }
    if (ask != null) {
      ring.ts.push(nowMs)
      ring.ask.push(ask)
      const cap = this.cfg.askTrajSamples
      if (ring.ts.length > cap) { ring.ts.splice(0, ring.ts.length - cap); ring.ask.splice(0, ring.ask.length - cap) }
    }
    const windowMs = this.cfg.askTrajWindowS * 1000
    const ts: number[] = [], asks: number[] = []
    for (let i = 0; i < ring.ts.length; i++) if (nowMs - ring.ts[i] <= windowMs) { ts.push(ring.ts[i]); asks.push(ring.ask[i]) }
    return { ts, ask: asks }
  }

  /** Fresh RAMP_STRONG score side-channel for one pk, or null past TTL (§5.4). */
  private freshScore(pk: string, nowMs: number): ScoreRec {
    const rec = this.scoreByPk.get(pk)
    if (rec && nowMs - rec.ts <= this.cfg.scoreCacheS * 1000) return { away: rec.away, home: rec.home }
    return null
  }

  private emitDecision(line: Record<string, unknown>) {
    this.counts.decisions++
    const action = line.action as string
    if (action === 'published') this.counts.published++
    else if (action === 'shadow_would_publish') this.counts.shadow++
    else this.counts.suppressed++
    this.bump(this.counts.byTier, String(line.tier))
    if (line.reason) this.bump(this.counts.bySuppress, String(line.reason))
    this.hooks.sink({ mode: this.cfg.mode, ...line })
  }

  ingestVelo(msg: any) {
    if (!msg || (msg.kind !== 'VELO_SURGE' && msg.kind !== 'VELO_DECLINE')) return
    this.veloIndex.set(veloKey(msg.game_pk, msg.name), {
      direction: msg.direction, severity: msg.severity, delta: num(msg.delta_vs_baseline_mph),
      z: num(msg.z), ts: msg.ts, kind: msg.kind,
    })
  }

  /** Consume one ramp-alert message. nowMs is the pinned clock (alert ts in replay, Date.now() live). */
  async consume(raw: string, nowMs: number): Promise<void> {
    this.counts.consumed++
    let a: any
    try { a = JSON.parse(raw) } catch {
      return this.emitDecision({ ts: new Date(nowMs).toISOString(), pk: null, kind: null, tier: 'DROP', action: 'suppressed', reason: 'malformed' })
    }
    if (a == null || a.kind == null || a.pk == null || a.ts == null)
      return this.emitDecision({ ts: new Date(nowMs).toISOString(), pk: a?.pk ?? null, kind: a?.kind ?? null, tier: 'DROP', action: 'suppressed', reason: 'malformed' })

    const pk = String(a.pk)
    if (this.idemp.seen(pk, a.kind, a.ts, nowMs)) {
      log('debug', 'idempotent_skip', { pk, kind: a.kind, ts: a.ts })
      return
    }

    // ── kind routing (§5.4) ──
    if (a.kind === 'RAMP_STRONG') {
      // §5.4: best-effort score side-channel — parse `score` ("A-H", away-home) into
      // the per-pk cache BEFORE the (unchanged) DROP. Pure side-effect; the live
      // game_state score (via getState) is the primary source, this is the fallback.
      const sm = String(a.score ?? '').match(/^(\d+)-(\d+)$/)
      if (sm) this.scoreByPk.set(pk, { away: Number(sm[1]), home: Number(sm[2]), ts: nowMs })
      const { pass } = this.dedup.check(a, nowMs)
      const reason = pass ? 'ramp_strong_policy' : 'ramp_strong_echo'
      return this.emitDecision({ ts: a.ts, pk, kind: a.kind, line: num(a.over_line), tier: 'DROP', action: 'suppressed', reason })
    }
    if (a.kind === 'BOOK_STALE_CONFIRM_REQUIRED')
      return this.emitDecision({ ts: a.ts, pk, kind: a.kind, tier: 'DROP', action: 'suppressed', reason: 'book_stale_confirm' })
    if (a.kind !== 'CASCADE_LAG')
      return this.emitDecision({ ts: a.ts, pk, kind: a.kind, tier: 'DROP', action: 'suppressed', reason: 'unknown_kind' })

    // ── CASCADE_LAG ──
    if (!Array.isArray(a.target_rungs) || a.target_rungs.length === 0)
      return this.emitDecision({ ts: a.ts, pk, kind: a.kind, tier: 'DROP', action: 'suppressed', reason: 'malformed' })

    // track cleared lines (current alert counts toward "≥2 cleared")
    if (!this.cleared.has(pk)) this.cleared.set(pk, new Set())
    const clearedSet = this.cleared.get(pk)!
    if (a.cleared_line != null) clearedSet.add(num(a.cleared_line)!)

    // evaluate gates per rung (async), then tier (pure)
    const gatesByLine = new Map<number, CGates>()
    for (const r of a.target_rungs) gatesByLine.set(num(r.line)!, await this.hooks.gatesFor(a, r))
    const results = tierAlert(a, (r) => gatesByLine.get(num(r.line)!)!, clearedSet, this.cfg, nowMs)

    // §5.3: feed the ask-trajectory ring for EVERY rung (before card-build) and stash
    // the windowed slice per line for the late-game block. Advisory-only; no effect on
    // tiering/verdict/gate_bits (the block is metadata, AC-LG1).
    const trajByLine = new Map<number, { ts: number[]; ask: number[] }>()
    const scoreRec = this.freshScore(pk, nowMs)
    for (const r of results) trajByLine.set(r.line, this.feedAskRing(pk, r.line, num(r.rung.best_ask), nowMs))

    // re-surface + surface-floor + emit, lowest line first (R14, already sorted)
    const toPublish: { r: RungResult; reasons: string[] }[] = []
    for (const r of results) {
      const fp = fingerprintOf(r)
      const dec = this.resurface.process(`${pk}|${r.line}`, { ...r, fp }, nowMs)
      if (!dec.emit) {
        this.emitDecision({
          ts: a.ts, pk, kind: a.kind, line: r.line, tier: r.tier, verdict: r.verdict,
          gate_bits: r.gateBits, action: 'suppressed', reason: dec.suppressReason,
        })
        continue
      }
      toPublish.push({ r, reasons: dec.reasons })
    }

    // rate caps prefer highest rank within the batch (§7.6.2 "keep the highest-rank card")
    toPublish.sort((x, y) => TIER_RANK[y.r.tier] - TIER_RANK[x.r.tier])
    for (const { r, reasons } of toPublish) {
      const adm = this.surface.admit(pk, r.tier, nowMs)
      if (!adm.publish) {
        this.emitDecision({
          ts: a.ts, pk, kind: a.kind, line: r.line, tier: r.tier, verdict: r.verdict,
          gate_bits: r.gateBits, resurface_reasons: reasons, action: 'suppressed', reason: adm.reason,
        })
        continue
      }
      const emitIso = new Date(nowMs).toISOString()
      // Pull the live book REFERENCE only AFTER admit passes (bounded by the rate
      // caps); never blocks the card (§2.3). Replay passes no bookFor → null.
      const book = this.hooks.bookFor ? await this.hooks.bookFor(r.rung).catch(() => null) : null
      // §3/§5.6: compute the advisory late-game block (pure; never throws). The score
      // comes first from the live game_state read piggybacked on C1, then the
      // RAMP_STRONG side-channel cache. fire_cmd/price_cap are NOT affected.
      const traj = trajByLine.get(r.line)
      const lg = computeLateGame(a, r, r.cgates, traj?.ask, traj?.ts, scoreRec, this.cfg, nowMs)
      const packet = buildPacket(a, r, book, this.cfg, lg)
      const card = buildCard(a, r, reasons, this.cfg, emitIso, suggestedAction(r, a, packet), packet, lg)
      const { json, trimmed, headlineOnly } = trimCard(card, this.cfg.cardMaxBytes)
      const subject = `${this.cfg.subjectPrefix}.${pk}`
      const live = this.cfg.mode === 'live'
      if (live && this.hooks.publish) this.hooks.publish(subject, json)
      this.emitDecision({
        ts: emitIso, pk, kind: a.kind, line: r.line, tier: r.tier, verdict: r.verdict,
        gate_bits: r.gateBits, resurface_reasons: reasons, card_id: card.card_id,
        action: live ? 'published' : 'shadow_would_publish', headline: card.headline,
        bytes: Buffer.byteLength(json, 'utf8'), reason: trimmed ? (headlineOnly ? 'card_trimmed' : 'card_shrunk') : undefined,
        subject,
      })
    }
  }
}

// ════════════════════════════════════════════════════════════════════════════
// Offline fixture replay (validation; stubbed C-gates; clock pinned per alert)
// ════════════════════════════════════════════════════════════════════════════
export async function replay(fixturePath: string, outPath: string, env = process.env) {
  const cfg = loadConfig(env)
  LOG_THRESHOLD = LEVELS[(cfg.logLevel as Level)] ?? LEVELS.info
  const lines = (await Bun.file(fixturePath).text()).trim().split('\n').filter(Boolean)
  const alerts = lines.map((l) => JSON.parse(l)).sort((a, b) => Date.parse(a.ts) - Date.parse(b.ts))

  const out: string[] = []
  const sink: DecisionSink = (o) => out.push(JSON.stringify(o))
  const pipe = new Pipeline(cfg, { gatesFor: async () => STUB_PASS, sink })

  for (const a of alerts) await pipe.consume(JSON.stringify(a), Date.parse(a.ts))

  await Bun.write(outPath, out.join('\n') + '\n')
  return { cfg, counts: pipe.counts, out, alerts }
}

// ════════════════════════════════════════════════════════════════════════════
// Live runner (NATS) — shadow publishes nothing; cards are advisory-only.
// ════════════════════════════════════════════════════════════════════════════
async function runLive(cfg: Config) {
  LOG_THRESHOLD = LEVELS[(cfg.logLevel as Level)] ?? LEVELS.info
  const { connect, DeliverPolicy, AckPolicy } = await import('nats')
  const instanceId = sha12(`${Date.now()}|${process.pid}`)
  log('info', 'startup', { mode: cfg.mode, floor: cfg.surfaceFloor, style: cfg.cardStyle, instance_id: instanceId, nats: cfg.natsUrl })

  await Bun.$`mkdir -p ${cfg.logDir}`.quiet().catch(() => {})
  const logPath = join(cfg.logDir, `corroborator-${etDate()}.jsonl`)
  const logFh = await Bun.file(logPath).writer()
  const sink: DecisionSink = (o) => { logFh.write(JSON.stringify(o) + '\n'); logFh.flush() }

  const nc = await connect({ servers: cfg.natsUrl, name: `corroborator-${instanceId}`, reconnect: true, maxReconnectAttempts: -1 })
  log('info', 'nats_connected', { url: cfg.natsUrl })
  const js = nc.jetstream()
  const jsm = await nc.jetstreamManager()

  const evaluator = new GateEvaluator(cfg, new Map())
  const publish = cfg.mode === 'live' ? (subject: string, json: string) => nc.publish(subject, new TextEncoder().encode(json)) : undefined
  const pipe = new Pipeline(cfg, { gatesFor: (a, r) => evaluator.evalRung(a, r, etDate()), bookFor: (r) => evaluator.getBook(r), publish, sink })
  // share the velo index with the evaluator
  ;(evaluator as any).veloIndex = pipe.veloIndex

  // RAMP_ALERTS durable consumers (unique names per C-c)
  const ensure = async (durable: string, filter: string, deliver: 'new' | 'all') => {
    const ccfg: any = { durable_name: durable, filter_subject: filter, ack_policy: AckPolicy.Explicit, max_deliver: 5, deliver_policy: deliver === 'all' ? DeliverPolicy.All : DeliverPolicy.New }
    try { await jsm.consumers.info('RAMP_ALERTS', durable) } catch { await jsm.consumers.add('RAMP_ALERTS', ccfg) }
    return js.consumers.get('RAMP_ALERTS', durable)
  }
  const rampC = await ensure(cfg.durableRamp, 'polymarket.ramp.alert', 'new')
  const veloC = await ensure(cfg.durableVelo, 'ramp.v4.velo', 'all')

  ;(async () => {
    for await (const m of await veloC.consume()) {
      try { pipe.ingestVelo(JSON.parse(new TextDecoder().decode(m.data))) } catch {}
      m.ack()
    }
  })().catch((e) => log('warn', 'velo_loop_ended', { err: String(e) }))

  ;(async () => {
    for await (const m of await rampC.consume()) {
      try { await pipe.consume(new TextDecoder().decode(m.data), Date.now()) }
      catch (e) { log('error', 'consume_error', { err: String(e) }) }
      m.ack()
    }
  })().catch((e) => log('warn', 'ramp_loop_ended', { err: String(e) }))

  // ── MANAGE: positions poll (held-set) + live-ou flip subscription (§7.4) ──
  const held = new Map<string, Held & { pk: string; game: string }>() // `${pk}|${line}` -> held
  let lastGoodPositions = 0
  let manageDisabled = false
  const pollPositions = async () => {
    try {
      const proc = Bun.spawn(['bash', '-lc', cfg.positionsCmd], { stdout: 'pipe', stderr: 'ignore' })
      const text = await new Response(proc.stdout).text()
      const code = await proc.exited
      const parsed = parsePositions(text)
      if (code !== 0 || !parsed.ok) throw new Error(`positions exit=${code}`)
      const slate = await evaluator.getSlate(etDate())
      held.clear()
      for (const h of parsed.positions) {
        const pk = slate.ok ? resolvePkFromSlate(h, slate) : null
        if (!pk) { log('info', 'manage_unmatched', { slug: h.slug }); continue }
        const g = (slate.games ?? []).find((x: any) => String(x.game_pk) === pk)
        held.set(`${pk}|${h.line}`, { ...h, pk, game: g?.label ?? `${h.away.toUpperCase()}@${h.home.toUpperCase()}` })
      }
      lastGoodPositions = Date.now()
      manageDisabled = false
    } catch (e) {
      if (Date.now() - lastGoodPositions > cfg.positionsMaxAgeS * 1000) {
        manageDisabled = true
        pipe.systemCard('manage_disabled', 'MANAGE disabled — positions.sh failing > 300s', Date.now())
      }
      log('warn', 'positions_poll_failed', { err: String(e) })
    }
  }
  await pollPositions()
  setInterval(pollPositions, cfg.positionsPollS * 1000)

  ;(async () => {
    const sub = nc.subscribe('mlb.ou.live_prob.*')
    for await (const m of sub) {
      if (manageDisabled) continue
      let payload: any
      try { payload = JSON.parse(new TextDecoder().decode(m.data)).payload } catch { continue }
      const pk = String(payload?.game_pk)
      for (const lr of payload?.lines ?? []) {
        const key = `${pk}|${num(lr.line)}`
        const h = held.get(key)
        if (!h) continue // non-held → discarded without logging (§5.1)
        const slate = await evaluator.getSlate(etDate()).catch(() => ({ ok: false }))
        const edge = slate.ok ? num(lookupOverLine(slate, pk, num(lr.line))?.edge) : null
        pipe.manageCheck(pk, num(lr.line)!, h.game, h, lr, edge, Date.now())
      }
    }
  })().catch((e) => log('warn', 'liveou_loop_ended', { err: String(e) }))

  for (const sig of ['SIGTERM', 'SIGINT'] as const)
    process.on(sig, async () => {
      sink({ ts: new Date().toISOString(), pk: null, kind: 'SHUTDOWN', tier: 'DROP', action: 'suppressed', reason: 'shutdown', mode: cfg.mode })
      try { logFh.flush() } catch {}
      try { await nc.drain() } catch {}
      process.exit(0)
    })

  log('info', 'consuming', { ramp: cfg.durableRamp, velo: cfg.durableVelo, log: logPath })
}

async function smoke(cfg: Config) {
  // SAFE reachability check: connect, confirm RAMP_ALERTS exists, disconnect.
  // Creates NO consumer, publishes NOTHING — cannot interfere with the live stream.
  const { connect } = await import('nats')
  const nc = await connect({ servers: cfg.natsUrl, name: `corroborator-smoke-${Date.now()}`, reconnect: false })
  const jsm = await nc.jetstreamManager()
  const info = await jsm.streams.info('RAMP_ALERTS')
  log('info', 'smoke_ok', { stream: 'RAMP_ALERTS', messages: info.state.messages, subjects: info.config.subjects })
  await nc.drain()
}

// ════════════════════════════════════════════════════════════════════════════
// CLI
// ════════════════════════════════════════════════════════════════════════════
if (import.meta.main) {
  const [cmd, arg] = process.argv.slice(2)
  const cfg = loadConfig()
  if (cmd === 'replay') {
    const fixture = arg ?? resolveHome('~/git/alloyium/docs/ramp_alerts_filtered-2026-06-11.jsonl')
    const outPath = resolveHome('~/git/alloyium/logs/corroborator-shadow.jsonl')
    await Bun.$`mkdir -p ${dirname(outPath)}`.quiet().catch(() => {})
    const { counts } = await replay(fixture, outPath)
    console.log('\n=== fixture replay: tier distribution (CORR_MODE=' + cfg.mode + ', floor=' + cfg.surfaceFloor + ') ===')
    console.log('alert messages consumed:', counts.consumed)
    console.log('decisions logged      :', counts.decisions, '(= published + shadow_would_publish + suppressed)')
    console.log('  published           :', counts.published)
    console.log('  shadow_would_publish:', counts.shadow)
    console.log('  suppressed          :', counts.suppressed)
    console.log('by tier (pre-floor)   :', JSON.stringify(counts.byTier))
    console.log('suppress reasons      :', JSON.stringify(counts.bySuppress))
    console.log('decision log written  :', outPath)
    process.exit(0)
  }
  if (cmd === 'smoke') { await smoke(cfg); process.exit(0) }
  await runLive(cfg)
}
