#!/usr/bin/env bun
// Model-fleet helper — corroborate ramp/cascade alerts against the live model fleet.
// Per ~/git/OPS/example-network/docs/ops/live_game_model_catalog_for_agents.md. READ-ONLY, advisory.
//
//   bun models.ts state <game_pk>                       # game-state 5s freshness gate
//   bun models.ts ou    <game_pk> <line>                # live in-game O/U probability
//   bun models.ts edge  [game_pk] [over_line] [--date D]# Tier-B v4-edge (✅ marker)
//   bun models.ts corroborate <game_pk> <over_line> [--date D]   # full CONFIRM/HOLD verdict
//
// Exit code: 0 = CONFIRM, 1 = HOLD (so a caller can branch on it).
import { RedisClient } from 'bun'

const REDIS = process.env.MODELS_REDIS_URL ?? 'redis://127.0.0.1:6379/1' // db1 = fire-path cache
const TIERB = process.env.TIERB_URL ?? 'http://127.0.0.1:8000'
const MAX_AGE_S = Number(process.env.STATE_MAX_AGE_S ?? 5)
export const MARK_P = 0.6, MARK_EDGE = 0.05 // Tier-B ✅ marker: phys_p>=0.60 AND edge>=+0.05

const r = new RedisClient(REDIS)
const argv = process.argv.slice(2)
const dateIdx = argv.indexOf('--date')
// Slate date is America/New_York, NOT UTC — Tier-B's slate rolls on the ET date,
// so a UTC default returns the wrong (next) day's edges after ~8pm ET.
const etDate = () => new Intl.DateTimeFormat('en-CA', { timeZone: 'America/New_York' }).format(new Date())
const DATE = dateIdx >= 0 ? argv[dateIdx + 1] : etDate()
const args = dateIdx >= 0 ? argv.filter((_, i) => i !== dateIdx && i !== dateIdx + 1) : argv
const ageS = (iso: string) => (Date.now() - new Date(iso).getTime()) / 1000

let _tok: string | null = null
function bearer(): string {
  if (_tok) return _tok
  const p = Bun.spawnSync(['docker', 'exec', 'dashboard-backend', 'printenv', 'DASHBOARD_API_BEARER_TOKEN'])
  _tok = new TextDecoder().decode(p.stdout).trim()
  return _tok
}
// Clear the cached bearer so the next bearer() re-execs docker (refresh-on-401, R24).
// Additive export; the CLI path never calls this, so CLI behavior is unchanged.
export function resetBearer(): void { _tok = null }

// Per-team live score parsed from the game_state record. The score lives in the
// `state` subobject (state.away_score / state.home_score) on every live record,
// alongside inning/outs/total_runs, and is authoritative: away_score + home_score
// == total_runs on every record observed (StatsAPI linescore.teams.{away,home}.runs).
// Falls back to source_payload.liveData.linescore.teams.*.runs (the raw feed) when
// the flattened state fields are absent, then to cross_check.espn_*_score. Returns
// null when no score is present (early/odd records). PURE.
export function scoreFromStateRecord(g: any): { away: number; home: number } | null {
  const s = g?.state ?? {}
  const sa = Number(s.away_score), sh = Number(s.home_score)
  if (Number.isFinite(sa) && Number.isFinite(sh)) return { away: sa, home: sh }
  const ls = g?.source_payload?.liveData?.linescore?.teams ?? {}
  const la = Number(ls?.away?.runs), lh = Number(ls?.home?.runs)
  if (Number.isFinite(la) && Number.isFinite(lh)) return { away: la, home: lh }
  const cc = g?.cross_check ?? {}
  const ca = Number(cc.espn_away_score), ch = Number(cc.espn_home_score)
  if (Number.isFinite(ca) && Number.isFinite(ch)) return { away: ca, home: ch }
  return null
}

export async function getState(pk: string) {
  const raw = await r.get(`game_state:mlb:${pk}`)
  if (!raw) return { ok: false as const, reason: 'no_record' }
  const g = JSON.parse(raw), s = g.state ?? {}
  const srcAge = g.source_ts ? ageS(g.source_ts) : (g.age_s_at_publish ?? Infinity)
  const fresh = !g.stale && !g.degraded && g.source_ts_authoritative !== false && srcAge <= MAX_AGE_S
  const score = scoreFromStateRecord(g) // additive; away/home live runs or null
  return { ok: true as const, fresh, srcAge, stale: !!g.stale, degraded: !!g.degraded,
    auth: g.source_ts_authoritative !== false, source: g.source,
    away: g.away_team, home: g.home_team,
    inning: s.inning, inning_state: s.inning_state, outs: s.outs, total: s.total_runs,
    away_score: score?.away ?? null, home_score: score?.home ?? null }
}

export async function getOU(pk: string, line: string) {
  const raw = await r.get(`mlb:ou:live_prob:${pk}:${line}`)
  if (!raw) return { ok: false as const }
  const o = JSON.parse(raw)
  return { ok: true as const, line: o.line, side: o.side, probability: o.probability,
    decision: o.decision, stale_book: !!o.stale_book, position_at_risk: !!o.position_at_risk }
}

async function getEdge(pk: string | null, line: string | null) {
  const res = await fetch(`${TIERB}/api/v1/v4/edge?date=${DATE}`, { headers: { Authorization: `Bearer ${bearer()}` } })
  if (!res.ok) return { ok: false as const, status: res.status }
  const d: any = await res.json()
  const game = pk ? (d.games ?? []).find((x: any) => String(x.game_pk) === String(pk)) : null
  const lineRec = game && line ? (game.lines ?? []).find((l: any) => l.side === 'over' && Number(l.line) === Number(line)) : null
  return { ok: true as const, games: d.games ?? [], ranked: d.ranked ?? [], game, lineRec }
}
export const markerOk = (lr: any) => !!lr && lr.phys_p >= MARK_P && (lr.edge ?? -1) >= MARK_EDGE

// ── Importable gate helpers for the corroboration middleware (§6.1) ──────────
// `fetchEdgeSlate` is the uncached fetch half of getEdge with an EXPLICIT date
// (the CLI's getEdge keeps using module-level DATE; these are additive and do
// not change any CLI code path). `lookupOverLine` is getEdge's pure lookup half.
export type EdgeSlate =
  | { ok: true; games: any[]; ranked: any[] }
  | { ok: false; status: number }
export async function fetchEdgeSlate(date: string): Promise<EdgeSlate> {
  let res: Response
  try {
    res = await fetch(`${TIERB}/api/v1/v4/edge?date=${date}`, { headers: { Authorization: `Bearer ${bearer()}` } })
  } catch {
    return { ok: false as const, status: 0 } // network error / unreachable
  }
  if (!res.ok) return { ok: false as const, status: res.status }
  const d: any = await res.json()
  return { ok: true as const, games: d.games ?? [], ranked: d.ranked ?? [] }
}
export function lookupOverLine(slate: { games?: any[] }, pk: string | number | null, line: string | number | null): any | null {
  if (pk == null || line == null) return null
  const game = (slate.games ?? []).find((x: any) => String(x.game_pk) === String(pk))
  if (!game) return null
  return (game.lines ?? []).find((l: any) => l.side === 'over' && Number(l.line) === Number(line)) ?? null
}

// Read the WSS subscriber's BBO hash for one token (same cache book.py --realtime
// uses). Additive; the CLI never calls it.
export async function getBook(tokenId: string) {
  let h: Record<string, string> | null
  try { h = await r.send('HGETALL', [`book:${tokenId}`]) } catch { return { ok: false as const, infra: true } }
  if (!h || h.best_ask == null || h.best_ask === '') return { ok: false as const }
  const ts = h.ts_ingest ?? h.ts_event
  return {
    ok: true as const,
    best_ask: Number(h.best_ask),
    best_bid: h.best_bid != null && h.best_bid !== '' ? Number(h.best_bid) : null,
    slug: h.market_slug ?? null,
    ageS: ts ? ageS(ts) : Infinity,
  }
}

async function main() {
  const [cmd, pk, line] = args
  if (cmd === 'state') {
    const s = await getState(pk)
    console.log(JSON.stringify(s, null, 2))
    return s.ok && s.fresh ? 0 : 1
  }
  if (cmd === 'ou') {
    console.log(JSON.stringify(await getOU(pk, line), null, 2))
    return 0
  }
  if (cmd === 'edge') {
    const e = await getEdge(pk ?? null, line ?? null)
    if (!e.ok) { console.log('edge FAILED http', e.status); return 1 }
    if (e.lineRec) console.log(`${e.game.label} over ${line}: phys_p=${e.lineRec.phys_p} ask=${e.lineRec.best_ask} edge=${e.lineRec.edge} marker=${e.lineRec.marker}`)
    else console.log(`top edges (${DATE}):`, e.ranked.slice(0, 8).map((x: any) => `${x.label} ${x.side}${x.line} e=${x.edge}${x.marker ? '✅' : ''}`).join('  '))
    return 0
  }
  if (cmd === 'corroborate') {
    const [s, e, ou] = await Promise.all([getState(pk), getEdge(pk, line), getOU(pk, line)])
    const lr = e.ok ? e.lineRec : null
    const g1 = s.ok && s.fresh
    const g2 = markerOk(lr)
    const g3 = ou.ok && ou.probability != null && ou.probability >= MARK_P && !ou.stale_book
    const verdict = g1 && g2 && g3 ? 'CONFIRM' : 'HOLD'
    const Y = (b: boolean) => (b ? '✅' : '❌')
    console.log(`\n=== ${verdict}  —  ${(s.ok && s.away) || '?'}@${(s.ok && s.home) || '?'} pk=${pk} OVER ${line}  (${DATE}) ===`)
    console.log(`  ${Y(g1)} gate1 fresh-state : ${s.ok ? `age=${Math.round((s as any).srcAge)}s stale=${(s as any).stale} degraded=${(s as any).degraded} (max ${MAX_AGE_S}s) | ${(s as any).inning_state ?? ''} ${(s as any).inning ?? '?'} outs=${(s as any).outs} total=${(s as any).total}` : s.reason}`)
    console.log(`  ${Y(g2)} gate2 Tier-B ✅    : ${lr ? `phys_p=${lr.phys_p} ask=${lr.best_ask} edge=${lr.edge} (need p>=${MARK_P} & edge>=${MARK_EDGE})` : 'line not in v4-edge'}`)
    console.log(`  ${Y(g3)} gate3 live-ou      : ${ou.ok ? `P(over)=${ou.probability?.toFixed?.(3)} decision=${ou.decision} stale_book=${ou.stale_book}` : 'no live_prob record'}`)
    console.log(`  ⚠️ gate4 velo / gate5 house-rules: operator/manual (not auto-evaluated yet)`)
    console.log(`  → ${verdict}${verdict === 'CONFIRM' ? ' (advisory — operator still approves the fire)' : ''}\n`)
    return verdict === 'CONFIRM' ? 0 : 1
  }
  console.log('usage: state <pk> | ou <pk> <line> | edge [pk] [over_line] | corroborate <pk> <over_line>  [--date YYYY-MM-DD]')
  return 2
}
// CLI preserved verbatim; only runs when executed directly, so `import`ing this
// module (corroborator.ts) does NOT trigger the CLI (R10 / AC4).
if (import.meta.main) { process.exit(await main()) }
