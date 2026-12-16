#!/usr/bin/env bun
// loadprofile.ts — ONE consolidated per-game LOAD PROFILE for a binary win-all/lose-all
// Polymarket O/U trader. It pulls every relevant model into a single screen so the operator
// can pick the highest win-probability legs and avoid tail-exposed high unders.
//
// In a binary system the decision metric is "probability the LINE WINS", not price or EV room.
// So this view leads with per-line win-probability and the game's front/back load profile.
//
//   bun scripts/loadprofile.ts <game_pk> [--json] [--date YYYY-MM-DD]
//
// READ-ONLY / ADVISORY. It only GETs the gameday board, Tier-B v4-edge, live-ou (Redis db1),
// and live game state (Redis db1 / StatsAPI). It NEVER POSTs to a trade/fire subject and it
// does NOT import or modify models.ts / models-sim.ts / corroborator.ts / webhook.ts.
//
// Consolidation backbone = gameday board row (it already carries per_inning / game_matrix /
// model / divergence / recommendation / risks); Tier-B edge + live-ou are overlaid on top.
import { RedisClient } from 'bun'

// ── endpoints / config (verified host bindings) ──────────────────────────────
const BOARD = process.env.BOARD_URL ?? 'http://127.0.0.1:8000'        // gameday board / dashboard-backend
const TIERB = process.env.TIERB_URL ?? 'http://127.0.0.1:8000'        // Tier-B v4-edge (same host)
const REDIS = process.env.MODELS_REDIS_URL ?? 'redis://127.0.0.1:6379/1' // db1 = fire-path cache
const STATS = 'https://statsapi.mlb.com'
const MAX_AGE_S = Number(process.env.STATE_MAX_AGE_S ?? 5)             // models.ts fire-freshness gate
const DISPLAY_AGE_S = Number(process.env.STATE_DISPLAY_AGE_S ?? 90)    // header-display tolerance for redis state
const MARK_P = 0.6, MARK_EDGE = 0.05                                   // Tier-B ✅ marker: phys_p>=0.60 AND edge>=+0.05

// ── argv / flags ─────────────────────────────────────────────────────────────
const argv = process.argv.slice(2)
const JSON_OUT = argv.includes('--json')
const dateIdx = argv.indexOf('--date')
// Slate date is America/New_York, NOT UTC — Tier-B's slate and the board roll on the ET date,
// so a UTC default returns the wrong (next) day's row after ~8pm ET. (copied from models.ts:23)
const etDate = () => new Intl.DateTimeFormat('en-CA', { timeZone: 'America/New_York' }).format(new Date())
const DATE = dateIdx >= 0 ? argv[dateIdx + 1] : etDate()
const positional = argv.filter((a, i) => a !== '--json' && (dateIdx < 0 || (i !== dateIdx && i !== dateIdx + 1)))
const PK = positional[0]

const r = new RedisClient(REDIS)

// ── bearer token at runtime via docker exec (never hardcode the secret; models.ts:29) ────────
let _tok: string | null = null
function bearer(): string {
  if (_tok) return _tok
  const p = Bun.spawnSync(['docker', 'exec', 'dashboard-backend', 'printenv', 'DASHBOARD_API_BEARER_TOKEN'])
  _tok = new TextDecoder().decode(p.stdout).trim()
  return _tok
}

// ── small helpers ────────────────────────────────────────────────────────────
const pct = (x: number | null | undefined, d = 1) => (x == null || Number.isNaN(Number(x)) ? '  —  ' : `${(Number(x) * 100).toFixed(d)}%`)
const pctRaw = (x: number | null | undefined, d = 1) => (x == null || Number.isNaN(Number(x)) ? '  —  ' : `${Number(x).toFixed(d)}%`) // already a percent
const num = (x: any, d = 2) => (x == null || Number.isNaN(Number(x)) ? '—' : Number(x).toFixed(d))
const pad = (s: any, n: number) => String(s).padEnd(n)
const lpad = (s: any, n: number) => String(s).padStart(n)
async function getJSON(url: string, opts: RequestInit = {}, timeoutMs = 25000): Promise<any> {
  const res = await fetch(url, { ...opts, signal: AbortSignal.timeout(timeoutMs) })
  if (!res.ok) throw new Error(`HTTP ${res.status} ${res.statusText} — ${url}`)
  return res.json()
}
function dump(obj: any) { console.log(JSON.stringify(obj, null, 2)) }

// ── live header state: Redis db1 game_state if fresh, else StatsAPI feed/live, else pregame ──
type Header = {
  source: 'redis' | 'statsapi' | 'pregame' | 'none'
  away: string; home: string; status: string; abstract: string
  live: boolean; age_s: number | null; fresh: boolean | null
  inning?: number; inning_state?: string; outs?: number; balls?: number; strikes?: number
  away_score?: number; home_score?: number; total?: number
}
async function redisState(pk: string): Promise<Header | null> {
  const raw = await r.get(`game_state:mlb:${pk}`)
  if (!raw) return null
  const g = JSON.parse(raw), s = g.state ?? {}
  const age = g.source_ts ? (Date.now() - new Date(g.source_ts).getTime()) / 1000 : (g.age_s_at_publish ?? Infinity)
  const fresh = !g.stale && !g.degraded && g.source_ts_authoritative !== false && age <= MAX_AGE_S
  const abstract = s.abstract_game_state ?? '?'
  if (abstract !== 'Live' || age > DISPLAY_AGE_S) return null // not usable for a live header
  return {
    source: 'redis', live: true, age_s: Math.round(age), fresh,
    away: g.away_team ?? '?', home: g.home_team ?? '?', status: s.status ?? abstract, abstract,
    inning: s.inning, inning_state: s.inning_state ?? s.inning_half, outs: s.outs, balls: s.balls, strikes: s.strikes,
    away_score: s.away_score, home_score: s.home_score, total: s.total_runs,
  }
}
async function statsApiState(pk: string): Promise<Header | null> {
  // field paths verified live against models-sim.ts:fetchLive
  const d = await getJSON(`${STATS}/api/v1.1/game/${pk}/feed/live`, {}, 15000).catch(() => null)
  if (!d) return null
  const gd = d.gameData ?? {}, ld = d.liveData ?? {}, ls = ld.linescore ?? {}
  const cp = ld.plays?.currentPlay ?? {}, c = cp.count ?? {}
  const abstract = gd.status?.abstractGameState ?? '?'
  const away = gd.teams?.away?.abbreviation ?? '?', home = gd.teams?.home?.abbreviation ?? '?'
  if (abstract !== 'Live') {
    return { source: 'pregame', live: false, age_s: null, fresh: null, away, home,
      status: gd.status?.detailedState ?? abstract, abstract }
  }
  const away_score = ls.teams?.away?.runs ?? 0, home_score = ls.teams?.home?.runs ?? 0
  return {
    source: 'statsapi', live: true, age_s: null, fresh: null, away, home,
    status: gd.status?.detailedState ?? abstract, abstract,
    inning: ls.currentInning, inning_state: ls.inningState ?? ls.inningHalf,
    outs: c.outs ?? ls.outs ?? 0, balls: c.balls ?? ls.balls ?? 0, strikes: c.strikes ?? ls.strikes ?? 0,
    away_score, home_score, total: away_score + home_score,
  }
}
async function getHeader(pk: string, row: any): Promise<Header> {
  const fromRedis = await redisState(pk).catch(() => null)
  if (fromRedis) return fromRedis
  const fromStats = await statsApiState(pk).catch(() => null)
  if (fromStats) return fromStats
  // pregame / no live state — fall back to board row
  return {
    source: row ? 'pregame' : 'none', live: false, age_s: null, fresh: null,
    away: row?.away_team ?? '?', home: row?.home_team ?? '?',
    status: row?.status ?? '?', abstract: row?.abstract_game_state ?? '?',
  }
}
function headerLine(h: Header, pk: string): string {
  const base = `${h.away}@${h.home} pk=${pk} status=${h.status}`
  if (!h.live) return `${base} | (no live state — ${h.abstract === '?' ? 'pregame' : h.abstract})`
  const src = h.source === 'redis' ? `redis age=${h.age_s}s${h.fresh ? ' fresh' : ' stale'}` : 'statsapi'
  return `${base} | ${h.inning_state ?? ''} ${h.inning ?? '?'}, ${h.outs ?? '?'} out, ${h.balls ?? 0}-${h.strikes ?? 0}, ` +
    `${h.away}${h.away_score}-${h.home}${h.home_score} total=${h.total} [${src}]`
}

// ── live-ou per-line (Redis db1). The per-line key publishes P(OVER) only. ───────────────────
async function liveOu(pk: string, line: number): Promise<{ pOver: number; stale: boolean; decision: string } | null> {
  const raw = await r.get(`mlb:ou:live_prob:${pk}:${line}`)
  if (!raw) return null
  const o = JSON.parse(raw)
  if (o.probability == null) return null
  return { pOver: Number(o.probability), stale: !!o.stale_book, decision: o.decision ?? '?' }
}

// ── total-run distribution → mean + right-tail P(total >= L) ─────────────────────────────────
function distStats(dist: Record<string, number> | null | undefined) {
  if (!dist) return null
  const entries = Object.entries(dist).map(([k, v]) => [Number(k), Number(v)] as [number, number])
  const total = entries.reduce((a, [, v]) => a + v, 0) || 1
  const mean = entries.reduce((a, [k, v]) => a + k * v, 0) / total
  const pGE = (L: number) => entries.filter(([k]) => k >= L).reduce((a, [, v]) => a + v, 0) / total
  return { mean, pGE, total }
}

function frontBackLabel(fb: string | null | undefined): string {
  const v = (fb ?? '').toLowerCase()
  if (v === 'front') return 'FRONT-LOADED'
  if (v === 'back') return 'BACK-LOADED'
  if (v === 'even' || v === 'balanced') return 'BALANCED'
  return (fb ?? 'unknown').toUpperCase()
}
const isBackish = (fb: string | null | undefined) => ['back', 'even'].includes((fb ?? '').toLowerCase())

// ── per-line consolidation ───────────────────────────────────────────────────────────────────
type LineRow = {
  line: number; listed: boolean; floor: boolean
  side: 'Over' | 'Under'; p_win: number      // favored side + its win-probability (binary "line wins")
  p_over: number; p_under: number
  phys_p: number | null; phys_over: number | null; phys_under: number | null; edge: number | null; marker: boolean; ask: number | null
  live_win_p: number | null; live_stale: boolean // live-ou prob for the favored side
  house_cap: string | null; gate_label: string | null // only when this exact (line,side) is a model leg
  tail_loss_p: number | null                  // for unders: right-tail P(total > line) = loss probability
}
function buildRows(row: any, edgeGame: any, ouMap: Map<number, { pOver: number; stale: boolean }>, ds: ReturnType<typeof distStats>): LineRow[] {
  const gm = row?.game_matrix ?? {}
  const ladder: any[] = gm.line_clear_probs ?? []
  const model = row?.model ?? {}
  const edgeLines: any[] = edgeGame?.lines ?? []
  const findEdge = (line: number, side: 'Over' | 'Under') =>
    edgeLines.find((l) => Number(l.line) === line && String(l.side).toLowerCase() === side.toLowerCase()) ?? null
  const houseLeg = (line: number, side: 'Over' | 'Under') => {
    const leg = side === 'Over' ? model.over : model.under
    return leg && Number(leg.line) === line ? leg : null
  }
  return ladder.map((e) => {
    const pOver = Number(e.p_over), pUnder = Number(e.p_under)
    const side: 'Over' | 'Under' = pUnder > pOver ? 'Under' : 'Over'
    const eg = findEdge(Number(e.line), side)
    const egOver = findEdge(Number(e.line), 'Over')
    const egUnder = findEdge(Number(e.line), 'Under')
    const ou = ouMap.get(Number(e.line)) ?? null
    const leg = houseLeg(Number(e.line), side)
    return {
      line: Number(e.line), listed: !!e.listed, floor: !!e.is_floor,
      side, p_win: Math.max(pOver, pUnder), p_over: pOver, p_under: pUnder,
      phys_p: eg ? Number(eg.phys_p) : null,
      phys_over: egOver && egOver.phys_p != null ? Number(egOver.phys_p) : null,
      phys_under: egUnder && egUnder.phys_p != null ? Number(egUnder.phys_p) : null,
      edge: eg ? Number(eg.edge) : null,
      marker: eg ? (!!eg.marker || (Number(eg.phys_p) >= MARK_P && Number(eg.edge) >= MARK_EDGE)) : false,
      ask: eg && eg.best_ask != null ? Number(eg.best_ask) : null,
      live_win_p: ou ? (side === 'Over' ? ou.pOver : 1 - ou.pOver) : null, live_stale: ou ? ou.stale : false,
      house_cap: leg?.buy_price_cap ?? null, gate_label: leg?.gate_label ?? null,
      tail_loss_p: side === 'Under' && ds ? ds.pGE(Number(e.line) + 1e-9) : null, // P(total > line) busts a high under
    }
  })
}

// ── main ───────────────────────────────────────────────────────────────────────────────────────
async function main(): Promise<number> {
  if (!PK || !/^\d+$/.test(PK)) { usage(); return 2 }

  // backbone: gameday board row
  let board: any
  try {
    board = await getJSON(`${BOARD}/api/v1/gameday/board?date=${DATE}&window_hours=48`,
      { headers: { Authorization: `Bearer ${bearer()}` } }, 30000)
  } catch (e: any) { console.error(`error: gameday board fetch failed — ${e?.message ?? e}`); return 1 }
  const row = (board.rows ?? []).find((x: any) => String(x.game_pk) === String(PK))
  if (!row) { console.error(`error: no gameday-board row for pk=${PK} on ${DATE} (window 48h). Wrong date or pk?`); return 1 }

  // overlays: Tier-B v4-edge + live-ou + live header
  const edge = await getJSON(`${TIERB}/api/v1/v4/edge?date=${DATE}`,
    { headers: { Authorization: `Bearer ${bearer()}` } }, 25000).catch(() => null)
  const edgeGame = edge ? (edge.games ?? []).find((x: any) => String(x.game_pk) === String(PK)) : null
  const header = await getHeader(PK, row)

  const gm = row.game_matrix ?? {}, pi = row.per_inning ?? {}, model = row.model ?? {}
  const ds = distStats(pi.game_total_run_distribution)

  // live-ou per line (only the ladder lines we'll display)
  const ladderLines: number[] = (gm.line_clear_probs ?? []).map((e: any) => Number(e.line))
  const ouMap = new Map<number, { pOver: number; stale: boolean }>()
  await Promise.all(ladderLines.map(async (ln) => { const o = await liveOu(PK, ln); if (o) ouMap.set(ln, o) }))
  const ouAvailable = ouMap.size > 0

  const rows = buildRows(row, edgeGame, ouMap, ds)

  // ── bottom-line analytics ──
  const listedRows = rows.filter((x) => x.listed)
  const sortedAll = [...rows].sort((a, b) => b.p_win - a.p_win)
  const sortedListed = [...listedRows].sort((a, b) => b.p_win - a.p_win)
  const mean = gm.total_runs_mean ?? ds?.mean ?? null
  const backish = isBackish(gm.front_back)
  // high unders = favored-Under listed lines at/above the mean: these carry the late-blowup tail
  const tailUnders = listedRows.filter((x) => x.side === 'Under' && mean != null && x.line >= mean)
    .sort((a, b) => a.line - b.line)

  if (JSON_OUT) {
    return dumpJson(PK, header, row, gm, pi, ds, rows, { sortedAll, sortedListed, tailUnders, ouAvailable, mean, backish })
  }

  // ── render ──
  const W = 84
  console.log('\n' + '═'.repeat(W))
  console.log(` LOAD PROFILE  ·  ${headerLine(header, PK)}`)
  console.log(`               slate ${DATE} ET · ${row.matchup ?? `${header.away}@${header.home}`} · advisory / read-only`)
  console.log('═'.repeat(W))

  // 1) LOAD PROFILE
  console.log(`\n LOAD PROFILE`)
  console.log(`   shape         : ${frontBackLabel(gm.front_back)}  (expected_after_6=${pctRaw(pi.expected_after_6_pct)} of runs post-inning-6` +
    `${gm.decision_grade != null ? `, decision_grade=${gm.decision_grade}` : ''})`)
  console.log(`   total runs    : mean=${num(mean, 2)}   nrfi=${pctRaw(pi.nrfi_pct)}   scoreless_thru_2=${pctRaw(pi.scoreless_through_2_pct)}`)
  if (ds) {
    const keyL = [Math.round(mean ?? 8), ...listedRows.map((x) => x.line)].filter((v, i, a) => a.indexOf(v) === i).sort((a, b) => a - b)
    console.log(`   right tail    : ` + keyL.map((L) => `P(≥${L})=${pct(ds.pGE(L), 0)}`).join('  '))
    console.log(`                   (right tail = the blow-up risk that busts a high UNDER)`)
  }

  // 2) PER-LINE WIN LADDER
  console.log(`\n PER-LINE WIN LADDER   (p_win = probability the FAVORED side wins — the binary metric)`)
  console.log('   ' + pad('LINE', 6) + pad('SIDE', 6) + lpad('p_win', 7) + '  ' + lpad('physP o/u', 11) + ' ' + pad(' ✅', 3) +
    lpad('liveOU', 7) + lpad('ask', 6) + '   house cap / gate')
  console.log('   ' + '─'.repeat(W - 3))
  const topListedWin = sortedListed[0]?.p_win ?? -1
  for (const x of rows) {
    const star = x.marker ? '✅' : '  '
    const winFlag = x.listed && x.p_win === topListedWin ? ' ◀ top listed' : ''
    const tag = x.listed ? (x.floor ? '·L·floor' : '·L') : ''
    const house = x.house_cap ? `${x.house_cap}  ${x.gate_label ?? ''}` : ''
    console.log('   ' +
      pad(x.line.toFixed(1), 6) +
      pad(x.side, 6) +
      lpad(pct(x.p_win, 1), 7) + '  ' +
      lpad((x.phys_over == null && x.phys_under == null) ? '—' : `${x.phys_over == null ? '—' : pct(x.phys_over, 0)}/${x.phys_under == null ? '—' : pct(x.phys_under, 0)}`, 11) + ' ' + pad(star, 3) +
      lpad(x.live_win_p == null ? '—' : pct(x.live_win_p, 1), 7) +
      lpad(x.ask == null ? '—' : `$${x.ask.toFixed(2)}`, 6) +
      '   ' + pad(house, 26) + tag + winFlag)
  }
  console.log(`   listed=tradeable market line (·L)${ouAvailable ? '' : '   ·   liveOU: no live_prob records (pregame)'}`)

  // 3) MODEL READ (board's own narrative)
  const dv = row.divergence ?? {}
  console.log(`\n MODEL READ`)
  if (row.recommendation) console.log(`   rec    : ${row.recommendation}`)
  if (dv.flag) console.log(`   diverge: ${dv.flag} (${dv.severity ?? '?'}, score ${num(dv.score, 1)}) — ${dv.reason ?? ''}`)
  console.log(`   house legs:`)
  for (const side of ['over', 'under'] as const) {
    const leg = model[side]
    if (!leg) continue
    console.log(`     ${pad(side.toUpperCase(), 5)} ${leg.line}  p_win=${pctRaw(leg.p_win)}  cap=${leg.buy_price_cap ?? '—'}  ` +
      `gate=${leg.gate_label ?? '—'} (${leg.gate_state ?? '?'})${leg.risk_note ? `  · ${leg.risk_note}` : ''}`)
  }
  for (const rk of (row.risks ?? [])) console.log(`   risk   : ${rk}`)

  // 4) BOTTOM-LINE READ
  console.log(`\n BOTTOM-LINE READ`)
  if (sortedListed.length) {
    const w = sortedListed[0]
    console.log(`   ✅ highest-p_win tradeable leg: ${w.side} ${w.line.toFixed(1)} @ p_win=${pct(w.p_win, 1)}` +
      `${w.phys_p != null ? ` (TierB phys_p=${pct(w.phys_p, 1)}${w.marker ? ' ✅' : ''})` : ''}` +
      `${w.live_win_p != null ? ` live=${pct(w.live_win_p, 1)}` : ''}${w.house_cap ? `  cap ${w.house_cap}` : ''}`)
    const others = sortedListed.slice(1, 3).filter((x) => x.p_win >= 0.6)
    if (others.length) console.log(`      next: ` + others.map((x) => `${x.side} ${x.line.toFixed(1)} ${pct(x.p_win, 0)}`).join('  ·  '))
  }
  // highest p_win overall (incl. unlisted ladder rungs) for context — e.g. the low-line over floor
  const floorRead = sortedAll[0]
  if (floorRead && (!sortedListed.length || floorRead.line !== sortedListed[0].line)) {
    const label = floorRead.side === 'Over' ? 'structural over-floor' : 'highest-p_win rung overall'
    console.log(`   ↑ ${label}: ${floorRead.side} ${floorRead.line.toFixed(1)} clears ${pct(floorRead.p_win, 1)}` +
      `${floorRead.listed ? '' : ' (not a listed market — context only)'}`)
  }
  if (tailUnders.length) {
    console.log(`   ⚠️ TAIL-RISK high UNDERs (need the game to STAY under a high number — a late blow-up busts them):`)
    for (const u of tailUnders) {
      const lossP = u.tail_loss_p
      console.log(`      UNDER ${u.line.toFixed(1)}: wins ${pct(u.p_win, 1)} but loses ${lossP == null ? '—' : pct(lossP, 1)} ` +
        `right-tail P(total>${u.line.toFixed(1)})${u.house_cap ? `  ·  house cap ${u.house_cap} ${u.gate_label ?? ''}` : '  ·  house cap —'}`)
    }
    console.log(`      ${backish ? `game shape is ${frontBackLabel(gm.front_back)} → late scoring amplifies this tail.`
      : `game shape is ${frontBackLabel(gm.front_back)}, but high unders still carry the standard late-blow-up tail (mean=${num(mean, 1)}).`}`)
  } else {
    console.log(`   (no favored high-UNDER among listed lines — no late-blow-up tail leg to flag)`)
  }
  console.log(`\n   ↳ advisory load profile — NOT a fire signal. Operator approves every fire.`)
  console.log('═'.repeat(W) + '\n')
  return 0
}

function dumpJson(pk: string, header: Header, row: any, gm: any, pi: any, ds: any, rows: LineRow[], extra: any) {
  dump({
    subcommand: 'loadprofile', date_et: DATE, game_pk: Number(pk),
    matchup: row.matchup, status: row.status, header,
    load_profile: {
      front_back: gm.front_back, front_back_label: frontBackLabel(gm.front_back),
      expected_after_6_pct: pi.expected_after_6_pct, decision_grade: gm.decision_grade,
      total_runs_mean: gm.total_runs_mean ?? ds?.mean ?? null, nrfi_pct: pi.nrfi_pct,
      scoreless_through_2_pct: pi.scoreless_through_2_pct,
      right_tail: ds ? Object.fromEntries([...new Set([Math.round(ds.mean), ...rows.filter((x) => x.listed).map((x) => x.line)])]
        .sort((a, b) => a - b).map((L) => [`P_ge_${L}`, Number(ds.pGE(L).toFixed(4))])) : null,
    },
    per_line: rows,
    model: { recommendation: row.recommendation, divergence: row.divergence, risks: row.risks, over: row.model?.over, under: row.model?.under },
    bottom_line: {
      highest_p_win_listed: extra.sortedListed[0] ?? null,
      highest_p_win_overall: extra.sortedAll[0] ?? null,
      tail_risk_high_unders: extra.tailUnders,
      live_ou_available: extra.ouAvailable, back_loaded: extra.backish,
    },
  })
}

function usage() {
  console.log(`loadprofile — ONE consolidated per-game LOAD PROFILE for a binary win-all/lose-all O/U trader.
  Leads with per-line WIN-probability + the game's front/back load profile (ADVISORY, read-only).

  bun scripts/loadprofile.ts <game_pk> [--json] [--date YYYY-MM-DD]

    <game_pk>   MLB gamePk (e.g. 824997 = COL@ATH).
    --json      machine-readable output.
    --date      slate date (America/New_York). Defaults to today ET (${etDate()}).

  Find a live pk:  curl 'https://statsapi.mlb.com/api/v1/schedule?sportId=1&date=${etDate()}'  (abstractGameState=Live)
  Sources: gameday board (backbone) + Tier-B v4-edge + live-ou (Redis db1) + live state (Redis db1 / StatsAPI).
  This view colors the operator's pick; it carries NO fire authority and never POSTs.`)
}

if (import.meta.main) process.exit(await main())
