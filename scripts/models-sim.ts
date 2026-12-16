#!/usr/bin/env bun
// models-sim.ts — "deep conviction reads" companion to models.ts.
// Per ~/git/OPS/example-network/docs/ops/live_game_model_catalog_for_agents.md §5 (simulator),
// §7 (gameday board), §8 (M1 policy).
//
// ADVISORY / READ-ONLY. These are on-demand at-bat / pitcher-batter projection reads —
// color & conviction, NOT O/U fire signals. They only call read/sim/inference endpoints;
// nothing here ever POSTs to a trade/fire subject. The operator still fires.
//
//   bun models-sim.ts atbat     <game_pk> [--json]   # at-bat outcome distribution (sim, ~10s)
//   bun models-sim.ts nextpitch <game_pk> [--json]   # M1 next-pitch policy (what's coming, ~15ms)
//   bun models-sim.ts bvp       <game_pk> [--date D] [--json]   # batter-vs-pitcher matchup context
//
// Sibling to models.ts; it does NOT import or modify models.ts / corroborator.ts.

// ── Endpoints (verified host bindings, catalog §0) ───────────────────────────
const SIM = process.env.SIM_URL ?? 'http://127.0.0.1:8102' // mlb-game-simulator
const M1 = process.env.M1_URL ?? '' // M1 policy endpoint; configured via M1_URL, never a hard-coded host (#14559)
const BOARD = process.env.BOARD_URL ?? 'http://127.0.0.1:8000' // gameday board / dashboard-backend
const STATS = 'https://statsapi.mlb.com'

// ── argv / flags ─────────────────────────────────────────────────────────────
const argv = process.argv.slice(2)
const JSON_OUT = argv.includes('--json')
const dateIdx = argv.indexOf('--date')
// Slate date is America/New_York, NOT UTC — Tier-B's slate (and the board) rolls on the
// ET date, so a UTC default returns the wrong (next) day's row after ~8pm ET. (models.ts:23)
const etDate = () => new Intl.DateTimeFormat('en-CA', { timeZone: 'America/New_York' }).format(new Date())
const DATE = dateIdx >= 0 ? argv[dateIdx + 1] : etDate()
const args = argv.filter((a, i) => a !== '--json' && (dateIdx < 0 || (i !== dateIdx && i !== dateIdx + 1)))

// ── bearer token at runtime via docker exec (never hardcode the secret; models.ts:29) ──
let _tok: string | null = null
function bearer(): string {
  if (_tok) return _tok
  const p = Bun.spawnSync(['docker', 'exec', 'dashboard-backend', 'printenv', 'DASHBOARD_API_BEARER_TOKEN'])
  _tok = new TextDecoder().decode(p.stdout).trim()
  return _tok
}

// ── small helpers ────────────────────────────────────────────────────────────
const pct = (x: number | null | undefined, d = 1) => (x == null || Number.isNaN(x) ? '—' : `${(x * 100).toFixed(d)}%`)
const num = (x: any, d = 3) => (x == null || Number.isNaN(Number(x)) ? '—' : Number(x).toFixed(d))
async function getJSON(url: string, opts: RequestInit = {}, timeoutMs = 20000): Promise<any> {
  const res = await fetch(url, { ...opts, signal: AbortSignal.timeout(timeoutMs) })
  if (!res.ok) throw new Error(`HTTP ${res.status} ${res.statusText} — ${url}`)
  return res.json()
}
function dump(obj: any) { console.log(JSON.stringify(obj, null, 2)) }

// ── live game state from StatsAPI (v1.1 feed/live) ───────────────────────────
// Field paths verified live 2026-06-12 against pk 823370 (MIA@PIT):
//   gameData.teams.{away,home}.abbreviation / status / datetime.officialDate
//   liveData.linescore.{currentInning,inningState,offense.batter,defense.pitcher,teams.*.runs}
//   liveData.plays.currentPlay.{count,matchup.{batSide,pitchHand}}  (freshest count + handedness)
//   liveData.boxscore.teams.*.players.ID<pid>.stats.pitching.{numberOfPitches,battersFaced}
type LiveState = {
  pk: number; away: string; home: string; game_date: string
  abstract: string; detailed: string
  inning: number; inningState: string; half: 'top' | 'bottom'; half_top: number
  outs: number; balls: number; strikes: number
  away_score: number; home_score: number
  batter_id: number | null; batter_name: string; batter_stand: string
  pitcher_id: number | null; pitcher_name: string; pitcher_throws: string
  on1: boolean; on2: boolean; on3: boolean; base_state: number; runnersLabel: string
  batting_score: number; fielding_score: number
  pitcher_pitch_count: number; pitcher_batters_faced: number; tto: number
}
async function fetchLive(pk: string): Promise<LiveState> {
  const d = await getJSON(`${STATS}/api/v1.1/game/${pk}/feed/live`, {}, 15000)
  const gd = d.gameData ?? {}, ld = d.liveData ?? {}, ls = ld.linescore ?? {}
  const cp = ld.plays?.currentPlay ?? {}, mu = cp.matchup ?? {}, c = cp.count ?? {}
  const off = ls.offense ?? {}, def = ls.defense ?? {}
  const inningState: string = ls.inningState ?? ls.inningHalf ?? ''
  const half: 'top' | 'bottom' = /top/i.test(inningState) ? 'top' : 'bottom'
  // Prefer currentPlay.count (freshest mid-PA) and fall back to linescore.
  const balls = c.balls ?? ls.balls ?? 0
  const strikes = c.strikes ?? ls.strikes ?? 0
  const outs = c.outs ?? ls.outs ?? 0
  const away_score = ls.teams?.away?.runs ?? 0
  const home_score = ls.teams?.home?.runs ?? 0
  // base_state bitmask: bit0(1)=1B, bit1(2)=2B, bit2(4)=3B (tierb/transition_exact.py:11-13).
  const on1 = !!off.first?.id, on2 = !!off.second?.id, on3 = !!off.third?.id
  const base_state = (on1 ? 1 : 0) + (on2 ? 2 : 0) + (on3 ? 4 : 0)
  const pid = def.pitcher?.id ?? mu.pitcher?.id ?? null
  // pitcher pitch-count / batters-faced from the boxscore (for M1 tto / pitch_count ctx).
  let pitches = 0, bf = 0
  if (pid != null) {
    for (const side of ['away', 'home'] as const) {
      const p = ld.boxscore?.teams?.[side]?.players?.[`ID${pid}`]
      const pit = p?.stats?.pitching
      if (pit) { pitches = pit.numberOfPitches ?? pit.pitchesThrown ?? 0; bf = pit.battersFaced ?? 0; break }
    }
  }
  const stand = mu.batSide?.code ?? off.batter?.batSide?.code ?? 'R'
  const throws = mu.pitchHand?.code ?? def.pitcher?.pitchHand?.code ?? 'R'
  return {
    pk: Number(pk), away: gd.teams?.away?.abbreviation ?? '?', home: gd.teams?.home?.abbreviation ?? '?',
    game_date: gd.datetime?.officialDate ?? DATE,
    abstract: gd.status?.abstractGameState ?? '?', detailed: gd.status?.detailedState ?? '?',
    inning: ls.currentInning ?? 1, inningState, half, half_top: half === 'top' ? 1 : 0,
    outs, balls, strikes, away_score, home_score,
    batter_id: off.batter?.id ?? mu.batter?.id ?? null, batter_name: off.batter?.fullName ?? mu.batter?.fullName ?? '?', batter_stand: stand,
    pitcher_id: pid, pitcher_name: def.pitcher?.fullName ?? mu.pitcher?.fullName ?? '?', pitcher_throws: throws,
    on1, on2, on3, base_state,
    runnersLabel: [on1 && '1B', on2 && '2B', on3 && '3B'].filter(Boolean).join(' ') || 'empty',
    batting_score: half === 'top' ? away_score : home_score,
    fielding_score: half === 'top' ? home_score : away_score,
    pitcher_pitch_count: pitches, pitcher_batters_faced: bf, tto: Math.floor(bf / 9) + 1,
  }
}
function liveHeader(s: LiveState): string {
  return `${s.away}@${s.home} pk=${s.pk} — ${s.inningState} ${s.inning}, ${s.outs} out, ` +
    `${s.balls}-${s.strikes}, runners:${s.runnersLabel}, score ${s.away}${s.away_score}-${s.home}${s.home_score} (${s.detailed})`
}
function assertLive(s: LiveState, need: 'matchup' | 'state') {
  if (s.abstract !== 'Live') console.error(`  ⚠️ game is "${s.detailed}" (abstract=${s.abstract}) — state may be empty/pregame.`)
  if (need === 'matchup' && (s.batter_id == null || s.pitcher_id == null))
    throw new Error(`no live batter/pitcher on the linescore (game not in a live PA: ${s.detailed})`)
}

// ── 1. atbat — deep at-bat outcome distribution (simulator /simulate/at-bat) ──
async function atbat(pk: string) {
  const s = await fetchLive(pk)
  assertLive(s, 'matchup')
  const body = {
    away: s.away, home: s.home, game_pk: s.pk, game_date: s.game_date,
    batter_id: s.batter_id, pitcher_id: s.pitcher_id, half: s.half,
    inning: s.inning, outs: s.outs, balls: s.balls, strikes: s.strikes,
    runner_on_1b: s.on1, runner_on_2b: s.on2, runner_on_3b: s.on3,
    away_score: s.away_score, home_score: s.home_score,
    n_sims: 200, sample_size: 10,
  }
  // Heavy ~10s on-demand conviction read — generous timeout.
  const r = await getJSON(`${SIM}/simulate/at-bat`, {
    method: 'POST', headers: { 'Content-Type': 'application/json' }, body: JSON.stringify(body),
  }, 60000)

  const dist = r.pa_outcome_distribution ?? {}
  const seqs: any[] = r.sampled_sequences ?? []
  const pHit = (dist.single ?? 0) + (dist.double ?? 0) + (dist.triple ?? 0) + (dist.home_run ?? 0)
  const pXBH = (dist.double ?? 0) + (dist.triple ?? 0) + (dist.home_run ?? 0)
  const pOnBase = pHit + (dist.walk_or_hbp ?? 0)
  // runs-added: mean runs over the literal sampled sequences (small n = sample_size).
  const runsArr = seqs.map((q) => Number(q.runs_scored ?? 0))
  const meanRuns = runsArr.length ? runsArr.reduce((a, b) => a + b, 0) / runsArr.length : null
  // pitch-mix across all pitches in the sampled sequences (advisory "what got thrown this PA").
  const mix: Record<string, number> = {}
  let totalPitches = 0
  for (const q of seqs) for (const p of (q.pitches ?? [])) { mix[p.pitch_type] = (mix[p.pitch_type] ?? 0) + 1; totalPitches++ }
  const mixTop = Object.entries(mix).sort((a, b) => b[1] - a[1])

  if (JSON_OUT) {
    return dump({
      subcommand: 'atbat', live: s, request: body,
      context: r.context, model_source: r.model_source,
      pitch_model_readiness: r.pitch_model_readiness ?? null, wall_time_seconds: r.wall_time_seconds,
      pa_outcome_distribution: dist, pa_outcome_counts: r.pa_outcome_counts ?? {},
      derived: { p_hit: pHit, p_xbh: pXBH, p_on_base: pOnBase, mean_runs_in_pa: meanRuns, sampled_n: seqs.length, pitch_mix: mix },
      sampled_sequences: seqs,
    })
  }

  console.log(`\n=== AT-BAT READ (sim ${r.engine ?? '?'}, ${num(r.wall_time_seconds, 1)}s, n_sims=${body.n_sims}) ===`)
  console.log(`  ${liveHeader(s)}`)
  console.log(`  ${s.batter_name} (${s.batter_stand}, slot ${r.context?.batter?.slot ?? '?'}) vs ${s.pitcher_name} (${s.pitcher_throws})`)
  console.log(`  model_source=${r.model_source ?? '?'}  readiness=${r.pitch_model_readiness?.status ?? r.pitch_model_readiness ?? 'n/a'}`)
  console.log(`\n  PA outcome distribution:`)
  console.log(`    on-base   ${pct(pOnBase).padStart(7)}   (hit ${pct(pHit)} · BB/HBP ${pct(dist.walk_or_hbp)})`)
  console.log(`    hit       ${pct(pHit).padStart(7)}   (1B ${pct(dist.single)} · 2B ${pct(dist.double)} · 3B ${pct(dist.triple)} · HR ${pct(dist.home_run)})`)
  console.log(`    XBH       ${pct(pXBH).padStart(7)}`)
  console.log(`    strikeout ${pct(dist.strikeout).padStart(7)}`)
  console.log(`    out-in-pl ${pct(dist.out_in_play).padStart(7)}`)
  console.log(`    avg pitches/PA ${num(dist.avg_pitches_per_pa, 2)}`)
  console.log(`    mean runs in PA ${meanRuns == null ? '—' : meanRuns.toFixed(2)}  (over ${seqs.length} sampled sequences)`)
  if (mixTop.length)
    console.log(`\n  pitch mix (sampled, ${totalPitches} pitches): ` + mixTop.map(([t, n]) => `${t} ${pct(n / totalPitches, 0)}`).join('  '))
  if (seqs.length) {
    console.log(`  example sequences:`)
    for (const q of seqs.slice(0, 4)) {
      const seqStr = (q.pitches ?? []).map((p: any) => p.pitch_type).join('-')
      console.log(`    ${seqStr.padEnd(22)} → ${q.pa_outcome}${q.runs_scored ? ` (+${q.runs_scored})` : ''}`)
    }
  }
  console.log(`\n  ↳ advisory conviction read — NOT a fire signal. Operator decides.\n`)
}

// ── 2. nextpitch — M1 pitch policy (what's likely coming) ────────────────────
async function nextpitch(pk: string) {
  if (!M1) throw new Error('M1_URL is not configured; the M1 policy endpoint has no hard-coded default')
  const s = await fetchLive(pk)
  assertLive(s, 'matchup')
  // Request schema confirmed from m1/serving/service.py:52-58 (warmup) + serving/probe.py:46-55.
  // The server takes {history, current:{ctx, pitcher_id, batter_id, park, season}, want}.
  const season = Number(s.game_date.slice(0, 4)) || Number(DATE.slice(0, 4))
  const body = {
    history: [] as any[],
    current: {
      ctx: {
        balls: s.balls, strikes: s.strikes, outs: s.outs, base_state: s.base_state,
        score_fielding: s.fielding_score, score_batting: s.batting_score,
        inning: s.inning, half_top: s.half_top, tto: s.tto,
        pitch_count: s.pitcher_pitch_count || 1, pitch_of_pa: s.balls + s.strikes + 1,
        stand: s.batter_stand, p_throws: s.pitcher_throws,
      },
      pitcher_id: s.pitcher_id, batter_id: s.batter_id,
      park: s.home, ump_id: null, catcher_id: null, season,
    },
    want: { type_probs: true, zone_probs: true, n_loc_samples: 256, loc_sample: true, release_sample: true, seed: 7 },
  }
  const r = await getJSON(`${M1}/v1/next-pitch`, {
    method: 'POST', headers: { 'Content-Type': 'application/json' }, body: JSON.stringify(body),
  }, 15000)

  const tp: [string, number][] = Object.entries(r.type_probs ?? {}).map(([k, v]) => [k, Number(v)] as [string, number]).sort((a, b) => b[1] - a[1])
  const eng = r.engine_type_probs ?? {}
  const zp = r.zone_probs ?? {}

  if (JSON_OUT) {
    return dump({ subcommand: 'nextpitch', live: s, request: body, model_version: r.model_version, latency_ms: r.latency_ms,
      type_probs: r.type_probs, engine_type_probs: eng, zone_probs: zp, loc_sample: r.loc_sample, release_sample: r.release_sample, command: r.command })
  }

  console.log(`\n=== NEXT-PITCH READ (M1 ${r.model_version ?? '?'}, ${num(r.latency_ms, 1)}ms) ===`)
  console.log(`  ${liveHeader(s)}`)
  console.log(`  ${s.pitcher_name} (${s.pitcher_throws}) → ${s.batter_name} (${s.batter_stand})  [tto≈${s.tto}, pc≈${s.pitcher_pitch_count}]`)
  console.log(`\n  What's likely coming next:`)
  console.log(`    pitch type:  ` + tp.slice(0, 5).map(([k, v]) => `${k} ${pct(v, 0)}`).join('  '))
  const engOrder = ['fastball', 'slider', 'curveball', 'changeup', 'other'].filter((k) => k in eng)
  console.log(`    class:       ` + engOrder.map((k) => `${k} ${pct(eng[k], 0)}`).join('  '))
  const zOrder = ['heart', 'shadow', 'chase', 'waste'].filter((k) => k in zp)
  console.log(`    location:    ` + zOrder.map((k) => `${k} ${pct(zp[k], 0)}`).join('  '))
  if (r.loc_sample || r.release_sample) {
    const ls = r.loc_sample ?? {}, rs = r.release_sample ?? {}
    console.log(`    sampled:     ${ls.type ?? '?'} @ (px ${num(ls.px, 2)}, pz ${num(ls.pz, 2)})  velo ${num(rs.velo, 1)} spin ${num(rs.spin, 0)}`)
  }
  const top = tp[0]
  if (top) console.log(`\n  ↳ conviction: most-likely next pitch is ${top[0]} (${pct(top[1], 0)}). Color/read only — not a fire input.\n`)
}

// ── 3. bvp — batter-vs-pitcher matchup context (gameday board + StatsAPI) ─────
async function bvp(pk: string) {
  // Board date computed in ET (Tier-B rolls on the ET date).
  const board = await getJSON(`${BOARD}/api/v1/gameday/board?date=${DATE}&window_hours=48`,
    { headers: { Authorization: `Bearer ${bearer()}` } }, 25000)
  const row = (board.rows ?? []).find((x: any) => String(x.game_pk) === String(pk))
  const s = await fetchLive(pk).catch(() => null)

  // current batter season hitting line from StatsAPI
  let batterStat: any = null, batterName = s?.batter_name ?? '?', batterId = s?.batter_id ?? null
  if (batterId != null) {
    const season = Number((s?.game_date ?? DATE).slice(0, 4))
    const st = await getJSON(`${STATS}/api/v1/people/${batterId}/stats?stats=season&group=hitting&season=${season}`, {}, 12000).catch(() => null)
    batterStat = st?.stats?.[0]?.splits?.[0]?.stat ?? null
  }

  const bvp = row?.bvp_evidence ?? null
  const probable = row?.probable_starters ?? {}
  const lowTrust = (e: any) => !!e && (e.coverage_tier === 'FALLBACK_ONLY' || (e.confidence ?? 1) < 0.4)

  if (JSON_OUT) {
    return dump({ subcommand: 'bvp', date: DATE, game_pk: Number(pk), found: !!row,
      matchup: row?.matchup ?? (s ? `${s.away}@${s.home}` : null), status: row?.status ?? s?.detailed,
      bvp_evidence: bvp, low_trust: { away: lowTrust(bvp?.away), home: lowTrust(bvp?.home) },
      probable_starters: probable, current_pitcher: s ? { id: s.pitcher_id, name: s.pitcher_name, throws: s.pitcher_throws } : null,
      current_batter: { id: batterId, name: batterName, stand: s?.batter_stand, season_hitting: batterStat } })
  }

  console.log(`\n=== BvP MATCHUP CONTEXT — ${row?.matchup ?? (s ? `${s.away}@${s.home}` : pk)} pk=${pk}  (slate ${DATE} ET) ===`)
  if (s) console.log(`  ${liveHeader(s)}`)
  if (!row) console.log(`  ⚠️ no gameday-board row for pk=${pk} on ${DATE} (window 48h). Showing StatsAPI context only.`)

  console.log(`\n  Starters:`)
  for (const side of ['away', 'home'] as const) {
    const ps = probable?.[side]
    if (ps) console.log(`    ${side.padEnd(5)} probable: ${ps.name ?? '?'} (${ps.hand ?? '?'}, id ${ps.player_id ?? '?'}, ${ps.status ?? '?'})`)
  }
  if (s) console.log(`    on mound: ${s.pitcher_name} (${s.pitcher_throws}, id ${s.pitcher_id})`)

  if (bvp) {
    console.log(`\n  BvP evidence (source=${bvp.source ?? '?'}, status=${bvp.status ?? '?'}):`)
    for (const side of ['away', 'home'] as const) {
      const e = bvp[side]
      if (!e) continue
      const flag = lowTrust(e) ? '  ⚠️ sparse early-season BvP, low trust' : ''
      console.log(`    ${side.padEnd(5)} ${e.team ?? '?'}: coverage=${e.coverage_tier} conf=${num(e.confidence, 2)} ` +
        `direct_xwoba=${num(e.direct_xwoba)} effective_ops=${num(e.effective_ops)} fallback_ops=${num(e.fallback_ops)}${flag}`)
    }
  } else {
    console.log(`\n  BvP evidence: none on this row.`)
  }

  console.log(`\n  Current batter season line — ${batterName} (${s?.batter_stand ?? '?'}, id ${batterId ?? '?'}):`)
  if (batterStat) {
    console.log(`    G ${batterStat.gamesPlayed} · AB ${batterStat.atBats} · ${batterStat.avg}/${batterStat.obp}/${batterStat.slg} (OPS ${batterStat.ops}) · ` +
      `HR ${batterStat.homeRuns} · RBI ${batterStat.rbi} · BB ${batterStat.baseOnBalls} · K ${batterStat.strikeOuts}`)
  } else {
    console.log(`    (no season hitting split available)`)
  }
  console.log(`\n  ↳ advisory matchup color — not a fire signal.\n`)
}

// ── dispatch ─────────────────────────────────────────────────────────────────
function usage() {
  console.log(`models-sim — deep conviction at-bat / pitcher-batter reads (ADVISORY, read-only).

  bun models-sim.ts atbat     <game_pk> [--json]            at-bat outcome distribution (sim /simulate/at-bat, ~10s)
  bun models-sim.ts nextpitch <game_pk> [--json]            M1 next-pitch policy — what's likely coming (~15ms)
  bun models-sim.ts bvp       <game_pk> [--date D] [--json] batter-vs-pitcher matchup context (board bvp_evidence + season line)

  Find a live pk:  curl 'https://statsapi.mlb.com/api/v1/schedule?sportId=1&date=<ET-date>'  (abstractGameState=Live)
  These reads color conviction; they are NOT O/U fire inputs and carry no fire authority.`)
}

async function main(): Promise<number> {
  const [cmd, pk] = args
  try {
    if (cmd === 'atbat') { if (!pk) { usage(); return 2 } await atbat(pk); return 0 }
    if (cmd === 'nextpitch') { if (!pk) { usage(); return 2 } await nextpitch(pk); return 0 }
    if (cmd === 'bvp') { if (!pk) { usage(); return 2 } await bvp(pk); return 0 }
    usage(); return 2
  } catch (e: any) {
    console.error(`error: ${e?.message ?? e}`)
    return 1
  }
}

if (import.meta.main) process.exit(await main())
