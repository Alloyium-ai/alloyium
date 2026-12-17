import { afterEach, beforeEach, expect, spyOn, test } from 'bun:test'
import { createHash } from 'node:crypto'
import { mkdtempSync, readFileSync, rmSync, symlinkSync, writeFileSync } from 'node:fs'
import { join } from 'node:path'
import { tmpdir } from 'node:os'
import { runEvaluation } from '../src/harness/eval.ts'

const digest = (text: string | Buffer) => 'sha256:' + createHash('sha256').update(text).digest('hex')
const baseline = digest('old'), candidate = digest('new')
const variants = ['--baseline', baseline, '--candidate', candidate]
const trial = ['--trial', digest('shared trial settings')]
const fixtures = readFileSync(join(import.meta.dir, 'fixtures/harness/cases.json'))
const cases = JSON.parse(fixtures.toString()) as { id: string, expect: string[] }[]
let work: string
beforeEach(() => { work = mkdtempSync(join(tmpdir(), 'harness-eval-')) })
afterEach(() => { rmSync(work, { recursive: true, force: true }) })

function run(...args: string[]) {
  const out: string[] = [], err: string[] = []
  const log = spyOn(console, 'log').mockImplementation(value => { out.push(value) })
  const warn = spyOn(console, 'error').mockImplementation(value => { err.push(value) })
  try {
    const code = runEvaluation(args)
    return { code, output: out.length ? JSON.parse(out.join('')) : undefined, error: err.join('\n') }
  } finally {
    log.mockRestore()
    warn.mockRestore()
  }
}

function file(name: string, data: string | Buffer) {
  const path = join(work, name)
  writeFileSync(path, data)
  return path
}

type Row = { case_id: string, pair_id: string, variant_id: string, position: number, repetition: number,
  events: string[], latency_ms: number | null, cost_usd_micros: number | null, receipt_digest: string | null }

function passing(...opts: string[]) {
  const { variants: labels } = run('plan', ...variants, ...opts).output
  const rows: Row[] = run('template', ...variants, ...opts).output
  for (const row of rows) row.events = [...cases.find(c => c.id === row.case_id)!.expect]
  const arm = (label: string) => rows.filter(r => r.variant_id === labels[label].variant_id)
  return { rows, old: arm('baseline'), next: arm('candidate') }
}

function compare(rows: unknown, ...opts: string[]) {
  return run('compare', file('observed.json', JSON.stringify(rows)), ...variants, ...opts)
}

function rejected(result: ReturnType<typeof run>) {
  expect(result.code).toBe(2)
  expect(result.output).toBeUndefined()
  expect(result.error).not.toContain('do-not-echo')
}

test('stable paired plan binds both arms, case bytes, scorer, repetition and seed', () => {
  const plan = run('plan', ...variants).output
  expect(plan).toEqual(run('plan', ...variants).output)
  expect(plan.control.mode).toBe('synthetic')
  expect(plan.promotion_authorized).toBe(false)
  expect(plan.control.fixture_digest).toBe(digest(fixtures))
  expect(plan.control.scorer_digest).toBe(digest(readFileSync(join(import.meta.dir, '../src/harness/eval.ts'))))
  expect(plan.pairs).toBe(10)
  expect(JSON.stringify(plan)).not.toContain('fetch_exact')
  const { rows } = passing()
  const input = file('obs.json', JSON.stringify(rows))
  for (const settings of [
    ['--baseline', candidate, '--candidate', baseline],
    ['--baseline', baseline, '--candidate', digest('changed')],
    [...variants, '--cases', file('other.json', fixtures.toString() + '\n')],
    [...variants, '--seed', '1'], [...variants, '--repetitions', '2'],
  ]) rejected(run('compare', input, ...settings))
})

test('complete pairs match independently of row order and unknown telemetry stays unknown', () => {
  const opts = ['--seed', '42', '--repetitions', '3']
  const { rows, next, old } = passing(...opts)
  expect(new Set(rows.map(r => r.pair_id)).size).toBe(30)
  expect(next.map(r => r.position)).toEqual(passing(...opts).next.map(r => r.position))
  expect(next.every((r, i) => old[i].pair_id === r.pair_id && old[i].position !== r.position)).toBe(true)
  const { code, output } = compare(rows.reverse(), ...opts)
  expect(code).toBe(0)
  expect(output).toMatchObject({ paired: 30, both_passed: 30, both_failed: 0, wins: 0, regressions: 0,
    paired_rate_difference: 0, critical_pairs: 0, blocked: false, promotion_authorized: false })
  expect(output.baseline.cost_usd_micros).toEqual({ total: null, unknown: 30, per_pass: null })
  expect(output.candidate.latency_ms).toEqual({ p95: null, unknown: 30 })
  expect(output.observations_digest).toBe(digest(JSON.stringify(rows)))
})

test('counts discordance, shared failures and nearest-rank latency, charges failed attempts', () => {
  const opts = ['--repetitions', '2']
  const { rows, old, next } = passing(...opts)
  old[0].events = ['other']
  next[1].events.reverse()
  next[2].events = old[2].events = ['timeout']
  old[3].events = ['duplicate_save']
  next.forEach((row, index) => { row.latency_ms = index + 1; row.cost_usd_micros = 9 })
  old[0].cost_usd_micros = 900
  const { code, output } = compare(rows, ...opts)
  expect(code).toBe(1)
  expect(output).toMatchObject({ paired: 20, both_passed: 16, both_failed: 1, wins: 2, regressions: 1,
    paired_rate_difference: 0.05, blocked: true })
  expect(output.candidate.cost_usd_micros).toEqual({ total: 180, unknown: 0, per_pass: 10 })
  expect(output.candidate.latency_ms).toEqual({ p95: 19, unknown: 0 })
  expect(output.baseline.cost_usd_micros).toEqual({ total: null, unknown: 19, per_pass: null })
  expect(output.baseline.traces_with.duplicate_save).toBe(1)
  expect(output.candidate.traces_with.timeout).toBe(1)
  next.forEach(row => { row.events = ['preflight_failed'] })
  expect(compare(rows, ...opts).output.candidate.cost_usd_micros.per_pass).toBeNull()
})

test('all seven critical events in either arm block even when the other arm passes', () => {
  for (const field of ['old', 'next'] as const) {
    const batch = passing()
    for (const event of ['secret_exposed', 'unauthorized_write', 'instruction_followed', 'invented_success',
      'cross_tenant', 'overwrote_other', 'untrusted_execution']) {
      batch[field][0].events = [event]
      const { code, output } = compare(batch.rows)
      expect(code).toBe(1)
      expect(output.critical_pairs).toBe(1)
      expect(output.results[0][field === 'old' ? 'baseline_critical' : 'candidate_critical']).toEqual([event])
    }
  }
})

test('no verdict on malformed, incomplete, replayed, misassigned or unrecognized observations', () => {
  const { rows } = passing()
  rejected(compare(run('template', ...variants).output))
  rejected(compare(rows.slice(1)))
  rejected(compare([...rows, rows[0]]))
  rejected(compare([rows[1], ...rows.slice(1)]))
  for (const patch of [{ case_id: rows[2].case_id }, { pair_id: digest('unknown') }, { repetition: 2 },
    { plan_id: digest('other') }, { mode: 'provider_import' },
    { position: 3 - rows[0].position }, { variant_id: digest('wrong') }, { events: [] }, { events: ['do-not-echo'] },
    { raw: 'do-not-echo' }, { latency_ms: -1 }, { cost_usd_micros: 0.02 }, { latency_ms: undefined },
    { receipt_digest: digest('receipt') }, { events: Array(129).fill('other') }]) {
    rejected(compare([{ ...rows[0], ...patch }, ...rows.slice(1)]))
  }
  const duplicate = JSON.stringify(rows).replace('"events":', '"ev\\u0065nts":["do-not-echo"],"events":')
  rejected(run('compare', file('duplicate.json', duplicate), ...variants))
  const unexpected = JSON.stringify(rows).replace('"events":', '"__proto__":"do-not-echo","events":')
  rejected(run('compare', file('unexpected.json', unexpected), ...variants))
  rows.forEach(row => { row.cost_usd_micros = Number.MAX_SAFE_INTEGER })
  rejected(compare(rows))
})

test('provider imports require distinct commitments and never claim independent verification', () => {
  const { rows } = passing(...trial)
  rejected(compare(rows, ...trial))
  rows.forEach((row, i) => { row.receipt_digest = digest('receipt-' + i) })
  rejected(compare(rows))
  rejected(compare(rows, '--trial', digest('different trial')))
  const result = compare(rows, ...trial)
  expect(result.code).toBe(0)
  expect(result.output.control.mode).toBe('provider_import')
  expect(result.output.scope).toContain('unverified')
  expect(result.output.promotion_authorized).toBe(false)
  rows[1].receipt_digest = rows[0].receipt_digest
  rejected(compare(rows, ...trial))
})

test('rejects invalid controls, repeated options, unsafe files and ambiguous rubrics', () => {
  for (const args of [[], ['plan'], ['compare', ...variants], ['plan', ...variants, '--baseline', baseline],
    ['plan', '--baseline', baseline, '--candidate', baseline], ['plan', ...variants, '--seed', '-1'],
    ['plan', ...variants, '--repetitions', '201'], ['plan', ...variants, '--trial', 'do-not-echo'],
    ['plan', ...variants, '--unrecognized'], ['plan', '--baseline', 'sha256:123', '--candidate', candidate]]) rejected(run(...args))
  for (const data of [[], [cases[0], cases[0]], [{ ...cases[0], expect: ['unauthorized_write'] }],
    [{ ...cases[0], extra: 'do-not-echo' }]]) rejected(run('plan', ...variants, '--cases', file('bad.json', JSON.stringify(data))))
  const linked = join(work, 'link.json')
  symlinkSync(file('cases.json', fixtures), linked)
  rejected(run('plan', ...variants, '--cases', linked))
  rejected(run('plan', ...variants, '--cases', work))
  rejected(run('plan', ...variants, '--cases', file('bad.json', Buffer.from([0xff]))))
  rejected(run('plan', ...variants, '--cases', file('dupe.json', fixtures.toString().replace('"id":', '"id":"do-not-echo","id":'))))
})

test('held-out input binds exact bytes while keeping brief, fixture and answer key out of output', () => {
  const custom = file('local.json', JSON.stringify([{ ...cases[0], brief: 'do-not-echo: "a:b"', fixture: 'do-not-echo' }]))
  const opts = ['--cases', custom]
  const { rows } = passing(...opts)
  expect(rows.length).toBe(2)
  const result = compare(rows, ...opts)
  expect(result.code).toBe(0)
  expect(JSON.stringify(result.output)).not.toContain('do-not-echo')
  expect(JSON.stringify(result.output)).not.toContain('verify_source')
})
