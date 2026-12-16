#!/usr/bin/env bun
// A2A eval runner. Runs the L0 (mechanics) + L1 (handoff) + L2 (coordination) +
// L3 (cross-spec integration) suites against live
// NATS+Redis in isolated fleets, prints a scored table, and writes a JSON report
// under evals/results/. Exit code 0 iff every case passes.
//
//   bun evals/run.ts                # full suite
//   bun evals/run.ts L0             # only L0.* cases
//   bun evals/run.ts L3             # only L3.* cases
//   bun evals/run.ts L0.5 L1.1      # specific cases
import { Lab, type CaseDef } from './harness.ts'
import { cases as l0 } from './l0_mechanics.ts'
import { cases as l1 } from './l1_handoff.ts'
import { cases as l2 } from './l2_coordination.ts'
import { cases as l3 } from './l3_integration.ts'
import { cases as triage } from './triage_relay.ts'
import { cases as vvg } from './l2_verify_veto_gate.ts'

const all: CaseDef[] = [...l0, ...l1, ...l2, ...l3, ...triage, ...vvg]
const filters = process.argv.slice(2)
const selected = filters.length ? all.filter((c) => filters.some((f) => c.id === f || c.id.startsWith(f))) : all
if (!selected.length) { console.error(`no cases match ${filters.join(' ')}`); process.exit(2) }

const lab = new Lab()
await lab.init()
const results: any[] = []
try {
  for (const c of selected) {
    const t0 = Date.now()
    process.stderr.write(`▶ ${c.id} ${c.name} … `)
    try {
      const r = await c.run(lab)
      const row = { id: c.id, name: c.name, pass: r.pass, ms: Date.now() - t0, metrics: r.metrics, note: r.note }
      results.push(row)
      process.stderr.write(`${r.pass ? '✓ PASS' : '✗ FAIL'} (${row.ms}ms)\n`)
    } catch (e) {
      results.push({ id: c.id, name: c.name, pass: false, ms: Date.now() - t0, metrics: { error: e instanceof Error ? e.message : String(e) } })
      process.stderr.write(`✗ ERROR (${Date.now() - t0}ms)\n`)
    }
  }
} finally {
  await lab.teardown()
}

const passed = results.filter((r) => r.pass).length
console.log(`\n${'='.repeat(72)}\nA2A EVAL REPORT — ${passed}/${results.length} passed\n${'='.repeat(72)}`)
for (const r of results) {
  console.log(`\n${r.pass ? '✓' : '✗'} ${r.id}  ${r.name}   [${r.ms}ms]`)
  if (r.note) console.log(`    ${r.note}`)
  console.log(`    ${JSON.stringify(r.metrics)}`)
}

const stamp = new Date().toISOString().replace(/[:.]/g, '-')
const path = `evals/results/${stamp}.json`
await Bun.write(path, JSON.stringify({ at: stamp, passed, total: results.length, results }, null, 2))
console.log(`\nreport: ${path}`)
process.exit(passed === results.length ? 0 : 1)
