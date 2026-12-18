import { expect, test } from 'bun:test'
import { mkdtempSync, readFileSync, writeFileSync, rmSync } from 'node:fs'
import { tmpdir } from 'node:os'
import { join } from 'node:path'
import { metrics, reportFields } from '../src/harness/metrics.ts'
import { repoRoot, resolveProfile, sha } from '../src/harness/registry.ts'

const fixture = join(repoRoot, 'tests/fixtures/harness/reports.json')

test('the report profile adds one format layer and hashes the complete input', () => {
  const plain = resolveProfile('portable-v1', 'codex')
  const report = resolveProfile('portable-report-v1', 'codex')
  expect(report.text.startsWith(plain.text + '\n')).toBe(true)
  expect(report.digest).toBe(sha(report.text))
  expect(report.digest).not.toBe(plain.digest)
  expect(report.text.split('## Brain report')).toHaveLength(2)
  expect(resolveProfile('portable-report-v1', 'claude')).toEqual(report)
})

test('score headings and four-key presence separately from use and save claims', () => {
  const input = ['Used: ignored', '### **brain report**', 'Saved: **NONE: skipped**', '- Searched:',
    '* **USED**: ref-1', 'Other', 'Scripts: no skill available', 'Saved: second value'].join('\n')
  expect(reportFields(input)).toEqual({ heading: true, complete: true, used: true,
    saved: false, scripts: false, no_skill: true })
  expect(reportFields('Brain report\nUsed: reference').heading).toBe(false)
  expect(reportFields('## Brain report\nUsed: ref').complete).toBe(false)
  expect(reportFields('## Brain report\nScripts: test\nSaved: note').scripts).toBe(true)
  expect(reportFields('## Brain report\nSaved: `none`').saved).toBe(false)
})

test('separate providers, time windows, nonfinal messages and unknown revisions', () => {
  const dir = mkdtempSync(join(tmpdir(), 'metrics-'))
  try {
    const path = join(dir, 'input.json')
    const fixtureData = JSON.parse(readFileSync(fixture, 'utf8'))
    expect(metrics(fixture).groups[0].complete_rate).toBe(0.5)
    const { since, cutover, until } = fixtureData
    const row = { timestamp: cutover, file_mtime: cutover, harness_digest: null, text: 'SENSITIVE_MARKER' }
    const c = { ...row, family: 'claude-subagent', tool_use: false }
    const p = { ...row, family: 'pi', tool_call: false, stop: true }
    const records = [c, { ...c, timestamp: since }, { ...c, timestamp: until },
      { ...c, file_mtime: '2024-01-01T00:00:00Z' }, { ...c, tool_use: true }, { ...c, harness_digest: sha('v2') },
      p, { ...p, stop: false }, { ...p, tool_call: true },
      { ...row, family: 'codex-other', final_answer: false }].map((r, i) => ({ ...r, event_digest: sha(String(i)) }))
    const run = (rows: unknown[]) => {
      writeFileSync(path, JSON.stringify({ ...fixtureData, records: rows }))
      return metrics(path)
    }
    const result = run(records)
    expect(result.supplied).toBe(10)
    expect(result.excluded).toBe(2)
    expect(result.nonfinal).toBe(4)
    expect(result.groups).toHaveLength(4)
    expect(result.groups.filter(g => g.window === 'before')).toHaveLength(1)
    expect(JSON.stringify(result)).not.toContain('SENSITIVE_MARKER')
    expect(() => run([...records, records[0]])).toThrow()
    expect(() => run([{ ...records[0], unrecognized: true }])).toThrow()
  } finally { rmSync(dir, { recursive: true, force: true }) }
})
