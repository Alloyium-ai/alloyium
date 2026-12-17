import { z } from 'zod'
import { readSource, sha } from './registry.ts'
import { parseStrictJSON } from './eval.ts'

// The caller supplies already-authorized, normalized assistant records. No directory
// scanning, tool results or reasoning content. Do not print any record or identifier.
const instant = z.iso.datetime({ precision: 0 })
const digest = z.string().regex(/^sha256:[0-9a-f]{64}$/)
const common = {
  event_digest: digest, harness_digest: digest.nullable(),
  file_mtime: instant, timestamp: instant, text: z.string().max(65536),
}
const record = z.discriminatedUnion('family', [
  z.strictObject({ ...common, family: z.enum(['claude-main', 'claude-subagent', 'claude-other']),
    tool_use: z.boolean() }),
  z.strictObject({ ...common, family: z.enum(['codex-c3', 'codex-other']), final_answer: z.boolean() }),
  z.strictObject({ ...common, family: z.literal('pi'), tool_call: z.boolean(), stop: z.boolean() }),
])
const batch = z.strictObject({
  schema: z.literal('alloyium.report-input.v1'), since: instant, cutover: instant,
  until: instant, records: z.array(record).max(50000),
})

// Compare the first occurrence of each field after the first heading. Presence
// and a positive claim are distinct, even when a field has an empty value.
export function reportFields(text: string) {
  const lines = text.split(/\r?\n/)
  const start = lines.findIndex(line => /^\s*#{1,6}\s*\**Brain report\**\s*$/i.test(line))
  const values = new Map<string, string>()
  if (start >= 0) {
    for (let i = start + 1; i < lines.length && values.size < 4; i++) {
      // Consume leading whitespace once. A long line of spaces must stay linear.
      const line = lines[i].trimStart().replace(/^[-*]\s*/, '')
      const m = /^\**(Searched|Used|Saved|Scripts)\**\s*:(.*)$/i.exec(line)
      if (!m) continue
      const key = m[1].toLowerCase()
      if (values.has(key)) continue
      const raw = m[2]
      let a = 0, b = raw.length
      while (a < b && /[\s*`]/.test(raw[a])) a++
      while (b > a && /[\s*`]/.test(raw[b - 1])) b--
      values.set(key, raw.slice(a, b).toLowerCase())
    }
  }
  const claim = (key: string) => !!values.get(key) && !values.get(key)!.startsWith('none')
  const noSkill = values.get('scripts')?.startsWith('no skill') ?? false
  return { heading: start >= 0, complete: values.size === 4, used: claim('used'),
    saved: claim('saved'), scripts: claim('scripts') && !noSkill, no_skill: noSkill }
}

function counts() {
  return { finals: 0, heading: 0, complete: 0, used: 0, saved: 0, scripts: 0, no_skill: 0 }
}

export function metrics(file: string) {
  const bytes = readSource(file, 16 * 1024 * 1024)
  const { since, cutover, until, records } = batch.parse(parseStrictJSON(bytes))
  if (!(since < cutover && cutover < until)) throw new Error('Invalid window')
  const seen = new Set<string>()
  const rows = new Map<string, ReturnType<typeof counts> & {
    family: string, window: string, harness_digest: string | null
  }>()
  let excluded = 0
  let nonfinal = 0
  for (const r of records) {
    if (seen.has(r.event_digest)) throw new Error('Duplicate event')
    seen.add(r.event_digest)
    if (r.file_mtime < since || r.timestamp < since || r.timestamp >= until) {
      excluded++
      continue
    }
    const final = 'final_answer' in r ? r.final_answer : 'tool_use' in r ?
      !r.tool_use && !!r.text : r.stop && !r.tool_call && !!r.text
    if (!final) {
      nonfinal++
      continue
    }
    const window = r.timestamp < cutover ? 'before' : 'after'
    const key = [r.family, window, r.harness_digest ?? 'unknown'].join('/')
    const row = rows.get(key) ?? { family: r.family, window, harness_digest: r.harness_digest, ...counts() }
    row.finals++
    const fields = reportFields(r.text)
    for (const k of Object.keys(fields) as (keyof typeof fields)[]) if (fields[k]) row[k]++
    rows.set(key, row)
  }
  return {
    schema: 'alloyium.report-metrics.v1', since, cutover, until, input_digest: sha(bytes),
    scorer_digest: sha(readSource(import.meta.path)), scope: 'self-reported format only',
    supplied: records.length, excluded, nonfinal, groups: [...rows.values()].map(row => ({
      ...row, complete_rate: row.complete / row.finals,
    })),
  }
}
