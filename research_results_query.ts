import type { Database } from 'bun:sqlite'
import { z } from 'zod'
import { OUT_OF_SAMPLE, RESULTS_INDEX_SCHEMA, SYSTEMS } from './research_results_contract.ts'
import { openReadOnly } from './research_results_files.ts'

/** Thresholds of the artifact screen, from research-results.tools.v1. */
export type ArtifactRule = { sharpeAbove: number; deflatedProbBelow: number; permutationPAbove: number }
export type QueryBounds = { maxRows: number; defaultRows: number; maxEvidenceMetrics: number; artifact?: ArtifactRule }

// Index metric names (schema names, not tunables) that the artifact screen reads for every returned row.
const SHARPE_METRICS = ['net_sharpe_ann', 'holdout_net_sharpe', 'sharpe_ratio', 'sharpe']
export const RISK_METRICS = [...SHARPE_METRICS, 'deflated_prob_cumulative', 'permutation_p_value', 'pbo']

/**
 * Screen one result for a likely artifact. A present value outside its threshold flags the row; an absent value is
 * unknown and flags nothing. Without a configured rule the screen reports `null` (not screened).
 */
export function assessArtifact(risk: Record<string, number>, rule: ArtifactRule | undefined): { suspect_artifact: boolean | null; suspect_reasons: string[] } {
  if (!rule) return { suspect_artifact: null, suspect_reasons: [] }
  const reasons: string[] = []
  if (SHARPE_METRICS.some(name => typeof risk[name] === 'number' && risk[name]! > rule.sharpeAbove)) reasons.push('sharpe_above_threshold')
  if (typeof risk.deflated_prob_cumulative === 'number' && risk.deflated_prob_cumulative < rule.deflatedProbBelow) reasons.push('deflated_probability_below_threshold')
  if (typeof risk.permutation_p_value === 'number' && risk.permutation_p_value > rule.permutationPAbove) reasons.push('permutation_p_above_threshold')
  return { suspect_artifact: reasons.length > 0, suspect_reasons: reasons }
}

/** Risk metrics of the returned results only: one bounded statement over at most `limit` result IDs. */
function riskFor(db: Database, ids: string[]): Map<string, Record<string, number>> {
  const out = new Map<string, Record<string, number>>(ids.map(id => [id, {}]))
  if (!ids.length) return out
  const rows = db.query(`SELECT result_id, name, value FROM metrics WHERE result_id IN (${ids.map(() => '?').join(', ')})
    AND name IN (${RISK_METRICS.map(() => '?').join(', ')})`).all(...ids, ...RISK_METRICS) as { result_id: string; name: string; value: number }[]
  for (const row of rows) out.get(row.result_id)![row.name] = row.value
  return out
}

const text = z.string().regex(/^[A-Za-z0-9._:\/ -]{1,64}$/)
/** A real calendar date: the value must survive a round trip through Date (2026-13-45 and 2026-02-30 fail). */
export function isCalendarDate(value: string): boolean {
  if (!/^\d{4}-\d{2}-\d{2}$/.test(value)) return false
  const ms = Date.parse(value + 'T00:00:00Z')
  return Number.isFinite(ms) && new Date(ms).toISOString().slice(0, 10) === value
}
const day = z.string().refine(isCalendarDate, 'invalid_date')
// Comparison operators map to fixed SQL tokens. User text never reaches the statement.
const OPERATORS = { gt: '>', gte: '>=', lt: '<', lte: '<=', eq: '=' } as const
export const querySchema = z.object({
  metric: z.string().regex(/^[a-z0-9_]{1,64}$/), op: z.enum(Object.keys(OPERATORS) as [keyof typeof OPERATORS]),
  threshold: z.number().finite(), min_n: z.number().int().min(0).optional(), oos_only: z.boolean().optional(),
  system: z.enum(SYSTEMS).optional(), kind: text.optional(), family: text.optional(), venue: text.optional(),
  timeframe: text.optional(), verdict: text.optional(), since: day.optional(), until: day.optional(),
  order: z.enum(['desc', 'asc']).optional(), limit: z.number().int().min(1).optional(),
}).strict()
export type ResultsQuery = z.infer<typeof querySchema>

const ROW_FIELDS = `r.result_id, r.system, r.source_id, r.kind, r.native_id, r.family, r.title, r.venue, r.universe, r.timeframe,
  r.status, r.verdict, r.gate_passed, r.created_at, r.finished_at, r.code_revision, r.dataset_ref, r.cost_basis, r.evidence_path,
  r.evidence_sha256, m.name AS metric, m.value, m.n, m.oos_kind, m.definition`

/** Open the published index read-only and refuse a file with another schema. */
export function openIndex(path: string): Database {
  const db = openReadOnly(path)
  const schema = db.query("SELECT value FROM meta WHERE key = 'schema'").get() as { value: string } | null
  if (schema?.value !== RESULTS_INDEX_SCHEMA) { db.close(); throw new Error('research_results_index_schema') }
  return db
}

/** Build the WHERE clause from validated fields only; every value is a bound parameter. */
export function whereClause(q: ResultsQuery): { sql: string; params: (string | number)[] } {
  const parts = ['m.name = ?', `m.value ${OPERATORS[q.op]} ?`]
  const params: (string | number)[] = [q.metric, q.threshold]
  const add = (sql: string, value: string | number | undefined) => { if (value !== undefined) { parts.push(sql); params.push(value) } }
  add('m.n >= ?', q.min_n)
  if (q.oos_only) { parts.push(`m.oos_kind IN (${OUT_OF_SAMPLE.map(() => '?').join(', ')})`); params.push(...OUT_OF_SAMPLE) }
  add('r.system = ?', q.system); add('r.kind = ?', q.kind); add('r.family = ?', q.family); add('r.venue = ?', q.venue)
  add('r.timeframe = ?', q.timeframe); add('r.verdict = ?', q.verdict)
  add('r.created_at >= ?', q.since); add('r.created_at < ?', q.until ? nextDay(q.until) : undefined)
  return { sql: parts.join(' AND '), params }
}

export function nextDay(value: string): string {
  return new Date(Date.parse(value + 'T00:00:00Z') + 86_400_000).toISOString().slice(0, 10)
}

export function queryResults(db: Database, input: unknown, bounds: QueryBounds) {
  const q = querySchema.parse(input)
  const limit = Math.min(q.limit ?? bounds.defaultRows, bounds.maxRows)
  const where = whereClause(q)
  const from = 'FROM metrics m JOIN results r ON r.result_id = m.result_id WHERE ' + where.sql
  const total = (db.query('SELECT count(*) AS n ' + from).get(...where.params) as { n: number }).n
  const order = q.order === 'asc' ? 'ASC' : 'DESC'
  const found = db.query(`SELECT ${ROW_FIELDS} ${from} ORDER BY m.value ${order}, m.n DESC, r.result_id LIMIT ?`).all(...where.params, limit) as Record<string, any>[]
  const risk = riskFor(db, found.map(row => row.result_id))
  const rows = found.map(row => ({ ...row, risk: risk.get(row.result_id), ...assessArtifact(risk.get(row.result_id) ?? {}, bounds.artifact) }))
  return { query: q, total, returned: rows.length, limit, truncated: total > rows.length, rows, artifact_rule: bounds.artifact ?? null,
    definitions: definitionsFor(db, rows) }
}

function definitionsFor(db: Database, rows: unknown[]): Record<string, string> {
  const ids = [...new Set(rows.map(row => (row as { definition: string }).definition))]
  const out: Record<string, string> = {}
  for (const id of ids) out[id] = (db.query('SELECT text FROM definitions WHERE definition = ?').get(id) as { text: string } | null)?.text ?? ''
  return out
}

export function listSources(db: Database) {
  const meta = Object.fromEntries((db.query('SELECT key, value FROM meta').all() as { key: string; value: string }[]).map(row => [row.key, row.value]))
  return { meta, sources: db.query('SELECT * FROM sources ORDER BY source_id').all(),
    definitions: Object.fromEntries((db.query('SELECT definition, text FROM definitions').all() as { definition: string; text: string }[])
      .map(row => [row.definition, row.text])) }
}

/** Metric names, counts, ranges and evaluation scopes of one source. */
export function describeSource(db: Database, sourceId: string, bounds: QueryBounds) {
  const id = text.parse(sourceId)
  const source = db.query('SELECT * FROM sources WHERE source_id = ?').get(id)
  if (!source) return null
  const metrics = db.query(`SELECT m.name, m.oos_kind, m.definition, count(*) AS rows, min(m.value) AS min, max(m.value) AS max,
    min(m.n) AS min_n, max(m.n) AS max_n FROM metrics m JOIN results r ON r.result_id = m.result_id WHERE r.source_id = ?
    GROUP BY m.name, m.oos_kind, m.definition ORDER BY rows DESC, m.name LIMIT ?`).all(id, bounds.maxEvidenceMetrics)
  const facets = db.query(`SELECT kind, family, timeframe, verdict, count(*) AS rows FROM results WHERE source_id = ?
    GROUP BY kind, family, timeframe, verdict ORDER BY rows DESC LIMIT ?`).all(id, bounds.maxRows)
  return { source, metrics, facets }
}

export function evidence(db: Database, resultId: string, bounds: QueryBounds) {
  const id = z.string().regex(/^[a-z-]{1,16}:[a-z_-]{1,32}:[A-Za-z0-9._-]{1,128}$/).parse(resultId)
  const result = db.query('SELECT * FROM results WHERE result_id = ?').get(id)
  if (!result) return null
  const metrics = db.query('SELECT name, value, n, oos_kind, definition FROM metrics WHERE result_id = ? ORDER BY name LIMIT ?')
    .all(id, bounds.maxEvidenceMetrics)
  const risk = riskFor(db, [id]).get(id) ?? {}
  return { result, metrics, risk, ...assessArtifact(risk, bounds.artifact), artifact_rule: bounds.artifact ?? null, definitions: definitionsFor(db, metrics) }
}
