import { closeSync, existsSync, fsyncSync, openSync, renameSync, rmSync } from 'node:fs'
import { dirname, join } from 'node:path'
import { Database } from 'bun:sqlite'
import { DEFINITIONS, RESULTS_INDEX_SCHEMA, type MetricRow, type ResultRow, type SourceObservation } from './research_results_contract.ts'
import { assertSafePath, openReadOnly } from './research_results_files.ts'

export const INDEX_DDL = [
  'CREATE TABLE meta (key TEXT PRIMARY KEY, value TEXT NOT NULL)',
  'CREATE TABLE definitions (definition TEXT PRIMARY KEY, text TEXT NOT NULL)',
  `CREATE TABLE sources (source_id TEXT PRIMARY KEY, system TEXT NOT NULL, location TEXT NOT NULL, access TEXT NOT NULL,
    records INTEGER NOT NULL, skipped INTEGER NOT NULL, read_error TEXT, watermark TEXT, input_sha256 TEXT, carried_from TEXT)`,
  `CREATE TABLE results (result_id TEXT PRIMARY KEY, system TEXT NOT NULL, source_id TEXT NOT NULL, kind TEXT NOT NULL,
    native_id TEXT NOT NULL, family TEXT, title TEXT, venue TEXT, universe TEXT, timeframe TEXT, status TEXT, verdict TEXT,
    gate_passed INTEGER, gate_json TEXT, created_at TEXT, finished_at TEXT, code_revision TEXT, dataset_ref TEXT,
    cost_basis TEXT, evidence_path TEXT, evidence_sha256 TEXT)`,
  `CREATE TABLE metrics (result_id TEXT NOT NULL REFERENCES results(result_id), name TEXT NOT NULL, value REAL NOT NULL,
    n INTEGER, oos_kind TEXT NOT NULL, definition TEXT NOT NULL, PRIMARY KEY (result_id, name))`,
  'CREATE INDEX metrics_name_value ON metrics(name, value)',
  'CREATE INDEX results_system_created ON results(system, created_at)',
]
const RESULT_COLUMNS = ['result_id', 'system', 'source_id', 'kind', 'native_id', 'family', 'title', 'venue', 'universe', 'timeframe',
  'status', 'verdict', 'gate_passed', 'gate_json', 'created_at', 'finished_at', 'code_revision', 'dataset_ref', 'cost_basis',
  'evidence_path', 'evidence_sha256']

export type Collected = { rows: ResultRow[]; source: SourceObservation; carriedFrom?: string }

export function resultValues(row: ResultRow): (string | number | null)[] {
  return [row.resultId, row.system, row.sourceId, row.kind, row.nativeId, row.family, row.title, row.venue, row.universe,
    row.timeframe, row.status, row.verdict, row.gatePassed, row.gateJson, row.createdAt, row.finishedAt, row.codeRevision,
    row.datasetRef, row.costBasis, row.evidencePath, row.evidenceSha256]
}

/** The last row for one result identity wins; a metric name appears once per result. */
export function dedupe(rows: ResultRow[]): ResultRow[] {
  const byId = new Map<string, ResultRow>()
  for (const row of rows) {
    const names = new Map<string, MetricRow>()
    for (const item of row.metrics) names.set(item.name, item)
    byId.set(row.resultId, { ...row, metrics: [...names.values()] })
  }
  return [...byId.values()]
}

function insertAll(db: Database, collected: Collected[], builtAt: string): void {
  const result = db.prepare(`INSERT INTO results (${RESULT_COLUMNS.join(', ')}) VALUES (${RESULT_COLUMNS.map(() => '?').join(', ')})`)
  const metric = db.prepare('INSERT INTO metrics (result_id, name, value, n, oos_kind, definition) VALUES (?, ?, ?, ?, ?, ?)')
  const source = db.prepare('INSERT INTO sources VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?)')
  db.transaction(() => {
    db.prepare('INSERT INTO meta VALUES (?, ?)').run('schema', RESULTS_INDEX_SCHEMA)
    db.prepare('INSERT INTO meta VALUES (?, ?)').run('built_at', builtAt)
    for (const [id, text] of Object.entries(DEFINITIONS)) db.prepare('INSERT INTO definitions VALUES (?, ?)').run(id, text)
    for (const { rows, source: s, carriedFrom } of collected) {
      source.run(s.sourceId, s.system, s.location, s.access, rows.length, s.skipped, s.readError, s.watermark, s.inputSha256, carriedFrom ?? null)
      for (const row of dedupe(rows)) {
        result.run(...resultValues(row))
        for (const m of row.metrics) metric.run(row.resultId, m.name, m.value, m.n, m.oosKind, m.definition)
      }
    }
  })()
}

function fsyncPath(path: string): void {
  const fd = openSync(path, 'r')
  try { fsyncSync(fd) } finally { closeSync(fd) }
}

/** Write a complete index beside the target, then replace the target in one rename. */
export function writeIndex(path: string, collected: Collected[], builtAt: string): void {
  const target = assertSafePath(path)
  const pending = join(dirname(target), '.results-index-' + crypto.randomUUID() + '.sqlite')
  try {
    const db = new Database(pending, { create: true, readwrite: true, strict: true })
    try {
      db.exec('PRAGMA journal_mode = DELETE')
      for (const statement of INDEX_DDL) db.exec(statement)
      insertAll(db, collected, builtAt)
    } finally { db.close() }
    fsyncPath(pending)
    renameSync(pending, target)
    fsyncPath(dirname(target))
  } finally { if (existsSync(pending)) rmSync(pending, { force: true }) }
}

export type PreviousSource = { rows: ResultRow[]; builtAt: string; carriedFrom: string | null
  location: string | null; access: string | null; watermark: string | null; inputSha256: string | null }

/**
 * Rows and source metadata of one source from the previous index, used when that source cannot be read now.
 * `carriedFrom` is the build that last read the source; it stays fixed through later failed cycles.
 */
export function previousRows(path: string, sourceId: string): PreviousSource | null {
  if (!existsSync(path)) return null
  const db = openReadOnly(path)
  try {
    const schema = db.query("SELECT value FROM meta WHERE key = 'schema'").get() as { value: string } | null
    if (schema?.value !== RESULTS_INDEX_SCHEMA) return null
    const builtAt = (db.query("SELECT value FROM meta WHERE key = 'built_at'").get() as { value: string }).value
    const rows = db.query(`SELECT ${RESULT_COLUMNS.join(', ')} FROM results WHERE source_id = ?`).all(sourceId) as Record<string, any>[]
    const metrics = db.query('SELECT result_id, name, value, n, oos_kind, definition FROM metrics WHERE result_id IN ' +
      '(SELECT result_id FROM results WHERE source_id = ?)').all(sourceId) as Record<string, any>[]
    const byResult = new Map<string, Record<string, any>[]>()
    for (const m of metrics) byResult.set(m.result_id, [...(byResult.get(m.result_id) ?? []), m])
    const source = db.query('SELECT location, access, watermark, input_sha256, carried_from FROM sources WHERE source_id = ?')
      .get(sourceId) as Record<string, string | null> | null
    return { builtAt, rows: rows.map(row => toResultRow(row, byResult.get(row.result_id) ?? [])), carriedFrom: source?.carried_from ?? null,
      location: source?.location ?? null, access: source?.access ?? null, watermark: source?.watermark ?? null, inputSha256: source?.input_sha256 ?? null }
  } finally { db.close() }
}

function toResultRow(row: Record<string, any>, metrics: Record<string, any>[]): ResultRow {
  return { resultId: row.result_id, system: row.system, sourceId: row.source_id, kind: row.kind, nativeId: row.native_id,
    family: row.family, title: row.title, venue: row.venue, universe: row.universe, timeframe: row.timeframe, status: row.status,
    verdict: row.verdict, gatePassed: row.gate_passed, gateJson: row.gate_json, createdAt: row.created_at, finishedAt: row.finished_at,
    codeRevision: row.code_revision, datasetRef: row.dataset_ref, costBasis: row.cost_basis, evidencePath: row.evidence_path,
    evidenceSha256: row.evidence_sha256, metrics: metrics.map(m => ({ name: m.name, value: m.value, n: m.n, oosKind: m.oos_kind, definition: m.definition })) }
}
