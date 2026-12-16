import { closeSync, fsyncSync, lstatSync, mkdirSync, openSync, readFileSync, realpathSync, renameSync, writeFileSync } from 'node:fs'
import { dirname, isAbsolute, join, relative, resolve, sep } from 'node:path'
import { z } from 'zod'
import { base, emaManual, systemA, systemB, systemBJobs } from './quant_research_adapters.ts'
import { RESEARCH_SCHEMA, bytesHash, canonical, digest, type ResearchRecord, type ResearchSnapshot, snapshotSchema, timestamp, validateSnapshot } from './quant_research_contract.ts'
import { ALTCOIN_NIGHT_SCHEMA, altcoinNightRecords, exportAltcoinNight } from './quant_research_altcoin_http.ts'
import { exportCockpit } from './quant_research_http.ts'
import { exportAutoMongo } from './quant_research_mongo.ts'
import { autoExperiments, enrichAltcoin } from './quant_research_evidence.ts'
import { latestReport, previousNight } from './quant_research_selectors.ts'

const reference = z.object({ root: z.string(), path: z.string() }).strict()
const sourceSchema = z.object({
  id: z.string().regex(/^[a-z0-9-]{1,64}$/), kind: z.enum(['system_a', 'system_b', 'system_b_jobs', 'ema', 'auto_experiments', 'altcoin_cycle']),
  http: z.object({ baseUrl: z.url(), timeoutMs: z.number().int().min(100).max(5000),
    totalTimeoutMs: z.number().int().min(100).max(30000), maxJobs: z.number().int().min(1).max(32),
    maxTotalBytes: z.number().int().min(1024).max(16 * 1024 * 1024) }).strict().optional(),
  altcoinHttp: z.object({ baseUrl: z.url(), timeoutMs: z.number().int().min(100).max(5000),
    totalTimeoutMs: z.number().int().min(100).max(30000), maxCycles: z.number().int().min(1).max(32),
    maxTotalBytes: z.number().int().min(1024).max(2 * 1024 * 1024) }).strict().optional(),
  mongo: z.object({ receiptRoot: z.string().startsWith('/').optional(), uriFile: z.string().startsWith('/'), database: z.string().regex(/^[a-zA-Z0-9_-]{1,128}$/),
    timeoutMs: z.number().int().min(100).max(5000), maxRows: z.number().int().min(1).max(32),
    lookbackSeconds: z.number().int().min(1).max(31 * 86400) }).strict().optional(),
  report: reference, selection: z.enum(['explicit', 'latest_a_cycle', 'latest_b_cycle']).default('explicit'),
  timezone: z.string().default('America/New_York'), maxDirectoryEntries: z.number().int().min(1).max(4096).default(256), related: z.record(z.string(), reference).default({}),
  expectedNight: z.string().nullable(), schedule: z.string().nullable(), staleAfterSeconds: z.number().int().positive(),
  ui: z.object({ url: z.string().max(512), state: z.string().max(64), observedAt: z.string() }).nullable(),
  notifier: z.enum(['delivery_confirmed', 'configured_delivery_unverified', 'missing', 'unknown']),
  links: z.array(z.string().max(1024)).max(16),
  terminal: z.object({ runId: z.string(), startedAt: z.string(), finishedAt: z.string(), exitCode: z.number().int(),
    gateExitCode: z.number().int().nullable(), completed: z.boolean() }).nullable(),
}).strict()
export const publisherConfigSchema = z.object({
  schema: z.literal('alloyium.quant-research.publisher.v1'), sources: z.array(sourceSchema).max(16),
  roots: z.record(z.string(), z.string()), maxInputBytes: z.number().int().positive().max(2 * 1024 * 1024),
  maxTotalBytes: z.number().int().positive().max(16 * 1024 * 1024), maxSnapshotBytes: z.number().int().positive().max(2 * 1024 * 1024),
  freshSeconds: z.number().int().min(1).max(3600),
  criteria: z.object({ id: z.string().max(128), requireDataHashForCandidate: z.boolean(), requirePassedGateForCandidate: z.boolean() }).strict(),
}).strict()
export type PublisherConfig = z.infer<typeof publisherConfigSchema>

/** Read only explicit, non-symlink evidence files under narrow caller-provided roots. */
export class EvidenceReader {
  private total = 0
  constructor(private readonly config: PublisherConfig) {}
  read(ref: z.infer<typeof reference>): { value: any; sha256: string; path: string } {
    const declared = this.config.roots[ref.root]
    if (!declared || !isAbsolute(declared) || resolve(declared) === sep || realpathSync(declared) !== resolve(declared)) throw new Error('unsafe_evidence_root')
    if (isAbsolute(ref.path) || ref.path.split(/[\\/]/).includes('..') || /(?:^|\/)(?:\.env|secrets?)(?:\/|$)/i.test(ref.path)) throw new Error('unsafe_evidence_path')
    const path = resolve(declared, ref.path)
    if (relative(declared, path).startsWith('..')) throw new Error('evidence_path_escape')
    let cursor = declared
    for (const part of relative(declared, path).split(sep)) {
      cursor = join(cursor, part)
      if (lstatSync(cursor).isSymbolicLink()) throw new Error('evidence_symlink')
    }
    const stat = lstatSync(path)
    if (!stat.isFile() || stat.size > this.config.maxInputBytes || this.total + stat.size > this.config.maxTotalBytes) throw new Error('evidence_budget')
    const raw = readFileSync(path)
    this.total += raw.length
    if (raw.length > this.config.maxInputBytes || this.total > this.config.maxTotalBytes) throw new Error('evidence_budget')
    return { value: JSON.parse(raw.toString('utf8')), sha256: bytesHash(raw), path: ref.root + ':' + ref.path }
  }
}

function reviewQueue(records: ResearchRecord[], criteria: PublisherConfig['criteria']): ResearchSnapshot['reviewQueue'] {
  const queue: ResearchSnapshot['reviewQueue'] = []
  for (const row of records) {
    if (['failed', 'killed', 'missing'].includes(row.status)) queue.push({ sourceId: row.sourceId, recordId: row.id, trialId: null,
      priority: 'failure', reasons: ['Review each planner error and the separate gate outcome'], artifactHash: row.receiptHash })
    for (const candidate of row.candidates) {
      const missing = []
      if (criteria.requireDataHashForCandidate && !row.dataHash) missing.push('A versioned data hash is absent')
      if (criteria.requirePassedGateForCandidate && row.gate.state !== 'passed') missing.push('A passed per-candidate gate receipt is absent')
      queue.push({ sourceId: row.sourceId, recordId: row.id, trialId: candidate.trialId, priority: missing.length ? 'evidence' : 'candidate',
        reasons: [candidate.origin === 'reassessed' ? 'This cycle reassessed an existing trial; it created no new discovery' : 'This report names a candidate; its origin needs explicit evidence',
          ...(candidate.evidence?.reasons ?? []), ...(candidate.evidence?.reviewThreshold ? ['Reported winrate > 50% OR Sharpe > 1.01: review only'] : []), ...missing, 'Human artifact review only; reported metrics do not authorize capital'], artifactHash: row.receiptHash })
    }
    if (row.kind === 'job' && row.scientific.state === 'supported') queue.push({ sourceId: row.sourceId, recordId: row.id, trialId: null,
      priority: 'evidence', reasons: ['Historical supported result; it is not a new overnight job',
        'Review the capsule, frozen gates, and comparable baseline; capital remains unauthorized'], artifactHash: row.receiptHash })
    if (row.kind === 'manual') queue.push({ sourceId: row.sourceId, recordId: row.id, trialId: null, priority: 'integration',
      reasons: ['Review the real-data integration and leakage controls; the baseline remains unqualified research'], artifactHash: row.receiptHash })
  }
  return queue.map(entry => ({ ...entry, reasons: entry.reasons.slice(0, 16) }))
}

/** Materialize source facts outside every HTTP/tool request, without launching any research. */
export function buildResearchSnapshot(config: PublisherConfig, now: Date, previous?: ResearchSnapshot): ResearchSnapshot {
  config = publisherConfigSchema.parse(config)
  const reader = new EvidenceReader(config)
  const observedAt = now.toISOString()
  const sources: ResearchSnapshot['sources'] = [], records: ResearchRecord[] = []
  for (const source of config.sources) {
    let watermark: string | null = null, state: 'fresh' | 'stale' | 'missing' | 'error' = 'missing', errorCode: string | null = null
    const expectedNight = source.expectedNight ?? previousNight(now, source.timezone)
    try {
      const ref = source.selection === 'explicit' ? source.report : {
        root: source.report.root, path: latestReport(config.roots[source.report.root], source.report.path,
          source.selection, expectedNight, source.maxDirectoryEntries),
      }
      const report = reader.read(ref)
      const evidence = { sourceId: source.id, receiptHash: report.sha256, artifactPath: report.path, observedAt, links: source.links }
      if (source.kind === 'altcoin_cycle' && report.value.schema === ALTCOIN_NIGHT_SCHEMA) {
        const native = altcoinNightRecords(report.value, evidence, expectedNight)
        records.push(...native.records)
        watermark = native.watermark
        state = native.missing ? 'missing' : native.failedWithoutCycle ? 'error'
          : watermark && now.getTime() >= Date.parse(watermark) && now.getTime() - Date.parse(watermark) <= source.staleAfterSeconds * 1000 ? 'fresh' : 'stale'
        errorCode = native.missing ? 'night_missing' : native.failedWithoutCycle ? 'night_failed_without_cycle' : null
        sources.push({ id: source.id, state, observedAt, watermark, errorCode, schedule: source.schedule,
          expectedNight, ui: source.ui, notifier: source.notifier, coverage: report.value.coverage })
        continue
      }
      if (source.kind === 'system_b_jobs' || source.kind === 'auto_experiments') {
        const nativeRows = (source.kind === 'system_b_jobs' ? systemBJobs(report.value, evidence)
          : autoExperiments(report.value, raw => base(raw, evidence, 'job')))
        records.push(...nativeRows)
        const invalid = nativeRows.filter(row => row.execution.state === 'invalid_source_record').length
        watermark = timestamp(report.value.generated_at)
        state = watermark && now.getTime() >= Date.parse(watermark) && now.getTime() - Date.parse(watermark) <= source.staleAfterSeconds * 1000 ? 'fresh' : 'stale'
        if (invalid && invalid === nativeRows.length) { state = 'error'; errorCode = 'source_records_rejected' }
        sources.push({ id: source.id, state, observedAt, watermark, errorCode, schedule: source.schedule,
          expectedNight: source.expectedNight, ui: source.ui, notifier: source.notifier,
          ...(report.value.coverage ? { coverage: report.value.coverage } : {}) })
        continue
      }
      let row: ResearchRecord
      if (source.kind === 'system_a' || source.kind === 'altcoin_cycle') {
        const rounds = source.related.rounds ? reader.read(source.related.rounds) : null
        if (rounds && rounds.value.cycle_id !== report.value.cycle_id) throw new Error('round_cycle_mismatch')
        row = enrichAltcoin(systemA(report.value, evidence, rounds?.value), report.value)
        if (rounds) row.artifacts.push({ path: rounds.path, sha256: rounds.sha256 })
      }
      else if (source.kind === 'system_b') row = systemB(report.value, evidence, source.related.receipt ? reader.read({ ...source.related.receipt, path: source.related.receipt.path.replaceAll('{run_id}', String(report.value.run_id)) }).value : undefined)
      else {
        const training = reader.read(source.related.training), data = reader.read(source.related.source)
        const request = source.related.request ? reader.read(source.related.request) : null
        row = emaManual(report.value, evidence, training.value, data.value,
          { run_id: source.terminal?.runId ?? source.id, completed: source.terminal?.completed === true })
        row.artifacts.push({ path: training.path, sha256: training.sha256 }, { path: data.path, sha256: data.sha256 })
        if (request) row.artifacts.push({ path: request.path, sha256: request.sha256 })
      }
      if (source.terminal && source.terminal.runId === row.id) {
        const unitStart = timestamp(source.terminal.startedAt), unitFinish = timestamp(source.terminal.finishedAt)
        if (!unitStart || !unitFinish || unitStart > unitFinish
          || row.startedAt && (row.startedAt < unitStart || row.startedAt > unitFinish)) throw new Error('terminal_run_mismatch')
        row.unitStartedAt = unitStart
        row.unitFinishedAt = unitFinish
        row.startedAt ??= unitStart
        row.finishedAt = unitFinish
        if (source.terminal.gateExitCode !== null) row.gate = { state: source.terminal.gateExitCode === 0 ? 'process_completed' : 'failed',
          reason: 'Gate process exit code ' + source.terminal.gateExitCode, asOf: row.finishedAt }
        if (source.terminal.exitCode !== 0) row.status = 'failed'
      }
      if (source.kind !== 'ema' && source.selection !== 'explicit') row.nightDate ??= expectedNight
      watermark = row.finishedAt ?? row.startedAt
      state = watermark && now.getTime() >= Date.parse(watermark) && now.getTime() - Date.parse(watermark) <= source.staleAfterSeconds * 1000 ? 'fresh' : 'stale'
      records.push(row)
    } catch (error) {
      errorCode = (error as NodeJS.ErrnoException).code === 'ENOENT' ? 'source_missing' : 'source_rejected'
      state = errorCode === 'source_missing' ? 'missing' : 'error'
    }
    sources.push({ id: source.id, state, observedAt, watermark, errorCode, schedule: source.schedule,
      expectedNight: source.kind === 'ema' || source.kind === 'system_b_jobs' ? null : expectedNight, ui: source.ui, notifier: source.notifier })
  }
  const sourcePolicies = new Map(config.sources.map(source => [source.id, source]))
  for (const row of records) {
    const policy = sourcePolicies.get(row.sourceId)!
    for (const candidate of row.candidates) {
      if (!candidate.evidence) continue
      const age = row.finishedAt ? now.getTime() - Date.parse(row.finishedAt) : NaN
      const state = row.status !== 'completed' || !Number.isFinite(age) || age < 0 ? 'unknown'
        : age > policy.staleAfterSeconds * 1000 ? 'stale' : 'fresh'
      candidate.evidence.freshness = state
      if (state !== 'fresh') candidate.evidence.reasons.push('Candidate result freshness: ' + state)
    }
  }
  records.sort((a, b) => (b.startedAt ?? '').localeCompare(a.startedAt ?? '') || a.id.localeCompare(b.id))
  const changes: ResearchSnapshot['changes'] = []
  const identity = (row: ResearchRecord) => row.sourceId + '\u0000' + row.id
  const old = new Map(previous?.records.map(row => [identity(row), row]) ?? [])
  const current = new Map(records.map(row => [identity(row), row]))
  for (const row of records) {
    const prior = old.get(identity(row))
    if (!prior) changes.push({ id: row.id, sourceId: row.sourceId, change: 'added' })
    else if (digest({ ...prior, observedAt: null }) !== digest({ ...row, observedAt: null })) changes.push({ id: row.id, sourceId: row.sourceId, change: 'changed' })
  }
  for (const [key, row] of old) if (!current.has(key)) changes.push({ id: row.id, sourceId: row.sourceId, change: 'absent' })
  const oldSources = new Map(previous?.sources.map(source => [source.id, source]) ?? [])
  for (const source of sources) {
    const prior = oldSources.get(source.id)
    if (prior && digest({ ...prior, observedAt: null }) !== digest({ ...source, observedAt: null })) {
      changes.push({ id: 'source:' + source.id, change: 'changed' })
    }
  }
  const watermarks = sources.map(source => source.watermark).filter((value): value is string => !!value).sort()
  const body = { schema: RESEARCH_SCHEMA, generatedAt: observedAt,
    freshUntil: new Date(now.getTime() + config.freshSeconds * 1000).toISOString(),
    sourceWatermark: watermarks[0] ?? null, sources, records, reviewQueue: reviewQueue(records, config.criteria), changes,
    criteria: config.criteria, untrustedText: true, readOnly: true, researchOnly: true }
  const snapshot = snapshotSchema.parse({ ...body, snapshotId: digest(body), contentSha256: digest(body) })
  if (Buffer.byteLength(canonical(snapshot)) > config.maxSnapshotBytes) throw new Error('snapshot_budget')
  return snapshot
}

/** A durable atomic document is the only publication; it is independent of notifier availability. */
export function publishSnapshot(path: string, snapshot: ResearchSnapshot): void {
  const body = canonical(snapshot)
  validateSnapshot(body, Buffer.byteLength(body))
  mkdirSync(dirname(path), { recursive: true })
  const temporary = path + '.write-' + process.pid
  const fd = openSync(temporary, 'wx', 0o600)
  try { writeFileSync(fd, body); fsyncSync(fd) } finally { closeSync(fd) }
  renameSync(temporary, path)
  const directory = openSync(dirname(path), 'r')
  try { fsyncSync(directory) } finally { closeSync(directory) }
}

export function assertPublicationPath(config: PublisherConfig, output: string): void {
  const parent = resolve(dirname(output))
  mkdirSync(parent, { recursive: true })
  const physicalOutput = join(realpathSync(parent), output.split(sep).at(-1)!)
  for (const root of Object.values(config.roots)) {
    const within = relative(realpathSync(root), physicalOutput)
    if (within === '' || (!within.startsWith('..') && !isAbsolute(within))) throw new Error('publication_inside_source')
  }
}

/** Refresh existing source exports outside all HTTP requests and model turns. */
export async function materializeResearchSources(config: PublisherConfig, now: Date): Promise<void> {
  for (const source of config.sources) {
    if (source.http) {
      if (source.kind !== 'system_b_jobs' || source.selection !== 'explicit') throw new Error('http_source_contract_invalid')
      await exportCockpit(source.http, { root: config.roots[source.report.root], path: source.report.path, maxBytes: config.maxInputBytes }, now)
    }
    if (source.altcoinHttp) {
      if (source.kind !== 'altcoin_cycle' || source.selection !== 'explicit') throw new Error('altcoin_http_contract_invalid')
      await exportAltcoinNight(source.altcoinHttp, source.expectedNight ?? previousNight(now, source.timezone),
        { root: config.roots[source.report.root], path: source.report.path, maxBytes: config.maxInputBytes }, now)
    }
    if (!source.mongo) continue
    if (source.kind !== 'auto_experiments' || source.selection !== 'explicit') throw new Error('mongo_source_contract_invalid')
    await exportAutoMongo(source.mongo, { root: config.roots[source.report.root], path: source.report.path, maxBytes: config.maxInputBytes }, now)
  }
}

if (import.meta.main) {
  const args = process.argv.slice(2)
  const configPath = args[args.indexOf('--config') + 1]
  const output = args[args.indexOf('--output') + 1]
  if (!args.includes('--config') || !args.includes('--output')) throw new Error('publisher_arguments_required')
  const config = publisherConfigSchema.parse(JSON.parse(readFileSync(configPath, 'utf8')))
  assertPublicationPath(config, output)
  await materializeResearchSources(config, new Date())
  const previous = (() => { try { return validateSnapshot(readFileSync(output, 'utf8'), config.maxSnapshotBytes) } catch { return undefined } })()
  const snapshot = buildResearchSnapshot(config, new Date(), previous)
  publishSnapshot(output, snapshot)
  console.log(JSON.stringify({ ok: true, snapshotId: snapshot.snapshotId, records: snapshot.records.length, sources: snapshot.sources }))
}
