import { closeSync, constants, fstatSync, fsyncSync, lstatSync, mkdirSync, openSync, readFileSync, realpathSync, renameSync, writeFileSync } from 'node:fs'
import { dirname, isAbsolute, join, relative, resolve } from 'node:path'
import { MongoClient } from 'mongodb'
import { bytesHash, canonical, digest } from './quant_research_contract.ts'

export type AutoMongoConfig = { uriFile: string; database: string; timeoutMs: number; maxRows: number; lookbackSeconds: number; receiptRoot?: string }
type CollectionPort = { find: (query: unknown, options: unknown) => { toArray(): Promise<any[]> } }
type ClientPort = { connect(): Promise<unknown>; db(name: string): { collection(name: string): CollectionPort }; close(): Promise<unknown> }
/** Read the Vault-provisioned read-only URI file without following a link. */
export function readMongoCredential(path: string): string {
  const fd = openSync(path, constants.O_RDONLY | constants.O_NOFOLLOW)
  try {
    const stat = fstatSync(fd)
    if (!stat.isFile() || stat.size > 8192) throw new Error('mongo_credential_invalid')
    const uri = readFileSync(fd, 'utf8').trim()
    if (!uri.startsWith('mongodb://') && !uri.startsWith('mongodb+srv://')) throw new Error('mongo_credential_invalid')
    return uri
  } finally { closeSync(fd) }
}
const projection = { _id: 0, experiment_id: 1, parent_id: 1, generation: 1, config: 1, aggregate: 1,
  status: 1, created_at: 1, completed_at: 1, llm_analysis: 1, config_sha256: 1,
  job_id: 1, source: 1, data: 1, data_provenance: 1, artifact_sha256: 1, output_paths: 1, out_of_sample: 1, baseline_id: 1 }

/** One bounded, non-retrying, single-connection client for read-only exports. */
export function readOnlyMongoOptions(timeoutMs: number) {
  return { maxPoolSize: 1, minPoolSize: 0, serverSelectionTimeoutMS: timeoutMs, connectTimeoutMS: timeoutMs, socketTimeoutMS: timeoutMs,
    readPreference: 'secondaryPreferred', retryWrites: false, retryReads: false } as const
}

/** The existing publisher, never the MCP request path, reads the indexed Mongo projection. */
export async function exportAutoMongo(config: AutoMongoConfig, output: { root: string; path: string; maxBytes: number }, now: Date,
  createClient: (uri: string, options: any) => ClientPort = (uri, options) => new MongoClient(uri, options) as unknown as ClientPort): Promise<void> {
  if (!output.path || resolve(output.root) === '/' || !isAbsolute(output.root) || realpathSync(output.root) !== resolve(output.root) || isAbsolute(output.path)
    || output.path.split(/[\\/]/).includes('..')) throw new Error('mongo_export_path_unsafe')
  const path = resolve(output.root, output.path)
  if (relative(output.root, path).startsWith('..')) throw new Error('mongo_export_path_unsafe')
  // The export directory is explicit and private. It is never a database-selected path.
  const parent = dirname(path)
  mkdirSync(parent, { recursive: true })
  if (realpathSync(parent) !== parent || lstatSync(parent).isSymbolicLink()) throw new Error('mongo_export_path_unsafe')
  let client: ClientPort | undefined
  let body: unknown
  try {
    client = createClient(readMongoCredential(config.uriFile), readOnlyMongoOptions(config.timeoutMs))
    await client.connect()
    const fetched = await client.db(config.database).collection('experiments').find(
      { created_at: { $gte: new Date(now.getTime() - config.lookbackSeconds * 1000) } },
      { projection, sort: { created_at: -1 }, hint: { created_at: -1 }, limit: config.maxRows, maxTimeMS: config.timeoutMs }).toArray()
    const rows = JSON.parse(JSON.stringify(fetched))
    if (rows.length > config.maxRows) throw new Error('mongo_export_row_budget')
    for (const row of rows) row.native_document_sha256 = digest(row)
    if (config.receiptRoot) attachReceipts(rows, config.receiptRoot, output.maxBytes)
    // Mongo dates become explicit ISO timestamps. No historical field gets recomputed.
    body = JSON.parse(JSON.stringify({ generated_at: now.toISOString(), database: config.database, coverage: { rows: rows.length, maxRows: config.maxRows, limitReached: rows.length === config.maxRows }, experiments: rows }))
  } catch { body = { generated_at: now.toISOString(), read_error: 'database_unavailable', experiments: [] } }
  finally { await client?.close().catch(() => {}) }
  const publish = (value: unknown) => {
    const raw = canonical(value)
    if (Buffer.byteLength(raw) > output.maxBytes) throw new Error('mongo_export_byte_budget')
    const pending = join(parent, '.mongo-export-' + crypto.randomUUID())
    const fd = openSync(pending, 'wx', 0o600)
    try { writeFileSync(fd, raw); fsyncSync(fd) } finally { closeSync(fd) }
    renameSync(pending, path)
    const directory = openSync(parent, 'r')
    try { fsyncSync(directory) } finally { closeSync(directory) }
  }
  try { publish(body) }
  catch { publish({ generated_at: now.toISOString(), read_error: 'database_export_unavailable', experiments: [] }) }

}

function attachReceipts(rows: any[], root: string, maxBytes: number): void {
  if (realpathSync(root) !== resolve(root)) throw new Error('mongo_receipt_root_unsafe')
  for (const row of rows) {
    if (typeof row.job_id !== 'string' || typeof row.experiment_id !== 'string') continue
    const name = bytesHash(row.job_id) + '.json'
    try {
      const receiptPath = join(root, name)
      const fd = openSync(receiptPath, constants.O_RDONLY | constants.O_NOFOLLOW)
      let bytes: Buffer
      try {
        const stat = fstatSync(fd)
        if (!stat.isFile() || stat.size > maxBytes) throw new Error('mongo_receipt_unsafe')
        bytes = readFileSync(fd)
        if (bytes.length > maxBytes) throw new Error('mongo_receipt_budget')
      } finally { closeSync(fd) }
      const receipt = JSON.parse(bytes.toString('utf8'))
      if (receipt.schema !== 'autoresearch.worker.receipt.v1' || receipt.job_id !== row.job_id
        || !Array.isArray(receipt.experiment_ids) || !receipt.experiment_ids.includes(row.experiment_id)) throw new Error('mongo_receipt_identity')
      row.worker_receipt = receipt; row.worker_receipt_sha256 = bytesHash(bytes); row.worker_receipt_ref = 'auto-receipts:' + name
    } catch { row.worker_receipt_state = 'missing_or_rejected' }
  }
}
