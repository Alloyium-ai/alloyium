import { closeSync, fsyncSync, lstatSync, mkdirSync, openSync, realpathSync, renameSync, writeFileSync } from 'node:fs'
import { dirname, isAbsolute, resolve } from 'node:path'
import { bytesHash, canonical } from './quant_research_contract.ts'
export type CockpitHttpConfig = { baseUrl: string; timeoutMs: number; totalTimeoutMs: number; maxJobs: number; maxTotalBytes: number }

/** One bounded GET reader shares its byte budget and deadline across a source refresh. */
export function researchHttpReader(config: Omit<CockpitHttpConfig, 'maxJobs'>, fetchImpl: typeof fetch = fetch) {
  const base = new URL(config.baseUrl)
  if (!['http:', 'https:'].includes(base.protocol) || base.username || base.password || base.search || base.hash) throw new Error('cockpit_base_url_invalid')
  const deadline = AbortSignal.timeout(config.totalTimeoutMs)
  let total = 0
  const read = async (suffix: string) => {
    const url = config.baseUrl.replace(/\/$/, '') + suffix
    const response = await fetchImpl(url, { method: 'GET', redirect: 'error',
      signal: AbortSignal.any([deadline, AbortSignal.timeout(config.timeoutMs)]), headers: { Accept: 'application/json' } })
    if (!response.ok || !response.body) throw new Error('cockpit_source_unavailable')
    const reader = response.body.getReader(), parts: Uint8Array[] = []
    try {
      while (true) {
        const part = await reader.read(); if (part.done) break
        total += part.value.byteLength
        if (total > config.maxTotalBytes) throw new Error('cockpit_read_budget')
        parts.push(part.value)
      }
    } finally { await reader.cancel().catch(() => {}) }
    const raw = Buffer.concat(parts), value = JSON.parse(raw.toString('utf8'))
    return { value, uri: url, sha256: bytesHash(raw) }
  }
  return read
}
/** Validate the owned export path before any source read. */
export function researchHttpOutput(output: { root: string; path: string; maxBytes: number }) {
  if (!output.path || resolve(output.root) === '/' || !isAbsolute(output.root) || realpathSync(output.root) !== resolve(output.root) || isAbsolute(output.path)
    || output.path.split(/[\\/]/).includes('..')) throw new Error('cockpit_export_path_unsafe')
  const path = resolve(output.root, output.path), parent = dirname(path)
  mkdirSync(parent, { recursive: true })
  if (realpathSync(parent) !== parent || lstatSync(parent).isSymbolicLink()) throw new Error('cockpit_export_path_unsafe')
  return (body: unknown) => {
    const raw = canonical(body)
    if (Buffer.byteLength(raw) > output.maxBytes) throw new Error('cockpit_export_budget')
    const pending = path + '.write-' + crypto.randomUUID(), fd = openSync(pending, 'wx', 0o600)
    try { writeFileSync(fd, raw); fsyncSync(fd) } finally { closeSync(fd) }
    renameSync(pending, path)
    const directory = openSync(parent, 'r'); try { fsyncSync(directory) } finally { closeSync(directory) }
  }
}
/** Read only the existing bounded Cockpit GET views. Result IDs never select an arbitrary URL. */
export async function exportCockpit(config: CockpitHttpConfig, output: { root: string; path: string; maxBytes: number },
  now: Date, fetchImpl: typeof fetch = fetch): Promise<void> {
  const publish = researchHttpOutput(output), read = researchHttpReader(config, fetchImpl)
  let body: any
  try {
    const index = await read('/jobs?limit=' + config.maxJobs)
    if (index.value.schema_version !== 1) throw new Error('cockpit_source_schema')
    if (!Array.isArray(index.value.data) || index.value.data.length > config.maxJobs) throw new Error('cockpit_job_budget')
    body = { ...index.value, coverage: { rows: index.value.data.length, maxRows: config.maxJobs,
      limitReached: index.value.data.length === config.maxJobs || !!index.value.page?.next_cursor } }
    for (const job of body.data) {
      job.review_artifacts = [{ uri: index.uri, sha256: index.sha256 }]
      if (typeof job.request_id !== 'string' || !/^a2a_[a-f0-9]{24}$/.test(job.request_id)) { job.detail_state = 'rejected_id'; continue }
      try {
        const detail = await read('/jobs/' + job.request_id)
        if (detail.value.schema_version !== 1) throw new Error('cockpit_source_schema')
        if (detail.value.data?.request_id !== job.request_id || detail.value.data?.proposal_hash !== job.proposal_hash) throw new Error('cockpit_detail_identity')
        job.detail = detail.value.data; job.review_artifacts.push({ uri: detail.uri, sha256: detail.sha256 })
        job.review_sections = {}
        for (const section of ['data_quality', 'costs']) {
          const result = await read('/jobs/' + job.request_id + '/result?section=' + section)
          if (result.value.schema_version !== 1) throw new Error('cockpit_source_schema')
          job.review_sections[section] = result.value.data
          job.review_artifacts.push({ uri: result.uri, sha256: result.sha256 })
        }
        job.detail_state = 'recorded'
      } catch { job.detail_state = 'missing_or_rejected' }
    }
    publish(body)
  } catch { publish({ generated_at: now.toISOString(), read_error: 'cockpit_unavailable', data: [] }) }
}
