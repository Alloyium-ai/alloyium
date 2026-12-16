import { createHmac } from 'node:crypto'
import { closeSync, constants, fstatSync, fsyncSync, lstatSync, mkdirSync, openSync, opendirSync, readFileSync, realpathSync, unlinkSync, writeFileSync } from 'node:fs'
import { dirname, isAbsolute, join, resolve } from 'node:path'
import { bytesHash, canonical } from './quant_research_contract.ts'
import { controllerReceiptSchema, requestId, type ApprovedRequest, type ControllerReceipt, type ResearchController } from './quant_research_action_contract.ts'

export type ControllerMount = { requests: string; receipts: string; signingKeyFile: string; maxBytes: number; maxActiveRequests: number; progress?: { ledgerRoot: string; outputRoot: string; maxAgeSeconds: number } }
function safeDirectory(path: string): string {
  if (!isAbsolute(path) || realpathSync(path) !== resolve(path) || !lstatSync(path).isDirectory()) throw new Error('controller_mount_unsafe')
  return path
}
function boundedFile(path: string, maxBytes: number): Buffer {
  const stat = lstatSync(path)
  if (!stat.isFile() || stat.isSymbolicLink() || stat.size > maxBytes) throw new Error('controller_file_unsafe')
  const fd = openSync(path, constants.O_RDONLY | constants.O_NOFOLLOW)
  try {
    const opened = fstatSync(fd)
    if (!opened.isFile() || opened.size > maxBytes) throw new Error('controller_file_unsafe')
    const bytes = readFileSync(fd)
    if (bytes.length > maxBytes) throw new Error('controller_file_budget')
    return bytes
  } finally { closeSync(fd) }
}

/** A bounded command-free inbox feeds the existing controller's next pass. */
export class MountedResearchController implements ResearchController {
  private admission: Promise<unknown> = Promise.resolve()
  constructor(private readonly config: ControllerMount, private readonly now: () => Date = () => new Date()) {}
  submit(request: ApprovedRequest): Promise<ControllerReceipt | null> {
    const result = this.admission.then(() => this.submitOnce(request))
    this.admission = result.catch(() => {})
    return result
  }
  private async submitOnce(request: ApprovedRequest): Promise<ControllerReceipt | null> {
    if (request.requestId !== requestId(request.planHash)) throw new Error('controller_request_identity')
    const key = boundedFile(this.config.signingKeyFile, 4096)
    if (key.length < 32) throw new Error('controller_signing_key_short')
    const payload = canonical(request)
    const planCanonical = canonical(request.plan)
    const body = canonical({ schema: 'alloyium.quant-research.signed-request.v1', payload, planCanonical,
      hmacSha256: createHmac('sha256', key).update(payload + '\n' + planCanonical).digest('hex') })
    if (Buffer.byteLength(body) > this.config.maxBytes) throw new Error('controller_request_budget')
    const path = join(safeDirectory(this.config.requests), request.requestId + '.json')
    try {
      const prior = this.existingRequest(request.requestId, request.planHash)
      if (prior === null) throw Object.assign(new Error('missing_request'), { code: 'ENOENT' })
      if (prior !== body) throw new Error('controller_request_changed')
      return this.receipt(request.requestId, request.planHash)
    } catch (error) { if ((error as NodeJS.ErrnoException).code !== 'ENOENT') throw error }
    await this.compact()
    const temporary = path + '.write-' + crypto.randomUUID()
    const fd = openSync(temporary, 'wx', 0o600)
    try { writeFileSync(fd, body); fsyncSync(fd) } finally { closeSync(fd) }
    // Atomic hard-link publication cannot overwrite another request from a racing core.
    const { linkSync } = await import('node:fs')
    try { linkSync(temporary, path) }
    catch (error) {
      if ((error as NodeJS.ErrnoException).code !== 'EEXIST'
        || boundedFile(path, this.config.maxBytes).toString('utf8') !== body) throw error
    } finally { unlinkSync(temporary) }
    const directory = openSync(dirname(path), 'r')
    try { fsyncSync(directory) } finally { closeSync(directory) }
    return this.receipt(request.requestId, request.planHash)
  }
  async receipt(id: string, hash: string): Promise<ControllerReceipt | null> {
    if (id !== requestId(hash)) throw new Error('controller_request_identity')
    const path = join(safeDirectory(this.config.receipts), id + '.json')
    try {
      const receipt = controllerReceiptSchema.parse(JSON.parse(boundedFile(path, this.config.maxBytes).toString('utf8')))
      if (receipt.requestId !== id || receipt.planHash !== hash) throw new Error('controller_receipt_identity')
      return this.progress(receipt)
    } catch (error) { if ((error as NodeJS.ErrnoException).code === 'ENOENT') return null; throw error }
  }
  private historyPath(id: string, hash: string): string {
    return join(safeDirectory(this.config.requests), 'history', hash.slice(0, 2), id + '.json')
  }
  private existingRequest(id: string, hash: string): string | null {
    for (const path of [join(this.config.requests, id + '.json'), this.historyPath(id, hash)]) {
      try { return boundedFile(path, this.config.maxBytes).toString('utf8') }
      catch (error) { if ((error as NodeJS.ErrnoException).code !== 'ENOENT') throw error }
    }
    return null
  }
  private async compact(): Promise<void> {
    const limit = this.config.maxActiveRequests
    if (!Number.isSafeInteger(limit) || limit < 1 || limit > 128) throw new Error('controller_inbox_limit_invalid')
    const directory = opendirSync(safeDirectory(this.config.requests))
    let active = 0, inspected = 0
    try {
      while (true) {
        const entry = directory.readSync(); if (!entry) break
        if (++inspected > limit * 2 + 16) throw new Error('controller_inbox_inventory')
        if (!/^review_[a-f0-9]{64}\.json$/.test(entry.name)) continue
        const id = entry.name.slice(0, -5), hash = id.slice(7)
        const receipt = await this.receipt(id, hash)
        if (!receipt || !['denied', 'failed', 'completed'].includes(receipt.state)) { active++; continue }
        const source = join(this.config.requests, entry.name), archived = this.historyPath(id, hash)
        mkdirSync(dirname(archived), { recursive: true, mode: 0o700 })
        safeDirectory(dirname(archived))
        const { linkSync } = await import('node:fs')
        try { linkSync(source, archived) }
        catch (error) {
          if ((error as NodeJS.ErrnoException).code !== 'EEXIST'
            || !boundedFile(source, this.config.maxBytes).equals(boundedFile(archived, this.config.maxBytes))) throw error
        }
        const parent = openSync(dirname(archived), 'r')
        try { fsyncSync(parent) } finally { closeSync(parent) }
        unlinkSync(source)
      }
    } finally { directory.closeSync() }
    const parent = openSync(this.config.requests, 'r'); try { fsyncSync(parent) } finally { closeSync(parent) }
    if (active >= limit) throw new Error('controller_inbox_capacity')
  }
  private progress(receipt: ControllerReceipt): ControllerReceipt {
    const config = this.config.progress
    if (!config || !receipt.jobId || !['waiting', 'running'].includes(receipt.state)) return receipt
    if (!/^a2a_[a-f0-9]{24}$/.test(receipt.jobId)) throw new Error('controller_progress_job_identity')
    const ledger = safeDirectory(config.ledgerRoot), output = safeDirectory(config.outputRoot)
    try {
      const admissionRaw = boundedFile(join(ledger, 'docker-admissions', receipt.jobId + '.json'), this.config.maxBytes)
      const admission = JSON.parse(admissionRaw.toString('utf8'))
      const envelopeRaw = boundedFile(join(ledger, 'jobs', receipt.jobId + '.json'), this.config.maxBytes)
      const envelope = JSON.parse(envelopeRaw.toString('utf8'))
      const signed = JSON.parse(boundedFile(join(safeDirectory(this.config.requests), receipt.requestId + '.json'), this.config.maxBytes).toString('utf8'))
      const request = JSON.parse(signed.payload) as ApprovedRequest
      if (admission.schema !== 'btf.research.docker-admission.v1' || admission.envelope_sha256 !== bytesHash(envelopeRaw)
        || envelope.request_id !== receipt.jobId || envelope.proposal_hash.slice(0, 24) !== receipt.jobId.slice(4)
        || envelope.source_snapshot_manifest_sha256 !== request.plan.sourceHash || envelope.code_commit !== request.plan.sourceCommit
        || envelope.dataset_snapshot !== request.plan.data.snapshotId || envelope.worker_template !== request.plan.workerTemplate
        || admission.worker_policy?.image !== request.plan.imageDigest || request.planHash !== receipt.planHash) throw new Error('controller_progress_identity')
      if (admission.state !== 'created') return receipt
      const raw = boundedFile(join(output, receipt.jobId, 'worker-heartbeat.json'), this.config.maxBytes)
      const heartbeat = JSON.parse(raw.toString('utf8'))
      const now = this.now().getTime(), at = Date.parse(heartbeat.heartbeat_at)
      const lease = admission.lease
      if (heartbeat.schema !== 'researcher.worker-heartbeat.v1' || heartbeat.job_id !== lease?.job_id
        || heartbeat.lease_id !== lease.lease_id || heartbeat.lease_owner !== lease.owner) throw new Error('controller_progress_lease_identity')
      const expires = Date.parse(lease.expires_at), deadline = Date.parse(lease.deadline_at)
      if (!Number.isFinite(at) || !Number.isFinite(expires) || !Number.isFinite(deadline) || at > now
        || now - at > config.maxAgeSeconds * 1000 || now >= expires || now >= deadline) return receipt
      return controllerReceiptSchema.parse({ ...receipt, state: 'running',
        progress: { observedAt: this.now().toISOString(), heartbeatAt: heartbeat.heartbeat_at },
        receiptId: receipt.requestId + '_running', reason: 'Existing worker heartbeat matches the admitted calendar lease',
        artifacts: [...receipt.artifacts, { uri: 'controller:' + receipt.jobId + '/worker-heartbeat.json', sha256: bytesHash(raw) }] })
    } catch (error) { if ((error as NodeJS.ErrnoException).code === 'ENOENT') return receipt; throw error }
  }

}
