import { createHmac, randomInt } from 'node:crypto'
import { z } from 'zod'
import { realpath, stat } from 'node:fs/promises'
import { dirname } from 'node:path'
import { canonicalJson } from '../runtime/runtime_config_plane.ts'
import { readTunnelSecretFile } from '../companion/tunnel_secret_file.ts'
import { requestTunnelVault, supportsTunnelVaultContract } from '../companion/tunnel_vault.ts'
import { generationConstraints, JOB_SITE_NAMESPACE, jobSiteArguments, loginValue, privateReference,
  type JobSitePolicy, type JobSiteTool } from './job_site_policy.ts'
import type { TunnelPolicy } from '../companion/tunnel_policy.ts'
import { sha256, publicFingerprint } from '../companion/tunnel_policy.ts'

const locatorDocument = z.strictObject({ schema: z.literal('alloyium.companion.locator.v1'), material_b64: z.string() })
const recordSchema = z.strictObject({ schema: z.literal('alloyium.companion.job-site.v1'),
  owner_peer_id: z.string(), site: z.string(), account: z.string(), username: loginValue, password: loginValue })
const versionPattern = /^"[a-f0-9]{64}"$/
const ERRORS = new Set(['tunnel_job_site_invalid', 'tunnel_job_site_unavailable', 'tunnel_job_site_scope_denied',
  'tunnel_job_site_contract_unavailable', 'tunnel_job_site_not_found', 'tunnel_job_site_record_invalid',
  'tunnel_job_site_conflict', 'tunnel_job_site_write_ambiguous', 'tunnel_job_site_write_denied', 'tunnel_approval_expired'])
export function jobSiteErrorCode(error: unknown): string {
  return error instanceof Error && ERRORS.has(error.message) ? error.message : 'tunnel_job_site_unavailable'
}

async function readPrivateBrokerFile(file: string): Promise<string> {
  const parent = dirname(file), info = await stat(parent)
  if (!info.isDirectory() || info.uid !== process.getuid?.() || info.mode & 0o077
    || await realpath(parent) !== parent || await realpath(file) !== file) throw new Error('tunnel_job_site_unavailable')
  return readTunnelSecretFile(file, 2048)
}

/** A stable keyed locator hides low-entropy accounts and survives audit-key rotation. */
export async function jobSiteLocator(config: JobSitePolicy, args: Record<string, unknown>): Promise<string> {
  try {
    const doc = locatorDocument.parse(JSON.parse(await readPrivateBrokerFile(privateReference(config.locator_ref))))
    const material = Buffer.from(doc.material_b64, 'base64')
    if (material.length !== 32 || material.toString('base64') !== doc.material_b64
      || publicFingerprint(sha256(material)) !== config.locator_fingerprint) throw new Error('invalid')
    return createHmac('sha256', material).update(canonicalJson({ schema: 'alloyium.companion.locator.v1',
      owner: config.owner_peer_id, site: new URL(String(args.site)).origin, account: args.account })).digest('hex')
  } catch { throw new Error('tunnel_job_site_unavailable') }
}

/** Sample uniformly with a CSPRNG. Constraints below 128 bits always fail. */
export function generateJobSitePassword(input: unknown = {}): string {
  const parsed = generationConstraints.safeParse(input)
  if (!parsed.success) throw new Error('tunnel_job_site_invalid')
  const { length, alphabet } = parsed.data
  return Array.from({ length }, () => alphabet[randomInt(alphabet.length)]).join('')
}

/** Bound every response and authenticate the exact private broker credential. */
export class JobSiteCredentialBroker {
  constructor(private readonly fetcher: typeof fetch = fetch, private readonly now: () => number = Date.now) {}

  private async authority(config: JobSitePolicy, signal: AbortSignal): Promise<string> {
    const credential = await readPrivateBrokerFile(privateReference(config.access_ref))
    const response = await requestTunnelVault(config, credential, '/v1/tokens/self', { method: 'GET', signal }, this.fetcher)
    const meta = response.body as Record<string, unknown>
    if (response.status !== 200 || !meta || meta.admin !== false || meta.is_bootstrap !== false || meta.write !== true
      || !Array.isArray(meta.scopes) || meta.scopes.length !== 1 || meta.scopes[0] !== JOB_SITE_NAMESPACE
      || typeof meta.name !== 'string' || typeof meta.expires_at !== 'string'
      || !z.iso.datetime({ offset: true }).safeParse(meta.expires_at).success || !Number.isFinite(Date.parse(meta.expires_at))
      || Date.parse(meta.expires_at) <= this.now() + config.timeout_ms) throw new Error('tunnel_job_site_scope_denied')
    return credential
  }

  async call(name: JobSiteTool, input: Record<string, unknown>, policy: TunnelPolicy, signal: AbortSignal,
    revalidate?: () => Promise<void>): Promise<unknown> {
    try { return await this.execute(name, input, policy, signal, revalidate) }
    catch (error) { throw new Error(jobSiteErrorCode(error)) }
  }

  private async execute(name: JobSiteTool, input: Record<string, unknown>, policy: TunnelPolicy, signal: AbortSignal,
    revalidate?: () => Promise<void>): Promise<unknown> {
    const config = policy.job_sites
    if (!config || config.approval_mode === 'disabled' || config.owner_peer_id !== policy.peer_id
      || policy.namespace !== 'companion') throw new Error('tunnel_job_site_scope_denied')
    const parsed = jobSiteArguments(name).safeParse(input)
    if (!parsed.success) throw new Error('tunnel_job_site_invalid')
    const args = parsed.data as Record<string, unknown>
    const locator = await jobSiteLocator(config, args)
    const path = `/v1/secrets/${JOB_SITE_NAMESPACE}/${locator}`
    await revalidate?.()
    const credential = await this.authority(config, signal)
    const send = (selected: string, init: RequestInit) =>
      requestTunnelVault(config, credential, selected, { ...init, signal }, this.fetcher)
    const request = async (selected: string, init: RequestInit) => {
      await revalidate?.()
      return send(selected, init)
    }
    const capabilities = await request('/v1/capabilities', { method: 'GET' })
    if (capabilities.status !== 200 || !supportsTunnelVaultContract(capabilities.body)) throw new Error('tunnel_job_site_contract_unavailable')
    const binding = { schema: 'alloyium.companion.job-site.v1' as const, owner_peer_id: policy.peer_id,
      site: new URL(String(args.site)).origin, account: String(args.account) }
    if (name === 'a2a_job_site_retrieve') {
      const response = await request(path, { method: 'GET' })
      if (response.status === 404) throw new Error('tunnel_job_site_not_found')
      const record = this.record(response, binding, path)
      const fields = args.fields as Array<'username' | 'password'>
      return { ok: true, id: locator, version: this.version(response.etag),
        ...Object.fromEntries(fields.map(field => [field, record[field]])) }
    }
    // Validate the stored ownership before any explicit CAS update.
    if (args.expected_version) {
      const existing = await request(path, { method: 'GET' })
      this.record(existing, binding, path)
      if (this.version(existing.etag) !== args.expected_version) throw new Error('tunnel_job_site_conflict')
    }
    const password = name === 'a2a_job_site_generate_store' ? generateJobSitePassword(args.constraints ?? {}) : String(args.password)
    const record = { ...binding, username: String(args.username), password }
    const headers = new Headers({ 'Content-Type': 'application/json' })
    headers.set(args.expected_version ? 'If-Match' : 'If-None-Match',
      args.expected_version ? `"${String(args.expected_version).replaceAll(':', '')}"` : '*')
    let response
    // Authority denial occurs before the write attempt; only transport outcomes are ambiguous.
    await revalidate?.()
    try { response = await send(path, { method: 'PUT', headers,
      // KAI Vault encrypts its password field. All login data and bindings stay inside it.
      body: JSON.stringify({ password: canonicalJson(record), attributes: {} }) }) }
    catch { throw new Error('tunnel_job_site_write_ambiguous') }
    if (response.status === 412) throw new Error('tunnel_job_site_conflict')
    if ([400, 401, 403].includes(response.status)) throw new Error('tunnel_job_site_write_denied')
    if (response.status !== (args.expected_version ? 200 : 201)) throw new Error('tunnel_job_site_write_ambiguous')
    try {
      if (canonicalJson(this.record(response, binding, path)) !== canonicalJson(record)) throw new Error('invalid')
      return { ok: true, id: locator, version: this.version(response.etag) }
    } catch { throw new Error('tunnel_job_site_write_ambiguous') }
  }

  private version(etag: string | null): string {
    if (!versionPattern.test(etag ?? '')) throw new Error('tunnel_job_site_record_invalid')
    return etag!.slice(1, -1).match(/../g)!.join(':')
  }

  private record(response: { status: number; body: unknown; etag: string | null }, binding: Record<string, string>, path: string): z.infer<typeof recordSchema> {
    try {
      this.version(response.etag)
      const body = response.body as Record<string, unknown>
      if (![200, 201].includes(response.status) || !body || typeof body.password !== 'string'
        || body.path !== path.slice('/v1/secrets/'.length) || body.version !== response.etag!.slice(1, -1)
        || body.title !== path.split('/').at(-1)
        || body.tags !== undefined && (!Array.isArray(body.tags) || body.tags.length !== 0)
        || ['username', 'url', 'notes'].some(field => body[field] !== undefined && body[field] !== '')
        || body.attributes !== undefined && (!body.attributes || typeof body.attributes !== 'object'
          || Array.isArray(body.attributes) || Object.keys(body.attributes).length)) throw new Error('invalid')
      const record = recordSchema.parse(JSON.parse(body.password))
      if (Object.entries(binding).some(([key, value]) => record[key as keyof typeof record] !== value)) throw new Error('invalid')
      return record
    } catch { throw new Error('tunnel_job_site_record_invalid') }
  }
}
