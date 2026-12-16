import { AccessTokenIssuerTools, RedisAccessIssuerStore, type AccessLeaseRecord } from './access_token_issuer.ts'
import { loadVaultReadConfig, validVaultReadPath, validVaultField, VaultReadClient, VaultReadError, type VaultReadConfig, type VaultRole } from './vault_read_client.ts'

type ToolResult = { content: { type: 'text'; text: string }[]; isError?: boolean }
export type VaultReadAudit = { agent_id: string; path: string | null; lease_id: string | null; result: string }
type RedisLike = { get(key: string): Promise<string | null>; send(cmd: string, args: string[]): Promise<any> }
export interface VaultReadToolsOpts {
  agentId: string
  access: Pick<AccessTokenIssuerTools, 'callTool' | 'vaultRole'>
  redis?: RedisLike
  getLease?: (leaseId: string) => Promise<AccessLeaseRecord | null>
  audit?: (record: VaultReadAudit) => Promise<void>
  config?: () => VaultReadConfig | null
  fetchImpl?: typeof fetch
  nowMs?: () => number
}
const leaseIdPattern = /^[a-zA-Z0-9-]{1,128}$/

export function validVaultLease(lease: AccessLeaseRecord | null, id: string, agent: string, scope: string, now: number): lease is AccessLeaseRecord {
  if (!lease || lease.lease_id !== id || lease.agent_id !== agent || lease.scope !== scope
    || lease.delivery !== 'brokered' || lease.lifecycle !== 'brokered') return false
  const issued = Date.parse(lease.issued_at), expiry = Date.parse(lease.expires_at)
  return Number.isFinite(issued) && Number.isFinite(expiry) && issued <= now && expiry > now && expiry > issued
}

// One instance per authenticated core session. It has no notification or bus delivery path.
export class VaultReadTools {
  static readonly INSTRUCTIONS =
    ' Use a2a_vault_read with a logical path and optional field to read a granted Vault entry. ' +
    'The host checks an identity-bound exact-path lease and a finite role reader. ' +
    'It returns the value only in this private tool response. Unconfigured roles fail closed.'
  private readonly now: () => number
  private readonly getLease: (id: string) => Promise<AccessLeaseRecord | null>
  private readonly audit: (record: VaultReadAudit) => Promise<void>

  constructor(private readonly opts: VaultReadToolsOpts) {
    this.now = opts.nowMs ?? Date.now
    const store = opts.redis ? new RedisAccessIssuerStore(opts.redis) : undefined
    this.getLease = opts.getLease ?? (store ? id => store.getLease(id) : async () => null)
    this.audit = opts.audit ?? (async record => {
      if (!opts.redis) throw new VaultReadError('vault_audit_unavailable')
      const timeoutMs = Number(process.env.A2A_VAULT_READ_AUDIT_TIMEOUT_MS ?? 2500)
      const maximum = Number(process.env.A2A_VAULT_READ_AUDIT_MAX_RECORDS ?? 10000)
      if (!Number.isSafeInteger(timeoutMs) || timeoutMs < 1 || timeoutMs > 2147483647
        || !Number.isSafeInteger(maximum) || maximum < 1 || maximum > 2147483647) throw new VaultReadError('vault_audit_unavailable')
      let timer: ReturnType<typeof setTimeout> | undefined
      try {
        const key = process.env.A2A_VAULT_READ_AUDIT_KEY ?? 'alloyium:a2a:vault:read:audit'
        await Promise.race([
          (async () => {
            await opts.redis!.send('LPUSH', [key, JSON.stringify(record)])
            await opts.redis!.send('LTRIM', [key, '0', String(maximum - 1)])
          })(),
          new Promise((_, reject) => { timer = setTimeout(() => reject(new Error('audit_timeout')), timeoutMs) }),
        ])
      } finally { clearTimeout(timer) }
    })
  }
  handles(name: string): boolean { return name === 'a2a_vault_read' }
  listTools(): any[] {
    return [{
      name: 'a2a_vault_read',
      description: 'Read a granted logical Vault path through the host broker. Return the value only to this authenticated caller. No caller credentials are accepted.',
      inputSchema: {
        type: 'object', additionalProperties: false, required: ['path'],
        properties: {
          path: { type: 'string', minLength: 1, maxLength: 400, description: 'Canonical logical path, without the HTTP /v1/secrets/ prefix.' },
          field: { type: 'string', minLength: 1, maxLength: 128, description: 'Optional exact field name. Omit to read the entry.' },
        },
      },
    }]
  }
  async callTool(name: string, args: Record<string, any> = {}): Promise<ToolResult> {
    if (!this.handles(name)) return this.result({ ok: false, error: 'unknown_tool' })
    let path: string | null = null, leaseId: string | null = null
    let deliveryExpiry = 0
    let outcome: Record<string, unknown>
    try {
      if (!args || typeof args !== 'object' || Array.isArray(args) || Object.keys(args).some(k => k !== 'path' && k !== 'field')
        || !validVaultReadPath(args.path) || (args.field !== undefined && !validVaultField(args.field))
        || (args.field === undefined && /\/field\/[^/]+$/.test(args.path))) throw new VaultReadError('bad_request')
      path = args.path
      const scope = `vault:path:${path}:read`
      const issued = await this.opts.access.callTool('a2a_issue_scoped_token', { requested_scope: scope })
      let authorization: Record<string, any>
      try { authorization = JSON.parse(issued.content?.[0]?.text ?? '{}') } catch { throw new VaultReadError('vault_lease_invalid') }
      if (issued.isError || authorization.ok !== true) throw new VaultReadError('scope_denied')
      if (!leaseIdPattern.test(authorization.lease_id ?? '') || authorization.scope !== scope || authorization.delivery !== 'brokered'
        || authorization.token_ref !== `lease:${authorization.lease_id}`) throw new VaultReadError('vault_lease_invalid')
      leaseId = authorization.lease_id
      const lease = await this.getLease(leaseId!)
      if (!validVaultLease(lease, leaseId!, this.opts.agentId, scope, this.now()) || lease.expires_at !== authorization.expires_at) throw new VaultReadError('vault_lease_invalid')
      const role: VaultRole | null = await this.opts.access.vaultRole(scope)
      if (!role) throw new VaultReadError('vault_role_unavailable')
      const config = (this.opts.config ?? loadVaultReadConfig)()
      if (!config) throw new VaultReadError('vault_unconfigured')
      // Recheck after asynchronous role resolution before the first HTTP request.
      if (!validVaultLease(lease, leaseId!, this.opts.agentId, scope, this.now())) throw new VaultReadError('vault_lease_invalid')
      const read = await new VaultReadClient(config, this.opts.fetchImpl, this.now).read(role, path, args.field, Date.parse(lease.expires_at))
      deliveryExpiry = read.expiresAt
      const currentLease = await this.getLease(leaseId!)
      const currentRole = await this.opts.access.vaultRole(scope)
      if (!validVaultLease(currentLease, leaseId!, this.opts.agentId, scope, this.now()) || currentLease.expires_at !== lease.expires_at
        || currentRole?.role !== role.role || JSON.stringify(currentRole.scopes) !== JSON.stringify(role.scopes)) throw new VaultReadError('vault_lease_invalid')
      outcome = { ok: true, path, ...(args.field === undefined ? {} : { field: args.field }), value: read.value, lease_id: leaseId }
    } catch (e) {
      outcome = { ok: false, error: e instanceof VaultReadError ? e.code : 'vault_unavailable' }
    }
    try {
      await this.audit({ agent_id: this.opts.agentId, path, lease_id: leaseId, result: outcome.ok ? 'allowed' : String(outcome.error) })
    } catch { return this.result({ ok: false, error: 'vault_audit_unavailable' }) }
    if (outcome.ok && deliveryExpiry <= this.now()) {
      try { await this.audit({ agent_id: this.opts.agentId, path, lease_id: leaseId, result: 'vault_lease_invalid' }) }
      catch { return this.result({ ok: false, error: 'vault_audit_unavailable' }) }
      return this.result({ ok: false, error: 'vault_lease_invalid' })
    }
    return this.result(outcome)
  }
  private result(value: Record<string, unknown>): ToolResult {
    return { content: [{ type: 'text', text: JSON.stringify(value) }], ...(value.ok ? {} : { isError: true }) }
  }
}
