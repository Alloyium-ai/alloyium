import { createHmac } from 'node:crypto'
import { z } from 'zod'
import { canonicalJson } from '../runtime/runtime_config_plane.ts'
import { readTunnelSecretFile } from './tunnel_secret_file.ts'
import type { TunnelPolicy } from './tunnel_policy.ts'

// The secret document is a Vault materialization, never a configuration value.
const auditKeySchema = z.strictObject({ schema: z.literal('alloyium.mcp.tunnel.audit-key.v1'),
  key_id: z.string().regex(/^[a-z0-9][a-z0-9._-]{0,127}$/), key_b64: z.string() })

export type TunnelAuditKey = { keyId: string; digest(kind: 'argument' | 'result', value: unknown): string }

/** Read every call so replacement and rotation take effect without a restart. */
export async function openTunnelAuditKey(policy: Pick<TunnelPolicy['audit'], 'digest'>): Promise<TunnelAuditKey> {
  try {
    const raw = await readTunnelSecretFile(policy.digest.file, 2048)
    const document = auditKeySchema.parse(JSON.parse(raw))
    const bytes = Buffer.from(document.key_b64, 'base64')
    if (document.key_id !== policy.digest.key_id || bytes.length !== 32
      || bytes.toString('base64') !== document.key_b64) throw new Error('invalid audit key')
    return { keyId: document.key_id, digest: (kind, value) => createHmac('sha256', bytes)
      .update(canonicalJson({ schema: 'alloyium.mcp.tunnel.audit.digest.v1', kind, value })).digest('hex') }
  } catch { throw new Error('tunnel_audit_key_unavailable') }
}
