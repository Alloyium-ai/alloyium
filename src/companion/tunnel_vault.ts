import { readTunnelSecretFile } from './tunnel_secret_file.ts'

export type TunnelVaultRead = {
  vault_origin: string; vault_path: string; timeout_ms: number; max_response_bytes: number
}
export type TunnelVaultResponse = { status: number; body: unknown; etag: string | null }

function secretPath(config: TunnelVaultRead): string {
  return `/v1/secrets/${config.vault_path.split('/').map(encodeURIComponent).join('/')}`
}

/** Authenticate each request and bound its response without disclosing secret values. */
async function vaultRequest(config: TunnelVaultRead, accessFile: string, path: string,
  init: RequestInit, fetcher: typeof fetch): Promise<TunnelVaultResponse> {
  const credential = await readTunnelSecretFile(accessFile)
  return requestTunnelVault(config, credential, path, init, fetcher)
}

/** Share bounded HTTPS transport while keeping credentials private to the adapter. */
export async function requestTunnelVault(config: Omit<TunnelVaultRead, 'vault_path'>, credential: string, path: string,
  init: RequestInit, fetcher: typeof fetch = fetch): Promise<TunnelVaultResponse> {
  if (!credential || /[\r\n]/.test(credential)) throw new Error('tunnel_vault_credential_invalid')
  const headers = new Headers(init.headers)
  headers.set('Authorization', `Bearer ${credential}`)
  let response: Response
  try {
    response = await fetcher(`${config.vault_origin}${path}`, { ...init, headers,
      redirect: 'error', signal: init.signal ? AbortSignal.any([init.signal, AbortSignal.timeout(config.timeout_ms)]) : AbortSignal.timeout(config.timeout_ms) })
  } catch { throw new Error('tunnel_vault_request_failed') }
  const reader = response.body?.getReader()
  if (!reader) throw new Error('tunnel_vault_contract')
  let size = 0
  const chunks: Uint8Array[] = []
  try {
    for (;;) {
      const chunk = await reader.read()
      if (chunk.done) break
      size += chunk.value.length
      if (size > config.max_response_bytes) throw new Error('tunnel_vault_response_limit')
      chunks.push(chunk.value)
    }
  } finally { await reader.cancel().catch(() => {}); reader.releaseLock() }
  try { return { status: response.status, body: JSON.parse(Buffer.concat(chunks).toString('utf8')),
    etag: response.headers.get('etag') } }
  catch { throw new Error('tunnel_vault_contract') }
}

/** Require the complete authenticated contract before conditional credential writes. */
export function supportsTunnelVaultContract(body: unknown): boolean {
  const contract = (body as Record<string, any>)?.secret_write_contract
  return typeof (body as Record<string, any>)?.api_version === 'string'
    && contract?.version === 1 && contract?.create_only?.header === 'If-None-Match'
    && contract?.create_only?.value === '*' && contract?.compare_and_swap?.header === 'If-Match'
    && contract?.compare_and_swap?.value === 'strong-etag' && contract?.etag === 'opaque-random-256-bit'
    && contract?.precondition_failed_status === 412 && contract?.storage_transactions === 'interprocess-file-lock'
    && contract?.api_workers === 1
}

/** Read an existing KAI Vault seed with the established Bearer contract. */
export async function readTunnelVaultEntry(config: TunnelVaultRead, accessFile: string,
  fetcher: typeof fetch = fetch): Promise<TunnelVaultResponse> {
  return vaultRequest(config, accessFile, secretPath(config), { method: 'GET' }, fetcher)
}

/** Read positive, versioned support before the adapter attempts automatic enrollment. */
export async function readTunnelVaultCapabilities(config: TunnelVaultRead, accessFile: string,
  fetcher: typeof fetch = fetch): Promise<TunnelVaultResponse> {
  return vaultRequest(config, accessFile, '/v1/capabilities', { method: 'GET' }, fetcher)
}

/** Create only; a competing winner must receive no replacement write. */
export async function createTunnelVaultEntry(config: TunnelVaultRead, accessFile: string,
  seedB64: string, fetcher: typeof fetch = fetch): Promise<TunnelVaultResponse> {
  return vaultRequest(config, accessFile, secretPath(config), {
    method: 'PUT', headers: { 'Content-Type': 'application/json', 'If-None-Match': '*' },
    body: JSON.stringify({ password: seedB64 }),
  }, fetcher)
}
