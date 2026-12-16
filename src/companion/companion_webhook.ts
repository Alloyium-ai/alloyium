import { createHmac, timingSafeEqual } from 'node:crypto'
import { request } from 'node:https'
import type { IncomingMessage } from 'node:http'
import { isIP } from 'node:net'
import { throwIfTunnelAborted } from './tunnel_abort.ts'
import { isPublicAddress } from './companion_public_addresses.ts'
export { isPublicAddress } from './companion_public_addresses.ts'

export type WebhookResponse = { status: number; body: string }
export type WebhookControl = { signal?: AbortSignal; maxResponseBytes: number }
export type WebhookPost = (url: string, headers: Record<string, string>, body: string, timeoutMs: number,
  resolverUrl: string, beforeSend?: () => Promise<void>, control?: WebhookControl) => Promise<WebhookResponse>

export function webhookKey(secret: string): Buffer {
  const encoded = secret.startsWith('whsec_') ? secret.slice(6) : ''
  const key = Buffer.from(encoded, 'base64')
  if (key.length < 24 || key.length > 64 || key.toString('base64') !== encoded) throw new Error('invalid_signing_secret')
  return key
}

/** Standard Webhooks signs the exact bytes as id.timestamp.body. */
export function webhookSignature(secret: string, id: string, timestamp: number, body: string): string {
  return `v1,${createHmac('sha256', webhookKey(secret)).update(`${id}.${timestamp}.${body}`).digest('base64')}`
}

export function equalChallenge(actual: unknown, expected: string): boolean {
  if (typeof actual !== 'string') return false
  const left = Buffer.from(actual), right = Buffer.from(expected)
  return left.length === right.length && timingSafeEqual(left, right)
}

export function callbackUrl(value: string): URL {
  const url = new URL(value)
  if (url.protocol !== 'https:' || url.username || url.password || url.hash)
    throw new Error('invalid_callback_url')
  return url
}

/** The signed response limit applies to the bytes received, before body decoding. */
export function collectWebhookResponse(response: IncomingMessage, maximum: number, abort: (error: Error) => void): Promise<WebhookResponse> {
  return new Promise((resolve, reject) => {
    const chunks: Buffer[] = []; let length = 0
    response.on('data', chunk => {
      length += chunk.length
      if (length > maximum) {
        const error = new Error('callback_response_too_large')
        abort(error); reject(error); return
      }
      chunks.push(Buffer.from(chunk))
    })
    response.on('end', () => resolve({ status: response.statusCode ?? 0, body: Buffer.concat(chunks).toString('utf8') }))
    response.on('error', reject)
  })
}

async function resolvePublic(hostname: string, resolverUrl: string, timeoutMs: number, signal?: AbortSignal): Promise<string[]> {
  throwIfTunnelAborted(signal)
  const host = hostname.replace(/^\[|\]$/g, '')
  if (isIP(host)) {
    if (!isPublicAddress(host)) throw new Error('callback_address_blocked')
    return [host]
  }
  const answers = await Promise.all(['A', 'AAAA'].map(async type => {
    const url = new URL(resolverUrl); url.searchParams.set('name', host); url.searchParams.set('type', type)
    const timeout = AbortSignal.timeout(timeoutMs)
    const response = await fetch(url, { headers: { accept: 'application/dns-json' }, redirect: 'error',
      signal: signal ? AbortSignal.any([signal, timeout]) : timeout })
    if (!response.ok) throw new Error('callback_dns_failed')
    const result = await response.json() as { Status: number; Answer?: Array<{ type: number; data: string }> }
    if (result.Status !== 0) throw new Error('callback_dns_failed')
    return (result.Answer ?? []).filter(answer => answer.type === 1 || answer.type === 28).map(answer => answer.data)
  }))
  const addresses = [...new Set(answers.flat())]
  if (!addresses.length || addresses.some(address => !isPublicAddress(address))) throw new Error('callback_address_blocked')
  return addresses
}

/** Pin the resolved public address in lookup; retain the original TLS hostname. Never follow redirects. */
export const postWebhook: WebhookPost = async (value, headers, body, timeoutMs, resolverUrl, beforeSend, control) => {
  if (!control || !Number.isSafeInteger(control.maxResponseBytes) || control.maxResponseBytes <= 0)
    throw new Error('callback_policy_unavailable')
  throwIfTunnelAborted(control.signal)
  const url = callbackUrl(value), addresses = await resolvePublic(url.hostname, resolverUrl, timeoutMs, control.signal)
  await beforeSend?.()
  throwIfTunnelAborted(control.signal)
  return new Promise((resolve, reject) => {
    const address = addresses[0]!
    const req = request(url, { method: 'POST', agent: false, headers,
      servername: isIP(url.hostname.replace(/^\[|\]$/g, '')) ? undefined : url.hostname,
      lookup: (_hostname, options: any, done: any) => options.all
        ? done(null, [{ address, family: isIP(address) }]) : done(null, address, isIP(address)),
    }, response => {
      void collectWebhookResponse(response, control.maxResponseBytes, error => req.destroy(error)).then(resolve, reject)
    })
    req.on('error', reject)
    const abort = () => req.destroy(new Error('tunnel_call_cancelled'))
    control.signal?.addEventListener('abort', abort, { once: true })
    const deadline = setTimeout(() => req.destroy(new Error('timeout')), timeoutMs)
    req.on('close', () => { clearTimeout(deadline); control.signal?.removeEventListener('abort', abort) })
    req.setTimeout(timeoutMs, () => req.destroy(new Error('timeout')))
    if (control.signal?.aborted) { abort(); return }
    req.end(body)
  })
}
