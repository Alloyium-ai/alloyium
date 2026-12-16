import { tunnelBootstrapSchema } from './tunnel_bootstrap.ts'
import { readTunnelSecretFile } from './tunnel_secret_file.ts'

/** Observe the existing adapter without starting a consumer or an MCP child. */
export async function checkCompanionClientHealth(bootstrapFile: string, baseUrl: string,
  pollMaxAgeMs: number, timeoutMs: number, now?: number): Promise<void> {
  for (const value of [pollMaxAgeMs, timeoutMs]) {
    if (!Number.isSafeInteger(value) || value <= 0 || value > 2_147_483_647) throw new Error('companion_health_bounds')
  }
  const url = new URL(baseUrl)
  if (url.protocol !== 'http:' || url.hostname !== '127.0.0.1' || url.username || url.password
    || url.pathname !== '/' || url.search || url.hash) throw new Error('companion_health_endpoint')
  const bootstrap = tunnelBootstrapSchema.parse(JSON.parse(await readTunnelSecretFile(bootstrapFile)))
  if (!bootstrap.capsule_file) throw new Error('companion_health_capsule')
  const capsule = JSON.parse(await readTunnelSecretFile(bootstrap.capsule_file))
  if (capsule.schema !== 'alloyium.mcp.tunnel.shim-capsule.v1' || !Number.isSafeInteger(capsule.revision)
    || capsule.revision <= 0 || !Number.isSafeInteger(capsule.valid_until_ms) || capsule.valid_until_ms <= (now ?? Date.now())
    || capsule.config?.agent_id !== bootstrap.subject || capsule.config?.tool_only !== true) {
    throw new Error('companion_health_capsule')
  }
  const response = await fetch(new URL('/health?details=true', url), { signal: AbortSignal.timeout(timeoutMs), redirect: 'error' })
  if (!response.ok) throw new Error('companion_health_not_ready')
  const health = await response.json()
  const poll = health.components?.['control-plane']
  const success = Date.parse(poll?.details?.last_success)
  const checkedAt = now ?? Date.now()
  if (health.live !== true || health.ready !== true || poll?.status !== 'ok'
    || poll?.details?.consecutive_failures !== 0 || !Number.isFinite(success)
    || capsule.valid_until_ms <= checkedAt || success > checkedAt || checkedAt - success > pollMaxAgeMs) throw new Error('companion_health_not_ready')
}

/** The profile duration grammar is ms, s, or m. Bound the result for timers. */
export function companionHealthPollAge(pollTimeout: string, guardrail: string): number {
  const duration = (text: string) => {
    const match = /^([1-9][0-9]*)(ms|s|m)$/.exec(text)
    if (!match) throw new Error('companion_health_bounds')
    return Number(match[1]) * ({ ms: 1, s: 1000, m: 60_000 }[match[2]!]!)
  }
  const age = 2 * (duration(pollTimeout) + duration(guardrail))
  if (!Number.isSafeInteger(age) || age <= 0 || age > 2_147_483_647) throw new Error('companion_health_bounds')
  return age
}
