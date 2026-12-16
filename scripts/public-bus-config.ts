import { readFileSync } from 'node:fs'
import { z } from 'zod'

/** Validate bootstrap endpoints before a public test creates any client. */
export function publicBusEndpoint(value: string | undefined, protocol: 'nats:' | 'redis:'): string {
  if (!value) throw new Error(`Public bus test requires an explicit ${protocol} bootstrap URL`)
  const endpoint = new URL(value)
  // These exact service aliases and loopback literals belong to the test
  // fixture, not a fleet. Exact matching prevents DNS suffix bypasses.
  const service = protocol === 'nats:' ? 'nats' : 'redis'
  if (endpoint.protocol !== protocol
    || ![service, '127.0.0.1', '[::1]'].includes(endpoint.hostname)
    || endpoint.username || endpoint.password
    || !endpoint.port || endpoint.search || endpoint.hash
    || (endpoint.pathname && endpoint.pathname !== '/')) {
    throw new Error('Public bus endpoint must name an isolated fixture service or loopback with an explicit port')
  }
  return endpoint.href
}

/** Only dedicated bootstrap connections opt into the throwaway fixture. */
export function publicBusConfigured(env: NodeJS.ProcessEnv): boolean {
  return env.PUBLIC_BUS_NATS_URL !== undefined || env.PUBLIC_BUS_REDIS_URL !== undefined
}

// Test resource identity is invariant; these settings never configure a deployed peer.
const fixtureConfigUrl = new URL('../tests/fixtures/public-bus.json', import.meta.url)
// JavaScript timers represent milliseconds as signed 32-bit integers.
const duration = z.number().int().positive().max(2 ** 31 - 1)
// Negative controls must never resolve a fleet service alias, even when the
// enclosing test process shares a network with a reachable bus.
const unavailableEndpoint = (protocol: 'nats:' | 'redis:') => z.string().refine(value => {
  try {
    const endpoint = new URL(publicBusEndpoint(value, protocol))
    return ['127.0.0.1', '[::1]'].includes(endpoint.hostname)
  } catch { return false }
}, 'Unavailable fixture endpoints must use literal loopback')
const fixtureSchema = z.object({
  unavailableNatsUrl: unavailableEndpoint('nats:'),
  unavailableRedisUrl: unavailableEndpoint('redis:'),
  connectTimeoutMs: duration,
  deliveryTimeoutMs: duration,
  pollIntervalMs: duration,
  testTimeoutMs: duration,
  probeTimeoutMs: duration,
}).strict().refine(value => value.connectTimeoutMs < value.probeTimeoutMs
  && value.probeTimeoutMs < value.testTimeoutMs
  && value.pollIntervalMs < value.deliveryTimeoutMs
  && value.deliveryTimeoutMs < value.testTimeoutMs, 'Fixture deadlines must be ordered')

/** Re-read and validate test configuration on every setup, without cached tunables. */
export function publicBusFixtureConfig(value?: unknown): z.infer<typeof fixtureSchema> {
  return fixtureSchema.parse(value === undefined ? JSON.parse(readFileSync(fixtureConfigUrl, 'utf8')) : value)
}

/** Bound fixture operations and release the timer after success or failure. */
export async function publicBusDeadline<T>(operation: Promise<T>, timeoutMs: number): Promise<T> {
  duration.parse(timeoutMs)
  let timer: ReturnType<typeof setTimeout> | undefined
  try {
    return await Promise.race([operation, new Promise<never>((_, reject) => {
      timer = setTimeout(() => reject(new Error('Public bus fixture deadline exceeded')), timeoutMs)
    })])
  } finally {
    clearTimeout(timer)
  }
}
