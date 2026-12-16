// Gate enforcement for the bus-dependent test suites.
//
// The A2A safety-invariant tests (e.g. "stop one session, the others survive over the
// SHARED connection") are guarded `describe.skipIf(!available)` so they don't error in a
// dev checkout with no NATS/Redis. But in the GATE/CI job that is a trap: with no live
// bus those suites self-skip to GREEN while proving NOTHING (gate review GPT5.5-3 / §6
// condition 3). So the gate job sets A2A_TEST_REQUIRE_BUS=1, and this helper turns a
// missing bus into a HARD FAILURE instead of a silent skip.
//
// Usage (in each bus-dependent test file, right after it probes `available`):
//   import { requireBus } from './_require_bus.ts'
//   requireBus(available, 'a2a-core tests', { NATS_URL, REDIS_URL })
import { test, expect } from 'bun:test'
import { redactUrlCredentials } from '../src/fusion/fusion_client_safety.ts'

const truthy = (v: string | undefined): boolean => v === '1' || v === 'true' || v === 'yes'

/** When A2A_TEST_REQUIRE_BUS is set and the bus is unreachable, register a FAILING test
 *  (rather than letting the suite skip to green). No-op when the bus is available or the
 *  flag is unset except for a sanitized warning (dev convenience: skips are still allowed).
 *  `refusal` names a reachable bus that the suite refused (tests/_it_streams.ts); the gate
 *  fails on it the same way, so a refused shared bus never turns the gate green. */
export function requireBus(available: boolean, suite: string, urls: { NATS_URL?: string; REDIS_URL: string }, refusal?: string): void {
  if (available) return
  const services = urls.NATS_URL ? 'NATS+Redis' : 'Redis'
  const redis = `REDIS=${redactUrlCredentials(urls.REDIS_URL)}`
  const endpoints = urls.NATS_URL ? `NATS=${redactUrlCredentials(urls.NATS_URL)}, ${redis}` : redis
  const state = refusal ? `refused (${endpoints}): ${refusal}` : `unavailable (${endpoints})`
  console.warn(`[${truthy(process.env.A2A_TEST_REQUIRE_BUS) ? 'gate' : 'skip'}] ${suite}: live ${services} ${state}`)
  if (!truthy(process.env.A2A_TEST_REQUIRE_BUS)) return
  test(`[gate] live ${services} are MANDATORY (A2A_TEST_REQUIRE_BUS=1) but ${refusal ? 'refused' : 'unreachable'} — ${suite}`, () => {
    // Fail loudly with the endpoints so CI shows exactly what the gate could not reach.
    expect.unreachable(refusal
      ? `gate requires a live bus for "${suite}" but the bus was refused (${endpoints}): ${refusal}`
      : `gate requires a live bus for "${suite}" but it was unreachable ` +
        `(${endpoints}). Provision the bus for the gate, ` +
        `or unset A2A_TEST_REQUIRE_BUS to permit dev skips.`,
    )
  })
}
