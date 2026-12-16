// Deployment topology uses the existing signed DB -> Redis runtime-config plane.
// The keys below are configuration schema invariants, not deployment values.
import { z } from 'zod'
import { bindDirectRequester, type RuntimeConfigResolver } from '../runtime/runtime_config_plane.ts'
import { parseHostAliases, type NormalizeOpts } from '../portal/a2a_portal_hosts.ts'
import { OneShotQueueError, readableOneShotCapacity, type OneShotQueueCapacity } from '../portal/a2a_portal_queue.ts'

export const FLEET_HOST_IDENTITY_KEY = 'portal.host_identity'
export const FLEET_QUEUE_CAPACITY_KEY = 'portal.oneshot_capacity'
export const FUSION_INGRESS_REQUESTERS_KEY = 'fusion.ingress_requesters'

// Transport identity grammar and JavaScript's exact-integer range are invariants.
const agentId = z.string().regex(/^[a-z0-9-]{1,64}$/)
const name = z.string().regex(/^[a-z0-9][a-z0-9._-]*$/).refine(value => !['unknown', '__proto__', 'constructor', 'prototype'].includes(value))
const integer = z.number().int().nonnegative().max(Number.MAX_SAFE_INTEGER)
const hostRule = z.discriminatedUnion('kind', [
  z.object({ kind: z.literal('component'), pattern: agentId, host: name }).strict(),
  z.object({ kind: z.literal('glob'), pattern: z.string().regex(/^[a-z0-9*.-]+$/), host: name }).strict(),
  z.object({ kind: z.literal('hex-suffix'), pattern: agentId, host: name, min_suffix_length: integer.positive().max(64) }).strict(),
])
const hostIdentity = z.object({
  known_hosts: z.array(name),
  // Retains the A2A_PORTAL_HOST_ALIASES raw=canonical syntax, including overrides.
  host_aliases: z.string(),
  agent_host_rules: z.array(hostRule),
  container_host_fallback: name.optional(),
}).strict().superRefine((value, ctx) => {
  const known = new Set(value.known_hosts)
  if (known.size !== value.known_hosts.length) ctx.addIssue({ code: 'custom', message: 'duplicate logical host' })
  for (const host of [...value.agent_host_rules.map(rule => rule.host), ...(value.container_host_fallback ? [value.container_host_fallback] : [])]) {
    if (!known.has(host)) ctx.addIssue({ code: 'custom', message: 'host target is not registered' })
  }
  for (const pair of value.host_aliases.split(/[,\s]+/).filter(Boolean)) {
    const parts = pair.split('=')
    if (parts.length !== 2 || !parts[0] || !known.has(parts[1].toLowerCase())) {
      ctx.addIssue({ code: 'custom', message: 'invalid host alias' })
    }
  }
})
const queueCapacity = z.object({
  max_slots_per_alias: integer,
  total_slot_budget: integer,
  max_aliases: integer,
  slot_read_chunk_size: integer.positive(),
  capacities: z.preprocess(value => {
    if (value && typeof value === 'object' && !Array.isArray(value)) {
      // Zod's record parser can discard __proto__. Validate every original own
      // key/value before parsing so a malformed signed map never partially wins.
      for (const [key, capacity] of Object.entries(value)) {
        name.parse(key)
        integer.parse(capacity)
      }
    }
    return value
  }, z.record(name, integer)),
}).strict()
const ingressRequesters = z.array(agentId).refine(ids => new Set(ids).size === ids.length, 'duplicate ingress requester')

/** Validate a whole host identity entry; invalid partial maps never take effect. */
export function validateFleetHostIdentity(value: unknown): NormalizeOpts {
  const parsed = hostIdentity.parse(value)
  return {
    knownHosts: parsed.known_hosts,
    aliases: parseHostAliases(parsed.host_aliases, parsed.known_hosts),
    agentHostRules: parsed.agent_host_rules,
    containerHostFallback: parsed.container_host_fallback,
  }
}

/** Validate whole capacities against their live deployment read budgets. */
export function validateFleetQueueCapacity(value: unknown): Record<string, number> {
  return validateFleetQueueConfiguration(value).capacities
}

/** Return capacity and read budgets from one validated signed revision. */
export function validateFleetQueueConfiguration(value: unknown): OneShotQueueCapacity {
  let parsed: OneShotQueueCapacity
  try { parsed = queueCapacity.parse(value) } catch {
    throw new OneShotQueueError('capacity_unreadable', 'queue capacity configuration is invalid')
  }
  readableOneShotCapacity(parsed.capacities, parsed)
  return parsed
}

/** Fusion grants are exact verified transport identities, never wildcard patterns. */
export function validateFusionIngressRequesters(value: unknown): string[] {
  return ingressRequesters.parse(value)
}

async function readEntry<T>(resolver: RuntimeConfigResolver | null, consumerId: string, key: string, validate: (value: unknown) => T, empty: T, purpose: 'authorization' | 'configuration' = 'configuration'): Promise<T> {
  if (!resolver) return empty
  try {
    // No legacy/environment fallback or migration surface: configuration is store-owned.
    // Resolver observations include revision and entry id; DB revisions retain actor,
    // reason, provenance and rollback. The trusted provider enforces freshness/signatures.
    const result = await resolver.config({ requester: bindDirectRequester(consumerId), key, purpose })
    return result.found ? validate(result.value) : empty
  } catch (error) {
    console.error(JSON.stringify({ event: 'fleet_config_invalid', key, consumer_id: consumerId }))
    // Preserve the named read refusal for the Queue endpoint instead of hiding
    // an unreadable signed capacity behind an apparently empty fleet.
    if (error instanceof OneShotQueueError && error.code === 'capacity_unreadable') throw error
    return empty
  }
}

/** Resolve on every presence read so revisions and rollback need no restart. */
export function readFleetHostIdentity(resolver: RuntimeConfigResolver | null, consumerId: string): Promise<NormalizeOpts> {
  return readEntry(resolver, consumerId, FLEET_HOST_IDENTITY_KEY, validateFleetHostIdentity, {})
}

/** Resolve before summary caching; capacity changes select a different cache entry. */
export function readFleetQueueCapacity(resolver: RuntimeConfigResolver | null, consumerId: string): Promise<OneShotQueueCapacity | null> {
  return readEntry<OneShotQueueCapacity | null>(resolver, consumerId, FLEET_QUEUE_CAPACITY_KEY, validateFleetQueueConfiguration, null)
}

/** Resolve before each fusion admission without changing in-flight jobs. */
export function readFusionIngressRequesters(resolver: RuntimeConfigResolver | null, consumerId: string): Promise<string[]> {
  return readEntry(resolver, consumerId, FUSION_INGRESS_REQUESTERS_KEY, validateFusionIngressRequesters, [], 'authorization')
}
