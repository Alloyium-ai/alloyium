import { bindDirectRequester, CODEX_MAX_ACTIVE_CONFIG_KEY, CODEX_MAX_QUEUE_CONFIG_KEY, type RuntimeConfigResolver } from '../runtime/runtime_config_plane.ts'
import { codexWorkerCapacityLimitSchema } from './worker_runtime_config.ts'

export type Capacity = { maxActive: number; maxQueue: number }

/** An upper bound on active jobs that a gateway invariant puts over every configured value. */
export type ActiveCeiling = { maxActive: number; reason: string }

/** The named log event when a ceiling lowers the configured active limit. */
export type CapacityClampEvent = { event: 'codex_worker_capacity_clamped'; reason: string;
  configured_max_active: number; effective_max_active: number }

/**
 * 30a rule (docs/security-review-routing.md): a review gateway with a local fallback runs one job at
 * a time. The value 1 is the rule itself, not a tunable, so it is not configuration.
 */
export const REVIEW_FALLBACK_ACTIVE_CEILING: Readonly<ActiveCeiling> = Object.freeze({ maxActive: 1, reason: 'security-review-fallback' })

/** The ceiling that a loaded review policy puts on capacity; null when no local fallback is configured. */
export function reviewFallbackCeiling(policy: { fallback?: unknown } | null | undefined): ActiveCeiling | null {
  return policy?.fallback ? { ...REVIEW_FALLBACK_ACTIVE_CEILING } : null
}

/** The one function that turns a configured capacity into the effective capacity. */
export function effectiveCodexCapacity(configured: Capacity, ceiling: ActiveCeiling | null): Capacity {
  if (!ceiling || configured.maxActive <= ceiling.maxActive) return { ...configured }
  return { ...configured, maxActive: ceiling.maxActive }
}

/** Options for the capacity owner: the invariant ceiling and its once-per-value clamp log. */
export type CapacityClampOptions = {
  ceiling?: () => ActiveCeiling | null
  onClamp?: (event: CapacityClampEvent) => void
}

/**
 * Applies effectiveCodexCapacity under a live ceiling and logs the clamp once per configured value.
 * Every capacity reader of a Codex gateway (legacy signed reader, public signed settings, start
 * value) goes through one of these, so the effective value has one owner (review #831 R2-1).
 */
export class CodexCapacityClamp {
  private logged?: string

  constructor(private options: CapacityClampOptions = {}) {}

  apply(configured: Capacity): Capacity {
    const ceiling = this.options.ceiling?.() ?? null
    const effective = effectiveCodexCapacity(configured, ceiling)
    if (!ceiling || effective.maxActive === configured.maxActive) { this.logged = undefined; return effective }
    const key = `${ceiling.reason}:${configured.maxActive}:${effective.maxActive}`
    if (this.logged !== key) {
      this.logged = key
      this.options.onClamp?.({ event: 'codex_worker_capacity_clamped', reason: ceiling.reason,
        configured_max_active: configured.maxActive, effective_max_active: effective.maxActive })
    }
    return effective
  }
}

// The #548 documented default when no signed value exists: one job, one queued slot.
export const LEGACY_CODEX_CAPACITY_DEFAULT: Readonly<Capacity> = Object.freeze({ maxActive: 1, maxQueue: 1 })

/**
 * Seed capacity from the signed startup snapshot (`agent.<id>.a2a.worker.max.active`).
 * Only a gateway that booted from the signed store passes its value; any other start
 * keeps the documented default, so an env file cannot supply capacity.
 */
export function legacyCodexCapacityDefaults(signedStartupMaxActive: string | undefined): Capacity {
  if (signedStartupMaxActive === undefined) return { ...LEGACY_CODEX_CAPACITY_DEFAULT }
  const maxActive = codexWorkerCapacityLimitSchema.safeParse(/^\d+$/.test(signedStartupMaxActive) ? Number(signedStartupMaxActive) : Number.NaN)
  if (!maxActive.success) throw new Error('codex_startup_invalid:A2A_WORKER_MAX_ACTIVE')
  return { ...LEGACY_CODEX_CAPACITY_DEFAULT, maxActive: maxActive.data }
}

/**
 * Legacy gateways use the same authenticated projection consumer as budget admission.
 * Precedence per field: a valid signed hot value (`codex-gateway.max_active` /
 * `codex-gateway.max_queue`) wins; when that entry is absent, the startup default applies.
 * An unavailable or stale projection keeps the last good value.
 */
export class LegacyCodexWorkerCapacity {
  private good: Capacity
  private pending?: Promise<Capacity>

  constructor(private resolver: () => RuntimeConfigResolver | null, private agentId: string,
    private warn: (reason: string) => void, private defaults: Capacity = LEGACY_CODEX_CAPACITY_DEFAULT) {
    this.good = { ...defaults }
  }

  /** The configured capacity. The channel applies the gateway's capacity owner (CodexCapacityClamp) to it. */
  read(): Promise<Capacity> {
    if (this.pending) return this.pending
    this.pending = this.refresh().finally(() => { this.pending = undefined })
    return this.pending
  }

  private async refresh(): Promise<Capacity> {
    try {
      const resolver = this.resolver()
      if (!resolver) throw new Error('consumer-unavailable')
      const requester = bindDirectRequester(this.agentId)
      const active = await resolver.config({ requester, key: CODEX_MAX_ACTIVE_CONFIG_KEY })
      const queue = await resolver.config({ requester, key: CODEX_MAX_QUEUE_CONFIG_KEY })
      if (active.effective_revision !== queue.effective_revision) throw new Error('projection-changed-during-read')
      const next = { ...this.good }
      for (const [field, result] of [['maxActive', active], ['maxQueue', queue]] as const) {
        if (result.source !== 'redis' || result.stale || result.fallback || result.migration_mode !== 'store') {
          this.warn(`${result.key}:projection-unavailable-or-stale`)
          continue
        }
        const value = codexWorkerCapacityLimitSchema.safeParse(result.found ? result.value : this.defaults[field])
        if (!value.success) { this.warn(`${result.key}:invalid-capacity`); continue }
        next[field] = value.data
      }
      this.good = next
    } catch {
      this.warn('codex-worker-capacity:projection-read-failed')
    }
    return { ...this.good }
  }
}
