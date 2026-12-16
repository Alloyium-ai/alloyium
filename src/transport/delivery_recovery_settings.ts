// Settings for the operator delivery recovery command (scripts/recover-worker-delivery.ts).
// All values come from the protected bootstrap file. Each numeric setting has validated
// bounds and a safe default; a set but invalid value is refused, never clamped.

export type RecoverySettingsEnv = Record<string, string | undefined>

/** One authorized recovery target: the worker, its terminal requester and its service unit. */
export type RecoveryTarget = { agent_id: string; requester: string; service_unit: string }

/** Transport limits and polling for one recovery run. */
export type RecoveryLimits = { envelopeCap: number; previewMaxBytes: number; receiptPollMs: number }

/** Deadlines and retries for one recovery run. */
export type RecoveryTiming = {
  deadlineMs: number; hardStopMarginMs: number; inactiveCheckTimeoutMs: number
  publishAttempts: number; publishRetryDelayMs: number
}

// Schema name of the registry document: a protocol invariant.
export const RECOVERY_REGISTRY_SCHEMA = 'alloyium.delivery-recovery.registry.v1'

type IntegerSetting = { key: string; fallback: number; min: number; max: number }

/** Bounds and defaults of each numeric setting. */
export const RECOVERY_SETTINGS = Object.freeze({
  // The configured A2A send limit. The recovery envelope must fit one A2A send.
  envelopeCap: { key: 'A2A_MAX_SEND_BYTES', fallback: 8192, min: 1024, max: 1024 * 1024 },
  previewMaxBytes: { key: 'A2A_RECOVERY_PREVIEW_MAX_BYTES', fallback: 1024, min: 0, max: 64 * 1024 },
  receiptPollMs: { key: 'A2A_RECOVERY_RECEIPT_POLL_MS', fallback: 500, min: 50, max: 10000 },
  deadlineMs: { key: 'A2A_RECOVERY_DEADLINE_MS', fallback: 45000, min: 1000, max: 120000 },
  hardStopMarginMs: { key: 'A2A_RECOVERY_HARD_STOP_MARGIN_MS', fallback: 10000, min: 1000, max: 60000 },
  inactiveCheckTimeoutMs: { key: 'A2A_RECOVERY_INACTIVE_CHECK_TIMEOUT_MS', fallback: 3000, min: 100, max: 30000 },
  publishAttempts: { key: 'A2A_RECOVERY_PUBLISH_ATTEMPTS', fallback: 3, min: 1, max: 10 },
  publishRetryDelayMs: { key: 'A2A_RECOVERY_PUBLISH_RETRY_MS', fallback: 500, min: 0, max: 10000 },
} satisfies Record<string, IntegerSetting>)

function integerSetting(env: RecoverySettingsEnv, setting: IntegerSetting, override?: string): number {
  const raw = override ?? env[setting.key]
  if (raw === undefined || raw === '') return setting.fallback
  const value = /^(?:0|[1-9][0-9]*)$/.test(raw) ? Number(raw) : Number.NaN
  if (!Number.isSafeInteger(value) || value < setting.min || value > setting.max) throw new Error('recovery_setting_invalid')
  return value
}

/** Read the transport limits. The preview must leave room for the envelope metadata. */
export function recoveryLimits(env: RecoverySettingsEnv): RecoveryLimits {
  const limits = {
    envelopeCap: integerSetting(env, RECOVERY_SETTINGS.envelopeCap),
    previewMaxBytes: integerSetting(env, RECOVERY_SETTINGS.previewMaxBytes),
    receiptPollMs: integerSetting(env, RECOVERY_SETTINGS.receiptPollMs),
  }
  if (limits.previewMaxBytes >= limits.envelopeCap) throw new Error('recovery_setting_invalid')
  return limits
}

/** Read the deadlines. `deadlineOverride` is the operator's --deadline-ms value, if any. */
export function recoveryTiming(env: RecoverySettingsEnv, deadlineOverride?: string): RecoveryTiming {
  return {
    deadlineMs: integerSetting(env, RECOVERY_SETTINGS.deadlineMs, deadlineOverride),
    hardStopMarginMs: integerSetting(env, RECOVERY_SETTINGS.hardStopMarginMs),
    inactiveCheckTimeoutMs: integerSetting(env, RECOVERY_SETTINGS.inactiveCheckTimeoutMs),
    publishAttempts: integerSetting(env, RECOVERY_SETTINGS.publishAttempts),
    publishRetryDelayMs: integerSetting(env, RECOVERY_SETTINGS.publishRetryDelayMs),
  }
}

const AGENT_ID = /^[a-z0-9][a-z0-9._-]{0,127}$/
const SERVICE_UNIT = /^[A-Za-z0-9][A-Za-z0-9@._:-]{0,190}\.service$/

/** Validate the registry document: unique, well-formed targets and their service units. */
export function parseRecoveryRegistry(value: unknown): RecoveryTarget[] {
  const document = value as { schema?: unknown; targets?: unknown }
  if (!document || typeof document !== 'object' || document.schema !== RECOVERY_REGISTRY_SCHEMA || !Array.isArray(document.targets)
    || document.targets.length < 1 || document.targets.length > 256) throw new Error('recovery_registry_invalid')
  const seen = new Set<string>()
  return document.targets.map((entry: unknown) => {
    const target = entry as Partial<RecoveryTarget>
    if (!target || typeof target !== 'object' || Object.keys(target).sort().join(',') !== 'agent_id,requester,service_unit'
      || typeof target.agent_id !== 'string' || !AGENT_ID.test(target.agent_id)
      || typeof target.requester !== 'string' || !AGENT_ID.test(target.requester)
      || typeof target.service_unit !== 'string' || !SERVICE_UNIT.test(target.service_unit)
      || seen.has(target.agent_id)) throw new Error('recovery_registry_invalid')
    seen.add(target.agent_id)
    return { agent_id: target.agent_id, requester: target.requester, service_unit: target.service_unit }
  })
}

/**
 * Select the registry record for a recovery. The manifest's worker and requester and the
 * bootstrap identity must all match the same record exactly.
 */
export function selectRecoveryTarget(targets: readonly RecoveryTarget[], refs: { agent_id: string; requester: string }, bootstrapAgentId: string | undefined): RecoveryTarget {
  const target = targets.find(entry => entry.agent_id === refs.agent_id)
  if (!target || target.requester !== refs.requester || bootstrapAgentId !== target.agent_id) throw new Error('recovery_target_invalid')
  return target
}

/** The portal endpoint comes from the protected bootstrap file, never from a command flag. */
export function recoveryPortalUrl(env: RecoverySettingsEnv): URL {
  let portal: URL
  try { portal = new URL(env.ALLOYIUM_PORTAL_URL ?? '') } catch { throw new Error('recovery_portal_endpoint_invalid') }
  if (!['http:', 'https:'].includes(portal.protocol) || !portal.hostname || portal.username || portal.password
    || portal.pathname !== '/' || portal.search || portal.hash) throw new Error('recovery_portal_endpoint_invalid')
  return portal
}
