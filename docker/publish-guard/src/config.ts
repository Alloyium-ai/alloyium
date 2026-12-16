// Ticket 13448: every operational value of the guard comes from rules/guard.json. The rules ship
// inside the guard image, so one image digest pins binary, rules and orchestration together.
import { readFileSync } from 'node:fs'
import { join } from 'node:path'
import { fileURLToPath } from 'node:url'

/** Schema id of rules/guard.json: a format identifier, not a tunable. */
const SCHEMA = 'alloyium.publish-guard.guard.v1'
/** Bounds per limit: schema invariants that stop a typo from disabling a check. */
const LIMIT_BOUNDS = {
  max_commits: [1, 100_000],
  git_output_bytes: [1_048_576, 1_073_741_824],
  git_timeout_ms: [1_000, 3_600_000],
} as const
const PATTERN_SHAPE = /^[A-Za-z0-9._/*-]+$/
const PREFIX_SHAPE = /^refs\/[A-Za-z0-9._/-]+\/$/
const SEMVER = /^\d+\.\d+\.\d+$/

export type Limits = { [K in keyof typeof LIMIT_BOUNDS]: number }
export type GuardConfig = { limits: Limits; ancestry: { remote_ref_prefix: string; protected_branch_patterns: string[] } }

/** A configuration or environment fault. The CLI maps it to exit 2. */
export class ConfigError extends Error {}

/** Directory that holds src/, rules/, fixtures/ and VERSION. */
export function guardHome(env: Record<string, string | undefined>): string {
  return env.PUBLISH_GUARD_HOME ?? fileURLToPath(new URL('..', import.meta.url))
}

function bounded(raw: Record<string, unknown>, key: keyof Limits): number {
  const value = raw[key]
  const [low, high] = LIMIT_BOUNDS[key]
  if (!Number.isInteger(value) || (value as number) < low || (value as number) > high) {
    throw new ConfigError(`limits.${key} must be an integer in [${low}, ${high}]`)
  }
  return value as number
}

/** Validate a parsed guard.json document; throws ConfigError on any unknown or out-of-bounds value. */
export function parseGuardConfig(raw: unknown): GuardConfig {
  const doc = (raw ?? {}) as Record<string, any>
  if (doc.schema !== SCHEMA) throw new ConfigError(`guard.json schema must be ${SCHEMA}`)
  const limits = doc.limits ?? {}
  const { remote_ref_prefix: prefix, protected_branch_patterns: globs } = doc.ancestry ?? {}
  if (typeof prefix !== 'string' || !PREFIX_SHAPE.test(prefix)) throw new ConfigError('ancestry.remote_ref_prefix must be refs/<path>/')
  if (!Array.isArray(globs) || globs.length === 0 || !globs.every(g => typeof g === 'string' && PATTERN_SHAPE.test(g))) {
    throw new ConfigError('ancestry.protected_branch_patterns must be a non-empty list of branch globs')
  }
  const keys = Object.keys(LIMIT_BOUNDS) as (keyof Limits)[]
  const bounds = Object.fromEntries(keys.map(key => [key, bounded(limits, key)])) as Limits
  return { limits: bounds, ancestry: { remote_ref_prefix: prefix, protected_branch_patterns: globs } }
}

/** Read and validate `<home>/rules/guard.json` on every run. */
export function loadGuardConfig(home: string): GuardConfig {
  let raw: unknown
  try {
    raw = JSON.parse(readFileSync(join(home, 'rules', 'guard.json'), 'utf8'))
  } catch (error) {
    throw new ConfigError(`cannot read rules/guard.json: ${(error as Error).message}`)
  }
  return parseGuardConfig(raw)
}

/** The guard semver from `<home>/VERSION`. */
export function readVersion(home: string): string {
  const version = readFileSync(join(home, 'VERSION'), 'utf8').trim()
  if (!SEMVER.test(version)) throw new ConfigError('VERSION must be a semantic version')
  return version
}
