import { readFileSync } from 'node:fs'
import { join } from 'node:path'
import { CODEX_THINKING_LEVELS } from './codex_thinking_levels.ts'

/**
 * The reasoning efforts the Codex CLI accepts. Ticket 11659 / comment 7197: `low`, `medium` and
 * `high` are valid EVERYWHERE this enum is enforced, alongside the ultra family. This is the ONE
 * accepted set — the policy parser/validator, the MCP launch-tool schema enum and
 * `CODEX_DEFAULT_MODEL_EFFORTS` all derive from it, so they cannot drift apart. The config field
 * `default_effort` is validated against this set at load.
 */
export { CODEX_THINKING_LEVELS }

/**
 * The fleet's default models are CONFIG values, not literals (#11659 acceptance 3, #11663).
 *
 * This module is the TypeScript reader of the ONE config source
 * `config/codex-model-defaults.json`; the shell callers read the same file through
 * `scripts/codex-default-model.sh`. Adding or changing a model family is a one-line edit in
 * that file. `CODEX_MODEL_DEFAULTS_FILE` points the reader at another copy (tests, or a host
 * that deploys the config elsewhere); the default resolves relative to this module so the same
 * code works in the repo, in tests and at `/app` inside the gateway image.
 *
 * The file holds one key per model meaning, and every key is REQUIRED:
 *   `default_model` / `default_effort` — the Codex fleet default, read by every Codex consumer
 *     (gateway, launcher, worker policy, fusion panel, deploy scripts).
 *   `portal_langchain_model` — the A2A portal LangChain agent. That agent is NOT a Codex worker:
 *     it runs on the OpenAI provider through `@langchain/openai` (ChatOpenAI), so it keeps its own
 *     key instead of sharing the Codex default.
 */
export const CODEX_MODEL_DEFAULTS_DEFAULT_FILE = join(import.meta.dir, '../..', 'config', 'codex-model-defaults.json')

export type CodexModelDefaults = {
  default_model: string
  default_effort: string
  portal_langchain_model: string
}

/**
 * Read one required string field of the config. A missing or blank field is a hard error naming the
 * field and the file, so a half-written config fails at load instead of silently falling back to a
 * literal that the file is supposed to replace.
 */
export function parseCodexModelDefaults(value: unknown, source: string): CodexModelDefaults {
  const raw = value && typeof value === 'object' && !Array.isArray(value) ? value as Record<string, unknown> : null
  const field = (name: keyof CodexModelDefaults): string => {
    const text = raw && typeof raw[name] === 'string' ? (raw[name] as string).trim() : ''
    if (!text) throw new Error(`codex_model_defaults_missing_${name}:${source}`)
    return text
  }
  return {
    default_model: field('default_model'),
    default_effort: field('default_effort'),
    portal_langchain_model: field('portal_langchain_model'),
  }
}

/** Pure loader so the read is injectable (same shape as loadLocalModelRoutingConfig). */
export function loadCodexModelDefaults(
  env: Record<string, string | undefined>,
  readFile: (path: string) => string,
): CodexModelDefaults {
  const path = env.CODEX_MODEL_DEFAULTS_FILE?.trim() || CODEX_MODEL_DEFAULTS_DEFAULT_FILE
  let text: string
  try { text = readFile(path) } catch { throw new Error(`codex_model_defaults_unreadable:${path}`) }
  let parsed: unknown
  try { parsed = JSON.parse(text) } catch { throw new Error(`codex_model_defaults_invalid_json:${path}`) }
  return parseCodexModelDefaults(parsed, path)
}

const CODEX_MODEL_DEFAULTS = loadCodexModelDefaults(process.env, (path) => readFileSync(path, 'utf8'))

/** Derived once, at load, from the ONE config source. Importers keep using this name. */
export const CODEX_DEFAULT_MODEL = CODEX_MODEL_DEFAULTS.default_model
/**
 * The fleet default reasoning effort, read from the config field `default_effort`. It was
 * a literal here, in compose and in the host materializer while the config field had no consumer,
 * so the field could not change anything. The value is validated against `CODEX_THINKING_LEVELS`
 * at load: a typo in the config fails loudly here instead of reaching the gateway as a bad effort.
 */
export const CODEX_DEFAULT_THINKING_LEVEL: CodexThinkingLevel = requireCodexThinkingLevel(CODEX_MODEL_DEFAULTS.default_effort, 'default_effort')
/**
 * The A2A portal LangChain agent's OWN default model. That agent is not a Codex worker —
 * it runs on the OpenAI provider through `@langchain/openai` (ChatOpenAI) and can use a different
 * model family — so it reads this dedicated key, never `default_model`. One key per meaning.
 */
export const PORTAL_LANGCHAIN_DEFAULT_MODEL = CODEX_MODEL_DEFAULTS.portal_langchain_model

/**
 * Effort set assumed for a model the catalog has no metadata for. Ticket 11659 / comment 7188: an
 * unknown model gets catalog defaults and is not refused — the Codex CLI or the provider is the
 * only authority that rejects a model. Must contain the codex default effort. Derived from the ONE
 * accepted set above rather than restated, so the two cannot drift.
 */
export const CODEX_DEFAULT_MODEL_EFFORTS = [...CODEX_THINKING_LEVELS] as const

export type CodexThinkingLevel = typeof CODEX_THINKING_LEVELS[number]

export type CodexCatalogModel = {
  model: string
  supportedEfforts: string[]
  hidden?: boolean
}

export type CodexModelCatalog = {
  source: string
  cliVersion?: string
  models: CodexCatalogModel[]
}

export type CodexUltraLimits = {
  maxThreads: number
  maxDepth: number
  jobMaxRuntimeSeconds: number
  maxTurnTimeoutMs: number
}

export const CODEX_ULTRA_DEFAULT_LIMITS: CodexUltraLimits = {
  maxThreads: 4,
  maxDepth: 1,
  jobMaxRuntimeSeconds: 900,
  maxTurnTimeoutMs: 3_600_000,
}

export const CODEX_ULTRA_MAX_FLEET_AGENTS = 4

// Effort METADATA seed. This is NOT a model-name gate: `resolveCodexPolicy` accepts any model and
// falls back to CODEX_DEFAULT_MODEL_EFFORTS for one absent here. The gateway still
// cross-checks app-server `model/list` under the runtime login.
//
// The source label is deliberately NOT `<cli>::bundled`: nobody measured this seed with
// `codex debug models --bundled`, so claiming a bundled dump would be the same unmeasured-claim
// defect this ticket removes. The seed names no CLI version: the codex-gw image installs the newest
// Codex CLI release and there is no version gate. A reported CLI version is added
// by codexCatalogFromEnvironment. The default is a pass-through config value; the CLI or the
// provider is the only authority that rejects it.
export const CODEX_MODEL_CATALOG_SOURCE_LABEL = 'advisory-effort-seed:unmeasured'

export const CODEX_TESTED_MODEL_CATALOG: CodexModelCatalog = {
  source: CODEX_MODEL_CATALOG_SOURCE_LABEL,
  models: [{
    model: CODEX_DEFAULT_MODEL,
    supportedEfforts: [...CODEX_THINKING_LEVELS],
  }],
}

export type CodexPolicySelection = {
  requested: { model: string; effort: CodexThinkingLevel }
  effective: { model: string; effort: CodexThinkingLevel }
  cli: { version?: string }
  catalog: {
    source: string
    supported_efforts: string[]
  }
  safeguards?: { ultra: CodexUltraLimits }
}

export type CodexPolicyResult =
  | { ok: true; selection: CodexPolicySelection }
  | { ok: false; error: 'bad_model' | 'bad_effort' | 'effort_not_supported'; detail: string }

export function parseCodexThinkingLevel(value: unknown): CodexThinkingLevel | null {
  return typeof value === 'string' && (CODEX_THINKING_LEVELS as readonly string[]).includes(value)
    ? value as CodexThinkingLevel
    : null
}

/**
 * A config-supplied effort, or a hard error naming the field, the value and the accepted set. Used
 * at load for `default_effort`: the config is the ONE place the fleet default effort is
 * written, so a bad value there must fail the load, not silently degrade to another level.
 */
export function requireCodexThinkingLevel(value: string, field: string): CodexThinkingLevel {
  const level = parseCodexThinkingLevel(value)
  if (!level) throw new Error(`codex_model_defaults_invalid_${field}:${value}:expected_${CODEX_THINKING_LEVELS.join('|')}`)
  return level
}

export function resolveCodexPolicy(
  input: { model?: unknown; effort?: unknown } = {},
  catalog: CodexModelCatalog = CODEX_TESTED_MODEL_CATALOG,
  ultraLimits: CodexUltraLimits = CODEX_ULTRA_DEFAULT_LIMITS,
): CodexPolicyResult {
  const model = input.model == null || input.model === '' ? CODEX_DEFAULT_MODEL : cleanModel(input.model)
  if (!model) return { ok: false, error: 'bad_model', detail: 'model must be a single-line non-empty string of at most 128 characters' }

  const effort = input.effort == null || input.effort === ''
    ? CODEX_DEFAULT_THINKING_LEVEL
    : parseCodexThinkingLevel(input.effort)
  if (!effort) {
    return { ok: false, error: 'bad_effort', detail: `effort must be one of ${CODEX_THINKING_LEVELS.join('|')}` }
  }

  const entry = catalog.models.find((candidate) => candidate.model === model)
  if (!entry) {
    // THERE IS NO MODEL-NAME GATE (ticket 11659 / comment 7188). A model the catalog does not know
    // — a new family, a provider-side id, or a local-endpoint model — gets the default effort set
    // and the request is passed through unchanged. The Codex CLI or the provider rejects it, and
    // that error text is surfaced as-is. Refusing here was the gate this change removes.
    const supportedEfforts = [...CODEX_DEFAULT_MODEL_EFFORTS]
    return {
      ok: true,
      selection: {
        requested: { model, effort },
        effective: { model, effort },
        cli: { ...(catalog.cliVersion ? { version: catalog.cliVersion } : {}) },
        catalog: { source: `${catalog.source}+default-efforts`, supported_efforts: supportedEfforts },
        ...(effort === 'ultra' ? { safeguards: { ultra: { ...ultraLimits } } } : {}),
      },
    }
  }
  if (!entry.supportedEfforts.includes(effort)) {
    return {
      ok: false,
      error: 'effort_not_supported',
      detail: `model ${model} does not advertise effort ${effort} in ${catalog.source}`,
    }
  }

  return {
    ok: true,
    selection: {
      requested: { model, effort },
      effective: { model, effort },
      cli: { ...(catalog.cliVersion ? { version: catalog.cliVersion } : {}) },
      catalog: { source: catalog.source, supported_efforts: [...entry.supportedEfforts] },
      ...(effort === 'ultra' ? { safeguards: { ultra: { ...ultraLimits } } } : {}),
    },
  }
}

export function parseCodexModelCatalog(
  value: unknown,
  opts: { source: string; cliVersion?: string } = { source: 'unknown' },
): CodexModelCatalog {
  const root = asRecord(value)
  const rawModels = Array.isArray(root?.data) ? root.data : Array.isArray(root?.models) ? root.models : null
  if (!rawModels) throw new Error('codex_catalog_missing_models')

  const models: CodexCatalogModel[] = []
  for (const raw of rawModels) {
    const model = asRecord(raw)
    if (!model) continue
    const name = firstString(model.model, model.id, model.slug)
    const rawEfforts = Array.isArray(model.supportedReasoningEfforts)
      ? model.supportedReasoningEfforts
      : Array.isArray(model.supported_reasoning_levels)
        ? model.supported_reasoning_levels
        : []
    const supportedEfforts = rawEfforts
      .map((item) => typeof item === 'string' ? item : firstString(asRecord(item)?.reasoningEffort, asRecord(item)?.effort))
      .filter((item): item is string => !!item)
    if (!name || supportedEfforts.length === 0) continue
    models.push({
      model: name,
      supportedEfforts: [...new Set(supportedEfforts)],
      ...(typeof model.hidden === 'boolean' ? { hidden: model.hidden } : {}),
    })
  }
  if (!models.length) throw new Error('codex_catalog_has_no_usable_models')
  return { source: opts.source, ...(opts.cliVersion ? { cliVersion: opts.cliVersion } : {}), models }
}

export function codexCatalogFromEnvironment(
  sourceEnv: Record<string, string | undefined>,
  fallback: CodexModelCatalog = CODEX_TESTED_MODEL_CATALOG,
): CodexModelCatalog {
  const raw = sourceEnv.CODEX_LAUNCH_MODEL_CATALOG_JSON?.trim()
  const cliVersion = sourceEnv.CODEX_CLI_VERSION?.trim() || fallback.cliVersion
  if (raw) {
    let parsed: unknown
    try { parsed = JSON.parse(raw) } catch { throw new Error('codex_catalog_invalid_json') }
    return parseCodexModelCatalog(parsed, {
      source: sourceEnv.CODEX_LAUNCH_MODEL_CATALOG_SOURCE?.trim() || 'launcher-env',
      ...(cliVersion ? { cliVersion } : {}),
    })
  }
  if (cliVersion && cliVersion !== fallback.cliVersion) {
    // NO CATALOG VERSION GATE (#11659 / comment 7188). This used to throw
    // `codex_catalog_required_for_cli_version:<v>`, which refused EVERY launch on a host whose
    // `codex --version` differed from the baked catalog version. Now that the catalog is advisory
    // effort metadata and an unknown model gets defaults, a version drift is not a reason to
    // refuse a launch: keep the declared CLI version (the worker reports it) and use the baked
    // default-effort metadata. An operator who needs exact per-model efforts still supplies
    // CODEX_LAUNCH_MODEL_CATALOG_JSON above, which is checked and used verbatim.
    return { ...fallback, cliVersion, source: `${CODEX_MODEL_CATALOG_SOURCE_LABEL}:cli-${cliVersion}` }
  }
  return cliVersion ? { ...fallback, cliVersion } : fallback
}

export function codexUltraLimitsFromEnvironment(sourceEnv: Record<string, string | undefined>): CodexUltraLimits {
  return {
    maxThreads: boundedInteger(sourceEnv.CODEX_GW_ULTRA_MAX_THREADS, 'CODEX_GW_ULTRA_MAX_THREADS', CODEX_ULTRA_DEFAULT_LIMITS.maxThreads, 6),
    maxDepth: boundedInteger(sourceEnv.CODEX_GW_ULTRA_MAX_DEPTH, 'CODEX_GW_ULTRA_MAX_DEPTH', CODEX_ULTRA_DEFAULT_LIMITS.maxDepth, 1),
    jobMaxRuntimeSeconds: boundedInteger(sourceEnv.CODEX_GW_ULTRA_JOB_MAX_RUNTIME_SECONDS, 'CODEX_GW_ULTRA_JOB_MAX_RUNTIME_SECONDS', CODEX_ULTRA_DEFAULT_LIMITS.jobMaxRuntimeSeconds, 3600),
    maxTurnTimeoutMs: boundedInteger(sourceEnv.CODEX_GW_ULTRA_MAX_TURN_TIMEOUT_MS, 'CODEX_GW_ULTRA_MAX_TURN_TIMEOUT_MS', CODEX_ULTRA_DEFAULT_LIMITS.maxTurnTimeoutMs, 3_600_000),
  }
}

export function codexUltraAppServerConfigArgs(effort: CodexThinkingLevel, limits: CodexUltraLimits): string[] {
  if (effort !== 'ultra') return []
  return [
    '-c', `agents.max_threads=${limits.maxThreads}`,
    '-c', `agents.max_depth=${limits.maxDepth}`,
    '-c', `agents.job_max_runtime_seconds=${limits.jobMaxRuntimeSeconds}`,
  ]
}

export function validateUltraTurnTimeout(effort: CodexThinkingLevel, timeoutMs: unknown, limits: CodexUltraLimits): string | null {
  if (effort !== 'ultra') return null
  if (!Number.isInteger(timeoutMs) || Number(timeoutMs) <= 0) return 'ultra requires a positive integer turn_timeout_ms'
  if (Number(timeoutMs) > limits.maxTurnTimeoutMs) return `ultra turn_timeout_ms must be <= ${limits.maxTurnTimeoutMs}`
  return null
}

export function codexPolicyMetadata(selection: CodexPolicySelection): Record<string, unknown> {
  return {
    requested_model: selection.requested.model,
    requested_effort: selection.requested.effort,
    effective_model: selection.effective.model,
    effective_effort: selection.effective.effort,
    cli_version: selection.cli.version ?? null,
    catalog_source: selection.catalog.source,
    catalog_supported_efforts: selection.catalog.supported_efforts,
    ...(selection.safeguards ? { safeguards: selection.safeguards } : {}),
  }
}

function cleanModel(value: unknown): string | null {
  if (typeof value !== 'string') return null
  const model = value.trim()
  return model && model.length <= 128 && !/[\r\n]/.test(model) ? model : null
}

function boundedInteger(value: string | undefined, name: string, fallback: number, max: number): number {
  if (value == null || value.trim() === '') return fallback
  const parsed = Number(value)
  if (!Number.isInteger(parsed) || parsed <= 0 || parsed > max) throw new Error(`${name}_must_be_integer_1_to_${max}`)
  return parsed
}

function asRecord(value: unknown): Record<string, any> | null {
  return value && typeof value === 'object' && !Array.isArray(value) ? value as Record<string, any> : null
}

function firstString(...values: unknown[]): string | undefined {
  return values.find((value): value is string => typeof value === 'string' && value.length > 0)
}
