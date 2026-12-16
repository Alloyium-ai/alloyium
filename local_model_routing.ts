// Routes codex workers at LAN-local OpenAI-compatible inference endpoints instead of OpenAI.
//
// WHY: the fleet's OpenAI credits are exhausted, so every launched codex worker had no usable
// model. Before this module nothing in this repo configured an OpenAI endpoint at all — the
// Codex CLI simply used its built-in `openai` provider, because the host dotfile directory the
// launcher bind-mounts into every worker (`CODEX_HOST_HOME` -> /home/bun/.codex) carries a
// config.toml with NO `[model_providers]` table. That made the endpoint un-reviewable and
// un-deployable: it lived in an unversioned host directory, not in committed config.
//
// This module makes the endpoint a committed, ordered preference list. It is pure — all I/O is
// injected — so the selection logic is testable without a network.
//
// ROUTING IS PER MODEL (ticket 11659, operator scope change in comment 7188). ONE resolution rule
// applies to every path (review 3735 / comment 14998): a request that names no model is resolved to
// the ONE Codex default in config/codex-model-defaults.json FIRST, and routing then decides on the
// RESOLVED model. So `default_model = qwen3.8-27b` routes locally here, exactly as an explicit
// request for qwen3.8-27b does; `default_model = gpt-6-sol` matches no endpoint and is passed
// through unchanged to the Codex CLI's built-in `openai` provider with the host Codex login,
// exactly as before #200. This routing config must never supply a fallback model of its own. (A
// `defaultModel` key here used to do exactly that, which made an unset CODEX_GW_MODEL run qwen
// regardless of the Codex default — ticket 11659 review finding.) Nothing is rewritten, and there
// is no model-name gate: the Codex CLI or the provider is the only authority that rejects a model.
//
// Two hard rules are encoded here and covered by tests:
//   1. A requested LOCAL model whose endpoints are all unreachable makes selection THROW. It never
//      degrades to the bundled OpenAI provider for that model.
//   2. A configured endpoint whose base URL points at a hosted OpenAI-family host is rejected at
//      parse time, so "local routing" can never be quietly pointed back at the thing it replaces.

import { CODEX_DEFAULT_MODEL, CODEX_DEFAULT_THINKING_LEVEL } from './codex_model_policy.ts'

export const LOCAL_MODEL_ROUTING_DEFAULT_FILE = '/app/config/local-model-routing.json'
export const LOCAL_MODEL_ROUTING_DEFAULT_PROBE_TIMEOUT_MS = 4_000

/** Codex CLI 0.144.0 removed `wire_api = "chat"`; `responses` is the only accepted value. */
export const LOCAL_MODEL_SUPPORTED_WIRE_APIS = ['responses'] as const
export type LocalModelWireApi = typeof LOCAL_MODEL_SUPPORTED_WIRE_APIS[number]

/**
 * Hosts that mean "this is not a local endpoint". Matched on the URL host, suffix-wise, so
 * `api.openai.com` and `chatgpt.com` are both caught but a LAN name like `openai.example` is not.
 */
export const HOSTED_MODEL_HOST_SUFFIXES = [
  'openai.com',
  'chatgpt.com',
  'openai.azure.com',
  'anthropic.com',
] as const

export type LocalModelEndpoint = {
  /** Codex `model_providers.<id>` slug. Restricted to TOML bare-key characters. */
  id: string
  label: string
  /** Full OpenAI-compatible base, including the `/v1` suffix. */
  baseUrl: string
  /** The model id this endpoint actually serves, as returned by GET /v1/models. */
  model: string
  wireApi: LocalModelWireApi
  /** Secret environment variable used for gateway authentication. */
  apiKeyEnv?: string
  /** Reasoning efforts advertised to the codex model policy for this endpoint. */
  efforts: string[]
}

export type LocalModelRoutingConfig = {
  enabled: boolean
  probeTimeoutMs: number
  /** Preference order: index 0 is primary, each later entry is the next fallback. */
  endpoints: LocalModelEndpoint[]
  source: string
}

/** Effort set assumed when an endpoint does not name one. Must contain the codex default effort. */
export const DEFAULT_LOCAL_MODEL_EFFORTS = ['low', 'medium', 'high', CODEX_DEFAULT_THINKING_LEVEL] as const

export type LocalModelProbeResult = { ok: true } | { ok: false; detail: string }
export type LocalModelProbe = (endpoint: LocalModelEndpoint, timeoutMs: number) => Promise<LocalModelProbeResult>

export type LocalModelAttempt = { id: string; label: string; baseUrl: string; ok: boolean; detail?: string }
export type LocalModelSelection = { endpoint: LocalModelEndpoint; attempts: LocalModelAttempt[] }

const ID_RE = /^[A-Za-z0-9_]{1,48}$/
const MODEL_RE = /^[A-Za-z0-9._:-]{1,128}$/

function asRecord(value: unknown): Record<string, unknown> | null {
  return value && typeof value === 'object' && !Array.isArray(value) ? value as Record<string, unknown> : null
}

function requireString(value: unknown, field: string): string {
  if (typeof value !== 'string' || !value.trim()) throw new Error(`local_model_routing_bad_${field}`)
  return value.trim()
}

/**
 * Reject anything that is not a plain http(s) URL, and anything pointing at a hosted
 * OpenAI-family host. Returns the normalized base URL with any trailing slash removed.
 */
export function assertLocalBaseUrl(raw: string): string {
  let url: URL
  try {
    url = new URL(raw)
  } catch {
    throw new Error(`local_model_routing_bad_base_url:${raw}`)
  }
  if (url.protocol !== 'http:' && url.protocol !== 'https:') {
    throw new Error(`local_model_routing_bad_base_url_scheme:${url.protocol.replace(':', '')}`)
  }
  const host = url.hostname.toLowerCase()
  for (const suffix of HOSTED_MODEL_HOST_SUFFIXES) {
    if (host === suffix || host.endsWith(`.${suffix}`)) {
      throw new Error(`local_model_routing_hosted_endpoint_rejected:${host}`)
    }
  }
  return `${url.origin}${url.pathname.replace(/\/+$/, '')}`
}

export function parseLocalModelEndpoint(value: unknown, index: number): LocalModelEndpoint {
  const raw = asRecord(value)
  if (!raw) throw new Error(`local_model_routing_bad_endpoint:${index}`)

  const id = requireString(raw.id, `endpoint_id:${index}`)
  if (!ID_RE.test(id)) throw new Error(`local_model_routing_bad_endpoint_id:${id}`)

  const model = requireString(raw.model, `endpoint_model:${index}`)
  if (!MODEL_RE.test(model)) throw new Error(`local_model_routing_bad_endpoint_model:${model}`)

  const wireApiRaw = raw.wireApi === undefined ? 'responses' : requireString(raw.wireApi, `endpoint_wire_api:${index}`)
  if (!(LOCAL_MODEL_SUPPORTED_WIRE_APIS as readonly string[]).includes(wireApiRaw)) {
    // Codex 0.144.0 fails to even load a config.toml carrying wire_api="chat"; catching it here
    // turns that into a named config error instead of a container that will not start.
    throw new Error(`local_model_routing_unsupported_wire_api:${wireApiRaw}`)
  }

  const effortsRaw = raw.efforts === undefined ? DEFAULT_LOCAL_MODEL_EFFORTS : raw.efforts
  if (!Array.isArray(effortsRaw) || effortsRaw.length === 0) throw new Error(`local_model_routing_bad_endpoint_efforts:${id}`)
  const efforts = effortsRaw.map((e, i) => requireString(e, `endpoint_effort:${index}:${i}`))
  // A launch that names no effort gets CODEX_DEFAULT_THINKING_LEVEL, and the codex model policy
  // rejects a model that does not advertise the effort asked of it. An endpoint missing the
  // default would therefore fail EVERY default launch — caught here, at config parse, rather than
  // once per launch request.
  if (!efforts.includes(CODEX_DEFAULT_THINKING_LEVEL)) {
    throw new Error(`local_model_routing_endpoint_missing_default_effort:${id}:${CODEX_DEFAULT_THINKING_LEVEL}`)
  }

  const apiKeyEnv = raw.apiKeyEnv === undefined ? undefined : requireString(raw.apiKeyEnv, `endpoint_api_key_env:${index}`)
  if (apiKeyEnv !== undefined && !/^[A-Z_][A-Z0-9_]*$/.test(apiKeyEnv)) {
    throw new Error('local_model_routing_bad_api_key_env')
  }

  return {
    ...(apiKeyEnv ? { apiKeyEnv } : {}),
    id,
    label: requireString(raw.label ?? id, `endpoint_label:${index}`),
    baseUrl: assertLocalBaseUrl(requireString(raw.baseUrl, `endpoint_base_url:${index}`)),
    model,
    wireApi: wireApiRaw as LocalModelWireApi,
    efforts,
  }
}

export function parseLocalModelRoutingConfig(value: unknown, source: string): LocalModelRoutingConfig {
  const raw = asRecord(value)
  if (!raw) throw new Error('local_model_routing_bad_document')

  const endpointsRaw = raw.endpoints
  if (!Array.isArray(endpointsRaw) || endpointsRaw.length === 0) throw new Error('local_model_routing_no_endpoints')
  const endpoints = endpointsRaw.map(parseLocalModelEndpoint)

  // A configured gateway binds every route to the same origin and API path.
  if (raw.gatewayBaseUrl !== undefined) {
    const gateway = assertLocalBaseUrl(requireString(raw.gatewayBaseUrl, 'gateway_base_url'))
    for (const endpoint of endpoints) {
      if (endpoint.baseUrl !== gateway) throw new Error(`local_model_routing_gateway_required:${endpoint.id}`)
    }
  }

  const seen = new Set<string>()
  for (const endpoint of endpoints) {
    if (seen.has(endpoint.id)) throw new Error(`local_model_routing_duplicate_endpoint_id:${endpoint.id}`)
    seen.add(endpoint.id)
  }

  const probeTimeoutRaw = raw.probeTimeoutMs
  let probeTimeoutMs = LOCAL_MODEL_ROUTING_DEFAULT_PROBE_TIMEOUT_MS
  if (probeTimeoutRaw !== undefined) {
    if (!Number.isInteger(probeTimeoutRaw) || Number(probeTimeoutRaw) <= 0 || Number(probeTimeoutRaw) > 60_000) {
      throw new Error('local_model_routing_bad_probe_timeout')
    }
    probeTimeoutMs = Number(probeTimeoutRaw)
  }

  if (raw.enabled !== undefined && typeof raw.enabled !== 'boolean') throw new Error('local_model_routing_bad_enabled')

  return { enabled: raw.enabled !== false, probeTimeoutMs, endpoints, source }
}

/** True when the deployment asked for local routing. Absent/0/false => OpenAI-as-before. */
export function localModelRoutingRequested(env: Record<string, string | undefined>): boolean {
  const raw = env.A2A_LOCAL_MODEL_ROUTING_ENABLED?.trim().toLowerCase()
  return raw === '1' || raw === 'true' || raw === 'yes'
}

/**
 * Load the committed routing config. Returns null when routing was not requested; THROWS when it
 * was requested but the config is missing or malformed — a deployment that asked for local
 * routing must never silently run on the bundled OpenAI provider instead.
 */
export function loadLocalModelRoutingConfig(
  env: Record<string, string | undefined>,
  readFile: (path: string) => string,
): LocalModelRoutingConfig | null {
  if (!localModelRoutingRequested(env)) return null

  const inline = env.A2A_LOCAL_MODEL_ROUTING_JSON?.trim()
  if (inline) {
    let parsed: unknown
    try { parsed = JSON.parse(inline) } catch { throw new Error('local_model_routing_invalid_json:A2A_LOCAL_MODEL_ROUTING_JSON') }
    const config = parseLocalModelRoutingConfig(parsed, 'env:A2A_LOCAL_MODEL_ROUTING_JSON')
    return config.enabled ? config : null
  }

  const path = env.A2A_LOCAL_MODEL_ROUTING_FILE?.trim() || LOCAL_MODEL_ROUTING_DEFAULT_FILE
  let text: string
  try { text = readFile(path) } catch { throw new Error(`local_model_routing_config_unreadable:${path}`) }
  let parsed: unknown
  try { parsed = JSON.parse(text) } catch { throw new Error(`local_model_routing_invalid_json:${path}`) }
  const config = parseLocalModelRoutingConfig(parsed, `file:${path}`)
  // `"enabled": false` in the committed file is a kill switch that needs no env change.
  return config.enabled ? config : null
}

/** Resolve the dispatcher default from its routing source. Explicit empty disables the default. */
export function resolveDispatcherModel(
  env: Record<string, string | undefined>,
  readFile: (path: string) => string,
): string | undefined {
  if (env.TASKBOARD_DISPATCH_MODEL !== undefined) return env.TASKBOARD_DISPATCH_MODEL.trim()
  const config = loadLocalModelRoutingConfig({ ...env, A2A_LOCAL_MODEL_ROUTING_ENABLED: '1' }, readFile)
  return config?.endpoints[0]?.model
}

/**
 * Liveness probe: GET <baseUrl>/models and require the endpoint to advertise the exact model id
 * the config claims. A 200 from a server that is no longer serving that model is NOT healthy —
 * codex would fail the turn, not the startup, and the worker would look alive while doing nothing.
 */
export function createHttpLocalModelProbe(fetchImpl: typeof fetch = fetch, env: Record<string, string | undefined> = process.env): LocalModelProbe {
  return async (endpoint, timeoutMs) => {
    const controller = new AbortController()
    const timer = setTimeout(() => controller.abort(), timeoutMs)
    try {
      const key = endpoint.apiKeyEnv ? env[endpoint.apiKeyEnv]?.trim() : undefined
      if (endpoint.apiKeyEnv && !key) return { ok: false, detail: `api_key_missing:${endpoint.apiKeyEnv}` }
      const res = await fetchImpl(`${endpoint.baseUrl}/models`, {
        signal: controller.signal,
        ...(key ? { headers: { Authorization: `Bearer ${key}` } } : {}),
      })
      if (!res.ok) return { ok: false, detail: `http_${res.status}` }
      const body = await res.json() as unknown
      const data = asRecord(body)?.data
      if (!Array.isArray(data)) return { ok: false, detail: 'models_response_missing_data' }
      const ids = data.map((m) => asRecord(m)?.id).filter((id): id is string => typeof id === 'string')
      if (!ids.includes(endpoint.model)) return { ok: false, detail: `model_absent:${endpoint.model}` }
      return { ok: true }
    } catch (e) {
      return { ok: false, detail: e instanceof Error ? (e.name === 'AbortError' ? 'timeout' : e.message) : 'probe_failed' }
    } finally {
      clearTimeout(timer)
    }
  }
}

export class LocalModelRoutingUnavailableError extends Error {
  readonly attempts: LocalModelAttempt[]
  constructor(attempts: LocalModelAttempt[], source: string) {
    const detail = attempts.map((a) => `${a.id}(${a.baseUrl})=${a.detail ?? 'unreachable'}`).join(', ')
    super(
      `local_model_routing_no_endpoint_available: every configured local endpoint failed its liveness probe ` +
      `[${detail}] (config ${source}). Refusing to fall back to the hosted OpenAI provider.`,
    )
    this.name = 'LocalModelRoutingUnavailableError'
    this.attempts = attempts
  }
}

/**
 * THE ONE RESOLUTION RULE FOR EVERY PATH (#11659 review 3735 / comment 14998).
 *
 * A request that names no model is not "no request": it is a request for the ONE Codex default in
 * config/codex-model-defaults.json. Resolving it here, BEFORE any routing decision, is what keeps
 * scripts/select-local-model.ts and the launcher identical: when the operator sets
 * default_model = qwen3.8-27b the gateway MUST route that locally, exactly as the launcher does,
 * and must never send qwen to OpenAI. When the default matches no endpoint (gpt-6-sol) the request
 * passes through unchanged. This routing module never supplies a default of its own.
 *
 * `codexDefault` is injectable so a test can drive another config value without a child process;
 * production callers use the module constant read from config/codex-model-defaults.json.
 */
export function resolveLocalModelRequest(
  requestedModel: string | undefined,
  codexDefault: string = CODEX_DEFAULT_MODEL,
): string {
  return requestedModel?.trim() || codexDefault
}

/**
 * The endpoints that may serve a request for `requestedModel`.
 *
 * Routing is EXACT-MATCH ONLY (#11659 review finding): a request selects a local endpoint when,
 * and only when, its model equals a configured endpoint model. Returns null when the model is not
 * served locally — an explicit model no endpoint serves, or the resolved Codex default when that
 * default is not local. Null means "pass the request through to the Codex CLI's openai provider
 * unchanged", which is the pre-#200 behaviour for every non-local model. It never means "rewrite
 * this to a different model".
 *
 * A model-less request MUST have been resolved by the caller with `resolveLocalModelRequest` FIRST
 * (scripts/select-local-model.ts and a2a_launcher.ts both do). This matcher never invents a model
 * and never falls back to a routing default, so an UNRESOLVED empty string returns null; a resolved
 * local default (qwen3.8-27b) returns its endpoint, exactly like an explicit request for it. The
 * taskboard dispatcher keeps its local model by naming it EXPLICITLY (TASKBOARD_DISPATCH_MODEL),
 * never through a routing default.
 *
 * A requested LOCAL model returns its matching endpoints (usually one) so the caller can fail over
 * within them and fail closed when none is reachable.
 */
export function localModelEndpointsForRequestedModel(
  config: LocalModelRoutingConfig,
  requestedModel: string | undefined,
): LocalModelEndpoint[] | null {
  const requested = requestedModel?.trim()
  if (!requested) return null
  const matching = config.endpoints.filter((endpoint) => endpoint.model === requested)
  return matching.length ? matching : null
}

/**
 * Walk the preference order and return the first endpoint that passes its probe.
 * Sequential on purpose: the order IS the operator preference, so a slow-but-preferred primary
 * must be allowed to win over a fast fallback.
 */
export async function selectLocalModelEndpoint(
  config: LocalModelRoutingConfig,
  probe: LocalModelProbe,
): Promise<LocalModelSelection> {
  const attempts: LocalModelAttempt[] = []
  for (const endpoint of config.endpoints) {
    const result = await probe(endpoint, config.probeTimeoutMs)
    attempts.push({
      id: endpoint.id,
      label: endpoint.label,
      baseUrl: endpoint.baseUrl,
      ok: result.ok,
      ...(result.ok ? {} : { detail: result.detail }),
    })
    if (result.ok) return { endpoint, attempts }
  }
  throw new LocalModelRoutingUnavailableError(attempts, config.source)
}

/**
 * `-c key=value` overrides for `codex app-server`. These sit on the COMMAND LINE rather than in
 * the bind-mounted ~/.codex/config.toml on purpose: that directory is shared by every agent on the
 * host and is not committed anywhere, so writing to it would be exactly the un-reviewable,
 * recreate-losable hand-patch this change exists to remove.
 *
 * `tools.web_search=false` is part of the contract, not incidental: web_search is an
 * OpenAI-hosted tool, so leaving it on would keep a live path to the exhausted account even while
 * completions are local.
 */
export function localModelCodexConfigArgs(endpoint: LocalModelEndpoint): string[] {
  return [
    '-c', `model=${endpoint.model}`,
    '-c', `model_provider=${endpoint.id}`,
    '-c', `model_providers.${endpoint.id}.name=${endpoint.label}`,
    '-c', `model_providers.${endpoint.id}.base_url=${endpoint.baseUrl}`,
    '-c', `model_providers.${endpoint.id}.wire_api=${endpoint.wireApi}`,
    ...(endpoint.apiKeyEnv ? ['-c', `model_providers.${endpoint.id}.env_key=${endpoint.apiKeyEnv}`] : []),
    '-c', 'tools.web_search=false',
  ]
}

/** Environment describing a resolved selection, forwarded launcher -> worker and entrypoint -> gateway. */
export function localModelSelectionEnv(endpoint: LocalModelEndpoint): Record<string, string> {
  return {
    ...(endpoint.apiKeyEnv ? { CODEX_LOCAL_MODEL_API_KEY_ENV: endpoint.apiKeyEnv } : {}),
    CODEX_LOCAL_MODEL_ID: endpoint.id,
    CODEX_LOCAL_MODEL_LABEL: endpoint.label,
    CODEX_LOCAL_MODEL_BASE_URL: endpoint.baseUrl,
    CODEX_LOCAL_MODEL_MODEL: endpoint.model,
    CODEX_LOCAL_MODEL_WIRE_API: endpoint.wireApi,
    CODEX_LOCAL_MODEL_EFFORTS: JSON.stringify(endpoint.efforts),
  }
}

/**
 * Rebuild a selection from forwarded environment. Returns null when nothing was forwarded.
 * Throws when the block is present but incomplete, so a half-forwarded selection cannot leave a
 * worker pointed at the default provider.
 */
export function localModelSelectionFromEnv(env: Record<string, string | undefined>): LocalModelEndpoint | null {
  const id = env.CODEX_LOCAL_MODEL_ID?.trim()
  const baseUrl = env.CODEX_LOCAL_MODEL_BASE_URL?.trim()
  const model = env.CODEX_LOCAL_MODEL_MODEL?.trim()
  if (!id && !baseUrl && !model) return null
  if (!id || !baseUrl || !model) throw new Error('local_model_routing_partial_selection_env')

  let efforts: string[] = [...DEFAULT_LOCAL_MODEL_EFFORTS]
  const raw = env.CODEX_LOCAL_MODEL_EFFORTS?.trim()
  if (raw) {
    let parsed: unknown
    try { parsed = JSON.parse(raw) } catch { throw new Error('local_model_routing_bad_selection_efforts') }
    if (!Array.isArray(parsed) || parsed.length === 0) throw new Error('local_model_routing_bad_selection_efforts')
    efforts = parsed.map((e, i) => requireString(e, `selection_effort:${i}`))
  }

  return parseLocalModelEndpoint({
    id,
    label: env.CODEX_LOCAL_MODEL_LABEL?.trim() || id,
    baseUrl,
    model,
    wireApi: env.CODEX_LOCAL_MODEL_WIRE_API?.trim() || 'responses',
    apiKeyEnv: env.CODEX_LOCAL_MODEL_API_KEY_ENV?.trim() || undefined,
    efforts,
  }, 0)
}

export type LocalModelCatalogEntry = { model: string; supportedEfforts: string[] }
export type LocalModelCatalog = { source: string; models: LocalModelCatalogEntry[] }

/**
 * Catalog contribution for the codex model policy.
 *
 * WHY this exists: `codex app-server`'s `model/list` reports only the CLI's bundled OpenAI models
 * — measured on 0.144.0, it is unchanged by `model_provider`. The gateway validates its configured
 * model against that list, so without this merge a locally-routed worker fails startup with
 * `codex_policy_model_not_available` even though the endpoint serves the model perfectly.
 */
export function localModelCatalog(endpoint: LocalModelEndpoint): LocalModelCatalog {
  return {
    source: `local-model-routing:${endpoint.id}`,
    models: [{ model: endpoint.model, supportedEfforts: [...endpoint.efforts] }],
  }
}

/**
 * Union a local catalog into the app-server catalog. Local entries win on id collision, because
 * the local endpoint is the one that will actually serve the turn.
 */
export function mergeLocalModelCatalog<T extends { source: string; models: LocalModelCatalogEntry[]; cliVersion?: string }>(
  base: T,
  local: LocalModelCatalog,
): T {
  const merged = base.models.filter((m) => !local.models.some((l) => l.model === m.model))
  return { ...base, source: `${base.source}+${local.source}`, models: [...local.models, ...merged] }
}
