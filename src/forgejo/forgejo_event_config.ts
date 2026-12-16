// Configuration of the forgejo-event-bridge (ticket 13658, design N6).
//
// Two sources, by platform rule:
// - Bootstrap values come from the process environment of the versioned compose file. They are only
//   what the process needs before it can read the configuration plane: its identity, its listen
//   binding, the bus and config-store addresses, the spool path and the paths of secret FILES.
//   No secret value is ever read from the environment.
// - Every tunable comes from the signed runtime configuration plane (DB -> Redis projection) and is
//   read again every `sdlc.bridge.config_refresh_ms`, so a change applies with no restart. Each
//   numeric tunable has a safe default and validated bounds (the pattern of worker_recovery_policy.ts).
//   Settings that name a host, a path or an organisation have no code default: until the plane holds
//   them the bridge reports not ready and keeps its spool.
import { readFileSync, statSync } from 'node:fs'
import { bindDirectRequester, resolveConfigEntry, type RuntimeConfigResolver, type RuntimeConfigSnapshot } from '../runtime/runtime_config_plane.ts'

export type BridgeTunables = {
  /** Largest accepted webhook body. */
  maxBodyBytes: number
  /** Deadline to read one request body. */
  bodyReadTimeoutMs: number
  /** Requests handled at the same time; one more is answered 503. */
  maxInflightRequests: number
  /** Worker sleep when the spool has no due row. */
  workerIdleMs: number
  /** Deadline for one Forgejo API request. */
  apiTimeoutMs: number
  /** Page size for the paged review list. */
  apiPageLimit: number
  /** Most review pages read for one pull request. */
  apiMaxPages: number
  /** First retry delay after a recoverable fault (API, bus, stream). */
  retryBaseMs: number
  /** Cap of the doubling retry delay. */
  retryMaxMs: number
  /** Deadline for one JetStream publish acknowledgement. */
  publishTimeoutMs: number
  /** Outbox rows read for one publish pass. */
  publishBatch: number
  /** Observations per second for one repository; more are deferred and coalesced. */
  repoHintsPerSecond: number
  /** Label names carried in one envelope. */
  maxLabels: number
  /** Largest envelope the bridge publishes; a larger one is refused with an alert. */
  maxEnvelopeBytes: number
  streamMaxAgeMs: number
  streamMaxBytes: number
  streamMaxMsgBytes: number
  streamDuplicateWindowMs: number
  streamReplicas: number
  /** Age after which a finished spool row is deleted. */
  spoolRetentionMs: number
  /** Body bytes the spool keeps; the oldest finished rows go first. Pending rows are never deleted. */
  spoolMaxBytes: number
  pruneIntervalMs: number
  /** Rows one prune step deletes in one short transaction; the bridge yields to intake between steps. */
  pruneBatchRows: number
  /** Window and count for the failure alert (design 3.2: more than 3 in 10 minutes). */
  alertWindowMs: number
  alertThreshold: number
  /** A pending row older than this raises an alert. */
  pendingAlertAgeMs: number
  configRefreshMs: number
}

type NumberField = { key: string; def: number; min: number; max: number }

const SECOND = 1_000
const MINUTE = 60 * SECOND
const HOUR = 60 * MINUTE
const DAY = 24 * HOUR
const KIB = 1_024
const MIB = 1_024 * KIB
const GIB = 1_024 * MIB

/** Configuration-plane key, safe default and accepted bounds of each tunable. Defaults follow design 3.2 and 3.7. */
export const BRIDGE_TUNABLE_FIELDS: Readonly<Record<keyof BridgeTunables, NumberField>> = Object.freeze({
  maxBodyBytes: { key: 'sdlc.bridge.max_body_bytes', def: MIB, min: 64 * KIB, max: 16 * MIB },
  bodyReadTimeoutMs: { key: 'sdlc.bridge.body_read_timeout_ms', def: 3 * SECOND, min: 100, max: MINUTE },
  maxInflightRequests: { key: 'sdlc.bridge.max_inflight_requests', def: 32, min: 1, max: 1_024 },
  workerIdleMs: { key: 'sdlc.bridge.worker_idle_ms', def: SECOND, min: 50, max: MINUTE },
  apiTimeoutMs: { key: 'sdlc.bridge.api_timeout_ms', def: 10 * SECOND, min: 500, max: 2 * MINUTE },
  apiPageLimit: { key: 'sdlc.bridge.api_page_limit', def: 50, min: 1, max: 100 },
  apiMaxPages: { key: 'sdlc.bridge.api_max_pages', def: 20, min: 1, max: 200 },
  retryBaseMs: { key: 'sdlc.bridge.retry_base_ms', def: 5 * SECOND, min: 100, max: 10 * MINUTE },
  retryMaxMs: { key: 'sdlc.bridge.retry_max_ms', def: 10 * MINUTE, min: SECOND, max: HOUR },
  publishTimeoutMs: { key: 'sdlc.bridge.publish_timeout_ms', def: 10 * SECOND, min: 500, max: 2 * MINUTE },
  publishBatch: { key: 'sdlc.bridge.publish_batch', def: 100, min: 1, max: 10_000 },
  repoHintsPerSecond: { key: 'sdlc.bridge.repo_hints_per_second', def: 10, min: 1, max: 1_000 },
  maxLabels: { key: 'sdlc.bridge.max_labels', def: 20, min: 0, max: 100 },
  maxEnvelopeBytes: { key: 'sdlc.bridge.max_envelope_bytes', def: 6 * KIB, min: KIB, max: 16 * KIB },
  streamMaxAgeMs: { key: 'sdlc.bridge.stream.max_age_ms', def: 14 * DAY, min: HOUR, max: 365 * DAY },
  streamMaxBytes: { key: 'sdlc.bridge.stream.max_bytes', def: 512 * MIB, min: MIB, max: 8 * GIB },
  streamMaxMsgBytes: { key: 'sdlc.bridge.stream.max_msg_bytes', def: 16 * KIB, min: KIB, max: MIB },
  streamDuplicateWindowMs: { key: 'sdlc.bridge.stream.duplicate_window_ms', def: DAY, min: MINUTE, max: 7 * DAY },
  streamReplicas: { key: 'sdlc.bridge.stream.replicas', def: 1, min: 1, max: 5 },
  spoolRetentionMs: { key: 'sdlc.bridge.spool.retention_ms', def: 8 * DAY, min: HOUR, max: 90 * DAY },
  spoolMaxBytes: { key: 'sdlc.bridge.spool.max_bytes', def: 512 * MIB, min: MIB, max: 64 * GIB },
  pruneIntervalMs: { key: 'sdlc.bridge.spool.prune_interval_ms', def: 10 * MINUTE, min: 10 * SECOND, max: DAY },
  pruneBatchRows: { key: 'sdlc.bridge.spool.prune_batch_rows', def: 200, min: 1, max: 10_000 },
  alertWindowMs: { key: 'sdlc.bridge.alert.window_ms', def: 10 * MINUTE, min: 10 * SECOND, max: DAY },
  alertThreshold: { key: 'sdlc.bridge.alert.threshold', def: 3, min: 0, max: 10_000 },
  pendingAlertAgeMs: { key: 'sdlc.bridge.alert.pending_age_ms', def: 15 * MINUTE, min: 10 * SECOND, max: DAY },
  configRefreshMs: { key: 'sdlc.bridge.config_refresh_ms', def: 30 * SECOND, min: SECOND, max: HOUR },
})

export const LOG_LEVELS = ['debug', 'info', 'warn', 'error'] as const
export type LogLevel = typeof LOG_LEVELS[number]

/** Non-numeric settings. `forgejoUrl` and `hookPath` have no default: they name a host and a path. */
export type BridgeSettings = {
  forgejoUrl: string | null
  hookPath: string | null
  observeOrgs: string[]
  repoAllow: string[]
  repoDeny: string[]
  streamManage: boolean
  logLevel: LogLevel
}

export const BRIDGE_SETTING_KEYS: Readonly<Record<keyof BridgeSettings, string>> = Object.freeze({
  forgejoUrl: 'sdlc.bridge.forgejo_url',
  hookPath: 'sdlc.bridge.hook_path',
  observeOrgs: 'sdlc.observe_orgs',
  repoAllow: 'sdlc.bridge.repo_allow',
  repoDeny: 'sdlc.bridge.repo_deny',
  streamManage: 'sdlc.bridge.stream.manage',
  logLevel: 'sdlc.bridge.log_level',
})

export type BridgeConfig = { tunables: BridgeTunables; settings: BridgeSettings }
export type SanitizedBridgeConfig = BridgeConfig & { rejected: string[] }

/** Every configuration-plane key the bridge reads. */
export function bridgeConfigKeys(): string[] {
  return [...Object.values(BRIDGE_TUNABLE_FIELDS).map((field) => field.key), ...Object.values(BRIDGE_SETTING_KEYS)]
}

function numberValue(raw: unknown, field: NumberField): number | undefined {
  return typeof raw === 'number' && Number.isInteger(raw) && raw >= field.min && raw <= field.max ? raw : undefined
}

function sanitizeTunables(raw: Record<string, unknown>, rejected: string[]): BridgeTunables {
  const tunables = {} as BridgeTunables
  for (const [name, field] of Object.entries(BRIDGE_TUNABLE_FIELDS) as [keyof BridgeTunables, NumberField][]) {
    const value = numberValue(raw[field.key], field)
    if (raw[field.key] !== undefined && value === undefined) rejected.push(field.key)
    tunables[name] = value ?? field.def
  }
  return tunables
}

/** Keep pairs consistent: a cap never below its base, an envelope never above the stream message limit. */
function enforceTunableOrder(tunables: BridgeTunables, rejected: string[]): void {
  if (tunables.retryMaxMs < tunables.retryBaseMs) {
    rejected.push(BRIDGE_TUNABLE_FIELDS.retryMaxMs.key)
    tunables.retryMaxMs = tunables.retryBaseMs
  }
  if (tunables.maxEnvelopeBytes > tunables.streamMaxMsgBytes) {
    rejected.push(BRIDGE_TUNABLE_FIELDS.maxEnvelopeBytes.key)
    tunables.maxEnvelopeBytes = tunables.streamMaxMsgBytes
  }
  // NATS refuses a duplicate window longer than the stream age limit.
  if (tunables.streamDuplicateWindowMs > tunables.streamMaxAgeMs) {
    rejected.push(BRIDGE_TUNABLE_FIELDS.streamDuplicateWindowMs.key)
    tunables.streamDuplicateWindowMs = tunables.streamMaxAgeMs
  }
}

/** An http(s) origin with an optional path prefix, and no credentials, query or fragment. */
export function validForgejoUrl(raw: unknown): string | null {
  if (typeof raw !== 'string' || raw.length > 512) return null
  let url: URL
  try { url = new URL(raw) } catch { return null }
  if (url.protocol !== 'http:' && url.protocol !== 'https:') return null
  if (url.username || url.password || url.search || url.hash) return null
  return `${url.origin}${url.pathname.replace(/\/+$/, '')}`
}

/** An absolute request path made of safe characters, with no dot segment. */
export function validHookPath(raw: unknown): string | null {
  if (typeof raw !== 'string' || raw.length > 256) return null
  if (!/^(\/[A-Za-z0-9_-][A-Za-z0-9._-]*)+$/.test(raw)) return null
  return raw.split('/').some((segment) => segment === '.' || segment === '..') ? null : raw
}

const OWNER_RE = /^[A-Za-z0-9_][A-Za-z0-9._-]{0,99}$/
const REPO_PATTERN_RE = /^[A-Za-z0-9_][A-Za-z0-9._-]{0,99}\/(\*|[A-Za-z0-9_.-][A-Za-z0-9._-]{0,99})$/

function stringList(raw: unknown, pattern: RegExp, maxItems: number): string[] | null {
  if (!Array.isArray(raw) || raw.length > maxItems) return null
  if (!raw.every((item) => typeof item === 'string' && pattern.test(item))) return null
  return [...new Set((raw as string[]).map((item) => item.toLowerCase()))].sort()
}

type SettingReader<T> = (raw: unknown) => T | null

// The list caps bound the work per check; they are structural limits, not tunables.
const MAX_LIST_ITEMS = 1_000
const SETTING_READERS: { [K in keyof BridgeSettings]: { read: SettingReader<BridgeSettings[K]>; def: BridgeSettings[K] } } = {
  forgejoUrl: { read: validForgejoUrl, def: null },
  hookPath: { read: validHookPath, def: null },
  observeOrgs: { read: (raw) => stringList(raw, OWNER_RE, MAX_LIST_ITEMS), def: [] },
  repoAllow: { read: (raw) => stringList(raw, REPO_PATTERN_RE, MAX_LIST_ITEMS), def: [] },
  repoDeny: { read: (raw) => stringList(raw, REPO_PATTERN_RE, MAX_LIST_ITEMS), def: [] },
  streamManage: { read: (raw) => (typeof raw === 'boolean' ? raw : null), def: true },
  logLevel: { read: (raw) => (LOG_LEVELS.includes(raw as LogLevel) ? (raw as LogLevel) : null), def: 'info' },
}

function sanitizeSettings(raw: Record<string, unknown>, rejected: string[]): BridgeSettings {
  const settings = {} as Record<keyof BridgeSettings, unknown>
  for (const [name, key] of Object.entries(BRIDGE_SETTING_KEYS) as [keyof BridgeSettings, string][]) {
    const reader = SETTING_READERS[name]
    const value = raw[key] === undefined ? null : reader.read(raw[key])
    if (raw[key] !== undefined && value === null) rejected.push(key)
    settings[name] = value ?? reader.def
  }
  return settings as BridgeSettings
}

/**
 * Build a complete configuration from raw plane values keyed by plane key. An absent value takes its
 * default; an invalid value takes its default and is reported in `rejected`.
 */
export function sanitizeBridgeConfig(raw: Record<string, unknown> = {}): SanitizedBridgeConfig {
  const rejected: string[] = []
  const tunables = sanitizeTunables(raw, rejected)
  enforceTunableOrder(tunables, rejected)
  const settings = sanitizeSettings(raw, rejected)
  return { tunables, settings, rejected: [...new Set(rejected)].sort() }
}

/** Settings the worker needs before it can observe Forgejo. */
export function missingRequiredSettings(settings: BridgeSettings): string[] {
  const missing: string[] = []
  if (!settings.forgejoUrl) missing.push(BRIDGE_SETTING_KEYS.forgejoUrl)
  if (!settings.hookPath) missing.push(BRIDGE_SETTING_KEYS.hookPath)
  return missing
}

/** Collect the raw value of every bridge key for one requester from a verified snapshot. Pure. */
export function rawBridgeConfigFromSnapshot(snapshot: RuntimeConfigSnapshot, requesterId: string, nowMs = Date.now()): Record<string, unknown> {
  const requester = bindDirectRequester(requesterId)
  const raw: Record<string, unknown> = {}
  for (const key of bridgeConfigKeys()) {
    const resolved = resolveConfigEntry(snapshot, requester, key, `agent:${requesterId}`, nowMs)
    if (resolved.found) raw[key] = resolved.value
  }
  return raw
}

export type RawConfigRead = { raw: Record<string, unknown>; revision: number | null }
/** Returns null when the source is configured but unreadable: the caller keeps its last good value. */
export type BridgeConfigSource = () => Promise<RawConfigRead | null>

export function planeConfigSource(resolver: RuntimeConfigResolver, requesterId: string, now: () => number = Date.now): BridgeConfigSource {
  return async () => {
    const projection = await resolver.readConfiguration()
    if (!projection.ok) return null
    return { raw: rawBridgeConfigFromSnapshot(projection.snapshot, requesterId, now()), revision: projection.snapshot.revision }
  }
}

export function staticConfigSource(raw: Record<string, unknown>, revision: number | null = null): BridgeConfigSource {
  return async () => ({ raw: { ...raw }, revision })
}

export type ConfigRefreshOutcome = 'applied' | 'unchanged' | 'kept_last_good'
export type ConfigLogger = (level: LogLevel, event: string, fields: Record<string, unknown>) => void

/** The live configuration. `get()` never blocks; `refresh()` replaces it only with a readable value. */
export class LiveBridgeConfig {
  private current: SanitizedBridgeConfig = sanitizeBridgeConfig()
  private revision: number | null = null
  private loadedOnce = false
  private fingerprint = JSON.stringify(this.current)

  constructor(private readonly source: BridgeConfigSource, private readonly log: ConfigLogger = () => {}) {}

  get(): SanitizedBridgeConfig {
    return this.current
  }

  /** True after the first readable value; before it the bridge runs on defaults only. */
  loaded(): boolean {
    return this.loadedOnce
  }

  currentRevision(): number | null {
    return this.revision
  }

  async refresh(): Promise<ConfigRefreshOutcome> {
    let read: RawConfigRead | null
    try { read = await this.source() } catch { read = null }
    if (!read) {
      this.log('warn', 'forgejo_bridge_config_unreadable', { revision: this.revision })
      return 'kept_last_good'
    }
    const next = sanitizeBridgeConfig(read.raw)
    const fingerprint = JSON.stringify(next)
    this.loadedOnce = true
    if (fingerprint === this.fingerprint && read.revision === this.revision) return 'unchanged'
    this.current = next
    this.fingerprint = fingerprint
    this.revision = read.revision
    this.log('info', 'forgejo_bridge_config_applied', { revision: read.revision, rejected: next.rejected, missing: missingRequiredSettings(next.settings) })
    return 'applied'
  }
}

/** Bootstrap values from the process environment. Paths and addresses only; never a secret value. */
export type BridgeBootstrap = {
  publisherId: string
  listenHost: string
  listenPort: number
  spoolPath: string
  natsUrl: string
  redisUrl: string | null
  hmacSecretFile: string
  hmacSecretNextFile: string | null
  forgejoTokenFile: string
  signingKeyFile: string
  signingPubFile: string
  natsCredsFile: string | null
}

export const BOOTSTRAP_ENV = Object.freeze({
  publisherId: 'FORGEJO_EVENT_BRIDGE_ID',
  listenHost: 'FORGEJO_EVENT_BRIDGE_LISTEN_HOST',
  listenPort: 'FORGEJO_EVENT_BRIDGE_LISTEN_PORT',
  spoolPath: 'FORGEJO_EVENT_BRIDGE_SPOOL_PATH',
  natsUrl: 'NATS_URL',
  redisUrl: 'REDIS_URL',
  hmacSecretFile: 'FORGEJO_EVENT_BRIDGE_HMAC_SECRET_FILE',
  hmacSecretNextFile: 'FORGEJO_EVENT_BRIDGE_HMAC_SECRET_NEXT_FILE',
  forgejoTokenFile: 'FORGEJO_EVENT_BRIDGE_FORGEJO_TOKEN_FILE',
  signingKeyFile: 'FORGEJO_EVENT_BRIDGE_SIGNING_KEY_FILE',
  signingPubFile: 'FORGEJO_EVENT_BRIDGE_SIGNING_PUB_FILE',
  natsCredsFile: 'FORGEJO_EVENT_BRIDGE_NATS_CREDS_FILE',
})

const OPTIONAL_BOOTSTRAP = new Set<keyof BridgeBootstrap>(['redisUrl', 'hmacSecretNextFile', 'natsCredsFile'])
const ID_RE = /^[a-z0-9][a-z0-9._-]{0,127}$/

export type BootstrapResult = { ok: true; bootstrap: BridgeBootstrap } | { ok: false; errors: string[] }

function bootstrapValue(env: Record<string, string | undefined>, name: keyof BridgeBootstrap): string | null {
  const value = env[BOOTSTRAP_ENV[name]]?.trim()
  return value ? value : null
}

function bootstrapErrors(values: Record<keyof BridgeBootstrap, string | null>): string[] {
  const errors: string[] = []
  for (const name of Object.keys(BOOTSTRAP_ENV) as (keyof BridgeBootstrap)[]) {
    if (!values[name] && !OPTIONAL_BOOTSTRAP.has(name)) errors.push(`missing:${BOOTSTRAP_ENV[name]}`)
  }
  if (values.publisherId && !ID_RE.test(values.publisherId)) errors.push(`invalid:${BOOTSTRAP_ENV.publisherId}`)
  const port = Number(values.listenPort)
  if (values.listenPort && !(Number.isInteger(port) && port > 0 && port < 65_536)) errors.push(`invalid:${BOOTSTRAP_ENV.listenPort}`)
  return errors
}

/** Read and validate the bootstrap environment. Error codes name the variable, never its value. */
export function readBridgeBootstrap(env: Record<string, string | undefined> = process.env): BootstrapResult {
  const values = {} as Record<keyof BridgeBootstrap, string | null>
  for (const name of Object.keys(BOOTSTRAP_ENV) as (keyof BridgeBootstrap)[]) values[name] = bootstrapValue(env, name)
  const errors = bootstrapErrors(values)
  if (errors.length) return { ok: false, errors }
  const required = (name: keyof BridgeBootstrap): string => values[name] as string
  return {
    ok: true,
    bootstrap: {
      publisherId: required('publisherId'),
      listenHost: required('listenHost'),
      listenPort: Number(values.listenPort),
      spoolPath: required('spoolPath'),
      natsUrl: required('natsUrl'),
      redisUrl: values.redisUrl,
      hmacSecretFile: required('hmacSecretFile'),
      hmacSecretNextFile: values.hmacSecretNextFile,
      forgejoTokenFile: required('forgejoTokenFile'),
      signingKeyFile: required('signingKeyFile'),
      signingPubFile: required('signingPubFile'),
      natsCredsFile: values.natsCredsFile,
    },
  }
}

type FileStamp = { mtimeMs: number; size: number; ino: number }
export type SecretFileIo = { stat: (path: string) => FileStamp; read: (path: string) => Uint8Array }

const NODE_FILE_IO: SecretFileIo = {
  stat: (path) => { const s = statSync(path); return { mtimeMs: s.mtimeMs, size: s.size, ino: s.ino } },
  read: (path) => new Uint8Array(readFileSync(path)),
}

/**
 * A secret held in a mounted file. The value is read again when the file changes, so a rotation
 * needs no restart. An absent or empty file gives null. The value never leaves through toString.
 */
export class SecretFile {
  private stamp: FileStamp | null = null
  private bytes: Uint8Array | null = null

  constructor(private readonly path: string | null, private readonly io: SecretFileIo = NODE_FILE_IO) {}

  readBytes(): Uint8Array | null {
    if (!this.path) return null
    let stamp: FileStamp
    try { stamp = this.io.stat(this.path) } catch { this.stamp = null; this.bytes = null; return null }
    if (!this.stamp || !this.bytes || !sameStamp(this.stamp, stamp)) {
      try { this.bytes = this.io.read(this.path) } catch { this.stamp = null; this.bytes = null; return null }
      this.stamp = stamp
    }
    return this.bytes.length ? this.bytes : null
  }

  readText(): string | null {
    const bytes = this.readBytes()
    if (!bytes) return null
    const text = new TextDecoder().decode(bytes).trim()
    return text || null
  }

  toString(): string {
    return '[SecretFile]'
  }

  toJSON(): string {
    return '[SecretFile]'
  }
}

function sameStamp(a: FileStamp, b: FileStamp): boolean {
  return a.mtimeMs === b.mtimeMs && a.size === b.size && a.ino === b.ino
}
