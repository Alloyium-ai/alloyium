import { DEFAULT_CRYPTO_HOLD_TIMEOUT_MS, holdEventLoopWhile, validateEventLoopHoldDeadline } from './event_loop_hold.ts'
import { sourceObservationKey, verifySourceObservation, type VerifiedSourceObservation } from './runtime_config_source_observation.ts'
import { RUNTIME_CONFIG_TRANSPORT_KEY, parseConfigurationTransportSettings, type ConfigurationTransportSettings } from './runtime_config_transport.ts'
import {
  RUNTIME_CONFIG_SNAPSHOT_SCHEMA,
  canonicalJson,
  snapshotSha256,
  validateRuntimeConfigSnapshot,
  validateRuntimeConfigPublication,
  type ProjectionReadResult,
  type ProjectionReadOptions,
  type ProjectionTelemetry,
  type RuntimeConfigProvider,
  type RuntimeConfigSnapshot,
} from './runtime_config_plane.ts'

export const RUNTIME_CONFIG_POINTER_SCHEMA = 'alloyium.runtime-config.pointer.v2' as const
export const RUNTIME_CONFIG_SNAPSHOT_ENVELOPE_SCHEMA = 'alloyium.runtime-config.snapshot-envelope.v2' as const
export const RUNTIME_CONFIG_POINTER_ENVELOPE_SCHEMA = 'alloyium.runtime-config.pointer-envelope.v2' as const

export type RuntimeConfigPointer = {
  schema: typeof RUNTIME_CONFIG_POINTER_SCHEMA
  deployment_id: string
  revision: number
  parent_revision: number | null
  rollback_of_revision: number | null
  snapshot_sha256: string
  committed_at: string
  activated_at: string
  authorization_valid_until: string
  configuration_valid_until: string
  migration: RuntimeConfigSnapshot['migration']
  publication: RuntimeConfigSnapshot['publication']
}

type SignedEnvelope<T> = {
  schema: typeof RUNTIME_CONFIG_SNAPSHOT_ENVELOPE_SCHEMA | typeof RUNTIME_CONFIG_POINTER_ENVELOPE_SCHEMA
  alg: 'Ed25519'
  key_id: string
  payload: T
  signature: string
}

export interface RuntimeConfigProjectionSigner {
  readonly keyId: string
  sign(canonicalPayload: string): Promise<string>
}

export interface RuntimeConfigProjectionVerifier {
  verify(keyId: string, canonicalPayload: string, signature: string): Promise<boolean>
}

export class Ed25519ProjectionSigner implements RuntimeConfigProjectionSigner {
  /**
   * `holdDeadlineMs` bounds one signature; a signature that never settles rejects.
   * Production code builds signers through runtime_config_trust.ts, which passes the configured
   * RUNTIME_CONFIG_CRYPTO_HOLD_TIMEOUT_MS value.
   */
  constructor(readonly keyId: string, private readonly privateKey: CryptoKey, private readonly holdDeadlineMs = DEFAULT_CRYPTO_HOLD_TIMEOUT_MS) {
    validateEventLoopHoldDeadline(holdDeadlineMs)
  }

  async sign(canonicalPayload: string): Promise<string> {
    // hold the loop, or a short-lived process can exit 0 while the signature is pending.
    const signature = await holdEventLoopWhile('projection.sign',
      () => crypto.subtle.sign('Ed25519', this.privateKey, new TextEncoder().encode(canonicalPayload)), this.holdDeadlineMs)
    return Buffer.from(signature).toString('base64')
  }
}

export class Ed25519ProjectionVerifier implements RuntimeConfigProjectionVerifier {
  /**
   * `holdDeadlineMs` bounds one check; a check that never settles returns false.
   * Production code builds verifiers through runtime_config_trust.ts, which passes the configured
   * RUNTIME_CONFIG_CRYPTO_HOLD_TIMEOUT_MS value.
   */
  constructor(private readonly publicKeys: ReadonlyMap<string, CryptoKey>, private readonly holdDeadlineMs = DEFAULT_CRYPTO_HOLD_TIMEOUT_MS) {
    validateEventLoopHoldDeadline(holdDeadlineMs)
  }

  async verify(keyId: string, canonicalPayload: string, signature: string): Promise<boolean> {
    const key = this.publicKeys.get(keyId)
    if (!key || !/^[A-Za-z0-9+/]{86}==$/.test(signature)) return false
    try {
      // hold the loop, or a short-lived process can exit 0 while the check is pending.
      // A check that passes the deadline rejects, and the catch below returns false.
      return await holdEventLoopWhile('projection.verify', () => crypto.subtle.verify(
        'Ed25519',
        key,
        Buffer.from(signature, 'base64'),
        new TextEncoder().encode(canonicalPayload),
      ), this.holdDeadlineMs)
    } catch {
      return false
    }
  }
}

export interface RuntimeConfigRedis {
  get(key: string): Promise<string | null>
  send(command: string, args: string[]): Promise<unknown>
}

export type ProjectionPublishResult = {
  revision: number
  snapshot_sha256: string
  activated_at: string
  idempotent: boolean
}

export type ProjectionDrift = {
  db_revision: number | null
  projection_revision: number | null
  drift: boolean
  reason: 'in-sync' | 'missing-projection' | 'revision-mismatch' | 'invalid-pointer' | 'redis-unavailable'
}

export type ProjectionConsumerState = {
  revision_floor: number
  source_observation_floor_ms?: number
  store_surfaces: string[]
  project_registry_store: boolean
  /** Surfaces whose last trusted snapshot mode was `intersection` or `store`. */
  plane_surfaces: string[]
  /** Project registry last trusted mode was `intersection` or `store`. */
  project_registry_plane: boolean
  /**
   * A state file written before the mode markers existed, whose revision floor is above zero.
   * The floor proves the consumer read a trusted snapshot, but the old file cannot say which
   * targets the plane ruled. Every read stays fail closed until an enrolled act rewrites the
   * state, so the upgrade can never widen access.
   */
  unmarked_plane_authority?: boolean
}

/**
 * A bus-content failure that means "this projection is not trustworthy", as opposed to
 * "the bus could not be read". Both are ignored while the consumer holds no plane
 * authority; the event name is what distinguishes them in the log.
 */
const UNTRUSTED_PROJECTION_IGNORE_REASONS: ReadonlySet<string> = new Set([
  'unauthenticated_pointer',
  'rollback_below_floor',
  'snapshot_missing',
  'snapshot_untrusted',
])

export type ProjectionIgnoreEvent = {
  event: 'untrusted_projection_ignored' | 'projection_read_ignored'
  level: 'warn'
  deployment_id: string
  purpose: 'authorization' | 'configuration'
  surface: string | null
  project_registry: boolean
  reason: string
  revision: number | null
}

export interface ProjectionConsumerStateStore {
  load(deploymentId: string): Promise<ProjectionConsumerState>
  advance(deploymentId: string, state: ProjectionConsumerState): Promise<void>
}

/**
 * The durable last-good record: the exact signed envelopes the consumer last read from the bus,
 * plus the local observation time. The envelopes are the unparsed redis values, so the projector
 * signature can be re-verified byte for byte after a restart.
 */
export const RUNTIME_CONFIG_LAST_GOOD_SCHEMA = 'alloyium.runtime-config.consumer-last-good.v1' as const

export type ProjectionLastKnownGoodRecord = {
  schema: typeof RUNTIME_CONFIG_LAST_GOOD_SCHEMA
  deployment_id: string
  pointer_raw: string
  snapshot_raw: string
  observed_at_ms: number
}

/**
 * A durable local copy of the last VERIFIED projection. `load` returns null when no record was
 * ever written and throws when a record exists but fails its local authentication: a corrupt
 * record must be refused loudly, never read as "absent".
 */
export interface ProjectionLastKnownGoodStore {
  load(deploymentId: string): Promise<ProjectionLastKnownGoodRecord | null>
  save(record: ProjectionLastKnownGoodRecord): Promise<void>
}

/**
 * R4 telemetry. The runtime-config plane spec (fleet-roster.md 8.4) requires that a projector or
 * bus outage alerts instead of denying, so every event here is level `error` and the last-good
 * path keeps serving.
 */
export type ProjectionLastGoodEvent =
  | {
      event: 'projection_stale'
      level: 'error'
      deployment_id: string
      purpose: 'authorization' | 'configuration'
      surface: string | null
      project_registry: boolean
      reason: 'last_good_age_exceeded'
      alert_trigger: 'freshness_bound' | 'alert_threshold'
      revision: number
      stale_age_ms: number
      freshness_bound_ms: number
      alert_after_ms: number
      observed_at: string
      source: 'last-known-good'
      projection_sha256: string
      effect: string
    }
  | {
      event: 'projection_last_good_refused'
      level: 'error'
      deployment_id: string
      reason: string
      revision: number | null
      effect: string
    }
  | {
      event: 'projection_last_good_persist_failed'
      level: 'error'
      deployment_id: string
      revision: number
      error: string
      effect: string
    }

/**
 * How long a served last-good snapshot may age before the error line fires. The plane answers the
 * operator requirement "alert, do not deny": the line is the page, the request is still served.
 */
export const DEFAULT_LAST_GOOD_ALERT_AFTER_MS = 600_000

/**
 * The durable record is refreshed at most once per window, so a hot authorization path does not
 * write the file on every read. The observation time in the record is what the alert measures, so
 * a shorter window buys a fresher alert clock at a higher write rate.
 */
export const DEFAULT_LAST_GOOD_PERSIST_REFRESH_MS = 60_000

export { RUNTIME_CONFIG_TRANSPORT_KEY, parseConfigurationTransportSettings, parseConfigurationTransportRedisUrl, type ConfigurationTransportSettings } from './runtime_config_transport.ts'

export type ConfigurationReadTransport = {
  bootstrapSettings: () => ConfigurationTransportSettings
  // A read owns its connection; closing it must never interrupt another bus consumer.
  open: (signal: AbortSignal, settings: ConfigurationTransportSettings) => { get(key: string): Promise<string | null>; close(): void }
}

export type RedisRuntimeConfigProviderOptions = {
  configurationTransport?: ConfigurationReadTransport

  /** Durable last-good store. Without it this provider keeps the memory-only cache. */
  lastGoodStore?: ProjectionLastKnownGoodStore | null
  onLastGood?: (event: ProjectionLastGoodEvent) => void
  alertAfterMs?: number
  persistRefreshMs?: number
}

export class MemoryProjectionConsumerStateStore implements ProjectionConsumerStateStore {
  private readonly states = new Map<string, ProjectionConsumerState>()

  async load(deploymentId: string): Promise<ProjectionConsumerState> {
    return structuredClone(this.states.get(deploymentId) ?? emptyConsumerState())
  }

  async advance(deploymentId: string, state: ProjectionConsumerState): Promise<void> {
    const current = this.states.get(deploymentId) ?? emptyConsumerState()
    this.states.set(deploymentId, mergeConsumerState(current, state))
  }
}

export class FailClosedProjectionConsumerStateStore implements ProjectionConsumerStateStore {
  async load(): Promise<ProjectionConsumerState> {
    return { revision_floor: 1, store_surfaces: ['*'], project_registry_store: true, plane_surfaces: ['*'], project_registry_plane: true }
  }
  async advance(): Promise<void> {}
}

const ACTIVATE_SCRIPT = `
local active_raw = redis.call('GET', KEYS[1])
local expected = tonumber(ARGV[1])
if active_raw == false then
  if expected ~= -1 then return redis.error_reply('runtime_config_parent_missing') end
else
  local ok, active = pcall(cjson.decode, active_raw)
  if not ok or type(active) ~= 'table' or type(active.payload) ~= 'table' or tonumber(active.payload.revision) ~= expected then
    return redis.error_reply('runtime_config_parent_conflict')
  end
end
local existing = redis.call('GET', KEYS[2])
if existing ~= false and existing ~= ARGV[2] then
  return redis.error_reply('runtime_config_immutable_conflict')
end
if existing == false then redis.call('SET', KEYS[2], ARGV[2]) end
redis.call('SET', KEYS[1], ARGV[3])
if existing == false then return 'activated' else return 'idempotent' end
`

const REBUILD_SCRIPT = `
local active_raw = redis.call('GET', KEYS[1])
if ARGV[1] == '__alloyium_missing__' then
  if active_raw ~= false then return redis.error_reply('runtime_config_rebuild_cas_conflict') end
elseif active_raw == false or active_raw ~= ARGV[1] then
  return redis.error_reply('runtime_config_rebuild_cas_conflict')
end
local existing = redis.call('GET', KEYS[2])
if existing ~= false and existing ~= ARGV[2] then
  return redis.error_reply('runtime_config_immutable_conflict')
end
if existing == false then redis.call('SET', KEYS[2], ARGV[2]) end
redis.call('SET', KEYS[1], ARGV[3])
if existing == false then return 'activated' else return 'idempotent' end
`

export function runtimeConfigKeyPrefix(deploymentId: string): string {
  return `alloyium:runtime-config:${deploymentId}:`
}

export function runtimeConfigActiveKey(deploymentId: string): string {
  return `${runtimeConfigKeyPrefix(deploymentId)}active`
}

export function runtimeConfigSnapshotKey(deploymentId: string, revision: number): string {
  return `${runtimeConfigKeyPrefix(deploymentId)}snapshot:${revision}`
}

export class RedisRuntimeConfigProjection {
  constructor(
    private readonly redis: RuntimeConfigRedis,
    readonly deploymentId: string,
    private readonly signer: RuntimeConfigProjectionSigner,
    private readonly verifier: RuntimeConfigProjectionVerifier,
    private readonly nowMs: () => number = Date.now,
  ) {}

  async publish(snapshot: RuntimeConfigSnapshot, expectedParent: number | null): Promise<ProjectionPublishResult> {
    validatePublishInput(snapshot, this.deploymentId)
    if (snapshot.parent_revision !== expectedParent) throw new Error('runtime_config_parent_argument_mismatch')
    return this.activate(snapshot, expectedParent, false)
  }

  async rebuild(snapshot: RuntimeConfigSnapshot): Promise<ProjectionPublishResult> {
    validatePublishInput(snapshot, this.deploymentId)
    const observedActiveRaw = await this.redis.get(runtimeConfigActiveKey(this.deploymentId))
    if (observedActiveRaw != null) {
      const observed = await parsePointer(observedActiveRaw, this.deploymentId, this.verifier)
      if (observed && observed.revision > snapshot.revision) throw new Error('runtime_config_rebuild_rollback_refused')
    }
    return this.activate(snapshot, null, true, observedActiveRaw)
  }

  private async activate(
    snapshot: RuntimeConfigSnapshot,
    expectedCurrent: number | null,
    repair: boolean,
    observedActiveRaw: string | null = null,
  ): Promise<ProjectionPublishResult> {
    const activatedAt = new Date(this.nowMs()).toISOString()
    const hash = snapshotSha256(snapshot)
    const pointer: RuntimeConfigPointer = {
      schema: RUNTIME_CONFIG_POINTER_SCHEMA,
      deployment_id: this.deploymentId,
      revision: snapshot.revision,
      parent_revision: snapshot.parent_revision,
      rollback_of_revision: snapshot.rollback_of_revision ?? null,
      snapshot_sha256: hash,
      committed_at: snapshot.committed_at,
      activated_at: activatedAt,
      authorization_valid_until: new Date(Date.parse(snapshot.committed_at) + snapshot.freshness.authorization_stale_after_ms).toISOString(),
      configuration_valid_until: new Date(Date.parse(snapshot.committed_at) + snapshot.freshness.configuration_stale_after_ms).toISOString(),
      migration: structuredClone(snapshot.migration),
      publication: structuredClone(snapshot.publication),
    }
    const snapshotEnvelope = await signedEnvelope(RUNTIME_CONFIG_SNAPSHOT_ENVELOPE_SCHEMA, snapshot, this.signer)
    const pointerEnvelope = await signedEnvelope(RUNTIME_CONFIG_POINTER_ENVELOPE_SCHEMA, pointer, this.signer)
    const keys = [runtimeConfigActiveKey(this.deploymentId), runtimeConfigSnapshotKey(this.deploymentId, snapshot.revision)]
    const args = repair
      ? [REBUILD_SCRIPT, '2', ...keys, observedActiveRaw ?? '__alloyium_missing__', canonicalJson(snapshotEnvelope), canonicalJson(pointerEnvelope), String(snapshot.revision)]
      : [ACTIVATE_SCRIPT, '2', ...keys, String(expectedCurrent ?? -1), canonicalJson(snapshotEnvelope), canonicalJson(pointerEnvelope)]
    const state = String(await this.redis.send('EVAL', args))
    if (state !== 'activated' && state !== 'idempotent') throw new Error(`runtime_config_activation_failed:${state}`)
    return { revision: snapshot.revision, snapshot_sha256: hash, activated_at: activatedAt, idempotent: state === 'idempotent' }
  }

  async inspectDrift(dbRevision: number | null): Promise<ProjectionDrift> {
    let raw: string | null
    try { raw = await this.redis.get(runtimeConfigActiveKey(this.deploymentId)) } catch {
      return { db_revision: dbRevision, projection_revision: null, drift: true, reason: 'redis-unavailable' }
    }
    if (raw == null) return { db_revision: dbRevision, projection_revision: null, drift: dbRevision != null, reason: 'missing-projection' }
    const pointer = await parsePointer(raw, this.deploymentId, this.verifier)
    if (!pointer) return { db_revision: dbRevision, projection_revision: null, drift: true, reason: 'invalid-pointer' }
    const drift = dbRevision !== pointer.revision
    return { db_revision: dbRevision, projection_revision: pointer.revision, drift, reason: drift ? 'revision-mismatch' : 'in-sync' }
  }
}

type LastKnownGood = {
  snapshot: RuntimeConfigSnapshot
  pointer: RuntimeConfigPointer
  hash: string
  observedAtMs: number
  /** The exact redis envelopes, kept so the durable record replays the projector signature. */
  pointerRaw: string
  snapshotRaw: string
}

type RestoredLastGood =
  | { status: 'none' }
  | { status: 'refused'; reason: string; revision: number | null }
  | { status: 'restored'; cached: LastKnownGood }

export class RedisRuntimeConfigProvider implements RuntimeConfigProvider {
  private readonly configurationTransport: ConfigurationReadTransport | undefined
  private transportDiscoveryRequired = false
  private transportSettings: ConfigurationTransportSettings | null = null
  private lastKnownGood: LastKnownGood | null = null
  private lastAttemptedRevision: number | null = null
  private lastAttemptedHash: string | null = null
  private lastPersistAtMs: number | null = null
  private readonly lastGoodStore: ProjectionLastKnownGoodStore | null
  private readonly onLastGood: (event: ProjectionLastGoodEvent) => void
  private readonly alertAfterMs: number
  private readonly persistRefreshMs: number

  constructor(
    private readonly redis: Pick<RuntimeConfigRedis, 'get'>,
    readonly deploymentId: string,
    private readonly verifier: RuntimeConfigProjectionVerifier,
    private readonly stateStore: ProjectionConsumerStateStore = new MemoryProjectionConsumerStateStore(),
    private readonly nowMs: () => number = Date.now,
    private readonly onIgnore: (event: ProjectionIgnoreEvent) => void = () => {},
    options: RedisRuntimeConfigProviderOptions = {},
  ) {
    this.configurationTransport = options.configurationTransport
    this.lastGoodStore = options.lastGoodStore ?? null
    this.onLastGood = options.onLastGood ?? (() => {})
    this.alertAfterMs = positiveMs(options.alertAfterMs, DEFAULT_LAST_GOOD_ALERT_AFTER_MS)
    this.persistRefreshMs = positiveMs(options.persistRefreshMs, DEFAULT_LAST_GOOD_PERSIST_REFRESH_MS)
  }

  /**
   * Read the projection for one purpose/surface.
   *
   * Plane authority decides what a bus failure costs. A consumer that has never observed its
   * surface in `intersection` or `store` is in `legacy`/`shadow`: the legacy source rules, so
   * every Redis-derived failure (unavailable, unauthenticated, missing, stale) is mapped to
   * `no_projection` and logged, and can never flip the decision. A consumer that DOES hold
   * authority keeps the fail-closed behaviour for untrusted bus CONTENT (an unauthenticated
   * pointer or snapshot, a missing pointer, a replay below the floor): those still deny.
   *
   * R4 carves one case out of the fail-closed set: an UNREADABLE bus is not a deny while a
   * verified snapshot exists, in memory or in the durable last-good record. That path serves the
   * snapshot and logs `projection_stale` at level error once it ages. The only deny left there is
   * `projection_invalid`, for a consumer that never held a verified snapshot.
   *
   * `stateStore.load` and `stateStore.advance` failures are the exception in every mode. They
   * are local durable-integrity failures, not bus content: a consumer that cannot read or
   * advance its own authenticated floor cannot prove it is still in legacy, so it denies.
   */
  async read(options: ProjectionReadOptions = {}): Promise<ProjectionReadResult> {
    // Preserve other consumers' existing migration/fallback contract. Taskboard policy reads
    // require this transport deadline before they can admit any HTTP request.
    if (!options.deadlineRequired) return this.readProjection(options, this.redis)
    // Missing bootstrap connection settings fail immediately, never start an unbounded GET.
    if (!this.configurationTransport) throw new Error('runtime_config_transport_unavailable')
    if (this.transportDiscoveryRequired) {
      // The live timeout must not bound the only read capable of replacing it.
      // Recovery uses validated connection bootstrap settings, then admission
      // re-reads under the authenticated live deadline. Discovery never admits HTTP.
      const discovery = await this.readBoundedProjection(options,
        parseConfigurationTransportSettings(this.configurationTransport.bootstrapSettings()))
      if (!discovery.ok || discovery.telemetry.stale || discovery.telemetry.fallback) return discovery
      this.transportDiscoveryRequired = false
    }
    return this.readBoundedProjection(options,
      parseConfigurationTransportSettings(this.transportSettings ?? this.configurationTransport.bootstrapSettings()))
  }

  private async readBoundedProjection(
    options: NonNullable<Parameters<RedisRuntimeConfigProvider['read']>[0]>,
    settings: ConfigurationTransportSettings,
  ): Promise<ProjectionReadResult> {
    const controller = new AbortController()
    const abort = () => controller.abort(options.signal?.reason)
    if (options.signal?.aborted) abort()
    else options.signal?.addEventListener('abort', abort, { once: true })
    const timer = setTimeout(() => {
      this.transportDiscoveryRequired = true
      controller.abort(new Error('runtime_config_transport_timeout'))
    }, settings.readTimeoutMs)
    let connection: ReturnType<ConfigurationReadTransport['open']> | undefined
    let onAbort = () => {}
    try {
      controller.signal.throwIfAborted()
      connection = this.configurationTransport!.open(controller.signal, settings)
      const expired = new Promise<never>((_, reject) => {
        onAbort = () => reject(new Error('runtime_config_transport_unavailable'))
        controller.signal.addEventListener('abort', onAbort, { once: true })
      })
      const projection = await Promise.race([this.readProjection({ ...options, signal: controller.signal }, connection), expired])
      controller.signal.throwIfAborted()
      if (projection.ok && !projection.telemetry.stale && !projection.telemetry.fallback) {
        const entries = projection.snapshot.config.filter(entry => entry.key === RUNTIME_CONFIG_TRANSPORT_KEY)
        if (entries.length) {
          const entry = entries[0]
          const now = this.nowMs()
          if (entries.length !== 1 || entry.subject_pattern || entry.target_pattern
            || (entry.valid_from && Date.parse(entry.valid_from) > now)
            || (entry.valid_until && Date.parse(entry.valid_until) <= now)) {
            throw new Error('runtime_config_transport_invalid')
          }
          this.transportSettings = parseConfigurationTransportSettings(entry.value)
        } else {
          // Removing the live override returns to the connection bootstrap contract.
          this.transportSettings = null
        }
      }
      return projection
    } finally {
      clearTimeout(timer)
      controller.signal.removeEventListener('abort', onAbort)
      options.signal?.removeEventListener('abort', abort)
      controller.abort()
      connection?.close()
    }
  }

  private async readProjection(
    options: { purpose?: 'authorization' | 'configuration'; surface?: string; project_registry?: boolean; signal?: AbortSignal; requireLiveSource?: true },
    redis: Pick<RuntimeConfigRedis, 'get'>,
  ): Promise<ProjectionReadResult> {
    // One verified revision per read (capture), over the connection that the caller selected.
    return (await this.captureFrom(redis, this.nowMs(), options)).read(options)
  }

  /** Verify one bus revision; retain each surface's independent fallback authority. */
  async capture(now = this.nowMs()): Promise<RuntimeConfigProvider> {
    return this.captureFrom(this.redis, now)
  }

  /**
   * Capture one revision from `redis`. `options` carries only the verification controls (abort
   * signal, live source observation); each read of the returned provider applies its own
   * purpose and surface to the captured result.
   */
  private async captureFrom(
    redis: Pick<RuntimeConfigRedis, 'get'>,
    now: number,
    options: { signal?: AbortSignal; requireLiveSource?: true } = {},
  ): Promise<RuntimeConfigProvider> {
    // structuredClone drops the symbol brand of a verified source observation, so each read
    // gets a copy of the result that keeps the same verified observation object.
    const fixed = (result: ProjectionReadResult): RuntimeConfigProvider => ({ read: async () =>
      result.ok && result.live_source ? { ...structuredClone(result), live_source: result.live_source } : structuredClone(result) })
    let consumerState: ProjectionConsumerState
    try { consumerState = await this.stateStore.load(this.deploymentId) } catch {
      return fixed(failure('projection_invalid', null, null, 'store-unavailable'))
    }
    options.signal?.throwIfAborted()
    const scopedFailure = (reason: string, result: ProjectionReadResult): RuntimeConfigProvider => ({
      read: async (options = {}) => planeAuthorityFor(consumerState, options)
        ? structuredClone(result) : this.ignoreProjection(options, reason),
    })
    let pointerRaw: string | null
    try {
      pointerRaw = await redis.get(runtimeConfigActiveKey(this.deploymentId))
    } catch {
      options.signal?.throwIfAborted()
      return this.captureOutage(now, consumerState)
    }
    options.signal?.throwIfAborted()
    if (pointerRaw == null) {
      // Plane authority outranks cutoverApplies. A surface observed in `intersection` has no
      // `store_surfaces` entry, so the cutover test alone would fall back to legacy for a
      // surface the plane already rules: a deleted pointer must deny there instead.
      return { read: async (options = {}) => {
        const failClosed = cutoverApplies(consumerState, options) || planeAuthorityFor(consumerState, options)
        return failure(failClosed ? 'projection_invalid' : 'no_projection', null, null,
          failClosed ? 'store-unavailable' : 'legacy-fallback')
      } }
    }

    const pointer = await parsePointer(pointerRaw, this.deploymentId, this.verifier)
    if (!pointer) {
      return scopedFailure('unauthenticated_pointer', failure('projection_invalid', null, null, 'store-unavailable'))
    }
    if (pointer.revision < consumerState.revision_floor) {
      return scopedFailure('rollback_below_floor', failure('projection_rollback', pointer.revision, null, 'store-unavailable', pointer.snapshot_sha256))
    }
    let snapshotRaw: string | null
    try {
      snapshotRaw = await redis.get(runtimeConfigSnapshotKey(this.deploymentId, pointer.revision))
    } catch {
      options.signal?.throwIfAborted()
      return this.captureOutage(now, consumerState)
    }
    options.signal?.throwIfAborted()
    if (snapshotRaw == null) {
      return scopedFailure('snapshot_missing', failure('projection_invalid', pointer.revision, null, 'store-unavailable'))
    }

    const snapshot = await parseSnapshot(snapshotRaw, pointer, this.verifier)
    if (!snapshot) {
      return scopedFailure('snapshot_untrusted', failure('projection_invalid', pointer.revision, null, 'store-unavailable'))
    }
    let liveSource: VerifiedSourceObservation | undefined
    if (options.requireLiveSource) {
      try {
        const raw = await redis.get(sourceObservationKey(this.deploymentId))
        const verified = await verifySourceObservation(raw, snapshot, this.verifier, this.nowMs(), consumerState.source_observation_floor_ms ?? 0, JSON.parse(snapshotRaw).key_id)
        if (!verified || await redis.get(runtimeConfigActiveKey(this.deploymentId)) !== pointerRaw) {
          return fixed(failure('projection_invalid', pointer.revision, null, 'store-unavailable'))
        }
        liveSource = verified
      } catch { return fixed(failure('projection_invalid', pointer.revision, null, 'store-unavailable')) }
    }
    options.signal?.throwIfAborted()
    const nextState = stateFromSnapshot(snapshot, consumerState)
    if (liveSource) nextState.source_observation_floor_ms = liveSource.observed_at_ms
    try { await this.stateStore.advance(this.deploymentId, nextState) } catch {
      return fixed(failure('projection_invalid', pointer.revision, null, 'store-unavailable', pointer.snapshot_sha256))
    }
    options.signal?.throwIfAborted()
    this.lastKnownGood = { snapshot, pointer, hash: pointer.snapshot_sha256, observedAtMs: now, pointerRaw, snapshotRaw }
    await this.persistLastKnownGood(this.lastKnownGood)
    options.signal?.throwIfAborted()
    // advance merges with the shared floor; another process may have won with a newer revision
    // while this request was verifying or persisting its candidate. Never serve that older one.
    let latest: ProjectionConsumerState
    try { latest = await this.stateStore.load(this.deploymentId) } catch {
      return fixed(failure('projection_invalid', pointer.revision, null, 'store-unavailable'))
    }
    options.signal?.throwIfAborted()
    if (pointer.revision < latest.revision_floor) {
      return fixed(failure('projection_rollback', pointer.revision, null, 'store-unavailable', pointer.snapshot_sha256))
    }
    if (liveSource && (liveSource.observed_at_ms < (latest.source_observation_floor_ms ?? 0)
      || await redis.get(runtimeConfigActiveKey(this.deploymentId)) !== pointerRaw)) {
      return fixed(failure('projection_rollback', pointer.revision, null, 'store-unavailable', pointer.snapshot_sha256))
    }
    return fixed({
      ok: true,
      snapshot,
      ...(liveSource ? { live_source: liveSource } : {}),
      telemetry: telemetry({
        dbRevision: pointer.revision,
        projectionRevision: pointer.revision,
        effectiveRevision: pointer.revision,
        stale: false,
        fallback: false,
        source: 'redis',
        propagationLatencyMs: safeDifference(Date.parse(pointer.activated_at), Date.parse(pointer.committed_at)),
        projectionSha256: pointer.snapshot_sha256,
        staleAgeMs: 0,
      }),
    })
  }

  private captureOutage(now: number, state: ProjectionConsumerState): RuntimeConfigProvider {
    const cached = this.lastKnownGood
    let verified: Promise<ProjectionReadResult> | undefined
    return { read: async (options = {}) => {
      if (!planeAuthorityFor(state, options)) {
        const stale = cached && Math.max(0, now - cached.observedAtMs) > projectionStaleAfterMs(cached.snapshot, options.purpose ?? 'authorization')
        return this.ignoreProjection(options, stale ? 'last_known_good_stale' : 'redis_unavailable')
      }
      verified ??= this.fromLastKnownGood(options, now, 'redis_unavailable', true, state, cached)
      return structuredClone(await verified)
    } }
  }

  clearLastKnownGood(): void { this.lastKnownGood = null }

  /**
   * Map a Redis-derived failure to the legacy fallback while the consumer holds no plane
   * authority, and say so loudly. The returned telemetry is byte-identical to the
   * pointer-absent path on purpose: nothing read from the bus may influence a legacy decision.
   */
  private ignoreProjection(
    options: { purpose?: 'authorization' | 'configuration'; surface?: string; project_registry?: boolean },
    reason: string,
  ): ProjectionReadResult {
    this.onIgnore({
      event: UNTRUSTED_PROJECTION_IGNORE_REASONS.has(reason) ? 'untrusted_projection_ignored' : 'projection_read_ignored',
      level: 'warn',
      deployment_id: this.deploymentId,
      purpose: options.purpose ?? 'authorization',
      surface: options.surface ?? null,
      project_registry: options.project_registry === true,
      reason,
      revision: this.lastKnownGood?.snapshot.revision ?? null,
    })
    return failure('no_projection', null, null, 'legacy-fallback')
  }

  private async fromLastKnownGood(
    options: { purpose?: 'authorization' | 'configuration'; surface?: string; project_registry?: boolean },
    now: number,
    unavailableReason: 'redis_unavailable',
    planeAuthority: boolean,
    consumerState: ProjectionConsumerState,
    capturedCache: LastKnownGood | null = this.lastKnownGood,
  ): Promise<ProjectionReadResult> {
    const purpose = options.purpose ?? 'authorization'
    // No plane authority: neither a fresh nor a stale cache may decide anything, so this path
    // does not serve the cache at all and it never reads the durable file. The reason
    // distinguishes "the bus is down" from "the bus is down and what we cached has aged past the
    // bound" -- both are ignored, only the log differs.
    const cached = capturedCache
    if (!planeAuthority) {
      const stale = cached !== null
        && Math.max(0, now - cached.observedAtMs) > projectionStaleAfterMs(cached.snapshot, purpose)
      // The options object is passed through, so the log line still names the surface or the
      // project registry the read was for.
      return this.ignoreProjection(options, stale ? 'last_known_good_stale' : unavailableReason)
    }
    // Plane authority. The bus is unreadable, so the only question left is whether a VERIFIED
    // snapshot exists: memory first (freshest), then the durable record a restart left behind.
    let restored = cached && cached.snapshot.revision === consumerState.revision_floor ? cached : null
    if (!restored) {
      const durable = await this.readDurableLastKnownGood(consumerState)
      if (durable.status === 'refused') {
        // A present-but-unauthenticated record is refused loudly. Treating it as "absent" would
        // deny the request with no line an operator could trace. R4 acceptance 5.
        this.onLastGood({
          event: 'projection_last_good_refused',
          level: 'error',
          deployment_id: this.deploymentId,
          reason: durable.reason,
          revision: durable.revision,
          effect: 'denying: the durable last-good snapshot is not trusted',
        })
        if (durable.reason === 'rollback_below_floor') {
          return failure('projection_rollback', durable.revision, null, 'store-unavailable')
        }
        return failure('projection_invalid', null, null, 'store-unavailable')
      }
      if (durable.status === 'restored') restored = durable.cached
    }
    // The only deny left on this path: no verified snapshot ever existed. R4 acceptance 4.
    if (!restored) return failure(cached && cached.snapshot.revision < consumerState.revision_floor
      ? 'projection_rollback' : 'projection_invalid', cached?.snapshot.revision ?? null, null, 'store-unavailable')

    // File verification can yield while another process advances the shared anchor. Reload at
    // the serving boundary too; a cached candidate that fell behind gets one durable retry.
    let latest: ProjectionConsumerState
    try { latest = await this.stateStore.load(this.deploymentId) } catch {
      return failure('projection_invalid', null, null, 'store-unavailable')
    }
    if (restored.snapshot.revision < latest.revision_floor) {
      const durable = await this.readDurableLastKnownGood(latest)
      if (durable.status !== 'restored') return failure('projection_rollback', restored.snapshot.revision, null, 'store-unavailable')
      restored = durable.cached
    }
    try { latest = await this.stateStore.load(this.deploymentId) } catch {
      return failure('projection_invalid', null, null, 'store-unavailable')
    }
    if (restored.snapshot.revision !== latest.revision_floor) {
      return failure(restored.snapshot.revision < latest.revision_floor ? 'projection_rollback' : 'projection_invalid',
        restored.snapshot.revision, null, 'store-unavailable')
    }

    const age = Math.max(0, now - restored.observedAtMs)
    const bound = projectionStaleAfterMs(restored.snapshot, purpose)
    // Serve the snapshot and alert. Two thresholds raise the same error line: the snapshot's own
    // freshness bound (fleet-roster 8.4) and the operator's 10-minute alert threshold, because a
    // snapshot whose bound is longer than that must still page before it is an hour old. Neither
    // threshold may deny.
    const pastBound = age > bound
    if (pastBound || age >= this.alertAfterMs) {
      this.onLastGood({
        event: 'projection_stale',
        level: 'error',
        deployment_id: this.deploymentId,
        purpose,
        surface: options.surface ?? null,
        project_registry: options.project_registry === true,
        reason: 'last_good_age_exceeded',
        alert_trigger: pastBound ? 'freshness_bound' : 'alert_threshold',
        revision: restored.snapshot.revision,
        stale_age_ms: age,
        freshness_bound_ms: bound,
        alert_after_ms: this.alertAfterMs,
        observed_at: new Date(restored.observedAtMs).toISOString(),
        source: 'last-known-good',
        projection_sha256: restored.hash,
        effect: 'serving the last verified snapshot; the request is not denied',
      })
    }
    return {
      ok: true,
      snapshot: restored.snapshot,
      telemetry: telemetry({
        dbRevision: restored.snapshot.revision,
        projectionRevision: null,
        effectiveRevision: restored.snapshot.revision,
        stale: true,
        fallback: true,
        source: 'last-known-good',
        propagationLatencyMs: safeDifference(Date.parse(restored.pointer.activated_at), Date.parse(restored.pointer.committed_at)),
        projectionSha256: restored.hash,
        staleAgeMs: age,
      }),
    }
  }

  /**
   * Verify a durable record with BOTH available layers: the file layer already checked its local
   * HMAC before this runs, and the projector envelopes are re-verified here against the trust
   * document. A record the consumer could not have read from the bus today is refused.
   */
  private async readDurableLastKnownGood(consumerState: ProjectionConsumerState): Promise<RestoredLastGood> {
    if (!this.lastGoodStore) return { status: 'none' }
    let record: ProjectionLastKnownGoodRecord | null
    try {
      record = await this.lastGoodStore.load(this.deploymentId)
    } catch (error) {
      return { status: 'refused', reason: lastGoodFailureCode(error), revision: null }
    }
    if (!record) return { status: 'none' }
    if (record.schema !== RUNTIME_CONFIG_LAST_GOOD_SCHEMA || record.deployment_id !== this.deploymentId) {
      return { status: 'refused', reason: 'record_schema_or_deployment_mismatch', revision: null }
    }
    if (!Number.isInteger(record.observed_at_ms) || record.observed_at_ms <= 0) {
      return { status: 'refused', reason: 'record_observation_invalid', revision: null }
    }
    const pointer = await parsePointer(record.pointer_raw, this.deploymentId, this.verifier)
    if (!pointer) return { status: 'refused', reason: 'unauthenticated_pointer', revision: null }
    const snapshot = await parseSnapshot(record.snapshot_raw, pointer, this.verifier)
    if (!snapshot) return { status: 'refused', reason: 'snapshot_untrusted', revision: pointer.revision }
    // The monotonic floor is the replay guard. It is the same source the pointer path uses, so a
    // restored record can never walk a consumer back below a revision it has already trusted.
    if (pointer.revision < consumerState.revision_floor) {
      return { status: 'refused', reason: 'rollback_below_floor', revision: pointer.revision }
    }
    // A durable record is recovery evidence, not authority to advance the independent anchor.
    // Requiring equality is the smaller protocol-preserving choice: only the ordinary verified
    // Redis path may advance state, and it does so before publishing any candidate.
    if (pointer.revision > consumerState.revision_floor) {
      return { status: 'refused', reason: 'record_ahead_of_anchor', revision: pointer.revision }
    }
    return {
      status: 'restored',
      cached: { snapshot, pointer, hash: pointer.snapshot_sha256, observedAtMs: record.observed_at_ms, pointerRaw: record.pointer_raw, snapshotRaw: record.snapshot_raw },
    }
  }

  /**
   * Persist the record at most once per refresh window. A failure never fails the read: the read
   * already answered, and the durable file is the next restart's safety net, so the error is loud
   * and the next read retries after the window.
   */
  private async persistLastKnownGood(cached: LastKnownGood): Promise<void> {
    if (!this.lastGoodStore) return
    const now = this.nowMs()
    const unchanged = this.lastAttemptedRevision === cached.snapshot.revision && this.lastAttemptedHash === cached.hash
    if (unchanged && this.lastPersistAtMs !== null && now - this.lastPersistAtMs < this.persistRefreshMs) return
    this.lastAttemptedRevision = cached.snapshot.revision
    this.lastAttemptedHash = cached.hash
    this.lastPersistAtMs = now
    try {
      await this.lastGoodStore.save({
        schema: RUNTIME_CONFIG_LAST_GOOD_SCHEMA,
        deployment_id: this.deploymentId,
        pointer_raw: cached.pointerRaw,
        snapshot_raw: cached.snapshotRaw,
        observed_at_ms: cached.observedAtMs,
      })
    } catch (error) {
      // Retry after the window, not on every read: a full disk must not turn the hot path into a
      // write storm or a log flood.
      this.onLastGood({
        event: 'projection_last_good_persist_failed',
        level: 'error',
        deployment_id: this.deploymentId,
        revision: cached.snapshot.revision,
        error: lastGoodFailureCode(error),
        effect: 'the durable snapshot is not updated; a restart during a bus outage can deny',
      })
    }
  }
}

async function signedEnvelope<T>(schema: SignedEnvelope<T>['schema'], payload: T, signer: RuntimeConfigProjectionSigner): Promise<SignedEnvelope<T>> {
  const unsigned = { schema, alg: 'Ed25519' as const, key_id: signer.keyId, payload }
  return { ...unsigned, signature: await signer.sign(canonicalJson(unsigned)) }
}

export async function parsePointer(raw: string, deploymentId: string, verifier: RuntimeConfigProjectionVerifier): Promise<RuntimeConfigPointer | null> {
  const envelope = parseEnvelope<RuntimeConfigPointer>(raw, RUNTIME_CONFIG_POINTER_ENVELOPE_SCHEMA)
  if (!envelope || !await verifyEnvelope(envelope, verifier)) return null
  const value = envelope.payload
  if (value?.schema !== RUNTIME_CONFIG_POINTER_SCHEMA || value.deployment_id !== deploymentId) return null
  if (!Number.isInteger(value.revision) || value.revision < 1) return null
  if (!(value.parent_revision == null || Number.isInteger(value.parent_revision))) return null
  if (!(value.rollback_of_revision == null || Number.isInteger(value.rollback_of_revision))) return null
  if (!/^[a-f0-9]{64}$/.test(value.snapshot_sha256 ?? '')) return null
  if (![value.committed_at, value.activated_at, value.authorization_valid_until, value.configuration_valid_until].every(validDate)) return null
  return value
}

export async function parseSnapshot(raw: string, pointer: RuntimeConfigPointer, verifier: RuntimeConfigProjectionVerifier): Promise<RuntimeConfigSnapshot | null> {
  const envelope = parseEnvelope<RuntimeConfigSnapshot>(raw, RUNTIME_CONFIG_SNAPSHOT_ENVELOPE_SCHEMA)
  if (!envelope || !await verifyEnvelope(envelope, verifier)) return null
  const value = envelope.payload
  if (value?.schema !== RUNTIME_CONFIG_SNAPSHOT_SCHEMA || value.deployment_id !== pointer.deployment_id || value.revision !== pointer.revision) return null
  if (value.parent_revision !== pointer.parent_revision || (value.rollback_of_revision ?? null) !== pointer.rollback_of_revision) return null
  if (canonicalJson(value.migration) !== canonicalJson(pointer.migration)) return null
  if (canonicalJson(value.publication) !== canonicalJson(pointer.publication)) return null
  if (value.committed_at !== pointer.committed_at || validateRuntimeConfigSnapshot(value).length) return null
  if (snapshotSha256(value) !== pointer.snapshot_sha256) return null
  return value
}

function parseEnvelope<T>(raw: string, schema: SignedEnvelope<T>['schema']): SignedEnvelope<T> | null {
  let value: any
  try { value = JSON.parse(raw) } catch { return null }
  if (value?.schema !== schema || value.alg !== 'Ed25519' || !/^[a-z0-9][a-z0-9._-]{0,127}$/.test(value.key_id ?? '')) return null
  if (!value.payload || typeof value.payload !== 'object' || typeof value.signature !== 'string') return null
  return value as SignedEnvelope<T>
}

async function verifyEnvelope<T>(envelope: SignedEnvelope<T>, verifier: RuntimeConfigProjectionVerifier): Promise<boolean> {
  const { signature, ...unsigned } = envelope
  return verifier.verify(envelope.key_id, canonicalJson(unsigned), signature)
}

function failure(
  reason: Extract<ProjectionReadResult, { ok: false }>['reason'],
  projectionRevision: number | null,
  staleAgeMs: number | null,
  source: ProjectionTelemetry['source'],
  hash: string | null = null,
): ProjectionReadResult {
  return {
    ok: false,
    reason,
    telemetry: telemetry({
      dbRevision: null,
      projectionRevision,
      effectiveRevision: null,
      stale: reason === 'projection_stale',
      fallback: source === 'last-known-good' || source === 'legacy-fallback',
      source,
      propagationLatencyMs: null,
      projectionSha256: hash,
      staleAgeMs,
    }),
  }
}

function telemetry(input: {
  dbRevision: number | null
  projectionRevision: number | null
  effectiveRevision: number | null
  stale: boolean
  fallback: boolean
  source: ProjectionTelemetry['source']
  propagationLatencyMs: number | null
  projectionSha256: string | null
  staleAgeMs: number | null
}): ProjectionTelemetry {
  return {
    db_revision: input.dbRevision,
    projection_revision: input.projectionRevision,
    effective_revision: input.effectiveRevision,
    stale: input.stale,
    fallback: input.fallback,
    source: input.source,
    propagation_latency_ms: input.propagationLatencyMs,
    projection_sha256: input.projectionSha256,
    stale_age_ms: input.staleAgeMs,
  }
}

function validatePublishInput(snapshot: RuntimeConfigSnapshot, deploymentId: string): void {
  const errors = validateRuntimeConfigPublication(snapshot)
  if (errors.length) throw new Error(`runtime_config_invalid:${errors.join(',')}`)
  if (snapshot.deployment_id !== deploymentId) throw new Error('runtime_config_deployment_mismatch')
}

function emptyConsumerState(): ProjectionConsumerState {
  return { revision_floor: 0, store_surfaces: [], project_registry_store: false, plane_surfaces: [], project_registry_plane: false }
}

function mergeConsumerState(left: ProjectionConsumerState, right: ProjectionConsumerState): ProjectionConsumerState {
  const merged: ProjectionConsumerState = {
    revision_floor: Math.max(left.revision_floor, right.revision_floor),
    store_surfaces: [...new Set([...left.store_surfaces, ...right.store_surfaces])].sort(),
    project_registry_store: left.project_registry_store || right.project_registry_store,
    // Authority is monotonic, the same ratchet as store_surfaces: once a consumer has seen a
    // surface ruled by the plane it never forgets, so it cannot be talked back into legacy by a
    // rewritten snapshot. Returning a surface to legacy needs a fresh consumer state.
    plane_surfaces: [...new Set([...(left.plane_surfaces ?? []), ...(right.plane_surfaces ?? [])])].sort(),
    project_registry_plane: (left.project_registry_plane ?? false) || (right.project_registry_plane ?? false),
  }
  const observedFloor = Math.max(left.source_observation_floor_ms ?? 0, right.source_observation_floor_ms ?? 0)
  if (observedFloor > 0) merged.source_observation_floor_ms = observedFloor
  // "Unmarked" is monotonic too: a later state that happens to name its modes cannot prove the
  // older file had no other authority, so it may not clear the marker. The merge must also
  // detect the pre-upgrade shape itself, because it is what fills in the missing plane fields.
  const unmarked = (side: ProjectionConsumerState): boolean =>
    side.unmarked_plane_authority === true || (side.plane_surfaces === undefined && side.revision_floor > 0)
  if (unmarked(left) || unmarked(right)) merged.unmarked_plane_authority = true
  return merged
}

function stateFromSnapshot(snapshot: RuntimeConfigSnapshot, previous: ProjectionConsumerState): ProjectionConsumerState {
  const surfaces = Object.entries(snapshot.migration.surfaces)
  return mergeConsumerState(previous, {
    revision_floor: snapshot.revision,
    store_surfaces: surfaces.filter(([, mode]) => mode === 'store').map(([surface]) => surface),
    project_registry_store: snapshot.migration.project_registry === 'store',
    plane_surfaces: surfaces.filter(([, mode]) => mode === 'intersection' || mode === 'store').map(([surface]) => surface),
    project_registry_plane: snapshot.migration.project_registry === 'intersection' || snapshot.migration.project_registry === 'store',
  })
}

/**
 * Whether this consumer must treat the plane as authoritative for the requested surface or
 * project registry. True once a trusted snapshot has put that target in `intersection` or
 * `store`. The `|| store_*` terms keep consumers that already cut over fail-closed after this
 * upgrade, when their persisted state predates `plane_surfaces`.
 *
 * A state file that predates the mode markers and carries a revision floor above zero counts as
 * authority for every target: it proves a trusted snapshot was read, but not which targets the
 * plane ruled. Reading it as "no authority" would widen access, so it stays fail closed.
 */
export function planeAuthorityFor(
  state: ProjectionConsumerState,
  options: { surface?: string; project_registry?: boolean },
): boolean {
  if (state.unmarked_plane_authority === true) return true
  if (state.plane_surfaces === undefined && state.project_registry_plane === undefined && state.revision_floor > 0) return true
  if (options.project_registry) return state.project_registry_plane === true || state.project_registry_store === true
  if (options.surface) {
    return (state.plane_surfaces ?? []).includes('*') || (state.plane_surfaces ?? []).includes(options.surface)
      || (state.store_surfaces ?? []).includes('*') || (state.store_surfaces ?? []).includes(options.surface)
  }
  return (state.plane_surfaces ?? []).length > 0 || (state.store_surfaces ?? []).length > 0
    || state.project_registry_plane === true || state.project_registry_store === true
}

function cutoverApplies(state: ProjectionConsumerState, options: { surface?: string; project_registry?: boolean }): boolean {
  if (options.project_registry) return state.project_registry_store
  return options.surface ? state.store_surfaces.includes('*') || state.store_surfaces.includes(options.surface) : state.revision_floor > 0
}

function positiveMs(value: number | undefined, fallback: number): number {
  return Number.isInteger(value) && Number(value) > 0 && Number(value) <= 2_147_483_647 ? Number(value) : fallback
}

function projectionStaleAfterMs(snapshot: RuntimeConfigSnapshot, purpose: 'authorization' | 'configuration'): number {
  return purpose === 'authorization'
    ? snapshot.freshness.authorization_stale_after_ms
    : snapshot.freshness.configuration_stale_after_ms
}

function safeDifference(later: number, earlier: number): number | null {
  return Number.isFinite(later) && Number.isFinite(earlier) ? Math.max(0, later - earlier) : null
}

function validDate(value: unknown): value is string {
  return typeof value === 'string' && Number.isFinite(Date.parse(value))
}

// Store implementations may throw operating-system errors or strings containing paths or ACLs.
// Only the local store's fixed refusal codes are safe to publish.
function lastGoodFailureCode(error: unknown): string {
  const allowed = new Set([
    'runtime_config_last_good_lock_timeout', 'runtime_config_last_good_revision_conflict',
    'runtime_config_last_good_unreadable', 'runtime_config_last_good_unsafe_file',
    'runtime_config_last_good_too_large', 'runtime_config_last_good_depth_exceeded',
    'runtime_config_last_good_invalid', 'runtime_config_last_good_key_missing',
    'runtime_config_last_good_key_invalid', 'runtime_config_last_good_hmac_invalid',
    'runtime_config_last_good_deployment_mismatch',
  ])
  const code = error && typeof error === 'object' && 'code' in error ? error.code : null
  return typeof code === 'string' && allowed.has(code) ? code : 'runtime_config_last_good_store_unavailable'
}
