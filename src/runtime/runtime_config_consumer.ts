import { RedisClient } from 'bun'
import {
  RuntimeConfigResolver,
  bindDirectRequester,
  canonicalJson,
  type RuntimeAuthorizationDecision,
  type RuntimeConfigObservation,
} from './runtime_config_plane.ts'
import { createHmac, randomBytes, randomUUID, timingSafeEqual } from 'node:crypto'
import { link, lstat, mkdir, open, readFile, readdir, readlink, rename, rmdir, statfs, unlink, writeFile, type FileHandle } from 'node:fs/promises'
import { constants } from 'node:fs'
import { basename, dirname, join } from 'node:path'
import { hostname } from 'node:os'
import { setTimeout as delay } from 'node:timers/promises'
import {
  DEFAULT_LAST_GOOD_ALERT_AFTER_MS,
  RUNTIME_CONFIG_LAST_GOOD_SCHEMA,
  RedisRuntimeConfigProvider,
  parseConfigurationTransportRedisUrl,
  type ConfigurationReadTransport,
  type ProjectionConsumerState,
  type ProjectionConsumerStateStore,
  type ProjectionIgnoreEvent,
  type ProjectionLastGoodEvent,
  type ProjectionLastKnownGoodRecord,
  type ProjectionLastKnownGoodStore,
  type RuntimeConfigRedis,
} from './runtime_config_projection.ts'
import { FileRuntimeConfigProjectionVerifier, runtimeConfigCryptoHoldTimeoutMs, runtimeConfigDeploymentId } from './runtime_config_trust.ts'
import {
  currentProcessIncarnation, incarnationEnded, parseProcessIncarnation, processHostFacts, type ProcessIncarnation,
} from './process_incarnation.ts'

export type RuntimeCapabilityDecision = {
  allowed: boolean
  reason: RuntimeAuthorizationDecision['reason'] | 'legacy'
  decision_source: 'runtime-config' | 'legacy'
  rule_id: string | null
  wildcard_match: boolean
  effective_revision: number | null
  stale: boolean
  fallback: boolean
}

const resolverCache = new WeakMap<object, Map<string, RuntimeConfigResolver>>()

const CONSUMER_STATE_SCHEMA = 'alloyium.runtime-config.consumer-state.v1' as const
const CONSUMER_ANCHOR_SCHEMA = 'alloyium.runtime-config.consumer-anchor.v1' as const
const CONSUMER_ANCHOR_KEY_SCHEMA = 'alloyium.runtime-config.consumer-anchor-key.v1' as const

type ConsumerStateEnvelope = {
  schema: typeof CONSUMER_STATE_SCHEMA
  states: Record<string, ProjectionConsumerState>
  hmac_sha256: string
}

type ConsumerAnchorEnvelope = {
  schema: typeof CONSUMER_ANCHOR_SCHEMA
  states: Record<string, ProjectionConsumerState>
  hmac_sha256: string
}

type ConsumerAnchorKeyRing = {
  schema: typeof CONSUMER_ANCHOR_KEY_SCHEMA
  current_key_b64: string
  previous_key_b64?: string
}

export type FileProjectionConsumerStateStoreOptions = {
  anchorPath?: string
  anchorKeyPath?: string
  allowBootstrap?: boolean
  /** For a local volume shared between separate container PID namespaces. */
  withAnchorLock?: <T>(anchor: string, timeoutMs: number, operation: () => Promise<T>) => Promise<T>
  lockTimeoutMs?: number
  lockRetryMs?: number
}

export class FileProjectionConsumerStateStore implements ProjectionConsumerStateStore {
  private pending: Promise<void> = Promise.resolve()
  private readonly anchorPath: string
  private readonly anchorKeyPath: string
  private readonly allowBootstrap: boolean
  private readonly withAnchorLock: FileProjectionConsumerStateStoreOptions['withAnchorLock']
  private readonly lockTimeoutMs: number
  private readonly lockRetryMs: number

  constructor(private readonly path: string, private readonly keyPath: string, options: FileProjectionConsumerStateStoreOptions = {}) {
    this.anchorPath = options.anchorPath ?? `${path}.anchor`
    this.anchorKeyPath = options.anchorKeyPath ?? `${keyPath}.anchor`
    this.allowBootstrap = options.allowBootstrap ?? true
    this.withAnchorLock = options.withAnchorLock
    this.lockTimeoutMs = positiveInteger(options.lockTimeoutMs, 10_000)
    this.lockRetryMs = positiveInteger(options.lockRetryMs, 10)
  }

  async load(deploymentId: string): Promise<ProjectionConsumerState> {
    return this.withLock(async () => {
      const authenticated = await this.readAndHealAuthenticatedState()
      const selected = authenticated.states[deploymentId]
      if (selected == null) return { revision_floor: 0, store_surfaces: [], project_registry_store: false, plane_surfaces: [], project_registry_plane: false }
      if (!validProjectionState(selected)) throw new Error('runtime_config_consumer_state_invalid')
      // An enrolled file written before the plane-authority fields existed must still load, as
      // "no plane authority". Rejecting it would turn a schema upgrade into a deny path.
      return normalizeProjectionState(selected)
    })
  }

  async enroll(options: { create?: boolean } = {}): Promise<void> {
    await this.withLock(async () => {
      await this.readAndHealAuthenticatedState(options.create === true)
    })
  }

  async advance(deploymentId: string, state: ProjectionConsumerState): Promise<void> {
    const operation = this.pending.then(async () => {
      await this.withLock(async () => {
        const authenticated = await this.readAndHealAuthenticatedState()
        const all = authenticated.states
        const current = validProjectionState(all[deploymentId]) ? all[deploymentId] : { revision_floor: 0, store_surfaces: [], project_registry_store: false, plane_surfaces: [], project_registry_plane: false }
        const merged = mergeProjectionState(current, state)
        // A repeated read adds no authority and needs no new anchor/key pair. Keep
        // steady-state reads cheap while serializing every monotonic state change.
        if (canonicalJson(current) === canonicalJson(merged)) return
        all[deploymentId] = merged
        // Publish the independent anchor first. A crash between these writes can
        // leave the ordinary state behind, but it can never lower the floor.
        await this.rotateAnchor(all, authenticated.anchorKey)
        await this.writeEnvelope(this.path, signConsumerState(all, authenticated.stateKey))
      })
    })
    this.pending = operation.catch(() => {})
    return operation
  }

  private async readAndHealAuthenticatedState(explicitEnrollment = false): Promise<{ states: Record<string, ProjectionConsumerState>; stateKey: Buffer; anchorKey: Buffer }> {
    const present = await Promise.all([
      filePresent(this.anchorPath),
      filePresent(this.anchorKeyPath),
      filePresent(this.path),
      filePresent(this.keyPath),
    ])
    const freshEnrollment = present.every((value) => !value)
    if (freshEnrollment) {
      if (!this.allowBootstrap && !explicitEnrollment) throw new Error('runtime_config_consumer_anchor_missing')
      const anchorKeys = await this.readOrCreateAnchorKeyRing(true)
      const stateKey = await this.readOrCreateKey(this.keyPath, 'runtime_config_consumer_state_key_missing', true)
      await this.writeEnvelope(this.anchorPath, signConsumerAnchor({}, anchorKeys.current))
      await this.writeEnvelope(this.path, signConsumerState({}, stateKey))
      return { states: {}, stateKey, anchorKey: anchorKeys.current }
    }

    // Enrollment artifacts are one set. Partial anchor loss can never authorize
    // a new anchor from replayable local state.
    if (!present[0]) throw new Error('runtime_config_consumer_anchor_missing')
    if (!present[1]) throw new Error('runtime_config_consumer_anchor_key_missing')
    const anchorKeys = await this.readOrCreateAnchorKeyRing(false)
    const authenticatedAnchor = await this.readAnchor(anchorKeys)
    if (!authenticatedAnchor) throw new Error('runtime_config_consumer_anchor_missing')
    const anchor = authenticatedAnchor.envelope
    const state = await this.readState(true)

    // The anchor is the external monotonic source. Replayed local state can add
    // authority only in the increasing direction.
    const stateKey = state?.key ?? await this.replaceStateKey()
    const states = mergeProjectionStates(anchor.states, state?.states ?? {})
    if (!state || canonicalJson(state.states) !== canonicalJson(states)) {
      await this.writeEnvelope(this.path, signConsumerState(states, stateKey))
    }
    if (canonicalJson(anchor.states) !== canonicalJson(states)) {
      await this.writeEnvelope(this.anchorPath, signConsumerAnchor(states, anchorKeys.current))
    } else if (authenticatedAnchor.key === 'previous') {
      await this.writeEnvelope(this.anchorPath, signConsumerAnchor(states, anchorKeys.current))
    }
    if (anchorKeys.previous) await this.writeAnchorKeyRing({ current: anchorKeys.current })
    return { states, stateKey, anchorKey: anchorKeys.current }
  }

  private async readState(anchorCanRecover: boolean): Promise<{ states: Record<string, ProjectionConsumerState>; key: Buffer } | null> {
    let key: Buffer
    try {
      key = parseStateKey(await readFile(this.keyPath, 'utf8'))
    } catch (error: any) {
      if (error?.code === 'ENOENT') {
        if (anchorCanRecover) return null
        try {
          await readFile(this.path, 'utf8')
          throw new Error('runtime_config_consumer_state_key_missing')
        } catch (stateError: any) {
          if (stateError?.code === 'ENOENT') return null
          throw stateError
        }
      }
      throw error
    }
    let raw: string
    try {
      raw = await readFile(this.path, 'utf8')
    } catch (error: any) {
      if (error?.code === 'ENOENT') return null
      throw error
    }
    const envelope = parseConsumerStateEnvelope(raw)
    if (!envelope || !consumerStateMacValid(envelope, key)) throw new Error('runtime_config_consumer_state_invalid')
    return { states: structuredClone(envelope.states), key }
  }

  private async readAnchor(keys: { current: Buffer; previous?: Buffer }): Promise<{ envelope: ConsumerAnchorEnvelope; key: 'current' | 'previous' } | null> {
    let raw: string
    try {
      raw = await readFile(this.anchorPath, 'utf8')
    } catch (error: any) {
      if (error?.code === 'ENOENT') return null
      throw error
    }
    const envelope = parseConsumerAnchorEnvelope(raw)
    if (!envelope) throw new Error('runtime_config_consumer_anchor_invalid')
    if (consumerAnchorMacValid(envelope, keys.current)) return { envelope: structuredClone(envelope), key: 'current' }
    if (keys.previous && consumerAnchorMacValid(envelope, keys.previous)) return { envelope: structuredClone(envelope), key: 'previous' }
    throw new Error('runtime_config_consumer_anchor_invalid')
  }

  private async readOrCreateAnchorKeyRing(allowCreate: boolean): Promise<{ current: Buffer; previous?: Buffer }> {
    try {
      const raw = await readFile(this.anchorKeyPath, 'utf8')
      const parsed = parseConsumerAnchorKeyRing(raw)
      if (parsed) return parsed
      // Upgrade the original one-key format without weakening existing anchors.
      return { current: parseStateKey(raw) }
    } catch (error: any) {
      if (error?.code !== 'ENOENT') throw error
      if (!allowCreate) throw new Error('runtime_config_consumer_anchor_key_missing')
      const current = randomBytes(32)
      await this.writeAnchorKeyRing({ current })
      return { current }
    }
  }

  private async rotateAnchor(states: Record<string, ProjectionConsumerState>, current: Buffer): Promise<void> {
    const next = randomBytes(32)
    // The temporary two-key ring makes every crash point recoverable. Once the
    // new envelope is durable, dropping the previous key makes an older pair of
    // authenticated state + anchor envelopes unusable.
    await this.writeAnchorKeyRing({ current: next, previous: current })
    await this.writeEnvelope(this.anchorPath, signConsumerAnchor(states, next))
    await this.writeAnchorKeyRing({ current: next })
  }

  private async writeAnchorKeyRing(keys: { current: Buffer; previous?: Buffer }): Promise<void> {
    const ring: ConsumerAnchorKeyRing = {
      schema: CONSUMER_ANCHOR_KEY_SCHEMA,
      current_key_b64: keys.current.toString('base64'),
      ...(keys.previous ? { previous_key_b64: keys.previous.toString('base64') } : {}),
    }
    await this.writeAtomic(this.anchorKeyPath, `${canonicalJson(ring)}\n`)
  }

  private async readOrCreateKey(path: string, missingError: string, allowCreate = this.allowBootstrap): Promise<Buffer> {
    try {
      return parseStateKey(await readFile(path, 'utf8'))
    } catch (error: any) {
      if (error?.code !== 'ENOENT') throw error
      if (!allowCreate) throw new Error(missingError)
      await mkdir(dirname(path), { recursive: true, mode: 0o700 })
      const key = randomBytes(32)
      try {
        await writeFile(path, `${key.toString('base64')}\n`, { flag: 'wx', mode: 0o600 })
        return key
      } catch (writeError: any) {
        if (writeError?.code === 'EEXIST') return parseStateKey(await readFile(path, 'utf8'))
        throw writeError
      }
    }
  }

  private async replaceStateKey(): Promise<Buffer> {
    await mkdir(dirname(this.keyPath), { recursive: true, mode: 0o700 })
    const key = randomBytes(32)
    const temporary = `${this.keyPath}.${process.pid}.${randomUUID()}.tmp`
    try {
      await writeFile(temporary, `${key.toString('base64')}\n`, { mode: 0o600 })
      await rename(temporary, this.keyPath)
    } finally {
      await unlink(temporary).catch(() => {})
    }
    return key
  }

  private async writeEnvelope(path: string, envelope: ConsumerStateEnvelope | ConsumerAnchorEnvelope): Promise<void> {
    await this.writeAtomic(path, `${canonicalJson(envelope)}\n`)
  }

  private async writeAtomic(path: string, contents: string): Promise<void> {
    await mkdir(dirname(path), { recursive: true, mode: 0o700 })
    const temporary = `${path}.${process.pid}.${randomUUID()}.tmp`
    try {
      await writeFile(temporary, contents, { mode: 0o600 })
      await rename(temporary, path)
    } finally {
      await unlink(temporary).catch(() => {})
    }
  }

  private async withLock<T>(operation: () => Promise<T>): Promise<T> {
    if (this.withAnchorLock) return this.withAnchorLock(this.anchorPath, this.lockTimeoutMs, operation)
    // A killed reader must not strand an enrolled identity. Reuse the owner-proven
    // lock protocol; never reclaim a live owner, foreign namespace or legacy file.
    try {
      return await withLastGoodLock(this.anchorPath, this.lockTimeoutMs, this.lockRetryMs, operation)
    } catch (error) {
      if ((error as Error).message === 'runtime_config_last_good_lock_timeout') throw new Error('runtime_config_consumer_state_lock_timeout')
      throw error
    }
  }
}

async function filePresent(path: string): Promise<boolean> {
  try {
    await readFile(path)
    return true
  } catch (error: any) {
    if (error?.code === 'ENOENT') return false
    throw error
  }
}

function signConsumerState(states: Record<string, ProjectionConsumerState>, key: Buffer): ConsumerStateEnvelope {
  const unsigned = { schema: CONSUMER_STATE_SCHEMA, states }
  return { ...unsigned, hmac_sha256: createHmac('sha256', key).update(canonicalJson(unsigned)).digest('base64') }
}

function signConsumerAnchor(states: Record<string, ProjectionConsumerState>, key: Buffer): ConsumerAnchorEnvelope {
  const unsigned = { schema: CONSUMER_ANCHOR_SCHEMA, states }
  return { ...unsigned, hmac_sha256: createHmac('sha256', key).update(canonicalJson(unsigned)).digest('base64') }
}

function parseConsumerStateEnvelope(raw: string): ConsumerStateEnvelope | null {
  let value: any
  try { value = JSON.parse(raw) } catch { return null }
  if (value?.schema !== CONSUMER_STATE_SCHEMA || !value.states || typeof value.states !== 'object' || Array.isArray(value.states)) return null
  if (typeof value.hmac_sha256 !== 'string') return null
  if (Object.values(value.states).some((state) => !validProjectionState(state))) return null
  return value as ConsumerStateEnvelope
}

function parseConsumerAnchorEnvelope(raw: string): ConsumerAnchorEnvelope | null {
  let value: any
  try { value = JSON.parse(raw) } catch { return null }
  if (value?.schema !== CONSUMER_ANCHOR_SCHEMA || !value.states || typeof value.states !== 'object' || Array.isArray(value.states)) return null
  if (typeof value.hmac_sha256 !== 'string') return null
  if (Object.values(value.states).some((state) => !validProjectionState(state))) return null
  return value as ConsumerAnchorEnvelope
}

function parseConsumerAnchorKeyRing(raw: string): { current: Buffer; previous?: Buffer } | null {
  let value: any
  try { value = JSON.parse(raw) } catch { return null }
  if (value?.schema !== CONSUMER_ANCHOR_KEY_SCHEMA || typeof value.current_key_b64 !== 'string') return null
  const current = parseStateKey(value.current_key_b64)
  if (value.previous_key_b64 == null) return { current }
  if (typeof value.previous_key_b64 !== 'string') throw new Error('runtime_config_consumer_anchor_key_invalid')
  return { current, previous: parseStateKey(value.previous_key_b64) }
}

function consumerStateMacValid(envelope: ConsumerStateEnvelope, key: Buffer): boolean {
  const expected = signConsumerState(envelope.states, key).hmac_sha256
  const actualBuffer = Buffer.from(envelope.hmac_sha256)
  const expectedBuffer = Buffer.from(expected)
  return actualBuffer.length === expectedBuffer.length && timingSafeEqual(actualBuffer, expectedBuffer)
}

function consumerAnchorMacValid(envelope: ConsumerAnchorEnvelope, key: Buffer): boolean {
  const expected = signConsumerAnchor(envelope.states, key).hmac_sha256
  const actualBuffer = Buffer.from(envelope.hmac_sha256)
  const expectedBuffer = Buffer.from(expected)
  return actualBuffer.length === expectedBuffer.length && timingSafeEqual(actualBuffer, expectedBuffer)
}

function parseStateKey(raw: string, errorCode = 'runtime_config_consumer_state_key_invalid'): Buffer {
  const encoded = raw.trim()
  const key = Buffer.from(encoded, 'base64')
  if (key.length !== 32 || key.toString('base64') !== encoded) throw new Error(errorCode)
  return key
}

/**
 * R4: the durable last-good snapshot and pointer. It sits next to the consumer state file, on the
 * same durable volume, and follows that file's pattern exactly: a 0700 directory, an atomic
 * rename, mode 0600, and an HMAC envelope over the unsigned payload.
 *
 * Two independent layers authenticate a restored record. The local HMAC proves the file was not
 * edited after this host wrote it; the projector envelopes are re-verified by the provider against
 * the trust document, so a file copied from another deployment or signed by an untrusted key is
 * refused even when its local HMAC is valid.
 *
 * Recovery uses the consumer state's independently authenticated anchor. It adds no second
 * anchor protocol: the provider reloads the shared floor and requires durable revision equality.
 */
export type FileLastKnownGoodStoreOptions = {
  keyPath?: string
  lockTimeoutMs?: number
  lockRetryMs?: number
  /** Local durability seam; production always uses FileHandle.sync(). */
  sync?: (handle: FileHandle, operation: { path: string; kind: 'file' | 'directory' }) => Promise<void>
}

export class FileLastKnownGoodStore implements ProjectionLastKnownGoodStore {
  private readonly keyPath: string
  private readonly lockTimeoutMs: number
  private readonly lockRetryMs: number
  private readonly sync: NonNullable<FileLastKnownGoodStoreOptions['sync']>

  constructor(private readonly path: string, options: FileLastKnownGoodStoreOptions = {}) {
    this.keyPath = options.keyPath ?? `${path}.key`
    this.lockTimeoutMs = positiveInteger(options.lockTimeoutMs, 10_000)
    this.lockRetryMs = positiveInteger(options.lockRetryMs, 10)
    this.sync = options.sync ?? ((handle) => handle.sync())
  }

  async load(deploymentId: string): Promise<ProjectionLastKnownGoodRecord | null> {
    let raw: string
    try {
      raw = await readLastGoodFile(this.path, LAST_GOOD_MAX_BYTES)
    } catch (error: any) {
      // Absent is a normal state: no verified snapshot has been written yet.
      if (error?.code === 'ENOENT') return null
      throw lastGoodReadError(error)
    }
    const envelope = parseLastGoodEnvelope(raw)
    if (!envelope) throw new LastGoodRefusal('runtime_config_last_good_invalid')
    let key: Buffer
    try {
      key = parseLastGoodKey(await readLastGoodFile(this.keyPath, LAST_GOOD_KEY_MAX_BYTES))
    } catch (error: any) {
      if (error?.code === 'ENOENT') throw new LastGoodRefusal('runtime_config_last_good_key_missing')
      throw lastGoodReadError(error)
    }
    if (!lastGoodMacValid(envelope, key)) throw new LastGoodRefusal('runtime_config_last_good_hmac_invalid')
    if (envelope.deployment_id !== deploymentId) throw new LastGoodRefusal('runtime_config_last_good_deployment_mismatch')
    // Return the unsigned shape. A caller that saves a loaded record again must produce a valid
    // envelope; carrying the old hmac is what makes the re-signed payload differ from the one
    // the verifier reconstructs.
    return lastGoodUnsigned(envelope)
  }

  async save(record: ProjectionLastKnownGoodRecord): Promise<void> {
    try {
      const raw = JSON.stringify({ ...record, hmac_sha256: Buffer.alloc(32).toString('base64') })
      if (Buffer.byteLength(raw) > LAST_GOOD_MAX_BYTES) throw new LastGoodRefusal('runtime_config_last_good_too_large')
      if (!parseLastGoodEnvelope(raw)) throw new LastGoodRefusal('runtime_config_last_good_invalid')
      await withLastGoodLock(this.path, this.lockTimeoutMs, this.lockRetryMs, async () => {
        const incoming = lastGoodIdentity(record)
        const current = await this.load(record.deployment_id)
        if (current) {
          const stored = lastGoodIdentity(current)
          if (incoming.revision < stored.revision) return
          if (incoming.revision === stored.revision) {
            if (incoming.hash !== stored.hash) throw new LastGoodRefusal('runtime_config_last_good_revision_conflict')
            if (record.observed_at_ms <= current.observed_at_ms) return
          }
        }
        const key = await this.readOrCreateKey()
        await this.writeAtomic(this.path, `${canonicalJson(signLastGood(record, key))}\n`)
      })
    } catch (error) {
      throw lastGoodReadError(error)
    }
  }

  private async readOrCreateKey(): Promise<Buffer> {
    // Key readers join the publication lock too: a renamed first key is not usable until its
    // directory barrier succeeds. This also prevents overwriting a concurrent creator's key
    // when two record paths explicitly share one.
    return withLastGoodLock(this.keyPath, this.lockTimeoutMs, this.lockRetryMs, async () => {
      try {
        return parseLastGoodKey(await readLastGoodFile(this.keyPath, LAST_GOOD_KEY_MAX_BYTES, async (file) => {
          // A dead creator may have renamed the key without syncing its directory. Finish
          // both barriers under the key lock, on the same checked inode we read, before reuse.
          await this.sync(file, { path: this.keyPath, kind: 'file' })
          const directory = await open(dirname(this.keyPath), constants.O_RDONLY | constants.O_DIRECTORY)
          try {
            await this.sync(directory, { path: this.keyPath, kind: 'directory' })
          } finally {
            await directory.close()
          }
        }))
      } catch (error: any) {
        if (error?.code !== 'ENOENT') throw lastGoodReadError(error)
      }
      const key = randomBytes(32)
      await this.writeAtomic(this.keyPath, `${key.toString('base64')}\n`)
      return key
    })
  }

  private async writeSyncedTemporary(temporary: string, path: string, contents: string): Promise<void> {
    const file = await open(temporary, 'wx', 0o600)
    try {
      await file.writeFile(contents)
      await this.sync(file, { path, kind: 'file' })
    } finally {
      await file.close()
    }
  }

  private async writeAtomic(path: string, contents: string): Promise<void> {
    await mkdir(dirname(path), { recursive: true, mode: 0o700 })
    const temporary = `${path}.${process.pid}.${randomUUID()}.tmp`
    const backup = `${temporary}.rollback`
    const directory = await open(dirname(path), constants.O_RDONLY | constants.O_DIRECTORY)
    let previous = false
    let published = false
    let durable = false
    try {
      await this.writeSyncedTemporary(temporary, path, contents)
      // Keep the old inode until directory fsync succeeds. A failed post-rename barrier must
      // report failure AND restore the old authenticated record, without rewriting its bytes.
      try { await link(path, backup); previous = true } catch (error: any) {
        if (error?.code !== 'ENOENT') throw error
      }
      await rename(temporary, path)
      published = true
      await this.sync(directory, { path, kind: 'directory' })
      durable = true
    } catch (error) {
      if (published) {
        if (previous) await rename(backup, path)
        else await unlink(path)
        published = false
        // Best effort after rollback: a broken storage barrier can never turn into success.
        await directory.sync().catch(() => {})
      }
      throw error
    } finally {
      await unlink(temporary).catch(() => {})
      // If rollback itself failed, retain the old inode for recovery rather than deleting it.
      if (!published || durable) await unlink(backup).catch(() => {})
      await directory.close()
    }
  }
}

function lastGoodUnsigned(record: ProjectionLastKnownGoodRecord & { hmac_sha256?: string }): ProjectionLastKnownGoodRecord {
  const { hmac_sha256, ...unsigned } = record
  return unsigned
}

function signLastGood(record: ProjectionLastKnownGoodRecord, key: Buffer): ProjectionLastKnownGoodRecord & { hmac_sha256: string } {
  const unsigned = lastGoodUnsigned(record)
  return { ...unsigned, hmac_sha256: createHmac('sha256', key).update(canonicalJson(unsigned)).digest('base64') }
}

function lastGoodIdentity(record: ProjectionLastKnownGoodRecord): { revision: number; hash: string } {
  try {
    const pointer = JSON.parse(record.pointer_raw)?.payload
    const snapshot = JSON.parse(record.snapshot_raw)?.payload
    if (!Number.isSafeInteger(pointer?.revision) || pointer.revision < 1 || snapshot?.revision !== pointer.revision
      || !/^[a-f0-9]{64}$/.test(pointer?.snapshot_sha256 ?? '')) {
      throw new LastGoodRefusal('runtime_config_last_good_invalid')
    }
    return { revision: pointer.revision, hash: pointer.snapshot_sha256 }
  } catch {
    throw new LastGoodRefusal('runtime_config_last_good_invalid')
  }
}

type LastGoodLockOwner = ProcessIncarnation

async function lastGoodLockOwner(): Promise<LastGoodLockOwner> {
  // PID liveness is meaningful only in the same host and PID namespace. A foreign namespace
  // is never reclaimed by guessing from its PID or age. PID reuse conservatively times out.
  // Read the kernel link without opening the namespace inode. Unprivileged processes can
  // read this link even when the namespace inode denies stat. Verify procfs and the complete
  // kernel identity; an unreadable or unexpected result must fail before lock publication.
  const filesystem = await statfs('/proc/self/ns')
  if (filesystem.type !== 0x9fa0 /* PROC_SUPER_MAGIC */) throw new LastGoodRefusal('runtime_config_last_good_unreadable')
  const namespace = await readlink('/proc/self/ns/pid')
  if (!/^pid:\[[1-9][0-9]*\]$/.test(namespace)) throw new LastGoodRefusal('runtime_config_last_good_unreadable')
  // Legacy dev:ino owners cannot prove equality with this identity and remain unreclaimed.
  // Boot id and container id are best-effort proofs for boot-time recovery of a lock that an
  // ended container incarnation left behind (recoverEndedIncarnationLocks).
  return { pid: process.pid, host: hostname(), namespace, ...await processHostFacts() }
}

/**
 * The lock base paths of one enrolled consumer: the state anchor and the last-good record and
 * key. Each lock is the base path plus `.lock`. Returns [] for an unenrolled process.
 */
export function runtimeConfigConsumerLockPaths(env: Record<string, string | undefined>): string[] {
  const stateFile = env.RUNTIME_CONFIG_CONSUMER_STATE_FILE?.trim()
  if (!stateFile) return []
  const anchorFile = env.RUNTIME_CONFIG_CONSUMER_ANCHOR_FILE?.trim() || `${stateFile}.anchor`
  const lastGood = runtimeConfigLastGoodPath(stateFile)
  return [anchorFile, lastGood, `${lastGood}.key`]
}

export type RecoveredLock =
  | { lock: string; owner_namespace: string; reason: 'ended-incarnation' }
  | { lock: string; candidates: number; reason: 'ended-incarnation-candidates' }

/** Read the single owner record of a lock or candidate directory. Null when it has another shape. */
async function readLockOwner(directory: string, expectedName?: string): Promise<{ path: string; owner: ProcessIncarnation } | null> {
  const entries = await readdir(directory)
  if (entries.length !== 1 || !/^[a-f0-9-]{36}$/.test(entries[0])) return null
  if (expectedName !== undefined && entries[0] !== expectedName) return null
  const path = join(directory, entries[0])
  const owner = parseProcessIncarnation(JSON.parse(await readLastGoodFile(path, 1024)))
  return owner ? { path, owner } : null
}

/**
 * Remove the `<lockPath>.<uuid>.tmp` candidate directories of an ended incarnation. A process
 * that exits while it waits for a lock leaves its candidate behind, one for each crash.
 * A candidate of this incarnation, of another container, or with no readable owner stays.
 */
async function removeEndedCandidates(lockPath: string, identity: ProcessIncarnation): Promise<number> {
  const prefix = `${basename(lockPath)}.`
  let removed = 0
  for (const name of await readdir(dirname(lockPath)).catch(() => [] as string[])) {
    if (!name.startsWith(prefix) || !name.endsWith('.tmp')) continue
    const token = name.slice(prefix.length, -'.tmp'.length)
    if (!/^[a-f0-9-]{36}$/.test(token)) continue
    const candidate = join(dirname(lockPath), name)
    try {
      const record = await readLockOwner(candidate, token)
      if (!record || !incarnationEnded(record.owner, identity)) continue
      await unlink(record.path)
      await rmdir(candidate)
      removed += 1
    } catch {
      // An empty, unreadable or racing candidate has no proven owner. It stays.
    }
  }
  return removed
}

/**
 * Remove consumer locks whose owner belongs to an incarnation that provably ended.
 *
 * A process that exits while it holds a lock leaves the lock directory behind. Inside a
 * restarted container the next gateway runs in a new PID namespace, so the steady-state reaper
 * (same namespace, dead PID) can never remove it, and every read then times out. Run this once
 * at boot, before the process takes any lock or starts any child (see incarnationEnded).
 * The same proof removes the lock candidates that the ended incarnation left.
 */
export async function recoverEndedIncarnationLocks(
  basePaths: readonly string[],
  self: Promise<ProcessIncarnation | null> = currentProcessIncarnation(),
): Promise<RecoveredLock[]> {
  const identity = await self
  if (!identity) return []
  const recovered: RecoveredLock[] = []
  for (const base of basePaths) {
    const lockPath = `${base}.lock`
    try {
      const record = await readLockOwner(lockPath)
      if (record && incarnationEnded(record.owner, identity)) {
        await unlink(record.path)
        await rmdir(lockPath).catch(() => {})
        recovered.push({ lock: lockPath, owner_namespace: record.owner.namespace, reason: 'ended-incarnation' })
      }
    } catch {
      // Absent, legacy-format, unreadable or racing locks stay with the steady-state rules.
    }
    const candidates = await removeEndedCandidates(lockPath, identity)
    if (candidates > 0) recovered.push({ lock: lockPath, candidates, reason: 'ended-incarnation-candidates' })
  }
  return recovered
}

async function reapLastGoodLock(lockPath: string, self: LastGoodLockOwner): Promise<void> {
  try {
    const entries = await readdir(lockPath)
    if (entries.length !== 1 || !/^[a-f0-9-]{36}$/.test(entries[0])) return
    const ownerPath = join(lockPath, entries[0])
    const owner = JSON.parse(await readLastGoodFile(ownerPath, 1024)) as LastGoodLockOwner
    if (!Number.isSafeInteger(owner.pid) || owner.pid < 1 || owner.host !== self.host || owner.namespace !== self.namespace) return
    try { process.kill(owner.pid, 0); return } catch (error) {
      if ((error as NodeJS.ErrnoException).code !== 'ESRCH') return
    }
    // Only the contender that removes this unique owner's name can remove the directory. A
    // newly acquired directory is always nonempty and has a different name, so competing stale
    // reapers cannot unlink a new owner's metadata or remove a live lock.
    await unlink(ownerPath)
    await rmdir(lockPath).catch(() => {})
  } catch {
    // A racing acquisition/release or unreadable owner never grants lock ownership.
  }
}

async function withLastGoodLock<T>(path: string, timeoutMs: number, retryMs: number, operation: () => Promise<T>): Promise<T> {
  const lockPath = `${path}.lock`
  const token = randomUUID()
  const candidate = `${lockPath}.${token}.tmp`
  const self = await lastGoodLockOwner()
  await mkdir(dirname(lockPath), { recursive: true, mode: 0o700 })
  await mkdir(candidate, { mode: 0o700 })
  let acquired = false
  try {
    await writeFile(join(candidate, token), JSON.stringify(self), { flag: 'wx', mode: 0o600 })
    const deadline = Date.now() + timeoutMs
    for (;;) {
      try {
        // Publish a populated directory atomically. rename cannot replace another populated
        // directory; it can heal an empty directory left by a crash during lock release.
        await rename(candidate, lockPath)
        acquired = true
        break
      } catch (error) {
        const code = (error as NodeJS.ErrnoException).code
        if (code !== 'EEXIST' && code !== 'ENOTEMPTY' && code !== 'ENOTDIR') throw lastGoodReadError(error)
        if (Date.now() >= deadline) throw new LastGoodRefusal('runtime_config_last_good_lock_timeout')
        await reapLastGoodLock(lockPath, self)
        await delay(retryMs)
      }
    }
    return await operation()
  } finally {
    const owned = acquired ? lockPath : candidate
    await unlink(join(owned, token)).catch(() => {})
    await rmdir(owned).catch(() => {})
  }
}

// The record includes two serialized signed envelopes. Cap the aggregate at 8 MiB and keys at
// 128 bytes. Depth is checked iteratively before parsing or recursive canonicalization.
export const LAST_GOOD_MAX_BYTES = 8 * 1024 * 1024
const LAST_GOOD_KEY_MAX_BYTES = 128
const LAST_GOOD_MAX_DEPTH = 32

export type LastGoodRefusalCode =
  | 'runtime_config_last_good_lock_timeout'
  | 'runtime_config_last_good_revision_conflict'
  | 'runtime_config_last_good_unreadable'
  | 'runtime_config_last_good_unsafe_file'
  | 'runtime_config_last_good_too_large'
  | 'runtime_config_last_good_depth_exceeded'
  | 'runtime_config_last_good_invalid'
  | 'runtime_config_last_good_key_missing'
  | 'runtime_config_last_good_key_invalid'
  | 'runtime_config_last_good_hmac_invalid'
  | 'runtime_config_last_good_deployment_mismatch'

export class LastGoodRefusal extends Error {
  constructor(readonly code: LastGoodRefusalCode) {
    super(code)
    this.name = 'LastGoodRefusal'
  }
}

function lastGoodReadError(error: unknown): LastGoodRefusal {
  return error instanceof LastGoodRefusal ? error : new LastGoodRefusal('runtime_config_last_good_unreadable')
}

async function readLastGoodFile(path: string, limit: number, beforeClose?: (handle: FileHandle) => Promise<void>): Promise<string> {
  const before = await lstat(path)
  if (!before.isFile()) throw new LastGoodRefusal('runtime_config_last_good_unsafe_file')
  const handle = await open(path, constants.O_RDONLY | constants.O_NOFOLLOW | constants.O_NONBLOCK)
  try {
    const opened = await handle.stat()
    if (!opened.isFile() || before.dev !== opened.dev || before.ino !== opened.ino) {
      throw new LastGoodRefusal('runtime_config_last_good_unsafe_file')
    }
    if (opened.size > limit) throw new LastGoodRefusal('runtime_config_last_good_too_large')
    const chunks: Buffer[] = []
    let total = 0
    for (;;) {
      const chunk = Buffer.alloc(Math.min(64 * 1024, limit + 1 - total))
      const { bytesRead } = await handle.read(chunk, 0, chunk.length, null)
      if (bytesRead === 0) {
        // A barrier failure (including ENOENT) is never permission to create a replacement key.
        try { await beforeClose?.(handle) } catch (error) { throw lastGoodReadError(error) }
        return Buffer.concat(chunks, total).toString('utf8')
      }
      total += bytesRead
      if (total > limit) throw new LastGoodRefusal('runtime_config_last_good_too_large')
      chunks.push(chunk.subarray(0, bytesRead))
    }
  } finally {
    await handle.close()
  }
}

function checkLastGoodJsonDepth(raw: string): void {
  let depth = 0
  let inString = false
  let escaped = false
  for (const character of raw) {
    if (inString) {
      if (escaped) escaped = false
      else if (character === '\\') escaped = true
      else if (character === '"') inString = false
    } else if (character === '"') inString = true
    else if (character === '{' || character === '[') {
      if (++depth > LAST_GOOD_MAX_DEPTH) throw new LastGoodRefusal('runtime_config_last_good_depth_exceeded')
    } else if (character === '}' || character === ']') depth -= 1
  }
}

function parseLastGoodKey(raw: string): Buffer {
  try { return parseStateKey(raw) } catch { throw new LastGoodRefusal('runtime_config_last_good_key_invalid') }
}

function parseLastGoodEnvelope(raw: string): (ProjectionLastKnownGoodRecord & { hmac_sha256: string }) | null {
  checkLastGoodJsonDepth(raw)
  let value: unknown
  try { value = JSON.parse(raw) } catch { return null }
  if (!value || typeof value !== 'object' || Array.isArray(value)) return null
  const record = value as Record<string, unknown>
  const fields = ['schema', 'deployment_id', 'pointer_raw', 'snapshot_raw', 'observed_at_ms', 'hmac_sha256']
  if (Object.keys(record).length !== fields.length || fields.some((field) => !Object.hasOwn(record, field))) return null
  if (record.schema !== RUNTIME_CONFIG_LAST_GOOD_SCHEMA) return null
  if (typeof record.deployment_id !== 'string' || !/^[a-z0-9][a-z0-9._-]{0,127}$/.test(record.deployment_id)) return null
  if (typeof record.pointer_raw !== 'string' || typeof record.snapshot_raw !== 'string') return null
  if (!Number.isSafeInteger(record.observed_at_ms) || Number(record.observed_at_ms) <= 0) return null
  if (typeof record.hmac_sha256 !== 'string' || !/^[A-Za-z0-9+/]{43}=$/.test(record.hmac_sha256)) return null
  checkLastGoodJsonDepth(record.pointer_raw)
  checkLastGoodJsonDepth(record.snapshot_raw)
  return record as ProjectionLastKnownGoodRecord & { hmac_sha256: string }
}

function lastGoodMacValid(envelope: ProjectionLastKnownGoodRecord & { hmac_sha256: string }, key: Buffer): boolean {
  const expected = createHmac('sha256', key).update(canonicalJson(lastGoodUnsigned(envelope))).digest('base64')
  const expectedBuffer = Buffer.from(expected)
  const actualBuffer = Buffer.from(envelope.hmac_sha256)
  return actualBuffer.length === expectedBuffer.length && timingSafeEqual(actualBuffer, expectedBuffer)
}

/**
 * The deterministic sibling of the consumer state file. The state file is already a required,
 * per-consumer, durable, compose-wired path on every managed host, so deriving from it puts the
 * last-good file on the same durable volume, keeps per-consumer isolation, and adds no operator
 * path that could be shared by two consumers by mistake. R4 states this choice instead of adding
 * an env knob.
 */
export function runtimeConfigLastGoodPath(stateFile: string): string {
  return `${stateFile}.last-good`
}

/** The 10-minute default, overridable for tests and for an operator who wants a shorter page. */
export function lastGoodAlertAfterMsFromEnv(env: Record<string, string | undefined>): number {
  return configuredPositiveInteger(env.RUNTIME_CONFIG_LAST_GOOD_ALERT_AFTER_MS, DEFAULT_LAST_GOOD_ALERT_AFTER_MS)
}

/** Connection bootstrap only; operational overrides arrive in authenticated live projections. */
export function configurationTransportFromRedisUrl(getUrl: () => string | undefined): ConfigurationReadTransport {
  const address = () => {
    const { url, settings } = parseConfigurationTransportRedisUrl(new URL(getUrl() ?? ''))
    return { url: url.toString(), settings }
  }
  return {
    bootstrapSettings: () => address().settings,
    open: (signal, settings) => {
      signal.throwIfAborted()
      const redis = new RedisClient(address().url, { connectionTimeout: settings.readTimeoutMs })
      const close = () => redis.close()
      signal.addEventListener('abort', close, { once: true })
      return {
        get: key => { signal.throwIfAborted(); return redis.get(key) },
        close: () => { signal.removeEventListener('abort', close); close() },
      }
    },
  }
}

export function runtimeConfigResolverFromRedis(
  redis: Pick<RuntimeConfigRedis, 'get'>,
  env: Record<string, string | undefined> = process.env,
  observe: (event: RuntimeConfigObservation) => void = defaultRuntimeConfigObserver,
  options: { requireLiveSourceObservation?: true } = {},
): RuntimeConfigResolver | null {
  // `managed` is evaluated FIRST. This guard used to run before it and return null, which is
  // the legacy fallback, so a host declaring ALLOYIUM_CONTRACT_REQUIRED=1 but omitting the
  // deployment id silently reverted all four surfaces to the legacy env ACL. compose.yaml
  // defaults ALLOYIUM_DEPLOYMENT_ID to empty, so that is the likeliest Compose misconfiguration,
  // and it is precisely the case that must not fall open.
  const managed = env.ALLOYIUM_CONTRACT_REQUIRED === '1'
  const deploymentId = runtimeConfigDeploymentId(env)
  if (!deploymentId || !/^[a-z0-9][a-z0-9._-]{0,127}$/.test(deploymentId)) {
    if (!managed) return null
    warnUnenrolledManagedConsumer(deploymentId || '<unset>', { ALLOYIUM_DEPLOYMENT_ID: deploymentId })
    return failClosedRuntimeConfigResolver(observe)
  }
  const trustFile = env.RUNTIME_CONFIG_TRUST_FILE?.trim()
  const stateFile = env.RUNTIME_CONFIG_CONSUMER_STATE_FILE?.trim()
  const stateKeyFile = env.RUNTIME_CONFIG_CONSUMER_STATE_KEY_FILE?.trim()
  const anchorFile = env.RUNTIME_CONFIG_CONSUMER_ANCHOR_FILE?.trim()
  const anchorKeyFile = env.RUNTIME_CONFIG_CONSUMER_ANCHOR_KEY_FILE?.trim()
  if (!trustFile || !stateFile || !stateKeyFile || (managed && (!anchorFile || !anchorKeyFile))) {
    if (!managed) return null
    // A managed host with missing consumer references denies on every authz surface. That is
    // deliberate, but it is indistinguishable at the call site from a working deny, so say so
    // loudly once per process rather than letting an unenrolled fleet look merely unauthorized.
    warnUnenrolledManagedConsumer(deploymentId, {
      RUNTIME_CONFIG_TRUST_FILE: trustFile,
      RUNTIME_CONFIG_CONSUMER_STATE_FILE: stateFile,
      RUNTIME_CONFIG_CONSUMER_STATE_KEY_FILE: stateKeyFile,
      RUNTIME_CONFIG_CONSUMER_ANCHOR_FILE: anchorFile,
      RUNTIME_CONFIG_CONSUMER_ANCHOR_KEY_FILE: anchorKeyFile,
    })
    return failClosedRuntimeConfigResolver(observe)
  }
  const cacheKey = redis as object
  let byDeployment = resolverCache.get(cacheKey)
  if (!byDeployment) { byDeployment = new Map(); resolverCache.set(cacheKey, byDeployment) }
  const resolverKey = `${deploymentId}\0${trustFile}\0${stateFile}\0${stateKeyFile}\0${anchorFile ?? ''}\0${anchorKeyFile ?? ''}\0${options.requireLiveSourceObservation === true}`
  const cached = byDeployment.get(resolverKey)
  if (cached) return cached
  const stateStore = new FileProjectionConsumerStateStore(stateFile, stateKeyFile, {
    anchorPath: anchorFile,
    anchorKeyPath: anchorKeyFile,
    allowBootstrap: !managed,
    lockTimeoutMs: configuredPositiveInteger(env.RUNTIME_CONFIG_CONSUMER_LOCK_TIMEOUT_MS, 10_000),
    lockRetryMs: configuredPositiveInteger(env.RUNTIME_CONFIG_CONSUMER_LOCK_RETRY_MS, 10),
  })
  const verifier = new FileRuntimeConfigProjectionVerifier(trustFile, 'projection_writers', runtimeConfigCryptoHoldTimeoutMs(env))
  const lastGoodStore = new FileLastKnownGoodStore(runtimeConfigLastGoodPath(stateFile))
  const resolver = new RuntimeConfigResolver(new RedisRuntimeConfigProvider(redis, deploymentId, verifier, stateStore, Date.now, defaultProjectionIgnoreSink, {
    lastGoodStore,
    configurationTransport: configurationTransportFromRedisUrl(() => env.REDIS_URL),
    onLastGood: defaultLastGoodSink,
    alertAfterMs: lastGoodAlertAfterMsFromEnv(env),
  }), { observe, ...options })
  byDeployment.set(resolverKey, resolver)
  return resolver
}

/**
 * The Compose services that construct a runtime-config resolver, and therefore must be enrolled
 * before they start. This is the SOURCE OF TRUTH shared by compose.yaml's enroll-runtime-config
 * command and the wiring test -- deriving the expected set from compose.yaml and then asserting
 * compose.yaml matches it proves nothing.
 *
 * `module` is the entrypoint that calls runtimeConfigResolverFromRedis; the wiring test asserts
 * no other module does, so a NEW consumer cannot appear in code without failing the gate.
 * `consumer` is the state/anchor directory name, which is not always the service name.
 */
// Module, service and enrollment-directory names are bootstrap schema invariants;
// they do not supply fleet host identities or grant runtime agent authority.
export const RUNTIME_CONFIG_COMPOSE_CONSUMERS = [
  { module: 'a2a_portal.ts', service: 'a2a-portal', consumer: 'a2a-portal' },
  { module: 'src/fusion/fusion_service.ts', service: 'alloyium-cortex', consumer: 'alloyium-cortex' },
  { module: 'src/access/materialize_kai_token.ts', service: 'materialize-kai-token', consumer: 'materialize-kai-token' },
  { module: 'a2a_core.ts', service: 'a2a-core', consumer: 'a2a-core' },
  { module: 'a2a_launcher.ts', service: 'a2a-launcher', consumer: 'a2a-launcher' },
  { module: 'src/taskboard/taskboard_project_repo_resolver.ts', service: 'a2a-taskboard-dispatcher', consumer: 'taskboard-dispatcher' },
  { module: 'src/taskboard/taskboard_event_dispatcher.ts', service: 'a2a-taskboard-dispatcher', consumer: 'taskboard-dispatcher' },
  { module: 'src/taskboard/taskboard_event_bridge.ts', service: 'taskboard-event-bridge', consumer: 'taskboard-event-bridge' },
  { module: 'codex_gateway.ts', bootstrap_module: 'codex_gateway_boot.ts', service: 'codex-gw', consumer: 'codex-gw' },
  { module: 'codex_gateway.ts', bootstrap_module: 'codex_gateway_boot.ts', service: 'codex-rt-gw', consumer: 'codex-rt-gw' },
] as const

/** Host entrypoints use operator-enrolled state and anchor references from their process environment. */
export const RUNTIME_CONFIG_HOST_CONSUMERS = [
  { module: 'webhook.ts', consumer: 'webhook' },
  { module: 'scripts/pm-merge-gate.ts', consumer: 'pm-merge-gate' },
  // Own Compose project (deploy/forgejo-event-bridge/compose.yaml); its enroll step creates the refs.
  { module: 'src/forgejo/forgejo_event_bridge.ts', consumer: 'forgejo-event-bridge' },
] as const

/**
 * Entrypoints that run inside a launched worker. They use the state and anchor references the
 * launcher enrolled for that worker (workerRuntimeConfigPaths), so they need no own enrollment.
 */
export const RUNTIME_CONFIG_WORKER_CONSUMERS = [
  { module: 'src/workers/worker_push_guard.ts', consumer: 'launched-worker' },
] as const

/** A library resolver inherits the enrollment of the process that constructs its tools. */
export const RUNTIME_CONFIG_RESOLVER_LIBRARIES = [
  { module: 'src/access/access_token_issuer.ts', owners: ['a2a_core.ts', 'webhook.ts'] },
] as const

/** Public standalone entrypoints validate private Vault bootstrap enrollment.
 * Managed webhook subprocesses inherit the enrolled parent state and anchor.
 * These entrypoint/enrollment relationships are bootstrap protocol invariants.
 */
export const RUNTIME_CONFIG_STANDALONE_CONSUMERS = [
  { module: 'experimental/kernel-enforcer/runtime-config/adapter.ts', enrollment: 'vault-bootstrap-file' },
  { module: 'src/runtime/live_config_bootstrap.ts', enrollment: 'vault-bootstrap-file' },
  { module: 'webhook.ts', enrollment: 'vault-bootstrap-file' },
  {
    module: 'webhook.ts',
    enrollment: 'inherited-parent',
    enrollmentScript: 'scripts/materialize-dev-host-config.sh',
    launchers: ['a2a-launch.sh', 'codex_gateway.ts'],
  },
] as const

const warnedUnenrolledDeployments = new Set<string>()

export type UnenrolledManagedConsumerEvent = {
  event: 'runtime_config_consumer_unenrolled'
  level: 'error'
  deployment_id: string
  missing_references: string[]
  effect: string
  remedy: string
}

/**
 * Build the unenrolled-consumer event. Pure and exported so the event shape is testable
 * without a process-global console or NODE_ENV games.
 */
export function buildUnenrolledManagedConsumerEvent(
  deploymentId: string,
  refs: Record<string, string | undefined>,
): UnenrolledManagedConsumerEvent {
  return {
    event: 'runtime_config_consumer_unenrolled',
    level: 'error',
    deployment_id: deploymentId,
    missing_references: Object.entries(refs).filter(([, value]) => !value).map(([name]) => name),
    effect: 'all runtime-config authorization fails closed (allowed=false, reason=projection_invalid)',
    remedy: 'enrol this consumer: scripts/enroll-runtime-config-consumer.ts (Compose: the enroll-runtime-config service)',
  }
}

function defaultUnenrolledSink(event: UnenrolledManagedConsumerEvent): void {
  // Suppressed under `bun test` only for the default sink; passing an explicit sink (as the
  // tests do) always emits, so this branch cannot hide the behaviour from its own coverage.
  if (process.env.NODE_ENV === 'test') return
  console.error(JSON.stringify(event))
}

/**
 * Report, once per deployment per process, that this consumer is managed
 * (ALLOYIUM_CONTRACT_REQUIRED=1) but has no usable runtime-config references, so every
 * authorization it makes will fail closed. Names the references that are missing and the
 * command that fixes it.
 */
export function warnUnenrolledManagedConsumer(
  deploymentId: string,
  refs: Record<string, string | undefined>,
  emit: (event: UnenrolledManagedConsumerEvent) => void = defaultUnenrolledSink,
): void {
  if (warnedUnenrolledDeployments.has(deploymentId)) return
  warnedUnenrolledDeployments.add(deploymentId)
  emit(buildUnenrolledManagedConsumerEvent(deploymentId, refs))
}

/** Clear the once-per-deployment dedup. Tests only. */
export function resetUnenrolledManagedConsumerWarnings(): void {
  warnedUnenrolledDeployments.clear()
}

function failClosedRuntimeConfigResolver(observe: (event: RuntimeConfigObservation) => void): RuntimeConfigResolver {
  return new RuntimeConfigResolver({
    async read() {
      return {
        ok: false as const,
        reason: 'projection_invalid' as const,
        telemetry: {
          db_revision: null,
          projection_revision: null,
          effective_revision: null,
          stale: false,
          fallback: false,
          source: 'store-unavailable' as const,
          propagation_latency_ms: null,
          projection_sha256: null,
          stale_age_ms: null,
        },
      }
    },
  }, { observe })
}

function mergeProjectionState(left: ProjectionConsumerState, right: ProjectionConsumerState): ProjectionConsumerState {
  const merged: ProjectionConsumerState = {
    revision_floor: Math.max(left.revision_floor, right.revision_floor),
    store_surfaces: [...new Set([...left.store_surfaces, ...right.store_surfaces])].sort(),
    project_registry_store: left.project_registry_store || right.project_registry_store,
    plane_surfaces: [...new Set([...(left.plane_surfaces ?? []), ...(right.plane_surfaces ?? [])])].sort(),
    project_registry_plane: (left.project_registry_plane ?? false) || (right.project_registry_plane ?? false),
  }
  const observedFloor = Math.max(left.source_observation_floor_ms ?? 0, right.source_observation_floor_ms ?? 0)
  if (observedFloor > 0) merged.source_observation_floor_ms = observedFloor
  // The merge fills in the missing plane fields, so it is also the place that must notice the
  // pre-upgrade shape: a side without the markers whose floor is above zero carries authority
  // of unknown mode. "Unmarked" is monotonic; a later state cannot prove the older one had none.
  const unmarked = (side: ProjectionConsumerState): boolean =>
    side.unmarked_plane_authority === true || (side.plane_surfaces === undefined && side.revision_floor > 0)
  if (unmarked(left) || unmarked(right)) merged.unmarked_plane_authority = true
  return merged
}

/**
 * Fill in the plane-authority fields for state persisted before they existed. Never lowers
 * authority and never rejects: an enrolled consumer must load whatever it already has.
 *
 * The old file's `store_surfaces` and `project_registry_store` become explicit mode markers, so
 * a later load knows the mode instead of guessing it. When the file's revision floor is above
 * zero it also proves a trusted snapshot was read, without saying which targets the plane ruled:
 * the state keeps the `unmarked_plane_authority` marker, and every read stays fail closed.
 */
function normalizeProjectionState(state: ProjectionConsumerState): ProjectionConsumerState {
  const normalized: ProjectionConsumerState = {
    revision_floor: state.revision_floor,
    store_surfaces: [...state.store_surfaces],
    project_registry_store: state.project_registry_store,
    plane_surfaces: [...new Set([...(state.plane_surfaces ?? []), ...state.store_surfaces])].sort(),
    project_registry_plane: (state.project_registry_plane ?? false) || state.project_registry_store,
  }
  if (state.source_observation_floor_ms !== undefined) normalized.source_observation_floor_ms = state.source_observation_floor_ms
  if (state.unmarked_plane_authority === true
    || (state.plane_surfaces === undefined && state.revision_floor > 0)) normalized.unmarked_plane_authority = true
  return normalized
}

function mergeProjectionStates(
  left: Record<string, ProjectionConsumerState>,
  right: Record<string, ProjectionConsumerState>,
): Record<string, ProjectionConsumerState> {
  const merged: Record<string, ProjectionConsumerState> = {}
  for (const deploymentId of [...new Set([...Object.keys(left), ...Object.keys(right)])].sort()) {
    const leftState = left[deploymentId] ?? { revision_floor: 0, store_surfaces: [], project_registry_store: false, plane_surfaces: [], project_registry_plane: false }
    const rightState = right[deploymentId] ?? { revision_floor: 0, store_surfaces: [], project_registry_store: false, plane_surfaces: [], project_registry_plane: false }
    merged[deploymentId] = mergeProjectionState(leftState, rightState)
  }
  return merged
}

function positiveInteger(value: number | undefined, fallback: number): number {
  return Number.isInteger(value) && Number(value) > 0 && Number(value) <= 2_147_483_647 ? Number(value) : fallback
}

function configuredPositiveInteger(value: string | undefined, fallback: number): number {
  const parsed = Number(value)
  return Number.isInteger(parsed) && parsed > 0 && parsed <= 2_147_483_647 ? parsed : fallback
}

function validProjectionState(value: unknown): value is ProjectionConsumerState {
  if (!value || typeof value !== 'object') return false
  const state = value as ProjectionConsumerState
  // The plane-authority fields are OPTIONAL here on purpose. Files enrolled before they existed
  // are valid and load as "no plane authority"; rejecting them would be a new deny path for
  // every already-enrolled consumer.
  if (state.plane_surfaces !== undefined
    && !(Array.isArray(state.plane_surfaces) && state.plane_surfaces.every((surface) => typeof surface === 'string'))) return false
  if (state.project_registry_plane !== undefined && typeof state.project_registry_plane !== 'boolean') return false
  if (state.unmarked_plane_authority !== undefined && typeof state.unmarked_plane_authority !== 'boolean') return false
  if (state.source_observation_floor_ms !== undefined
    && (!Number.isSafeInteger(state.source_observation_floor_ms) || state.source_observation_floor_ms < 0)) return false
  return Number.isInteger(state.revision_floor) && state.revision_floor >= 0
    && Array.isArray(state.store_surfaces) && state.store_surfaces.every((surface) => typeof surface === 'string')
    && typeof state.project_registry_store === 'boolean'
}

/**
 * One ignore line per (surface, project_registry, reason) per window. A steady stream of ignored
 * reads must not turn one Redis outage into thousands of identical stderr lines. The line that
 * opens a new window carries `suppressed`, the number of further events the previous window
 * folded into it, so nothing is silently lost. The raw bus value is never part of the event and
 * can therefore never reach the log.
 */
export const DEFAULT_PROJECTION_IGNORE_WINDOW_MS = 60_000

export type ProjectionIgnoreLogLine = ProjectionIgnoreEvent & { suppressed: number }

export function createRateLimitedProjectionIgnoreSink(options: {
  windowMs?: number
  nowMs?: () => number
  emit?: (line: ProjectionIgnoreLogLine) => void
} = {}): (event: ProjectionIgnoreEvent) => void {
  const windowMs = options.windowMs ?? DEFAULT_PROJECTION_IGNORE_WINDOW_MS
  const nowMs = options.nowMs ?? Date.now
  const emit = options.emit ?? ((line: ProjectionIgnoreLogLine): void => { console.error(JSON.stringify(line)) })
  return rateLimitedSink<ProjectionIgnoreEvent>({
    windowMs,
    nowMs,
    emit,
    key: (event) => `${event.surface ?? ''}\u0000${event.project_registry ? '1' : '0'}\u0000${event.reason}`,
  })
}

function projectionIgnoreWindowMs(): number {
  const configured = Number(process.env.RUNTIME_CONFIG_IGNORE_LOG_WINDOW_MS)
  return Number.isInteger(configured) && configured > 0 ? configured : DEFAULT_PROJECTION_IGNORE_WINDOW_MS
}

/** The default sink: loud, but bounded to one line per key per window. */
const defaultProjectionIgnoreSink: (event: ProjectionIgnoreEvent) => void =
  createRateLimitedProjectionIgnoreSink({ windowMs: projectionIgnoreWindowMs() })

export type ProjectionLastGoodLogLine = ProjectionLastGoodEvent & { suppressed: number }

function rateLimitedSink<T extends { reason?: string; surface?: string | null; project_registry?: boolean }>(options: {
  windowMs: number
  nowMs: () => number
  emit: (line: T & { suppressed: number }) => void
  key: (event: T) => string
}): (event: T) => void {
  const windows = new Map<string, { emittedAtMs: number; suppressed: number }>()
  return (event: T): void => {
    const windowKey = options.key(event)
    const now = options.nowMs()
    const window = windows.get(windowKey)
    if (window && now - window.emittedAtMs < options.windowMs) {
      window.suppressed += 1
      return
    }
    options.emit({ ...event, suppressed: window?.suppressed ?? 0 })
    windows.set(windowKey, { emittedAtMs: now, suppressed: 0 })
  }
}

export function createRateLimitedLastGoodSink(options: {
  windowMs?: number
  nowMs?: () => number
  emit?: (line: ProjectionLastGoodLogLine) => void
} = {}): (event: ProjectionLastGoodEvent) => void {
  const windowMs = options.windowMs ?? DEFAULT_PROJECTION_IGNORE_WINDOW_MS
  const nowMs = options.nowMs ?? Date.now
  const emit = options.emit ?? ((line: ProjectionLastGoodLogLine): void => { console.error(JSON.stringify(line)) })
  return rateLimitedSink<ProjectionLastGoodEvent>({
    windowMs,
    nowMs,
    emit,
    key: (event) => `${event.event}\u0000${event.surface ?? ''}\u0000${event.project_registry === true ? '1' : '0'}\u0000${event.reason}`,
  })
}

/**
 * The production last-good sink. It must print in the fleet; under `bun test` the default is
 * silent, and every test that cares passes an explicit sink, exactly like the ignore sink.
 */
const defaultLastGoodSink: (event: ProjectionLastGoodEvent) => void = createRateLimitedLastGoodSink({
  windowMs: projectionIgnoreWindowMs(),
  emit: (line) => {
    if (process.env.NODE_ENV === 'test') return
    console.error(JSON.stringify(line))
  },
})

export async function authorizeRuntimeCapability(input: {
  resolver: RuntimeConfigResolver | null
  requesterId: string
  requesterRoles?: string[]
  capability: string
  target: string
  surface: string
  legacyAllowed: boolean
}): Promise<RuntimeCapabilityDecision> {
  if (!input.resolver) {
    return {
      allowed: input.legacyAllowed,
      reason: 'legacy',
      decision_source: 'legacy',
      rule_id: null,
      wildcard_match: false,
      effective_revision: null,
      stale: false,
      fallback: true,
    }
  }
  let requester
  try { requester = bindDirectRequester(input.requesterId, input.requesterRoles) } catch {
    return {
      allowed: false,
      reason: 'invalid-requester',
      decision_source: 'runtime-config',
      rule_id: null,
      wildcard_match: false,
      effective_revision: null,
      stale: false,
      fallback: false,
    }
  }
  const decision = await input.resolver.authorize({
    requester,
    capability: input.capability,
    target: input.target,
    surface: input.surface,
    legacy: () => input.legacyAllowed,
  })
  return {
    allowed: decision.allowed,
    reason: decision.reason,
    decision_source: decision.migration_mode === 'legacy-fallback' ? 'legacy' : 'runtime-config',
    rule_id: decision.rule_id,
    wildcard_match: decision.wildcard_match,
    effective_revision: decision.effective_revision,
    stale: decision.stale,
    fallback: decision.fallback,
  }
}

export function defaultRuntimeConfigObserver(event: RuntimeConfigObservation): void {
  if (process.env.NODE_ENV === 'test') return
  const base = { event: `runtime_config_${event.kind}` }
  if (event.kind === 'authorization') {
    const value = event.decision
    console.error(JSON.stringify({
      ...base,
      surface: event.surface,
      allowed: value.allowed,
      reason: value.reason,
      decision_source: value.source,
      rule_id: value.rule_id,
      wildcard_match: value.wildcard_match,
      db_revision: value.db_revision,
      projection_revision: value.projection_revision,
      effective_revision: value.effective_revision,
      stale: value.stale,
      fallback: value.fallback,
      propagation_latency_ms: value.propagation_latency_ms,
      stale_age_ms: value.stale_age_ms,
      shadow_mismatch: value.shadow_mismatch,
    }))
    return
  }
  if (event.kind === 'roles') {
    console.error(JSON.stringify(rolesObservationLine(event)))
    return
  }
  const value = event.kind === 'project' ? event.decision : event.resolution
  console.error(JSON.stringify({
    ...base,
    db_revision: value.db_revision,
    projection_revision: value.projection_revision,
    effective_revision: value.effective_revision,
    stale: value.stale,
    fallback: value.fallback,
    source: value.source,
    propagation_latency_ms: value.propagation_latency_ms,
    stale_age_ms: value.stale_age_ms,
    ...(event.kind === 'project'
      ? { allowed: event.decision.allowed, found: event.decision.found, migration_mode: event.decision.migration_mode, shadow_mismatch: event.decision.shadow_mismatch }
      : { found: event.resolution.found, wildcard_match: event.resolution.wildcard_match }),
  }))
}

/**
 * The log line for one `roles` observation (ticket 11688, spec 11.1 and 11.2). It carries role
 * counts, not role names: the surface 5 soak needs the mismatch and deny counts only.
 */
export function rolesObservationLine(event: Extract<RuntimeConfigObservation, { kind: 'roles' }>): Record<string, unknown> {
  const value = event.resolution
  return {
    event: 'runtime_config_roles',
    surface: event.surface,
    migration_mode: value.migration_mode,
    shadow_mismatch: value.shadow_mismatch,
    role_count: value.roles.length,
    legacy_role_count: value.legacy_roles.length,
    store_role_count: value.store_roles.length,
    db_revision: value.db_revision,
    projection_revision: value.projection_revision,
    effective_revision: value.effective_revision,
    stale: value.stale,
    fallback: value.fallback,
    source: value.source,
    propagation_latency_ms: value.propagation_latency_ms,
    stale_age_ms: value.stale_age_ms,
  }
}
