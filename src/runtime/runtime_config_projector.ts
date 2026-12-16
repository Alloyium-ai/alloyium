import { randomUUID } from 'node:crypto'
import { createResilientRedis } from '../transport/redis_client.ts'
import {
  PostgresRuntimeConfigRepository,
  type ProjectionOutboxJob,
  type RuntimeConfigRevisionRepository,
} from './runtime_config_control_plane.ts'
import { RedisRuntimeConfigProjection, type ProjectionPublishResult } from './runtime_config_projection.ts'
import { loadRuntimeConfigProjectionSigner, loadRuntimeConfigTrust, runtimeConfigCryptoHoldTimeoutMs, runtimeConfigDeploymentId } from './runtime_config_trust.ts'
import { runtimeConfigErrorCode } from './runtime_config_import_credentials.ts'
import { runtimeConfigConnectionFlags, runtimeConfigConnectionUrls, RuntimeConfigUrlError } from './runtime_config_connection_urls.ts'

export type RuntimeConfigProjectorOptions = {
  deploymentId: string
  workerId: string
  leaseMs: number
  retryBaseMs: number
  retryMaxMs: number
  pollMs: number
  nowMs?: () => number
}

export type RuntimeConfigProjectorRun =
  | { state: 'idle' }
  | { state: 'projected'; job: ProjectionOutboxJob; projection: ProjectionPublishResult }
  | { state: 'retry-scheduled'; job: ProjectionOutboxJob; error: string; next_attempt_at: string }

export class RuntimeConfigOutboxProjector {
  private readonly nowMs: () => number

  constructor(
    private readonly repository: RuntimeConfigRevisionRepository,
    private readonly projectionFor: (deploymentId: string) => RedisRuntimeConfigProjection,
    private readonly options: RuntimeConfigProjectorOptions,
  ) {
    validateOptions(options)
    this.nowMs = options.nowMs ?? Date.now
  }

  async runOnce(): Promise<RuntimeConfigProjectorRun> {
    const now = this.nowMs()
    const job = await this.repository.claimProjection(
      this.options.deploymentId,
      this.options.workerId,
      new Date(now + this.options.leaseMs).toISOString(),
      new Date(now).toISOString(),
    )
    if (!job) return { state: 'idle' }
    // Fail closed before any write: a claim outside the configured deployment is a
    // defect, not a job. Publishing it would write the foreign deployment's namespace, and the
    // failure path would record an attempt against that foreign deployment too. Keep this check
    // OUTSIDE the try: the catch below trusts job.deployment_id when it records a failure.
    if (job.deployment_id !== this.options.deploymentId) throw new Error('runtime_config_projection_deployment_scope_mismatch')
    try {
      const projection = await this.publish(job)
      await this.repository.markActive(
        job.snapshot,
        projection,
        job.snapshot.publication.actor_id,
        job.snapshot.publication.reason,
        this.options.workerId,
      )
      return { state: 'projected', job, projection }
    } catch (error) {
      const code = safeProjectionError(error)
      const nextAttemptAt = new Date(this.nowMs() + retryDelayMs(job.attempt_count, this.options.retryBaseMs, this.options.retryMaxMs)).toISOString()
      await this.repository.markProjectionFailure(job.deployment_id, job.revision, code, this.options.workerId, nextAttemptAt)
      return { state: 'retry-scheduled', job, error: code, next_attempt_at: nextAttemptAt }
    }
  }

  async run(signal?: AbortSignal): Promise<void> {
    while (!signal?.aborted) {
      const result = await this.runOnce()
      if (result.state !== 'idle') continue
      await waitFor(this.options.pollMs, signal)
    }
  }

  private async publish(job: ProjectionOutboxJob): Promise<ProjectionPublishResult> {
    const projection = this.projectionFor(job.deployment_id)
    try {
      return await projection.publish(job.snapshot, job.expected_parent_revision)
    } catch {
      // The repair path authenticates the observed pointer and uses an exact raw-value
      // compare-and-set, so it is safe for parent drift, malformed pointers, and missing
      // Redis state. Persistent Redis or immutable-snapshot errors still fail the rebuild
      // and are recorded by the durable outbox retry path.
      return projection.rebuild(job.snapshot)
    }
  }
}

export function retryDelayMs(attemptCount: number, baseMs: number, maxMs: number): number {
  const exponent = Math.min(30, Math.max(0, attemptCount - 1))
  return Math.min(maxMs, baseMs * 2 ** exponent)
}

function validateOptions(options: RuntimeConfigProjectorOptions): void {
  // The regex alone is not enough: RegExp.test() coerces its argument, so a caller that omits the
  // deployment would pass the literal string "undefined" and claim an empty scope.
  if (typeof options.deploymentId !== 'string' || !/^[a-z0-9][a-z0-9._-]{0,127}$/.test(options.deploymentId)) throw new Error('runtime_config_projector_deployment_id_invalid')
  if (!/^[a-z0-9][a-z0-9._:-]{0,191}$/i.test(options.workerId)) throw new Error('runtime_config_projector_id_invalid')
  for (const [name, value] of Object.entries({ lease: options.leaseMs, retry_base: options.retryBaseMs, retry_max: options.retryMaxMs, poll: options.pollMs })) {
    if (!Number.isInteger(value) || value < 1 || value > 2_147_483_647) throw new Error(`runtime_config_projector_${name}_invalid`)
  }
  if (options.retryBaseMs > options.retryMaxMs) throw new Error('runtime_config_projector_retry_range_invalid')
}

function safeProjectionError(error: unknown): string {
  if (error instanceof RuntimeConfigUrlError) return error.code
  return runtimeConfigErrorCode(error instanceof Error ? error.message : String(error)) ?? 'projection_failed'
}

function waitFor(ms: number, signal?: AbortSignal): Promise<void> {
  if (signal?.aborted) return Promise.resolve()
  return new Promise((resolve) => {
    const timer = setTimeout(done, ms)
    function done() {
      signal?.removeEventListener('abort', done)
      clearTimeout(timer)
      resolve()
    }
    signal?.addEventListener('abort', done, { once: true })
  })
}

function configuredInteger(name: string, fallback: number): number {
  const selected = Number(process.env[name] ?? fallback)
  return Number.isInteger(selected) && selected >= 1 && selected <= 2_147_483_647 ? selected : fallback
}

/** Split the projector's own mode flag from the connection bootstrap flags. */
export function projectorArguments(argv: readonly string[]): { once: boolean; connectionArgs: string[] } {
  return { once: argv.includes('--once'), connectionArgs: argv.filter((argument) => argument !== '--once') }
}

async function main(): Promise<void> {
  // refuse an invalid crypto hold deadline before any connection or file read.
  // The connection URL helper can read URL files, so this check stays first.
  const cryptoHoldTimeoutMs = runtimeConfigCryptoHoldTimeoutMs()
  const args = projectorArguments(process.argv.slice(2))
  const { databaseUrl, redisUrl } = runtimeConfigConnectionUrls({ flags: runtimeConfigConnectionFlags(args.connectionArgs), requireRedis: true })
  // the projector must name its deployment. Refuse to start without it rather than
  // claim a revision that belongs to another deployment.
  const deploymentId = required(runtimeConfigDeploymentId(), 'runtime_config_projector_deployment_id_required')
  const trustPath = required(process.env.RUNTIME_CONFIG_TRUST_FILE, 'runtime_config_trust_file_required')
  const signingKeyId = required(process.env.RUNTIME_CONFIG_PROJECTION_SIGNING_KEY_ID, 'runtime_config_signing_key_id_required')
  const signingKeyPath = required(process.env.RUNTIME_CONFIG_PROJECTION_SIGNING_KEY_FILE, 'runtime_config_signing_key_file_required')
  const trust = await loadRuntimeConfigTrust(trustPath, cryptoHoldTimeoutMs)
  const signer = await loadRuntimeConfigProjectionSigner(signingKeyId, signingKeyPath, cryptoHoldTimeoutMs)
  const redis = createResilientRedis(redisUrl!, { label: 'runtime-config-projector' })
  const repository = new PostgresRuntimeConfigRepository(databaseUrl)
  const projector = new RuntimeConfigOutboxProjector(
    repository,
    (claimedDeploymentId) => new RedisRuntimeConfigProjection(redis, claimedDeploymentId, signer, trust.projectionVerifier),
    {
      deploymentId,
      workerId: process.env.RUNTIME_CONFIG_PROJECTOR_ID?.trim() || randomUUID(),
      leaseMs: configuredInteger('RUNTIME_CONFIG_PROJECTOR_LEASE_MS', 60_000),
      retryBaseMs: configuredInteger('RUNTIME_CONFIG_PROJECTOR_RETRY_BASE_MS', 1_000),
      retryMaxMs: configuredInteger('RUNTIME_CONFIG_PROJECTOR_RETRY_MAX_MS', 300_000),
      pollMs: configuredInteger('RUNTIME_CONFIG_PROJECTOR_POLL_MS', 1_000),
    },
  )
  const controller = new AbortController()
  const stop = () => controller.abort()
  process.once('SIGINT', stop)
  process.once('SIGTERM', stop)
  try {
    if (args.once) {
      const result = await projector.runOnce()
      console.log(JSON.stringify({ state: result.state,
        ...(result.state !== 'idle' ? { revision: result.job.revision } : {}) }))
      if (result.state === 'retry-scheduled') throw new Error(result.error)
    } else {
      await projector.run(controller.signal)
    }
  } finally {
    await repository.close()
    try { redis.close() } catch {}
  }
}

function required(value: string | undefined, error: string): string {
  const selected = value?.trim()
  if (!selected) throw new Error(error)
  return selected
}

if (import.meta.main) {
  main().catch((error) => {
    console.error(`runtime-config projector stopped: ${safeProjectionError(error)}`)
    process.exit(1)
  })
}
