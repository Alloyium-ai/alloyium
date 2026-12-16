// Dispatcher startup that survives a bus fault (ticket 13656; 11929 acceptance "the dispatcher
// releases presence on a failed start"; epic 10224 REBOOT-2).
//
// Before: any startup error ended the process with the bare line `FATAL startup_failed`. After the
// 2026-11-09 power loss the stream create failed (err 10047), the process exited with its presence
// key still set, and the next start (about 60 s later, key TTL 90 s) failed as
// `a2a_duplicate_agent_id` on its own dead predecessor. 538 restarts in 9 hours.
//
// Now:
// - joining the A2A bus waits instead of exiting. A2AChannel already retries its own start and
//   re-claims presence with SET NX once a dead holder's key expires (the PR #711 / 13184 path);
//   a live duplicate holder keeps this instance waiting rather than running twice;
// - every NATS step retries a bus fault with the shared capped backoff (bus_startup_retry.ts);
// - a fatal fault logs its redacted cause and releases presence before the exit.
import type { RuntimeConfigResolver } from '../runtime/runtime_config_plane.ts'
import {
  busRetryPolicyOf,
  describeFault,
  lastGoodRecoveryPolicy,
  retryBusStep,
  type BusRetryDeps,
  type RecoveryPolicySource,
} from '../transport/bus_startup_retry.ts'
import { DEFAULT_WORKER_RECOVERY_POLICY, readWorkerRecoveryPolicy } from '../workers/worker_recovery_policy.ts'

const LOG_PREFIX = '[a2a-taskboard-dispatcher]'

/** Longest fault text in one startup log line. A display bound, not an operational limit. */
export const STARTUP_CAUSE_MAX_CHARS = 300

/** Bus retry dependencies plus the last good full recovery policy they read from. */
export type DispatcherBusRetryDeps = BusRetryDeps & { recovery: RecoveryPolicySource }

/**
 * Retry dependencies of the dispatcher. The bounds come from the configuration plane once the A2A
 * channel holds a Redis client (`resolver()` non-null). Before that, and whenever the plane read
 * fails, the last good policy applies and the cause is logged. `recovery` keeps the last good full
 * policy: its `probeTimeoutMs` bounds the next plane read and the release on a failed start.
 */
export function dispatcherBusRetryDeps(opts: {
  agentId: string
  resolver: () => RuntimeConfigResolver | null
  log: (line: string) => void
  stopped?: () => boolean
}): DispatcherBusRetryDeps {
  const log = (line: string): void => opts.log(`${LOG_PREFIX} ${line}`)
  const read = async () => {
    const resolver = opts.resolver()
    if (!resolver) throw new Error('a2a_not_started')
    return readWorkerRecoveryPolicy(resolver, opts.agentId)
  }
  const recovery = lastGoodRecoveryPolicy(read, log)
  return {
    policy: busRetryPolicyOf(recovery),
    recovery,
    log,
    stopped: opts.stopped,
    causeMaxChars: STARTUP_CAUSE_MAX_CHARS,
  }
}

/**
 * Bound for the channel release on a failed start: the last good `probeTimeoutMs`. Before the
 * retry dependencies exist (a configuration error ends `main()` first) the policy default applies.
 */
export function startupReleaseTimeoutMs(recovery: Pick<RecoveryPolicySource, 'current'> | null): number {
  return (recovery?.current() ?? DEFAULT_WORKER_RECOVERY_POLICY).probeTimeoutMs
}

/**
 * Wait until the A2A channel joined the bus. The channel's own self-heal timer does the joining.
 * Then read the plane once, so the configured policy (not the default) bounds the rest of the start.
 */
export async function awaitChannelStarted(
  channel: { isStarted(): boolean },
  deps: BusRetryDeps & { recovery?: RecoveryPolicySource },
): Promise<void> {
  await retryBusStep('a2a_join', async () => {
    if (!channel.isStarted()) throw new Error('a2a_not_started')
  }, deps)
  await deps.recovery?.refresh()
}

/** The startup failure line, with the redacted cause (the old line carried none). */
export function startupFailureLine(err: unknown): string {
  return `${LOG_PREFIX} FATAL startup_failed cause=${describeFault(err, STARTUP_CAUSE_MAX_CHARS)}`
}

export type StoppableChannel = { stop(): Promise<void> }

/**
 * Log the cause, release the channel (presence key, direct-encryption key, own connections) within
 * `timeoutMs`, then exit 1. The bound keeps a dead Redis from holding the exit.
 */
export async function failStartup(err: unknown, deps: {
  channel: StoppableChannel | null
  log: (line: string) => void
  exit: (code: number) => void
  timeoutMs: number
}): Promise<void> {
  deps.log(startupFailureLine(err))
  if (deps.channel) {
    let timer: ReturnType<typeof setTimeout> | undefined
    const bound = new Promise<void>((resolve) => { timer = setTimeout(resolve, deps.timeoutMs) })
    await Promise.race([deps.channel.stop().catch(() => {}), bound])
    clearTimeout(timer)
  }
  deps.exit(1)
}

/**
 * A resolver factory that builds the configuration-plane resolver once, after the channel joined
 * (it needs the channel's Redis client). Before that it returns null: the last good bounds apply.
 */
export function channelResolver(
  channel: { isStarted(): boolean },
  make: () => RuntimeConfigResolver | null,
): () => RuntimeConfigResolver | null {
  let made = false
  let resolver: RuntimeConfigResolver | null = null
  return () => {
    if (!made && channel.isStarted()) {
      resolver = make()
      made = true
    }
    return resolver
  }
}
