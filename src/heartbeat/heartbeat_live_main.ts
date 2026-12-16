import { RedisClient } from 'bun'
import { setTimeout as delay } from 'node:timers/promises'
import { createA2AHeartbeatSender } from './heartbeat_scheduler.ts'
import {
  LiveHeartbeatScheduler, RedisHeartbeatStateStore, readLiveHeartbeatRevision,
  validateLiveHeartbeatSenderCapacity,
  type HeartbeatStateStore, type LiveHeartbeatPolicy, type LiveHeartbeatRevision,
  type LiveHeartbeatTarget, type PmObservation,
} from './heartbeat_live.ts'
import { PmTickObserver } from './heartbeat_pm_monitor.ts'
import { RedisRuntimeConfigProvider, type RuntimeConfigRedis } from '../runtime/runtime_config_projection.ts'
import { FileProjectionConsumerStateStore, FileLastKnownGoodStore, runtimeConfigLastGoodPath } from '../runtime/runtime_config_consumer.ts'
import { FileRuntimeConfigProjectionVerifier } from '../runtime/runtime_config_trust.ts'
import type { HeartbeatConfig } from './heartbeat_config.ts'
import type { RuntimeConfigProvider } from '../runtime/runtime_config_plane.ts'
import {
  createEntrypointHealth, createEntrypointTrace, createEntrypointClients, recordConfigRead, runEntrypointMain,
  ProcessSignalSource, type EntrypointClients, type EntrypointContext, type EntrypointMainSpec, type EntrypointTrace, type LiveConfigProvider, type SignalSource,
} from '../runtime/entrypoint_behavior.ts'

/**
 * Only connection/identity enrollment and secret-file references are bootstrapped.
 */
export function parseLiveHeartbeatArgs(argv: string[]): Record<string, string> {
  const names = ['deployment', 'subject', 'trust-file', 'state-file', 'state-key-file', 'anchor-file', 'anchor-key-file']
  const values: Record<string, string> = {}
  for (let index = 0; index < argv.length; index += 2) {
    const name = argv[index]?.replace(/^--/, '')
    if (!argv[index]?.startsWith('--') || !names.includes(name) || values[name] || !argv[index + 1] || argv[index + 1].startsWith('--')) throw new Error('heartbeat_bootstrap_args_invalid')
    values[name] = argv[index + 1]
  }
  if (names.some(name => !values[name])) throw new Error('heartbeat_bootstrap_args_missing')
  return values
}

/**
 * Structural service-client types: production is the real class, tests inject
 * fakes. The default context (processLiveHeartbeatContext) constructs the real
 * classes through the module bindings, so test mocks still apply.
 *
 * `close()` completes either synchronously or through the promise that settles
 * when the client's sockets are gone; both answers are part of the contract, so
 * a client that needs an asynchronous teardown stays expressible. The main never
 * treats the call as if it were synchronous: it awaits the completion, bounded by
 * the retained validated policy's `io_timeout_ms`, before it reports a clean exit
 * (ticket 13306, native SA 8375).
 */
export interface LiveHeartbeatRedis {
  close(): void | Promise<void>
}
export type LiveHeartbeatConfigProvider = RuntimeConfigProvider
export type LiveHeartbeatStateStore = HeartbeatStateStore
export interface LiveHeartbeatObserver {
  observe(target: LiveHeartbeatTarget, policy: LiveHeartbeatPolicy, now: number): Promise<PmObservation>
  close(): void
}
export interface LiveHeartbeatSender {
  callTool(name: string, args: unknown): Promise<unknown>
  getMaxSendBytes(): number
  stop(): Promise<void>
}

/**
 * The injected seams of the continuous live-config main. The default context
 * binds them to the real process and the real clients, so production behaviour
 * is unchanged; tests inject fakes and run the same wiring.
 */
export interface LiveHeartbeatContext {
  env(): Record<string, string | undefined>
  /**
   * The client ledger the main records its template trace on: the caller's
   * injected open/close events and in-flight operations are part of the trace
   * the main returns. The default context binds a fresh ledger,
   * so a production run sees the same single empty recorder as before.
   */
  clients: EntrypointClients
  openRedis(url: string): Promise<LiveHeartbeatRedis>
  buildProvider(bootstrap: Record<string, string>, redis: LiveHeartbeatRedis): LiveHeartbeatConfigProvider
  buildStore(redis: LiveHeartbeatRedis): LiveHeartbeatStateStore
  buildObserver(): LiveHeartbeatObserver
  openSender(config: HeartbeatConfig): Promise<LiveHeartbeatSender>
  clock(): number
  signals: SignalSource
  /**
   * The health mode of this deployment. Contract-required
   * (ALLOYIUM_CONTRACT_REQUIRED=1) deployments fail closed: the health path is
   * healthy only with a healthy state AND registered presence. Ordinary mode
   * requires the state only; presence is not a precondition.
   */
  healthMode(): 'contract' | 'ordinary'
  /** The health gate, shared with the template trace. */
  health: import('../runtime/entrypoint_behavior.ts').EntrypointHealth
  exit(code: number): void
  log(event: string, fields: Record<string, unknown>): void
}

/** The real-process bindings: everything the un-injected entrypoint did. */
export function processLiveHeartbeatContext(): LiveHeartbeatContext {
  return {
    env: () => process.env,
    clients: createEntrypointClients(),
    openRedis: url => Promise.resolve(new RedisClient(url)),
    buildProvider: (bootstrap, redis) => new RedisRuntimeConfigProvider(
      redis as unknown as Pick<RuntimeConfigRedis, 'get'>,
      bootstrap.deployment,
      new FileRuntimeConfigProjectionVerifier(bootstrap['trust-file'], 'projection_writers'),
      new FileProjectionConsumerStateStore(bootstrap['state-file'], bootstrap['state-key-file'], {
        anchorPath: bootstrap['anchor-file'], anchorKeyPath: bootstrap['anchor-key-file'], allowBootstrap: false,
      }),
      Date.now, undefined, {
        lastGoodStore: new FileLastKnownGoodStore(runtimeConfigLastGoodPath(bootstrap['state-file'])),
        onLastGood: event => log(event.event, event),
      }),
    buildStore: redis => new RedisHeartbeatStateStore(redis as unknown as RuntimeConfigRedis),
    buildObserver: () => new PmTickObserver(),
    openSender: config => createA2AHeartbeatSender(config) as Promise<LiveHeartbeatSender>,
    clock: () => Date.now(),
    signals: new ProcessSignalSource(),
    healthMode: () => (process.env.ALLOYIUM_CONTRACT_REQUIRED?.trim() === '1' ? 'contract' : 'ordinary'),
    health: createEntrypointHealth(process.env.ALLOYIUM_CONTRACT_REQUIRED?.trim() === '1' ? 'contract' : 'ordinary'),
    exit: code => { if (code !== 0) process.exit(code) },
    log,
  }
}

interface LiveHeartbeatRuntimeState {
  bootstrap: Record<string, string>
  redis: LiveHeartbeatRedis
  provider: LiveHeartbeatConfigProvider
  store: LiveHeartbeatStateStore
  observer: LiveHeartbeatObserver
  current: LiveHeartbeatRevision | null
  /** Every sender this run opened, and the one the cycle sends on. */
  senders: HeartbeatSenderOwnership
  auth: string | null
  /**
   * The last validated revision whose sender was activated. Shutdown bounds
   * the sender stop with its `io_timeout_ms`. It is retained at activation
   * time rather than read from `current`, because a stop signal can arrive
   * during the first read or during the first sender open, before any
   * steady-cycle context exists.
   */
  activatedPolicy: LiveHeartbeatPolicy | null
  /**
   * The validated policy the shutdown teardown bound is taken from.
   *
   * It is retained on **every** validated revision read, not only on a sender
   * activation: a revision whose policy is disabled, and a stop that lands
   * during the first read, both reach the close phase with no activated sender
   * and still owe a bounded bus teardown. It is never replaced by a constant —
   * the same signed `io_timeout_ms` bounds every teardown of the run.
   */
  cleanupPolicy: LiveHeartbeatPolicy | null
  stopped: boolean
  controller: AbortController
  pendingRead: Promise<LiveHeartbeatRevision> | null
}

/**
 * The reason reported when a steady-cycle or sender-open bound expires.
 *
 * The reason strings in this file are error identifiers of the operational log
 * contract, not operational values: every duration they report comes from the
 * validated signed live policy (`cycle_ms`, `io_timeout_ms`).
 */
const CYCLE_DEADLINE = 'heartbeat_cycle_deadline_exceeded'
/** The reason reported when a sender teardown bound expires. */
const SENDER_STOP_DEADLINE = 'heartbeat_sender_stop_deadline_exceeded'
/** The reason reported when an open still in flight never becomes a channel. */
const SENDER_OPEN_DEADLINE = 'heartbeat_sender_open_deadline_exceeded'
/** The reason reported when an asynchronous bus-client teardown never settles. */
const BUS_CLOSE_DEADLINE = 'heartbeat_bus_close_deadline_exceeded'

/**
 * Raised when one configured bound expires.
 *
 * A distinct error type keeps a timeout separate from the operation's own
 * failure: a teardown that timed out still owns a channel it could not
 * settle, while a rejected open produced no channel at all and owes nothing.
 */
export class HeartbeatDeadlineExpired extends Error {
  constructor(public readonly reason: string) { super(reason) }
}

/**
 * The largest duration a JS timer can hold; a larger value fires immediately,
 * which would report a timeout that never happened. This is a platform
 * invariant of `setTimeout`, and the signed policy schema bounds durations to
 * the same range.
 */
const TIMER_MAX_MS = 2 ** 31 - 1

/**
 * Validate one configured bound before it arms a timer.
 *
 * Args:
 *   timeoutMs: The duration taken from the validated signed policy.
 *   name: The error identifier reported when the duration is unusable.
 *
 * Returns:
 *   The same duration, so a caller can validate inline.
 *
 * Raises:
 *   RangeError: When the bound is not a positive, whole duration inside the
 *     timer range. A missing bound is a configuration defect: it never
 *     degrades into an unbounded wait or into a timer that fires at once.
 */
function validBound(timeoutMs: number, name: string): number {
  if (!Number.isSafeInteger(timeoutMs) || timeoutMs <= 0 || timeoutMs > TIMER_MAX_MS) throw new RangeError(name)
  return timeoutMs
}

/**
 * Sender ownership ledger (ticket 13306 review findings 1 and 2, round 5).
 *
 * `openSender()` hands back a live A2A channel, so every channel an open
 * produces stays owned until it is stopped — including a channel whose open
 * resolves after the activation bound expired, and one that resolves after a
 * stop signal cancelled startup. The ledger keeps that ownership independent
 * of the first steady-cycle context and stops each opened channel exactly
 * once on clean exit, on an error path, or after a startup cancellation.
 *
 * Every wait for a stop is bounded by the same signed policy that produced the
 * channel: the retained `io_timeout_ms` is applied per teardown operation, not
 * only to pending opens. A stop that outlives the bound is a reported cleanup
 * failure, never an open-ended wait, and it never costs a second `stop()` call
 * on the same channel.
 */
export class HeartbeatSenderOwnership {
  /** Every channel an open produced, in open order. */
  private readonly opened = new Set<LiveHeartbeatSender>()
  /** One stop per opened channel: the ledger's exactly-once guard. */
  private readonly stopCalls = new Map<LiveHeartbeatSender, Promise<void>>()
  /** The channel the cycle sends on. */
  private activated: LiveHeartbeatSender | null = null
  /**
   * The open that has not settled yet, so a teardown can bound its wait for it.
   *
   * An activation deadline that expires does not clear this: the open is still
   * outstanding and the channel it produces is still this run's to stop.
   */
  private inFlight: Promise<LiveHeartbeatSender> | null = null
  /** True once orderly cleanup has begun or the run failed without one. */
  private sealed = false
  /** Shutdown runs once; a second call awaits the same teardown. */
  private closing: Promise<void> | null = null

  constructor(private readonly report: (event: string, fields: Record<string, unknown>) => void) {}

  /** The channel the cycle sends on, or null before the first activation. */
  get current(): LiveHeartbeatSender | null { return this.activated }

  /** The channels an open has produced, in open order. */
  all(): LiveHeartbeatSender[] { return [...this.opened] }

  /**
   * Open one channel and wait for it inside the revision's own cycle bound.
   *
   * Args:
   *   open: Produces the channel for the revision being activated.
   *   timeoutMs: The activation bound, taken from that validated revision's
   *     `cycle_ms`.
   *   cleanupTimeoutMs: The teardown bound for the channel this open may
   *     produce, from the same validated revision's `io_timeout_ms`. It is
   *     remembered on the channel, so a late completion that lands after
   *     cleanup began is stopped inside the configured bound as well.
   *
   * Returns:
   *   The activated channel.
   *
   * Raises:
   *   Error: `heartbeat_cycle_deadline_exceeded` when the open outlives the
   *     bound, or the open's own failure. Ownership is registered before the
   *     bound races the open, so a channel that resolves after the bound
   *     expired is still stopped by `close()`.
   */
  async open(open: () => Promise<LiveHeartbeatSender>, timeoutMs: number, cleanupTimeoutMs: number): Promise<LiveHeartbeatSender> {
    validBound(timeoutMs, 'heartbeat_activation_bound_invalid')
    validBound(cleanupTimeoutMs, 'heartbeat_cleanup_bound_invalid')
    const opening = open()
    this.inFlight = opening
    // Ownership is registered before the race: a deadline that fires first
    // does not un-own a channel that opens afterwards. If cleanup already
    // began, stop the late channel now — inside the same configured teardown
    // bound — and report a failed stop instead of swallowing it.
    //
    // The in-flight marker is dropped when the open **settles**, never when the
    // wait for it expires: a teardown that starts after an expired activation
    // bound still has to know an open is outstanding, or it would finish with
    // nothing to stop and call it clean.
    void opening.then(sender => {
      this.opened.add(sender)
      if (this.inFlight === opening) this.inFlight = null
      if (!this.sealed) return
      void this.stop(sender, cleanupTimeoutMs).catch(error => {
        this.report('heartbeat_sender_cleanup_failed', { phase: 'late_open', reason: error instanceof Error ? error.message : String(error) })
      })
    }, () => {
      if (this.inFlight === opening) this.inFlight = null
    })
    const sender = await deadline(opening, timeoutMs)
    this.opened.add(sender)
    this.activated = sender
    return sender
  }

  /**
   * Seal the ledger when no orderly close phase will run, which is the fatal
   * path: it exits with the supervisor restart code and skips the close
   * phase. A channel whose open resolves afterwards is stopped on the spot,
   * inside the teardown bound that was configured for its own open, so a
   * timeout can never leave an opened sender unowned. Sealing alone cannot
   * settle a channel that is already open — the fatal handler stops those
   * before the process exits.
   */
  seal(): void { this.sealed = true }

  /**
   * Stop the activated channel before a re-open with new transport auth.
   *
   * Args:
   *   timeoutMs: The teardown bound, the validated signed policy's
   *     `io_timeout_ms`. The superseded channel keeps its single stop attempt
   *     in the ledger, so the re-open is never held open by uncancellable I/O
   *     on a channel that no longer sends.
   *
   * Raises:
   *   Error: The channel's own `stop()` failure. A bound that expires is
   *     reported as a cleanup failure instead: the channel stays owned and
   *     `close()` still owes — and waits for — the one stop in flight.
   */
  async stopActivated(timeoutMs: number): Promise<void> {
    validBound(timeoutMs, 'heartbeat_cleanup_bound_invalid')
    const previous = this.activated
    this.activated = null
    if (!previous) return
    try {
      await this.stop(previous, timeoutMs)
    } catch (error) {
      // A stop that will not settle inside the bound is reported, not
      // retried: exactly one attempt per channel is the ledger's contract, and
      // the superseded channel stays owned until close() awaits that attempt.
      if (!(error instanceof HeartbeatDeadlineExpired)) throw error
      this.report('heartbeat_sender_cleanup_failed', { phase: 'supersede', reason: error.reason })
    }
  }

  /**
   * Stop every channel this run opened, exactly once.
   *
   * Args:
   *   timeoutMs: The cleanup bound, from the retained activated policy's
   *     `io_timeout_ms`. It is applied to **each** teardown operation: the
   *     wait for an open that is still in flight and every channel's `stop()`
   *     get their own deadline, so shutdown never waits on uncancellable I/O.
   *
   * Raises:
   *   Error: Whatever a channel's `stop()` raised, or
   *     `heartbeat_sender_stop_deadline_exceeded` / `heartbeat_sender_open_deadline_exceeded`
   *     when a teardown operation outlives the bound. The failure reaches the
   *     caller: a clean exit follows cleanup, and a failed cleanup must never
   *     read as a clean exit.
   */
  async close(timeoutMs: number): Promise<void> {
    validBound(timeoutMs, 'heartbeat_cleanup_bound_invalid')
    this.sealed = true
    this.activated = null
    this.closing ??= (async () => {
      const failures: unknown[] = []
      // A channel that is still opening becomes owned the moment it resolves.
      // Wait for it inside the same configured bound. A bound that expires is
      // a cleanup failure the caller must see: the process may exit before
      // that channel ever appears, so nothing can stop it later. The open's
      // own rejection produced no channel, so nothing is owed for it.
      const inFlight = this.inFlight
      if (inFlight) {
        try {
          await deadline(inFlight, timeoutMs, SENDER_OPEN_DEADLINE)
        } catch (error) {
          if (error instanceof HeartbeatDeadlineExpired) failures.push(error)
        }
      }
      // A concurrent open may have set the active pointer while closing; no
      // cycle sends on it after this point.
      this.activated = null
      // One attempt per opened channel, each inside its own bound: a failing
      // or stalled stop must not skip the channels that still owe one. The
      // failure still reaches the caller, so a clean exit never follows a
      // cleanup that failed.
      for (const sender of [...this.opened]) {
        try { await this.stop(sender, timeoutMs) } catch (error) { failures.push(error) }
      }
      if (failures.length > 0) throw failures[0]
    })()
    await this.closing
  }

  /**
   * Stop one channel once, and wait for that single attempt inside a bound.
   *
   * Args:
   *   sender: The channel this run opened.
   *   timeoutMs: How long this caller waits for the stop.
   *
   * Returns:
   *   Nothing, once the channel's one and only stop attempt has settled.
   *
   * Raises:
   *   Error: Whatever the channel's `stop()` raised, or
   *     `HeartbeatDeadlineExpired` when the wait outlives the bound. Expiring
   *     the wait never starts a second stop: the attempt stays recorded, so a
   *     later caller awaits the same teardown and the channel is stopped at
   *     most once.
   */
  private stop(sender: LiveHeartbeatSender, timeoutMs: number): Promise<void> {
    const running = this.stopCalls.get(sender) ?? this.beginStop(sender)
    return deadline(running, timeoutMs, SENDER_STOP_DEADLINE)
  }

  /**
   * Start the one and only stop attempt for one channel and record it.
   *
   * Returns:
   *   The pending stop, which every later caller awaits instead of stopping
   *   the channel twice or returning before the first stop finished.
   */
  private beginStop(sender: LiveHeartbeatSender): Promise<void> {
    const teardown = (async () => { await sender.stop() })()
    this.stopCalls.set(sender, teardown)
    return teardown
  }
}

/**
 * Continuous live-config mode of the existing heartbeat scheduler. Runs the
 * behavioral entrypoint template (entrypoint_behavior.ts):
 *
 *   startup -> health -> steady -> [drain -> close -> exit 0]
 *                                  \-> [degraded -> settle owned senders -> exit 1]
 *
 * A fatal exit skips the drain and close **phases** on purpose: a deadline may
 * leave uncancellable Redis I/O in flight, and the service supervisor restarts
 * the process from durable state. It does not skip the sender ledger: the
 * production exit is `process.exit()`, after which no scheduled callback runs,
 * so the fatal handler settles the A2A channels this run owns — bounded by the
 * retained validated policy's `io_timeout_ms` — before the template exits.
 * The default context is the real process; an injected context runs the same
 * wiring against fakes.
 *
 * Sender activation is bounded by the validated revision's own `cycle_ms`, in
 * the health phase as well as in the steady cycle, so a stalled
 * `openSender()` reaches the failure path instead of holding startup open.
 * Every channel an open produced is owned by `HeartbeatSenderOwnership` and
 * is stopped exactly once — by the close phase, or by the fatal handler before
 * the exit — whether it resolved inside the activation bound, after it, or
 * after a stop signal cancelled startup. Each of those stops is itself bounded
 * by the retained validated policy's `io_timeout_ms`, and a bound that expires
 * is reported as `heartbeat_sender_cleanup_failed`.
 *
 * The bus client is settled the same way: its `close()` is called once and, when
 * the client answers with a promise, that completion is awaited inside the same
 * signed bound before the clean exit — so a teardown that rejects, stalls or is
 * still running cannot be followed by an exit 0, and a rejection is never lost
 * (`heartbeat_client_cleanup_failed`).
 */
export async function runLiveHeartbeatMain(argv: string[], context: LiveHeartbeatContext = processLiveHeartbeatContext()): Promise<EntrypointTrace> {
  const templateCtx: EntrypointContext = {
    env: () => context.env(),
    // The trace is recorded on the caller's ledger, not on a fresh copy: the
    // injected close events and in-flight operations are visible on the trace
    // the main returns. Production is unchanged: the default
    // context binds its own fresh ledger, and the close phase, the awaited
    // asynchronous bus close and the sender ledger run exactly as before.
    clients: context.clients,
    clock: context.clock,
    signals: context.signals,
    // Filled by startup: the provider needs the bootstrap argv, so it cannot
    // exist before it.
    config: { mode: context.healthMode(), read: () => Promise.reject(new Error('entrypoint_config_not_ready')) } as LiveConfigProvider,
    health: context.health,
    exit: code => context.exit(code),
    log: context.log,
  }
  const trace = createEntrypointTrace(templateCtx)
  /**
   * Activate the sender for one validated revision, under that revision's
   * own cycle bound, and check its capacity.
   */
  const activateSender = async (state: LiveHeartbeatRuntimeState, policy: LiveHeartbeatPolicy): Promise<void> => {
    if (!policy.enabled) return
    // Retain the validated policy before the open: shutdown bounds the
    // sender stop with its `io_timeout_ms`, and the stop signal can arrive
    // while this open is still in flight.
    state.activatedPolicy = policy
    const existing = state.senders.current
    if (existing && state.auth === policy.transport_auth) {
      // The existing channel owns the effective A2A body capacity. Check
      // every live revision before activation, including bounds-only edits.
      validateLiveHeartbeatSenderCapacity(policy, existing.getMaxSendBytes())
      return
    }
    // Supersede the previous channel, then open the new one bounded by the
    // revision's own `cycle_ms` — the same budget the steady cycle body
    // applies — so a stalled open fails into the fatal/shutdown path
    // instead of holding startup open. The ledger registers the channel
    // before the bound races the open, so a late resolution is owned too.
    // Both teardown operations of a re-open — the supersede stop and the
    // teardown bound remembered for the channel this open may produce — use
    // the same validated `io_timeout_ms` shutdown uses, so no teardown of a
    // signed channel is ever awaited without a deadline.
    await state.senders.stopActivated(policy.io_timeout_ms)
    const opened = await state.senders.open(() => context.openSender({ version: 1, enabled: true, targets: [],
      sender: { agentId: state.bootstrap.subject, transportAuth: policy.transport_auth } }), policy.cycle_ms, policy.io_timeout_ms)
    state.auth = policy.transport_auth
    validateLiveHeartbeatSenderCapacity(policy, opened.getMaxSendBytes())
  }
  const spec: EntrypointMainSpec = {
    // The service supervisor restarts on a non-zero exit; 0 is a clean stop
    // and must never read as fatal.
    fatalCode: 1,
    async startup(ctx) {
      const bootstrap = parseLiveHeartbeatArgs(argv)
      const env = ctx.env()
      if (!env.REDIS_URL || !env.NATS_URL || !env.A2A_SIGNING_KEY) throw new Error('heartbeat_bus_bootstrap_missing')
      const redis = await context.openRedis(env.REDIS_URL)
      ctx.clients.open('redis')
      const state: LiveHeartbeatRuntimeState = {
        bootstrap, redis,
        provider: context.buildProvider(bootstrap, redis),
        store: context.buildStore(redis),
        observer: context.buildObserver(),
        current: null, senders: new HeartbeatSenderOwnership(context.log), auth: null,
        activatedPolicy: null, cleanupPolicy: null,
        stopped: false, controller: new AbortController(),
        pendingRead: null,
      }
      ctx.config = state.provider as unknown as LiveConfigProvider
      return state as unknown as Record<string, unknown>
    },
    onSignal: (_ctx, raw) => {
      const state = raw as unknown as LiveHeartbeatRuntimeState
      // The cycle closure updates retained state; an object keeps that ownership
      // explicit across the next poll and shutdown as well as during activation.
      state.stopped = true
      state.controller.abort()
    },
    async registerHealth(ctx, raw) {
      const state = raw as unknown as LiveHeartbeatRuntimeState
      // The first live read arms the health gate before steady state. Steady
      // reuses it (pendingRead) so the read/cycle interleaving is unchanged.
      state.pendingRead = readLiveHeartbeatRevision(state.provider, state.bootstrap.subject, ctx.clock())
      recordConfigRead(trace)
      const first = await state.pendingRead
      // Retain the validated revision's teardown bound before anything can
      // fail: shutdown bounds the bus close with it even when this revision
      // never activates a sender.
      state.cleanupPolicy = first.policy
      await activateSender(state, first.policy)
      // Presence is the health-gate registration: a live revision was read
      // and validated. The contract-required mode requires it for a healthy
      // probe; ordinary mode does not.
      ctx.health.registerPresence()
      ctx.health.setState('healthy')
      context.log('heartbeat_live_config_loaded', {
        revision: first.revision, actor: first.actor, reason: first.reason, rollback_of_revision: first.rollback_of_revision,
      })
    },
    async steady(ctx, raw, _stop) {
      const state = raw as unknown as LiveHeartbeatRuntimeState
      // The loop starts immediately; the injected stop signal sets
      // state.stopped (onSignal) and aborts the in-flight cycle wait.
      try {
        while (!state.stopped) {
          const read = state.pendingRead ?? readLiveHeartbeatRevision(state.provider, state.bootstrap.subject, ctx.clock())
          if (state.pendingRead) state.pendingRead = null
          else recordConfigRead(trace)
          const next = state.current ? await deadline(read, state.current.policy.cycle_ms) : await read
          // The teardown bound follows the latest validated revision, so a
          // shutdown after a revision change waits inside the bound the
          // operator signed for that revision.
          state.cleanupPolicy = next.policy
          const cycleDeadlineMs = ctx.clock() + next.policy.cycle_ms
          await deadline((async () => {
            await activateSender(state, next.policy)
            if (next.revision !== state.current?.revision) context.log('heartbeat_live_config_loaded', {
              revision: next.revision, actor: next.actor, reason: next.reason, rollback_of_revision: next.rollback_of_revision,
            })
            state.current = next
            const sender = state.senders.current
            if (state.current.policy.enabled && sender) {
              const scheduler = new LiveHeartbeatScheduler({
                store: state.store,
                sender: sender as unknown as { callTool(name: 'a2a_send', args: Record<string, any>): Promise<any> },
                observe: async (target, policy, now) => {
                  const observationMs = Math.min(policy.io_timeout_ms, cycleDeadlineMs - ctx.clock() - policy.io_timeout_ms)
                  if (observationMs <= 0) throw new Error('pm_observation_budget_exhausted')
                  return await state.observer.observe(target, { ...policy, io_timeout_ms: observationMs }, now)
                },
                log,
              })
              await scheduler.poll(next)
            }
          })(), next.policy.cycle_ms)
          // Both projection read and cycle are bounded, so worst-case alert latency
          // includes the retained lease, two cycle budgets and the check interval.
          if (!state.stopped) await delay(next.policy.check_ms, undefined, { signal: state.controller.signal }).catch(error => {
            if (!state.stopped) throw error
          })
        }
      } catch (error) {
        // A deadline may leave uncancellable Redis/A2A I/O in flight. The
        // fatal path (spec.onFatal -> template exit) exits before releasing
        // the lease — the supervisor restarts from durable state — but it does
        // settle every sender this run owns before that exit.
        throw error
      }
    },
    // The template awaits this handler before it calls the context's exit, and
    // the production exit is `process.exit()`: a callback scheduled after that
    // never runs. So the ledger is not merely sealed here — what this run
    // already owns is stopped here too, inside the retained validated policy's
    // `io_timeout_ms`, so the exit cannot precede the teardown of a resource
    // this process opened.
    onFatal: async (_ctx, raw) => {
      const state = raw as unknown as LiveHeartbeatRuntimeState
      // Sealing stops a channel whose open resolves later on the spot, so a
      // deadline can never leave an opened sender unowned.
      state.senders.seal()
      // Every health-gate or cycle failure is a live-config failure, whether
      // it is the first read, a capacity check or a later revision read.
      context.log('heartbeat_live_fatal', { reason: 'live_config_or_cycle_failed' })
      const activated = state.activatedPolicy
      if (!activated) return
      // Cleanup on the fatal path is reported, never fatal on its own: the
      // supervisor restart code belongs to the failure that got here, and the
      // exit must not be held open past the configured bound.
      try {
        await state.senders.close(activated.io_timeout_ms)
      } catch (error) {
        context.log('heartbeat_sender_cleanup_failed', { phase: 'fatal', reason: error instanceof Error ? error.message : String(error) })
      }
    },
    async drain() {
      // The signal side effects (stopped flag, aborted cycle wait) completed in
      // onSignal and the loop has exited; the bounded sender cleanup is close().
    },
    async close(ctx, raw) {
      const state = raw as unknown as LiveHeartbeatRuntimeState
      const failures: unknown[] = []
      // The close order is trace evidence: observer first (no new work),
      // then the bus, then every sender this run opened.
      ctx.clients.close('observer')
      state.observer.close()
      ctx.clients.close('redis')
      // `close()` on the bus client only *starts* the teardown when the client
      // answers with a promise. That completion is awaited here, inside the
      // retained validated policy's `io_timeout_ms`: the clean exit below must
      // never be reported while a teardown this process started is still
      // running, and a close that rejects or stalls must never read as a clean
      // exit. The failure is collected rather than thrown on the spot, so a bus
      // teardown that did not finish still cannot skip the sender ledger below.
      try {
        await settleClientClose(() => state.redis.close(), state.cleanupPolicy?.io_timeout_ms ?? 0, BUS_CLOSE_DEADLINE)
      } catch (error) {
        failures.push(error)
        context.log('heartbeat_client_cleanup_failed', { phase: 'close', client: 'redis', reason: error instanceof Error ? error.message : String(error) })
      }
      // Sender cleanup is keyed on the retained activated policy and on the
      // ledger, never on the first steady-cycle context: a stop signal during
      // the first read or during the first sender open still stops every
      // channel that run opened, exactly once.
      const activated = state.activatedPolicy
      if (activated) {
        ctx.clients.begin('sender')
        // A stop that outlives the configured bound is reported here and then
        // rethrown: the run must not exit 0 on a cleanup that did not finish.
        try {
          await state.senders.close(activated.io_timeout_ms)
        } catch (error) {
          failures.push(error)
          context.log('heartbeat_sender_cleanup_failed', { phase: 'close', reason: error instanceof Error ? error.message : String(error) })
        } finally {
          ctx.clients.end('sender')
        }
      }
      // The first failure is the one the caller sees, so the sender-stop error
      // contract proved in the earlier rounds is unchanged.
      if (failures.length > 0) throw failures[0]
    },
  }
  await runEntrypointMain(spec, templateCtx, trace)
  return trace
}

function log(event: string, fields: Record<string, unknown>): void {
  console.error(JSON.stringify({ event, ...fields }))
}

/**
 * Race one operation against one configured bound.
 *
 * Args:
 *   operation: The work to wait for.
 *   ms: The bound, always a duration from a validated signed policy.
 *   reason: The identifier reported when the bound expires, so a stalled
 *     cycle, a stalled open and a stalled teardown stay distinguishable.
 *
 * Returns:
 *   Whatever the operation produced, when it settles inside the bound.
 *
 * Raises:
 *   HeartbeatDeadlineExpired: When the bound expires first. The operation
 *     itself is never cancelled — an A2A or Redis wait has no cancellation —
 *     which is exactly why every caller that awaits one here passes a bound.
 */
async function deadline<T>(operation: Promise<T>, ms: number, reason: string = CYCLE_DEADLINE): Promise<T> {
  let timer: ReturnType<typeof setTimeout> | undefined
  try {
    return await Promise.race([operation, new Promise<never>((_, reject) => {
      timer = setTimeout(() => reject(new HeartbeatDeadlineExpired(reason)), ms)
    })])
  } finally { clearTimeout(timer) }
}

/**
 * Start one client teardown and wait for **its completion** inside a bound.
 *
 * A client whose `close()` returns a promise has only *started* closing: the
 * sockets, the flush of buffered commands and the internal reconnect machinery
 * settle later. Returning without waiting for that promise loses the completion
 * — and, once the caller reports a clean exit, loses the rejection too, because
 * nothing is left observing it. This helper is the single place where that turn
 * is made, so every client teardown the run owns is waited for the same way.
 *
 * Args:
 *   close: The client's own `close()` call, invoked exactly once by the caller
 *     that owns the client.
 *   timeoutMs: The bound, from the retained validated policy's `io_timeout_ms`.
 *   reason: The identifier reported when the bound expires, so a stalled bus
 *     teardown stays distinguishable from a stalled channel stop.
 *
 * Returns:
 *   Nothing, once the teardown completed. A client that closes synchronously
 *   (returns nothing) has already completed and is awaited as such: nothing here
 *   forces an asynchronous close on a synchronous client.
 *
 * Raises:
 *   RangeError: `heartbeat_cleanup_bound_invalid` when no signed bound was
 *     retained. A missing bound is a configuration defect: it never degrades
 *     into an unbounded wait, and never into a silent pass.
 *   Error: Whatever the client's close rejected with, or
 *     `HeartbeatDeadlineExpired` when the bound expired. A teardown that did not
 *     finish is a cleanup failure the caller must report before it exits, so it
 *     is never swallowed here.
 */
async function settleClientClose(close: () => void | Promise<void>, timeoutMs: number, reason: string): Promise<void> {
  validBound(timeoutMs, 'heartbeat_cleanup_bound_invalid')
  const teardown = close()
  // A synchronous close has already completed: there is no promise to wait for.
  if (teardown === undefined || teardown === null) return
  await deadline(Promise.resolve(teardown), timeoutMs, reason)
}
