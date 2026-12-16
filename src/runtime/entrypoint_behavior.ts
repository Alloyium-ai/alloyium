// Behavioral entrypoint template.
//
// A packaged main is a phase sequence that runs against an injected context:
//
//   startup -> health -> steady -> [drain -> close -> exit 0]
//                                  \-> [degraded -> fatal handler -> exit fatalCode]
//
// Production binds the context to the real process (process env, real clients,
// real signals, process.exit). Tests inject fakes and run the same main wiring.
// The trace the template records is the coverage evidence: source-text
// assertions about an entrypoint are not accepted as coverage
// (tests/entrypoint_coverage.test.ts enforces this rule).
//
// Invariants enforced by assertEntrypointBehavior; the mutation canaries in
// tests/entrypoint_behavior.test.ts prove each one is detected:
//   omitted_registration     the health phase completes before steady, and
//                           presence is registered (the contract mode probe
//                           must be healthy before steady)
//   dropped_promise         a clean exit requires zero pending client
//                           operations
//   wrong_exit_code         a fatal path exits with the spec's fatal code
//                           (the supervisor restart code), a clean exit with 0
//   unused_config_provider  the injected config provider is read
//
// The contract-required health contract (createEntrypointHealth('contract'))
// reports healthy only when the state is healthy AND presence is registered.
// The ordinary mode requires the state only; presence is not a precondition.
// A fatal exit skips the drain and close *phases* on purpose: the service
// supervisor restarts the process from durable state, so an in-flight lease is
// released by the restart, not by the dying process. It does not skip the
// fatal handler: that handler is awaited before the exit, because production
// exits with process.exit() and nothing scheduled after that call ever runs.
// A main therefore gets exactly one chance to settle the resources it owns.

export const ENTRYPOINT_PHASES = ['startup', 'health', 'steady', 'drain', 'close', 'exit'] as const
export type EntrypointPhase = (typeof ENTRYPOINT_PHASES)[number]

export type EntrypointEnv = Record<string, string | undefined>

/** Injectable process signals. Production is ProcessSignalSource. */
export interface SignalSource {
  on(name: 'SIGTERM' | 'SIGINT', handler: () => void): void
  off(name: 'SIGTERM' | 'SIGINT', handler: () => void): void
}

export class ProcessSignalSource implements SignalSource {
  on(name: 'SIGTERM' | 'SIGINT', handler: () => void): void { process.on(name, handler) }
  off(name: 'SIGTERM' | 'SIGINT', handler: () => void): void { process.off(name, handler) }
}

export type HealthState = 'starting' | 'healthy' | 'degraded'
export type HealthMode = 'contract' | 'ordinary'

/** The health contract of a packaged main. */
export interface EntrypointHealth {
  readonly mode: HealthMode
  state: HealthState
  presence: boolean
  setState(state: HealthState): void
  registerPresence(): void
  /**
   * Contract mode: healthy only when the state is healthy and presence is
   * registered. Ordinary mode: the state alone.
   */
  probe(): 'healthy' | 'unhealthy'
}

export function createEntrypointHealth(mode: HealthMode): EntrypointHealth {
  const health: EntrypointHealth = {
    mode, state: 'starting', presence: false,
    setState(state: HealthState) { health.state = state },
    registerPresence() { health.presence = true },
    probe() {
      if (health.state !== 'healthy') return 'unhealthy'
      return health.mode === 'contract' && !health.presence ? 'unhealthy' : 'healthy'
    },
  }
  return health
}

/** Injectable live-configuration provider. The template counts its reads. */
export interface LiveConfigProvider {
  readonly mode: HealthMode
  read(options?: { purpose?: 'authorization' | 'configuration'; surface?: string; signal?: AbortSignal }): Promise<unknown>
}

/** Injectable service clients with an operation/order trace. */
export interface EntrypointClients {
  open(name: string): void
  close(name: string): void
  begin(name: string): void
  end(name: string): void
  pending(): number
  order(): string[]
}

export function createEntrypointClients(): EntrypointClients {
  const active = new Map<string, number>()
  const events: string[] = []
  return {
    open(name) { events.push(`open:${name}`) },
    close(name) { events.push(`close:${name}`) },
    begin(name) { active.set(name, (active.get(name) ?? 0) + 1) },
    end(name) {
      const remaining = (active.get(name) ?? 0) - 1
      if (remaining <= 0) active.delete(name)
      else active.set(name, remaining)
    },
    pending() { return [...active.values()].reduce((sum, count) => sum + count, 0) },
    order() { return [...events] },
  }
}

export interface EntrypointContext {
  env(): EntrypointEnv
  clients: EntrypointClients
  clock: () => number
  signals: SignalSource
  config: LiveConfigProvider
  health: EntrypointHealth
  exit(code: number): void
  log(event: string, fields: Record<string, unknown>): void
}

export interface EntrypointRuntime { [field: string]: unknown }

/** The phase sequence of a packaged main. */
export interface EntrypointMainSpec {
  /** Validate process inputs and open clients. A rejection is a start failure. */
  startup(ctx: EntrypointContext): Promise<EntrypointRuntime>
  /** Arm the health gate and register presence. Must end probe-healthy. */
  registerHealth(ctx: EntrypointContext, runtime: EntrypointRuntime): Promise<void>
  /** SIGTERM/SIGINT side effects, before the stop promise resolves. */
  onSignal?(ctx: EntrypointContext, runtime: EntrypointRuntime): void
  /**
   * A health or steady failure: settle owned resources and log the fatal
   * reason **before** the exit.
   *
   * The handler may return a promise and the template awaits it, because the
   * production exit is `process.exit()`: a cleanup scheduled after that call
   * never runs. A handler therefore has to be able to finish its teardown —
   * bounded by its own configured budget — before the process leaves.
   */
  onFatal?(ctx: EntrypointContext, runtime: EntrypointRuntime, error: unknown): void | Promise<void>
  /** Run until the injected signal resolves. A rejection is a fatal failure. */
  steady(ctx: EntrypointContext, runtime: EntrypointRuntime, stop: Promise<void>): Promise<void>
  /** Shutdown drain: the signal has resolved; bound any in-flight work. */
  drain(ctx: EntrypointContext, runtime: EntrypointRuntime): Promise<void>
  /** Close in the recorded order. */
  close(ctx: EntrypointContext, runtime: EntrypointRuntime): Promise<void>
  /** The exit code the service supervisor uses to restart the process. */
  fatalCode: number
}

export interface EntrypointTraceEvent {
  phase: EntrypointPhase | 'fatal'
  name: 'begin' | 'complete'
  at: number
}

export interface EntrypointTrace {
  events: EntrypointTraceEvent[]
  exit: { code: number } | null
  configReads: number
  clients: EntrypointClients
  health: EntrypointHealth
  /** True when the fatal path ran (degraded state, exit with the fatal code). */
  readonly fatal: boolean
}

export function createEntrypointTrace(ctx: EntrypointContext): EntrypointTrace {
  return {
    events: [], exit: null, configReads: 0, clients: ctx.clients, health: ctx.health,
    get fatal() { return this.events.some(event => event.phase === 'fatal') },
  }
}

/** Thrown to abort the template after a recorded non-zero exit. */
export class EntrypointExited extends Error {
  constructor(public readonly code: number) { super(`entrypoint_exit:${code}`) }
}

/** Count one live-config read. The read count is trace evidence. */
export function recordConfigRead(trace: EntrypointTrace): void {
  trace.configReads += 1
}

/**
 * Run a packaged main's phase sequence against the injected context.
 *
 * A startup rejection propagates (the process start fails). A health or steady
 * rejection is fatal: the state degrades, the fatal handler is awaited (it owns
 * the teardown that must happen before a `process.exit()`), the fatal event is
 * logged, the exit handler is called with the spec's fatal code and the drain
 * and close phases are skipped. A clean stop runs drain, close, then exit(0).
 *
 * Args:
 *   spec: The phase sequence to run.
 *   ctx: The injected process seams.
 *   trace: The recorder; a new one is created when the caller omits it.
 *
 * Raises:
 *   EntrypointExited: After a recorded fatal exit, to abort the template.
 *   unknown: A startup rejection, or a rejection from the drain or close
 *     phase — a cleanup that did not finish never reads as a clean exit.
 */
export async function runEntrypointMain(spec: EntrypointMainSpec, ctx: EntrypointContext, trace: EntrypointTrace = createEntrypointTrace(ctx)): Promise<void> {
  const phase = (p: EntrypointPhase | 'fatal', name: 'begin' | 'complete'): void => {
    trace.events.push({ phase: p, name, at: ctx.clock() })
  }
  // Every exit call, including one the main makes inside a phase, is
  // recorded on the trace before it reaches the context. First code wins:
  // a clean exit(0) after a recorded fatal exit stays a fatal trace.
  const exit = (code: number): void => {
    if (trace.exit === null) trace.exit = { code }
    ctx.exit(code)
  }
  const mainCtx: EntrypointContext = { ...ctx, exit }
  phase('startup', 'begin')
  const runtime = await spec.startup(mainCtx)
  phase('startup', 'complete')
  // The stop signal is registered before the health phase, matching the
  // original main (handlers before the loop): a stop during the first read is
  // captured, not lost until steady state. Steady exits on the recorded side
  // effect; the resolved stop promise is the template's join point.
  let signalHandler: (() => void) | null = null
  let resolveStop: () => void
  const stop = new Promise<void>(resolve => { resolveStop = resolve })
  signalHandler = () => {
    spec.onSignal?.(mainCtx, runtime)
    resolveStop()
  }
  ctx.signals.on('SIGTERM', signalHandler)
  ctx.signals.on('SIGINT', signalHandler)
  phase('health', 'begin')
  try {
    await spec.registerHealth(mainCtx, runtime)
    if (ctx.health.probe() !== 'healthy') throw new Error('entrypoint_health_not_ready')
    phase('health', 'complete')
    phase('steady', 'begin')
    await spec.steady(mainCtx, runtime, stop)
  } catch (error) {
    ctx.health.setState('degraded')
    phase('fatal', 'begin')
    // Await the fatal handler before the exit: production exits with
    // process.exit(), which discards anything still scheduled, so a cleanup
    // that was only started would never complete. A handler that fails must
    // not swallow the supervisor restart code, so its rejection is reported
    // and the fatal exit still runs.
    try {
      await spec.onFatal?.(mainCtx, runtime, error)
    } catch (fatalCleanupError) {
      ctx.log('entrypoint_fatal_cleanup_failed', {
        reason: 'fatal_cleanup_rejected', error: fatalCleanupError instanceof Error ? fatalCleanupError.message : String(fatalCleanupError),
      })
    }
    ctx.log('entrypoint_fatal', { reason: 'entrypoint_failure', error: error instanceof Error ? error.message : String(error) })
    exit(spec.fatalCode)
    // A recorded non-zero exit ends the template without drain or close: the
    // service supervisor restarts the process from durable state.
    throw new EntrypointExited(spec.fatalCode)
  } finally {
    if (signalHandler) {
      ctx.signals.off('SIGTERM', signalHandler)
      ctx.signals.off('SIGINT', signalHandler)
    }
  }
  phase('steady', 'complete')
  phase('drain', 'begin')
  await spec.drain(mainCtx, runtime)
  phase('drain', 'complete')
  phase('close', 'begin')
  await spec.close(mainCtx, runtime)
  phase('close', 'complete')
  phase('exit', 'begin')
  exit(0)
  phase('exit', 'complete')
}

export interface EntrypointBehaviorVerdict {
  ok: boolean
  violations: string[]
}

/**
 * Verify a recorded trace against the template's invariants. This is the
 * mutation detector: each mutation class in
 * tests/entrypoint_behavior.test.ts is proven to produce a violation here.
 */
export function assertEntrypointBehavior(trace: EntrypointTrace, spec: Pick<EntrypointMainSpec, 'fatalCode'>): EntrypointBehaviorVerdict {
  const violations: string[] = []
  const begins = trace.events.filter(event => event.name === 'begin').map(event => event.phase)
  const index = (phase: string): number => begins.indexOf(phase as EntrypointPhase)

  const requireOrder = (first: string, second: string): void => {
    const firstAt = index(first)
    const secondAt = index(second)
    if (firstAt < 0 || secondAt < 0 || firstAt > secondAt) violations.push(`order:${first} must precede ${second}`)
  }
  requireOrder('startup', 'health')
  requireOrder('health', 'steady')
  if (trace.fatal) {
    requireOrder('steady', 'fatal')
    if (index('drain') >= 0) violations.push('fatal: drain must not run after a fatal exit')
    if (index('close') >= 0) violations.push('fatal: close must not run after a fatal exit')
    if (index('exit') >= 0) violations.push('fatal: a clean exit must not follow a fatal exit')
  } else {
    requireOrder('steady', 'drain')
    requireOrder('drain', 'close')
    requireOrder('close', 'exit')
  }

  if (!trace.exit) {
    violations.push('exit: no exit was recorded')
  } else if (trace.fatal) {
    if (trace.exit.code !== spec.fatalCode) violations.push(`exit: fatal code is ${trace.exit.code}, expected ${spec.fatalCode}`)
    if (trace.exit.code === 0) violations.push('exit: a fatal path must not exit 0')
  } else if (trace.exit.code !== 0) {
    violations.push(`exit: clean code is ${trace.exit.code}, expected 0`)
  }

  if (!trace.fatal && trace.clients.pending() > 0) {
    violations.push(`pending: ${trace.clients.pending()} client operations were still in flight at a clean exit (dropped promise)`)
  }
  if (trace.configReads < 1) violations.push('config: the injected config provider was never read')
  if (!trace.health.presence) violations.push('presence: health registration was omitted')
  if (trace.health.state === 'degraded' && !trace.fatal) violations.push('health: the state degraded without a fatal exit')
  return { ok: violations.length === 0, violations }
}
