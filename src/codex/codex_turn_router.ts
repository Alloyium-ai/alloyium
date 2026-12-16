/**
 * Routes Codex app-server notifications to turns by exact thread ID and turn ID.
 *
 * One app-server process serves every concurrent job of a gateway. A turn-scoped notification
 * reaches an owner only by its exact `(threadId, turnId)` pair:
 * 1. a bound route, whose turn ID is the exact `turn/start` response value of a batch turn or of a
 *    realtime turn start;
 * 2. the fallback, which accepts only the exact active turn of the realtime session on the thread;
 * 3. while a route on the thread waits for its `turn/start` response, the per-thread buffer holds
 *    the notification until its owner binds. Only notifications without a known owner wait there.
 * A turn-output notification with a missing or unknown ID reaches no owner: the router drops it,
 * counts it by reason code, and writes a rate-limited log line that holds only reason codes and
 * counts, never notification content. Buffered and late notifications follow the same rule.
 * Output lost to a buffer overflow is charged to the exact turn ID; the owner that binds that turn
 * learns the loss through `CodexTurnRoute.lost` and its `onIncomplete` callback.
 *
 * Protocol scopes (Codex app-server v2, checked against `codex app-server generate-ts` 0.162.1):
 * - connection scope: no `threadId` (for example `account/rateLimits/updated`);
 * - thread scope: `threadId` and no turn ID (for example `thread/status/changed`);
 * - turn scope: `threadId` and `turnId` or `turn.id` (every method in `CODEX_TURN_OUTPUT_METHODS`).
 * Connection-scope and thread-scope notifications carry no turn output, so they never reach a batch
 * turn. They go to the fallback only (the realtime session registry, which owns its own threads).
 */

/** Drop reason codes. Each is a stable protocol of the log line and the counters. */
export const CODEX_TURN_ROUTE_DROP_REASONS = ['missing_thread_id', 'missing_turn_id', 'unknown_thread', 'unknown_turn', 'buffer_overflow'] as const
export type CodexTurnRouteDropReason = typeof CODEX_TURN_ROUTE_DROP_REASONS[number]

/**
 * Turn-scoped methods that carry batch turn output or lifecycle. These are app-server protocol
 * method names (invariants). `turn/failed` is the legacy terminal that the batch handler still reads.
 */
export const CODEX_TURN_OUTPUT_METHODS: ReadonlySet<string> = new Set([
  'turn/started', 'item/agentMessage/delta', 'item/completed', 'turn/completed', 'turn/failed', 'error',
])

export type CodexTurnRouteLimits = { bufferMax: number; dropLogIntervalMs: number }
export type CodexTurnRouteOutcome = 'delivered' | 'buffered' | 'fallback' | 'scope' | 'unrouted' | CodexTurnRouteDropReason
type Notification = { method?: unknown; params?: unknown }
type Handler = (m: any) => void

export function codexNotificationThreadId(m: unknown): string {
  const params = m && typeof m === 'object' ? (m as any).params ?? {} : {}
  return typeof params.threadId === 'string'
    ? params.threadId
    : typeof params.thread?.id === 'string'
      ? params.thread.id
      : ''
}

export function codexNotificationTurnId(m: unknown): string {
  const params = m && typeof m === 'object' ? (m as any).params ?? {} : {}
  return typeof params.turnId === 'string'
    ? params.turnId
    : typeof params.turn?.id === 'string'
      ? params.turn.id
      : ''
}

/** One turn start. `turnId` is empty while the `turn/start` response is pending. */
export class CodexTurnRoute {
  turnId = ''
  /** Turn-output notifications of this exact turn that a buffer overflow dropped. */
  lost = 0
  constructor(readonly threadId: string, readonly handler: Handler, readonly onIncomplete?: (route: CodexTurnRoute) => void) {}
}

function isTurnOutput(m: Notification): boolean {
  return typeof m?.method === 'string' && CODEX_TURN_OUTPUT_METHODS.has(m.method)
}

function routeKey(threadId: string, turnId: string): string {
  return JSON.stringify([threadId, turnId])
}

export class CodexTurnRouter {
  private bound = new Map<string, CodexTurnRoute>()
  private pending = new Map<string, Set<CodexTurnRoute>>()
  private openRoutes = new Map<string, number>()
  private buffers = new Map<string, Notification[]>()
  /** Per thread: overflow losses by exact turn ID, held until an owner binds that turn. */
  private lostByThread = new Map<string, Map<string, number>>()
  private windowDrops = new Map<CodexTurnRouteDropReason, number>()
  private totalDrops = new Map<CodexTurnRouteDropReason, number>()
  private lastDropLogAt: number | undefined
  private limits: CodexTurnRouteLimits
  private readonly log: (line: string) => void
  /** Exact realtime ownership: true only when the realtime session on the thread owns this exact active turn. */
  private readonly fallback: (m: any) => boolean
  private readonly now: () => number

  constructor(opts: { limits: CodexTurnRouteLimits; log: (line: string) => void; fallback?: (m: any) => boolean; now?: () => number }) {
    this.limits = opts.limits
    this.log = opts.log
    this.fallback = opts.fallback ?? (() => false)
    this.now = opts.now ?? Date.now
  }

  /** Apply live limits. The gateway calls this with the validated worker settings of each turn. */
  configure(limits: CodexTurnRouteLimits): void { this.limits = limits }

  /** Open a pending route just before `turn/start` is sent. */
  open(threadId: string, handler: Handler, onIncomplete?: (route: CodexTurnRoute) => void): CodexTurnRoute {
    const route = new CodexTurnRoute(threadId, handler, onIncomplete)
    const pending = this.pending.get(threadId) ?? new Set<CodexTurnRoute>()
    pending.add(route)
    this.pending.set(threadId, pending)
    this.openRoutes.set(threadId, (this.openRoutes.get(threadId) ?? 0) + 1)
    return route
  }

  /**
   * Bind the exact `turn/start` turn ID, charge this turn's overflow losses to the route, then
   * replay the notifications buffered for it. `onIncomplete` runs before the replay, so a replayed
   * terminal already sees the loss.
   */
  bind(route: CodexTurnRoute, turnId: string): void {
    if (!turnId) throw new Error('turn_route_missing_turn_id')
    const key = routeKey(route.threadId, turnId)
    const owner = this.bound.get(key)
    if (owner && owner !== route) throw new Error('turn_route_conflict')
    route.turnId = turnId
    this.bound.set(key, route)
    route.lost += this.claimLost(route.threadId, turnId)
    if (route.lost > 0) route.onIncomplete?.(route)
    this.leavePending(route)
  }

  /** Close a route on every exit path. Unclaimed buffered notifications are settled. */
  close(route: CodexTurnRoute): void {
    const key = routeKey(route.threadId, route.turnId)
    if (route.turnId && this.bound.get(key) === route) this.bound.delete(key)
    const open = (this.openRoutes.get(route.threadId) ?? 1) - 1
    if (open > 0) this.openRoutes.set(route.threadId, open)
    else this.openRoutes.delete(route.threadId)
    this.leavePending(route)
  }

  /** Route one notification to exactly one owner, the thread-scope fallback, or a counted drop. */
  route(m: Notification): CodexTurnRouteOutcome {
    const threadId = codexNotificationThreadId(m)
    const turnId = codexNotificationTurnId(m)
    if (threadId && turnId) return this.routeTurnScoped(m, threadId, turnId)
    if (!isTurnOutput(m)) { this.fallback(m); return 'scope' }
    return this.drop(threadId ? 'missing_turn_id' : 'missing_thread_id')
  }

  dropCounts(): Record<CodexTurnRouteDropReason, number> {
    return Object.fromEntries(CODEX_TURN_ROUTE_DROP_REASONS.map(reason => [reason, this.totalDrops.get(reason) ?? 0])) as Record<CodexTurnRouteDropReason, number>
  }

  private routeTurnScoped(m: Notification, threadId: string, turnId: string): CodexTurnRouteOutcome {
    // A known owner, bound route or exact realtime active turn, goes before the buffer.
    const exact = this.bound.get(routeKey(threadId, turnId))
    if (exact) { exact.handler(m); return 'delivered' }
    if (this.fallback(m)) return 'fallback'
    if (this.pending.has(threadId)) return this.buffer(m, threadId, turnId)
    if (!isTurnOutput(m)) return 'unrouted'
    return this.drop(this.openRoutes.has(threadId) ? 'unknown_turn' : 'unknown_thread')
  }

  private buffer(m: Notification, threadId: string, turnId: string): CodexTurnRouteOutcome {
    const buffered = this.buffers.get(threadId) ?? []
    if (buffered.length >= this.limits.bufferMax) {
      if (isTurnOutput(m)) this.recordLost(threadId, turnId)
      return this.drop('buffer_overflow')
    }
    buffered.push(m)
    this.buffers.set(threadId, buffered)
    return 'buffered'
  }

  /** Charge a dropped turn-output notification to its exact turn ID until an owner binds it. */
  private recordLost(threadId: string, turnId: string): void {
    const lost = this.lostByThread.get(threadId) ?? new Map<string, number>()
    if (lost.has(turnId) || lost.size < this.limits.bufferMax) {
      lost.set(turnId, (lost.get(turnId) ?? 0) + 1)
      this.lostByThread.set(threadId, lost)
      return
    }
    // More distinct lost turn IDs than the bound: any pending owner on the thread can own this one.
    for (const route of this.pending.get(threadId) ?? []) route.lost++
  }

  private claimLost(threadId: string, turnId: string): number {
    const lost = this.lostByThread.get(threadId)
    const count = lost?.get(turnId) ?? 0
    lost?.delete(turnId)
    return count
  }

  private leavePending(route: CodexTurnRoute): void {
    const pending = this.pending.get(route.threadId)
    if (!pending?.delete(route)) return
    if (!pending.size) this.pending.delete(route.threadId)
    this.flush(route.threadId)
  }

  /**
   * Deliver buffered notifications whose exact owner is now known. Once no route on the thread is
   * pending, drop the rest with a reason code and forget unclaimed losses (already counted).
   */
  private flush(threadId: string): void {
    const stillPending = this.pending.has(threadId)
    if (!stillPending) this.lostByThread.delete(threadId)
    const buffered = this.buffers.get(threadId)
    if (!buffered) return
    const kept: Notification[] = []
    for (const m of buffered) {
      const exact = this.bound.get(routeKey(threadId, codexNotificationTurnId(m)))
      if (exact) exact.handler(m)
      else if (this.fallback(m)) continue
      else if (stillPending) kept.push(m)
      else if (isTurnOutput(m)) this.drop('unknown_turn')
    }
    if (kept.length) this.buffers.set(threadId, kept)
    else this.buffers.delete(threadId)
  }

  private drop(reason: CodexTurnRouteDropReason): CodexTurnRouteDropReason {
    this.totalDrops.set(reason, (this.totalDrops.get(reason) ?? 0) + 1)
    this.windowDrops.set(reason, (this.windowDrops.get(reason) ?? 0) + 1)
    const now = this.now()
    if (this.lastDropLogAt === undefined || now - this.lastDropLogAt >= this.limits.dropLogIntervalMs) {
      this.log(`turn-route dropped notifications ${formatCounts(this.windowDrops)} totals ${formatCounts(this.totalDrops)}`)
      this.windowDrops.clear()
      this.lastDropLogAt = now
    }
    return reason
  }
}

function formatCounts(counts: Map<CodexTurnRouteDropReason, number>): string {
  return CODEX_TURN_ROUTE_DROP_REASONS.filter(reason => counts.has(reason)).map(reason => `${reason}=${counts.get(reason)}`).join(',')
}
