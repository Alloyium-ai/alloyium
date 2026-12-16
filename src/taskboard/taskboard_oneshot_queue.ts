// taskboard_oneshot_queue.ts — one-shot build-queue delivery for the taskboard dispatcher.
//
// PURE module: no import-time side effects, no socket, no bus join. Safe to import from `bun test`.
//
// Ticket #12024 (epic #10194). A task that moves Backlog -> In Progress is no longer only
// brokered into a long-lived Codex peer by `a2a-launcher`; it can be handed to the fleet-wide
// one-shot queue, which runs a disposable Developer build from a clean checkout and opens a PR.
// This module owns BOTH halves of that hand-off:
//
//   INTAKE   `XADD oneshot:intake * spec <JSON>`  — exactly one entry per ticket.
//   RESULTS  consumer group `taskboard-dispatcher` on `oneshot:results` — one ticket comment
//            per result id, ACKed only after the comment landed (at-least-once, no duplicates).
//
// `OneshotIntakeSpec` follows ticket #12023 round 5 and extends build intake with `pr_base`
//. The queue publisher must preserve that target separately from the clone base.
// `max_tokens` and the timeout are deliberately NOT sent: the queue applies
// its own floors (65536 tokens, 480 minutes) and the dispatcher must not be able to lower them.
//
// Failure posture: every unresolved input (repo, base, endpoint) fails CLOSED with a named error,
// so the event naks and is redelivered instead of enqueuing a build against a guessed repo.
// The base branch is never `main`/`master` from any source, including the operator override.
import { createHash } from 'node:crypto'
import { existsSync, readFileSync } from 'node:fs'
import endpointRegistryDocument from '../../config/oneshot-endpoint-registry.json' with { type: 'json' }
import { hostname } from 'node:os'
import { isFullGitCommit, isSignedWorkflowBase } from '../agents/git_commit.ts'
import { DISPATCH_TIMER_MAX_MS, validDispatchHttpDeadlineMs } from './taskboard_dispatch_reliability.ts'
import { sanitizeTaskboardText } from './taskboard_tools.ts'
import { bindDirectRequester, type RuntimeConfigResolver } from '../runtime/runtime_config_plane.ts'
import type { OneshotExecutionSelection } from './taskboard_oneshot_routing.ts'
import {
  resolveTaskboardProjectRepo,
  safeGitRef,
  type TaskboardProjectRepoResolver,
} from './taskboard_project_repo_resolver.ts'

/** Stream a build spec is pushed onto. Fixed by the queue's intake contract. */
export const ONESHOT_INTAKE_STREAM = 'oneshot:intake'
/** Stream the queue publishes terminal job outcomes on. */
export const ONESHOT_RESULTS_STREAM = 'oneshot:results'
/** Consumer group this dispatcher reads results with. */
export const ONESHOT_RESULTS_GROUP = 'taskboard-dispatcher'
/** `requester` value that marks a result as ours. Anything else is acked and ignored. */
export const ONESHOT_REQUESTER = 'taskboard-dispatcher'
/** Only build jobs are dispatched today; the queue accepts other kinds later. */
export const ONESHOT_KIND = 'build'
/** The one-shot role the queue materializes. */
export const ONESHOT_ROLE = 'developer'
/** Contract ceiling on the inline prompt. Longer prompts are truncated, never spilled to a ref. */
export const ONESHOT_PROMPT_MAX_BYTES = 64 * 1024
/** Slug ceiling inside `feat/<task_id>-<slug>`. */
export const ONESHOT_BRANCH_SLUG_MAX = 40
/** Schema of the named endpoint registry manifest, config/oneshot-endpoint-registry.json. */
export const ONESHOT_ENDPOINT_REGISTRY_SCHEMA = 'alloyium.oneshot.endpoint-registry.v1'
/** The local endpoint aliases, each with its local model, and the default alias. */
export type OneshotEndpointRegistry = {
  readonly aliases: readonly string[]
  readonly models: ReadonlyMap<string, string>
  readonly defaultAlias: string
}
// An endpoint alias is a queue host name; `codex` names the hosted backend and is never local.
const ENDPOINT_ALIAS_RE = /^[a-z][a-z0-9-]{0,31}$/
const ENDPOINT_MODEL_RE = /^[a-z0-9][a-z0-9._-]{0,63}$/
const HOSTED_ENDPOINT = 'codex'

/**
 * Validate an endpoint registry document. The queue's alias set is fixed by its protocol, so it
 * lives in one named manifest instead of a code literal.
 *
 * @param document The parsed manifest.
 * @returns The registry.
 * @throws Error `oneshot_endpoint_registry_invalid` for any schema, key, grammar, duplicate or
 *   default-alias defect. A defect fails closed: the module refuses to load.
 */
export function parseOneshotEndpointRegistry(document: unknown): OneshotEndpointRegistry {
  const invalid = () => new Error('oneshot_endpoint_registry_invalid')
  const doc = document as Record<string, unknown> | null
  if (!doc || typeof doc !== 'object' || Array.isArray(doc) || doc.schema !== ONESHOT_ENDPOINT_REGISTRY_SCHEMA
    || Object.keys(doc).some(key => !['schema', 'default_alias', 'endpoints'].includes(key))
    || !Array.isArray(doc.endpoints) || doc.endpoints.length === 0) throw invalid()
  const models = new Map<string, string>()
  for (const entry of doc.endpoints as unknown[]) {
    const row = entry as Record<string, unknown> | null
    if (!row || typeof row !== 'object' || Array.isArray(row) || Object.keys(row).some(key => key !== 'alias' && key !== 'model')
      || typeof row.alias !== 'string' || !ENDPOINT_ALIAS_RE.test(row.alias) || row.alias === HOSTED_ENDPOINT
      || typeof row.model !== 'string' || !ENDPOINT_MODEL_RE.test(row.model)
      || models.has(row.alias) || [...models.values()].includes(row.model)) throw invalid()
    models.set(row.alias, row.model)
  }
  if (typeof doc.default_alias !== 'string' || !models.has(doc.default_alias)) throw invalid()
  return { aliases: Object.freeze([...models.keys()]), models, defaultAlias: doc.default_alias }
}

/** The loaded registry. A missing or invalid manifest stops the module from loading. */
export const ONESHOT_ENDPOINT_REGISTRY = parseOneshotEndpointRegistry(endpointRegistryDocument)
/** Endpoint aliases the queue resolves. An unknown alias fails closed, it never defaults. */
export const ONESHOT_ENDPOINTS: readonly string[] = ONESHOT_ENDPOINT_REGISTRY.aliases
/** A local endpoint alias from the registry, or the hosted `codex` backend. */
export type OneshotEndpoint = string
/**
 * Whether `value` is one local endpoint alias or a comma-separated list of them.
 *
 * @param value The endpoint value to check.
 * @param endpoints The alias set. Production passes {@link ONESHOT_ENDPOINTS} from the registry.
 */
export function isOneshotLocalEndpointList(value: unknown, endpoints: readonly string[] = ONESHOT_ENDPOINTS): value is string {
  if (typeof value !== 'string' || value.length === 0) return false
  return value.split(',').every(alias => endpoints.includes(alias))
}
/** The local model of an endpoint alias in the registry, or null for an alias outside it. */
export function oneshotLocalModel(alias: string, registry: OneshotEndpointRegistry = ONESHOT_ENDPOINT_REGISTRY): string | null {
  return registry.models.get(alias) ?? null
}
/** Used when `TASKBOARD_DISPATCH_ONESHOT_ENDPOINT` is unset or blank. */
export const ONESHOT_DEFAULT_ENDPOINT: OneshotEndpoint = ONESHOT_ENDPOINT_REGISTRY.defaultAlias
/** Default queue priority. */
export const ONESHOT_DEFAULT_PRIORITY = 50
/** Results poll interval, and the XREADGROUP BLOCK window. */
export const ONESHOT_RESULTS_POLL_MS_DEFAULT = 2_000
/** Entries read per XREADGROUP. */
export const ONESHOT_RESULTS_COUNT_DEFAULT = 16
/**
 * Idle time before a pending results entry is considered abandoned and claimed back.
 *
 * It has to exceed the worst realistic comment latency, or a live but slow consumer would have its
 * entries stolen mid-flight. 60s is an order of magnitude above a taskboard comment POST.
 */
export const ONESHOT_RESULTS_RECLAIM_MIN_IDLE_MS_DEFAULT = 60_000
/**
 * How often the read loop re-reads this consumer's own PEL and reclaims dead consumers' entries.
 *
 * A failed comment POST is the common cause of a pending entry, and the read loop only re-reads
 * pending entries when the READ fails. With the read path green and the taskboard down, a restart
 * would otherwise be the only thing that lands the comment. 30s bounds that latency.
 */
export const ONESHOT_RESULTS_SWEEP_MS_DEFAULT = 30_000
/** Upper bound on XAUTOCLAIM cursor rounds per reclaim, so a huge PEL cannot block the loop. */
const ONESHOT_RESULTS_RECLAIM_MAX_ROUNDS = 20
/** `idempotency_key` prefix. The queue dedupes on this, so a re-move cannot enqueue twice. */
export const ONESHOT_IDEMPOTENCY_PREFIX = 'taskboard:'
/**
 * The queue's `task` field is a decimal STRING, never a JSON number.
 *
 * The queue lists `task` among its required-string intake fields and refuses any present-but
 * non-string value (`task must be a string, got 12024`) BEFORE its own `String()` coercion runs,
 * so a numeric `task` fails EVERY taskboard build. Ticket #12024 contract check, 2026-09-28.
 */
export const ONESHOT_TASK_ID_RE = /^[0-9]+$/
/**
 * Result statuses that END the ticket's build: each one settles the agent run exactly once.
 *
 * Anything outside {@link ONESHOT_NON_TERMINAL_STATUSES} counts as terminal, including a status
 * this dispatcher has never seen. That is deliberate: an unrecognized status that was treated as
 * non-terminal would leave the run on `spawning` forever with nothing left to settle it.
 */
export const ONESHOT_TERMINAL_STATUSES = ['done', 'failed', 'refused', 'cancelled', 'timed_out'] as const
/**
 * Known result statuses that are NOT final.
 *
 * `retried` is a queue-side infra-retry notice published under the SAME job id as the eventual
 * terminal event. Treating it as final froze the ticket at "retried" and dropped the real outcome
 * as a duplicate, so it is informational only: it never settles the run and it never occupies
 * the dedupe slot of the terminal result.
 */
export const ONESHOT_NON_TERMINAL_STATUSES = ['retried'] as const

/** Bases that must never receive a fleet build, whatever configured them. */
const FORBIDDEN_BASES = new Set(['main', 'master'])
/** The fleet release line `release-01.MM.DD[a-z]`: fixed width, so a name sort is a date sort. */
const RELEASE_BASE_RE = /^release-[0-9]{2}\.[0-9]{2}\.[0-9]{2}[a-z]?$/
/**
 * The fleet release naming convention `release-01.<MM>.<DD><letters>`: a fixed `01`, a valid
 * month and day, and one or more letters. Base discovery accepts only this grammar.
 */
const FLEET_RELEASE_BASE_RE = /^release-01\.(0[1-9]|1[0-2])\.(0[1-9]|[12][0-9]|3[01])[a-z]+$/
/** `owner/name` for the queue's `repo` field. */
const REPO_SLUG_RE = /^[A-Za-z0-9._-]{1,100}\/[A-Za-z0-9._-]{1,100}$/
/** How many recent intake specs to remember for duplicate reporting. */
const RECORDED_SPEC_MAX = 500

/** The exact JSON object the queue expects under the intake stream's `spec` field. */
export type OneshotIntakeSpec = {
  kind: typeof ONESHOT_KIND
  role: typeof ONESHOT_ROLE
  profile?: 'architect' | 'developer'
  /** `owner/name`, never a URL. The queue clones it with its own credentials. */
  repo: string
  /** Clone authority stays on the release branch, including redispatch. */
  base: string
  /** PR target, independent of the clone base. Defaults to base for older producers. */
  pr_base?: string
  /** Authenticated originating implementation agent at admission, retained on the receipt only. */
  origin_agent_id?: string | null
  /** Optional immutable checkout source from the exact signed workflow. */
  source_sha?: string
  /** New branch for the one-shot build. */
  branch: string
  prompt: string
  endpoint: OneshotEndpoint
  priority: number
  /** Decimal STRING ticket id (`'12024'`), never a JSON number. See {@link ONESHOT_TASK_ID_RE}. */
  task: string
  requester: typeof ONESHOT_REQUESTER
  idempotency_key: string
  backend?: 'codex' | 'pi'
  model?: string
  effort?: string
  routing_revision?: number
  routing_sha256?: string
  routing_source?: string
  thread_key?: string
}

/** One terminal `oneshot:results` entry. Field names are the queue's, verbatim. */
function oneshotIntakeEntryId(value: unknown): string | null {
  return typeof value === 'string' && /^\d+-\d+$/.test(value) ? value : null
}
export type OneshotResultEvent = {
  /** Stream entry id. Used for XACK only, never shown as the job identity. */
  entryId: string
  /** The queue's job id (the entry's `id` field). This is what the comment dedupes on. */
  id: string
  status: string
  exit?: string
  verdict?: string
  pr?: string
  head?: string
  source_sha?: string
  publishing_base?: string
  job_dir?: string
  idempotency_key?: string
  requester?: string
  intake_entry_id?: string
  reason?: string
  backend?: string
  model?: string
  effort?: string
  routing_revision?: string
  routing_sha256?: string
  thread_key?: string
  effective_backend?: string
  effective_model?: string
  effective_effort?: string
  preferred_backend?: string
  preferred_model?: string
  preferred_effort?: string
}

/** Minimal Redis surface. Lets tests inject a fake that enforces stream semantics. */
export type OneshotRedis = {
  send(cmd: string, args: Array<string | number>): Promise<any>
}

/**
 * Remembers the intake entry id produced for an idempotency key.
 *
 * `clear` is optional so an externally supplied ledger keeps compiling; a ledger without it
 * behaves the way an unbounded one always did — the re-move retry never un-dedupes. The
 * dispatcher's own ledger implements it, because the re-move retry is the documented recovery
 * path from `oneshot_no_result` and it has to actually work on a running process.
 */
export type OneshotIntakeLedger = {
  get(idempotencyKey: string): Promise<string | null> | string | null
  record(idempotencyKey: string, entryId: string): Promise<void> | void
  /** Forget one key so the next submit for the same ticket pushes a fresh intake. */
  clear?(idempotencyKey: string, expectedEntryId?: string): Promise<boolean | void> | boolean | void
  /** Atomic ledgers: accept a new intake, or bind this event to the existing receipt. */
  submitAtomic?(key: string, eventId: string, stream: string, spec: OneshotIntakeSpec,
    prompt?: { truncated: boolean; note: string }): Promise<OneshotIntakeReceipt & { duplicate: boolean }>
  /** Atomic ledgers: this event's receipt, or the active receipt bound to this event; null when neither exists. */
  claimExisting?(key: string, eventId: string): Promise<OneshotIntakeReceipt | null>
}

/**
 * Intake errors that leave the outcome unknown or retryable: a Redis reply can follow durable
 * acceptance, and a receipt read can fail before preflight. The dispatcher keeps the event and its
 * claim for these; any other refusal is a terminal preflight failure.
 */
export const ONESHOT_INTAKE_RETRYABLE_ERRORS = ['oneshot_intake_push_failed', 'oneshot_intake_push_unacknowledged',
  'oneshot_intake_receipt_unavailable'] as const

/** One accepted intake as an atomic ledger stores it, with the prompt cut evidence of its acceptance. */
export type OneshotIntakeReceipt = { id: string; spec: OneshotIntakeSpec; promptTruncated: boolean; promptNote: string }

/**
 * Process-local ledger.
 *
 * The durable guards are the queue's `idempotency_key` and the agent run. This ledger only ever
 * holds a ticket while its build is unresolved: {@link OneshotIntakeClient.clearTask} drops the
 * entry once a terminal result is observed or the await bound fires, which is what makes the
 * documented re-move retry (Backlog -> In Progress) work without restarting the dispatcher.
 */
export class MemoryOneshotIntakeLedger implements OneshotIntakeLedger {
  private ids = new Map<string, string>()

  async get(idempotencyKey: string): Promise<string | null> {
    return this.ids.get(idempotencyKey) ?? null
  }

  async record(idempotencyKey: string, entryId: string): Promise<void> {
    this.ids.set(idempotencyKey, entryId)
  }

  async clear(idempotencyKey: string): Promise<void> {
    this.ids.delete(idempotencyKey)
  }

  size(): number {
    return this.ids.size
  }
}

export type OneshotIntakeSubmitRequest = {
  taskId: number | null
  projectId: number | null
  epicId?: number | null
  title?: string | null
  description?: string | null
  taskboardUrl?: string | null
  /** Raw task payload, forwarded to the project -> repo resolver. */
  task?: Record<string, unknown>
  eventId?: string
}

export type OneshotIntakeSubmitResult =
  | {
      ok: true
      id: string
      /** True when this call found an already-recorded intake and pushed nothing. */
      duplicate: boolean
      /** Null when the intake was recorded by an earlier process and only its id survived. */
      spec: OneshotIntakeSpec | null
      /** True when the ticket text was cut anywhere on the way into the prompt. */
      promptTruncated?: boolean
      /** Comment-safe line naming what was cut; empty when nothing was. */
      promptNote?: string
    }
  | { ok: false; error: string; detail?: unknown }

/** Returns the queue's idempotency key for a ticket. */
export function oneshotIdempotencyKey(taskId: number): string {
  return `${ONESHOT_IDEMPOTENCY_PREFIX}${taskId}`
}

/** Extracts the ticket id from an intake/result idempotency key. */
export function oneshotTaskIdFromKey(key: string | null | undefined): number | null {
  if (typeof key !== 'string') return null
  const trimmed = key.trim()
  if (!trimmed.startsWith(ONESHOT_IDEMPOTENCY_PREFIX)) return null
  // Read-only acceptance of the per-event form `taskboard:<task>:event:<sha256>` that the 1080bfec
  // dispatcher wrote: a job in flight at the cutover still maps to its ticket. New
  // intake keeps the per-task form `taskboard:<task>`.
  const raw = trimmed.slice(ONESHOT_IDEMPOTENCY_PREFIX.length).replace(/:event:[a-f0-9]{64}$/, '')
  if (!/^[1-9][0-9]{0,14}$/.test(raw)) return null
  const parsed = Number(raw)
  return Number.isSafeInteger(parsed) ? parsed : null
}

/**
 * The await-watchdog member for ONE dispatch generation of one ticket.
 *
 * `taskboard:<task_id>:<intake_entry_id>`. The intake entry id is the stream id the queue's Redis
 * assigned to the intake `XADD`, so it is unique per build AND directly comparable with the
 * stream id of the result that answers it: both ids come off the same server, so their order is
 * the order the bus saw them in, and a result can only answer an intake that precedes it. Keying
 * the await on the ticket alone made every terminal result clear whatever the ticket happened to be
 * waiting on, so a late or replayed result for a dead build disarmed the live build's bound.
 *
 * @param taskId Ticket id.
 * @param intakeEntryId The intake stream id of this build, when the caller has one.
 * @returns The sorted-set member. Without an intake entry id the member degrades to the bare
 *   ticket key, which {@link parseOneshotAwaitMember} reports as an unknown generation.
 */
export function oneshotAwaitMember(taskId: number, intakeEntryId?: string | null): string {
  const base = oneshotIdempotencyKey(taskId)
  const generation = typeof intakeEntryId === 'string' ? intakeEntryId.trim() : ''
  return generation ? `${base}:${generation}` : base
}

/**
 * Split an await member into its ticket and its dispatch generation.
 *
 * @param member One member of the await sorted set.
 * @returns The ticket id plus the intake entry id it was armed for (`null` for a bare,
 *   pre-generation member), or null when the member names no ticket at all.
 */
export function parseOneshotAwaitMember(
  member: string,
): { taskId: number; intakeEntryId: string | null } | null {
  if (typeof member !== 'string' || !member.startsWith(ONESHOT_IDEMPOTENCY_PREFIX)) return null
  const rest = member.slice(ONESHOT_IDEMPOTENCY_PREFIX.length)
  const colon = rest.indexOf(':')
  const rawTask = colon < 0 ? rest : rest.slice(0, colon)
  const taskId = oneshotTaskIdFromKey(`${ONESHOT_IDEMPOTENCY_PREFIX}${rawTask}`)
  if (taskId == null) return null
  const generation = colon < 0 ? '' : rest.slice(colon + 1).trim()
  return { taskId, intakeEntryId: generation.length > 0 ? generation : null }
}

/** Parse one Redis stream id (`<ms>-<seq>`) into its two integers, or null when it is not one. */
function parseOneshotStreamId(value?: string | null): [number, number] | null {
  if (typeof value !== 'string') return null
  const match = /^([0-9]+)-([0-9]+)$/.exec(value.trim())
  if (!match) return null
  const ms = Number(match[1])
  const seq = Number(match[2])
  if (!Number.isSafeInteger(ms) || !Number.isSafeInteger(seq)) return null
  return [ms, seq]
}

/**
 * Compare two Redis stream ids by arrival order on the bus.
 *
 * The intake entry id and the result entry id are both assigned by the SAME Redis server, so this
 * comparison never involves the dispatcher's clock, which is what makes it usable as a
 * happens-before test between a dispatch and an answer.
 *
 * @param a First stream id.
 * @param b Second stream id.
 * @returns Negative when `a` is older, 0 when equal, positive when `a` is newer; null when either
 *   side is not a stream id, meaning the order cannot be established at all.
 */
export function compareOneshotStreamIds(a?: string | null, b?: string | null): number | null {
  const left = parseOneshotStreamId(a)
  const right = parseOneshotStreamId(b)
  if (left == null || right == null) return null
  return left[0] - right[0] || left[1] - right[1]
}

/**
 * TTL applied to each commented-result marker, in seconds.
 *
 * The marker is a sorted set on the SHARED dev bus and nothing else ever removes from it, so
 * without a TTL it grows for the life of the Redis instance. Every member is scored by the moment
 * it was written and pruned against this window on the next write, so the bound holds under steady
 * traffic rather than only after a long silence. 30 days is far past the queue's outbox redelivery
 * window, so no result that could still be re-published loses its dedupe marker.
 */
export const ONESHOT_COMMENTED_TTL_SEC_DEFAULT = 30 * 24 * 60 * 60
/**
 * Cap on the process-local commented-id memo, in ids.
 *
 * The durable dedupe is the Redis set; the memo is a fast path. Unbounded, a dispatcher that runs
 * for months would grow one Set entry per result forever, so the oldest ids are evicted first and
 * fall back to the `ZSCORE` check.
 */
export const ONESHOT_COMMENTED_MEMO_MAX_DEFAULT = 10_000

/**
 * Insertion-ordered, size-bounded id memo.
 *
 * `Set` preserves insertion order, so evicting the first key drops the oldest entry. Losing an
 * entry costs one extra `ZSCORE` round-trip, never a duplicate comment: the Redis sorted set is
 * the authority.
 */
export class OneshotIdMemo {
  private ids = new Set<string>()

  constructor(private max: number = ONESHOT_COMMENTED_MEMO_MAX_DEFAULT) {}

  has(id: string): boolean {
    return this.ids.has(id)
  }

  add(id: string): void {
    if (this.ids.has(id)) return
    this.ids.add(id)
    while (this.max > 0 && this.ids.size > this.max) {
      const oldest = this.ids.values().next().value
      if (oldest === undefined) break
      this.ids.delete(oldest)
    }
  }

  get size(): number {
    return this.ids.size
  }
}

/**
 * Parse a TTL-in-seconds setting, refusing anything that would remove the bound.
 *
 * A zero, negative or unparseable value must NOT mean "never expire": the whole point of the
 * setting is that the set cannot grow forever. Anything invalid falls back to the default.
 */
export function oneshotTtlSec(value: string | undefined, fallback: number): number {
  const raw = value?.trim()
  if (!raw) return fallback
  const parsed = Number(raw)
  return Number.isSafeInteger(parsed) && parsed > 0 ? parsed : fallback
}

/**
 * The Redis sorted set of one-shot dispatches awaiting their result.
 *
 * Member is `taskboard:<task_id>`, score is the deadline in epoch milliseconds. A sorted set is
 * used rather than a plain key per ticket so the sweep is one `ZRANGEBYSCORE` and the awaiting set
 * survives a dispatcher restart — which is exactly the outage that would otherwise lose the timer.
 */
export function oneshotAwaitKey(group: string): string {
  return `oneshot:dispatch:await:${group}`
}

/**
 * The Redis sorted set holding the result ids this group has already commented.
 *
 * Member is the result id (or `<id>#<status>` for a non-terminal notice), score is the comment
 * time in epoch milliseconds. The marker survives the process, which is what keeps a restarted
 * dispatcher, a reclaim of a dead consumer's entry and a queue-side re-publish from commenting a
 * ticket twice. Each member expires on its own score — every write prunes the members older than
 * {@link ONESHOT_COMMENTED_TTL_SEC_DEFAULT} — so the structure is bounded under continuous traffic
 * instead of only after the same span of total silence. The key-level TTL is refreshed on every
 * write as the backstop for a group that goes quiet.
 *
 * The `v2` in the name is a TYPE version, not a release stamp. The base release wrote this key as a
 * plain SET; round 6 changed it to a sorted set under the same name, and both the read and the
 * write fail open, so any bus that already held the SET answered WRONGTYPE forever and the durable
 * exactly-once marker was silently dead after the upgrade (it cannot self-heal: the stale key stays
 * a set until its own TTL). A versioned name makes the two shapes physically incapable of colliding,
 * which also covers the mixed-version window where an old container is still writing the SET.
 */
export function oneshotCommentedKey(group: string): string {
  return `oneshot:results:commented:v2:${group}`
}

/**
 * True when Redis refused a command because the key holds a different type.
 *
 * A type clash is not a transient failure: retrying answers the same way until the key ages out, so
 * it is reported apart from the ordinary "redis busy" path and names the key an operator must clear.
 */
export function isOneshotWrongTypeError(error: unknown): boolean {
  return /WRONGTYPE/i.test(error instanceof Error ? error.message : String(error ?? ''))
}

/**
 * The Redis sorted set of await-timeout notices this group has already posted.
 *
 * Member is `taskboard:<task_id>`, score is the notice time in epoch milliseconds. The await
 * watchdog re-arms a member on any hook failure, so without this marker a persistently failing
 * run-row update re-posts the same "never reported back" comment on every sweep forever. The
 * marker makes the re-arm retry ONLY the failing write.
 *
 * The scope is one build EPISODE: a dispatch that actually arms a new intake releases the ticket's
 * marker ({@link OneshotTimeoutNoticeLedger.clearNotice}), because the next build that never
 * answers has to be able to tell the ticket. Each member carries its own deadline for the same
 * reason the commented-result marker does - see {@link oneshotCommentedKey}.
 *
 * The `v2` in the name is a TYPE version, for exactly the reason {@link oneshotCommentedKey} has
 * one. The earlier rounds of this series wrote this key as a plain SET (`SADD`/`SISMEMBER`, commit
 * `ffef0aa`), and the sorted-set rewrite kept the name while both the read and the write fail
 * open. A bus that still held the SET therefore answered WRONGTYPE on every sweep, `alreadyPosted`
 * answered "not posted" and `markPosted` wrote nothing: the once-per-episode control silently went
 * OFF and the watchdog re-posted the same "never reported back" comment on every sweep for as long
 * as the run-row update kept failing. A versioned name makes the two shapes physically incapable of
 * colliding, which also covers the mixed-version window where an old container is still writing the
 * SET and any rollback of this series.
 */
export function oneshotTimeoutNoticeKey(group: string): string {
  return `oneshot:dispatch:timeout-noticed:v2:${group}`
}

/**
 * Resolve the endpoint alias for an intake.
 *
 * @param value Raw `TASKBOARD_DISPATCH_ONESHOT_ENDPOINT` value.
 * @returns The alias, or the `east` default when unset/blank. An unrecognized alias is refused
 *   rather than silently defaulted, because the endpoint selects which host runs the build.
 */
export function normalizeOneshotEndpoint(
  value: string | undefined,
): { ok: true; endpoint: OneshotEndpoint } | { ok: false; error: 'oneshot_endpoint_invalid' } {
  const raw = value?.trim().toLowerCase()
  if (!raw) return { ok: true, endpoint: ONESHOT_DEFAULT_ENDPOINT }
  const match = ONESHOT_ENDPOINTS.find((candidate) => candidate === raw)
  return match ? { ok: true, endpoint: match } : { ok: false, error: 'oneshot_endpoint_invalid' }
}

/**
 * Build the work branch name for a ticket.
 *
 * @param taskId Ticket id.
 * @param title Ticket title; slugified, capped at 40 characters.
 * @returns `feat/<taskId>-<slug>`, always a legal single-segment git ref.
 * @throws Error: If taskId is not a positive safe integer.
 */
export function oneshotBranchName(taskId: number, title: string | null | undefined): string {
  if (!Number.isSafeInteger(taskId) || taskId <= 0) throw new Error('oneshot_task_id_invalid')
  const slug = oneshotSlug(title ?? '', ONESHOT_BRANCH_SLUG_MAX)
  return `feat/${taskId}-${slug || 'task'}`
}

/**
 * Lowercase, git-safe, hyphen-separated slug bounded to `max` characters.
 *
 * @param value Arbitrary text (a ticket title, a project name).
 * @param max Maximum slug length.
 * @returns The slug, possibly empty. A long slug is cut at a word boundary, never mid-word.
 */
export function oneshotSlug(value: string, max: number): string {
  const slug = String(value ?? '')
    .normalize('NFKD')
    .replace(/[\u0300-\u036f]/g, '')
    .toLowerCase()
    .replace(/[^a-z0-9]+/g, '-')
    .replace(/^-+|-+$/g, '')
  if (slug.length <= max) return slug
  const clipped = slug.slice(0, max + 1)
  const cut = clipped.lastIndexOf('-')
  return (cut >= Math.floor(max / 2) ? clipped.slice(0, cut) : clipped.slice(0, max)).replace(/-+$/g, '')
}

/**
 * Derive the queue's `owner/name` repo slug from a git URL or an scp-style remote.
 *
 * A remote carrying userinfo (`a remote URL with embedded credentials`) is refused outright: the token
 * must never be re-emitted, and a credentialed remote means the caller handed us a secret-bearing
 * value that belongs nowhere near a queue spec.
 *
 * @param url A remote such as `http://host/org/repo.git` or `git@host:org/repo.git`.
 * @returns `owner/name`, or null when the value is not a two-segment remote path.
 */
export function oneshotRepoSlugFromUrl(url: string | null | undefined): string | null {
  const raw = url?.trim()
  if (!raw || /[\s\x00-\x1f\x7f?#]/.test(raw)) return null
  let path: string
  const scheme = raw.match(/^[a-z][a-z0-9+.-]*:\/\/(.+)$/i)
  if (scheme) {
    const rest = scheme[1]!
    const slash = rest.indexOf('/')
    if (slash <= 0) return null
    // Userinfo in an HTTP remote is a credential, not a path segment.
    if (rest.slice(0, slash).includes('@')) return null
    path = rest.slice(slash + 1)
  } else {
    const scp = raw.match(/^[A-Za-z0-9._-]+@([^/:]+):(.+)$/)
    if (!scp) return null
    path = scp[2]!
  }
  path = path.replace(/\.git$/i, '').replace(/^\/+|\/+$/g, '')
  if (!REPO_SLUG_RE.test(path)) return null
  const segments = path.split('/')
  if (segments.some((segment) => segment === '.' || segment === '..')) return null
  return path
}

/**
 * Parse `<project_id>=<branch>[,...]` (commas or newlines) into a project lookup.
 *
 * @param value Raw `TASKBOARD_DISPATCH_PROJECT_BASE_MAP` value.
 * @returns Project id to branch map. Entries with an illegal git ref are dropped, not trusted.
 */
export function parseProjectBaseMap(value: string | undefined): Map<number, string> {
  const map = new Map<number, string>()
  if (!value) return map
  for (const chunk of value.split(/[,\n]+/)) {
    const entry = chunk.trim()
    if (!entry) continue
    const at = entry.indexOf('=')
    if (at <= 0 || at === entry.length - 1) continue
    const projectId = Number(entry.slice(0, at).trim())
    if (!Number.isSafeInteger(projectId) || projectId <= 0) continue
    const ref = safeGitRef(entry.slice(at + 1))
    if (ref && !isPromptGitRef(ref)) continue
    if (ref) map.set(projectId, ref)
  }
  return map
}

/**
 * Pick the newest `release-*` branch by name.
 *
 * The fleet line is `release-01.MM.DD[a-z]` with zero-padded month and day, so a plain descending
 * string sort is also a chronological sort and `release-01.09.26a` correctly beats
 * `release-01.09.26`. Only that spelling counts: a repository whose release branch is named some
 * other way (`release-notes`, `release-candidate`) yields null and the dispatcher fails closed for
 * a `TASKBOARD_DISPATCH_PROJECT_BASE_MAP` override, instead of building from a branch that is not
 * a release at all.
 *
 * @param branches Branch names as reported by the git host.
 * @returns The newest release branch, or null when there is none (the caller must fail closed).
 */
export function newestReleaseBranch(branches: Iterable<string>): string | null {
  const candidates = [...branches]
    .map((branch) => (typeof branch === 'string' ? branch.trim() : ''))
    .filter((branch) => RELEASE_BASE_RE.test(branch) && !FORBIDDEN_BASES.has(branch.toLowerCase()))
  if (!candidates.length) return null
  return candidates.sort((a, b) => (a < b ? 1 : a > b ? -1 : 0))[0] ?? null
}

/** Reads a Forgejo token from the dispatcher-scoped paths/env the deploy already stamps. */
export function configuredOneshotForgejoToken(env: Record<string, string | undefined>): string {
  const paths = [
    env.TASKBOARD_DISPATCH_ONESHOT_FORGEJO_TOKEN_PATH,
    env.FORGEJO_TOKEN_PATH,
    env.FORGEJO_PUSH_TOKEN_PATH,
  ]
  for (const path of paths) {
    const candidate = path?.trim()
    if (!candidate) continue
    try {
      if (!existsSync(candidate)) continue
      const value = readFileSync(candidate, 'utf8').trim()
      if (value) return value
    } catch {
      // An unreadable secret file is not a reportable error: the token never appears in a reason.
    }
  }
  for (const key of ['TASKBOARD_DISPATCH_ONESHOT_FORGEJO_TOKEN', 'FORGEJO_API_TOKEN', 'FORGEJO_TOKEN']) {
    const value = env[key]?.trim()
    if (value) return value
  }
  return ''
}

export type OneshotBranchListerResult =
  | { ok: true; branches: string[]; heads?: Record<string, string>; timestamps?: Record<string, number> }
  | { ok: false; error: string }

/**
 * Select a fresh round and pin the previous round's published commits. Never reuse a branch.
 *
 * @param stem The generated, git-safe ticket branch name.
 * @param listed Complete remote branch listing, including commit ids for existing rounds.
 * @returns The unused branch plus the previous head, or a closed failure when it cannot be pinned.
 */
export function selectOneshotRound(stem: string, listed: Extract<OneshotBranchListerResult, { ok: true }>):
  | { ok: true; branch: string; previous?: { branch: string; head: string } }
  | { ok: false; error: string } {
  const ticketId = stem.match(/^(?:feat|fix)\/([0-9]+)-[a-z0-9]+(?:-[a-z0-9]+)*$/)?.[1]
  if (!ticketId) return { ok: false, error: 'oneshot_branch_invalid' }
  // This is the dispatcher's generated branch grammar, not Git's much broader ref grammar.
  const generatedRef = new RegExp(`^(?:feat|fix)/${ticketId}-[a-z0-9]+(?:-[a-z0-9]+)*(?:-r[1-9][0-9]*)?$`)
  // A title may itself end in rN. Published appended rounds identify initial stems;
  // the current title is only initial when it has no established parent family.
  const published = new Set(listed.branches.filter(branch => generatedRef.test(branch) && isPromptGitRef(branch)))
  const initialStems = new Set<string>()
  const roundFamilies = new Map<string, string>()
  for (const branch of published) {
    const suffix = branch.match(/-r([1-9][0-9]*)$/)
    const round = Number(suffix?.[1])
    if (suffix && round >= 2 && Number.isSafeInteger(round) && round < Number.MAX_SAFE_INTEGER) {
      const family = branch.slice(0, -suffix[0].length)
      initialStems.add(family)
      roundFamilies.set(branch, family)
    }
  }
  const currentFamily = roundFamilies.get(stem)
  // A published parent or a distinct sibling proves that this title names an
  // appended round. A lone rN title remains initial, as does a stem with its own rounds.
  const establishedFamily = currentFamily && (published.has(currentFamily)
    || [...roundFamilies].some(([branch, family]) => branch !== stem && family === currentFamily))
  if (!establishedFamily) initialStems.add(stem)
  const candidates: Array<{ branch: string; stem: string; round: number; timestamp: number }> = []
  for (const branch of listed.branches) {
    if (!branch.startsWith(`feat/${ticketId}-`) && !branch.startsWith(`fix/${ticketId}-`)) continue
    if (!generatedRef.test(branch) || !isPromptGitRef(branch)) continue
    // Appended rounds start at r2 with canonical decimal spelling. r0, r01 and r1
    // are valid title words, including when the ticket title has subsequently changed.
    const suffix = initialStems.has(branch) ? null : branch.match(/-r([1-9][0-9]*)$/)
    const round = suffix ? Number(suffix[1]) : 1
    // Overflowing rounds are unrelated listing noise, never an intake failure.
    if (suffix && (!Number.isSafeInteger(round) || round >= Number.MAX_SAFE_INTEGER)) continue
    const appended = suffix && round >= 2
    const timestamp = listed.timestamps?.[branch]
    candidates.push({
      branch, stem: appended ? branch.slice(0, -suffix[0].length) : branch, round: appended ? round : 1,
      timestamp: Number.isFinite(timestamp) ? timestamp! : 0,
    })
  }
  if (!candidates.length) return { ok: true, branch: stem }
  // Forgejo reports the published head's timestamp. Old/custom listers without timestamps
  // retain numeric round ordering; the branch tie-break makes API page order irrelevant.
  candidates.sort((a, b) => b.timestamp - a.timestamp || b.round - a.round || b.branch.localeCompare(a.branch))
  const previous = candidates[0]!
  const head = listed.heads?.[previous.branch]
  if (!head || head.length !== 40 || !/^[0-9a-f]{40}$/i.test(head)) return { ok: false, error: 'oneshot_previous_head_unresolved' }
  // Occupancy is independent of title disambiguation: a branch can look like an
  // initial title stem and still occupy a numeric suffix in the selected family.
  const occupied = new Set(listed.branches)
  let round = 1
  const prefix = `${previous.stem}-r`
  for (const branch of occupied) {
    if (!branch.startsWith(prefix)) continue
    const suffix = branch.slice(prefix.length)
    if (!/^[1-9][0-9]*$/.test(suffix)) continue
    const number = Number(suffix)
    if (Number.isSafeInteger(number) && number < Number.MAX_SAFE_INTEGER) round = Math.max(round, number)
  }
  let branch: string
  do {
    round += 1
    if (!Number.isSafeInteger(round)) return { ok: false, error: 'oneshot_round_exhausted' }
    branch = `${previous.stem}-r${round}`
  } while (occupied.has(branch))
  return { ok: true, branch, previous: { branch: previous.branch, head: head.toLowerCase() } }
}

/** The ticket scope of a round lookup: the ticket id and its known release base. */
export type OneshotBranchScope = { taskId: number; base: string }

/**
 * Resolves branch data of an `owner/name` repository.
 *
 * Without a scope it reads the `release-` refs for base discovery. With a scope it reads the
 * base branch and the `feat/<taskId>-` and `fix/<taskId>-` ticket branches for round selection.
 */
export type OneshotBranchLister = (repoSlug: string, scope?: OneshotBranchScope) => Promise<OneshotBranchListerResult>

export type OneshotCommitVerifier = (repo: string, commit: string, base: string) => Promise<{ ok: true; sha: string; base: string } | { ok: false; error: string }>

/** Verify read authority and the full object id. A branch name cannot replace a source pin. */
export function forgejoCommitVerifier(opts: {
  env?: Record<string, string | undefined>; fetchImpl?: typeof fetch; token?: string
  /** Live per-request deadline from the signed reliability row; absent means no verifier. */
  deadlineMs?: () => Promise<number>
} = {}): OneshotCommitVerifier | null {
  const env = opts.env ?? process.env
  const base = env.FORGEJO_URL?.trim().replace(/\/+$/, '')
  const deadlineMs = opts.deadlineMs
  if (!base || !deadlineMs) return null
  const token = opts.token ?? configuredOneshotForgejoToken(env)
  return async (repo, commit, target) => {
    if (!REPO_SLUG_RE.test(repo) || !repo.split('/').every(part => /^[A-Za-z0-9][A-Za-z0-9._-]*$/.test(part))
      || !isFullGitCommit(commit) || !isSignedWorkflowBase(target)) return { ok: false, error: 'oneshot_source_pin_invalid' }
    let deadline: number
    try { deadline = await deadlineMs() } catch { return { ok: false, error: 'oneshot_source_deadline_unavailable' } }
    if (!validDispatchHttpDeadlineMs(deadline)) return { ok: false, error: 'oneshot_source_deadline_unavailable' }
    try {
      const authority = new URL(base)
      if (!['http:', 'https:'].includes(authority.protocol) || authority.username || authority.password || authority.search || authority.hash) {
        return { ok: false, error: 'oneshot_source_authority_invalid' }
      }
      const get = async (path: string) => {
        const response = await (opts.fetchImpl ?? fetch)(`${base}/api/v1/repos/${repo}${path ? '/' + path : ''}`, {
          headers: { Accept: 'application/json', ...(token ? { Authorization: `Bearer ${token}` } : {}) },
          redirect: 'error', signal: AbortSignal.timeout(deadline),
        })
        if (!response.ok) throw Error('lookup_failed')
        return await response.json() as any
      }
      const repository = await get('')
      if (repository.full_name !== repo || repository.permissions?.pull !== true) return { ok: false, error: 'oneshot_source_repository_unauthorized' }
      const object = await get(`git/commits/${commit}`)
      if (object.sha !== commit) return { ok: false, error: 'oneshot_source_commit_mismatch' }
      const branch = await get(`branches/${encodeURIComponent(target)}`)
      if (branch.name !== target || (branch.commit?.id ?? branch.commit?.sha) !== commit) return { ok: false, error: 'oneshot_source_base_mismatch' }
      return { ok: true, sha: commit, base: target }
    } catch { return { ok: false, error: 'oneshot_source_commit_lookup_failed' } }
  }
}

/** Live runtime-config key of the branch lookup limits. Part of the signed runtime-plane consumer contract. */
export const ONESHOT_BRANCH_LOOKUP_CONFIG_KEY = 'taskboard.oneshot.branch-lookup'
/** The live limits of one branch lookup, from {@link ONESHOT_BRANCH_LOOKUP_CONFIG_KEY}. */
export type OneshotBranchLookupLimits = {
  /** Ceiling on one response body, counted while it streams. */
  max_body_bytes: number
  /** Ceiling on the rows of one ticket ref prefix, skipped rows included. */
  max_ticket_refs: number
  /** One deadline for all requests of a scoped lookup. */
  scoped_budget_ms: number
}
/** Git ref grammar: the namespace of branch refs. */
const HEAD_REF_PREFIX = 'refs/heads/'
/** Branch grammar: the fleet release prefix that base discovery reads. */
const RELEASE_REF_PREFIX = 'release-'
/** Branch grammar: the generated ticket branch kinds that round selection reads. */
const TICKET_REF_KINDS = ['feat/', 'fix/'] as const
/** Git object id grammar: a full SHA-1 commit id. */
const COMMIT_SHA_RE = /^[0-9a-f]{40}$/i

/**
 * Read and validate the branch lookup limits. The lister calls it at the start of each lookup.
 *
 * @param config The signed DB-to-Redis runtime plane, which audits each revision and rollback.
 * @returns The limits, or null for a missing, stale, fallback, invalid or unreadable row.
 */
export async function oneshotBranchLookupLimits(config: OneshotRuntimeConfig | null | undefined): Promise<OneshotBranchLookupLimits | null> {
  if (!config) return null
  try {
    const result = await config.config({ requester: bindDirectRequester(ONESHOT_REQUESTER), key: ONESHOT_BRANCH_LOOKUP_CONFIG_KEY })
    if (!result.found || result.stale || result.fallback || result.migration_mode !== 'store') return null
    const value = result.value as Partial<Record<keyof OneshotBranchLookupLimits, unknown>> | null
    if (!value || typeof value !== 'object') return null
    const { max_body_bytes, max_ticket_refs, scoped_budget_ms } = value
    if (!positiveSafeInteger(max_body_bytes) || !positiveSafeInteger(max_ticket_refs)
      || !positiveSafeInteger(scoped_budget_ms) || scoped_budget_ms > DISPATCH_TIMER_MAX_MS) return null
    return { max_body_bytes, max_ticket_refs, scoped_budget_ms }
  } catch {
    return null
  }
}

/**
 * Whether a value is a positive safe integer.
 *
 * @param value The untrusted value of one live limit.
 * @returns True for a safe integer above zero.
 */
function positiveSafeInteger(value: unknown): value is number {
  return Number.isSafeInteger(value) && (value as number) > 0
}

/** A closed lookup failure. `code` is one error code of the branch lookup. */
class BranchLookupError extends Error {
  constructor(readonly code: string) {
    super(code)
  }
}

/** The validated inputs of one lookup. */
type BranchLookup = {
  /** `<FORGEJO_URL>/api/v1/repos/<owner>/<name>`, each segment encoded. */
  api: string
  token: string
  fetchImpl: typeof fetch
  /** The live per-request deadline. */
  deadlineMs: number
  limits: OneshotBranchLookupLimits
  /** Aborted when the lookup returns, so no request outlives it. */
  signal: AbortSignal
  /** Epoch milliseconds at which a scoped lookup stops. Absent for base discovery. */
  until?: number
}

/**
 * Send one GET to the repository API and read its JSON body.
 *
 * @param lookup The lookup context.
 * @param path The encoded path below the repository, or '' for the repository itself.
 * @returns The JSON body and the response headers, or null for HTTP 404.
 * @throws BranchLookupError `oneshot_base_lookup_failed` for a transport fault, a redirect, an
 *   abort, the deadline, another HTTP status or invalid JSON; `oneshot_base_lookup_truncated` for a
 *   body above `max_body_bytes`.
 */
async function forgejoGetJson(lookup: BranchLookup, path: string): Promise<{ value: unknown; headers: Headers } | null> {
  const remaining = lookup.until === undefined ? lookup.deadlineMs : lookup.until - Date.now()
  if (remaining < 1) throw new BranchLookupError('oneshot_base_lookup_failed')
  let response: Response
  try {
    response = await lookup.fetchImpl(`${lookup.api}${path ? `/${path}` : ''}`, {
      headers: { Accept: 'application/json', Authorization: `Bearer ${lookup.token}` },
      redirect: 'error',
      signal: AbortSignal.any([lookup.signal, AbortSignal.timeout(Math.min(lookup.deadlineMs, remaining))]),
    })
  } catch {
    throw new BranchLookupError('oneshot_base_lookup_failed')
  }
  if (!response.ok) {
    await response.body?.cancel().catch(() => undefined)
    if (response.status === 404) return null
    throw new BranchLookupError('oneshot_base_lookup_failed')
  }
  const text = await readBoundedBody(response, lookup.limits.max_body_bytes)
  try {
    return { value: JSON.parse(text), headers: response.headers }
  } catch {
    throw new BranchLookupError('oneshot_base_lookup_failed')
  }
}

/**
 * Read a response body and count its bytes while it streams.
 *
 * @param response The response to read.
 * @param maxBytes The live body ceiling.
 * @returns The body text.
 * @throws BranchLookupError `oneshot_base_lookup_truncated` after it cancels a body above the
 *   ceiling; `oneshot_base_lookup_failed` for a read fault.
 */
async function readBoundedBody(response: Response, maxBytes: number): Promise<string> {
  const reader = response.body?.getReader()
  if (!reader) return ''
  const chunks: Uint8Array[] = []
  let size = 0
  try {
    for (let chunk = await reader.read(); !chunk.done; chunk = await reader.read()) {
      size += chunk.value.byteLength
      if (size > maxBytes) {
        await reader.cancel().catch(() => undefined)
        throw new BranchLookupError('oneshot_base_lookup_truncated')
      }
      chunks.push(chunk.value)
    }
  } catch (error) {
    throw error instanceof BranchLookupError ? error : new BranchLookupError('oneshot_base_lookup_failed')
  }
  return Buffer.concat(chunks).toString('utf8')
}

/**
 * Read every branch ref under one prefix with one request.
 *
 * The endpoint sends no completeness header, so each row and each sign of pagination is checked.
 *
 * @param lookup The lookup context.
 * @param prefix The branch name prefix, for example `release-`.
 * @param maxRows The row ceiling of a ticket prefix. Absent for base discovery.
 * @returns Branch name to lower-case head, or null for HTTP 404 (no ref with the prefix).
 * @throws BranchLookupError `oneshot_base_lookup_failed` for a body that is not an array;
 *   `oneshot_base_lookup_truncated` for pagination metadata, too many rows or a duplicate ref;
 *   `oneshot_branch_scope_mismatch` for a row fault.
 */
async function readRefPrefix(lookup: BranchLookup, prefix: string, maxRows?: number): Promise<Map<string, string> | null> {
  const read = await forgejoGetJson(lookup, `git/refs/${encodeURIComponent(`heads/${prefix}`)}`)
  if (!read) return null
  const rows = read.value
  if (!Array.isArray(rows)) throw new BranchLookupError('oneshot_base_lookup_failed')
  const total = read.headers.get('X-Total-Count')
  if (read.headers.has('Link') || (total !== null && (!/^[0-9]+$/.test(total) || Number(total) !== rows.length))
    || (maxRows !== undefined && rows.length > maxRows)) throw new BranchLookupError('oneshot_base_lookup_truncated')
  const refs = new Map<string, string>()
  for (const row of rows) {
    const { name, head } = refRow(row, prefix)
    if (refs.has(name)) throw new BranchLookupError('oneshot_base_lookup_truncated')
    refs.set(name, head)
  }
  return refs
}

/**
 * Validate one untrusted ref row of a prefix list.
 *
 * @throws BranchLookupError `oneshot_branch_scope_mismatch` for a row outside the prefix, an
 *   object that is not a commit, or a bad commit id.
 */
function refRow(row: unknown, prefix: string): { name: string; head: string } {
  const value = row as { ref?: unknown; object?: { type?: unknown; sha?: unknown } | null } | null
  const ref = value?.ref
  const sha = value?.object?.sha
  if (typeof ref !== 'string' || !ref.startsWith(`${HEAD_REF_PREFIX}${prefix}`) || value?.object?.type !== 'commit'
    || typeof sha !== 'string' || !COMMIT_SHA_RE.test(sha)) throw new BranchLookupError('oneshot_branch_scope_mismatch')
  return { name: ref.slice(HEAD_REF_PREFIX.length), head: sha.toLowerCase() }
}

/**
 * Check that the token reads this exact repository.
 *
 * @throws BranchLookupError `oneshot_source_repository_unauthorized` for HTTP 404, another
 *   `full_name`, or `permissions.pull` that is not true.
 */
async function checkRepository(lookup: BranchLookup, repoSlug: string): Promise<void> {
  const read = await forgejoGetJson(lookup, '')
  const repo = read?.value as { full_name?: unknown; permissions?: { pull?: unknown } | null } | null | undefined
  if (!repo || repo.full_name !== repoSlug || repo.permissions?.pull !== true) {
    throw new BranchLookupError('oneshot_source_repository_unauthorized')
  }
}

/** One branch as its branch DTO reports it. */
type BranchRecord = { head: string; timestamp: number; protected: unknown }

/**
 * Read one branch DTO and check its name and head.
 *
 * @returns The branch, or null for HTTP 404.
 * @throws BranchLookupError `oneshot_branch_scope_mismatch` for another name or a bad head.
 */
async function readBranch(lookup: BranchLookup, name: string): Promise<BranchRecord | null> {
  const read = await forgejoGetJson(lookup, `branches/${encodeURIComponent(name)}`)
  if (!read) return null
  const dto = read.value as { name?: unknown; protected?: unknown; commit?: { id?: unknown; timestamp?: unknown } | null } | null
  const head = dto?.commit?.id
  if (dto?.name !== name || typeof head !== 'string' || !COMMIT_SHA_RE.test(head)) {
    throw new BranchLookupError('oneshot_branch_scope_mismatch')
  }
  const timestamp = dto.commit?.timestamp
  return { head: head.toLowerCase(), timestamp: typeof timestamp === 'string' ? Date.parse(timestamp) : NaN, protected: dto.protected }
}

/**
 * Base discovery: every `release-` branch and its head, from one ref-prefix request.
 *
 * HTTP 404 has one body for no match, no repository and no access, so a 404 reads the
 * repository one time to tell them apart.
 */
async function listReleaseBranches(lookup: BranchLookup, repoSlug: string): Promise<OneshotBranchListerResult> {
  const refs = await readRefPrefix(lookup, RELEASE_REF_PREFIX)
  if (!refs) {
    await checkRepository(lookup, repoSlug)
    return { ok: true, branches: [] }
  }
  return { ok: true, branches: [...refs.keys()], heads: Object.fromEntries(refs) }
}

/**
 * Round selection: the protected base, then each `feat/<id>-` and `fix/<id>-` branch with its
 * head and timestamp. One request at a time; each branch DTO must agree with its ref.
 *
 * @param lookup The lookup context with the scoped deadline.
 * @param repoSlug The `owner/name` repository.
 * @param scope The ticket id and its known release base.
 * @returns The base and the safe ticket branches, with `heads` and `timestamps`.
 * @throws BranchLookupError `oneshot_scoped_base_missing` for HTTP 404 on the base branch;
 *   `oneshot_base_unprotected` for a base that is not protected; `oneshot_base_lookup_failed` for
 *   HTTP 404 on a ticket branch; `oneshot_branch_scope_mismatch` for a ticket branch whose head
 *   differs from its ref. It also passes on the codes of {@link checkRepository},
 *   {@link readRefPrefix}, {@link readBranch} and {@link forgejoGetJson}.
 */
async function listTicketBranches(lookup: BranchLookup, repoSlug: string, scope: OneshotBranchScope): Promise<OneshotBranchListerResult> {
  await checkRepository(lookup, repoSlug)
  const listed = { ok: true as const, branches: [] as string[], heads: {} as Record<string, string>, timestamps: {} as Record<string, number> }
  const record = (name: string, branch: BranchRecord) => {
    listed.branches.push(name)
    listed.heads[name] = branch.head
    if (Number.isFinite(branch.timestamp)) listed.timestamps[name] = branch.timestamp
  }
  const base = await readBranch(lookup, scope.base)
  if (!base) throw new BranchLookupError('oneshot_scoped_base_missing')
  if (base.protected !== true) throw new BranchLookupError('oneshot_base_unprotected')
  record(scope.base, base)
  const refs: Array<[string, string]> = []
  for (const kind of TICKET_REF_KINDS) {
    refs.push(...(await readRefPrefix(lookup, `${kind}${scope.taskId}-`, lookup.limits.max_ticket_refs) ?? []))
  }
  for (const [name, head] of refs) {
    // selectOneshotRound ignores such a name, so it gets no read.
    if (!isPromptGitRef(name)) continue
    const branch = await readBranch(lookup, name)
    if (!branch) throw new BranchLookupError('oneshot_base_lookup_failed')
    if (branch.head !== head) throw new BranchLookupError('oneshot_branch_scope_mismatch')
    record(name, branch)
  }
  return listed
}

/**
 * The Forgejo base URL from `FORGEJO_URL`.
 *
 * @returns The URL without a trailing slash, or null when it is unset, not HTTP(S), or carries
 *   userinfo, a query or a fragment.
 */
function forgejoLookupBase(value: string | undefined): string | null {
  const raw = value?.trim() ?? ''
  if (!raw || /[?#@]/.test(raw)) return null
  try {
    const url = new URL(raw)
    if (!['http:', 'https:'].includes(url.protocol) || url.username || url.password || url.search || url.hash) return null
    return `${url.origin}${url.pathname.replace(/\/+$/, '')}`
  } catch {
    return null
  }
}

/** Whether a lookup may use the repository slug and the scope. */
function validLookupInput(repoSlug: string, scope: OneshotBranchScope | undefined): boolean {
  if (typeof repoSlug !== 'string' || !REPO_SLUG_RE.test(repoSlug) || repoSlug.split('/').some(part => part === '.' || part === '..')) return false
  if (scope === undefined) return true
  return !!scope && typeof scope === 'object' && Number.isSafeInteger(scope.taskId) && scope.taskId > 0
    && isSignedWorkflowBase(scope.base) && !isFullGitCommit(scope.base)
}

/** The read-token file only: no push token and no environment value. Read again for each lookup. */
function readBranchLookupToken(env: Record<string, string | undefined>): string {
  const path = env.TASKBOARD_DISPATCH_ONESHOT_FORGEJO_TOKEN_PATH?.trim()
  if (!path) return ''
  try {
    return readFileSync(path, 'utf8').trim()
  } catch {
    return ''
  }
}

/**
 * Read the deadline, the limits and the token at the start of one lookup.
 *
 * @returns The settings, or null when any of them is absent, unreadable or invalid.
 */
async function branchLookupSettings(opts: BranchListerOptions, env: Record<string, string | undefined>):
  Promise<Pick<BranchLookup, 'token' | 'deadlineMs' | 'limits'> | null> {
  if (!opts.deadlineMs || !opts.runtimeConfig) return null
  let deadlineMs: unknown
  try {
    deadlineMs = await opts.deadlineMs()
  } catch {
    return null
  }
  if (!validDispatchHttpDeadlineMs(deadlineMs)) return null
  const limits = await oneshotBranchLookupLimits(opts.runtimeConfig)
  const token = limits ? opts.token ?? readBranchLookupToken(env) : ''
  return limits && token ? { token, deadlineMs, limits } : null
}

type BranchListerOptions = {
  env?: Record<string, string | undefined>
  fetchImpl?: typeof fetch
  /** Test injection. Production reads only the file at `TASKBOARD_DISPATCH_ONESHOT_FORGEJO_TOKEN_PATH`. */
  token?: string
  /** The live per-request deadline: `http_deadline_ms` of the signed reliability row. */
  deadlineMs?: () => Promise<number>
  /** The signed runtime plane that holds {@link ONESHOT_BRANCH_LOOKUP_CONFIG_KEY}. */
  runtimeConfig?: OneshotRuntimeConfig | null
}

/**
 * Build the default branch lister on Forgejo ref-prefix lookups. It never lists all branches.
 *
 * Each lookup reads its deadline, its limits and its token again, so a new live row applies to
 * the next lookup. A gap in any of them fails closed before a request. The token goes only into
 * the `Authorization` header: never into a URL, an error, a log line or the intake spec.
 *
 * @param opts.env Environment snapshot; `FORGEJO_URL` is the only URL source.
 * @param opts.fetchImpl Injectable fetch for tests.
 * @param opts.token Injectable token for tests.
 * @param opts.deadlineMs The live per-request deadline provider.
 * @param opts.runtimeConfig The signed runtime plane.
 * @returns A branch lister, or null when `FORGEJO_URL` is unset or refused.
 */
export function forgejoBranchLister(opts: BranchListerOptions = {}): OneshotBranchLister | null {
  const env = opts.env ?? process.env
  const base = forgejoLookupBase(env.FORGEJO_URL)
  if (!base) return null
  const fetchImpl = opts.fetchImpl ?? fetch
  return async (repoSlug, scope) => {
    if (!validLookupInput(repoSlug, scope)) return { ok: false, error: 'oneshot_branch_scope_invalid' }
    const settings = await branchLookupSettings(opts, env)
    if (!settings) return { ok: false, error: 'oneshot_base_lookup_unconfigured' }
    const controller = new AbortController()
    const lookup: BranchLookup = {
      ...settings, fetchImpl, signal: controller.signal,
      api: `${base}/api/v1/repos/${repoSlug.split('/').map(encodeURIComponent).join('/')}`,
      ...(scope ? { until: Date.now() + settings.limits.scoped_budget_ms } : {}),
    }
    try {
      return scope ? await listTicketBranches(lookup, repoSlug, scope) : await listReleaseBranches(lookup, repoSlug)
    } catch (error) {
      return { ok: false, error: error instanceof BranchLookupError ? error.code : 'oneshot_base_lookup_failed' }
    } finally {
      controller.abort()
    }
  }
}

/**
 * Stable consumer identity for the results consumer group.
 *
 * A Redis consumer group keeps a pending-entry list PER CONSUMER. A name that changes every
 * process start (`${group}-${process.pid}`) makes every entry delivered before a restart
 * unreachable forever: `XREADGROUP ... <id>` on the new name reads the NEW consumer's empty PEL,
 * and nothing else in the process would ever move the old consumer's entries. The ticket would
 * never receive its outcome comment and the group PEL would grow without bound.
 *
 * Resolution order, first non-empty wins:
 *   1. `TASKBOARD_DISPATCH_ONESHOT_CONSUMER` — an operator who runs several dispatchers and wants
 *      to name them explicitly.
 *   2. the container/host hostname — stable across a restart of the same container, distinct
 *      between replicas, so a crashed replica's entries are reclaimed by its own replacement.
 *   3. `TASKBOARD_DISPATCH_AGENT_ID` — for a host peer with no meaningful hostname.
 *   4. the pid — a last resort that is explicitly NOT stable; it only keeps the name non-empty.
 *
 * @param env Environment snapshot, injectable for tests.
 * @returns A control-character-free consumer name of at most 128 characters.
 */
export function oneshotResultsConsumerName(
  env: Record<string, string | undefined> = process.env,
): string {
  const candidates = [
    env.TASKBOARD_DISPATCH_ONESHOT_CONSUMER,
    safeHostname(),
    env.TASKBOARD_DISPATCH_AGENT_ID,
    String(process.pid),
  ]
  for (const candidate of candidates) {
    const slug = oneshotConsumerToken(candidate)
    if (slug) return slug
  }
  return String(process.pid)
}

function safeHostname(): string {
  try {
    return hostname() ?? ''
  } catch {
    return ''
  }
}

function oneshotConsumerToken(value: string | null | undefined): string {
  const raw = value?.trim()
  if (!raw) return ''
  // Consumer names are opaque Redis strings; only control bytes and whitespace are stripped, so
  // two different identities can never collapse onto the same name by casing.
  return raw.replace(/[\s\x00-\x1f\x7f]+/g, '-').slice(0, 128)
}

export type OneshotBaseError =
  | 'oneshot_base_forbidden'
  | 'oneshot_base_unresolved'
  | 'oneshot_base_ambiguous'
  | 'oneshot_base_lookup_failed'
  | 'oneshot_base_lookup_truncated'
  | 'oneshot_base_lookup_unconfigured'
  | 'oneshot_source_repository_unauthorized'
  | 'oneshot_branch_scope_invalid'
  | 'oneshot_branch_scope_mismatch'

export type OneshotBaseResolution =
  | { ok: true; base: string; source: 'env-map' | 'newest-release' }
  | { ok: false; error: OneshotBaseError }

/** Lister codes that base resolution returns unchanged. It maps each other code to `failed`. */
const BASE_LOOKUP_PASSTHROUGH_ERRORS: ReadonlySet<string> = new Set<OneshotBaseError>([
  'oneshot_base_lookup_truncated',
  'oneshot_base_lookup_unconfigured',
  'oneshot_source_repository_unauthorized',
  'oneshot_branch_scope_invalid',
  'oneshot_branch_scope_mismatch',
])

/**
 * Whether a name sort cannot order the fleet release set.
 *
 * `RELEASE_BASE_RE` allows one letter, so `release-01.07.14u` sorts above the newer
 * `release-01.07.14au`. The convention has no year, so month `12` and month `01` together have
 * no order, and a name with a later `MM.DD` than today is from an earlier year or is mistyped.
 *
 * @param releases Names that match {@link FLEET_RELEASE_BASE_RE}.
 * @param pick The name sort pick of {@link newestReleaseBranch}, or null.
 * @param today The current UTC date as `MM.DD`.
 * @returns True when a name with two or more letters has the same or a later `MM.DD` than the
 *   pick (or no pick exists), when months `12` and `01` occur together, or when a name has a
 *   later `MM.DD` than today.
 */
function ambiguousReleaseSet(releases: readonly string[], pick: string | null, today: string): boolean {
  const monthDay = (name: string) => {
    const match = FLEET_RELEASE_BASE_RE.exec(name)
    return match ? `${match[1]}.${match[2]}` : ''
  }
  const pickDay = pick ? monthDay(pick) : null
  const months = new Set(releases.map(name => FLEET_RELEASE_BASE_RE.exec(name)?.[1]))
  return (months.has('12') && months.has('01')) || releases.some(name => monthDay(name) > today
    || (/[a-z]{2,}$/.test(name) && (pickDay === null || monthDay(name) >= pickDay)))
}

/**
 * The UTC `MM.DD` of a clock reading, in the grammar of {@link FLEET_RELEASE_BASE_RE}.
 *
 * @param epochMs The injected clock reading in epoch milliseconds.
 * @returns The zero-padded `MM.DD`.
 */
function utcMonthDay(epochMs: number): string {
  const date = new Date(epochMs)
  return `${String(date.getUTCMonth() + 1).padStart(2, '0')}.${String(date.getUTCDate()).padStart(2, '0')}`
}

/**
 * Resolve the base branch a one-shot build must start from.
 *
 * Order: the operator override `TASKBOARD_DISPATCH_PROJECT_BASE_MAP`, then the newest fleet
 * release branch (`release-01.<MM>.<DD><letters>`) of one `release-` ref-prefix lookup.
 * `main`/`master` is refused from BOTH paths — the override is an operator choice about WHICH
 * release, never a licence to build from trunk. An override outside the release grammar and a
 * release set that a name sort cannot order fail closed.
 *
 * @param input.projectId Taskboard project id (the override key).
 * @param input.repoSlug `owner/name` whose branches are consulted.
 * @param input.listBranches Injectable branch lister; null means discovery is unavailable.
 * @param input.now The clock of the "later than today" rule; tests inject it.
 * @returns The base branch and how it was chosen, or a closed failure.
 */
export async function resolveOneshotBase(input: {
  projectId: number | null
  repoSlug: string
  env?: Record<string, string | undefined>
  listBranches?: OneshotBranchLister | null
  now?: () => number
}): Promise<OneshotBaseResolution> {
  const env = input.env ?? process.env
  const override = parseProjectBaseMap(env.TASKBOARD_DISPATCH_PROJECT_BASE_MAP).get(Number(input.projectId))
  if (override) {
    if (FORBIDDEN_BASES.has(override.toLowerCase())) return { ok: false, error: 'oneshot_base_forbidden' }
    if (!isSignedWorkflowBase(override)) return { ok: false, error: 'oneshot_branch_scope_invalid' }
    return { ok: true, base: override, source: 'env-map' }
  }
  if (!input.listBranches) return { ok: false, error: 'oneshot_base_lookup_unconfigured' }
  const listed = await input.listBranches(input.repoSlug)
  if (!listed.ok) {
    return { ok: false, error: BASE_LOOKUP_PASSTHROUGH_ERRORS.has(listed.error) ? listed.error as OneshotBaseError : 'oneshot_base_lookup_failed' }
  }
  const releases = listed.branches.filter(branch => FLEET_RELEASE_BASE_RE.test(branch))
  const newest = newestReleaseBranch(releases)
  if (ambiguousReleaseSet(releases, newest, utcMonthDay((input.now ?? Date.now)()))) return { ok: false, error: 'oneshot_base_ambiguous' }
  // `main` cannot match either release regex, but the guard stays adjacent to the selection so a
  // future widening of the pattern cannot silently open the trunk.
  if (!newest || FORBIDDEN_BASES.has(newest.toLowerCase())) return { ok: false, error: 'oneshot_base_unresolved' }
  return { ok: true, base: newest, source: 'newest-release' }
}

export type OneshotRepoResolution =
  | { ok: true; repo: string; source: 'worktree' | 'git-url' | 'project-name' }
  | { ok: false; error: 'oneshot_repo_unresolved' | 'oneshot_repo_resolution_failed'; detail?: unknown }

/**
 * Resolve the queue's `owner/name` for a project through the existing project -> repo resolver.
 *
 * The resolver runs with `allowRemoteGit: true` for EVERY project: the one-shot queue clones on
 * its own host, so a project with no checkout on the dispatcher host is still dispatchable. That
 * replaces the launch-era behaviour where only the mapped project produced a remote spec.
 *
 * @param input Project id, task payload and optional injected resolver.
 * @returns `owner/name` plus the source it came from, or a closed failure.
 */
export async function resolveOneshotRepo(input: {
  projectId: number | null
  task?: Record<string, unknown>
  taskboardUrl?: string | null
  resolver?: TaskboardProjectRepoResolver
  env?: Record<string, string | undefined>
}): Promise<OneshotRepoResolution> {
  const env = input.env ?? process.env
  if (input.projectId == null) return { ok: false, error: 'oneshot_repo_unresolved', detail: 'missing_project_id' }
  const resolver = input.resolver ?? resolveTaskboardProjectRepo
  let resolved
  try {
    resolved = await resolver({
      projectId: input.projectId,
      task: input.task,
      taskboardUrl: input.taskboardUrl ?? env.TASKBOARD_URL,
      allowRemoteGit: true,
      env,
    })
  } catch {
    return { ok: false, error: 'oneshot_repo_resolution_failed' }
  }
  if (!resolved.ok) return { ok: false, error: 'oneshot_repo_resolution_failed', detail: resolved.detail ?? resolved.error }

  const worktree = resolved.launch_worktree
  if (worktree) {
    const at = worktree.lastIndexOf('@')
    const slug = oneshotRepoSlugFromUrl(at > 0 ? worktree.slice(0, at) : worktree)
    if (slug) return { ok: true, repo: slug, source: 'worktree' }
  }
  for (const record of [resolved.project, input.task]) {
    if (!record) continue
    for (const key of ['git_url', 'repo_url', 'repository_url', 'clone_url']) {
      const value = record[key]
      const slug = typeof value === 'string' ? oneshotRepoSlugFromUrl(value) : null
      if (slug) return { ok: true, repo: slug, source: 'git-url' }
    }
  }
  // Last resort: an operator-configured owner plus the project name. Never a bare name, because
  // the queue's `repo` field is always `owner/name`.
  const owner = env.TASKBOARD_DISPATCH_ONESHOT_REPO_OWNER?.trim()
  const name = typeof resolved.project?.name === 'string' ? oneshotSlug(resolved.project.name, 100) : ''
  if (owner && name) {
    const slug = `${oneshotSlug(owner, 100)}/${name}`
    if (REPO_SLUG_RE.test(slug)) return { ok: true, repo: slug, source: 'project-name' }
  }
  return { ok: false, error: 'oneshot_repo_unresolved' }
}

/** Truncate a UTF-8 string to `maxBytes` without splitting a code point. */
function boundUtf8(value: string, maxBytes: number): string {
  const buffer = Buffer.from(value, 'utf8')
  if (buffer.byteLength <= maxBytes) return value
  const clipped = buffer.subarray(0, Math.max(0, maxBytes - 3)).toString('utf8').replace(/\uFFFD+$/g, '')
  return `${clipped}…`
}

/**
 * Cut untrusted text to `limit` characters at a whitespace boundary, before it is redacted.
 *
 * The shared Taskboard redactor scans the WHOLE input before it truncates, and one of its
 * patterns (scheme userinfo) costs O(n^2) on a long run without a URL. A ticket description is
 * attacker-influenced, so the bound is applied first. Cutting at whitespace keeps every
 * whitespace-delimited secret either wholly inside the kept text — where the redactor sees it — or
 * wholly outside it, so truncation can never expose the head of a token.
 */
function truncateForRedaction(value: string, limit: number): string {
  if (value.length <= limit) return value
  const window = value.slice(0, limit)
  const boundary = Math.max(window.lastIndexOf(' '), window.lastIndexOf('\n'), window.lastIndexOf('\t'))
  // A clipped trailing token is unsafe regardless of where its preceding whitespace lies.
  return boundary >= 0 ? window.slice(0, boundary) : ''
}

/** Configuration key is part of the signed runtime-plane consumer contract. */
export const ONESHOT_DIAGNOSTIC_CONFIG_KEY = 'taskboard.oneshot.settlement-diagnostic'
export type OneshotRuntimeConfig = Pick<RuntimeConfigResolver, 'config'>
export type OneshotDiagnosticLimits = {
  input_chars: number
  input_chars_max: number
  output_chars: number
  retry_batch_size: number
  retry_batch_size_max: number
  delivery_ttl_sec: number
}

/** Read validated limits on every use; the existing signed DB-to-Redis plane audits revisions/rollback. */
export async function oneshotDiagnosticLimits(config: OneshotRuntimeConfig | null,
  log?: (message: string) => void): Promise<OneshotDiagnosticLimits | null> {
  if (!config) return null
  try {
    const result = await config.config({ requester: bindDirectRequester(ONESHOT_REQUESTER), key: ONESHOT_DIAGNOSTIC_CONFIG_KEY })
    if (!result.found || result.stale || result.fallback || result.migration_mode !== 'store') return null
    const limits = result.value as OneshotDiagnosticLimits | null
    if (!limits || !Number.isSafeInteger(limits.input_chars) || !Number.isSafeInteger(limits.output_chars)
      || !Number.isSafeInteger(limits.input_chars_max) || limits.input_chars_max <= 0
      || limits.input_chars > limits.input_chars_max
      || !Number.isSafeInteger(limits.retry_batch_size_max) || limits.retry_batch_size_max <= 0
      || !Number.isSafeInteger(limits.retry_batch_size) || limits.output_chars <= 0
      || !Number.isSafeInteger(limits.delivery_ttl_sec) || limits.delivery_ttl_sec <= 0
      // Millisecond conversion must remain exactly representable by JavaScript numbers.
      || limits.delivery_ttl_sec > Math.floor(Number.MAX_SAFE_INTEGER / 1000)
      || limits.input_chars < limits.output_chars || limits.retry_batch_size <= 0) {
      log?.('oneshot_diagnostic_limits_invalid')
      return null
    }
    // Both ceilings are live policy, never an operational default embedded in the consumer.
    // Clamp batch requests to that policy instead of falling back to an uncapped cursor page.
    if (limits.retry_batch_size > limits.retry_batch_size_max) {
      log?.(`oneshot_notice_retry_batch_clamped requested=${limits.retry_batch_size} maximum=${limits.retry_batch_size_max}`)
    }
    return { ...limits, retry_batch_size: Math.min(limits.retry_batch_size, limits.retry_batch_size_max) }
  } catch {
    return null
  }
}

/** Bound/redact a settlement failure with current live limits, or report only its protocol error class. */
export async function oneshotSettlementErrorText(error: unknown, config: OneshotRuntimeConfig | null): Promise<string> {
  const message = error instanceof Error ? error.message : 'unknown'
  // Protocol error vocabulary is safe metadata, independent of the free-text budget.
  const errorClass = /agent_run_update_(?:failed:[0-9]{3}|unfenced_refused|claim_unrecoverable)/.exec(message)?.[0]
  const limits = await oneshotDiagnosticLimits(config)
  if (!limits) {
    return errorClass ?? 'settlement_error_diagnostic_configuration_unavailable'
  }
  const bounded = truncateForRedaction(message, limits.input_chars)
  // Clipping can remove a PEM END marker while leaving multiline payload tokens intact.
  // Redact both complete and unterminated blocks within the bounded input before the shared
  // redactor runs. The EOF alternative discards every clipped block from BEGIN onward.
  const pemSafe = bounded.replace(
    /-----BEGIN [A-Z0-9 ]*(?:PRIVATE KEY|CERTIFICATE)-----[\s\S]*?(?:-----END [A-Z0-9 ]*(?:PRIVATE KEY|CERTIFICATE)-----|$)/gi,
    '[REDACTED PEM]',
  )
  const text = sanitizeTaskboardText(pemSafe, limits.output_chars).trim()
  // A nonempty clipped prefix must never hide the protocol class or HTTP status.
  if (errorClass && !text.includes(errorClass)) return errorClass
  return text || errorClass || 'settlement_error'
}

/** Refuse shell/prompt metacharacters even when Git would accept them as a ref. */
function promptGitRef(value: string): string {
  if (!isPromptGitRef(value)) {
    throw new Error('oneshot_prompt_ref_invalid')
  }
  return value
}

function isPromptGitRef(value: string): boolean {
  return /^[A-Za-z0-9][A-Za-z0-9._/-]*$/.test(value) && safeGitRef(value) === value
}

/**
 * Appended to a prompt that did not fit the contract ceiling, so the build agent can tell a cut
 * ticket from a short one instead of silently working from half the brief.
 */
export const ONESHOT_PROMPT_TRUNCATION_MARKER =
  '[Ticket text truncated to fit the 64 KiB one-shot intake limit. Read the full ticket on taskboard before treating this brief as complete.]'

/** What {@link buildOneshotPromptInfo} produced, including whether anything was cut. */
export type OneshotPromptResult = {
  prompt: string
  /** True when the assembled prompt was cut to {@link ONESHOT_PROMPT_MAX_BYTES}. */
  truncated: boolean
  /** True when the ticket description was cut before assembly (a separate, earlier cut). */
  descriptionTruncated: boolean
  /** Comment-safe one-line statement of what was cut; empty when nothing was. */
  note: string
}

function truncationNote(descriptionTruncated: boolean, promptTruncated: boolean): string {
  if (descriptionTruncated && promptTruncated) {
    return 'Ticket text was truncated: the description was shortened AND the assembled prompt was cut to the 64 KiB one-shot intake limit. The build agent did not see the full ticket.'
  }
  if (descriptionTruncated) {
    return 'Ticket text was truncated: the description was shortened to the 20 000 character intake budget before the build prompt was assembled.'
  }
  if (promptTruncated) {
    return 'Ticket text was truncated: the assembled prompt exceeded the 64 KiB one-shot intake limit and was cut.'
  }
  return ''
}

/**
 * Build the inline build prompt and report whether the ticket survived intact.
 *
 * Carries the ticket id, title and description, the repository, and an explicit instruction that
 * the PR targets the resolved base branch. Ticket text is untrusted, so it passes through the
 * shared Taskboard redactor: a token pasted into a description never reaches the queue.
 *
 * Two cuts happen here and BOTH are reported, because a silent cut is how a developer ends up
 * building half a ticket: the description is shortened to 20 000 characters before assembly (a
 * redactor-cost bound), and the assembled prompt is cut to the 64 KiB contract ceiling. The 20 000
 * bound is measured on the raw text, never on the redacted text — redaction shortens as a matter of
 * course, and reporting it as truncation would tell an author their brief was cut when it was not.
 *
 * @param input Ticket fields plus the resolved repo/base/branch triple.
 * @returns The prompt (always within the ceiling) plus the truncation facts for the ticket comment.
 */
export function buildOneshotPromptInfo(input: {
  taskId: number
  title?: string | null
  description?: string | null
  repo: string
  base: string
  pr_base?: string
  sourceSha?: string
  branch: string
  previous?: { branch: string; head: string }
  taskboardUrl?: string | null
}): OneshotPromptResult {
  const base = promptGitRef(input.base)
  const branch = promptGitRef(input.branch)
  const prBase = promptGitRef(input.pr_base ?? input.base)
  const previous = input.previous && { branch: promptGitRef(input.previous.branch), head: input.previous.head }
  if (previous && (previous.head.length !== 40 || !/^[0-9a-f]{40}$/i.test(previous.head))) {
    throw new Error('oneshot_previous_head_unresolved')
  }
  const rawTitle = String(input.title ?? '')
  const rawDescription = String(input.description ?? '')
  const title = sanitizeTaskboardText(truncateForRedaction(rawTitle, 1_000), 300).trim() || `Task ${input.taskId}`
  // Measure the cut on the RAW text. Redaction shortens too (`sk-proj-…` becomes
  // `[REDACTED PROVIDER KEY]`), so comparing the post-redaction string against the raw one called
  // every credential-bearing description "truncated" and told the author their brief had been cut
  // when nothing had been dropped. One fact per signal: the cut is the budget, the redactor is not.
  const descriptionCut = truncateForRedaction(rawDescription.trim(), 20_000)
  const description = sanitizeTaskboardText(descriptionCut, 20_000).trim()
  const descriptionTruncated = descriptionCut.length < rawDescription.trim().length
  const taskboardUrl = input.taskboardUrl?.trim()
  const taskUrl = taskboardUrl ? `${taskboardUrl.replace(/\/+$/, '')}/tasks/${input.taskId}` : null
  const assembled = [
    `Taskboard ticket #${input.taskId}: ${title}`,
    taskUrl,
    '',
    `Repository: ${input.repo}`,
    `Base branch: ${base}`,
    ...(input.sourceSha ? [`Source commit: ${input.sourceSha}`, 'Start from that exact source commit. Refuse a changed base; never substitute branch HEAD.'] : []),
    `PR target: ${prBase}`,
    `Work branch: ${branch}`,
    '',
    `Open the pull request INTO \`${prBase}\`. Never open it into main, never merge it, and never push directly to \`${prBase}\`.`,
    `Report the pull request URL back on taskboard ticket #${input.taskId}.`,
    ...(previous ? [
      '',
      '## Carry forward the previous build',
      `Previous branch: ${previous.branch}`,
      `Previous head: ${previous.head}`,
      'The worker cloned the release base. Carry forward only this authorized pinned commit on the new work branch:',
      `git fetch --no-tags origin ${previous.head}`,
      `if [ "$(git rev-parse --is-shallow-repository)" = true ]; then git fetch --no-tags --unshallow origin ${previous.head}; fi`,
      `git merge --no-edit ${previous.head}`,
      'Resolve any conflicts preserving both release changes and the published build. Verify both histories are preserved:',
      `git merge-base --is-ancestor origin/${base} HEAD`,
      `git merge-base --is-ancestor ${previous.head} HEAD`,
      'Only the pinned previous head above is authorized for carry-forward. Preserve both histories and run the acceptance gates again.',
      `Keep working on ${branch}; the launcher will publish this new branch and target ${prBase}.`,
    ] : []),
    '',
    '## Ticket description',
    description || '(no description provided)',
  ].filter((line): line is string => line !== null).join('\n')

  if (Buffer.byteLength(assembled, 'utf8') <= ONESHOT_PROMPT_MAX_BYTES) {
    return {
      prompt: assembled,
      truncated: false,
      descriptionTruncated,
      note: truncationNote(descriptionTruncated, false),
    }
  }
  // Reserve room for the marker so the result still satisfies the ceiling the spec re-checks.
  const reserve = Buffer.byteLength(ONESHOT_PROMPT_TRUNCATION_MARKER, 'utf8') + 1
  const prompt = `${boundUtf8(assembled, Math.max(0, ONESHOT_PROMPT_MAX_BYTES - reserve))}\n${ONESHOT_PROMPT_TRUNCATION_MARKER}`
  return {
    prompt,
    truncated: true,
    descriptionTruncated,
    note: truncationNote(descriptionTruncated, true),
  }
}

/**
 * Build the inline build prompt.
 *
 * @param input Ticket fields plus the resolved repo/base/branch triple.
 * @returns The prompt text, bounded to the 64 KiB contract ceiling.
 */
export function buildOneshotPrompt(input: Parameters<typeof buildOneshotPromptInfo>[0]): string {
  return buildOneshotPromptInfo(input).prompt
}

/**
 * Assemble one intake spec, re-validating every contract rule at the boundary.
 *
 * @param input The resolved intake fields.
 * @returns The spec exactly as it is serialized into the stream's `spec` field.
 * @throws Error: If any contract rule is violated, so a malformed spec can never reach Redis.
 */
export function buildOneshotIntakeSpec(input: {
  taskId: number
  repo: string
  base: string
  pr_base?: string
  branch: string
  prompt: string
  endpoint: OneshotEndpoint
  priority: number
  execution?: OneshotExecutionSelection
  eventId?: string
}): OneshotIntakeSpec {
  const { taskId, repo, base, branch, prompt, endpoint, priority } = input
  const prBase = input.pr_base ?? base
  const source = input.execution?.workflow?.source_sha
  if (source != null && (!isFullGitCommit(source) || input.execution?.workflow?.repo !== repo || input.execution?.workflow?.base !== base)) throw Error('oneshot_source_binding_invalid')
  if (!Number.isSafeInteger(taskId) || taskId <= 0) throw new Error('oneshot_task_id_invalid')
  if (!REPO_SLUG_RE.test(repo)) throw new Error('oneshot_repo_invalid')
  const ref = isPromptGitRef(base) ? base : null
  if (!ref || FORBIDDEN_BASES.has(ref.toLowerCase())) throw new Error('oneshot_base_forbidden')
  if (!isPromptGitRef(prBase) || FORBIDDEN_BASES.has(prBase.toLowerCase())) throw new Error('oneshot_pr_base_forbidden')
  if (!isPromptGitRef(branch)) throw new Error('oneshot_branch_invalid')
  if (!(ONESHOT_ENDPOINTS as readonly string[]).includes(endpoint)
    && !(endpoint === 'codex' && input.execution?.backend === 'codex')
    && !(input.execution?.backend === 'pi' && isOneshotLocalEndpointList(endpoint))) throw new Error('oneshot_endpoint_invalid')
  if (!Number.isSafeInteger(priority) || priority < 0) throw new Error('oneshot_priority_invalid')
  if (Buffer.byteLength(prompt, 'utf8') > ONESHOT_PROMPT_MAX_BYTES) throw new Error('oneshot_prompt_too_large')
  return {
    kind: ONESHOT_KIND,
    role: ONESHOT_ROLE,
    repo,
    base,
    pr_base: prBase,
    ...(source ? { source_sha: source } : {}),
    branch,
    prompt,
    endpoint,
    priority,
    // A number here is refused by the queue before it can coerce the field: the contract is a
    // decimal string. `String(taskId)` is what makes the two sides agree.
    task: String(taskId),
    requester: ONESHOT_REQUESTER,
    idempotency_key: oneshotIdempotencyKey(taskId),
    ...(input.execution ? intakeExecutionFields(input.execution) : {}),
    ...(input.execution ? { thread_key: `taskboard:${taskId}:${input.eventId ?? 'request'}` } : {}),
  }
}

/**
 * The intake entry as the one-shot queue owner accepts it (ticket 13453, ported from 1080bfec).
 *
 * The live owner on nodee refuses an unknown job field: a `pr_base` on the wire is answered with
 * `status=refused reason='unknown job field "pr_base"'`. `pr_base` is planning data of this
 * dispatcher; the stored and local spec keep it, the wire entry does not. The owner opens the pull
 * request into `base`, so a spec whose `pr_base` differs from `base` cannot be published.
 */
export function oneshotOwnerWireSpec(spec: OneshotIntakeSpec): Omit<OneshotIntakeSpec, 'pr_base' | 'origin_agent_id'> {
  if (spec.pr_base != null && spec.pr_base !== spec.base) throw Error('oneshot_owner_publication_base_mismatch')
  const { pr_base: _planningOnly, origin_agent_id: _receiptOnly, ...wire } = spec
  return wire
}

function intakeExecutionFields(execution: OneshotExecutionSelection) {
  const { workflow, ...fields } = execution
  return { ...fields, ...(workflow?.profile ? { profile: workflow.profile } : {}) }
}

/** Lowercase/trim a published status into the vocabulary this dispatcher compares against. */
export function normalizeOneshotStatus(status: string | null | undefined): string {
  return String(status ?? '').trim().toLowerCase()
}

/**
 * True when a published status is a KNOWN non-terminal notice (`retried`).
 *
 * Unknown statuses are terminal-and-failed by design (see {@link ONESHOT_TERMINAL_STATUSES});
 * only the explicitly listed notices are informational, because the failure mode being guarded is
 * a run that never reaches a terminal state.
 *
 * @param status The `status` field of a `oneshot:results` entry.
 * @returns True when the entry must NOT settle the ticket's run.
 */
export function isOneshotNonTerminalStatus(status: string | null | undefined): boolean {
  return (ONESHOT_NON_TERMINAL_STATUSES as readonly string[]).includes(normalizeOneshotStatus(status))
}

/** Parse the priority env, falling back to the default on anything that is not a whole number. */
export function oneshotPriority(value: string | undefined): number {
  const raw = value?.trim()
  if (!raw) return ONESHOT_DEFAULT_PRIORITY
  const parsed = Number(raw)
  return Number.isSafeInteger(parsed) && parsed >= 0 ? parsed : ONESHOT_DEFAULT_PRIORITY
}

/**
 * Pushes one-shot build specs onto `oneshot:intake`, exactly once per UNRESOLVED ticket.
 *
 * Three layers keep a ticket to a single job: the in-flight map (concurrent duplicate events in
 * this process), the ledger (a re-delivery after the first XADD), and the queue's own
 * `idempotency_key` dedupe (a restart that lost the ledger). The first two release the ticket at
 * terminal ({@link clearTask}); the queue's claim releases there too, which is why a re-move
 * after a terminal result starts a new build.
 */
export class OneshotIntakeClient {
  private ledger: OneshotIntakeLedger
  private listBranches: OneshotBranchLister | null
  private verifyCommit: OneshotCommitVerifier | null
  private env: Record<string, string | undefined>
  private stream: string
  private inFlight = new Map<string, Promise<OneshotIntakeSubmitResult>>()
  /** Spec of the last intake pushed per key, so a duplicate still reports what is queued. */
  private recordedSpecs = new Map<string, OneshotIntakeSpec>()

  constructor(private opts: {
    redis: OneshotRedis
    ledger?: OneshotIntakeLedger
    branchLister?: OneshotBranchLister | null
    commitVerifier?: OneshotCommitVerifier | null
    /** Live Forgejo deadline for the default source-pin verifier and branch lister (signed reliability row). */
    httpDeadlineMs?: () => Promise<number>
    /** Signed runtime plane of the default branch lister's live limits. */
    runtimeConfig?: OneshotRuntimeConfig | null
    repoResolver?: TaskboardProjectRepoResolver
    env?: Record<string, string | undefined>
    stream?: string
    executionResolver?(request: OneshotIntakeSubmitRequest): Promise<OneshotExecutionSelection>
    readOriginAgent?(taskId: number): Promise<string | null>
  }) {
    this.ledger = opts.ledger ?? new MemoryOneshotIntakeLedger()
    this.env = opts.env ?? process.env
    this.stream = opts.stream ?? ONESHOT_INTAKE_STREAM
    this.verifyCommit = opts.commitVerifier === undefined
      ? forgejoCommitVerifier({ env: this.env, ...(opts.httpDeadlineMs ? { deadlineMs: opts.httpDeadlineMs } : {}) })
      : opts.commitVerifier
    this.listBranches = opts.branchLister === undefined
      // Round selection must see branches pushed since the last terminal result, so each
      // enqueue runs fresh lookups and keeps no result.
      ? forgejoBranchLister({ env: this.env, runtimeConfig: opts.runtimeConfig ?? null,
        ...(opts.httpDeadlineMs ? { deadlineMs: opts.httpDeadlineMs } : {}) })
      : opts.branchLister
  }

  /**
   * Enqueue a build for one ticket.
   *
   * @param request Ticket fields taken from the taskboard event, never from the queue.
   * @returns The intake entry id, or a named failure. A duplicate returns `ok: true` with
   *   `duplicate: true` and the ORIGINAL entry id, so the caller can still comment it.
   */
  async submit(request: OneshotIntakeSubmitRequest): Promise<OneshotIntakeSubmitResult> {
    const taskId = request.taskId
    if (taskId == null || !Number.isSafeInteger(taskId) || taskId <= 0) return { ok: false, error: 'oneshot_task_id_missing' }
    const key = oneshotIdempotencyKey(taskId)
    // An atomic ledger serializes events in Redis, so each event runs its own intake and gets its
    // own receipt (rule a). A process-local ledger shares one in-flight intake per ticket.
    const flight = this.ledger.submitAtomic ? `${key}\0${request.eventId ?? ''}` : key
    const running = this.inFlight.get(flight)
    if (running) return running

    const pending = this.enqueue(key, taskId, request)
    this.inFlight.set(flight, pending)
    try {
      return await pending
    } finally {
      this.inFlight.delete(flight)
    }
  }

  /**
   * Read an accepted intake before any mutable preflight (rule b).
   *
   * An atomic ledger also binds this event to the active receipt (rule a). A process-local ledger
   * returns its recorded id, as before.
   *
   * @returns The duplicate result, a refusal, or null when this event needs a new intake.
   */
  private async existingIntake(key: string, request: OneshotIntakeSubmitRequest): Promise<OneshotIntakeSubmitResult | null> {
    if (!this.ledger.submitAtomic) {
      const recorded = await this.ledger.get(key)
      return recorded ? { ok: true, id: recorded, duplicate: true, spec: this.recordedSpecs.get(key) ?? null } : null
    }
    if (!request.eventId) return { ok: false, error: 'oneshot_event_identity_required' }
    if (!this.ledger.claimExisting) return { ok: false, error: 'oneshot_receipt_ledger_incomplete' }
    let receipt: OneshotIntakeReceipt | null
    try { receipt = await this.ledger.claimExisting(key, request.eventId) }
    catch { return { ok: false, error: 'oneshot_intake_receipt_unavailable' } }
    return receipt ? { ok: true, ...receipt, duplicate: true } : null
  }

  /**
   * Forget a ticket's recorded intake so the next submit pushes a fresh build.
   *
   * The queue releases its own `idempotency_key` claim at terminal; unless this ledger releases
   * too, the documented retry path (move the ticket Backlog -> In Progress after
   * `oneshot_no_result`) is swallowed here as `duplicate: true` and nothing is pushed until the
   * dispatcher restarts. Callers invoke this when the previous run is provably over: a terminal
   * result was observed, or the await bound fired.
   *
   * @param taskId Ticket id whose intake entry should be dropped.
   * @param expectedEntryId The entry id of the build that ended, when the caller knows it (the run
   *   row's `dispatch_message_id`, or the settled job's intake id). With it the release is
   *   compare-and-clear: an entry that is NOT that build's belongs to a newer intake and stays.
   * @returns True when an entry was actually removed.
   */
  async clearTask(taskId: number, expectedEntryId?: string | null): Promise<boolean> {
    const key = oneshotIdempotencyKey(taskId)
    // A submit in flight is about to record a NEW entry id for this key; clearing before it lands
    // would erase that intake and let a third push through, so settle it first.
    const running = this.inFlight.get(key)
    if (running) await running.catch(() => undefined)
    const recorded = await this.ledger.get(key)
    if (recorded == null) {
      // Nothing tracked: drop the leftover spec too, exactly as before.
      this.recordedSpecs.delete(key)
      return false
    }
    // Settling the promise above only covers the submit that was ALREADY in flight when this ran.
    // A re-move that started after that read is never awaited here, so `recorded` can be a newer
    // build than the one being released — two release paths (terminal result and await timeout) can
    // both hold the same dead run row. Clearing on identity alone deleted that newer entry, which
    // left the dispatcher having commented an intake id it no longer tracked and let the next
    // duplicate event push a third intake for a build that was already live.
    if (expectedEntryId != null && recorded !== expectedEntryId) return false
    this.recordedSpecs.delete(key)
    const cleared = await this.ledger.clear?.(key, recorded)
    return cleared !== false
  }

  /**
   * The intake entry id this dispatcher's ledger currently holds for a ticket.
   *
   * A release has to name the generation it releases, and the result path is handed a *result*
   * stream id, which says nothing about which intake the ledger is blocking. This is the ledger's
   * own answer: the id a duplicate submit would collapse against, and therefore the only id the
   * release can compare-and-clear on. Null means the ledger holds nothing for this ticket, which
   * is not the same as "safe to clear" — it means there is nothing this call can name.
   *
   * @param taskId Ticket id.
   * @returns The recorded intake entry id, or null when nothing is recorded.
   */
  async recordedEntryId(taskId: number): Promise<string | null> {
    const recorded = await this.ledger.get(oneshotIdempotencyKey(taskId))
    return typeof recorded === 'string' && recorded.trim() !== '' ? recorded : null
  }

  private async enqueue(key: string, taskId: number, request: OneshotIntakeSubmitRequest): Promise<OneshotIntakeSubmitResult> {
    const existing = await this.existingIntake(key, request)
    if (existing) return existing

    let execution: OneshotExecutionSelection | undefined
    if (this.opts.executionResolver) {
      try { execution = await this.opts.executionResolver(request) }
      catch { return { ok: false, error: 'oneshot_intake_failed', detail: 'signed execution selection unavailable or invalid' } }
    }
    const profile = oneshotTaskProfile(request.task, execution)
    const personaIssue = oneshotTaskPersonaIssue(request.task, profile)
    if (personaIssue) return { ok: false, error: personaIssue }
    if (execution && profile && !execution.workflow?.profile) {
      execution = { ...execution, workflow: { ...(execution.workflow ?? { scope: 'task-label' }), profile } }
    }
    if (execution?.workflow?.base && !isSignedWorkflowBase(execution.workflow.base)) return { ok: false, error: 'oneshot_workflow_base_invalid' }
    const source = execution?.workflow?.source_sha
    if (source != null && !isFullGitCommit(source)) return { ok: false, error: 'oneshot_source_pin_invalid' }
    if (request.task?.source_sha != null && !source) return { ok: false, error: 'oneshot_source_pin_requires_workflow' }
    if (request.task?.source_sha != null && request.task.source_sha !== source) return { ok: false, error: 'oneshot_source_pin_conflict' }
    const endpoint = execution ? { ok: true as const, endpoint: execution.endpoint as OneshotEndpoint }
      : normalizeOneshotEndpoint(this.env.TASKBOARD_DISPATCH_ONESHOT_ENDPOINT)
    if (!endpoint.ok) return { ok: false, error: endpoint.error }

    const repo = execution?.workflow?.repo
      ? { ok: true as const, repo: execution.workflow.repo }
      : await resolveOneshotRepo({
      projectId: request.projectId,
      task: request.task,
      taskboardUrl: request.taskboardUrl ?? undefined,
      ...(this.opts.repoResolver ? { resolver: this.opts.repoResolver } : {}),
      env: this.env,
    })
    if (!repo.ok) return { ok: false, error: repo.error, detail: repo.detail }

    const listBranches = this.listBranches
    // The release-prefix lookup runs only when no map entry and no signed workflow base exists.
    const base = execution?.workflow?.base
      ? { ok: true as const, base: execution.workflow.base }
      : await resolveOneshotBase({
      projectId: request.projectId,
      repoSlug: repo.repo,
      env: this.env,
      listBranches,
    })
    if (isFullGitCommit(base.ok ? base.base : '')) return { ok: false, error: 'oneshot_source_pin_requires_separate_field' }
    if (source) {
      if (!execution?.workflow?.repo || !execution.workflow.base) return { ok: false, error: 'oneshot_source_binding_invalid' }
      if (!this.verifyCommit) return { ok: false, error: 'oneshot_source_lookup_unconfigured' }
      let verified: Awaited<ReturnType<OneshotCommitVerifier>>
      try { verified = await this.verifyCommit(repo.repo, source, execution.workflow.base) }
      catch { return { ok: false, error: 'oneshot_source_commit_lookup_failed' } }
      if (!verified.ok) return verified
      if (verified.sha !== source) return { ok: false, error: 'oneshot_source_commit_mismatch' }
      if (verified.base !== execution.workflow.base) return { ok: false, error: 'oneshot_source_base_mismatch' }
    }
    if (!base.ok) return { ok: false, error: base.error }

    if (!listBranches) {
      return { ok: false, error: execution?.workflow?.base && !source ? 'oneshot_base_lookup_unconfigured' : 'oneshot_branch_lookup_unconfigured' }
    }
    // One scoped lookup for each base source; the round never sees the release-prefix result.
    const branches = await listBranches(repo.repo, { taskId, base: base.base })
    if (!branches.ok) return { ok: false, error: branches.error }
    if (!branches.branches.includes(base.base)) return { ok: false, error: 'oneshot_scoped_base_missing' }
    const round = selectOneshotRound(oneshotBranchName(taskId, request.title), branches)
    if (!round.ok) return round
    const branch = round.branch
    const promptInfo = buildOneshotPromptInfo({
      taskId,
      title: request.title,
      description: request.description,
      repo: repo.repo,
      base: base.base,
      pr_base: base.base,
      ...(source ? { sourceSha: source } : {}),
      branch,
      previous: round.previous,
      taskboardUrl: request.taskboardUrl ?? undefined,
    })

    let spec: OneshotIntakeSpec
    try {
      spec = buildOneshotIntakeSpec({
        taskId,
        repo: repo.repo,
        base: base.base,
        pr_base: base.base,
        branch,
        prompt: promptInfo.prompt,
        endpoint: endpoint.endpoint,
        priority: oneshotPriority(this.env.TASKBOARD_DISPATCH_ONESHOT_PRIORITY),
        execution,
        eventId: request.eventId,
      })
    } catch (error) {
      return { ok: false, error: error instanceof Error ? error.message : 'oneshot_spec_invalid' }
    }

    let entryId: string
    if (this.opts.readOriginAgent) {
      try {
        spec.origin_agent_id = await this.opts.readOriginAgent(taskId)
      } catch {
        // Attribution is optional. Leave it unset so verdict delivery still requires a
        // trusted binding or reports an ambiguous owner. Only a failed write fails intake.
      }
    }
    if (this.ledger.submitAtomic) {
      // existingIntake() refused a missing event id before any preflight.
      const prompt = { truncated: promptInfo.truncated || promptInfo.descriptionTruncated, note: promptInfo.note }
      try {
        // A duplicate here lost a race with another event; its stored prompt evidence is returned.
        return { ok: true, ...await this.ledger.submitAtomic(key, request.eventId!, this.stream, spec, prompt) }
      } catch { return {ok:false,error:'oneshot_intake_push_failed'} }
    }
    try {
      const pushed = await this.opts.redis.send('XADD', [this.stream, '*', 'spec', JSON.stringify(oneshotOwnerWireSpec(spec))])
      if (typeof pushed !== 'string' || !pushed) return { ok: false, error: 'oneshot_intake_push_unacknowledged' }
      entryId = pushed
    } catch {
      return { ok: false, error: 'oneshot_intake_push_failed' }
    }

    await this.ledger.record(key, entryId)
    if (this.recordedSpecs.size >= RECORDED_SPEC_MAX) {
      const oldest = this.recordedSpecs.keys().next().value
      if (oldest != null) this.recordedSpecs.delete(oldest)
    }
    this.recordedSpecs.set(key, spec)
    return {
      ok: true,
      id: entryId,
      duplicate: false,
      spec,
      promptTruncated: promptInfo.truncated || promptInfo.descriptionTruncated,
      promptNote: promptInfo.note,
    }
  }
}

/** Planning labels cannot silently select a Developer worker. Signed profiles select execution. */
/**
 * The worker profile for a ticket. A signed workflow profile always wins.
 *
 * An Architect ticket with no signed profile runs the architect profile (hotfix):
 * every Feature ticket carries the Architect label, and a per-ticket signed entry
 * left each one refused with `oneshot_architect_profile_required`. The label selects the
 * architect persona only, never a Developer worker. Without a signed execution selection the
 * profile cannot reach the queue, so the label selects nothing and the refusal stays.
 *
 * @param task Taskboard ticket fields; `agent` is the planning label.
 * @param execution The signed execution selection, when the resolver produced one.
 * @returns The profile for the intake entry, or undefined for the queue default.
 */
export function oneshotTaskProfile(
  task: Record<string, unknown> | undefined,
  execution?: OneshotExecutionSelection,
): 'architect' | 'developer' | undefined {
  const signed = execution?.workflow?.profile
  if (signed || !execution) return signed
  const label = typeof task?.agent === 'string' ? task.agent.trim().toLowerCase() : ''
  return label === 'architect' ? 'architect' : undefined
}

export function oneshotTaskPersonaIssue(task: Record<string, unknown> | undefined, profile?: string): string | null {
  const label = typeof task?.agent === 'string' ? task.agent.trim().toLowerCase() : ''
  if (label === 'architect') return profile === 'architect' ? null : 'oneshot_architect_profile_required'
  if (label === 'developer') return profile && profile !== 'developer' ? 'oneshot_task_profile_mismatch' : null
  if (label && !['unassigned', 'user'].includes(label)) return 'oneshot_task_persona_unsupported'
  return null
}

/**
 * Parse one `oneshot:results` entry into a typed event.
 *
 * @param entry A `[id, [field, value, ...]]` pair as returned by XREADGROUP.
 * @returns The event, or null when the entry carries no id.
 */
export function parseOneshotResultEntry(entry: unknown): OneshotResultEvent | null {
  if (!Array.isArray(entry)) return null
  const [rawEntryId, rawFields] = entry
  const entryId = typeof rawEntryId === 'string' ? rawEntryId.trim() : ''
  if (!entryId) return null
  const fields = Array.isArray(rawFields) ? rawFields : []
  const record: Record<string, string> = {}
  for (let i = 0; i + 1 < fields.length; i += 2) {
    const name = typeof fields[i] === 'string' ? (fields[i] as string) : ''
    const value = typeof fields[i + 1] === 'string' ? (fields[i + 1] as string) : ''
    if (name) record[name] = value
  }
  const text = (key: string): string | undefined => {
    const value = record[key]
    return typeof value === 'string' && value !== '' ? value : undefined
  }
  return {
    entryId,
    // The contract publishes the job id as a field. Falling back to the stream entry id keeps a
    // queue build that omits it dedupable instead of commenting the same outcome on every retry.
    id: text('id') ?? entryId,
    status: text('status') ?? 'unknown',
    ...(text('exit') ? { exit: text('exit') } : {}),
    ...(text('verdict') ? { verdict: text('verdict') } : {}),
    ...(text('pr') ? { pr: text('pr') } : {}),
    ...(text('head') ? { head: text('head') } : {}),
    ...(text('job_dir') ? { job_dir: text('job_dir') } : {}),
    ...(text('idempotency_key') ? { idempotency_key: text('idempotency_key') } : {}),
    ...(text('requester') ? { requester: text('requester') } : {}),
    ...(text('reason') ? { reason: text('reason') } : {}),
    ...Object.fromEntries(['source_sha', 'publishing_base', 'backend', 'model', 'effort', 'routing_revision', 'routing_sha256', 'thread_key', 'intake_entry_id', 'effective_backend', 'effective_model', 'effective_effort', 'preferred_backend', 'preferred_model', 'preferred_effort']
      .filter(key => text(key)).map(key => [key, text(key)])),
  }
}

/** Accept RESP2 stream arrays and Bun's RESP3 stream-name object. */
export function parseOneshotReadGroupReply(reply: unknown): OneshotResultEvent[] {
  const streams = Array.isArray(reply) ? reply
    : reply && typeof reply === 'object' ? Object.entries(reply) : []
  const events: OneshotResultEvent[] = []
  for (const stream of streams) {
    if (!Array.isArray(stream) || stream.length < 2 || !Array.isArray(stream[1])) continue
    for (const entry of stream[1]) {
      const parsed = parseOneshotResultEntry(entry)
      if (parsed) events.push(parsed)
    }
  }
  return events
}

/**
 * Render the ticket comment for one terminal result.
 *
 * @param event The result event as published by the queue.
 * @returns Sanitized markdown bounded for the taskboard comment API. A refusal always carries the
 *   queue's reason, because that is the only explanation an operator gets.
 */
/**
 * Render the ticket comment for one queue result.
 *
 * @param event The result event as published by the queue.
 * @param opts.finalNotice False for a KNOWN non-terminal notice (`retried`), which must not read
 *   like an outcome. The queue's `reason` is always shown when present, terminal or not.
 * @returns Sanitized markdown bounded for the taskboard comment API. A refusal always carries the
 *   queue's reason, because that is the only explanation an operator gets.
 */
export function oneshotResultComment(
  event: OneshotResultEvent,
  opts: { finalNotice?: boolean } = {},
): string {
  const finalNotice = opts.finalNotice ?? true
  const status = sanitizeTaskboardText(event.status || 'unknown', 64).trim() || 'unknown'
  const lines = [
    finalNotice ? 'One-shot build finished.' : 'One-shot build update (NOT final \u2014 the build is still running).',
    '',
    `Status: \`${status}\``,
  ]
  if (event.exit) lines.push(`Exit: \`${sanitizeTaskboardText(event.exit, 32)}\``)
  if (event.pr) lines.push(`PR: ${sanitizeTaskboardText(event.pr, 500)}`)
  if (event.head) lines.push(`Head: \`${sanitizeTaskboardText(event.head, 64)}\``)
  if (event.verdict) lines.push(`Verdict: ${sanitizeTaskboardText(event.verdict, 64)}`)
  if (event.effective_model || event.model) lines.push(`Model: ${sanitizeTaskboardText(event.effective_model || event.model || '',128)}`)
  if (event.preferred_model) lines.push(`Preferred model: ${sanitizeTaskboardText(event.preferred_model,128)}`)
  if (event.job_dir) lines.push(`Job dir: \`${sanitizeTaskboardText(event.job_dir, 300)}\``)
  lines.push(`Job id: \`${sanitizeTaskboardText(event.id, 128)}\``)
  if (event.reason) lines.push('', 'Reason:', sanitizeTaskboardText(event.reason, 4_000))
  else if (status === 'refused') lines.push('', 'Reason: (no reason reported)')
  return lines.join('\n')
}

/**
 * Comment the intake id on the ticket so a human can trace the job before it finishes.
 *
 * Carries the two facts the ticket author cannot get from the queue: whether their ticket text
 * survived intact, and what a later re-move will do. The queue releases its idempotency claim when
 * a job reaches a terminal state, so "one ticket, one build" holds only while the build is live —
 * saying that here is what stops a re-move from looking like a broken dedupe when it starts a
 * second build hours later.
 *
 * @param spec The intake spec, or null when only the entry id survived an earlier process.
 * @param entryId The `oneshot:intake` entry id.
 * @param duplicate True when this ticket was already queued and nothing new was pushed.
 * @param extra.promptTruncated True when the ticket text was cut to fit the intake ceiling.
 * @param extra.promptNote The comment-safe line naming what was cut.
 * @param extra.runtimeConfig Audited live rendering limits, read afresh for every comment.
 * @returns Sanitized markdown for the ticket.
 */
export async function oneshotIntakeComment(
  spec: OneshotIntakeSpec | null,
  entryId: string,
  duplicate: boolean,
  extra: { promptTruncated?: boolean; promptNote?: string; runtimeConfig?: OneshotRuntimeConfig | null } = {},
): Promise<string> {
  const note = extra.promptNote?.trim()
  const limits = spec ? await oneshotDiagnosticLimits(extra.runtimeConfig ?? null) : null
  const prTarget = spec && limits
    ? `PR target: \`${sanitizeTaskboardText(truncateForRedaction(spec.pr_base ?? spec.base, limits.input_chars), limits.output_chars)}\``
    : 'PR target: (rendering configuration unavailable)'
  return [
    duplicate ? 'One-shot build already queued for this ticket.' : 'Queued for the one-shot build queue.',
    '',
    `Intake id: \`${sanitizeTaskboardText(entryId, 128)}\``,
    `Queue: \`${ONESHOT_INTAKE_STREAM}\``,
    ...(spec ? [
      `Repo: \`${sanitizeTaskboardText(spec.repo, 200)}\``,
      `Base: \`${sanitizeTaskboardText(spec.base, 200)}\``,
      prTarget,
      `Branch: \`${sanitizeTaskboardText(spec.branch, 200)}\``,
      `Endpoint: \`${sanitizeTaskboardText(spec.endpoint, 64)}\``,
      `Idempotency key: \`${sanitizeTaskboardText(spec.idempotency_key, 128)}\``,
    ] : []),
    ...(extra.promptTruncated && note
      ? ['', `Warning: ${sanitizeTaskboardText(note, 600)}`]
      : []),
    '',
    'The queue holds this ticket\'s claim, and this dispatcher holds its intake record, only while the',
    'build is non-terminal. Both are released when the build ends, so moving the ticket back to',
    'Backlog and into In Progress after it finishes starts a NEW build under the same idempotency',
    'key. A re-move while this build is still running is deduped and pushes nothing.',
    'If an earlier build published this branch name, the new build uses the next `-rN` suffix and',
    'carries forward that branch\'s pinned head. An In Progress -> In Progress move starts no build;',
    'move through Backlog to request another round.',
  ].join('\n')
}

/**
 * Render the ticket comment for a one-shot intake that never reached the queue.
 *
 * A fail-closed preflight is terminal for this ticket: no intake entry exists, so no
 * `oneshot:results` entry will ever arrive to explain anything. Without this comment the ticket
 * sits In Progress forever with nothing on it saying why.
 *
 * @param input Ticket id, event id, the named preflight error and the operator remedy.
 * @returns Sanitized markdown naming the failure and the configured remedy.
 */
export function oneshotIntakeFailureComment(input: {
  taskId: number | null
  eventId?: string | null
  error: string
  detail?: unknown
  remedy?: string
}): string {
  const error = sanitizeTaskboardText(input.error || 'oneshot_intake_failed', 128).trim() || 'oneshot_intake_failed'
  const detail = typeof input.detail === 'string' || typeof input.detail === 'number'
    ? sanitizeTaskboardText(String(input.detail), 500).trim()
    : ''
  const branchFailure = ['oneshot_branch_lookup_unconfigured', 'oneshot_previous_head_unresolved', 'oneshot_round_invalid',
    'oneshot_branch_scope_invalid', 'oneshot_base_lookup_unconfigured', 'oneshot_branch_scope_mismatch',
    'oneshot_source_repository_unauthorized', 'oneshot_scoped_base_missing', 'oneshot_base_unprotected'].includes(input.error)
  return [
    '## One-shot build dispatch blocked',
    '',
    `Ticket: #${input.taskId ?? '(unknown)'}`,
    ...(input.eventId ? [`Event: ${sanitizeTaskboardText(input.eventId, 128)}`] : []),
    `Failure: \`${error}\``,
    ...(detail ? [`Detail: \`${detail}\``] : []),
    '',
    input.remedy ?? (branchFailure
      ? 'No build was queued. Operator action: verify Forgejo branch lookup configuration and the previous build branch/head. Preserve published branches; repair the lookup before moving the ticket through Backlog to In Progress again.'
      : ONESHOT_INTAKE_FAILURE_REMEDY),
  ].join('\n')
}

/**
 * The remedy text shared by every preflight failure that is a configuration gap.
 *
 * `TASKBOARD_DISPATCH_PROJECT_BASE_MAP` is named explicitly because the commonest cause is a
 * repository with no `release-NN.NN.DD[a-z]` branch, which no amount of retrying can repair.
 */
export const ONESHOT_INTAKE_FAILURE_REMEDY = [
  'No build was queued, so no result will ever arrive for this ticket. The event stays retryable',
  'until the configuration is repaired; after that the event is dropped on the delivery budget.',
  'Operator action: set TASKBOARD_DISPATCH_PROJECT_BASE_MAP to `<project_id>=<release-branch>` for',
  'this project (and TASKBOARD_DISPATCH_ONESHOT_REPO_OWNER, or a repository URL on the project, when',
  'the repository itself could not be resolved). Then move the ticket back to Backlog and to In Progress.',
].join(' ')

/**
 * The terminal agent-run state derived from one terminal queue result.
 *
 * `status` is a TASKBOARD terminal status, not a queue one: the run row must land somewhere
 * the taskboard's agent-run state machine accepts out of `running` (`running -> every terminal
 * status except duplicate_suppressed`). Each queue status settles to the taskboard status that
 * carries the same meaning (`cancelled` -> `cancelled`, `timed_out` -> `timeout`), so the run
 * row records what actually happened instead of collapsing everything into `failed`.
 */
export type OneshotRunSettlement =
  | { status: 'succeeded' }
  | { status: 'failed' | 'timeout' | 'cancelled'; failure_class: string; failure_detail: string }

/** The queue statuses, mapped to the taskboard terminal status they settle to. */
const ONESHOT_RUN_TERMINAL_STATUS: Record<string, 'failed' | 'timeout' | 'cancelled'> = {
  failed: 'failed',
  refused: 'failed',
  cancelled: 'cancelled',
  timed_out: 'timeout',
}

/** The queue statuses, mapped to the failure class recorded on the agent run. */
const ONESHOT_RUN_FAILURE_CLASS: Record<string, string> = {
  failed: 'oneshot_build_failed',
  refused: 'oneshot_refused',
  cancelled: 'oneshot_cancelled',
  timed_out: 'oneshot_timed_out',
}

/**
 * Derive the agent-run settlement for one terminal queue result.
 *
 * `done` settles as succeeded only with a zero (or absent) exit; a `done` carrying a non-zero exit
 * is a failed build and must not be recorded as a success. Every other published status — including
 * an unrecognized one — settles as failed, because a run left on `spawning` forever is the failure
 * this mapping exists to remove.
 *
 * @param event The queue result as parsed from `oneshot:results`.
 * @returns The run status plus a stable, greppable failure class and a bounded detail line.
 */
export function oneshotRunSettlement(event: OneshotResultEvent): OneshotRunSettlement {
  const status = String(event.status ?? '').trim().toLowerCase() || 'unknown'
  const exit = String(event.exit ?? '').trim()
  if (status === 'done' && (!exit || exit === '0')) return { status: 'succeeded' }
  // A `done` with a non-zero exit is a failed build; every other published status settles to its
  // own taskboard terminal status, and an unrecognized one to `failed`, because a run left on
  // `spawning` forever is the failure this mapping exists to remove.
  const terminalStatus = status === 'done' ? 'failed' : ONESHOT_RUN_TERMINAL_STATUS[status] ?? 'failed'
  const failureClass = status === 'done'
    ? `oneshot_exit_${(exit.replace(/[^0-9A-Za-z._-]/g, '_') || 'nonzero').slice(0, 32)}`
    : ONESHOT_RUN_FAILURE_CLASS[status] ?? 'oneshot_status_unknown'
  const detail = [
    `one-shot build status=${status}`,
    exit ? `exit=${exit}` : '',
    event.reason ? `reason=${sanitizeTaskboardText(event.reason, 400).trim()}` : '',
  ].filter(Boolean).join(' ')
  return { status: terminalStatus, failure_class: failureClass, failure_detail: detail }
}

/**
 * The HTTP refusals that mean "come back later", not "this write is refused".
 *
 * Every one of these is a refusal whose ONLY problem is when or under whom the write arrived, so a
 * later identical write can succeed and the result entry has to stay pending for the sweep:
 *
 * - `408` request timeout — the taskboard may never have processed the write at all.
 * - `409` conflict — the concurrent claimant finishes and the retry wins. The dispatcher's own
 *   `classifyAgentRunUpdateError` calls this `agent_run_claim_conflict`, under a docstring saying
 *   these are the refusals a redelivery legitimately resolves, and `TaskboardHttpRunStore.update`
 *   already retries once through claim recovery before surfacing it.
 * - `425` too early — the server is not ready for this write yet.
 * - `429` rate limited — retry after the backoff.
 *
 * Anything else in the 4xx range is a refusal of the content (400, 401, 403, 404, 405, 410, 415,
 * 422 …): re-PATCHing the same body meets the same answer, which is the #12100 loop. Exported so
 * the operator doc and the tests name the same list the classifier reads.
 */
export const ONESHOT_SETTLE_RETRYABLE_HTTP_STATUSES: ReadonlySet<string> = new Set([
  '408',
  '409',
  '425',
  '429',
])

/**
 * Whether a `settleRun` failure is one a retry can never heal.
 *
 * The retryable class is "a later identical write might succeed": transport errors, taskboard
 * 5xx, the transient 4xx in {@link ONESHOT_SETTLE_RETRYABLE_HTTP_STATUSES}, and a fence refusal
 * that `TaskboardHttpRunStore.update` already retried once through claim recovery. The
 * non-retryable class is "the write itself is refused":
 *
 * - `agent_run_update_failed:4xx` other than 408/409/425/429 — the taskboard rejected the write on
 *   content. A state-machine 422 is the live #12100 symptom: the row sat on `spawning` and
 *   `spawning -> succeeded` is not an allowed transition, so re-PATCHing the same transition on
 *   every sweep changed nothing while the ticket's result comment never posted.
 * - `agent_run_update_unfenced_refused` / `agent_run_update_claim_unrecoverable` — this process
 *   holds no claim credential for the row and `claim/recover` (which accepts only `spawning` /
 *   `running` rows) cannot grant one; every retry meets the same wall.
 *
 * A status that is neither 4xx nor 5xx, and a message carrying no status at all, are retryable:
 * ACKing a result on an unrecognized refusal is how a run row gets orphaned non-terminal while the
 * ticket is told "succeeded".
 *
 * A non-retryable settle must not hold the result comment hostage: the consumer logs it loudly,
 * still posts the comment once, and ACKs the entry.
 *
 * @param error The thrown settle failure (or its string form).
 * @returns True only for a refusal no retry can heal; false for everything else.
 */
export function isOneshotSettleNonRetryable(error: unknown): boolean {
  const message = error instanceof Error ? error.message : String(error)
  const status = /agent_run_update_failed:(\d{3})/.exec(message)?.[1]
  if (status != null) {
    if (ONESHOT_SETTLE_RETRYABLE_HTTP_STATUSES.has(status)) return false
    // A content refusal of the write itself; every other status (3xx, a taskboard-unique code) is
    // not evidence the write is refused, so it stays pending rather than get ACKed on a guess.
    return status.startsWith('4')
  }
  return message.includes('agent_run_update_unfenced_refused')
    || message.includes('agent_run_update_claim_unrecoverable')
}

/** What the results consumer hands the dispatcher to settle the agent run behind a result. */
export type OneshotRunSettleRequest = {
  taskId: number
  /** The queue job id, so an operator can tie the run row back to the queue. */
  jobId: string
  resultStatus: string
  /**
   * The result entry's OWN stream id on the queue Redis.
   *
   * The ticket alone does not say WHICH build a result answers. The run row names the intake of
   * the build it is currently waiting on, and both ids are stream ids off the same server, so
   * `compareOneshotStreamIds(run.dispatch_message_id, entryId)` is a real happens-before test:
   * a positive result means the intake reached the bus after this result was published, so this
   * result cannot be the answer that build is waiting for.
   */
  entryId: string | null
  intakeEntryId?: string | null
  effectiveExecution?: {backend:string;model:string;effort?:string}
} & OneshotRunSettlement

/** Provider identity actually selected for this accepted generation. */
export function oneshotEffectiveExecution(event: OneshotResultEvent, registry: OneshotEndpointRegistry = ONESHOT_ENDPOINT_REGISTRY): {effectiveExecution?:{backend:string;model:string;effort?:string}} {
  const backend=event.effective_backend || event.backend, model=event.effective_model || event.model
  if(!backend || !model)return {}
  if(!['pi','codex'].includes(backend) || !/^[A-Za-z0-9][A-Za-z0-9._/-]{0,127}$/.test(model))throw new Error('oneshot_result_execution_invalid')
  if(backend==='pi' && ![...registry.models.values()].includes(model))throw new Error('oneshot_result_execution_invalid')
  return {effectiveExecution:{backend,model,...(backend==='codex' && (event.effective_effort || event.effort) ? {effort:event.effective_effort || event.effort} : {})}}
}

/**
 * A settle the caller declined on purpose.
 *
 * Distinct from a thrown error, which means "retry me". A refusal means "this result can never
 * answer the ticket as it now stands", and the consumer must NOT comment either: telling a ticket
 * the outcome of a build it has already replaced is worse than saying nothing. The consumer
 * dedupes and ACKs the entry so no later reclaim re-opens the same wrong comment.
 */
export type OneshotSettleRefusal = { refused: true; reason: string }

export type OneshotResultsOutcome =
  | { action: 'commented'; id: string; taskId: number; finalNotice: boolean }
  | {
    action: 'ignored'
    id: string
    reason: 'unmatched_requester' | 'no_task' | 'duplicate' | 'stale_generation' | 'review_handled' | 'carrier_handled'
  }
  | { action: 'failed'; id: string; error: string }

/** Constructor options for {@link OneshotResultsConsumer}. */
export type OneshotResultsConsumerOptions = {
  carrierResults?: (event: OneshotResultEvent) => Promise<{ack: boolean; outcome: string; detail: string}>
  isCarrierKey?: (key: string | undefined) => boolean
  reviewResults?: (event: OneshotResultEvent) => Promise<{ack: boolean; outcome: string; detail: string}>
  isReviewKey?: (key: string | undefined) => boolean
  redis: OneshotRedis
  runtimeConfig?: OneshotRuntimeConfig | null
  postComment(taskId: number, agent: string, content: string, deliveryId?: string, operationId?: string): Promise<void>
  /** Reconcile durable task/job receipts before replaying settlement or delivery. */
  hasCommentReceipt?(taskId: number, agent: string, deliveryId: string): Promise<boolean>
  /**
   * Move the ticket's agent run to its terminal state.
   *
   * Without it a one-shot build leaves its run on `spawning` forever: in queue mode no A2A worker
   * reply ever arrives to settle it, so this callback is the ONLY writer of a terminal run state.
   * It runs BEFORE the comment and before the ACK, so a failure here leaves the entry pending
   * and the whole step is retried rather than silently skipped.
   *
   * A THROW that {@link isOneshotSettleNonRetryable} classifies as non-retryable (a taskboard
   * content refusal such as a state-machine 422, or a claim this process can neither fence nor
   * recover) is logged loudly and the result
   * comment is still posted once and the entry ACKed: a permanently refused settle must not leave
   * the ticket untold, which is the #12100 outage. Any other throw keeps the entry pending for
   * the sweep retry.
   *
   * Returning an {@link OneshotSettleRefusal} declines both the settle and the comment without
   * failing the read: the caller holds a run whose intake is newer than this result, so the
   * result belongs to a build that has already been replaced.
   */
  settleRun?(input: OneshotRunSettleRequest): Promise<void | OneshotSettleRefusal>
  /**
   * Cancel the "awaiting a result" timer for the build this result answers.
   *
   * Called as soon as a TERMINAL result is observed, before settlement and before the comment, so
   * a result that has already arrived can never later be reported as "never arrived" by the
   * watchdog. The callback gets the result's own stream id with the ticket, because the ticket
   * alone does not say WHICH build it answers: a late or replayed result for a dead build must
   * leave a newer build's await armed. Non-terminal notices do not clear it: the build is still
   * running.
   */
  clearAwait?(input: { taskId: number; answeredEntryId: string | null; answeredIntakeEntryId?: string | null }): Promise<void>
  requireIntakeIdentity?: boolean
  commentAgent?: string
  /**
   * The verdict owner binding producer: called after a terminal result's
   * publication has been verified (the run settled and the outcome comment landed) and before
   * the entry is ACKed, so the durable binding of the published PR is driven by the actual
   * verified publication, never by an unverified result field. The producer owns its own trust
   * rules and durable blockers; a failure here never fails the result comment, and a redelivery
   * re-runs it idempotently. Absent means verdict binding is not wired (the lane stays off).
   */
  verdictBinding?(input: { taskId: number, prUrl: string | undefined, intakeEntryId: string | null, jobId: string }): Promise<unknown>
  stream?: string
  group?: string
  consumer?: string
  env?: Record<string, string | undefined>
  pollMs?: number
  count?: number
  reclaimMinIdleMs?: number
  /** Interval for the periodic pending-entry sweep in `run()`; defaults to 30s. */
  sweepMs?: number
  /**
   * TTL (seconds) of each commented-result marker, pruned against the comment time on every write.
   *
   * Read from `TASKBOARD_DISPATCH_ONESHOT_COMMENTED_TTL_SEC`; an invalid or non-positive value
   * falls back to {@link ONESHOT_COMMENTED_TTL_SEC_DEFAULT} rather than to "never expire".
   */
  commentedTtlSec?: number
  /** Cap on the process-local commented-id memo. */
  commentedMemoMax?: number
  /**
   * Clock used to score a new marker and to age an existing one, in epoch ms.
   *
   * Injectable so the per-member expiry is testable without sleeping; defaults to `Date.now`.
   */
  now?: () => number
  log?: (message: string) => void
  onProgress?(progress: { acknowledged: number; last_acknowledged_at: number | null; last_polled_at: number }): Promise<void>
}

/**
 * Parse the `XAUTOCLAIM` reply.
 *
 * Redis 7.0 answers `[next-cursor, [[id, fields], ...], [deleted-id, ...]]`; Redis 6.2 answers the
 * first two elements only. Both shapes are accepted so a queue host on either version reclaims.
 *
 * @param reply Raw reply.
 * @returns The cursor to continue from ('0-0' when the PEL is exhausted), the claimed events, and
 *   the ids the server dropped from the PEL because the entry no longer exists.
 */
export function parseOneshotAutoClaimReply(reply: unknown): {
  cursor: string
  events: OneshotResultEvent[]
  deleted: string[]
} {
  if (!Array.isArray(reply)) return { cursor: '0', events: [], deleted: [] }
  const [rawCursor, rawEntries, rawDeleted] = reply
  const cursor = typeof rawCursor === 'string' && rawCursor ? rawCursor : '0'
  const events: OneshotResultEvent[] = []
  for (const entry of Array.isArray(rawEntries) ? rawEntries : []) {
    const parsed = parseOneshotResultEntry(entry)
    if (parsed) events.push(parsed)
  }
  const deleted = (Array.isArray(rawDeleted) ? rawDeleted : [])
    .filter((id): id is string => typeof id === 'string' && id !== '')
  return { cursor, events, deleted }
}

/**
 * Reads `oneshot:results` as consumer group `taskboard-dispatcher` and comments each outcome.
 *
 * At-least-once with no duplicate comments: the ACK happens only AFTER the comment succeeded, so
 * a crash between the two redelivers; the id set absorbs that redelivery inside this process, and
 * the persisted `oneshotCommentedKey` sorted set absorbs it across a restart or a re-publish. Once
 * that cache expires, the taskboard's durable task/job receipt reconciles a potentially committed
 * POST before settlement or replay. A lost ACK or failed payload cleanup must never repeat the
 * comment merely because the cache's retention window closed. Entries whose
 * `requester` is not this dispatcher are ACKed unread — leaving them pending would only build a
 * backlog this dispatcher can never service.
 *
 * Two properties keep that promise across a restart, because a consumer group is per-consumer
 * state and a process is not:
 *   - the consumer name is STABLE (`oneshotResultsConsumerName`), so the replacement process reads
 *     the PEL its own predecessor left behind instead of an empty one;
 *   - `run()` reclaims the GROUP's pending entries (XAUTOCLAIM by idle) before it starts reading,
 *     so an entry owned by a consumer that died — an old pid-named process, a killed replica — is
 *     moved here and commented rather than orphaned forever.
 */
export class OneshotResultsConsumer {
  private stream: string
  private group: string
  private consumerName: string
  private commented: OneshotIdMemo
  private commentedTtlSec: number
  private clock: () => number
  private stopped = false
  private lastReadFailed = false
  private groupLost = false
  private acknowledged = 0
  private lastAcknowledgedAt: number | null = null

  constructor(private opts: OneshotResultsConsumerOptions) {
    this.stream = opts.stream ?? ONESHOT_RESULTS_STREAM
    this.group = opts.group ?? ONESHOT_RESULTS_GROUP
    this.consumerName = opts.consumer ?? oneshotResultsConsumerName(opts.env)
    this.commented = new OneshotIdMemo(opts.commentedMemoMax ?? ONESHOT_COMMENTED_MEMO_MAX_DEFAULT)
    this.commentedTtlSec = oneshotTtlSec(
      opts.commentedTtlSec != null ? String(opts.commentedTtlSec) : opts.env?.TASKBOARD_DISPATCH_ONESHOT_COMMENTED_TTL_SEC,
      ONESHOT_COMMENTED_TTL_SEC_DEFAULT,
    )
    this.clock = opts.now ?? ((): number => Date.now())
  }

  /** Create the consumer group, tolerating the BUSYGROUP reply when it already exists. */
  async ensureGroup(): Promise<'created' | 'exists'> {
    try {
      await this.opts.redis.send('XGROUP', ['CREATE', this.stream, this.group, '0', 'MKSTREAM'])
      return 'created'
    } catch (error) {
      const message = error instanceof Error ? error.message : String(error)
      if (/BUSYGROUP|already exists/i.test(message)) return 'exists'
      throw error
    }
  }

  /** Ask the read loop to stop after the current poll. */
  stop(): void {
    this.stopped = true
  }

  /**
   * Read one batch and comment every result this dispatcher owns.
   *
   * @param from `'>'` for new entries, `'0'` for this consumer's delivered-but-unacked entries.
   * @returns One outcome per entry, in delivery order.
   */
  async pollOnce(from: '>' | '0' = '>'): Promise<OneshotResultsOutcome[]> {
    const blockMs = this.opts.pollMs ?? ONESHOT_RESULTS_POLL_MS_DEFAULT
    const count = this.opts.count ?? ONESHOT_RESULTS_COUNT_DEFAULT
    let reply: unknown
    try {
      reply = await this.opts.redis.send('XREADGROUP', [
        'GROUP', this.group, this.consumerName,
        'COUNT', count,
        ...(from === '>' ? ['BLOCK', blockMs] : []),
        'STREAMS', this.stream, from,
      ])
      this.lastReadFailed = false
    } catch (error) {
      this.lastReadFailed = true
      const message = error instanceof Error ? error.message : 'unknown'
      // The group can disappear after boot (flush, queue-side migration, eviction policy). Flag it
      // so `run()` re-creates it instead of backing off forever on a read that can never succeed.
      if (/NOGROUP/i.test(message)) this.groupLost = true
      this.opts.log?.(`oneshot_results_read_failed:${message}`)
      return []
    }
    const outcomes: OneshotResultsOutcome[] = []
    for (const event of parseOneshotReadGroupReply(reply)) outcomes.push(await this.handle(event))
    if (this.opts.onProgress) {
      try { await this.opts.onProgress({ ...this.progress(), last_polled_at: this.clock() }) }
      catch { this.opts.log?.('oneshot_results_progress_publish_failed') }
    }
    return outcomes
  }

  /**
   * Ask Redis whether this result id still holds a live dedupe marker.
   *
   * The marker's score is its own deadline, so a member past `now - ttl` answers "not commented"
   * the moment it ages out: the read does not wait for a prune, and a prune that has not run yet
   * cannot keep deduping a result whose redelivery window has closed.
   */
  private async alreadyCommented(id: string): Promise<boolean> {
    try {
      const reply = await this.opts.redis.send('ZSCORE', [oneshotCommentedKey(this.group), id])
      if (reply === null || reply === undefined) return false
      const scoredAt = Number(String(reply))
      if (!Number.isFinite(scoredAt)) return false
      return this.clock() - scoredAt < this.commentedTtlSec * 1000
    } catch (error) {
      // A dedupe lookup failure must not block a first-time comment: without the check the worst
      // case is the pre-persistence behaviour (one duplicate after a lost ack), not a lost result.
      // WRONGTYPE gets its own line because it is permanent, not transient: the durable dedupe is
      // OFF for this group until an operator removes the key, and a generic per-result log line
      // scrolling past is how the #249/#250 finding stayed invisible on a live bus.
      if (isOneshotWrongTypeError(error)) {
        this.opts.log?.(`oneshot_result_dedupe_check_wrongtype:key=${oneshotCommentedKey(this.group)}`
          + ':marker is not a sorted set; durable result dedupe is DISABLED for this group until'
          + ' an operator deletes this key')
      } else {
        this.opts.log?.(`oneshot_result_dedupe_check_failed:${error instanceof Error ? error.message : 'unknown'}`)
      }
      return false
    }
  }

  /**
   * Persist the dedupe marker with its OWN deadline and drop the markers that already have one.
   *
   * Redis expires KEYS, not members. The single whole-key `EXPIRE` this replaced was refreshed by
   * every write, so under normal traffic the key never went idle long enough to expire and every
   * result id since creation stayed on the shared dev bus. Scoring each member by its comment time
   * and pruning `now - ttl` on every write bounds the structure under exactly that traffic, while
   * keeping the at-least-once promise: nothing inside the queue's redelivery window is ever pruned.
   * The key TTL is refreshed too, as the backstop for a group that goes quiet entirely. A failure
   * here is logged, not fatal: the comment already landed, and losing the marker costs at most one
   * duplicate comment long after that window has closed.
   */
  private async recordCommented(id: string): Promise<void> {
    const key = oneshotCommentedKey(this.group)
    const nowMs = this.clock()
    try {
      await this.opts.redis.send('ZADD', [key, nowMs, id])
    } catch (error) {
      // See the read path: a type clash means every marker this group writes is lost, so every
      // redelivery re-comments. Loud, and naming the key, or the operator has nothing to act on.
      if (isOneshotWrongTypeError(error)) {
        this.opts.log?.(`oneshot_result_dedupe_record_wrongtype:key=${key}`
          + ':marker is not a sorted set; no dedupe marker is being written for this group')
      } else {
        this.opts.log?.(`oneshot_result_dedupe_record_failed:${error instanceof Error ? error.message : 'unknown'}`)
      }
      return
    }
    try {
      await this.opts.redis.send('ZREMRANGEBYSCORE', [key, '-inf', nowMs - this.commentedTtlSec * 1000])
    } catch (error) {
      this.opts.log?.(`oneshot_result_dedupe_prune_failed:${error instanceof Error ? error.message : 'unknown'}`)
    }
    try {
      await this.opts.redis.send('EXPIRE', [key, this.commentedTtlSec])
    } catch (error) {
      this.opts.log?.(`oneshot_result_dedupe_expiry_failed:${error instanceof Error ? error.message : 'unknown'}`)
    }
  }

  /** Redis key vocabulary/version is a storage protocol invariant, scoped to the stream and group. */
  private get refusalPayloadKey(): string {
    return `oneshot:results:refusal-payloads:v1:${this.stream}:${this.group}`
  }

  /** Remove only a delivered payload; an owed diagnosis must survive any outage or restart. */
  private async clearRefusalPayload(id: string): Promise<boolean> {
    try {
      await this.opts.redis.send('HDEL', [this.refusalPayloadKey, id])
      return true
    } catch {
      this.opts.log?.('oneshot_result_refusal_payload_cleanup_failed')
      return false
    }
  }

  /**
   * Comment and ACK one result.
   *
   * A KNOWN non-terminal notice (`retried`) is commented as an update and never settles the run.
   * It also dedupes on `<job id>#<status>` rather than the bare job id, because the queue publishes
   * that notice under the SAME id as the eventual terminal event: sharing the dedupe slot is what
   * froze a ticket at "retried" and silently dropped the real outcome.
   *
   * @param event A parsed result entry.
   * @returns What happened, so a caller (and the tests) can assert on dedupe and routing.
   */
  async handle(event: OneshotResultEvent): Promise<OneshotResultsOutcome> {
    if (event.requester !== ONESHOT_REQUESTER) {
      return this.ignoreForeignResult(event, 'unmatched_requester')
    }
    if (this.opts.carrierResults && this.opts.isCarrierKey?.(event.idempotency_key)) {
      const job=/^[A-Za-z0-9._-]{1,200}$/.test(event.id)?event.id:'invalid'
      if (!oneshotIntakeEntryId(event.intake_entry_id)) {
        this.opts.log?.(`oneshot_carrier_result_failed job=${job} error=oneshot_result_intake_identity_missing`)
        // The carrier handler transfers malformed inputs into durable terminal quarantine.
      }
      try {
        const result = await this.opts.carrierResults(event)
        const outcome=/^[a-z_]{1,64}$/.test(result.outcome)?result.outcome:'unknown'
        const detail=/^carrier_[a-z_]{1,100}$/.test(result.detail)?result.detail:'unknown'
        this.opts.log?.(`oneshot_carrier_result job=${job} outcome=${outcome} detail=${detail}`)
        if (!result.ack) return {action:'failed', id:event.id, error:'carrier_result_pending'}
        await this.ack(event.entryId)
        return {action:'ignored', id:event.id, reason:'carrier_handled'}
      } catch {
        // Callback errors can include credentials or native response bodies. Keep the diagnostic fixed.
        this.opts.log?.(`oneshot_carrier_result_failed job=${job} error=carrier_handler_unavailable`)
        return {action:'failed', id:event.id, error:'carrier_result_pending'}
      }
    }
    if (this.opts.reviewResults && this.opts.isReviewKey?.(event.idempotency_key)) {
      if (!oneshotIntakeEntryId(event.intake_entry_id)) return {action:'failed',id:event.id,error:'oneshot_result_intake_identity_missing'}
      return this.handleReview(event)
    }
    const taskId = oneshotTaskIdFromKey(event.idempotency_key)
    if (taskId == null) {
      return this.ignoreForeignResult(event, 'no_task')
    }
    const finalNotice = !isOneshotNonTerminalStatus(event.status)
    const dedupeId = finalNotice ? event.id : `${event.id}#${normalizeOneshotStatus(event.status)}`
    if (this.commented.has(dedupeId) || (await this.alreadyCommented(dedupeId))) {
      this.commented.add(dedupeId)
      if (finalNotice && !(await this.clearRefusalPayload(dedupeId))) {
        return { action: 'failed', id: event.id, error: 'oneshot_result_refusal_payload_cleanup_failed' }
      }
      await this.ack(event.entryId)
      return { action: 'ignored', id: event.id, reason: 'duplicate' }
    }
    // SHA-256, the domain prefix and tuple encoding are receipt protocol invariants.
    // Task and job/status identify delivery independently of stream re-publication or retention.
    const deliveryId = createHash('sha256')
      .update(`oneshot-result:${JSON.stringify([taskId, dedupeId])}`).digest('hex')
    const commentAgent = this.opts.commentAgent ?? ONESHOT_REQUESTER
    const intakeEntryId = oneshotIntakeEntryId(event.intake_entry_id)
    if (finalNotice && this.opts.requireIntakeIdentity && !intakeEntryId) {
      this.opts.log?.(`oneshot_result_intake_identity_missing job=${event.id}`)
      return {action:'failed',id:event.id,error:'oneshot_result_intake_identity_missing'}
    }
    // A terminal result has arrived, so the "nobody ever answered" timer is obsolete. Clear it
    // first: if reconciliation, settlement or delivery fails, the entry stays pending and is
    // retried, and the watchdog must not fire behind it claiming nothing came back. The answer
    // is scoped to the generation it can prove it answers, so replaying an old result cannot
    // disarm a build that started after it.
    if (finalNotice && this.opts.clearAwait) {
      try {
        await this.opts.clearAwait({ taskId, answeredEntryId: event.entryId ?? null,
          ...(intakeEntryId ? {answeredIntakeEntryId:intakeEntryId} : {}) })
      } catch (error) {
        this.opts.log?.(`oneshot_result_await_clear_failed:${error instanceof Error ? error.message : 'unknown'}`)
      }
    }
    if (this.opts.hasCommentReceipt) {
      let delivered: boolean
      try {
        delivered = await this.opts.hasCommentReceipt(taskId, commentAgent, deliveryId)
      } catch {
        // Neither an outage nor an incomplete history is evidence that a POST never committed.
        this.opts.log?.('oneshot_result_comment_reconcile_failed')
        return { action: 'failed', id: event.id, error: 'oneshot_result_comment_reconcile_failed' }
      }
      if (delivered) {
        this.commented.add(dedupeId)
        await this.recordCommented(dedupeId)
        if (finalNotice && !(await this.clearRefusalPayload(dedupeId))) {
          return { action: 'failed', id: event.id, error: 'oneshot_result_refusal_payload_cleanup_failed' }
        }
        await this.ack(event.entryId)
        return { action: 'ignored', id: event.id, reason: 'duplicate' }
      }
    }
    let pendingContent: string | null = null
    if (finalNotice) {
      try {
        const stored = await this.opts.redis.send('HGET', [this.refusalPayloadKey, dedupeId])
        pendingContent = stored == null ? null : String(stored)
      } catch {
        // An unavailable outbox is not proof that settlement has never refused this result.
        // Leave it pending rather than overwrite a diagnosis or touch a replacement run.
        this.opts.log?.('oneshot_result_refusal_payload_read_failed')
        return { action: 'failed', id: event.id, error: 'oneshot_result_refusal_payload_read_failed' }
      }
    }
    // Settle the run BEFORE preparing its comment, unless a stored refusal already records that
    // decision. Settlement and delivery are idempotent per result id, and the entry is
    // only ACKed once both landed, so a failure at either step redelivers the whole thing instead
    // of leaving a commented ticket attached to a run that is still `spawning`. A non-terminal
    // notice never settles: the build is still running and its run must stay live.
    let settlementError: string | undefined
    if (pendingContent === null && finalNotice && this.opts.settleRun) {
      let settlement: void | OneshotSettleRefusal
      try {
        settlement = await this.opts.settleRun({
          taskId,
          jobId: event.id,
          resultStatus: event.status,
          entryId: event.entryId ?? null,
          ...(intakeEntryId ? {intakeEntryId} : {}),
          ...oneshotRunSettlement(event),
          ...oneshotEffectiveExecution(event),
        })
      } catch (error) {
        const message = error instanceof Error ? error.message : 'unknown'
        if (!isOneshotSettleNonRetryable(error)) {
          // A failure this loop can retry (transport, 5xx, a fence that may heal): the entry
          // stays pending and run()'s periodic sweep re-drives the whole step.
          this.opts.log?.(`oneshot_result_run_settle_failed:${message}`)
          return { action: 'failed', id: event.id, error: 'oneshot_run_settle_failed' }
        }
        // #12024 r12: a retry can never heal this — a state-machine 422, or a run row this
        // process can neither fence nor recover. Retrying it was the #12100 outage: the entry
        // re-failed on every sweep and the ticket's result comment, gated behind the settle,
        // never posted. Log it loudly and fall through so the comment below still lands: the
        // comment plus the ACK are the outcome channel, the dedupe marker keeps it at exactly
        // once across redeliveries. Include the refused settlement in that same comment so the
        // operator can diagnose the run row from the ticket without access to container logs.
        settlementError = await oneshotSettlementErrorText(error, this.opts.runtimeConfig ?? null)
        this.opts.log?.(`oneshot_result_run_settle_unrecoverable task=${taskId} job=${event.id} error=${settlementError}`)
      }
      if (settlement && settlement.refused) {
        // The dispatcher holds a run whose intake reached the bus AFTER this result was published,
        // so this result can never answer it — not on this delivery, not on a retry. Settling would
        // overwrite the live build's run row and commenting would tell the ticket the outcome of a
        // build it has already replaced. Drop it durably: the marker is what stops a later PEL
        // reclaim from re-opening the same wrong comment after a restart.
        this.opts.log?.(`oneshot_result_settle_refused:${settlement.reason}`)
        this.commented.add(dedupeId)
        await this.recordCommented(dedupeId)
        await this.ack(event.entryId)
        return { action: 'ignored', id: event.id, reason: 'stale_generation' }
      }
    }
    const content = pendingContent ?? oneshotResultComment(event, { finalNotice })
    const deliveryContent = settlementError !== undefined
      ? `${content}\n\nAgent-run settlement failed: \`${settlementError}\`.\nThe build result above was received, but the run row could not be settled. Operator action: inspect the ticket's agent run and repair its state or claim before retrying.`
      : content
    if (settlementError !== undefined) {
      try {
        // Persist only the sanitized payload BEFORE delivery. No expiry: a failed POST still
        // owes this exact diagnosis even after the run is repaired, retired or replaced.
        // Recovery replays it without settlement; delivery/duplicate reconciliation removes it.
        await this.opts.redis.send('HSET', [this.refusalPayloadKey, dedupeId, deliveryContent])
      } catch {
        this.opts.log?.('oneshot_result_refusal_payload_write_failed')
        return { action: 'failed', id: event.id, error: 'oneshot_result_refusal_payload_write_failed' }
      }
    }
    try {
      await this.opts.postComment(taskId, commentAgent, deliveryContent, deliveryId, `oneshot-result:${dedupeId}`)
    } catch (error) {
      // No ACK: the entry stays pending and run()'s periodic pending sweep re-reads it, so the
      // comment is retried within this process once the taskboard heals. The comment API is the
      // only gate between the result and the ticket.
      this.opts.log?.(`oneshot_result_comment_failed:${error instanceof Error ? error.message : 'unknown'}`)
      return { action: 'failed', id: event.id, error: 'oneshot_result_comment_failed' }
    }
    // The delegated publication producer: the comment landing is the verified
    // publication this dispatcher can attest, so the durable owner binding of the PR is driven
    // from here — after settlement and delivery, before the ACK. A failure never fails the
    // result: the producer writes its own durable blockers, and a redelivery re-runs it.
    if (finalNotice && this.opts.verdictBinding) {
      try {
        const outcome = await this.opts.verdictBinding({ taskId, prUrl: event.pr, intakeEntryId, jobId: event.id })
        this.opts.log?.(`oneshot_result_verdict_binding task=${taskId} job=${event.id} outcome=${typeof outcome === 'string' ? outcome : 'unknown'}`)
      } catch {
        this.opts.log?.(`oneshot_result_verdict_binding_failed task=${taskId} job=${event.id}`)
      }
    }
    this.commented.add(dedupeId)
    await this.recordCommented(dedupeId)
    if ((pendingContent !== null || settlementError !== undefined)
      && !(await this.clearRefusalPayload(dedupeId))) {
      // Keep the PEL entry as the cleanup retry trigger. The cache and durable taskboard receipt
      // prevent another POST while a replacement process removes the delivered payload.
      return { action: 'failed', id: event.id, error: 'oneshot_result_refusal_payload_cleanup_failed' }
    }
    await this.ack(event.entryId)
    return { action: 'commented', id: event.id, taskId, finalNotice }
  }

  /** Preserve an immutable classification receipt before releasing a foreign PEL entry. */
  private async ignoreForeignResult(event: OneshotResultEvent,
    reason: 'unmatched_requester' | 'no_task'): Promise<OneshotResultsOutcome> {
    if (!event.entryId || !/^\d+-\d+$/.test(event.entryId)) {
      return { action: 'failed', id: event.id, error: 'oneshot_result_audit_entry_invalid' }
    }
    const key = `oneshot:results:ignored:v1:${this.group}`
    const receipt = JSON.stringify({ schema: 'oneshot.result-ignored.v1', entry_id: event.entryId,
      reason, requester_present: !!event.requester, task_key_present: !!event.idempotency_key })
    try {
      const nowMs = this.clock()
      // Prune by each receipt's score even while continuous traffic renews the key TTL.
      // Prune before NX so a newly repeated old entry still has a receipt at ACK time.
      await this.opts.redis.send('ZREMRANGEBYSCORE', [key, '-inf', nowMs - this.commentedTtlSec * 1000])
      await this.opts.redis.send('ZADD', [key, 'NX', nowMs, receipt])
      await this.opts.redis.send('EXPIRE', [key, this.commentedTtlSec])
    } catch {
      this.opts.log?.(`oneshot_result_audit_failed entry=${event.entryId}`)
      return { action: 'failed', id: event.id, error: 'oneshot_result_audit_failed' }
    }
    await this.ack(event.entryId)
    this.opts.log?.(`oneshot_result_ignored entry=${event.entryId} reason=${reason}`)
    return { action: 'ignored', id: event.id, reason }
  }

  progress(): { acknowledged: number; last_acknowledged_at: number | null } {
    return { acknowledged: this.acknowledged, last_acknowledged_at: this.lastAcknowledgedAt }
  }

  /** A review result (13283). A handler failure keeps the entry pending for the sweep retry. */
  private async handleReview(event: OneshotResultEvent): Promise<OneshotResultsOutcome> {
    let handled: { ack: boolean; outcome: string; detail: string }
    try { handled = await this.opts.reviewResults!(event) }
    catch (error) {
      this.opts.log?.(`oneshot_review_result_failed job=${event.id} error=${error instanceof Error ? error.message.split('\n')[0] : 'unknown'}`)
      return { action: 'failed', id: event.id, error: 'oneshot_review_result_failed' }
    }
    this.opts.log?.(`oneshot_review_result job=${event.id} outcome=${handled.outcome} detail=${handled.detail}`)
    if (!handled.ack) return { action: 'failed', id: event.id, error: `oneshot_review_${handled.detail}` }
    await this.ack(event.entryId)
    return { action: 'ignored', id: event.id, reason: 'review_handled' }
  }

  /** Read this consumer's delivered-but-unacked entries, for use right after a restart. */
  async recoverPending(): Promise<OneshotResultsOutcome[]> {
    return this.pollOnce('0')
  }

  /**
   * Claim back the group's pending entries that have sat idle longer than `minIdleMs`.
   *
   * This is the only thing that can rescue an entry delivered to a consumer that then died: the
   * entry is not "unacked new work", it belongs to another consumer's PEL, and `XREADGROUP '>'`
   * will never hand it out again. The commented-id set absorbs the reclaim inside this process,
   * and the taskboard comment is deduped by result id across processes.
   *
   * @param minIdleMs Idle threshold; defaults to {@link ONESHOT_RESULTS_RECLAIM_MIN_IDLE_MS_DEFAULT}.
   * @returns One outcome per reclaimed entry, in stream order.
   */
  async reclaimStale(minIdleMs?: number): Promise<OneshotResultsOutcome[]> {
    const minIdle = Math.max(0, minIdleMs ?? this.opts.reclaimMinIdleMs ?? ONESHOT_RESULTS_RECLAIM_MIN_IDLE_MS_DEFAULT)
    const count = this.opts.count ?? ONESHOT_RESULTS_COUNT_DEFAULT
    const outcomes: OneshotResultsOutcome[] = []
    let cursor = '0'
    for (let round = 0; round < ONESHOT_RESULTS_RECLAIM_MAX_ROUNDS; round += 1) {
      let reply: unknown
      try {
        reply = await this.opts.redis.send('XAUTOCLAIM', [
          this.stream, this.group, this.consumerName, minIdle, cursor, 'COUNT', count,
        ])
      } catch (error) {
        const message = error instanceof Error ? error.message : String(error)
        // A missing group is repaired by the caller's re-create path, not by retrying here.
        if (/NOGROUP/i.test(message)) this.groupLost = true
        else this.opts.log?.(`oneshot_results_reclaim_failed:${message.split('\n')[0]}`)
        return outcomes
      }
      const claimed = parseOneshotAutoClaimReply(reply)
      for (const event of claimed.events) outcomes.push(await this.handle(event))
      // `deleted` ids were dropped from the PEL by the server itself (the entry is gone from the
      // stream); there is nothing left to comment and nothing left to ack.
      if (claimed.cursor === '0' || claimed.cursor === '0-0') return outcomes
      cursor = claimed.cursor
    }
    this.opts.log?.('oneshot_results_reclaim_cursor_unresolved')
    return outcomes
  }

  /**
   * Long-running read loop. Returns when `stop()` is called.
   *
   * Startup order is the recovery contract: make sure the group exists, take over what the group
   * still owes to consumers that are gone, then read what THIS consumer was delivered and never
   * acked. A NOGROUP reply at any later point re-runs the same three steps under the backoff,
   * because a flushed stream or a queue-side migration otherwise stops every result comment
   * forever with nothing but one log line.
   *
   * On top of that the loop sweeps its own PEL (and the group's stale entries) on a fixed
   * interval, because a failed comment does not fail the read: the read path can be green while
   * the taskboard is down, and without the sweep a restart would be the only retry.
   */
  async run(): Promise<void> {
    const sweepMs = Math.max(0, this.opts.sweepMs ?? ONESHOT_RESULTS_SWEEP_MS_DEFAULT)
    await this.regroup()
    await this.reclaimStale()
    await this.recoverPending()
    let lastSweep = Date.now()
    while (!this.stopped) {
      await this.pollOnce('>')
      if (!this.lastReadFailed && Date.now() - lastSweep >= sweepMs) {
        lastSweep = Date.now()
        await this.pollOnce('0')
        await this.reclaimStale()
      }
      // A failing read returns an empty batch rather than throwing; back off so a dead Redis
      // cannot turn the loop into a hot retry.
      if (this.lastReadFailed) {
        await new Promise((resolve) => setTimeout(resolve, Math.max(this.opts.pollMs ?? ONESHOT_RESULTS_POLL_MS_DEFAULT, 1_000)))
        if (this.groupLost) {
          this.groupLost = false
          await this.regroup()
          await this.reclaimStale()
          await this.recoverPending()
          lastSweep = Date.now()
        }
      }
    }
  }

  /** Re-create the consumer group without letting a transient Redis failure kill the loop. */
  private async regroup(): Promise<void> {
    try {
      await this.ensureGroup()
    } catch (error) {
      this.opts.log?.(`oneshot_results_group_create_failed:${error instanceof Error ? error.message : 'unknown'}`)
    }
  }

  private async ack(id: string): Promise<void> {
    try {
      const count = await this.opts.redis.send('XACK', [this.stream, this.group, id])
      if (Number(count) > 0) {
        this.acknowledged += Number(count)
        this.lastAcknowledgedAt = this.clock()
      }
    } catch (error) {
      this.opts.log?.(`oneshot_result_ack_failed:${error instanceof Error ? error.message : 'unknown'}`)
    }
  }
}
/** The queue's own hard timebox for one build, in ms (480 minutes). */
export const ONESHOT_QUEUE_TIMEBOX_MS = 480 * 60 * 1000
/** Slack added on top of the queue timebox before a build counts as never answered. */
export const ONESHOT_ANSWER_TIMEOUT_MARGIN_MS = 30 * 60 * 1000
/** Default bound on "dispatched but never answered": timebox + margin (510 minutes, 8.5 hours). */
export const ONESHOT_ANSWER_TIMEOUT_MS_DEFAULT = ONESHOT_QUEUE_TIMEBOX_MS + ONESHOT_ANSWER_TIMEOUT_MARGIN_MS
/** How often the watchdog scans for expired awaits, in ms. */
export const ONESHOT_AWAIT_SWEEP_MS_DEFAULT = 60_000
/** Entries examined per sweep, so a huge backlog cannot stall one pass. */
const ONESHOT_AWAIT_SCAN_LIMIT = 50
/** Pages of that limit a generation lookup may walk before it gives up and says so. */
const ONESHOT_AWAIT_MEMBER_PAGES_MAX = 20

/**
 * Clamp the "await a result" bound so it can never fire while a build is legitimately running.
 *
 * A value below the queue's own 480 minute timebox would report a live build as never answered and
 * comment a false failure on the ticket, so anything below it (or unparseable) falls back to the
 * generous default instead of being honoured.
 *
 * @param value Raw `TASKBOARD_DISPATCH_ONESHOT_ANSWER_TIMEOUT_MS` value, in ms.
 * @param fallback Default used when unset or refused.
 * @returns The timeout to use, always at least {@link ONESHOT_QUEUE_TIMEBOX_MS}.
 */
export function oneshotAnswerTimeoutMs(
  value: string | undefined,
  fallback: number = ONESHOT_ANSWER_TIMEOUT_MS_DEFAULT,
): number {
  const raw = value?.trim()
  if (!raw) return fallback
  const parsed = Number(raw)
  if (!Number.isSafeInteger(parsed) || parsed < ONESHOT_QUEUE_TIMEBOX_MS) return fallback
  return parsed
}

/** One expired await, as handed to the operator hook. */
export type OneshotAwaitTimeoutInput = {
  taskId: number
  /** The intake entry id this await was armed for; null for a bare, pre-generation member. */
  intakeEntryId: string | null
  /** The await deadline that just passed, in epoch ms. */
  deadlineAt: number
  /** How long the ticket has been waiting since it was dispatched. */
  waitedMs: number
}

export type OneshotAwaitWatchdogOptions = {
  redis: OneshotRedis
  group?: string
  key?: string
  answerTimeoutMs?: number
  sweepMs?: number
  env?: Record<string, string | undefined>
  now?: () => number
  /** Retry the durable comment outbox even when no expired await or active run remains. */
  beforeSweep?: () => Promise<void>
  /**
   * Called once per expired await, BEFORE its entry is removed, so a failure keeps the timer armed.
   * The implementation owns what the ticket is told and how the run is marked.
   */
  onTimeout(input: OneshotAwaitTimeoutInput): Promise<void>
  log?: (message: string) => void
}

/**
 * Bounds "dispatched but never answered".
 *
 * The queue's outbox only pays debts it recorded. If the queue dispatcher is down, or its results
 * publish never happens, the taskboard side holds a ticket In Progress with a run on `spawning`
 * and nothing scheduled to ever change that. This watchdog is the taskboard's own bound on that
 * wait: every intake is registered with a deadline, and any deadline that passes without a result
 * comments the ticket and settles the run.
 *
 * The awaiting set lives in Redis (a sorted set scored by deadline), not in process memory, because
 * the outage this exists for is precisely the one in which the dispatcher is not running when the
 * answer should have arrived. A restart re-adopts the same deadlines instead of losing them.
 */
export class OneshotAwaitWatchdog {
  private key: string
  private answerTimeoutMs: number
  private sweepMs: number
  private now: () => number
  private stopped = false

  constructor(private opts: OneshotAwaitWatchdogOptions) {
    const group = opts.group ?? ONESHOT_RESULTS_GROUP
    this.key = opts.key ?? oneshotAwaitKey(group)
    this.answerTimeoutMs = oneshotAnswerTimeoutMs(
      opts.answerTimeoutMs != null
        ? String(opts.answerTimeoutMs)
        : opts.env?.TASKBOARD_DISPATCH_ONESHOT_ANSWER_TIMEOUT_MS,
    )
    this.sweepMs = opts.sweepMs ?? ONESHOT_AWAIT_SWEEP_MS_DEFAULT
    this.now = opts.now ?? Date.now
  }

  /** The bound this watchdog applies, in ms. */
  get timeoutMs(): number {
    return this.answerTimeoutMs
  }

  /**
   * Register one dispatched ticket as awaiting its result.
   *
   * The write is `ZADD NX`, which is what makes the deadline the bound of the EPISODE rather than of
   * the last event: a redelivered or repeated In-Progress event for a build that was never
   * re-queued must not push "dispatched but never answered" forward by another 510 minutes. Plain
   * ZADD let any caller with an event id defer the watchdog indefinitely, which is the exact
   * In-Progress-forever-with-spawning outage this class exists to close. NX (not GT) because the
   * dev bus is Redis 6.0.x; terminal and await-timeout ZREM the member, so the next real episode
   * arms a fresh deadline anyway.
   *
   * @param input.taskId Ticket id.
   * @param input.intakeEntryId The intake stream id of the build this dispatch pushed (or, for a
   *   duplicate, the id of the build still outstanding). This is the generation the await is armed
   *   for, and the only thing that lets a later result tell its own build from a newer one.
   * @param input.dispatchedAt Dispatch time; defaults to now. The deadline is that plus the bound.
   * @param input.newBuild True only when this dispatch actually pushed a new intake. That is the
   *   one thing allowed to move an existing deadline: the ticket has a new build to wait for, and
   *   holding the previous episode's deadline would call a legitimately running build dead. It
   *   also retires the previous generation's await, because a new intake is only pushed once the
   *   old build is resolved.
   */
  async track(input: {
    taskId: number
    intakeEntryId?: string | null
    dispatchedAt?: number
    newBuild?: boolean
  }): Promise<void> {
    const dispatchedAt = input.dispatchedAt ?? this.now()
    const member = oneshotAwaitMember(input.taskId, input.intakeEntryId)
    if (input.newBuild) {
      // The previous generation of this ticket is over — the intake ledger only lets a new build be
      // pushed after a terminal result or an await timeout released the ticket — so its await is
      // obsolete. Retire it here rather than leaving a superseded deadline on the bus to fire later.
      await this.clearOtherGenerations(input.taskId, member)
    }
    await this.opts.redis.send('ZADD', [
      this.key,
      ...(input.newBuild ? [] : ['NX']),
      dispatchedAt + this.answerTimeoutMs,
      member,
    ])
  }

  /**
   * Cancel one dispatch generation's await.
   *
   * @param taskId Ticket id.
   * @param intakeEntryId The generation to cancel; empty cancels the bare ticket member.
   * @returns True when an await entry was actually removed.
   */
  async clear(taskId: number, intakeEntryId?: string | null): Promise<boolean> {
    const removed = await this.opts.redis.send('ZREM', [this.key, oneshotAwaitMember(taskId, intakeEntryId)])
    return Number(removed) > 0
  }

  /**
   * The dispatch generations this ticket still has armed in the await set.
   *
   * An armed member means "this dispatcher is still waiting for this ticket's build". A release of
   * the intake ledger underneath a live await is what lets a third intake reach a build that is
   * already running, so the callers that cannot name their own generation ask here instead. A
   * member written without a generation (a pre-generation or hand-written row) reports `null`,
   * which means a build is awaited and its generation cannot be named — the conservative answer.
   *
   * @param taskId Ticket id to inspect.
   * @returns One entry per armed member: its intake entry id, or null when it carries none.
   */
  async awaitingGenerations(taskId: number): Promise<Array<string | null>> {
    return (await this.ticketMembers(taskId)).map(
      (member) => parseOneshotAwaitMember(member)?.intakeEntryId ?? null,
    )
  }

  /**
   * Clear only the await that a terminal result can actually answer.
   *
   * A result answers the generation whose intake reached the bus BEFORE the result was published.
   * Both ids are Redis stream ids from the same server, so that ordering is real and needs no
   * clock of our own. A member armed after the result was published belongs to a build that started
   * later — typically the re-move that followed a first comment failure — and clearing it would
   * leave that live build with no bound at all, which is the exact In-Progress-forever class this
   * watchdog exists to close. When the order cannot be established (an id that is not a stream id)
   * nothing is cleared: a missing bound is recoverable by the timeout path, a stolen one is not.
   *
   * @param taskId Ticket id the result is for.
   * @param answeredEntryId The result entry's own stream id.
   * @returns How many await members were removed.
   */
  async clearAnswered(taskId: number, answeredEntryId?: string | null): Promise<number> {
    const members = await this.ticketMembers(taskId)
    let removed = 0
    for (const member of members) {
      const parsed = parseOneshotAwaitMember(member)
      if (parsed == null) continue
      // A member with no generation predates this scheme; any terminal result for its ticket
      // answers it, which is the behaviour it was written under.
      if (parsed.intakeEntryId != null) {
        const order = compareOneshotStreamIds(parsed.intakeEntryId, answeredEntryId)
        if (order == null) {
          this.opts.log?.('oneshot_await_answer_unorderable:intake and result ids are not stream ids; the await stays armed')
          continue
        }
        if (order > 0) continue
      }
      try {
        if (Number(await this.opts.redis.send('ZREM', [this.key, member])) > 0) removed += 1
      } catch (error) {
        this.opts.log?.(`oneshot_await_answer_clear_failed:${error instanceof Error ? error.message : 'unknown'}`)
      }
    }
    return removed
  }

  async clearExactAnswered(taskId: number, intakeEntryId: string): Promise<number> {
    if (!oneshotIntakeEntryId(intakeEntryId)) throw new Error('oneshot_answer_intake_identity_invalid')
    let removed = 0
    for (const member of await this.ticketMembers(taskId)) {
      if (parseOneshotAwaitMember(member)?.intakeEntryId !== intakeEntryId) continue
      removed += Number(await this.opts.redis.send('ZREM',[this.key,member])) > 0 ? 1 : 0
    }
    return removed
  }

  /**
   * Every member of this ticket's generation set.
   *
   * Paged rather than read in one shot: the await set is ordered by deadline, so a single bounded
   * read would see the soonest-due tickets and could miss this one entirely, which would leave a
   * answered await armed to fire a false "never reported back". The set holds one member per
   * unresolved ticket, so the pages are few; the cap only stops a pathological key from turning
   * one result into an unbounded scan, and a cap that is ever hit is logged rather than silent.
   */
  private async ticketMembers(taskId: number): Promise<string[]> {
    const found: string[] = []
    for (let page = 0; page < ONESHOT_AWAIT_MEMBER_PAGES_MAX; page += 1) {
      let rows: unknown
      try {
        rows = await this.opts.redis.send('ZRANGEBYSCORE', [
          this.key, '-inf', '+inf', 'LIMIT', String(page * ONESHOT_AWAIT_SCAN_LIMIT), String(ONESHOT_AWAIT_SCAN_LIMIT),
        ])
      } catch (error) {
        this.opts.log?.(`oneshot_await_member_scan_failed:${error instanceof Error ? error.message : 'unknown'}`)
        return found
      }
      const flat = Array.isArray(rows) ? rows.map((value) => String(value)) : []
      for (const member of flat) {
        if (parseOneshotAwaitMember(member)?.taskId === taskId) found.push(member)
      }
      if (flat.length < ONESHOT_AWAIT_SCAN_LIMIT) return found
    }
    this.opts.log?.(`oneshot_await_member_scan_truncated:pages=${ONESHOT_AWAIT_MEMBER_PAGES_MAX}`)
    return found
  }

  /** Drop every generation of one ticket except the one just armed. Never fatal to the dispatch. */
  private async clearOtherGenerations(taskId: number, keep: string): Promise<void> {
    for (const member of await this.ticketMembers(taskId)) {
      if (member === keep) continue
      try {
        await this.opts.redis.send('ZREM', [this.key, member])
      } catch (error) {
        this.opts.log?.(`oneshot_await_supersede_failed:${error instanceof Error ? error.message : 'unknown'}`)
      }
    }
  }

  /** How many tickets are currently awaited (0 when the key is absent). */
  async pendingCount(): Promise<number> {
    return Number(await this.opts.redis.send('ZCARD', [this.key])) || 0
  }

  /**
   * Fire every await whose deadline has passed.
   *
   * A hook failure RE-ARMS the entry at one sweep interval rather than removing it: the commonest
   * cause is the taskboard being unreachable, and dropping the timer there is exactly the silent
   * In-Progress-forever case this class exists to close. The re-arm is `ZADD XX`, so it re-arms a
   * member that is still armed and never re-creates one the hook (or a concurrent terminal result)
   * removed.
   *
   * @returns The number of awaits fired and cleared.
   */
  async sweep(): Promise<number> {
    try {
      await this.opts.beforeSweep?.()
    } catch (error) {
      this.opts.log?.(`oneshot_notice_outbox_sweep_failed:${error instanceof Error ? error.message : 'unknown'}`)
    }
    const now = this.now()
    let rows: unknown
    try {
      rows = await this.opts.redis.send('ZRANGEBYSCORE', [
        this.key, '-inf', String(now), 'WITHSCORES', 'LIMIT', 0, ONESHOT_AWAIT_SCAN_LIMIT,
      ])
    } catch (error) {
      this.opts.log?.(`oneshot_await_scan_failed:${error instanceof Error ? error.message : 'unknown'}`)
      return 0
    }
    const flat = Array.isArray(rows) ? rows.map((value) => String(value)) : []
    let fired = 0
    for (let i = 0; i + 1 < flat.length; i += 2) {
      const member = flat[i]!
      const deadlineAt = Number(flat[i + 1]) || now
      const parsed = parseOneshotAwaitMember(member)
      if (parsed == null) {
        // A member this dispatcher did not write cannot ever be resolved; drop it so one bad row
        // cannot occupy the scan window forever and starve the rest.
        try {
          await this.opts.redis.send('ZREM', [this.key, member])
        } catch {
          /* the next sweep retries */
        }
        this.opts.log?.('oneshot_await_member_unparseable')
        continue
      }
      const dispatchedAt = Math.max(0, deadlineAt - this.answerTimeoutMs)
      try {
        await this.opts.onTimeout({
          taskId: parsed.taskId,
          intakeEntryId: parsed.intakeEntryId,
          deadlineAt,
          waitedMs: Math.max(0, now - dispatchedAt),
        })
      } catch (error) {
        // `XX`, not a plain ZADD: this is a RETRY of the arm that already existed, not a new
        // one. A plain ZADD creates the member when it is gone, so an await removed while the hook
        // was in flight — a concurrent re-move whose clearOtherGenerations() retired the
        // generation, or a terminal result whose clearAnswered() landed mid-hook — was resurrected
        // on the shared bus and fired again one sweep later, re-running the whole timeout
        // side-effect chain against a ticket that has moved on. XX updates only a member that is
        // still present, so a removal during the hook is final.
        try {
          await this.opts.redis.send('ZADD', [this.key, 'XX', now + this.sweepMs, member])
        } catch {
          /* the next sweep retries the re-arm too */
        }
        this.opts.log?.(`oneshot_await_hook_failed:${error instanceof Error ? error.message : 'unknown'}`)
        continue
      }
      try {
        await this.opts.redis.send('ZREM', [this.key, member])
      } catch (error) {
        this.opts.log?.(`oneshot_await_clear_failed:${error instanceof Error ? error.message : 'unknown'}`)
        continue
      }
      fired += 1
    }
    return fired
  }

  /** Stop the loop after the current pass. */
  stop(): void {
    this.stopped = true
  }

  /** Long-running sweep loop; returns when {@link stop} is called. */
  async run(): Promise<void> {
    while (!this.stopped) {
      await this.sweep()
      if (this.stopped) return
      await new Promise((resolve) => setTimeout(resolve, this.sweepMs))
    }
  }
}

/**
 * Remembers which await-timeout notices have already been posted to a ticket.
 *
 * The watchdog re-arms an expired member when settlement fails transiently, because dropping the
 * timer there is the silent In-Progress-forever case. Notice delivery retries independently from
 * its durable outbox, including during diagnostic configuration outages. Redis cursor scans
 * keep delivery independent of build awaits and of a later redispatch. Each retry must re-attempt
 * only the write that failed: without this marker a
 * run-row update that is refused every sweep (unfenced ref, unrecoverable claim) posts the same
 * comment once per sweep indefinitely. Marking the notice before the update is retried turns the
 * second and later sweeps into a silent update retry plus one log line.
 *
 * The marker lives in Redis rather than process memory, because the update can keep failing across
 * a dispatcher restart and the comment must not come back once per sweep there either.
 *
 * It is a **sorted set scored by notice time**, the same shape as the commented-result marker, and
 * for the same reason: the first version was `SADD` plus one whole-key `EXPIRE` refreshed on every
 * write, and Redis expires KEYS, not members. One notice inside the window therefore refreshed the
 * whole ledger, so nothing was ever dropped and the key grew one member per ticket for the life of
 * the shared dev bus. Two ledgers in one module carrying contradictory bound semantics is also the
 * inconsistent-pattern trap that produced this bug class twice already.
 *
 * The scope is the build episode, not the ticket: {@link clearNotice} releases a ticket when a new
 * build is armed, so "post it once" means once per build that dies without answering - never once
 * per ticket forever.
 */
// These scripts encode the outbox's atomic protocol, not operational defaults. Pending
// payloads have no TTL: a failed ticket write stays owed until its delivery succeeds.
const PREPARE_TIMEOUT_NOTICE = `
if redis.call('EXISTS', KEYS[3]) == 1 then return 0 end
redis.call('HSET', KEYS[1], ARGV[1], ARGV[2])
redis.call('ZADD', KEYS[2], 'NX', ARGV[3], ARGV[1])
return 1
`
const COMPLETE_TIMEOUT_NOTICE = `
redis.call('SET', KEYS[3], 'delivered', 'EX', ARGV[2])
if ARGV[3] == 'refusal' then redis.call('SET', KEYS[4], 'delivered', 'EX', ARGV[2]) end
redis.call('HDEL', KEYS[1], ARGV[1])
redis.call('ZREM', KEYS[2], ARGV[1])
return 1
`
// Compare-and-remove is an outbox protocol invariant: a concurrent payload repair
// must not be erased, and removing corruption must never create a delivery receipt.
const DISCARD_TIMEOUT_NOTICE_PAYLOAD = `
if redis.call('HGET', KEYS[1], ARGV[1]) ~= ARGV[2] then return 0 end
redis.call('HDEL', KEYS[1], ARGV[1])
redis.call('ZREM', KEYS[2], ARGV[1])
return 1
`
// Absence must be checked atomically with removal: prepareNotice can repair an
// orphan after the reader's HGET. This protocol never creates a delivery receipt.
const DISCARD_TIMEOUT_NOTICE_ORPHAN = `
if redis.call('HEXISTS', KEYS[1], ARGV[1]) == 1 then return 0 end
redis.call('ZREM', KEYS[2], ARGV[1])
return 1
`
export type OneshotTimeoutNoticeKind = 'timeout' | 'settlement-refusal'
/** Receivers must reconcile this stable receipt against durable ticket comments on every retry. */
export type OneshotNoticePoster = (taskId: number, agent: string, content: string, deliveryId: string) => Promise<void>

export class OneshotTimeoutNoticeLedger {
  // Redis SCAN's initial/end cursor is a protocol invariant, not a configured batch size.
  private scanCursor = '0'
  private key: string
  private ttlSec: number
  private now: () => number

  constructor(private opts: {
    redis: OneshotRedis
    group?: string
    key?: string
    ttlSec: number
    now?: () => number
    log?: (message: string) => void
    runtimeConfig?: OneshotRuntimeConfig | null
  }) {
    this.key = opts.key ?? oneshotTimeoutNoticeKey(opts.group ?? ONESHOT_RESULTS_GROUP)
    this.ttlSec = oneshotTtlSec(String(opts.ttlSec), ONESHOT_COMMENTED_TTL_SEC_DEFAULT)
    this.now = opts.now ?? Date.now
  }

  /** Persist a generation's notice before the run can disappear from the active lookup. */
  async prepareNotice(taskId: number, intakeId: string | null | undefined, content: string,
    kind: OneshotTimeoutNoticeKind = 'timeout', settlementRefusal = false): Promise<void> {
    const member = this.noticeMember(taskId, intakeId, kind)
    await this.opts.redis.send('EVAL', [PREPARE_TIMEOUT_NOTICE, 3,
      this.payloadKey, this.outboxKey, this.deliveredKey(member), member,
      JSON.stringify({ content, settlementRefusal }), this.now()])
  }

  /** Read a prepared notice after a comment failure or a dispatcher restart. */
  async pendingNotice(taskId: number, intakeId: string | null | undefined): Promise<string | null> {
    const payload = await this.readNoticePayload(this.noticeMember(taskId, intakeId, 'timeout'))
    return payload?.content ?? null
  }

  /** An owed permanent refusal needs only delivery; never retry the refused run update. */
  async pendingSettlementRefusalKind(taskId: number,
    intakeId: string | null | undefined): Promise<OneshotTimeoutNoticeKind | null> {
    const refusal = await this.readNoticePayload(this.noticeMember(taskId, intakeId, 'settlement-refusal'))
    if (refusal != null) return 'settlement-refusal'
    const timeout = await this.readNoticePayload(this.noticeMember(taskId, intakeId, 'timeout'))
    return timeout?.settlementRefusal ? 'timeout' : null
  }

  private get payloadKey(): string { return `${this.key}:outbox:payloads` }
  private get outboxKey(): string { return `${this.key}:outbox:pending` }
  private deliveredKey(member: string): string { return `${this.key}:delivered:${member}` }
  private noticeMember(taskId: number, intakeId: string | null | undefined, kind: OneshotTimeoutNoticeKind): string {
    return JSON.stringify([taskId, intakeId ?? null, kind])
  }

  /** Accept only the canonical generation/kind tuple written by prepareNotice. */
  private parseNoticeMember(member: string): [number, string | null, OneshotTimeoutNoticeKind] | null {
    try {
      const value: unknown = JSON.parse(member)
      // Tuple arity and field types are wire invariants, not operational limits.
      if (!Array.isArray(value) || value.length !== 3) return null
      const [taskId, intakeId, kind] = value
      if (!Number.isSafeInteger(taskId) || taskId <= 0
        || !(intakeId === null || typeof intakeId === 'string')
        || !(kind === 'timeout' || kind === 'settlement-refusal')) return null
      // Delivery uses the canonical tuple as its hash field and completion member.
      // A foreign spelling would otherwise remain pending after a successful delivery.
      return member === this.noticeMember(taskId, intakeId, kind) ? [taskId, intakeId, kind] : null
    } catch {
      return null
    }
  }

  /** Repair unreadable payloads so the watchdog can regenerate its notice and settle. */
  private async readNoticePayload(member: string): Promise<{ content: string; settlementRefusal: boolean } | null> {
    const content = await this.opts.redis.send('HGET', [this.payloadKey, member])
    if (content == null) {
      // Ordinary generation lookups have no pending member. Only reconcile an
      // orphan, which would otherwise occupy a bounded replay batch indefinitely.
      if (await this.opts.redis.send('ZSCORE', [this.outboxKey, member]) == null) return null
      const removed = await this.opts.redis.send('EVAL', [DISCARD_TIMEOUT_NOTICE_ORPHAN, 2,
        this.payloadKey, this.outboxKey, member])
      // Leave a concurrent repair owed and retry rather than overwrite its payload.
      if (Number(removed) !== 1) throw new Error('oneshot_notice_payload_changed')
      return null
    }
    let payload: unknown
    try {
      payload = JSON.parse(String(content))
    } catch {
      // Foreign writes can be non-JSON as well as valid JSON with the wrong shape.
    }
    if (payload != null && typeof payload === 'object' && !Array.isArray(payload)
      && 'content' in payload && typeof payload.content === 'string'
      && 'settlementRefusal' in payload && typeof payload.settlementRefusal === 'boolean') {
      return { content: payload.content, settlementRefusal: payload.settlementRefusal }
    }
    this.opts.log?.('oneshot_notice_payload_unparseable')
    const removed = await this.opts.redis.send('EVAL', [DISCARD_TIMEOUT_NOTICE_PAYLOAD, 2,
      this.payloadKey, this.outboxKey, member, String(content)])
    // A changed payload or failed repair must retry, rather than overwrite newly owed work.
    if (Number(removed) !== 1) throw new Error('oneshot_notice_payload_changed')
    return null
  }

  /** Stable wire receipt shared by delivery and durable taskboard reconciliation. */
  deliveryReceipt(taskId: number, intakeId: string | null | undefined,
    kind: OneshotTimeoutNoticeKind = 'timeout'): string {
    return createHash('sha256').update(`oneshot-notice:${this.noticeMember(taskId, intakeId, kind)}`).digest('hex')
  }

  /** Delivery is scoped to the intake generation and notice kind, never the active run. */
  async delivered(taskId: number, intakeId: string | null | undefined,
    kind: OneshotTimeoutNoticeKind = 'timeout'): Promise<boolean> {
    return await this.opts.redis.send('GET', [this.deliveredKey(this.noticeMember(taskId, intakeId, kind))]) != null
  }

  /** Deliver one known notice, committing its marker and retiring its payload atomically. */
  async deliverNotice(taskId: number, intakeId: string | null | undefined,
    postComment: OneshotNoticePoster,
    kind: OneshotTimeoutNoticeKind = 'timeout'): Promise<void> {
    const limits = await oneshotDiagnosticLimits(this.opts.runtimeConfig ?? null, this.opts.log)
    // Diagnostic budgets govern replay batches and free text, not delivery of an owed notice.
    // Keep the ledger's validated retention when the live projection is unavailable.
    const deliveryTtlSec = limits?.delivery_ttl_sec ?? this.ttlSec
    const member = this.noticeMember(taskId, intakeId, kind)
    const payload = await this.readNoticePayload(member)
    if (payload == null) return
    if (!await this.delivered(taskId, intakeId, kind)) {
      // Hash the canonical generation/kind tuple, so retries and replacement dispatchers
      // reconcile the same receipt even after a successful POST loses its Redis completion.
      const deliveryId = this.deliveryReceipt(taskId, intakeId, kind)
      try {
        await postComment(taskId, ONESHOT_REQUESTER, payload.content, deliveryId)
      } catch (error) {
        if (error instanceof Error && error.message === 'task_comment_delivery_receipt_truncated') {
          // Name a permanent delivery failure without logging the untrusted notice body.
          this.opts.log?.(`oneshot_notice_delivery_undeliverable:receipt_truncated task=${taskId} intake=${intakeId} kind=${kind}`)
        }
        throw error
      }
    }
    await this.opts.redis.send('EVAL', [COMPLETE_TIMEOUT_NOTICE, 4,
      this.payloadKey, this.outboxKey, this.deliveredKey(member),
      this.deliveredKey(this.noticeMember(taskId, intakeId, 'settlement-refusal')),
      member, deliveryTtlSec, payload.settlementRefusal ? 'refusal' : 'timeout'])
    if (kind === 'timeout') await this.markPosted(taskId)
  }

  /** Replay owed notices independently of build awaits, reading current live policy each sweep. */
  async retryPending(postComment: OneshotNoticePoster): Promise<void> {
    const limits = await oneshotDiagnosticLimits(this.opts.runtimeConfig ?? null, this.opts.log)
    let rows: unknown
    if (limits) {
      rows = await this.opts.redis.send('ZRANGEBYSCORE', [this.outboxKey, '-inf', this.now(), 'LIMIT', 0, limits.retry_batch_size])
    } else {
      // One incremental Redis protocol page per sweep, without inventing a fallback
      // operational batch limit. The server chooses page size; advance the cursor even
      // when delivery fails so unavailable tickets cannot starve other owed generations.
      // Pending members never expire, and ZSCAN resumes independently of build awaits.
      const scan = await this.opts.redis.send('ZSCAN', [this.outboxKey, this.scanCursor])
      if (!Array.isArray(scan) || !Array.isArray(scan[1])) throw new Error('oneshot_notice_scan_invalid')
      this.scanCursor = String(scan[0])
      rows = scan[1].filter((_value: unknown, index: number) => index % 2 === 0)
      this.opts.log?.('oneshot_notice_outbox_cursor_replay')
    }
    for (const row of Array.isArray(rows) ? rows : []) {
      const member = String(row)
      const parsed = this.parseNoticeMember(member)
      if (parsed == null) {
        this.opts.log?.('oneshot_notice_member_unparseable')
        try {
          await this.opts.redis.send('ZREM', [this.outboxKey, member])
        } catch {
          // Retry cleanup next sweep without blocking delivery for other tickets.
          this.opts.log?.('oneshot_notice_member_remove_failed')
        }
        continue
      }
      const [taskId, intakeId, kind] = parsed
      try {
        await this.deliverNotice(taskId, intakeId, postComment, kind)
      } catch {
        // Rotate failing deliveries behind older pending work; no failed notice is discarded.
        await this.opts.redis.send('ZADD', [this.outboxKey, 'XX', this.now(), String(member)])
        this.opts.log?.(`oneshot_notice_delivery_retry task=${taskId} intake=${intakeId} kind=${kind}`)
      }
    }
  }

  /** The TTL this ledger applies to its members and its key backstop, in seconds. */
  get ttlSeconds(): number {
    return this.ttlSec
  }

  /**
   * Has a timeout notice for this ticket already been posted, inside its own window?
   *
   * The member's score is its own deadline, so the answer turns on the notice time rather than on
   * whether some other ticket's notice happened to refresh the key. A Redis failure reads as "not
   * posted", which is the safe direction: the worst case is one extra comment, never a ticket that
   * is never told.
   *
   * @param taskId Ticket id.
   * @returns True when a previous sweep already commented this build episode's timeout.
   */
  async alreadyPosted(taskId: number): Promise<boolean> {
    try {
      const reply = await this.opts.redis.send('ZSCORE', [this.key, `${ONESHOT_IDEMPOTENCY_PREFIX}${taskId}`])
      if (reply === null || reply === undefined) return false
      const scoredAt = Number(String(reply))
      if (!Number.isFinite(scoredAt)) return false
      return this.now() - scoredAt < this.ttlSec * 1000
    } catch (error) {
      // A type clash is permanent, not transient: it stays WRONGTYPE until the stale key ages out,
      // and a generic per-sweep line scrolling past is how the disabled-notice-suppression outage
      // stayed invisible on a live bus. Same treatment the commented-result marker gets.
      if (isOneshotWrongTypeError(error)) {
        this.opts.log?.(`oneshot_timeout_notice_check_wrongtype:key=${this.key}`
          + ':marker is not a sorted set; duplicate timeout-notice suppression is DISABLED for this'
          + ' group until an operator deletes this key')
      } else {
        this.opts.log?.(`oneshot_timeout_notice_check_failed:${error instanceof Error ? error.message : 'unknown'}`)
      }
      return false
    }
  }

  /**
   * Record that this ticket has been told about its expired await, with its OWN deadline.
   *
   * Every write prunes the notices past the window and refreshes the key TTL as the idle backstop,
   * exactly like the commented-result marker. A failure is logged, not thrown: the comment already
   * landed, and losing the marker costs at most one repeat notice long after the bound has passed.
   *
   * @param taskId Ticket id whose notice was posted.
   */
  async markPosted(taskId: number): Promise<void> {
    const member = `${ONESHOT_IDEMPOTENCY_PREFIX}${taskId}`
    const nowMs = this.now()
    try {
      await this.opts.redis.send('ZADD', [this.key, nowMs, member])
    } catch (error) {
      // Loud, and naming the key: without the marker every later sweep re-posts the same notice, so
      // a silently unwritten marker is the duplicate-comment outage this ledger exists to prevent.
      if (isOneshotWrongTypeError(error)) {
        this.opts.log?.(`oneshot_timeout_notice_record_wrongtype:key=${this.key}`
          + ':marker is not a sorted set; no timeout-notice marker is being written for this group')
      } else {
        this.opts.log?.(`oneshot_timeout_notice_record_failed:${error instanceof Error ? error.message : 'unknown'}`)
      }
      return
    }
    try {
      await this.opts.redis.send('ZREMRANGEBYSCORE', [this.key, '-inf', nowMs - this.ttlSec * 1000])
    } catch (error) {
      this.opts.log?.(`oneshot_timeout_notice_prune_failed:${error instanceof Error ? error.message : 'unknown'}`)
    }
    try {
      await this.opts.redis.send('EXPIRE', [this.key, this.ttlSec])
    } catch (error) {
      this.opts.log?.(`oneshot_timeout_notice_expiry_failed:${error instanceof Error ? error.message : 'unknown'}`)
    }
  }

  /**
   * Release one ticket, because a NEW build has just been armed for it.
   *
   * Without this the notice marker is permanent for the ticket: the first timeout silences every
   * later episode, so a re-moved ticket whose build also dies produces a run row, a suppression log
   * line, and no comment at all. A duplicate intake is NOT a new episode and must not call this,
   * or the retry loop the marker exists to prevent comes straight back.
   *
   * @param taskId Ticket id whose previous episode's notice should be forgotten.
   * @returns True when a marker was actually removed. Never throws: a ledger that will not clear
   *   costs at worst one missing notice, not a lost dispatch.
   */
  async clearNotice(taskId: number): Promise<boolean> {
    try {
      const removed = await this.opts.redis.send('ZREM', [this.key, `${ONESHOT_IDEMPOTENCY_PREFIX}${taskId}`])
      return Number(removed) > 0
    } catch (error) {
      if (isOneshotWrongTypeError(error)) {
        this.opts.log?.(`oneshot_timeout_notice_clear_wrongtype:key=${this.key}`
          + ':marker is not a sorted set; the per-episode notice scope is DISABLED for this group'
          + ' until an operator deletes this key')
      } else {
        this.opts.log?.(`oneshot_timeout_notice_clear_failed:${error instanceof Error ? error.message : 'unknown'}`)
      }
      return false
    }
  }
}

/**
 * Render the ticket comment for a one-shot build that never reported back.
 *
 * @param input Ticket id, how long it has waited, and the intake id when the run row carries it.
 * @returns Sanitized markdown naming the outage class and the operator remedy.
 */
export function oneshotAwaitTimeoutComment(input: {
  taskId: number
  waitedMs: number
  intakeId?: string | null
  answerTimeoutMs?: number
}): string {
  const waitedMinutes = Math.max(1, Math.round(input.waitedMs / 60_000))
  const boundMinutes = Math.round((input.answerTimeoutMs ?? ONESHOT_ANSWER_TIMEOUT_MS_DEFAULT) / 60_000)
  return [
    '## One-shot build never reported back',
    '',
    `Ticket: #${input.taskId}`,
    ...(input.intakeId ? [`Intake id: \`${sanitizeTaskboardText(input.intakeId, 128)}\``] : []),
    `Waited: ${waitedMinutes} minutes (bound: ${boundMinutes} minutes).`,
    '',
    'No `oneshot:results` entry arrived for this ticket, so the queue never confirmed a build outcome.',
    'The agent run is recorded `failed` with class `oneshot_no_result` so the ticket is not left In',
    'Progress on a build nobody is waiting for, and this dispatcher releases its intake record for',
    'the ticket. Operator action: check the one-shot dispatcher and',
    `the \`${ONESHOT_RESULTS_STREAM}\` stream for job \`${ONESHOT_IDEMPOTENCY_PREFIX}${input.taskId}\`; to`,
    'rebuild, move the ticket back to Backlog and into In Progress — that pushes a fresh build.',
  ].join('\n')
}
