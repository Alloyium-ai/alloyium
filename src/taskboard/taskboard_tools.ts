import process from 'node:process'
import { confirmsDevelopmentFields, ticketDevelopmentFields, ticketDevelopmentProperties } from './taskboard_execution_preferences.ts'
import { bindDirectRequester, type RuntimeConfigResolver } from '../runtime/runtime_config_plane.ts'
import { readPrivateSecretFile } from '../launch/launcher_secret.ts'
import { epicReadLimitsSchema, type EpicReadLimits } from './taskboard_epic_runtime_config.ts'
import { AccessTokenIssuerTools } from '../access/access_token_issuer.ts'
import { canonicalReviewRole, reviewTokenForRole, reviewTokensFromEnv, taskboardV2TokenFromEnv } from './taskboard_review_tokens.ts'

type ToolResult = { content: { type: 'text'; text: string }[]; isError?: boolean }

/**
 * One origin-agent binding registration: the structural shape of the verdict
 * binding sink. The origin agent is never a caller-supplied field: `originAgentId` is the
 * authenticated enrolled identity the caller acts under (this tool's session agent), and
 * `assignmentAgentId` is the server task record's enrolled assignment agent when the task names
 * one (null otherwise). The sink records the binding under the implementation owner's ID.
 * A missing owner produces a blocker; a coordinator can bind another agent's work.
 */
export type VerdictBindingSink = (reg: {
  repo: string
  pr: number
  originAgentId: string
  ticket: string | null
  /** The server task record's enrolled assignment agent, or null when the task names none. */
  assignmentAgentId: string | null
  source: 'manual'
  actor: string
}) => Promise<'registered' | 'duplicate' | 'conflict' | 'transferred' | 'blocked_assignment_unknown'>

export interface TaskboardToolsOpts {
  /** Read the authenticated DB -> Redis configuration for each request. */
  readConfiguration?: () => Promise<Partial<TaskboardToolsOpts> | null>

  access: AccessTokenIssuerTools
  agentId?: string
  taskboardUrl?: string
  apiToken?: string
  v2ApiToken?: string
  defaultProjectId?: number
  /**
   * Live configuration plane (DB -> Redis). When this key is present (also as null), every HTTP read
   * requires the audited `taskboard.read-policy` and fails closed without it. The detail caps and
   * the bind_pr origins read from the same plane and keep their safe defaults when a key is absent.
   */
  runtimeConfigResolver?: Pick<RuntimeConfigResolver, 'config'> | null
  timeoutMs?: number
  readEpicReadLimits?: (signal?: AbortSignal) => Promise<EpicReadLimits | null>
  epicReadLimits?: EpicReadLimits
  nowMs?: () => number
  gitAllowedOrigins?: string[]
  /** Forgejo base URL whose origin is the default a2a_taskboard_bind_pr origin. Defaults to FORGEJO_URL. */
  forgejoUrl?: string
  /**
   * Origin-agent binding sink for verdict delivery. When present, a successful
   * a2a_taskboard_bind_pr registers this tool's authenticated agent identity as the origin agent
   * of the bound repository/PR, so a later review verdict can be delivered to that agent. The
   * sink is additive: a registration failure never fails the bind and is surfaced as
   * `verdict_binding` in the result, and an absent sink leaves the bind unchanged.
   */
  verdictBindingSink?: VerdictBindingSink | null
}

type TaskboardTicket = Record<string, any>

const DEFAULT_PROJECT_ID = 13
const DEFAULT_MAX_RESPONSE_BYTES = 2 * 1024 * 1024
// The key and field names are the config document protocol, not operational values.
export const TASKBOARD_READ_POLICY_KEY = 'taskboard.read-policy'
const READ_POLICY_FIELDS = ['pageSize', 'maxRequests', 'maxBytes', 'deadlineMs', 'requestTimeoutMs'] as const
export type TaskboardReadPolicy = Readonly<Record<typeof READ_POLICY_FIELDS[number], number>>

class TaskboardConfigError extends Error {
  constructor(readonly code: 'taskboard_config_unavailable' | 'taskboard_config_invalid') { super(code) }
}

/** Validate all settings and their operator-managed ceilings before admitting a read. */
export function parseTaskboardReadPolicy(value: unknown): TaskboardReadPolicy {
  if (!isObject(value) || !isObject(value.bounds)) throw new TaskboardConfigError('taskboard_config_invalid')
  const settings = {} as Record<typeof READ_POLICY_FIELDS[number], number>
  for (const field of READ_POLICY_FIELDS) {
    const setting = value[field]
    const ceiling = value.bounds[field]
    if (!Number.isSafeInteger(setting) || setting <= 0 || !Number.isSafeInteger(ceiling) || ceiling <= 0 || setting > ceiling) {
      throw new TaskboardConfigError('taskboard_config_invalid')
    }
    // JS timers use signed 32-bit milliseconds; larger values can wrap to an immediate timeout.
    if ((field === 'deadlineMs' || field === 'requestTimeoutMs') && ceiling > 2_147_483_647) {
      throw new TaskboardConfigError('taskboard_config_invalid')
    }
    settings[field] = setting
  }
  return Object.freeze(settings)
}

class EpicReadError extends Error {
  constructor(readonly code: string) { super(code) }
}

// One instance per tool call: retries and every epic consume the same allowance.
class EpicReadBudget {
  readonly signal: AbortSignal
  private readonly deadline: number
  private requests = 0
  private bytes = 0

  constructor(readonly policy: Omit<TaskboardReadPolicy, 'requestTimeoutMs'>, readonly maxCrawls: number, startedAt = performance.now()) {
    this.deadline = startedAt + policy.deadlineMs
    const remainingMs = Math.ceil(this.deadline - performance.now())
    if (remainingMs <= 0) throw new EpicReadError('epic_read_deadline_exceeded')
    this.signal = AbortSignal.timeout(remainingMs)
  }

  check(): void {
    if (this.signal.aborted || performance.now() >= this.deadline) throw new EpicReadError('epic_read_deadline_exceeded')
  }

  request(): void {
    this.check()
    if (++this.requests > this.policy.maxRequests) throw new EpicReadError('epic_read_request_budget_exceeded')
  }

  consume(bytes: number): void {
    this.check()
    this.bytes += bytes
    if (this.bytes > this.policy.maxBytes) throw new EpicReadError('epic_read_byte_budget_exceeded')
  }

  async run<T>(work: () => Promise<T>): Promise<T> {
    this.check()
    let onAbort: () => void = () => {}
    const expired = new Promise<never>((_, reject) => {
      onAbort = () => reject(new EpicReadError('epic_read_deadline_exceeded'))
      this.signal.addEventListener('abort', onAbort, { once: true })
    })
    try {
      const result = await Promise.race([work(), expired])
      this.check()
      return result
    }
    finally { this.signal.removeEventListener('abort', onAbort) }
  }
}
const MAX_LIMIT = 50
const MAX_PROJECT_LIMIT = 100
const MAX_COMMENT_CHARS = 12_000
const MAX_DESCRIPTION_CHARS = 20_000
const MAX_PROJECT_DESCRIPTION_CHARS = 8_000
const MAX_GIT_URL_CHARS = 2_048
const MAX_REVIEW_ROLES = 6
const PRIORITIES = new Set(['Low', 'Medium', 'High', 'Critical'])
const EPIC_STATUSES = new Set(['Open', 'In Progress', 'Done', 'Blocked', 'Cancelled'])
const REVIEW_VERDICTS: Record<string, 'APPROVE' | 'REQUEST_CHANGES'> = {
  approve: 'APPROVE',
  request_changes: 'REQUEST_CHANGES',
}
const TASK_UPDATE_FIELDS = new Set(['title', 'description', 'priority', 'due_date', 'assignee_id', 'tags', ...Object.keys(ticketDevelopmentProperties)])
const EPIC_UPDATE_FIELDS = new Set(['title', 'description', 'state'])
// Done is admitted on purpose (task #11800). The server keeps gating it, so this admits
// the call, not the outcome: PATCH runs enforce_done_transition_review_gates and a task
// with an unmet required review is refused with 409. A task already in a terminal status
// cannot change status (422).
//
// Cancelled is deliberately NOT offered here. It is terminal, needs no approvals, and
// bypasses the review gate, so an agent could end a review obligation by cancelling
// instead of being blocked at "Done requires approvals". Reopening requires a human
// session token: POST /api/tasks/{id}/move answers 409 "Missing session token" for an
// agent principal, and PATCH answers 422 terminal-from-terminal. Cancellation is
// therefore irreversible for an agent and only detectable, not preventable. Controlled
// cancellation is designed separately in task #11897.
//
// The human-only rule ("Only User can move tasks to Done") lives on the separate
// POST /api/tasks/{id}/move route. This tool does not call that route, so that rule
// stays intact and humans keep the manual override.
const TASK_STATUSES = new Set([
  'Backlog',
  'In Progress',
  'Review',
  'Code Review',
  'Security Audit',
  'QA',
  'Fixing',
  'Blocked',
  'Done',
])
const DEPENDENCY_TYPES = new Set(['follows', 'blocked_by'])
const REVIEW_ROLE_RE = /^[a-z][a-z0-9-]{0,63}$/
const REPOSITORY_PROTOCOLS = new Set(['http:', 'https:', 'ssh:'])
// A machine-readable upstream failure code. The shape IS the contract: lowercase snake_case and
// bounded, so a path, SQL fragment, cookie, stack frame, or any other free text can never match
// it and leave the process (task #13482 design §5).
const SAFE_UPSTREAM_CODE_RE = /^[a-z][a-z0-9_]{2,80}$/
// A taskboard field name inside a validation detail's `fields` list. Column-style identifier, and
// allowed to be shorter than a code because real column names can be two characters.
const SAFE_UPSTREAM_FIELD_RE = /^[a-z][a-z0-9_]{1,64}$/
// A Forgejo pull-request reference: <owner>/<repo>/pulls/<number>, and nothing else.
const PULL_REQUEST_PATH_RE = /^\/([A-Za-z0-9._-]+)\/([A-Za-z0-9._-]+)\/pulls\/([1-9][0-9]{0,9})$/
const PULL_REQUEST_PROTOCOLS = new Set(['http:', 'https:'])
// Default cap on the serialized reduced upstream detail (task #13482 design §5). The cap itself
// is an operational limit, read from the live config plane key DETAIL_MAX_BYTES_KEY; these bounds
// keep a mistyped value from turning the diagnostic channel into an unbounded response.
const DEFAULT_MAX_DETAIL_BYTES = 2 * 1024
const MIN_MAX_DETAIL_BYTES = 128
const MAX_MAX_DETAIL_BYTES = 16 * 1024
// How many entries a detail list keeps before the byte cap runs, so one large
// gate_state.blockers list cannot crowd the codes out of the response. Operational limit, so it
// is read from the live config plane key DETAIL_MAX_LIST_ITEMS_KEY inside these validated bounds.
const DEFAULT_MAX_DETAIL_LIST_ITEMS = 32
const MIN_MAX_DETAIL_LIST_ITEMS = 1
const MAX_MAX_DETAIL_LIST_ITEMS = 100
// Live config plane keys (DB -> Redis projection). Key names are the configuration contract, not
// operational values. Every key is read on each use, so a plane change applies without a restart.
const DETAIL_MAX_BYTES_KEY = 'taskboard.detail.max_bytes'
const DETAIL_MAX_LIST_ITEMS_KEY = 'taskboard.detail.max_list_items'
const BIND_PR_ALLOWED_ORIGINS_KEY = 'taskboard.bind_pr.allowed_origins'
// Validation bound on the configured origin list, so a bad plane value cannot grow the check.
const MAX_BIND_PR_ORIGINS = 16
// The review and merge halves of a Done-gate 409 can each be a code string or a gate object.
const NESTED_ERROR_KEYS = ['review_error', 'merge_error'] as const
// Bound for a stored PR reference; it matches the a2a_taskboard_submit_for_review pr_url bound
// and the taskboard source_ref column width class, not an arbitrary size.
const MAX_PR_URL_CHARS = 500
// Closed set of stable diagnostics that predate the code shape above. They are matched exactly
// (never as a prefix or substring), so this is not a free-text passthrough; the two spaced
// phrases carry the only reason an agent gets for a duplicate dependency/review request, and
// dropping them would regress the dependency-conflict contract asserted in tests.
const SAFE_UPSTREAM_DETAILS = new Set([
  'dependency already exists',
  'review request already exists',
  'active_workflow_step_required',
  'review_role_not_in_template',
  'review_step_not_ready',
  'review_request_exists',
  'review_request_conflict',
])
// Task #13482 design §7: every taskboard call carries the authenticated A2A session identity so
// the taskboard audit actor is the agent, not the shared tenant token. The header is set at the
// single fetch choke point from the core-held identity; no tool argument can set or override it.
const AGENT_ID_HEADER = 'x-a2a-agent-id'
// An HTTP header value must be one visible-ASCII token with no whitespace or separator, or the
// identity could inject additional header fields. Identity ids are slug-shaped in practice.
const AGENT_ID_HEADER_RE = /^[A-Za-z0-9][A-Za-z0-9._:@-]{0,127}$/

function configuredTaskboardToken(): string {
  if (process.env.TASKBOARD_API_TOKEN_FILE) return readPrivateSecretFile(process.env.TASKBOARD_API_TOKEN_FILE)
  return (process.env.TASKBOARD_BEARER_TOKEN || process.env.TASKBOARD_API_TOKEN || '').trim()
}

// Every taskboard read shares fetchJson. A response body over this cap is unreadable here, so
// the read fails with a typed error instead of parsing an unbounded body. The operator can raise
// or lower the cap with TASKBOARD_MAX_RESPONSE_BYTES.
function configuredMaxResponseBytes(): number {
  const raw = Number(process.env.TASKBOARD_MAX_RESPONSE_BYTES)
  if (Number.isFinite(raw) && raw > 0) return Math.trunc(raw)
  return DEFAULT_MAX_RESPONSE_BYTES
}

/** Serialized-size and list-length caps for one reduced upstream detail. */
export type DetailLimits = { maxBytes: number; listLimit: number }

const DEFAULT_DETAIL_LIMITS: DetailLimits = Object.freeze({
  maxBytes: DEFAULT_MAX_DETAIL_BYTES,
  listLimit: DEFAULT_MAX_DETAIL_LIST_ITEMS,
})

/**
 * Validate one integer tunable taken from the live config plane.
 *
 * Args:
 *   value: Plane value, or undefined when the key is absent or unreadable.
 *   fallback: Safe default.
 *   min: Lowest accepted value.
 *   max: Highest accepted value.
 *
 * Returns:
 * The value when it is an integer inside [min, max], otherwise the fallback.
 */
export function boundedPlaneInteger(value: unknown, fallback: number, min: number, max: number): number {
  return typeof value === 'number' && Number.isInteger(value) && value >= min && value <= max ? value : fallback
}

/**
 * Build the bind_pr origin allow-list from the plane value and the default Forgejo base URL.
 *
 * Args:
 *   value: Plane value for BIND_PR_ALLOWED_ORIGINS_KEY: an array of exact origins
 *     (`scheme://host[:port]`, no path, credentials, query, or fragment).
 *   fallbackUrl: Configured Forgejo base URL whose origin is the default.
 *
 * Returns:
 * The valid configured origins; when the key is absent or holds no valid origin, the origin of
 * fallbackUrl; an empty list when neither exists.
 */
export function pullRequestAllowedOrigins(value: unknown, fallbackUrl: string): string[] {
  const configured = Array.isArray(value)
    ? value.slice(0, MAX_BIND_PR_ORIGINS).map(exactHttpOrigin).filter((origin): origin is string => !!origin)
    : []
  if (configured.length) return [...new Set(configured)]
  const fallback = repositoryOrigin(fallbackUrl)
  return fallback && PULL_REQUEST_PROTOCOLS.has(new URL(fallback).protocol) ? [fallback] : []
}

function exactHttpOrigin(value: unknown): string | null {
  if (typeof value !== 'string') return null
  try {
    const url = new URL(value)
    if (!PULL_REQUEST_PROTOCOLS.has(url.protocol) || url.username || url.password || url.search || url.hash) return null
    return stripSlash(value) === url.origin ? url.origin : null
  } catch {
    return null
  }
}

function stripSlash(url: string): string {
  return url.replace(/\/+$/, '')
}

function asProjectId(value: unknown, fallback = DEFAULT_PROJECT_ID): number | null {
  const n = value === undefined || value === null || value === '' ? fallback : Number(value)
  if (!Number.isInteger(n) || n < 1 || n > 2_147_483_647) return null
  return n
}

function asTaskId(value: unknown): number | null {
  const n = Number(value)
  if (!Number.isInteger(n) || n < 1 || n > 2_147_483_647) return null
  return n
}

// Imported Taskboard identities may exceed a signed 32-bit integer. Keep
// exact numeric identity on inventory reads without changing write guards.
function inventoryId(value: unknown, fallback?: number): number | null {
  if (value === undefined || value === null || value === '') value = fallback
  if (typeof value === 'string' && /^[1-9][0-9]*$/.test(value)) value = Number(value)
  return typeof value === 'number' && Number.isSafeInteger(value) && value > 0 ? value : null
}

function asNonNegativeId(value: unknown): number | null {
  if (value === undefined || value === null || value === '') return null
  const n = Number(value)
  if (!Number.isInteger(n) || n < 0 || n > 2_147_483_647) return null
  return n
}

function asLimit(value: unknown, fallback: number): number | null {
  const n = value === undefined || value === null || value === '' ? fallback : Number(value)
  if (!Number.isInteger(n) || n < 1 || n > MAX_LIMIT) return null
  return n
}

function asProjectLimit(value: unknown, fallback: number): number | null {
  const n = value === undefined || value === null || value === '' ? fallback : Number(value)
  if (!Number.isInteger(n) || n < 1 || n > MAX_PROJECT_LIMIT) return null
  return n
}

function asOffset(value: unknown): number | null {
  const n = value === undefined || value === null || value === '' ? 0 : Number(value)
  if (!Number.isInteger(n) || n < 0 || n > 100_000) return null
  return n
}

function asTtlSec(value: unknown, fallback = 300): number | null {
  const n = value === undefined || value === null || value === '' ? fallback : Number(value)
  if (!Number.isInteger(n) || n < 1 || n > 900) return null
  return n
}

function asWithinHours(value: unknown, fallback = 72): number | null {
  const n = value === undefined || value === null || value === '' ? fallback : Number(value)
  if (!Number.isFinite(n) || n <= 0 || n > 24 * 30) return null
  return n
}

function normalizeIsoish(value: unknown): string | null {
  if (typeof value !== 'string' || !value.trim()) return null
  const raw = value.trim()
  const withZone = /(?:z|[+-]\d\d:?\d\d)$/i.test(raw) ? raw : `${raw}Z`
  const ms = Date.parse(withZone)
  return Number.isFinite(ms) ? new Date(ms).toISOString() : null
}

function epochMs(value: unknown): number {
  const iso = normalizeIsoish(value)
  return iso ? Date.parse(iso) : 0
}

// Legacy taskboard timestamps omit a timezone. Both readers interpret them as UTC.
export function newestTaskboardEpicFirst(a: TaskboardTicket, b: TaskboardTicket): number {
  return epochMs(b.created_at) - epochMs(a.created_at)
}

function extractRows(parsed: unknown, keys: string[]): TaskboardTicket[] {
  if (Array.isArray(parsed)) return parsed.filter(isObject) as TaskboardTicket[]
  if (!isObject(parsed)) return []
  for (const key of keys) {
    const value = parsed[key]
    if (Array.isArray(value)) return value.filter(isObject) as TaskboardTicket[]
  }
  return []
}

// The public Taskboard pins a whole inventory to one revision. An old server
// can still return one plain array, but never accept a downgrade mid-crawl.
function inventoryPage(raw: unknown, field: 'projects' | 'epics', offset: number, limit: number) {
  if (Array.isArray(raw)) return null
  if (!isObject(raw) || raw.partial || raw.truncated || raw.error || raw.complete === false || raw.ok === false
    || (raw.inventory_version === undefined && raw.revision !== undefined)) throw new EpicReadError('inventory_page_invalid')
  if (raw.inventory_version === undefined) return null
  const list = raw[field]
  if (raw.inventory_version !== 1 || typeof raw.revision !== 'string' || !/^[a-f0-9]{32}$/.test(raw.revision)
    || !Array.isArray(list) || !list.every(isObject) || raw.limit !== limit || raw.offset !== offset
    || !Number.isSafeInteger(limit) || limit <= 0 || limit > MAX_PROJECT_LIMIT
    || !Number.isSafeInteger(raw.total) || raw.total < 0 || raw.total > 25_000
    || list.length !== Math.min(limit, Math.max(0, raw.total - offset))
    || raw.has_more !== (offset + list.length < raw.total)) {
    throw new EpicReadError('inventory_page_invalid')
  }
  if (field === 'projects' && (list.some(p => !inventoryId(p.id) || (p.project_id !== undefined && p.project_id !== p.id))
    || new Set(list.map(p => p.id)).size !== list.length)) throw new EpicReadError('inventory_page_inconsistent')
  return { list: list as TaskboardTicket[], revision: raw.revision, total: raw.total as number, more: raw.has_more as boolean }
}

// Use the caller's bounded transport for every page. The project and revision
// stay fixed and no continuation URL comes from an upstream response.
export async function* taskboardInventoryPages(
  scope: { field: 'projects' } | { field: 'epics'; projectId: number },
  pageSize: number,
  read: (params: Record<string, string>) => Promise<unknown>,
  legacy: (raw: unknown) => TaskboardTicket[],
) {
  const limit = Math.min(MAX_PROJECT_LIMIT, pageSize)
  const seen = new Set<number>()
  let revision: string | undefined, total: number | undefined
  for (;;) {
    const offset = seen.size
    // Legacy boards serve the entire project when pagination is omitted.
    // Sending a limit before detecting v1 can silently truncate that list.
    const query: Record<string, string> = scope.field === 'epics' ? { project_id: String(scope.projectId) } : {}
    if (revision) Object.assign(query, { limit: String(limit), offset: String(offset), revision })
    const response = await read(query)
    const pageLimit = !revision && isObject(response) ? response.limit : limit
    const page = inventoryPage(response, scope.field, offset, pageLimit)
    if (!page && !revision) {
      const rows = legacy(response)
      if (isObject(response) && (response.has_more || response.hasMore || response.next
        || response.next_cursor || response.nextCursor || response.next_offset != null || response.nextOffset != null
        || (response.offset !== undefined && response.offset !== 0)
        || (response.total !== undefined && response.total !== rows.length))) {
        throw new EpicReadError('inventory_page_inconsistent')
      }
      yield { rows, versioned: false }
      return
    }
    if (!page || (revision && (page.revision !== revision || page.total !== total))) {
      throw new EpicReadError('inventory_page_inconsistent')
    }
    revision = page.revision
    total = page.total
    // A v1 server can default to a larger first page. Re-read under the
    // caller's smaller item cap before admitting any of that page's rows.
    if (page.list.length > limit) continue
    for (const row of page.list) {
      if (scope.field === 'epics' && row.project_id !== scope.projectId) throw new EpicReadError('epic_project_mismatch')
      if (!Number.isSafeInteger(row.id) || row.id < 1 || seen.has(row.id)) throw new EpicReadError('inventory_page_inconsistent')
      seen.add(row.id)
    }
    yield { rows: page.list, versioned: true }
    if (!page.more) return
  }
}

const DEPENDENCY_GROUP_KEYS = ['blocked_by', 'related_to', 'follows', 'blocking'] as const
const DEPENDENCY_FLAT_KEYS = ['dependencies', 'items', 'data'] as const

type DependencyEnvelopeBodyType = 'object' | 'string' | 'number' | 'boolean' | 'null'

// A read either yields rows or a typed rejection. The rejection carries the top-level key
// names only: the names diagnose the shape, and the body may hold data the caller cannot read.
type DependencyRowsRead =
  | { ok: true; rows: TaskboardTicket[] }
  | {
    ok: false
    error: 'dependency_envelope_unrecognized'
    classification: 'upstream_contract'
    operation: 'task_dependencies_read'
    seen_keys: string[]
    body_type: DependencyEnvelopeBodyType
  }

function dependencyEnvelopeBodyType(parsed: unknown): DependencyEnvelopeBodyType {
  if (parsed === null || parsed === undefined) return 'null'
  if (typeof parsed === 'object') return 'object'
  if (typeof parsed === 'boolean') return 'boolean'
  if (typeof parsed === 'number') return 'number'
  return 'string'
}

function unrecognizedDependencyEnvelope(parsed: unknown): DependencyRowsRead {
  return {
    ok: false,
    error: 'dependency_envelope_unrecognized',
    classification: 'upstream_contract',
    operation: 'task_dependencies_read',
    seen_keys: isObject(parsed) ? Object.keys(parsed) : [],
    body_type: dependencyEnvelopeBodyType(parsed),
  }
}

// A known envelope resolves at least one flat or group key to an array. An empty array is an
// array: { dependencies: [] } is a real empty answer, { blocked_by: null } is not.
function dependencyEnvelopeHasRowArray(parsed: Record<string, any>): boolean {
  const keys: readonly string[] = [...DEPENDENCY_FLAT_KEYS, ...DEPENDENCY_GROUP_KEYS]
  return keys.some((key) => Array.isArray(parsed[key]))
}

// The dependency read returns a grouped envelope, for example
// { blocked_by: [...], related_to: [...], follows: [...], blocking: [...], is_blocked: bool }.
// extractRows finds one flat row list, so flatten every group and label the direction.
// A 2xx body that resolves no row array is not "no dependencies": the reader cannot
// understand the answer, so it rejects the read instead of reporting an empty success.
function extractDependencyRows(parsed: unknown): DependencyRowsRead {
  if (Array.isArray(parsed)) return { ok: true, rows: parsed.filter(isObject) as TaskboardTicket[] }
  if (!isObject(parsed) || !dependencyEnvelopeHasRowArray(parsed)) return unrecognizedDependencyEnvelope(parsed)
  const flat = extractRows(parsed, [...DEPENDENCY_FLAT_KEYS])
  if (flat.length) return { ok: true, rows: flat }
  const rows = DEPENDENCY_GROUP_KEYS.flatMap((key) => {
    const value = parsed[key]
    if (!Array.isArray(value)) return []
    const direction = key === 'blocking' ? 'inbound' : 'outbound'
    return value.filter(isObject).map((row) => ({ ...row, direction: row.direction ?? direction })) as TaskboardTicket[]
  })
  return { ok: true, rows }
}

function isObject(value: unknown): value is Record<string, any> {
  return typeof value === 'object' && value !== null && !Array.isArray(value)
}

function snippet(value: unknown, max = 300): string | undefined {
  if (typeof value !== 'string') return undefined
  const s = value.replace(/\s+/g, ' ').trim()
  if (!s) return undefined
  return s.length > max ? `${s.slice(0, max - 3)}...` : s
}

function boundedText(value: unknown, max: number): string | null {
  if (typeof value !== 'string') return null
  const s = value.trim()
  if (!s || s.length > max) return null
  return s
}

function optionalBoundedText(value: unknown, max: number): string | undefined {
  if (value === undefined || value === null || value === '') return undefined
  return boundedText(value, max) ?? undefined
}

function invalidRequest(field: string, detail: string, accepted?: Record<string, unknown>): Record<string, unknown> {
  return {
    ok: false,
    error: 'invalid_request',
    classification: 'validation',
    field,
    detail,
    ...(accepted ? { accepted } : {}),
  }
}

function boundedOptionalInput(value: unknown, max: number): { present: boolean; value?: string; valid: boolean } {
  if (value === undefined || value === null || value === '') return { present: false, valid: true }
  const bounded = boundedText(value, max)
  return bounded ? { present: true, value: bounded, valid: true } : { present: true, valid: false }
}

function truncateText(value: unknown, max: number): string | undefined {
  if (typeof value !== 'string') return undefined
  const s = value.trim()
  if (!s) return undefined
  return s.length > max ? `${s.slice(0, max - 3)}...` : s
}

// Header-safe form of the session identity, or null when the identity cannot be one token.
// Omitting the header is the fail-closed choice: a value that needs escaping is never sent
// escaped, truncated, or split across fields.
function agentIdHeaderValue(value: string): string | null {
  const trimmed = String(value ?? '').trim()
  return AGENT_ID_HEADER_RE.test(trimmed) ? trimmed : null
}

function safeAgentLabel(value: unknown, fallback: string): string {
  const raw = typeof value === 'string' && value.trim() ? value.trim() : fallback
  const compact = raw.replace(/[^\w .@:-]/g, '').trim() || fallback
  return compact.slice(0, 100)
}

function asStatus(value: unknown): string | null {
  if (typeof value !== 'string') return null
  const status = value.trim()
  return TASK_STATUSES.has(status) ? status : null
}

function asEpicStatus(value: unknown): string | null {
  const status = typeof value === 'string' && value.trim() ? value.trim() : 'Open'
  return EPIC_STATUSES.has(status) ? status : null
}

function asPriority(value: unknown): string | null {
  const priority = typeof value === 'string' && value.trim() ? value.trim() : 'Medium'
  return PRIORITIES.has(priority) ? priority : null
}

function asRequiredPriority(value: unknown): string | null {
  if (typeof value !== 'string' || !value.trim()) return null
  const priority = value.trim()
  return PRIORITIES.has(priority) ? priority : null
}

function asReviewVerdict(value: unknown): 'APPROVE' | 'REQUEST_CHANGES' | null {
  if (typeof value !== 'string') return null
  return REVIEW_VERDICTS[value.trim()] ?? null
}

function asTags(value: unknown): string[] | null {
  if (value === undefined || value === null || value === '') return []
  if (!Array.isArray(value) || value.length > 20) return null
  const tags: string[] = []
  for (const item of value) {
    if (typeof item !== 'string') return null
    const tag = item.trim().replace(/[^\w .@:/-]/g, '')
    if (!tag || tag.length > 80) return null
    if (!tags.includes(tag)) tags.push(tag)
  }
  return tags
}

function asTaskUpdateTags(value: unknown): string[] | null {
  if (value === undefined || value === null || value === '') return []
  if (!Array.isArray(value) || value.length > 32) return null
  const tags: string[] = []
  for (const item of value) {
    if (typeof item !== 'string') return null
    const tag = item.trim().replace(/[^\w .@:/-]/g, '')
    if (!tag || tag.length > 64) return null
    if (!tags.includes(tag)) tags.push(tag)
  }
  return tags
}

function projectName(value: unknown): string | null {
  if (typeof value !== 'string') return null
  const name = value.replace(/[\u0000-\u001f\u007f]/g, ' ').replace(/\s+/g, ' ').trim()
  if (!name || name.length > 200) return null
  return name
}

function asDependencyType(value: unknown): string | null {
  const type = typeof value === 'string' && value.trim() ? value.trim() : 'follows'
  return DEPENDENCY_TYPES.has(type) ? type : null
}

function asReviewRoles(value: unknown): string[] | null {
  const raw = value === undefined || value === null || value === ''
    ? ['code-reviewer']
    : Array.isArray(value)
      ? value
      : [value]
  if (!raw.length || raw.length > MAX_REVIEW_ROLES) return null
  const roles: string[] = []
  for (const item of raw) {
    if (typeof item !== 'string') return null
    const role = item.trim()
    if (!REVIEW_ROLE_RE.test(role)) return null
    if (!roles.includes(role)) roles.push(role)
  }
  return roles.length ? roles : null
}

function asMinApprovals(value: unknown): number | undefined | null {
  if (value === undefined || value === null || value === '') return undefined
  const n = Number(value)
  if (!Number.isInteger(n) || n < 1 || n > 20) return null
  return n
}


function publicEpic(epic: TaskboardTicket, taskSummary?: Record<string, unknown>): Record<string, unknown> {
  return {
    id: epic.id,
    title: epic.title,
    status: epic.status,
    priority: epic.priority,
    owner: epic.owner,
    tags: Array.isArray(epic.tags) ? epic.tags : undefined,
    created_at: epic.created_at,
    updated_at: epic.updated_at,
    description_snippet: snippet(epic.description),
    ...(taskSummary ? { task_summary: taskSummary } : {}),
  }
}

function publicTask(task: TaskboardTicket): Record<string, unknown> {
  return {
    ...ticketDevelopmentFields(task),
    id: task.id,
    title: task.title,
    status: task.status,
    priority: task.priority,
    task_type: task.task_type,
    agent: task.agent,
    epic_id: task.epic_id,
    created_at: task.created_at,
    updated_at: task.updated_at,
    source_file: task.source_file,
    source_ref: task.source_ref,
    description_snippet: snippet(task.description),
  }
}

function publicTaskDetail(task: TaskboardTicket, includeDescription: boolean): Record<string, unknown> {
  return {
    ...publicTask(task),
    project_id: task.project_id,
    org_id: task.org_id,
    board: task.board,
    implementation_agent: task.implementation_agent,
    agent_id: task.agent_id,
    source_url: task.source_url,
    ...(includeDescription ? { description: truncateText(task.description, MAX_DESCRIPTION_CHARS) } : {}),
  }
}

function publicComment(comment: TaskboardTicket): Record<string, unknown> {
  return {
    id: comment.id,
    task_id: comment.task_id,
    agent: comment.agent,
    created_at: comment.created_at,
    content: truncateText(comment.content, MAX_COMMENT_CHARS),
  }
}

function publicReviewRequest(request: TaskboardTicket): Record<string, unknown> {
  return {
    id: request.id,
    task_id: request.task_id,
    role_key: request.role_key,
    review_type: request.review_type,
    status: request.status,
    cycle: request.cycle,
    sequence: request.sequence,
    min_approvals: request.min_approvals,
    required_count: request.required_count,
    requested_by: request.requested_by,
    requested_at: request.requested_at,
  }
}

function unwrapTicket(value: unknown, key: string): unknown {
  if (isObject(value) && isObject(value[key])) return value[key]
  return value
}

function publicDependency(dependency: TaskboardTicket): Record<string, unknown> {
  return {
    id: dependency.id,
    dependency_id: dependency.id,
    task_id: dependency.task_id,
    depends_on_id: dependency.depends_on_id,
    depends_on_task_id: dependency.depends_on_task_id ?? dependency.depends_on_id,
    dependency_type: dependency.dependency_type,
    type: dependency.dependency_type,
    direction: dependency.direction ?? 'outbound',
    created_at: dependency.created_at,
  }
}

function publicProject(project: TaskboardTicket): Record<string, unknown> {
  return {
    project_id: project.project_id ?? project.id,
    id: project.project_id ?? project.id,
    name: project.name,
    created_at: project.created_at,
  }
}

function summarizeTasks(tasks: TaskboardTicket[]): Record<string, unknown> {
  const byStatus: Record<string, number> = {}
  for (const task of tasks) {
    const status = String(task.status || 'Unknown')
    byStatus[status] = (byStatus[status] ?? 0) + 1
  }
  return {
    total: tasks.length,
    by_status: byStatus,
    sample: tasks.slice(0, 5).map(publicTask),
  }
}

function parseToolJson(res: ToolResult): Record<string, any> {
  try {
    const parsed = JSON.parse(res.content?.[0]?.text ?? '{}')
    return isObject(parsed) ? parsed : { ok: false, error: 'bad_tool_result' }
  } catch {
    return { ok: false, error: 'bad_tool_result' }
  }
}

class TaskboardHttpError extends Error {
  readonly status: number
  readonly body: unknown
  readonly method: string
  readonly path: string

  constructor(status: number, body: unknown, method: string, path: string) {
    super(`taskboard_http_${status}`)
    this.status = status
    this.body = body
    this.method = method
    this.path = path
  }
}

/**
 * Validate one machine-readable upstream code or identifier.
 *
 * Args:
 *   value: Candidate taken from an upstream error body.
 *
 * Returns:
 * The trimmed value when it matches SAFE_UPSTREAM_CODE_RE, otherwise null.
 */
function safeUpstreamCode(value: unknown): string | null {
  if (typeof value !== 'string') return null
  const code = value.trim()
  return SAFE_UPSTREAM_CODE_RE.test(code) ? code : null
}

/**
 * Match one legacy stable phrase from the closed SAFE_UPSTREAM_DETAILS set.
 *
 * Args:
 *   value: Candidate taken from an upstream error body.
 *
 * Returns:
 * The lowercased phrase when the set contains it exactly, otherwise null.
 */
function safeUpstreamPhrase(value: unknown): string | null {
  if (typeof value !== 'string') return null
  const phrase = value.trim().toLowerCase()
  return SAFE_UPSTREAM_DETAILS.has(phrase) ? phrase : null
}

/**
 * Reduce a validation detail's `fields` list to bounded field names.
 *
 * Args:
 *   value: Candidate array of field-name strings (the 422 shape for a Done close that tried to
 *     change task metadata alongside the status).
 *   listLimit: Maximum number of names kept (plane key DETAIL_MAX_LIST_ITEMS_KEY, bounded).
 *
 * Returns:
 * An object carrying the accepted names and, when entries were dropped by the length cap.
 * Invalid entries are skipped one by one, so one bad name cannot hide the valid ones.
 */
function safeUpstreamFields(value: unknown, listLimit: number): { names: string[]; truncated: boolean } {
  if (!Array.isArray(value)) return { names: [], truncated: false }
  const names: string[] = []
  for (const item of value) {
    if (typeof item !== 'string') continue
    const field = item.trim()
    if (!SAFE_UPSTREAM_FIELD_RE.test(field)) continue
    if (!names.includes(field)) names.push(field)
  }
  return { names: names.slice(0, listLimit), truncated: names.length > listLimit }
}

function safeUpstreamGateCount(value: unknown): number | boolean | null {
  if (typeof value === 'boolean') return value
  if (typeof value === 'number' && Number.isInteger(value) && value >= 0 && value <= 1_000_000) return value
  return null
}

/**
 * Reduce one review-gate blocker to its four stable fields.
 *
 * Args:
 *   value: One entry of a `gate_state.blockers` list.
 *
 * Returns:
 * The reduced blocker, or null when it carries no recognizable field. Anything that is not a
 * code, a role key, or a bounded count (message text, blocker objects, URLs) is dropped.
 */
function safeUpstreamBlocker(value: unknown): Record<string, unknown> | null {
  if (!isObject(value)) return null
  const out: Record<string, unknown> = {}
  const code = safeUpstreamCode(value.code)
  if (code) out.code = code
  if (typeof value.role_key === 'string' && REVIEW_ROLE_RE.test(value.role_key.trim())) out.role_key = value.role_key.trim()
  const required = safeUpstreamGateCount(value.required)
  if (required !== null) out.required = required
  const approved = safeUpstreamGateCount(value.approved)
  if (approved !== null) out.approved = approved
  return Object.keys(out).length ? out : null
}

/**
 * Reduce a gate blocker list to bounded, code-only entries.
 *
 * Args:
 *   value: Candidate blocker array from `detail.blockers` or `detail.gate_state.blockers`.
 *   listLimit: Maximum number of reduced blockers kept.
 *
 * Returns:
 * The reduced entries plus a truncation flag, or null when the value is not an array.
 */
function safeUpstreamBlockers(value: unknown, listLimit: number): { items: Record<string, unknown>[]; truncated: boolean } | null {
  if (!Array.isArray(value)) return null
  const items = value.map(safeUpstreamBlocker).filter((item): item is Record<string, unknown> => item !== null)
  return { items: items.slice(0, listLimit), truncated: items.length > listLimit }
}

/**
 * Reduce the review or merge half of a Done-gate 409 (taskboard done_path.py).
 *
 * Args:
 *   value: A code string such as `task_missing_pr_binding`, or an object such as
 *     `{code: 'done_gate_unsatisfied', gate_state: {blockers: [...]}}`.
 *   listLimit: Maximum blockers kept.
 *
 * Returns:
 * The code string, or `{code, blockers}` with each blocker reduced, plus a truncation flag; null
 * when nothing safe remains. Every other key of the object and of gate_state is dropped.
 */
function safeUpstreamNestedError(value: unknown, listLimit: number): { value: string | Record<string, unknown>; truncated: boolean } | null {
  const code = safeUpstreamCode(value)
  if (code) return { value: code, truncated: false }
  if (!isObject(value)) return null
  const out: Record<string, unknown> = {}
  const nestedCode = safeUpstreamCode(value.code)
  if (nestedCode) out.code = nestedCode
  const blockers = safeUpstreamBlockers(isObject(value.gate_state) ? value.gate_state.blockers : undefined, listLimit)
  if (blockers && blockers.items.length) out.blockers = blockers.items
  return Object.keys(out).length ? { value: out, truncated: !!blockers?.truncated } : null
}

/**
 * Pick the structured fields out of one upstream error detail object.
 *
 * Args:
 *   source: The `detail` object of a taskboard error body. Known keys are `code`, `review_error`,
 *     `merge_error`, `fields`, `blockers`, and the nested `gate_state.blockers`.
 *   listLimit: Maximum entries kept from each list.
 *
 * Returns:
 * A reduced object holding only validated values. Unknown keys, and every value that is not a
 * code, a field name, a role key, or a bounded count, are dropped.
 */
function safeUpstreamDetailObject(source: Record<string, any>, listLimit: number): Record<string, unknown> {
  const out: Record<string, unknown> = {}
  let truncated = false
  const code = safeUpstreamCode(source.code)
  if (code) out.code = code
  for (const key of NESTED_ERROR_KEYS) {
    const nested = safeUpstreamNestedError(source[key], listLimit)
    if (!nested) continue
    out[key] = nested.value
    truncated = truncated || nested.truncated
  }
  const fields = safeUpstreamFields(source.fields, listLimit)
  if (fields.names.length) {
    out.fields = fields.names
    truncated = truncated || fields.truncated
  }
  const gateState = isObject(source.gate_state) ? source.gate_state : null
  const blockerSource = Array.isArray(source.blockers) ? source.blockers : gateState?.blockers
  const blockers = safeUpstreamBlockers(blockerSource, listLimit)
  if (blockers && blockers.items.length) {
    out.blockers = blockers.items
    truncated = truncated || blockers.truncated
  }
  if (truncated) out.truncated = true
  return out
}

function utf8Bytes(value: string): number {
  return new TextEncoder().encode(value).byteLength
}

function detailFits(detail: unknown, maxBytes: number): boolean {
  const json = JSON.stringify(detail)
  return typeof json === 'string' && utf8Bytes(json) <= maxBytes
}

function detailWithListLimit(detail: Record<string, unknown>, limit: number): Record<string, unknown> {
  const out: Record<string, unknown> = { ...detail, truncated: true }
  for (const key of ['fields', 'blockers']) {
    if (Array.isArray(out[key])) out[key] = (out[key] as unknown[]).slice(0, limit)
  }
  for (const key of NESTED_ERROR_KEYS) {
    const nested = out[key]
    if (isObject(nested) && Array.isArray(nested.blockers)) out[key] = { ...nested, blockers: nested.blockers.slice(0, limit) }
  }
  return out
}

function detailCodesOnly(detail: Record<string, unknown>): Record<string, unknown> {
  const codes: Record<string, unknown> = {}
  if (typeof detail.code === 'string') codes.code = detail.code
  for (const key of NESTED_ERROR_KEYS) {
    const nested = detail[key]
    if (typeof nested === 'string') codes[key] = nested
    else if (isObject(nested) && typeof nested.code === 'string') codes[key] = { code: nested.code }
  }
  return codes
}

/**
 * Fit an already-reduced detail under the serialized byte cap.
 *
 * Args:
 *   detail: Reduced detail from safeUpstreamDetailObject.
 *   maxBytes: Maximum serialized size in bytes.
 *   listLimit: Entry count the lists were built with; halving starts here.
 *
 * Returns:
 * The detail unchanged when it fits; otherwise the same detail with its lists halved until it
 * fits, then the codes alone; `truncated: true` records that content was dropped. Undefined when
 * even the codes alone cannot fit the configured cap.
 */
function fitUpstreamDetail(detail: Record<string, unknown>, maxBytes: number, listLimit: number): Record<string, unknown> | undefined {
  if (detailFits(detail, maxBytes)) return detail
  let limit = listLimit
  while (limit > 1) {
    limit = Math.floor(limit / 2)
    const candidate = detailWithListLimit(detail, limit)
    if (detailFits(candidate, maxBytes)) return candidate
  }
  const codes = detailCodesOnly(detail)
  return detailFits(codes, maxBytes) ? { ...codes, truncated: true } : undefined
}

/**
 * Reduce a taskboard error body to the diagnostics a caller can act on (task #13482 design §5).
 *
 * A string detail passes only when it is a machine-readable code or one of the closed set of
 * legacy stable phrases. A dict detail passes with its `code`, its `review_error` and `merge_error`
 * (each a code, or `{code, blockers}` from a nested gate object), its `fields` list, and its review-gate `blockers` reduced to code/role_key/required/
 * approved, so the 409 Done-gate shape and the 422 metadata shape survive the trip. Free text is
 * never passed, and the serialized result is capped.
 *
 * Args:
 *   body: Parsed upstream error body.
 *   maxBytes: Serialized cap. The caller passes the live plane value (DETAIL_MAX_BYTES_KEY).
 *   listLimit: Entries kept per list. The caller passes the live plane value (DETAIL_MAX_LIST_ITEMS_KEY).
 *
 * Returns:
 * The safe code string, the reduced detail object, or undefined when nothing is safe to return.
 */
export function safeUpstreamDetail(
  body: unknown,
  maxBytes = DEFAULT_MAX_DETAIL_BYTES,
  listLimit = DEFAULT_MAX_DETAIL_LIST_ITEMS,
): string | Record<string, unknown> | undefined {
  if (!isObject(body)) return undefined
  const raw = typeof body.detail === 'string'
    ? body.detail
    : typeof body.message === 'string'
      ? body.message
      : undefined
  if (raw !== undefined) {
    const code = safeUpstreamCode(raw)
    if (code) return code
    const phrase = safeUpstreamPhrase(raw)
    if (phrase) return phrase
  }
  // A string detail that is neither a code nor a closed-set phrase is free text: dropped, and no
  // sibling key of the body is consulted. Only a dict detail is reduced.
  if (!isObject(body.detail)) return undefined
  const reduced = safeUpstreamDetailObject(body.detail, listLimit)
  if (!Object.keys(reduced).length) return undefined
  return fitUpstreamDetail(reduced, maxBytes, listLimit)
}

function taskboardOperation(method: string, path: string): string {
  const verb = method.toUpperCase()
  if (/^\/api\/tasks\/\d+\/comments$/.test(path)) return verb === 'POST' ? 'task_comment_create' : 'task_comments_read'
  if (/^\/api\/tasks\/\d+\/dependencies\/\d+$/.test(path) && verb === 'DELETE') return 'task_dependency_delete'
  if (/^\/api\/tasks\/\d+\/dependencies$/.test(path)) return verb === 'POST' ? 'task_dependency_create' : 'task_dependencies_read'
  if (/^\/api\/v2\/tasks\/\d+\/review-requests$/.test(path)) return verb === 'POST' ? 'task_review_request_create' : 'task_review_requests_read'
  if (/^\/api\/v2\/review-requests\/\d+\/reviews$/.test(path)) return 'review_verdict_create'
  if (/^\/api\/v2\/review-requests\/\d+$/.test(path)) return 'review_request_read'
  if (/^\/api\/tasks\/\d+$/.test(path)) return verb === 'PATCH' ? 'task_update' : 'task_read'
  if (path === '/api/tasks') return verb === 'POST' ? 'task_create' : 'tasks_read'
  if (/^\/api\/epics\/\d+\/comments$/.test(path)) return verb === 'POST' ? 'epic_comment_create' : 'epic_comments_read'
  if (/^\/api\/epics\/\d+$/.test(path)) return verb === 'PATCH' ? 'epic_update' : 'epic_read'
  if (path === '/api/epics') return verb === 'POST' ? 'epic_create' : 'epics_read'
  if (/^\/api\/projects\/\d+$/.test(path)) return 'project_read'
  if (path === '/api/projects') return verb === 'POST' ? 'project_create' : 'projects_read'
  return 'taskboard_request'
}

function isTimeoutError(e: unknown): boolean {
  if (!(e instanceof Error)) return false
  return e.name === 'TimeoutError'
    || e.name === 'AbortError'
    || /\b(?:timeout|timed\s+out|aborted?)\b/i.test(e.message)
}

class TaskboardResponseTooLargeError extends Error {
  readonly limitBytes: number
  readonly method: string
  readonly path: string

  constructor(limitBytes: number, method: string, path: string) {
    super('taskboard_response_too_large')
    this.limitBytes = limitBytes
    this.method = method
    this.path = path
  }
}

function concatBytes(chunks: Uint8Array[], total: number): Uint8Array {
  const out = new Uint8Array(total)
  let offset = 0
  for (const chunk of chunks) {
    out.set(chunk, offset)
    offset += chunk.byteLength
  }
  return out
}

// Read at most maxBytes from the response. A larger body is rejected, never buffered whole.
async function readBoundedResponseText(res: Response, maxBytes: number, method: string, path: string, budget?: EpicReadBudget): Promise<string> {
  const stream = res.body
  if (!stream || typeof stream.getReader !== 'function') {
    const text = await res.text()
    const bytes = new TextEncoder().encode(text).byteLength
    budget?.consume(bytes)
    if (bytes > maxBytes) throw new TaskboardResponseTooLargeError(maxBytes, method, path)
    return text
  }
  const reader = stream.getReader()
  const cancel = () => { void reader.cancel().catch(() => {}) }
  budget?.signal.addEventListener('abort', cancel, { once: true })
  const chunks: Uint8Array[] = []
  let total = 0
  try {
    for (;;) {
      const { done, value } = await reader.read()
      if (done) break
      total += value.byteLength
      budget?.consume(value.byteLength)
      if (total > maxBytes) {
        await reader.cancel().catch(() => {})
        throw new TaskboardResponseTooLargeError(maxBytes, method, path)
      }
      chunks.push(value)
    }
    budget?.check()
    return new TextDecoder().decode(concatBytes(chunks, total))
  } catch (e) {
    cancel()
    throw e
  } finally {
    budget?.signal.removeEventListener('abort', cancel)
    reader.releaseLock()
  }
}

function taskboardFailure(e: unknown, limits: DetailLimits = DEFAULT_DETAIL_LIMITS): Record<string, unknown> {
  if (e instanceof TaskboardConfigError) return { ok: false, error: e.code, classification: 'configuration' }
  if (e instanceof EpicReadError) {
    return { ok: false, error: e.code, classification: e.code === 'epic_read_deadline_exceeded' ? 'upstream_timeout' : 'upstream_contract' }
  }
  if (e instanceof TaskboardResponseTooLargeError) {
    return {
      ok: false,
      error: 'taskboard_response_too_large',
      classification: 'upstream_contract',
      limit_bytes: e.limitBytes,
      operation: taskboardOperation(e.method, e.path),
    }
  }
  if (e instanceof TaskboardHttpError) {
    const classification = e.status === 400 || e.status === 422
      ? 'upstream_validation'
      : e.status === 401 || e.status === 403
        ? 'upstream_authorization'
        : e.status === 404
          ? 'upstream_not_found'
          : e.status === 409
            ? 'upstream_conflict'
            : e.status === 429
              ? 'upstream_rate_limited'
              : e.status >= 500
                ? 'upstream_unavailable'
                : 'upstream_http_error'
    // 401/403 bodies are redacted outright: an authorization answer can name principals and
    // surfaces that the caller must not see (unchanged behaviour, task #13482).
    const detail = e.status === 401 || e.status === 403 ? undefined : safeUpstreamDetail(e.body, limits.maxBytes, limits.listLimit)
    return {
      ok: false,
      error: 'taskboard_request_failed',
      classification,
      status: e.status,
      operation: taskboardOperation(e.method, e.path),
      ...(detail ? { detail } : {}),
    }
  }
  return {
    ok: false,
    error: 'taskboard_request_failed',
    classification: isTimeoutError(e) ? 'upstream_timeout' : 'upstream_transport',
  }
}

function partialFailure(e: unknown, v2: boolean, limits: DetailLimits): Record<string, unknown> {
  const { ok: _ok, ...failure } = taskboardFailure(e, limits)
  return {
    ...failure,
    ...(v2 && e instanceof TaskboardHttpError && e.status === 403 ? { legacy_token_hint: 'v2_token_required' } : {}),
  }
}

/** Shared redaction for Taskboard tool results and dispatcher public/durable sinks. */
export function sanitizeTaskboardText(value: string, maxChars: number): string {
  const requestedMax = Number.isFinite(maxChars) ? Math.trunc(maxChars) : 0
  const boundedMax = Math.max(0, Math.min(requestedMax, 20_000))
  const redacted = String(value)
    .replace(/-----BEGIN [A-Z0-9 ]*(?:PRIVATE KEY|CERTIFICATE)-----[\s\S]*?-----END [A-Z0-9 ]*(?:PRIVATE KEY|CERTIFICATE)-----/gi, '[REDACTED PEM]')
    .replace(/(\bauthorization\s*[:=]\s*)(?:[a-z][a-z0-9._~-]*(?:\s+|%20))?[^\s,;]+/gi, '$1[REDACTED]')
    .replace(/\b(?:bearer|basic)(?:\s+|%20)[a-z0-9._~+\/=:-]+/gi, '[REDACTED AUTH]')
    .replace(/([?&](?:access_token|refresh_token|id_token|token|api[_-]?key|key|secret|password|passwd|authorization|auth|credential)=)[^&\s#]+/gi, '$1[REDACTED]')
    .replace(/(["']?(?:access[_-]?token|refresh[_-]?token|id[_-]?token|token|secret|password|passwd|api[_-]?key|client[_-]?secret|credential|private[_-]?key|x-api-key|cookie|set-cookie)["']?\s*[:=]\s*["']?)[^"'\s,;}\]]+/gi, '$1[REDACTED]')
    .replace(/([a-z][a-z0-9+.-]*:\/\/)[^\s/@]+@/gi, '$1[REDACTED]@')
    .replace(/\b(?:github_pat_[a-z0-9_]{20,}|gh[pousr]_[a-z0-9]{20,}|sk-(?:proj-)?[a-z0-9_-]{20,}|xox[baprs]-[a-z0-9-]{20,}|(?:AKIA|ASIA)[0-9A-Z]{16})\b/gi, '[REDACTED PROVIDER KEY]')
    .replace(/\beyJ[A-Za-z0-9_-]{5,}\.[A-Za-z0-9_-]{5,}\.[A-Za-z0-9_-]{5,}\b/g, '[REDACTED JWT]')
  if (boundedMax === 0) return ''
  return redacted.length <= boundedMax ? redacted : `${redacted.slice(0, boundedMax - 1)}…`
}

export function sanitizeTaskboardError(value: string, maxChars: number): string {
  return sanitizeTaskboardText(String(value).replace(/[\r\n\t]+/g, ' '), maxChars)
}

function parseConfiguredList(value: string | undefined): string[] {
  return (value ?? '').split(',').map((item) => item.trim()).filter(Boolean)
}

function repositoryOrigin(value: string): string | null {
  try {
    const url = new URL(value)
    if (!REPOSITORY_PROTOCOLS.has(url.protocol) || url.username || url.password || url.search || url.hash) return null
    return url.origin === 'null' ? `${url.protocol}//${url.host}` : url.origin
  } catch {
    return null
  }
}

function hasTraversalSegment(value: string): boolean {
  const scheme = value.indexOf('://')
  const pathStart = scheme >= 0 ? value.indexOf('/', scheme + 3) : value.indexOf('/')
  if (pathStart < 0) return false
  const rawPath = value.slice(pathStart).split(/[?#]/, 1)[0]
  return rawPath.split('/').some((segment) => {
    let decoded = segment
    for (let round = 0; round < 2; round++) {
      if (decoded === '.' || decoded === '..') return true
      let next: string
      try {
        next = decodeURIComponent(decoded)
      } catch {
        return false
      }
      if (next === decoded) return false
      decoded = next
    }
    return decoded === '.' || decoded === '..'
  })
}

function validateGitUrl(value: string, allowedOrigins: Set<string>): { ok: true; value: string } | { ok: false; detail: string } {
  if (/[\u0000-\u001f\u007f]/.test(value)) return { ok: false, detail: 'control_characters_not_allowed' }
  if (/[\\]/.test(value) || /%(?![0-9a-f]{2})|%(?:0[0-9a-f]|1[0-9a-f]|7f|25|2f|5c)/i.test(value)) return { ok: false, detail: 'unsafe_url_encoding' }
  if (hasTraversalSegment(value)) return { ok: false, detail: 'path_traversal_not_allowed' }
  let url: URL
  try {
    url = new URL(value)
  } catch {
    return { ok: false, detail: 'must_be_absolute_repository_url' }
  }
  if (!REPOSITORY_PROTOCOLS.has(url.protocol)) return { ok: false, detail: 'unsupported_repository_scheme' }
  if (url.username || url.password) return { ok: false, detail: 'url_credentials_not_allowed' }
  if (url.search || url.hash) return { ok: false, detail: 'url_query_or_fragment_not_allowed' }
  if (!url.hostname || !url.pathname || url.pathname === '/') return { ok: false, detail: 'repository_path_required' }
  const origin = repositoryOrigin(url.toString())
  if (!origin || !allowedOrigins.has(origin)) return { ok: false, detail: 'repository_origin_not_allowed' }
  return { ok: true, value: url.toString() }
}

/**
 * Validate a Forgejo pull-request reference before it is written to a task.
 *
 * The accepted shape is exactly `<allowed origin>/<owner>/<repo>/pulls/<number>`: scheme, host and
 * port equal to one allowed origin (exact match), no credentials, no query or fragment,
 * no dot-segment traversal, and a numeric PR number. Everything else is refused, so a task can
 * never be pointed at another host, a repo-root URL, or a link carrying a token in its query.
 *
 * Args:
 *   value: Raw candidate URL from tool input.
 *   allowedOrigins: Exact origins from pullRequestAllowedOrigins().
 *
 * Returns:
 * `{ ok: true, value }` with the normalized URL, or `{ ok: false, detail }` naming the reason.
 */
export function validateForgejoPullRequestUrl(value: string, allowedOrigins: readonly string[]): { ok: true; value: string } | { ok: false; detail: string } {
  if (/[\u0000-\u001f\u007f]/.test(value)) return { ok: false, detail: 'control_characters_not_allowed' }
  if (/[\\]/.test(value)) return { ok: false, detail: 'unsafe_url_encoding' }
  if (hasTraversalSegment(value)) return { ok: false, detail: 'path_traversal_not_allowed' }
  let url: URL
  try {
    url = new URL(value)
  } catch {
    return { ok: false, detail: 'must_be_absolute_pull_request_url' }
  }
  if (!PULL_REQUEST_PROTOCOLS.has(url.protocol)) return { ok: false, detail: 'unsupported_pull_request_scheme' }
  if (url.username || url.password) return { ok: false, detail: 'url_credentials_not_allowed' }
  if (url.search || url.hash) return { ok: false, detail: 'url_query_or_fragment_not_allowed' }
  if (!allowedOrigins.length) return { ok: false, detail: 'forgejo_url_not_configured' }
  if (!allowedOrigins.includes(url.origin)) return { ok: false, detail: 'pull_request_host_not_allowed' }
  if (!PULL_REQUEST_PATH_RE.test(url.pathname)) return { ok: false, detail: 'must_be_forgejo_pull_request_url' }
  return { ok: true, value: url.toString() }
}

/**
 * The owner/repo/number of a validated Forgejo pull-request URL, or null when the
 * path does not match the pull-request shape. Only ever called on an already validated reference.
 */
export function forgejoPullRequestRef(value: string): { owner: string, repo: string, number: number } | null {
  let url: URL
  try {
    url = new URL(value)
  } catch {
    return null
  }
  const m = PULL_REQUEST_PATH_RE.exec(url.pathname)
  if (!m) return null
  return { owner: m[1], repo: m[2], number: Number(m[3]) }
}

/**
 * Select the implementation identity from the server task. The self-mode API also
 * verifies its owner on write. Legacy records without an implementation ID remain unbound.
 */
export function taskAssignmentAgentId(task: unknown): string | null {
  if (!isObject(task)) return null
  const record = task as Record<string, unknown>
  // implementation_agent is a display label; agent_id may already be the reviewer.
  const id = record.implementation_agent_id ?? (record.development_mode === 'self' ? record.agent_id : null)
  return typeof id === 'string' && /^[a-z0-9-]{1,64}$/.test(id) ? id : null
}

export class TaskboardTools {
  private readonly access: AccessTokenIssuerTools
  private readonly agentId: string
  private get taskboardUrl(): string {
    return stripSlash((this.opts.taskboardUrl ?? process.env.TASKBOARD_URL ?? '').trim())
  }
  private readonly forgejoUrlOverride: string
  private get apiToken(): string { return (this.opts.apiToken ?? configuredTaskboardToken()).trim() }
  private get v2ApiToken(): string {
    return (this.opts.v2ApiToken ?? (process.env.TASKBOARD_V2_API_TOKEN_FILE
      ? readPrivateSecretFile(process.env.TASKBOARD_V2_API_TOKEN_FILE)
      : taskboardV2TokenFromEnv(process.env, this.reviewTokens))).trim()
  }
  private readonly reviewTokens: Record<string, string | undefined>
  private readonly defaultProjectId: number
  private readonly runtimeConfigResolver: Pick<RuntimeConfigResolver, 'config'> | null | undefined
  private readonly nowMs: () => number
  private readonly gitAllowedOrigins: Set<string>
  private readonly runtimeConfig: Pick<RuntimeConfigResolver, 'config'> | null

  static readonly TOOL_NAMES = [
    'a2a_taskboard_recent_epics',
    'a2a_taskboard_epic_tasks',
    'a2a_taskboard_get_task',
    'a2a_taskboard_update_task',
    'a2a_taskboard_update_epic',
    'a2a_taskboard_list_projects',
    'a2a_taskboard_create_project',
    'a2a_taskboard_review_verdict',
    'a2a_taskboard_get_task_dependencies',
    'a2a_taskboard_create_epic',
    'a2a_taskboard_create_task',
    'a2a_taskboard_add_task_dependency',
    'a2a_taskboard_remove_task_dependency',
    'a2a_taskboard_comment_task',
    'a2a_taskboard_move_task',
    'a2a_taskboard_submit_for_review',
    'a2a_taskboard_bind_pr',
  ] as const

  static readonly INSTRUCTIONS =
    ' You also have host-brokered taskboard helper tools: a2a_taskboard_recent_epics, ' +
    'a2a_taskboard_epic_tasks, a2a_taskboard_get_task, a2a_taskboard_create_epic, ' +
    'a2a_taskboard_create_task, a2a_taskboard_update_task, a2a_taskboard_update_epic, ' +
    'a2a_taskboard_list_projects, a2a_taskboard_create_project, ' +
    'a2a_taskboard_review_verdict, a2a_taskboard_get_task_dependencies, ' +
    'a2a_taskboard_add_task_dependency, a2a_taskboard_remove_task_dependency, a2a_taskboard_comment_task, a2a_taskboard_move_task, ' +
    'a2a_taskboard_submit_for_review, and a2a_taskboard_bind_pr. These tools authorize ' +
    'the current A2A identity with narrow leases such as taskboard:project:<project_id>:read ' +
    'or taskboard:task:<task_id>:comment, then perform taskboard HTTP work on the host side ' +
    'with server-held credentials. Do not request broad scopes such as taskboard:read; use ' +
    'the taskboard tools for project 13/A2A Platform ticket lifecycle work. Task status changes ' +
    'remain on a2a_taskboard_move_task, not a2a_taskboard_update_task. Attach a finished pull ' +
    'request to its task with a2a_taskboard_bind_pr, which stores only a Forgejo pull-request URL ' +
    'on an allowed Forgejo origin.'

  constructor(private readonly opts: TaskboardToolsOpts) {
    this.access = opts.access
    this.agentId = safeAgentLabel(opts.agentId ?? process.env.A2A_AGENT_ID, 'a2a-agent')
    this.reviewTokens = reviewTokensFromEnv()
    this.defaultProjectId = (opts.defaultProjectId ?? Number(process.env.TASKBOARD_PROJECT_ID ?? DEFAULT_PROJECT_ID)) || DEFAULT_PROJECT_ID
    this.runtimeConfigResolver = opts.runtimeConfigResolver
    this.nowMs = opts.nowMs ?? Date.now
    this.forgejoUrlOverride = stripSlash(opts.forgejoUrl ?? '')
    this.runtimeConfig = opts.runtimeConfigResolver ?? null
    const configuredOrigins = opts.gitAllowedOrigins
      ?? parseConfiguredList(process.env.TASKBOARD_PROJECT_GIT_ALLOWED_ORIGINS)
    const forgejoOrigin = repositoryOrigin(this.forgejoUrlOverride || stripSlash(process.env.FORGEJO_URL ?? ''))
    this.gitAllowedOrigins = new Set([
      ...configuredOrigins.map(repositoryOrigin).filter((origin): origin is string => !!origin),
      // An explicit allow-list excludes the Forgejo default (06a fe67aaee).
      ...(forgejoOrigin && opts.gitAllowedOrigins === undefined ? [forgejoOrigin] : []),
    ])
  }

  /**
   * Read one key from the live config plane for this session identity.
   *
   * The read uses the bounded configuration transport, like the read policy, so a stalled Redis
   * cannot hold a tool call or its error path.
   *
   * Args:
   *   key: Plane key.
   *   signal: Optional caller deadline; the transport read timeout bounds the read without it.
   *
   * Returns:
   * The value, or undefined when no plane is wired, the key is absent, or the read fails. Callers
   * validate the value and keep their safe default on undefined.
   */
  private async planeValue(key: string, signal?: AbortSignal): Promise<unknown> {
    if (!this.runtimeConfig) return undefined
    try {
      const resolved = await this.runtimeConfig.config({
        requester: bindDirectRequester(this.agentId), key, ...(signal ? { signal } : {}), deadlineRequired: true,
      })
      return resolved.found === true ? resolved.value : undefined
    } catch {
      return undefined
    }
  }

  /** Read the upstream detail caps from the plane on each use; out-of-bound values keep the defaults. */
  private async detailLimits(): Promise<DetailLimits> {
    const [maxBytes, listLimit] = await Promise.all([
      this.planeValue(DETAIL_MAX_BYTES_KEY),
      this.planeValue(DETAIL_MAX_LIST_ITEMS_KEY),
    ])
    return {
      maxBytes: boundedPlaneInteger(maxBytes, DEFAULT_MAX_DETAIL_BYTES, MIN_MAX_DETAIL_BYTES, MAX_MAX_DETAIL_BYTES),
      listLimit: boundedPlaneInteger(listLimit, DEFAULT_MAX_DETAIL_LIST_ITEMS, MIN_MAX_DETAIL_LIST_ITEMS, MAX_MAX_DETAIL_LIST_ITEMS),
    }
  }

  /** Read the bind_pr origin allow-list from the plane on each bind; the default is the Forgejo base URL origin. */
  private async pullRequestOrigins(): Promise<string[]> {
    const configured = await this.planeValue(BIND_PR_ALLOWED_ORIGINS_KEY)
    return pullRequestAllowedOrigins(configured, this.forgejoUrlOverride || stripSlash(process.env.FORGEJO_URL ?? ''))
  }

  handles(name: string): boolean {
    return (TaskboardTools.TOOL_NAMES as readonly string[]).includes(name)
  }


  private async configuredClient(): Promise<TaskboardTools> {
    const config = await this.opts.readConfiguration?.()
    return new TaskboardTools({ ...this.opts, taskboardUrl: '', ...(config ?? {}), readConfiguration: undefined })
  }

  async listToolsLive(): Promise<any[]> {
    if (!this.opts.readConfiguration) return this.listTools()
    try { return (await this.configuredClient()).listTools() } catch { return [] }
  }

  listTools(): any[] {
    if (!this.taskboardUrl) return []
    return [
      {
        name: 'a2a_taskboard_recent_epics',
        description:
          'Read recent epics for a taskboard project after authorizing taskboard:project:<id>:read. ' +
          'Returns sanitized ticket metadata and optional task summaries; never returns credentials.',
        inputSchema: {
          type: 'object',
          additionalProperties: false,
          properties: {
            project_id: { type: 'integer', minimum: 1, description: 'Taskboard project id. Defaults to 13.' },
            created_since: { type: 'string', description: 'Optional ISO timestamp lower bound for epic created_at.' },
            created_within_hours: { type: 'number', minimum: 0.1, maximum: 720, description: 'Alternative lower bound. Defaults to 72 hours.' },
            limit: { type: 'integer', minimum: 1, maximum: MAX_LIMIT, description: 'Maximum epics to return. Defaults to 10.' },
            offset: { type: 'integer', minimum: 0, maximum: 100000, description: 'Skip this many matching epics after sorting newest first. Defaults to 0.' },
            include_tasks: { type: 'boolean', description: 'When true, include per-epic task counts/status/sample.' },
            ttl_sec: { type: 'integer', minimum: 1, maximum: 900, description: 'Optional authorization lease TTL. Defaults to 300.' },
          },
        },
      },
      {
        name: 'a2a_taskboard_epic_tasks',
        description:
          'Read tasks for one taskboard epic after authorizing taskboard:project:<id>:read. ' +
          'Returns sanitized task metadata; never returns credentials.',
        inputSchema: {
          type: 'object',
          additionalProperties: false,
          properties: {
            project_id: { type: 'integer', minimum: 1, description: 'Taskboard project id. Defaults to 13.' },
            epic_id: { type: 'integer', minimum: 1, description: 'Epic id whose tasks should be returned.' },
            limit: { type: 'integer', minimum: 1, maximum: MAX_LIMIT, description: 'Maximum tasks to return. Defaults to 50.' },
            ttl_sec: { type: 'integer', minimum: 1, maximum: 900, description: 'Optional authorization lease TTL. Defaults to 300.' },
          },
          required: ['epic_id'],
        },
      },
      {
        name: 'a2a_taskboard_get_task',
        description:
          'Read one taskboard task after authorizing taskboard:task:<id>:read. ' +
          'Can include recent comments and V2 review requests; never returns credentials.',
        inputSchema: {
          type: 'object',
          additionalProperties: false,
          properties: {
            task_id: { type: 'integer', minimum: 1, description: 'Task id to inspect.' },
            include_description: { type: 'boolean', description: 'Include bounded task description text. Defaults to true.' },
            include_comments: { type: 'boolean', description: 'Include recent comments. Defaults to false.' },
            include_review_requests: { type: 'boolean', description: 'Include V2 review requests. Defaults to false.' },
            comment_limit: { type: 'integer', minimum: 1, maximum: MAX_LIMIT, description: 'Maximum comments to return. Defaults to 10.' },
            ttl_sec: { type: 'integer', minimum: 1, maximum: 900, description: 'Optional authorization lease TTL. Defaults to 300.' },
          },
          required: ['task_id'],
        },
      },
      {
        name: 'a2a_taskboard_update_task',
        description:
          'Update allowlisted non-status task fields after authorizing taskboard:task:<id>:update. ' +
          'Status is intentionally excluded; use a2a_taskboard_move_task for lifecycle changes.',
        inputSchema: {
          type: 'object',
          additionalProperties: false,
          properties: {
            task_id: { type: 'integer', minimum: 1, description: 'Task id to update.' },
            fields: {
              type: 'object',
              additionalProperties: false,
              properties: {
                title: { type: 'string', minLength: 1, maxLength: 512 },
                description: { type: 'string', minLength: 1, maxLength: 32768 },
                priority: { type: 'string', enum: [...PRIORITIES] },
                due_date: { type: 'string', description: 'ISO-8601 timestamp.' },
                assignee_id: { type: 'integer', minimum: 0 },
                ...ticketDevelopmentProperties,
                tags: { type: 'array', items: { type: 'string', maxLength: 64 }, maxItems: 32 },
              },
              minProperties: 1,
            },
            ttl_sec: { type: 'integer', minimum: 1, maximum: 900, description: 'Optional authorization lease TTL. Defaults to 300.' },
          },
          required: ['task_id', 'fields'],
        },
      },
      {
        name: 'a2a_taskboard_update_epic',
        description:
          'Update allowlisted epic fields or add an epic comment after authorizing separate epic update/comment scopes.',
        inputSchema: {
          type: 'object',
          additionalProperties: false,
          properties: {
            epic_id: { type: 'integer', minimum: 1, description: 'Epic id to update.' },
            mode: { type: 'string', enum: ['fields', 'comment'], description: 'Defaults to fields.' },
            fields: {
              type: 'object',
              additionalProperties: false,
              properties: {
                title: { type: 'string', minLength: 1, maxLength: 512 },
                description: { type: 'string', minLength: 1, maxLength: 32768 },
                state: { type: 'string', enum: [...EPIC_STATUSES] },
              },
            },
            comment: { type: 'string', minLength: 1, maxLength: 32768 },
            ttl_sec: { type: 'integer', minimum: 1, maximum: 900, description: 'Optional authorization lease TTL. Defaults to 300.' },
          },
          required: ['epic_id'],
        },
      },
      {
        name: 'a2a_taskboard_list_projects',
        description:
          'List taskboard projects after authorizing taskboard:projects:list. Returns bounded sanitized project metadata only.',
        inputSchema: {
          type: 'object',
          additionalProperties: false,
          properties: {
            limit: { type: 'integer', minimum: 1, maximum: MAX_PROJECT_LIMIT, description: 'Maximum projects to return. Defaults to 50.' },
            offset: { type: 'integer', minimum: 0, description: 'Result offset. Defaults to 0.' },
            name_filter: { type: 'string', maxLength: 200, description: 'Optional case-insensitive name filter.' },
            ttl_sec: { type: 'integer', minimum: 1, maximum: 900, description: 'Optional authorization lease TTL. Defaults to 300.' },
          },
        },
      },
      {
        name: 'a2a_taskboard_create_project',
        description:
          'Create a taskboard project with a repository target after authorizing taskboard:projects:create. ' +
          'Performs a bounded duplicate-name guard.',
        inputSchema: {
          type: 'object',
          additionalProperties: false,
          properties: {
            name: { type: 'string', minLength: 1, maxLength: 200, description: 'Unique project name.' },
            description: { type: 'string', maxLength: MAX_PROJECT_DESCRIPTION_CHARS, description: 'Optional project description.' },
            git_url: { type: 'string', minLength: 1, maxLength: MAX_GIT_URL_CHARS, description: 'Credential-free repository URL on a configured managed origin.' },
            ttl_sec: { type: 'integer', minimum: 1, maximum: 900, description: 'Optional authorization lease TTL. Defaults to 300.' },
          },
          required: ['name', 'git_url'],
        },
      },
      {
        name: 'a2a_taskboard_review_verdict',
        description:
          'Submit an approve/request_changes verdict through the existing V2 review-token path after authorizing taskboard:review-request:<id>:verdict.',
        inputSchema: {
          type: 'object',
          additionalProperties: false,
          properties: {
            review_id: { type: 'integer', minimum: 1, description: 'Review request id.' },
            verdict: { type: 'string', enum: Object.keys(REVIEW_VERDICTS), description: 'Strict verdict enum.' },
            comment: { type: 'string', maxLength: 16384, description: 'Optional review findings/comment markdown.' },
            ttl_sec: { type: 'integer', minimum: 1, maximum: 900, description: 'Optional authorization lease TTL. Defaults to 300.' },
          },
          required: ['review_id', 'verdict'],
        },
      },
      {
        name: 'a2a_taskboard_get_task_dependencies',
        description:
          'Read bounded sanitized dependency rows for one task after authorizing taskboard:task:<id>:dependencies:read.',
        inputSchema: {
          type: 'object',
          additionalProperties: false,
          properties: {
            task_id: { type: 'integer', minimum: 1, description: 'Task id whose dependencies should be returned.' },
            limit: { type: 'integer', minimum: 1, maximum: MAX_LIMIT, description: 'Maximum dependencies to return. Defaults to 50.' },
            offset: { type: 'integer', minimum: 0, description: 'Result offset. Defaults to 0.' },
            ttl_sec: { type: 'integer', minimum: 1, maximum: 900, description: 'Optional authorization lease TTL. Defaults to 300.' },
          },
          required: ['task_id'],
        },
      },
      {
        name: 'a2a_taskboard_create_epic',
        description:
          'Create an Open epic after authorizing taskboard:project:<id>:epic:create. ' +
          'Intended for PM/orchestrator agents; returns sanitized epic metadata.',
        inputSchema: {
          type: 'object',
          additionalProperties: false,
          properties: {
            project_id: { type: 'integer', minimum: 1, description: 'Taskboard project id. Defaults to 13.' },
            title: { type: 'string', minLength: 1, maxLength: 300, description: 'Epic title.' },
            description_md: { type: 'string', maxLength: MAX_DESCRIPTION_CHARS, description: 'Epic description/acceptance summary markdown.' },
            status: { type: 'string', enum: [...EPIC_STATUSES], description: 'Epic status. Defaults to Open.' },
            priority: { type: 'string', enum: [...PRIORITIES], description: 'Epic priority. Defaults to Medium.' },
            owner: { type: 'string', maxLength: 100, description: 'Optional owner/agent display name.' },
            tags: { type: 'array', items: { type: 'string', maxLength: 80 }, maxItems: 20, description: 'Optional tags.' },
            ttl_sec: { type: 'integer', minimum: 1, maximum: 900, description: 'Optional authorization lease TTL. Defaults to 300.' },
          },
          required: ['title'],
        },
      },
      {
        name: 'a2a_taskboard_create_task',
        description:
          'Create a Backlog task after authorizing taskboard:project:<id>:task:create. ' +
          'Intended for PM/orchestrator agents; returns sanitized task metadata.',
        inputSchema: {
          type: 'object',
          additionalProperties: false,
          properties: {
            project_id: { type: 'integer', minimum: 1, description: 'Taskboard project id. Defaults to 13.' },
            title: { type: 'string', minLength: 1, maxLength: 300, description: 'Task title.' },
            description_md: { type: 'string', maxLength: MAX_DESCRIPTION_CHARS, description: 'Task description/acceptance criteria markdown.' },
            epic_id: { type: 'integer', minimum: 1, description: 'Optional epic id.' },
            priority: { type: 'string', enum: [...PRIORITIES], description: 'Task priority. Defaults to Medium.' },
            task_type: { type: 'string', maxLength: 120, description: 'Optional task type understood by taskboard workflow policy.' },
            assigned_to: { type: 'string', maxLength: 100, description: 'Optional initial assignee/agent display name.' },
            ...ticketDevelopmentProperties,
            source_file: { type: 'string', maxLength: 500, description: 'Optional source file reference.' },
            source_ref: { type: 'string', maxLength: 500, description: 'Optional source reference.' },
            ttl_sec: { type: 'integer', minimum: 1, maximum: 900, description: 'Optional authorization lease TTL. Defaults to 300.' },
          },
          required: ['title'],
        },
      },
      {
        name: 'a2a_taskboard_add_task_dependency',
        description:
          'Create a task dependency after authorizing taskboard:task:<id>:dependency:create. ' +
          'Use dependency_type=follows for sequencing and blocked_by only for hard blockers.',
        inputSchema: {
          type: 'object',
          additionalProperties: false,
          properties: {
            task_id: { type: 'integer', minimum: 1, description: 'Task that receives the dependency.' },
            depends_on_id: { type: 'integer', minimum: 1, description: 'Task that this task depends on or follows.' },
            dependency_type: { type: 'string', enum: [...DEPENDENCY_TYPES], description: 'Defaults to follows.' },
            ttl_sec: { type: 'integer', minimum: 1, maximum: 900, description: 'Optional authorization lease TTL. Defaults to 300.' },
          },
          required: ['task_id', 'depends_on_id'],
        },
      },
      {
        name: 'a2a_taskboard_remove_task_dependency',
        description: 'Remove one dependency after authorizing the exact taskboard:task:<task_id>:dependency:delete:<dependency_id> scope.',
        inputSchema: {
          type: 'object',
          additionalProperties: false,
          properties: {
            task_id: { type: 'integer', minimum: 1, description: 'Task that owns the dependency.' },
            dependency_id: { type: 'integer', minimum: 1, description: 'Dependency row ID from get_task_dependencies.' },
            ttl_sec: { type: 'integer', minimum: 1, maximum: 900, description: 'Optional authorization lease TTL. Defaults to 300.' },
          },
          required: ['task_id', 'dependency_id'],
        },
      },
      {
        name: 'a2a_taskboard_comment_task',
        description:
          'Add a progress/comment note to a task after authorizing taskboard:task:<id>:comment. ' +
          'The host uses the current A2A agent identity as the comment author.',
        inputSchema: {
          type: 'object',
          additionalProperties: false,
          properties: {
            task_id: { type: 'integer', minimum: 1, description: 'Task id to comment on.' },
            content: { type: 'string', minLength: 1, maxLength: MAX_COMMENT_CHARS, description: 'Comment content.' },
            ttl_sec: { type: 'integer', minimum: 1, maximum: 900, description: 'Optional authorization lease TTL. Defaults to 300.' },
          },
          required: ['task_id', 'content'],
        },
      },
      {
        name: 'a2a_taskboard_move_task',
        description:
          'Move a task through the SDLC lifecycle after authorizing taskboard:task:<id>:move. ' +
          'Allowed statuses: In Progress, Review, Code Review, Security Audit, QA, Fixing, ' +
          'Blocked, and Done. ' +
          'Done is reachable by an agent and still passes the server review gates: a task with ' +
          'a required review still pending is refused with 409. ' +
          'Cancelled is not offered: it is terminal, needs no approvals, and bypasses the review ' +
          'gate, so it would let an agent end a review obligation. A human cancels in the UI. ' +
          'A task already in a terminal status cannot change status.',
        inputSchema: {
          type: 'object',
          additionalProperties: false,
          properties: {
            task_id: { type: 'integer', minimum: 1, description: 'Task id to move.' },
            status: { type: 'string', enum: [...TASK_STATUSES], description: 'Target lifecycle status.' },
            reason: { type: 'string', maxLength: MAX_COMMENT_CHARS, description: 'Optional transition reason.' },
            comment: { type: 'string', maxLength: MAX_COMMENT_CHARS, description: 'Optional comment to attach while moving.' },
            force_code_review: { type: 'boolean', description: 'When moving to Review, force a code-review request/spawn.' },
            force_security_audit: { type: 'boolean', description: 'When moving to Review, force a security-audit request/spawn.' },
            ttl_sec: { type: 'integer', minimum: 1, maximum: 900, description: 'Optional authorization lease TTL. Defaults to 300.' },
          },
          required: ['task_id', 'status'],
        },
      },
      {
        name: 'a2a_taskboard_submit_for_review',
        description:
          'Submit task work for review after authorizing taskboard:task:<id>:review-request. ' +
          'Adds a bounded evidence comment, creates V2 review requests where possible, then moves the task to Review.',
        inputSchema: {
          type: 'object',
          additionalProperties: false,
          properties: {
            task_id: { type: 'integer', minimum: 1, description: 'Task id to submit.' },
            summary_md: { type: 'string', minLength: 1, maxLength: MAX_COMMENT_CHARS, description: 'Review summary, evidence, and test notes.' },
            review_roles: {
              type: 'array',
              items: { type: 'string', pattern: REVIEW_ROLE_RE.source },
              maxItems: MAX_REVIEW_ROLES,
              description: 'Review roles to request. Defaults to code-reviewer.',
            },
            min_approvals: { type: 'integer', minimum: 1, maximum: 20, description: 'Optional quorum override. The server workflow owns the default.' },
            branch: { type: 'string', maxLength: 240, description: 'Optional work branch.' },
            commit_sha: { type: 'string', maxLength: 80, description: 'Optional head commit SHA.' },
            pr_url: { type: 'string', maxLength: 500, description: 'Optional Forgejo PR URL.' },
            add_comment: { type: 'boolean', description: 'Set false to skip adding the evidence comment. Defaults to true.' },
            create_review_requests: { type: 'boolean', description: 'Set false to skip direct V2 review-request creation. Defaults to true.' },
            move_to_review: { type: 'boolean', description: 'Set false to skip PATCH status=Review. Defaults to true.' },
            ttl_sec: { type: 'integer', minimum: 1, maximum: 900, description: 'Optional authorization lease TTL. Defaults to 300.' },
          },
          required: ['task_id', 'summary_md'],
        },
      },
      {
        name: 'a2a_taskboard_bind_pr',
        description:
          'Attach a Forgejo pull-request URL to a task as its source_ref after authorizing ' +
          'taskboard:task:<id>:update. The URL must be exactly ' +
          '<allowed Forgejo origin>/<owner>/<repo>/pulls/<number>: same scheme, host and port, no ' +
          'credentials, no query or fragment. Other hosts, repo-root URLs, and non-numeric pull ' +
          'numbers are refused before any request is made.',
        inputSchema: {
          type: 'object',
          additionalProperties: false,
          properties: {
            task_id: { type: 'integer', minimum: 1, description: 'Task to bind the pull request to.' },
            pr_url: { type: 'string', minLength: 1, maxLength: MAX_PR_URL_CHARS, description: 'Forgejo pull-request URL.' },
            ttl_sec: { type: 'integer', minimum: 1, maximum: 900, description: 'Optional authorization lease TTL. Defaults to 300.' },
          },
          required: ['task_id', 'pr_url'],
        },
      },
    ]
  }

  async callTool(name: string, args: Record<string, any> = {}): Promise<ToolResult> {
    if (this.opts.readConfiguration) {
      try { return await (await this.configuredClient()).callTool(name, args) }
      catch { return this.result({ ok: false, error: 'taskboard_configuration_unavailable' }, true) }
    }
    if (this.handles(name) && !this.taskboardUrl) return this.result({ ok: false, error: 'taskboard_not_configured' }, true)
    try {
      switch (name) {
        case 'a2a_taskboard_recent_epics':
          return this.result(await this.readInventory((budget) => this.recentEpics(args, budget)))
        case 'a2a_taskboard_epic_tasks':
          return this.result(await this.readInventory((budget) => this.epicTasks(args, budget)))
        case 'a2a_taskboard_get_task':
          return this.result(await this.getTask(args))
        case 'a2a_taskboard_update_task':
          return this.result(await this.updateTask(args))
        case 'a2a_taskboard_update_epic':
          return this.result(await this.updateEpic(args))
        case 'a2a_taskboard_list_projects':
          return this.result(await this.listProjects(args))
        case 'a2a_taskboard_create_project':
          return this.result(await this.createProject(args))
        case 'a2a_taskboard_review_verdict':
          return this.result(await this.reviewVerdict(args))
        case 'a2a_taskboard_get_task_dependencies':
          return this.result(await this.getTaskDependencies(args))
        case 'a2a_taskboard_create_epic':
          return this.result(await this.createEpic(args))
        case 'a2a_taskboard_create_task':
          return this.result(await this.createTask(args))
        case 'a2a_taskboard_add_task_dependency':
          return this.result(await this.addTaskDependency(args))
        case 'a2a_taskboard_remove_task_dependency':
          return this.result(await this.removeTaskDependency(args))
        case 'a2a_taskboard_comment_task':
          return this.result(await this.commentTask(args))
        case 'a2a_taskboard_move_task':
          return this.result(await this.moveTask(args))
        case 'a2a_taskboard_submit_for_review':
          return this.result(await this.submitForReview(args))
        case 'a2a_taskboard_bind_pr':
          return this.result(await this.bindPullRequest(args))
        default:
          return this.result({ ok: false, error: 'unknown_tool', detail: name }, true)
      }
    } catch (e) {
      // Configuration and epic budget refusals carry no upstream detail. They must not read the
      // plane again: the read policy already failed, and each read is one more bounded GET.
      if (e instanceof TaskboardConfigError || e instanceof EpicReadError) return this.result(taskboardFailure(e), true)
      return this.result(taskboardFailure(e, await this.detailLimits()), true)
    }
  }

  private result(obj: Record<string, any>, forceError = false): ToolResult {
    const isError = forceError || obj.ok === false
    return { content: [{ type: 'text', text: JSON.stringify(obj) }], ...(isError ? { isError: true } : {}) }
  }

  private async authorizeScope(scope: string, ttlSec: number): Promise<Record<string, any>> {
    const res = await this.access.callTool('a2a_issue_scoped_token', {
      requested_scope: scope,
      ttl_sec: ttlSec,
    })
    const body = parseToolJson(res)
    if (!body.ok) return { ok: false, error: 'taskboard_scope_denied', detail: body.error ?? 'access_denied' }
    return {
      ok: true,
      delivery: body.delivery,
      token_ref: typeof body.token_ref === 'string' ? body.token_ref : undefined,
      scope: body.scope,
      expires_at: body.expires_at,
    }
  }

  private authorizeProjectRead(projectId: number, ttlSec: number): Promise<Record<string, any>> {
    return this.authorizeScope(`taskboard:project:${projectId}:read`, ttlSec)
  }

  private async readInventory<T>(work: (budget: EpicReadBudget) => Promise<T>): Promise<T> {
    const startedAt = performance.now()
    if (this.runtimeConfigResolver !== undefined) {
      const policy = await this.readPolicy()
      let configuredLimits: unknown = this.opts.epicReadLimits
      if (this.opts.readEpicReadLimits) {
        const lookupBudget = new EpicReadBudget(policy, policy.maxRequests, startedAt)
        try {
          configuredLimits = await lookupBudget.run(() => this.opts.readEpicReadLimits!(lookupBudget.signal))
        } catch (error) {
          if (error instanceof EpicReadError) throw error
          throw new EpicReadError('epic_read_configuration_required')
        }
      }
      const limits = configuredLimits == null ? null : epicReadLimitsSchema.safeParse(configuredLimits)
      if (limits && !limits.success) throw new EpicReadError('epic_read_configuration_required')
      // Without a separate crawl policy, the audited aggregate request allowance also bounds retries.
      const budget = new EpicReadBudget(policy, limits?.success ? limits.data.maxCrawls : policy.maxRequests, startedAt)
      return budget.run(() => work(budget))
    }
    let limits: unknown
    try { limits = this.opts.readEpicReadLimits ? await this.opts.readEpicReadLimits() : this.opts.epicReadLimits }
    catch { throw new EpicReadError('epic_read_configuration_required') }
    const parsed = epicReadLimitsSchema.safeParse(limits)
    if (!parsed.success) throw new EpicReadError('epic_read_configuration_required')
    const budget = new EpicReadBudget(parsed.data, parsed.data.maxCrawls, startedAt)
    return budget.run(() => work(budget))
  }

  private async recentEpics(args: Record<string, any>, budget: EpicReadBudget): Promise<Record<string, any>> {
    const projectId = inventoryId(args.project_id, this.defaultProjectId)
    const limit = asLimit(args.limit, 10)
    const offset = asOffset(args.offset)
    const withinHours = asWithinHours(args.created_within_hours, 72)
    const ttlSec = asTtlSec(args.ttl_sec, 300)
    if (!projectId || !limit || offset === null || !withinHours || !ttlSec) return { ok: false, error: 'bad_request' }

    const createdSince = normalizeIsoish(args.created_since) ?? new Date(this.nowMs() - withinHours * 60 * 60 * 1000).toISOString()
    const authorization = await this.authorizeProjectRead(projectId, ttlSec)
    if (!authorization.ok) return { ok: false, error: authorization.error, detail: authorization.detail }
    if (!this.apiToken) return { ok: false, error: 'taskboard_token_unavailable', authorization }

    const rows: TaskboardTicket[] = []
    for await (const page of taskboardInventoryPages({ field: 'epics', projectId }, budget.policy.pageSize,
      params => this.fetchJson('/api/epics', params, {}, budget), raw => extractRows(raw, ['epics', 'data']))) {
      for (const row of page.rows) rows.push(row)
    }
    let epicProjectScope = 'response'
    for (const epic of rows) {
      // Only this project-filtered list request may supply missing project metadata.
      // Detail reads and task rows still require their own matching project IDs.
      if (epic.project_id === undefined || epic.project_id === null) {
        epicProjectScope = 'request'
      } else if (inventoryId(epic.project_id) !== projectId) {
        throw new EpicReadError('epic_project_mismatch')
      }
    }
    const skippedInvalidIds = rows.filter((epic) => inventoryId(epic.id) === null).length
    const matching = rows.filter((epic) => inventoryId(epic.id) !== null)
      .filter((epic) => epochMs(epic.created_at) >= Date.parse(createdSince))
      .sort(newestTaskboardEpicFirst)
    const epics = matching.slice(offset, offset + limit)

    let taskSummaries = new Map<unknown, Record<string, unknown>>()
    if (args.include_tasks === true && epics.length) {
      for (const epic of epics) {
        const { tasks, total } = await this.fetchEpicTasks(projectId, inventoryId(epic.id)!, budget)
        taskSummaries.set(epic.id, { ...summarizeTasks(tasks), total })
      }
    }

    return {
      ok: true,
      project_id: projectId,
      epic_project_scope: epicProjectScope,
      created_since: createdSince,
      count: epics.length,
      offset,
      total: matching.length,
      has_more: offset + epics.length < matching.length,
      ...(skippedInvalidIds ? { skipped_invalid_epic_ids: skippedInvalidIds } : {}),
      authorization,
      epics: epics.map((epic) => publicEpic(epic, taskSummaries.get(epic.id))),
    }
  }

  private async epicTasks(args: Record<string, any>, budget: EpicReadBudget): Promise<Record<string, any>> {
    const projectId = inventoryId(args.project_id, this.defaultProjectId)
    const epicId = inventoryId(args.epic_id, 0)
    const limit = asLimit(args.limit, MAX_LIMIT)
    const ttlSec = asTtlSec(args.ttl_sec, 300)
    if (!projectId || !epicId || !limit || !ttlSec) return { ok: false, error: 'bad_request' }

    const authorization = await this.authorizeProjectRead(projectId, ttlSec)
    if (!authorization.ok) return { ok: false, error: authorization.error, detail: authorization.detail }
    if (!this.apiToken) return { ok: false, error: 'taskboard_token_unavailable', authorization }

    // Check the parent before reading tasks, even for boards without a project filter.
    const epic = unwrapTicket(await this.fetchJson(`/api/epics/${epicId}`, {}, {}, budget), 'epic')
    if (!isObject(epic) || inventoryId(epic.id) !== epicId || inventoryId(epic.project_id) !== projectId) {
      throw new EpicReadError('epic_project_mismatch')
    }
    const page = await this.fetchEpicTasks(projectId, epicId, budget)
    const tasks = page.tasks
      .sort((a, b) => epochMs(b.updated_at ?? b.created_at) - epochMs(a.updated_at ?? a.created_at))
      .slice(0, limit)

    return {
      ok: true,
      project_id: projectId,
      epic_id: epicId,
      count: tasks.length,
      total: page.total,
      authorization,
      tasks: tasks.map(publicTask),
    }
  }

  private async getTask(args: Record<string, any>): Promise<Record<string, any>> {
    const taskId = asTaskId(args.task_id)
    const ttlSec = asTtlSec(args.ttl_sec, 300)
    const includeDescription = args.include_description !== false
    const includeComments = args.include_comments === true
    const includeReviewRequests = args.include_review_requests === true
    const commentLimit = asLimit(args.comment_limit, 10)
    if (!taskId || !ttlSec || !commentLimit) return { ok: false, error: 'bad_request' }

    const authorization = await this.authorizeScope(`taskboard:task:${taskId}:read`, ttlSec)
    if (!authorization.ok) return { ok: false, error: authorization.error, detail: authorization.detail }
    if (!this.apiToken) return { ok: false, error: 'taskboard_token_unavailable', authorization }

    const task = await this.fetchJson(`/api/tasks/${taskId}`)
    const out: Record<string, any> = {
      ok: true,
      task_id: taskId,
      authorization,
      task: isObject(task) ? publicTaskDetail(task, includeDescription) : task,
    }
    if (includeComments) {
      try {
        const comments = extractRows(await this.fetchJson(`/api/tasks/${taskId}/comments`), ['comments', 'data'])
          .slice(-commentLimit)
        out.comments = comments.map(publicComment)
      } catch (e) {
        out.comments_error = partialFailure(e, false, await this.detailLimits())
      }
    }
    if (includeReviewRequests) {
      try {
        if (!this.v2ApiToken) {
          out.review_requests_error = { error: 'taskboard_v2_token_unavailable' }
        } else {
          const requests = extractRows(await this.fetchJson(`/api/v2/tasks/${taskId}/review-requests`, { limit: String(MAX_LIMIT) }), ['items', 'review_requests', 'requests', 'data'])
          out.review_requests = requests.map(publicReviewRequest)
        }
      } catch (e) {
        out.review_requests_error = partialFailure(e, true, await this.detailLimits())
      }
    }
    return out
  }

  private async updateTask(args: Record<string, any>): Promise<Record<string, any>> {
    const taskId = asTaskId(args.task_id)
    const ttlSec = asTtlSec(args.ttl_sec, 300)
    const fields = isObject(args.fields) ? args.fields : null
    if (!taskId || !ttlSec || !fields || !Object.keys(fields).length) return { ok: false, error: 'bad_request' }
    for (const key of Object.keys(fields)) {
      if (key === 'status' || !TASK_UPDATE_FIELDS.has(key)) return { ok: false, error: 'bad_request', detail: 'unsupported_field' }
    }

    const development = ticketDevelopmentFields(fields)
    if (!development) return { ok: false, error: 'bad_request', detail: 'invalid_development_fields' }
    const payload: Record<string, any> = { ...development }
    if ('title' in fields) {
      const title = boundedText(fields.title, 512)
      if (!title) return { ok: false, error: 'bad_request' }
      payload.title = title
    }
    if ('description' in fields) {
      const description = boundedText(fields.description, 32_768)
      if (!description) return { ok: false, error: 'bad_request' }
      payload.description = description
    }
    if ('priority' in fields) {
      const priority = asRequiredPriority(fields.priority)
      if (!priority) return { ok: false, error: 'bad_request' }
      payload.priority = priority
    }
    if ('due_date' in fields) {
      const dueDate = normalizeIsoish(fields.due_date)
      if (!dueDate) return { ok: false, error: 'bad_request' }
      payload.due_date = dueDate
    }
    if ('assignee_id' in fields) {
      const assigneeId = asNonNegativeId(fields.assignee_id)
      if (assigneeId === null) return { ok: false, error: 'bad_request' }
      payload.assignee_id = assigneeId
    }
    if ('tags' in fields) {
      const tags = asTaskUpdateTags(fields.tags)
      if (!tags) return { ok: false, error: 'bad_request' }
      payload.tags = tags
    }

    const authorization = await this.authorizeScope(`taskboard:task:${taskId}:update`, ttlSec)
    if (!authorization.ok) return { ok: false, error: authorization.error, detail: authorization.detail }
    if (!this.apiToken) return { ok: false, error: 'taskboard_token_unavailable', authorization }

    const updated = await this.fetchJson(`/api/tasks/${taskId}`, {}, {
      method: 'PATCH',
      body: JSON.stringify(payload),
    })
    const task = unwrapTicket(updated, 'task')
    if (!confirmsDevelopmentFields(development, task)) {
      return { ok: false, error: 'development_fields_unconfirmed', task_id: taskId, authorization }
    }
    return {
      ok: true,
      task_id: taskId,
      updated_fields: Object.keys(payload),
      updated_at: isObject(task) ? task.updated_at : undefined,
      authorization,
    }
  }

  private async updateEpic(args: Record<string, any>): Promise<Record<string, any>> {
    const epicId = asTaskId(args.epic_id)
    const ttlSec = asTtlSec(args.ttl_sec, 300)
    const mode = args.mode === undefined || args.mode === null || args.mode === '' ? 'fields' : String(args.mode)
    if (!epicId || !ttlSec || (mode !== 'fields' && mode !== 'comment')) return { ok: false, error: 'bad_request' }

    if (mode === 'comment') {
      const comment = boundedText(args.comment, 32_768)
      if (!comment) return { ok: false, error: 'bad_request' }
      const authorization = await this.authorizeScope(`taskboard:epic:${epicId}:comment`, ttlSec)
      if (!authorization.ok) return { ok: false, error: authorization.error, detail: authorization.detail }
      if (!this.apiToken) return { ok: false, error: 'taskboard_token_unavailable', authorization }
      const created = await this.fetchJson(`/api/epics/${epicId}/comments`, {}, {
        method: 'POST',
        body: JSON.stringify({ agent: this.agentId, content: comment }),
      })
      return {
        ok: true,
        epic_id: epicId,
        authorization,
        comment: isObject(created) ? publicComment(created) : created,
      }
    }

    const fields = isObject(args.fields) ? args.fields : null
    if (!fields || !Object.keys(fields).length) return { ok: false, error: 'bad_request' }
    for (const key of Object.keys(fields)) {
      if (!EPIC_UPDATE_FIELDS.has(key)) return { ok: false, error: 'bad_request', detail: 'unsupported_field' }
    }
    const payload: Record<string, any> = {}
    if ('title' in fields) {
      const title = boundedText(fields.title, 512)
      if (!title) return { ok: false, error: 'bad_request' }
      payload.title = title
    }
    if ('description' in fields) {
      const description = boundedText(fields.description, 32_768)
      if (!description) return { ok: false, error: 'bad_request' }
      payload.description = description
    }
    if ('state' in fields) {
      const status = asEpicStatus(fields.state)
      if (!status) return { ok: false, error: 'bad_request' }
      payload.status = status
    }

    const authorization = await this.authorizeScope(`taskboard:epic:${epicId}:update`, ttlSec)
    if (!authorization.ok) return { ok: false, error: authorization.error, detail: authorization.detail }
    if (!this.apiToken) return { ok: false, error: 'taskboard_token_unavailable', authorization }
    const updated = await this.fetchJson(`/api/epics/${epicId}`, {}, {
      method: 'PATCH',
      body: JSON.stringify(payload),
    })
    const epic = unwrapTicket(updated, 'epic')
    return {
      ok: true,
      epic_id: epicId,
      updated_fields: Object.keys(fields),
      updated_at: isObject(epic) ? epic.updated_at : undefined,
      authorization,
    }
  }

  private async listProjects(args: Record<string, any>): Promise<Record<string, any>> {
    const limit = asProjectLimit(args.limit, 50)
    const offset = asOffset(args.offset)
    const nameFilter = optionalBoundedText(args.name_filter, 200)
    const ttlSec = asTtlSec(args.ttl_sec, 300)
    if (!limit || offset === null || !ttlSec) return { ok: false, error: 'bad_request' }

    const authorization = await this.authorizeScope('taskboard:projects:list', ttlSec)
    if (!authorization.ok) return { ok: false, error: authorization.error, detail: authorization.detail }
    if (!this.apiToken) return { ok: false, error: 'taskboard_token_unavailable', authorization }

    const params: Record<string, string> = { limit: String(limit), offset: String(offset) }
    if (nameFilter) params.name_filter = nameFilter
    const raw = await this.fetchJson('/api/projects', params)
    const page = inventoryPage(raw, 'projects', offset, limit)
    const projects = (page?.list ?? extractRows(raw, ['projects', 'items', 'data']))
      .filter((project) => !nameFilter || String(project.name ?? '').toLowerCase().includes(nameFilter.toLowerCase()))
      .slice(0, limit)
    return {
      ok: true,
      authorization,
      limit,
      offset,
      count: projects.length,
      ...(page ? { total: page.total, has_more: page.more } : {}),
      projects: projects.map(publicProject),
    }
  }

  private async createProject(args: Record<string, any>): Promise<Record<string, any>> {
    const name = projectName(args.name)
    const description = boundedOptionalInput(args.description, MAX_PROJECT_DESCRIPTION_CHARS)
    const gitUrl = boundedOptionalInput(args.git_url, MAX_GIT_URL_CHARS)
    const ttlSec = asTtlSec(args.ttl_sec, 300)
    if (!name) return invalidRequest('name', 'must_be_non_empty_bounded_string', { maximum_chars: 200 })
    if (!description.valid) return invalidRequest('description', 'must_be_bounded_string', { maximum_chars: MAX_PROJECT_DESCRIPTION_CHARS })
    if (!gitUrl.valid) return invalidRequest('git_url', 'must_be_non_empty_bounded_string', { maximum_chars: MAX_GIT_URL_CHARS })
    if ('local_path' in args) return invalidRequest('local_path', 'unsupported_field')
    if (typeof args.git_url === 'string' && /[\u0000-\u001f\u007f]/.test(args.git_url)) return invalidRequest('git_url', 'control_characters_not_allowed')
    if (!gitUrl.present) return invalidRequest('git_url', 'required')
    if (!ttlSec) return invalidRequest('ttl_sec', 'out_of_range', { minimum: 1, maximum: 900 })

    const validation = validateGitUrl(gitUrl.value!, this.gitAllowedOrigins)
    if (!validation.ok) return invalidRequest('git_url', validation.detail)

    const authorization = await this.authorizeScope('taskboard:projects:create', ttlSec)
    if (!authorization.ok) return { ok: false, error: authorization.error, detail: authorization.detail }
    if (!this.apiToken) return { ok: false, error: 'taskboard_token_unavailable', authorization }

    if (await this.projectExists(name)) {
      return { ok: false, error: 'duplicate_project_name', authorization }
    }

    const payload: Record<string, string> = {
      name,
      description: description.value ?? '',
      git_url: validation.value,
    }
    const created = await this.fetchJson('/api/projects', {}, {
      method: 'POST',
      body: JSON.stringify(payload),
    })
    const project = unwrapTicket(created, 'project')
    if (!isObject(project)) {
      return {
        ok: false,
        error: 'taskboard_response_invalid',
        classification: 'upstream_protocol',
        operation: 'project_create',
        authorization,
      }
    }
    return {
      ok: true,
      authorization,
      project: publicProject(project),
    }
  }

  private async reviewVerdict(args: Record<string, any>): Promise<Record<string, any>> {
    const reviewId = asTaskId(args.review_id)
    const verdict = asReviewVerdict(args.verdict)
    const comment = optionalBoundedText(args.comment, 16_384) ?? ''
    const ttlSec = asTtlSec(args.ttl_sec, 300)
    if (!reviewId || !verdict || !ttlSec) return { ok: false, error: 'bad_request' }

    const authorization = await this.authorizeScope(`taskboard:review-request:${reviewId}:verdict`, ttlSec)
    if (!authorization.ok) return { ok: false, error: authorization.error, detail: authorization.detail }
    if (!this.v2ApiToken) return { ok: false, error: 'taskboard_token_unavailable', authorization }

    const request = await this.fetchJson(`/api/v2/review-requests/${reviewId}`)
    const reviewRequest = unwrapTicket(request, 'review_request')
    const roleKey = isObject(reviewRequest) && typeof reviewRequest.role_key === 'string' ? canonicalReviewRole(reviewRequest.role_key) : null
    if (!roleKey) return { ok: false, error: 'review_request_unavailable', authorization }
    const reviewToken = reviewTokenForRole(roleKey, this.reviewTokens)
    if (!reviewToken) return { ok: false, error: 'taskboard_review_token_unavailable', authorization }

    const submitted = await this.fetchJson(`/api/v2/review-requests/${reviewId}/reviews`, {}, {
      method: 'POST',
      headers: { authorization: `Bearer ${reviewToken}` },
      body: JSON.stringify({ verdict, findings_md: comment, findings: [] }),
    })
    return {
      ok: true,
      review_id: reviewId,
      role_key: roleKey,
      verdict: args.verdict,
      authorization,
      review: isObject(submitted) ? {
        id: submitted.id,
        review_request_id: submitted.review_request_id ?? submitted.request_id,
        verdict: submitted.verdict,
        created_at: submitted.created_at,
      } : submitted,
    }
  }

  private async getTaskDependencies(args: Record<string, any>): Promise<Record<string, any>> {
    const taskId = asTaskId(args.task_id)
    const limit = asLimit(args.limit, MAX_LIMIT)
    const offset = asOffset(args.offset)
    const ttlSec = asTtlSec(args.ttl_sec, 300)
    if (!taskId || !limit || offset === null || !ttlSec) return { ok: false, error: 'bad_request' }

    const authorization = await this.authorizeScope(`taskboard:task:${taskId}:dependencies:read`, ttlSec)
    if (!authorization.ok) return { ok: false, error: authorization.error, detail: authorization.detail }
    if (!this.apiToken) return { ok: false, error: 'taskboard_token_unavailable', authorization }

    const envelope = extractDependencyRows(await this.fetchJson(`/api/tasks/${taskId}/dependencies`, { limit: String(limit), offset: String(offset) }))
    if (!envelope.ok) return envelope
    const dependencies = envelope.rows.slice(0, limit)
    return {
      ok: true,
      task_id: taskId,
      authorization,
      limit,
      offset,
      count: dependencies.length,
      dependencies: dependencies.map(publicDependency),
    }
  }

  private async createEpic(args: Record<string, any>): Promise<Record<string, any>> {
    const projectId = asProjectId(args.project_id, this.defaultProjectId)
    const title = boundedText(args.title, 300)
    const description = optionalBoundedText(args.description_md ?? args.description, MAX_DESCRIPTION_CHARS) ?? ''
    const status = asEpicStatus(args.status)
    const priority = asPriority(args.priority)
    const owner = optionalBoundedText(args.owner, 100)
    const tags = asTags(args.tags)
    const ttlSec = asTtlSec(args.ttl_sec, 300)
    if (!projectId || !title || !status || !priority || !tags || !ttlSec) return { ok: false, error: 'bad_request' }

    const authorization = await this.authorizeScope(`taskboard:project:${projectId}:epic:create`, ttlSec)
    if (!authorization.ok) return { ok: false, error: authorization.error, detail: authorization.detail }
    if (!this.apiToken) return { ok: false, error: 'taskboard_token_unavailable', authorization }

    const payload: Record<string, any> = {
      project_id: projectId,
      title,
      description,
      status,
      priority,
    }
    if (owner) payload.owner = owner
    if (tags.length) payload.tags = tags

    const created = await this.fetchJson('/api/epics', {}, {
      method: 'POST',
      body: JSON.stringify(payload),
    })
    const epic = unwrapTicket(created, 'epic')
    return {
      ok: true,
      project_id: projectId,
      authorization,
      epic: isObject(epic) ? publicEpic(epic) : epic,
    }
  }

  private async createTask(args: Record<string, any>): Promise<Record<string, any>> {
    const projectId = asProjectId(args.project_id, this.defaultProjectId)
    const title = boundedText(args.title, 300)
    const description = optionalBoundedText(args.description_md ?? args.description, MAX_DESCRIPTION_CHARS) ?? ''
    const epicId = args.epic_id === undefined || args.epic_id === null || args.epic_id === '' ? undefined : asTaskId(args.epic_id)
    const priority = asPriority(args.priority)
    const taskType = optionalBoundedText(args.task_type, 120)
    const assignedTo = optionalBoundedText(args.assigned_to, 100)
    const sourceFile = optionalBoundedText(args.source_file, 500)
    const sourceRef = optionalBoundedText(args.source_ref, 500)
    const ttlSec = asTtlSec(args.ttl_sec, 300)
    if (!projectId || !title || !priority || !ttlSec || epicId === null) return { ok: false, error: 'bad_request' }
    const development = ticketDevelopmentFields(args)
    if (!development) return { ok: false, error: 'bad_request', detail: 'invalid_development_fields' }

    const authorization = await this.authorizeScope(`taskboard:project:${projectId}:task:create`, ttlSec)
    if (!authorization.ok) return { ok: false, error: authorization.error, detail: authorization.detail }
    if (!this.apiToken) return { ok: false, error: 'taskboard_token_unavailable', authorization }

    const payload: Record<string, any> = {
      project_id: projectId,
      title,
      description,
      status: 'Backlog',
      priority,
      ...development,
    }
    if (epicId !== undefined) payload.epic_id = epicId
    if (taskType) payload.task_type = taskType
    if (assignedTo) payload.assigned_to = assignedTo
    // The broker authenticates its session; Taskboard verifies enrollment before binding the owner.
    if (development.development_mode === 'self' && !assignedTo && this.opts.agentId === this.agentId) {
      payload.agent_id = this.opts.agentId
    }
    if (sourceFile) payload.source_file = sourceFile
    if (sourceRef) payload.source_ref = sourceRef

    const created = await this.fetchJson('/api/tasks', {}, {
      method: 'POST',
      body: JSON.stringify(payload),
    })
    const task = unwrapTicket(created, 'task')
    if (!confirmsDevelopmentFields(development, task)) {
      return { ok: false, error: 'development_fields_unconfirmed', task_id: isObject(task) ? task.id : undefined, task_created: true, authorization }
    }
    return {
      ok: true,
      project_id: projectId,
      authorization,
      task: isObject(task) ? publicTaskDetail(task, true) : task,
    }
  }

  private async addTaskDependency(args: Record<string, any>): Promise<Record<string, any>> {
    const taskId = asTaskId(args.task_id)
    const dependsOnId = asTaskId(args.depends_on_id)
    const dependencyType = asDependencyType(args.dependency_type)
    const ttlSec = asTtlSec(args.ttl_sec, 300)
    if (!taskId || !dependsOnId || taskId === dependsOnId || !dependencyType || !ttlSec) return { ok: false, error: 'bad_request' }

    const authorization = await this.authorizeScope(`taskboard:task:${taskId}:dependency:create`, ttlSec)
    if (!authorization.ok) return { ok: false, error: authorization.error, detail: authorization.detail }
    const targetAuthorization = await this.authorizeScope(`taskboard:task:${dependsOnId}:read`, ttlSec)
    if (!targetAuthorization.ok) return { ok: false, error: targetAuthorization.error, detail: targetAuthorization.detail }
    if (!this.apiToken) return { ok: false, error: 'taskboard_token_unavailable', authorization }

    const [sourceResponse, targetResponse] = await Promise.all([
      this.fetchJson(`/api/tasks/${taskId}`),
      this.fetchJson(`/api/tasks/${dependsOnId}`),
    ])
    const sourceTask = unwrapTicket(sourceResponse, 'task')
    const targetTask = unwrapTicket(targetResponse, 'task')
    const sourceProjectId = isObject(sourceTask) ? asProjectId(sourceTask.project_id, 0) : null
    const targetProjectId = isObject(targetTask) ? asProjectId(targetTask.project_id, 0) : null
    const sourceOrgId = isObject(sourceTask) ? asProjectId(sourceTask.org_id, 0) : null
    const targetOrgId = isObject(targetTask) ? asProjectId(targetTask.org_id, 0) : null
    const contextsMatch = isObject(sourceTask)
      && isObject(targetTask)
      && asTaskId(sourceTask.id) === taskId
      && asTaskId(targetTask.id) === dependsOnId
      && sourceProjectId !== null
      && sourceProjectId === targetProjectId
      && sourceOrgId !== null
      && sourceOrgId === targetOrgId
    if (!contextsMatch) {
      return {
        ok: false,
        error: 'dependency_target_not_authorized',
        classification: 'authorization',
        detail: 'dependency_context_mismatch',
      }
    }

    const created = await this.fetchJson(`/api/tasks/${taskId}/dependencies`, {}, {
      method: 'POST',
      body: JSON.stringify({ depends_on_id: dependsOnId, dependency_type: dependencyType }),
    })
    const dependency = unwrapTicket(created, 'dependency')
    const returnedTaskId = isObject(dependency) ? asTaskId(dependency.task_id) : null
    const returnedDependsOnId = isObject(dependency)
      ? asTaskId(dependency.depends_on_task_id ?? dependency.depends_on_id)
      : null
    const returnedDependencyType = isObject(dependency) ? dependency.dependency_type : undefined
    if (
      !isObject(dependency)
      || returnedTaskId !== taskId
      || returnedDependsOnId !== dependsOnId
      || returnedDependencyType !== dependencyType
    ) {
      return {
        ok: false,
        error: 'taskboard_response_invalid',
        classification: 'upstream_protocol',
        operation: 'task_dependency_create',
        authorization,
        target_authorization: targetAuthorization,
      }
    }
    return {
      ok: true,
      task_id: taskId,
      depends_on_id: dependsOnId,
      dependency_type: dependencyType,
      authorization,
      target_authorization: targetAuthorization,
      dependency: publicDependency(dependency),
    }
  }

  private async removeTaskDependency(args: Record<string, any>): Promise<Record<string, any>> {
    const taskId = asTaskId(args.task_id)
    const dependencyId = asTaskId(args.dependency_id)
    const ttlSec = asTtlSec(args.ttl_sec, 300)
    if (!taskId || !dependencyId || !ttlSec) return { ok: false, error: 'bad_request' }

    const authorization = await this.authorizeScope(`taskboard:task:${taskId}:dependency:delete:${dependencyId}`, ttlSec)
    if (!authorization.ok) return { ok: false, error: authorization.error, detail: authorization.detail }
    if (!this.apiToken) return { ok: false, error: 'taskboard_token_unavailable', authorization }

    const result = await this.fetchJson(
      `/api/tasks/${taskId}/dependencies/${dependencyId}`,
      { deleted_by: this.agentId },
      { method: 'DELETE' },
    )
    if (!isObject(result) || result.status !== 'deleted' || asTaskId(result.dependency_id) !== dependencyId) {
      return {
        ok: false,
        error: 'taskboard_response_invalid',
        classification: 'upstream_protocol',
        operation: 'task_dependency_delete',
        authorization,
      }
    }
    return { ok: true, task_id: taskId, dependency_id: dependencyId, authorization }
  }

  private async commentTask(args: Record<string, any>): Promise<Record<string, any>> {
    const taskId = asTaskId(args.task_id)
    const content = boundedText(args.content, MAX_COMMENT_CHARS)
    const ttlSec = asTtlSec(args.ttl_sec, 300)
    if (!taskId || !content || !ttlSec) return { ok: false, error: 'bad_request' }

    const authorization = await this.authorizeScope(`taskboard:task:${taskId}:comment`, ttlSec)
    if (!authorization.ok) return { ok: false, error: authorization.error, detail: authorization.detail }
    if (!this.apiToken) return { ok: false, error: 'taskboard_token_unavailable', authorization }

    const comment = await this.fetchJson(`/api/tasks/${taskId}/comments`, {}, {
      method: 'POST',
      body: JSON.stringify({ agent: this.agentId, content }),
    })
    return {
      ok: true,
      task_id: taskId,
      authorization,
      comment: isObject(comment) ? publicComment(comment) : comment,
    }
  }

  /**
   * Move a task through the SDLC lifecycle (task #13482 design §2).
   *
   * A Done close is metadata-free: the PATCH body carries `status` plus `reason` only, because
   * taskboard answers 422 done_close_cannot_change_task_metadata for any other field. A requested
   * note is therefore posted after a successful move through the comment endpoint under its own
   * comment lease, and a note failure is reported as comment_posted:false instead of a failed
   * close. Non-terminal moves keep the in-body comment the server already accepts.
   *
   * Args:
   *   args: Tool input. `task_id`, `status`, optional `reason`, `comment`, force flags, `ttl_sec`.
   *
   * Returns:
   * `{ ok: true, task_id, status, authorization, task }`, plus `comment_posted` (and `comment`
   * or `comment_error`) when a Done close asked for a note. The author of any note is always the
   * session identity; no tool argument can name another agent.
   */
  private async moveTask(args: Record<string, any>): Promise<Record<string, any>> {
    const taskId = asTaskId(args.task_id)
    const status = asStatus(args.status)
    const ttlSec = asTtlSec(args.ttl_sec, 300)
    const comment = optionalBoundedText(args.comment, MAX_COMMENT_CHARS)
    const reason = optionalBoundedText(args.reason, MAX_COMMENT_CHARS)
    if (!taskId || !status || !ttlSec) return { ok: false, error: 'bad_request' }

    const authorization = await this.authorizeScope(`taskboard:task:${taskId}:move`, ttlSec)
    if (!authorization.ok) return { ok: false, error: authorization.error, detail: authorization.detail }
    if (!this.apiToken) return { ok: false, error: 'taskboard_token_unavailable', authorization }

    // Closing a task is a metadata-free write (task #13482): taskboard answers 422
    // done_close_cannot_change_task_metadata when the Done body carries any field besides
    // status/reason, which is what the old single-call shape did whenever comment was given.
    // So a Done body is {status, reason?} and the caller's note is posted AFTER the move through
    // the comment endpoint. Non-terminal moves keep the in-body comment that the server accepts.
    const closeOnly = status === 'Done'
    const params: Record<string, string> = {}
    if (reason) params.reason = reason
    if (args.force_code_review === true) params.force_code_review = 'true'
    if (args.force_security_audit === true) params.force_security_audit = 'true'
    const patch: Record<string, any> = { status }
    if (reason && closeOnly) patch.reason = reason
    if (!closeOnly && comment) {
      patch.comment = comment
      patch.comment_agent = this.agentId
    }
    const task = await this.fetchJson(`/api/tasks/${taskId}`, params, {
      method: 'PATCH',
      body: JSON.stringify(patch),
    })
    const out: Record<string, any> = {
      ok: true,
      task_id: taskId,
      status,
      authorization,
      task: isObject(task) ? publicTaskDetail(task, false) : task,
    }
    if (closeOnly && comment) {
      // The move succeeded; a failed note must never report a failed close, because the caller
      // would retry the close and the comment endpoint is the only part that broke.
      const posted = await this.commentTask({ task_id: taskId, content: comment, ttl_sec: ttlSec })
        .catch(async (e: unknown) => taskboardFailure(e, await this.detailLimits()))
      if (posted.ok === true) {
        out.comment_posted = true
        out.comment = posted.comment
      } else {
        out.comment_posted = false
        out.comment_error = posted
      }
    }
    return out
  }

  /**
   * Attach a Forgejo pull-request reference to a task (task #13482).
   *
   * Args:
   *   args: Tool input. `task_id` is the task to write, `pr_url` the validated Forgejo
   *     pull-request URL, `ttl_sec` the optional authorization lease TTL.
   *
   * Returns:
   * On success `{ ok: true, task_id, source_ref, authorization, task }`. A URL that is not a
   * Forgejo pull-request reference is refused with `invalid_request` before authorization and
   * before any HTTP call; upstream failures propagate to the shared taskboardFailure classifier.
   */
  private async bindPullRequest(args: Record<string, any>): Promise<Record<string, any>> {
    const taskId = asTaskId(args.task_id)
    const ttlSec = asTtlSec(args.ttl_sec, 300)
    if (!taskId || !ttlSec) return { ok: false, error: 'bad_request' }

    const candidate = typeof args.pr_url === 'string' ? args.pr_url.trim() : ''
    if (!candidate || candidate.length > MAX_PR_URL_CHARS) return invalidRequest('pr_url', 'must_be_non_empty_bounded_string')
    // Validate before authorizing: a reference this tool would refuse must not spend a lease.
    const reference = validateForgejoPullRequestUrl(candidate, await this.pullRequestOrigins())
    if (!reference.ok) return invalidRequest('pr_url', reference.detail)

    const authorization = await this.authorizeScope(`taskboard:task:${taskId}:update`, ttlSec)
    if (!authorization.ok) return { ok: false, error: authorization.error, detail: authorization.detail }
    if (!this.apiToken) return { ok: false, error: 'taskboard_token_unavailable', authorization }

    const patched = await this.fetchJson(`/api/tasks/${taskId}`, {}, {
      method: 'PATCH',
      body: JSON.stringify({ source_ref: reference.value }),
    })
    const task = unwrapTicket(patched, 'task')
    const out: Record<string, any> = {
      ok: true,
      task_id: taskId,
      source_ref: reference.value,
      authorization,
      task: isObject(task) ? publicTaskDetail(task, false) : task,
    }
    // Origin-agent binding for verdict delivery: the registered origin is never a
    // caller field. The authenticated enrolled binder's own identity is the provisional origin;
    // the server task record's implementation agent ID is the authoritative origin, and the sink
    // resolves the two. A registration failure never fails the bind; it is surfaced so the
    // operator sees why verdicts may block.
    if (this.opts.verdictBindingSink) {
      const ref = forgejoPullRequestRef(reference.value)
      if (ref) {
        try {
          out.verdict_binding = await this.opts.verdictBindingSink({
            repo: `${ref.owner}/${ref.repo}`,
            pr: ref.number,
            originAgentId: this.agentId,
            ticket: String(taskId),
            assignmentAgentId: taskAssignmentAgentId(task),
            source: 'manual',
            actor: this.agentId,
          })
        } catch (err) {
          out.verdict_binding = { error: String((err as Error)?.message ?? err) }
        }
      }
    }
    return out
  }

  private async submitForReview(args: Record<string, any>): Promise<Record<string, any>> {
    const taskId = asTaskId(args.task_id)
    const ttlSec = asTtlSec(args.ttl_sec, 300)
    const summary = boundedText(args.summary_md ?? args.summary, MAX_COMMENT_CHARS)
    const roles = asReviewRoles(args.review_roles)
    const minApprovals = asMinApprovals(args.min_approvals)
    const branch = optionalBoundedText(args.branch, 240)
    const commitSha = optionalBoundedText(args.commit_sha, 80)
    const prUrl = optionalBoundedText(args.pr_url, 500)
    const expectedPr = prUrl ? /\/([A-Za-z0-9_.-]+)\/([A-Za-z0-9_.-]+)\/pulls?\/(\d+)(?:$|[?#])/.exec(prUrl) : null
    if (!taskId || !ttlSec || !summary || !roles || minApprovals === null) return { ok: false, error: 'bad_request' }

    const authorization = await this.authorizeScope(`taskboard:task:${taskId}:review-request`, ttlSec)
    if (!authorization.ok) return { ok: false, error: authorization.error, detail: authorization.detail }
    if (!this.apiToken) return { ok: false, error: 'taskboard_token_unavailable', authorization }

    const commentContent = [
      summary,
      branch ? `Branch: ${branch}` : '',
      commitSha ? `Commit: ${commitSha}` : '',
      prUrl ? `PR: ${prUrl}` : '',
      `Requested reviews: ${roles.join(', ')}`,
    ].filter(Boolean).join('\n\n')

    let comment: unknown
    if (args.add_comment !== false) {
      comment = await this.fetchJson(`/api/tasks/${taskId}/comments`, {}, {
        method: 'POST',
        body: JSON.stringify({ agent: this.agentId, content: commentContent }),
      })
    }

    let movedTask: unknown
    if (args.move_to_review !== false) {
      const params: Record<string, string> = { reason: summary }
      if (roles.includes('code-reviewer')) params.force_code_review = 'true'
      if (roles.includes('security-auditor')) params.force_security_audit = 'true'
      movedTask = await this.fetchJson(`/api/tasks/${taskId}`, params, {
        method: 'PATCH',
        body: JSON.stringify({ status: 'Review', ...(prUrl ? {source_ref: prUrl} : {}) }),
      })
    }


    const reviewRequests: Record<string, unknown>[] = []
    const reviewRequestConflicts: Record<string, unknown>[] = []
    const reviewRequestErrors: Record<string, unknown>[] = []
    if (args.create_review_requests !== false) {
      if (!this.v2ApiToken) {
        for (const role of roles) reviewRequestErrors.push({ role_key: role, error: 'taskboard_v2_token_unavailable' })
      } else for (const role of roles) {
        try {
          const request = await this.fetchJson(`/api/v2/tasks/${taskId}/review-requests`, {}, {
            method: 'POST',
            body: JSON.stringify({ role_key: role, ...(minApprovals !== undefined ? {min_approvals:minApprovals} : {}) }),
          })
          reviewRequests.push(isObject(request) ? publicReviewRequest(request) : { role_key: role, response: request })
        } catch (e) {
          const detail = partialFailure(e, true, await this.detailLimits())
          if (e instanceof TaskboardHttpError && e.status === 409) {
            // A Review transition can create the request. The canonical read is authority.
            const existing = await this.fetchJson(`/api/v2/tasks/${taskId}/review-requests`, {limit: String(MAX_LIMIT)})
              .then(body => extractRows(body, ['items', 'review_requests', 'requests', 'data']))
              .catch(() => [])
            const matches = existing.filter(row => isObject(row) && row.task_id === taskId && row.role_key === role
              && ['active', 'pending', 'satisfied'].includes(String(row.status))
              && Number(row.min_approvals ?? row.required_count) >= (minApprovals ?? 1)
              && (commitSha ? row.commit_sha === commitSha : !prUrl && row.commitless === true)
              && (!prUrl || (expectedPr && row.repo_owner === expectedPr[1] && row.repo_name === expectedPr[2] && row.pr_number === Number(expectedPr[3]))))
            if (matches.length === 1) reviewRequests.push(publicReviewRequest(matches[0]))
            else reviewRequestConflicts.push({ role_key: role, ...detail })
          } else {
            reviewRequestErrors.push({ role_key: role, ...detail })
          }
        }
      }
    }


    return {
      ok: reviewRequestErrors.length === 0 && reviewRequestConflicts.length === 0,
      task_id: taskId,
      authorization,
      comment: isObject(comment) ? publicComment(comment) : undefined,
      review_requests: reviewRequests,
      review_request_conflicts: reviewRequestConflicts,
      review_request_errors: reviewRequestErrors,
      moved_task: isObject(movedTask) ? publicTaskDetail(movedTask, false) : undefined,
    }
  }

  private async projectExists(name: string): Promise<boolean> {
    const check = async (budget?: EpicReadBudget) => {
      const pages = taskboardInventoryPages({ field: 'projects' }, budget?.policy.pageSize ?? MAX_PROJECT_LIMIT,
        params => {
          // Standalone legacy clients without a crawl policy can only make one request.
          if (!budget && params.revision) throw new EpicReadError('epic_read_configuration_required')
          return this.fetchJson('/api/projects', params, {}, budget)
        }, raw => {
          const rows = isObject(raw) ? raw.projects ?? raw.items ?? raw.data : raw
          if (!Array.isArray(rows) || !rows.every(isObject)) throw new EpicReadError('inventory_page_invalid')
          return rows
        })
      for await (const page of pages) {
        for (const row of page.rows) {
          if (typeof row.name !== 'string' || !row.name.trim()) throw new EpicReadError('inventory_page_invalid')
          if (row.name.trim().toLowerCase() === name.toLowerCase()) return true
        }
      }
      return false
    }
    return this.runtimeConfigResolver !== undefined || this.opts.epicReadLimits || this.opts.readEpicReadLimits
      ? this.readInventory(check) : check()
  }

  private async fetchEpicTasks(projectId: number, epicId: number, budget: EpicReadBudget): Promise<{ tasks: TaskboardTicket[]; total: number }> {
    // Public Taskboard caps /api/tasks at 1000, independently of the crawl policy.
    const pageSize = Math.min(1000, budget.policy.pageSize)
    // Configured crawl and aggregate request limits bound retries during concurrent edits.
    for (let attempt = 0; attempt < budget.maxCrawls; attempt++) {
      const tasks = new Map<number, TaskboardTicket>()
      let expectedTotal: number | undefined
      let changed = false
      for (let offset = 0;; offset += pageSize) {
        const page = await this.fetchJson('/api/tasks', {
          epic_id: String(epicId), limit: String(pageSize), offset: String(offset),
          sort_by: 'id', sort_order: 'asc', include_cancelled: 'true',
        }, {}, budget)
        if (!isObject(page) || !Array.isArray(page.tasks) || !Number.isSafeInteger(page.total) || page.total < 0
          || page.limit !== pageSize || page.offset !== offset || page.tasks.length > pageSize) {
          throw new EpicReadError('task_page_envelope_invalid')
        }
        for (const task of page.tasks) {
          if (!isObject(task) || inventoryId(task.epic_id) !== epicId) throw new EpicReadError('server_filter_ignored')
          if (inventoryId(task.project_id) === null) throw new EpicReadError('task_project_id_missing')
          if (inventoryId(task.project_id) !== projectId) throw new EpicReadError('task_project_mismatch')
          const id = inventoryId(task.id)
          if (id === null) throw new EpicReadError('task_id_invalid')
          tasks.set(id, task)
        }
        if (expectedTotal === undefined) expectedTotal = page.total
        else if (expectedTotal !== page.total) { changed = true; break }
        if (offset + page.tasks.length >= expectedTotal || page.tasks.length < pageSize) break
      }
      if (!changed && tasks.size === expectedTotal) return { tasks: [...tasks.values()], total: expectedTotal! }
      if (attempt + 1 === budget.maxCrawls) throw new EpicReadError(changed ? 'task_page_total_changed' : 'task_page_inconsistent')
    }
    throw new EpicReadError('task_page_inconsistent')
  }

  private async readPolicy(signal?: AbortSignal): Promise<TaskboardReadPolicy> {
    if (!this.runtimeConfigResolver) throw new TaskboardConfigError('taskboard_config_unavailable')
    let resolution
    try {
      resolution = await this.runtimeConfigResolver.config({
        requester: bindDirectRequester(this.agentId), key: TASKBOARD_READ_POLICY_KEY, signal, deadlineRequired: true,
      })
    } catch { throw new TaskboardConfigError('taskboard_config_unavailable') }
    if (!resolution.found || resolution.stale || resolution.fallback || resolution.migration_mode !== 'store') {
      throw new TaskboardConfigError('taskboard_config_unavailable')
    }
    return parseTaskboardReadPolicy(resolution.value)
  }

  private async fetchJson(path: string, params: Record<string, string> = {}, init: RequestInit = {}, budget?: EpicReadBudget): Promise<unknown> {
    const startedAt = performance.now()
    const requestTimeoutMs = this.runtimeConfigResolver !== undefined
      ? (await this.readPolicy(budget?.signal)).requestTimeoutMs : this.opts.timeoutMs
    // JavaScript timers accept only positive signed 32-bit millisecond durations.
    if (typeof requestTimeoutMs !== 'number' || !Number.isSafeInteger(requestTimeoutMs) || requestTimeoutMs <= 0 || requestTimeoutMs > 2_147_483_647) {
      throw new TaskboardConfigError('taskboard_config_invalid')
    }
    budget?.request()
    const remainingMs = Math.ceil(requestTimeoutMs - (performance.now() - startedAt))
    if (remainingMs <= 0) throw new DOMException('Taskboard request deadline expired', 'TimeoutError')
    const url = new URL(path, `${this.taskboardUrl}/`)
    for (const [key, value] of Object.entries(params)) url.searchParams.set(key, value)
    const headers = new Headers(init.headers)
    // The session identity is asserted here and nowhere else: fetchJson is the only taskboard
    // call site, the value is the core-held agentId, and set() overwrites whatever a caller
    // could have put in init.headers. Tool input never reaches it (task #13482 design §7).
    const agentHeader = agentIdHeaderValue(this.agentId)
    if (agentHeader) headers.set(AGENT_ID_HEADER, agentHeader)
    const token = path.startsWith('/api/v2/') ? this.v2ApiToken : this.apiToken
    if (!headers.has('authorization') && token) headers.set('authorization', `Bearer ${token}`)
    if (init.body && !headers.has('content-type')) headers.set('content-type', 'application/json')
    const res = await fetch(url, {
      ...init,
      headers,
      signal: budget ? AbortSignal.any([budget.signal, AbortSignal.timeout(remainingMs)]) : AbortSignal.timeout(remainingMs),
    })
    const method = String(init.method ?? 'GET').toUpperCase()
    const text = await readBoundedResponseText(res, configuredMaxResponseBytes(), method, url.pathname, budget)
    let parsed: unknown = undefined
    if (text.trim()) {
      try { parsed = JSON.parse(text) } catch { parsed = text.slice(0, 500) }
    }
    if (!res.ok) throw new TaskboardHttpError(res.status, parsed, method, url.pathname)
    budget?.check()
    return parsed
  }
}
