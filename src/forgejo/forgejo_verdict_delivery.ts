/**
 * Verdict delivery to the originating agent.
 *
 * A submitted review verdict (`review.approved` or `review.changes_requested`, signed by the
 * trusted bridge) must reach the agent that originated the work as ONE short directed
 * informational message — nothing else: no CTO copy, no acknowledgment, no fix/build admission,
 * no merge authority, no change to the code-review or security-audit sequencing.
 *
 * Three durable pieces live here, all on the queue Redis and all keyed by a fixed contract prefix
 * (`VERDICT_KEY_PREFIX`) so a registrar and the consumer meet on one key space:
 *
 * - The owner binding (`VerdictBindings`): environment + canonical repository + PR -> the
 *   originating agent. A binding is registered only from a trusted source (an authenticated
 *   enrolled principal at direct intake, an explicitly authorized enrolled assignment, or an
 *   authenticated manual registration such as `a2a_taskboard_bind_pr`); caller-supplied identity,
 *   shared logins and PR text are never trusted. A conflicting owner is a visible durable blocker,
 *   never a guessed delivery. Registration is atomic and idempotent: an identical provenance from
 *   the same owner (manual AND queue evidence for one owner) is a true no-op that never bumps the
 *   revision and never redelivers, and two competing registrations resolve to exactly one winner.
 *   Only an authorized handoff — a server-verified enrolled assignment superseding a provisional
 *   manual binder registration, applied through the compare-and-set `transferOwnership` — advances
 *   ownership; it bumps the revision and retains the history and the receipts.
 * - The verdict intent (`VerdictIntents`): one atomic claim per
 *   environment/repo/PR/native review id/head/verdict/binding revision. The same intent keeps one
 *   identity across retries and across the webhook and reconciliation paths; a redelivery after a
 *   crash before send retries the send (the receiver dedupes on the stable message identity), and
 *   a redelivery after the receipt is recorded does not send twice. Distinct reviews at the same
 *   head are distinct intents and all survive.
 * - The blockers: a PR-keyed reconciliation blocker for an unbound or conflicting owner, and a
 *   single terminal blocker when the bounded deliveries are spent. A blocker is durable and
 *   visible; delivery is never guessed around one.
 *
 * The transport is the verified directed A2A path (`a2a-channel.ts` publish call site, inbox
 * subject, `a2a_inbox_store.ts` receiver dedupe on (recipient, envelope id)). The sender seam is
 * injected so tests exercise the rule and the production entry point wires the real channel with a
 * stable message identity derived from the intent.
 */
import { createHash } from 'node:crypto'
import type { PrEvent } from './forgejo_review_trigger.ts'
import { verdictStateOf } from './forgejo_review_trigger.ts'
import type { RedisCall } from '../review/oneshot_review_intake.ts'

/** The fixed Redis key namespace of verdict delivery (a contract shared by registrar and consumer). */
export const VERDICT_KEY_PREFIX = 'a2a:verdict:'
/** Seconds in one day: a unit conversion, not a tunable. */
const DAY_SECONDS = 86_400
/** The sources a binding may come from: authenticated direct intake, authorized assignment, manual registration. */
export const BINDING_SOURCES = ['direct', 'delegated', 'manual'] as const
export type BindingSource = (typeof BINDING_SOURCES)[number]
/** Longest history and receipt list kept on a binding record (audit provenance, bounded). */
const HISTORY_MAX = 16
/** The agent id shape the authenticated identity layer accepts (the x-a2a-agent-id header class). */
export const AGENT_ID_RE = /^[a-z0-9-]{1,64}$/
/** The environment label shape (the settings schema class). */
const ENVIRONMENT_RE = /^[a-z0-9][a-z0-9_-]{0,31}$/

/** Whether `value` is a valid verdict-delivery environment label (the settings schema class). */
export function validVerdictEnvironment(value: string): boolean {
  return ENVIRONMENT_RE.test(value)
}
/** The canonical repository shape (owner/name). */
const REPO_RE = /^[A-Za-z0-9][A-Za-z0-9_.-]{0,99}\/[A-Za-z0-9][A-Za-z0-9_.-]{0,99}$/
/** The ticket number shape. */
const TICKET_RE = /^[0-9]{1,10}$/

/** One registered owner binding: who originates the work behind one PR in one environment. */
export type OwnerBinding = {
  environment: string
  /** The canonical repository (owner/name). */
  repo: string
  pr: number
  /** The originating agent: only ever an authenticated enrolled principal's identity. */
  originAgentId: string
  /** The ticket the work belongs to, or null. */
  ticket: string | null
  /** Bumped on every same-owner re-registration; part of the intent identity. */
  revision: number
  source: BindingSource
  /** The authenticated principal that registered this revision. */
  actor: string
  registeredAt: string
}

/** The input of one registration: the environment is added by the sink that owns the bus. */
export type BindingRegistration = {
  repo: string
  pr: number
  originAgentId: string
  ticket: string | null
  source: BindingSource
  actor: string
}

/** One stored verdict receipt: proof the directed message was accepted by the transport. */
export type VerdictReceipt = {
  verdict: 'APPROVED' | 'REQUEST_CHANGES'
  reviewId: number
  head: string
  to: string
  messageId: string
  deliveredAt: string
}

/** The stored binding record: the current binding plus its audit history and verdict receipts. */
export type BindingRecord = {
  binding: OwnerBinding
  history: Array<Pick<OwnerBinding, 'originAgentId' | 'revision' | 'source' | 'actor' | 'registeredAt'>>
  receipts: VerdictReceipt[]
}

/** The resolution of a binding lookup. */
export type BindingResolution =
  | { kind: 'binding', record: BindingRecord }
  | { kind: 'conflict', candidates: Array<Pick<OwnerBinding, 'environment' | 'repo' | 'pr' | 'originAgentId' | 'revision'>> }
  | null

/** The outcome of one registration attempt. */
export type RegistrationOutcome = 'registered' | 'duplicate' | 'conflict'
/** The outcome of one ownership advance: the CAS-authorized transition moved the owner. */
export type BindingAdvanceOutcome = RegistrationOutcome | 'transferred'

/** A blocker record: the visible durable reason a verdict was not delivered (or is owed). */
export type VerdictBlocker = {
  kind: 'owner_unbound' | 'owner_conflict' | 'owner_ambiguous' | 'delivery_blocked'
  environment: string
  repo: string
  pr: number
  detail: string
  at: string
}

/** The identity of one verdict intent, in the field order of the contract. */
export type VerdictIntent = {
  environment: string
  repo: string
  pr: number
  reviewId: number
  head: string
  verdict: 'APPROVED' | 'REQUEST_CHANGES'
  revision: number
}

/** One directed informational message to send. */
export type VerdictSend = {
  to: string
  body: string
  /** The stable transport message identity (the receiver dedupes on it across retries). */
  messageId: string
}

/** The result of one send: the transport accepted it, or the typed reason it did not. */
export type VerdictSendResult = { ok: true } | { ok: false, error: string }

/** The send seam: the production wiring is the verified directed A2A channel; tests inject a fake. */
export type VerdictSender = (message: VerdictSend) => Promise<VerdictSendResult>

/** One Redis command: name and string arguments (the queue client's shape). */
export type VerdictRedisCall = RedisCall

function isoUtc(now: () => number): string {
  return new Date(now()).toISOString()
}

/** The canonical form of a repository full name: trimmed and shape-validated, or null. */
export function canonicalRepo(repo: unknown): string | null {
  if (typeof repo !== 'string') return null
  const trimmed = repo.trim()
  return REPO_RE.test(trimmed) ? trimmed : null
}

/** The binding key of one environment/repo/PR. */
export function bindingKey(environment: string, repo: string, pr: number): string {
  return `${VERDICT_KEY_PREFIX}binding:${environment}:${repo}|${pr}`
}

/**
 * The owner-claim key of one environment/repo/PR: a small standalone key carrying the current
 * owner's agent id, so the registration decision is an exact string comparison inside one atomic
 * Lua script instead of a JSON parse. Written and compared together with the record by the same
 * scripts; the record alone is never the decision input.
 */
export function ownerClaimKey(environment: string, repo: string, pr: number): string {
  return `${bindingKey(environment, repo, pr)}:owner`
}

/** The conflict-marker key of one environment/repo/PR: the durable record that owners compete. */
export function conflictMarkerKey(environment: string, repo: string, pr: number): string {
  return `${bindingKey(environment, repo, pr)}:conflict`
}

/** The intent key of one verdict: unique across environment/repo/PR/native review id/head/verdict/binding revision. */
export function intentKey(intent: VerdictIntent): string {
  return `${VERDICT_KEY_PREFIX}intent:${intent.environment}:${intent.repo}|${intent.pr}|${intent.reviewId}|${intent.head}|${intent.verdict}|r${intent.revision}`
}

/** The PR-keyed reconciliation blocker key of one environment/repo/PR. */
export function unboundBlockerKey(environment: string, repo: string, pr: number): string {
  return `${VERDICT_KEY_PREFIX}unbound:${environment}:${repo}|${pr}`
}

/** The terminal blocker key of one intent. */
export function terminalBlockerKey(intent: VerdictIntent): string {
  return `${VERDICT_KEY_PREFIX}blocked:${intentKey(intent)}`
}

/**
 * The stable transport message identity of one intent: the same intent always produces the same
 * bounded id, so the receiver dedupes a retry after a crash between send and receipt.
 */
export function transportMessageId(intent: VerdictIntent): string {
  return `verdict-${createHash('sha256').update(intentKey(intent)).digest('hex').slice(0, 32)}`
}

/** The short directed message body: repo/PR, head, review id and link, ticket and verdict. */
export function verdictBody(opts: {
  verdict: 'APPROVED' | 'REQUEST_CHANGES'
  repo: string
  pr: number
  head: string
  reviewId: number
  ticket: string | null
  forgejoUrl: string
}): string {
  const base = opts.forgejoUrl.replace(/\/+$/, '')
  const link = `${base}/${opts.repo}/pulls/${opts.pr}`
  const ticket = opts.ticket ? `ticket #${opts.ticket}` : 'no ticket'
  return `review verdict ${opts.verdict}: ${opts.repo}#${opts.pr} at ${opts.head} (review ${opts.reviewId}, ${ticket}) ${link}#pullrequestreview-${opts.reviewId}`
}

/** The verdict an intent carries, from its event type, or null. */
export function intentVerdict(event: PrEvent): VerdictIntent['verdict'] | null {
  return verdictStateOf(event.eventType)
}

/** Validate one registration input; throws when a value is not a trusted, bounded shape. */
function validateRegistration(reg: BindingRegistration): void {
  if (!BINDING_SOURCES.includes(reg.source)) throw new Error('invalid_binding_source')
  if (canonicalRepo(reg.repo) === null) throw new Error('invalid_binding_repo')
  if (!Number.isSafeInteger(reg.pr) || (reg.pr as number) < 1) throw new Error('invalid_binding_pr')
  if (!AGENT_ID_RE.test(reg.originAgentId)) throw new Error('invalid_binding_origin_agent')
  if (!AGENT_ID_RE.test(reg.actor)) throw new Error('invalid_binding_actor')
  if (reg.ticket !== null && !TICKET_RE.test(reg.ticket)) throw new Error('invalid_binding_ticket')
}

/** The record TTL of every binding-store key, in seconds (one year; a contract constant). */
const RECORD_TTL_SECONDS = 365 * DAY_SECONDS

/**
 * The atomic registration decision, one Lua script over the owner-claim key:
 *   - no claim yet: claim the owner key (NX) and write the first revision of the record;
 *   - the same owner already holds the claim: a true no-op (identical provenance never bumps the
 *     revision and never redelivers);
 *   - a different owner holds the claim: atomically write the conflict marker and the PR-keyed
 *     conflict blocker; the first binding stays and the delivery is never guessed.
 * KEYS: [record, ownerClaim, conflictMarker, blocker]. ARGV: [ttl, recordJson, owner, markerJson, blockerJson].
 * Replies: 1 registered, 0 duplicate (no-op), -1 conflict, 2 lost the NX race (caller re-reads).
 */
export const BINDING_REGISTER_SCRIPT = `-- verdict-binding-register-v1
local cur = redis.call('GET', KEYS[2])
if cur == false then
  if redis.call('SET', KEYS[2], ARGV[3], 'EX', ARGV[1], 'NX') then
    redis.call('SET', KEYS[1], ARGV[2], 'EX', ARGV[1])
    if redis.call('EXISTS', KEYS[3]) == 0 then redis.call('DEL', KEYS[4]) end
    return 1
  end
  return 2
end
if cur == ARGV[3] then
  return 0
end
local marker = cjson.decode(ARGV[4])
local previous = cjson.decode(redis.call('GET', KEYS[1])).binding
table.insert(marker.candidates, 1, { environment = previous.environment, repo = previous.repo,
  pr = previous.pr, originAgentId = cur, revision = previous.revision })
local blocker = cjson.decode(ARGV[5])
blocker.detail = cjson.encode(marker.candidates)
redis.call('SET', KEYS[3], cjson.encode(marker), 'EX', ARGV[1])
redis.call('SET', KEYS[4], cjson.encode(blocker), 'EX', ARGV[1])
return -1`

/**
 * The atomic authorized handoff: compare-and-set on the owner-claim key. The transition applies
 * only while the current owner is exactly the expected one; it bumps the revision, retains the
 * prior revision in the history and keeps the receipts. Any other state (unbound, or the owner
 * moved under it) changes nothing.
 * KEYS: [record, ownerClaim]. ARGV: [ttl, expectedOwner, newOwner, ticket, source, actor, registeredAt].
 * Replies: 1 transferred, -1 not the expected owner, 0 unbound.
 */
export const BINDING_TRANSFER_SCRIPT = `-- verdict-binding-transfer-v1
local cur = redis.call('GET', KEYS[2])
if cur == false then return 0 end
if cur ~= ARGV[2] then return -1 end
local rec = cjson.decode(redis.call('GET', KEYS[1]))
if type(rec.history) ~= 'table' then rec.history = {} end
table.insert(rec.history, { originAgentId = rec.binding.originAgentId, revision = rec.binding.revision, source = rec.binding.source, actor = rec.binding.actor, registeredAt = rec.binding.registeredAt })
if #rec.history > 16 then
  local trimmed = {}
  for i = #rec.history - 15, #rec.history do trimmed[#trimmed + 1] = rec.history[i] end
  rec.history = trimmed
end
rec.binding.originAgentId = ARGV[3]
rec.binding.revision = rec.binding.revision + 1
if ARGV[4] ~= '' then rec.binding.ticket = ARGV[4] end
rec.binding.source = ARGV[5]
rec.binding.actor = ARGV[6]
rec.binding.registeredAt = ARGV[7]
redis.call('SET', KEYS[1], cjson.encode(rec), 'EX', ARGV[1])
redis.call('SET', KEYS[2], ARGV[3], 'EX', ARGV[1])
return 1`

/**
 * The atomic receipt append on the binding record (bounded to the last 16). The receipt is audit
 * provenance on the same durable record; appending it inside one script keeps a concurrent
 * registration or handoff from losing it.
 * Refresh both keys together so the owner claim cannot expire before its receipt history.
 * KEYS: [record, owner]. ARGV: [ttl, receiptJson]. Replies: 1 appended, 0 no matching claim.
 */
export const BINDING_RECEIPT_SCRIPT = `-- verdict-binding-receipt-v1
local raw = redis.call('GET', KEYS[1])
if raw == false then return 0 end
local rec = cjson.decode(raw)
if redis.call('GET', KEYS[2]) ~= rec.binding.originAgentId then return 0 end
if type(rec.receipts) ~= 'table' then rec.receipts = {} end
table.insert(rec.receipts, cjson.decode(ARGV[2]))
if #rec.receipts > 16 then
  local trimmed = {}
  for i = #rec.receipts - 15, #rec.receipts do trimmed[#trimmed + 1] = rec.receipts[i] end
  rec.receipts = trimmed
end
redis.call('SET', KEYS[1], cjson.encode(rec), 'EX', ARGV[1])
redis.call('EXPIRE', KEYS[2], ARGV[1])
return 1`

/** The number of times {@link VerdictBindings.register} retries after losing the claim NX race. */
const REGISTER_RACE_RETRIES = 3

/**
 * The durable owner bindings on the queue Redis: register (trusted sources only, atomic and
 * idempotent), the CAS-authorized ownership handoff, resolve, and the visible durable blockers a
 * conflicting or ambiguous owner produces.
 */
export class VerdictBindings {
  private readonly call: VerdictRedisCall
  private readonly now: () => number

  constructor(options: { call: VerdictRedisCall, now?: () => number }) {
    this.call = options.call
    this.now = options.now ?? Date.now
  }

  /**
   * Register one binding, atomically and idempotently.
   *
   * The first registration claims the owner key and writes revision 1. A re-registration by the
   * SAME owner is a true no-op: identical provenance never bumps the revision (the revision is
   * part of the intent identity, so a bump would redeliver the same verdict) and never rewrites
   * the record — manual AND queue evidence for one owner therefore deliver exactly once.
   *
   * A registration by a DIFFERENT owner is a conflict: the whole decision runs in one atomic
   * script, so two competing registrations resolve to exactly one winner; the first binding
   * stays, the conflict marker and the PR-keyed conflict blocker are written, and the delivery
   * is never guessed. Ownership advances only through {@link transferOwnership}.
   */
  async register(environment: string, reg: BindingRegistration): Promise<RegistrationOutcome> {
    validateRegistration(reg)
    if (!ENVIRONMENT_RE.test(environment)) throw new Error('invalid_binding_environment')
    const key = bindingKey(environment, reg.repo, reg.pr)
    const at = isoUtc(this.now)
    const record: BindingRecord = {
      binding: {
        environment,
        repo: reg.repo,
        pr: reg.pr,
        originAgentId: reg.originAgentId,
        ticket: reg.ticket,
        revision: 1,
        source: reg.source,
        actor: reg.actor,
        registeredAt: at,
      },
      history: [],
      receipts: [],
    }
    const marker = {
      kind: 'owner_conflict',
      environment,
      repo: reg.repo,
      pr: reg.pr,
      incoming: { originAgentId: reg.originAgentId, source: reg.source, actor: reg.actor, at },
      candidates: [pickConflict(record.binding)],
      at,
    }
    const blockerSeed: VerdictBlocker = {
      kind: 'owner_conflict',
      environment,
      repo: reg.repo,
      pr: reg.pr,
      detail: JSON.stringify({ incoming: marker.incoming }),
      at,
    }
    for (let attempt = 0; attempt < REGISTER_RACE_RETRIES; attempt++) {
      const reply = await this.call('EVAL', [
        BINDING_REGISTER_SCRIPT, '4',
        key, ownerClaimKey(environment, reg.repo, reg.pr), conflictMarkerKey(environment, reg.repo, reg.pr), unboundBlockerKey(environment, reg.repo, reg.pr),
        String(RECORD_TTL_SECONDS), JSON.stringify(record), reg.originAgentId, JSON.stringify(marker), JSON.stringify(blockerSeed),
      ])
      const code = Number(reply)
      if (code === 1) return 'registered'
      if (code === 0) return 'duplicate'
      if (code === -1) return 'conflict'
      // code 2: defensive. Under a real server the script is atomic and this reply cannot occur;
      // a non-atomic executor could lose the claim NX to a concurrent writer. Re-read and retry
      // the whole atomic decision against the committed state instead of guessing the outcome.
    }
    const resolution = await this.resolve(environment, reg.repo, reg.pr)
    if (resolution?.kind === 'conflict') return 'conflict'
    return 'duplicate'
  }

  /**
   * The CAS-authorized ownership handoff: the ONLY path that advances ownership. It applies only
   * while the current owner is exactly `expectedOwnerAgentId` (the authorized precondition),
   * bumps the revision, retains the prior revision in the history and keeps the receipts.
   *
   * @returns `transferred`, `not_owner` (the owner moved under the caller) or `unbound`.
   */
  async transferOwnership(environment: string, expectedOriginAgentId: string, reg: BindingRegistration): Promise<'transferred' | 'not_owner' | 'unbound'> {
    validateRegistration(reg)
    if (!AGENT_ID_RE.test(expectedOriginAgentId)) throw new Error('invalid_binding_expected_owner')
    if (!ENVIRONMENT_RE.test(environment)) throw new Error('invalid_binding_environment')
    const reply = await this.call('EVAL', [
      BINDING_TRANSFER_SCRIPT, '2',
      bindingKey(environment, reg.repo, reg.pr), ownerClaimKey(environment, reg.repo, reg.pr),
      String(RECORD_TTL_SECONDS), expectedOriginAgentId, reg.originAgentId, reg.ticket ?? '', reg.source, reg.actor, isoUtc(this.now),
    ])
    const code = Number(reply)
    if (code === 1) return 'transferred'
    if (code === -1) return 'not_owner'
    return 'unbound'
  }

  /** The binding record of one environment/repo/PR, the conflict marker, or null when unbound. */
  async resolve(environment: string, repo: string, pr: number): Promise<BindingResolution> {
    const markerRaw = await this.call('GET', [conflictMarkerKey(environment, repo, pr)])
    if (typeof markerRaw === 'string' && markerRaw) {
      try {
        const marker = JSON.parse(markerRaw)
        if (marker.kind === 'owner_conflict' && Array.isArray(marker.candidates)) {
          return { kind: 'conflict', candidates: marker.candidates }
        }
      } catch { /* A damaged marker still denotes a conflict. */ }
      return { kind: 'conflict', candidates: [] }
    }
    const raw = await this.call('GET', [bindingKey(environment, repo, pr)])
    if (typeof raw !== 'string' || !raw) return null
    let parsed: Record<string, unknown>
    try {
      parsed = JSON.parse(raw) as Record<string, unknown>
    } catch {
      return null
    }
    if (parsed.conflict) return parsed.conflict as BindingResolution
    const record = parsed as unknown as BindingRecord
    if (!record.binding || record.binding.originAgentId === undefined) return null
    return { kind: 'binding', record: { ...record, history: Array.isArray(record.history) ? record.history : [], receipts: Array.isArray(record.receipts) ? record.receipts : [] } }
  }

  /** Append one verdict receipt to the binding record (the work record); atomic and bounded. */
  async recordReceipt(environment: string, repo: string, pr: number, receipt: VerdictReceipt): Promise<void> {
    try {
      await this.call('EVAL', [BINDING_RECEIPT_SCRIPT, '2',
        bindingKey(environment, repo, pr), ownerClaimKey(environment, repo, pr),
        String(RECORD_TTL_SECONDS), JSON.stringify(receipt)])
    } catch {
      // The receipt is audit provenance: a failed append never fails the delivered send.
    }
  }

  /**
   * Write a visible durable owner blocker (conflict or ambiguity) for one environment/repo/PR.
   * The blocker is the operator-visible reason a verdict was not delivered; it is never a
   * delivery decision.
   */
  async writeOwnerBlocker(environment: string, repo: string, pr: number, kind: 'owner_conflict' | 'owner_ambiguous', detail: unknown): Promise<void> {
    const blocker: VerdictBlocker = {
      kind,
      environment,
      repo,
      pr,
      detail: typeof detail === 'string' ? detail : JSON.stringify(detail),
      at: isoUtc(this.now),
    }
    await this.call('SET', [unboundBlockerKey(environment, repo, pr), JSON.stringify(blocker), 'EX', String(RECORD_TTL_SECONDS)])
  }

}

/**
 * Advance the owner binding of one environment/repo/PR from a verified producer registration:
 *
 * - unbound: register (the atomic first claim);
 * - the same owner: register again — the atomic script makes it a true no-op, so manual AND
 *   queue evidence for one owner never redeliver;
 * - a provisional manual binder registration superseded by a server-verified enrolled
 *   assignment (`assignmentVerified`): the CAS-authorized handoff advances ownership to the
 *   assignment and retains the history and the receipts;
 * - anything else that disagrees: the competing registration path, which resolves the conflict
 *   atomically and writes the visible durable blocker.
 */
export async function advanceOwnerBinding(
  bindings: VerdictBindings,
  environment: string,
  reg: BindingRegistration,
  opts: { assignmentVerified: boolean },
): Promise<BindingAdvanceOutcome> {
  const resolution = await bindings.resolve(environment, reg.repo, reg.pr)
  if (resolution === null) return bindings.register(environment, reg)
  if (resolution.kind === 'conflict') return 'conflict'
  if (resolution.record.binding.originAgentId === reg.originAgentId) return bindings.register(environment, reg)
  if (opts.assignmentVerified && resolution.record.binding.source === 'manual') {
    const outcome = await bindings.transferOwnership(environment, resolution.record.binding.originAgentId, reg)
    if (outcome === 'transferred') return 'transferred'
  }
  return bindings.register(environment, reg)
}

/**
 * The direct-work producer of one environment: the authenticated enrolled principal that binds
 * a PR (`a2a_taskboard_bind_pr`). The server's implementation assignment identifies its owner.
 * A missing or invalid owner produces a durable blocker even when the binder is authenticated.
 */
export type DirectBindingProducer = {
  registerDirect(input: {
    repo: string
    pr: number
    ticket: string | null
    /** The authenticated session identity of the principal performing the registration. */
    binderAgentId: string
    /** The task record's enrolled assignment agent, when the server task record names one. */
    assignmentAgentId: string | null
  }): Promise<BindingAdvanceOutcome | 'blocked_assignment_unknown'>
}

/** Build the direct-work producer over one queue-Redis call surface and one environment. */
export function createDirectBindingProducer(call: VerdictRedisCall, environment: string): DirectBindingProducer {
  const bindings = new VerdictBindings({ call })
  return {
    async registerDirect(input) {
      const assignment = typeof input.assignmentAgentId === 'string' && AGENT_ID_RE.test(input.assignmentAgentId)
        ? input.assignmentAgentId
        : null
      if (!assignment) {
        await bindings.writeOwnerBlocker(environment, input.repo, input.pr, 'owner_ambiguous',
          'Taskboard has no verified implementation identity for this PR binding')
        return 'blocked_assignment_unknown'
      }
      return advanceOwnerBinding(bindings, environment, {
        repo: input.repo,
        pr: input.pr,
        originAgentId: assignment,
        ticket: input.ticket,
        source: 'manual',
        actor: input.binderAgentId,
      }, { assignmentVerified: true })
    },
  }
}

/**
 * The durable verdict intents and blockers: the atomic claim, the delivered receipt, the
 * PR-keyed unbound blocker and the single terminal blocker.
 */
export class VerdictIntents {
  private readonly call: VerdictRedisCall
  private readonly now: () => number

  constructor(options: { call: VerdictRedisCall, now?: () => number }) {
    this.call = options.call
    this.now = options.now ?? Date.now
  }

  /**
   * Claim one intent.
   *
   * Returns:
   *   `claimed` when this call claimed it (send now), `retry` when an earlier attempt claimed it
   *   but never recorded a receipt (a crash before or after send: send again, the receiver
   *   dedupes on the stable message identity), or `delivered` when the receipt is already
   *   recorded (never send twice).
   */
  async claim(intent: VerdictIntent, recordTtlDays: number): Promise<'claimed' | 'retry' | 'delivered'> {
    const key = intentKey(intent)
    const claimed: Record<string, unknown> = { status: 'claimed', claimedAt: isoUtc(this.now), messageId: transportMessageId(intent) }
    const written = await this.call('SET', [key, JSON.stringify(claimed), 'EX', String(recordTtlDays * DAY_SECONDS), 'NX'])
    if (written === 'OK') return 'claimed'
    const raw = await this.call('GET', [key])
    if (typeof raw !== 'string' || !raw) return 'claimed' // the claim expired between SET NX and GET: claim it now
    let parsed: Record<string, unknown>
    try {
      parsed = JSON.parse(raw) as Record<string, unknown>
    } catch {
      return 'retry'
    }
    return parsed.status === 'delivered' ? 'delivered' : 'retry'
  }

  /** Record the delivered receipt of one claimed intent (the transport accepted it; not an inbox read proof). */
  async recordDelivered(intent: VerdictIntent, receipt: { to: string, deliveredAt: string }, recordTtlDays: number): Promise<void> {
    const record: Record<string, unknown> = {
      status: 'delivered',
      claimedAt: isoUtc(this.now),
      messageId: transportMessageId(intent),
      verdict: intent.verdict,
      reviewId: intent.reviewId,
      head: intent.head,
      to: receipt.to,
      deliveredAt: receipt.deliveredAt,
    }
    await this.call('SET', [intentKey(intent), JSON.stringify(record), 'EX', String(recordTtlDays * DAY_SECONDS)])
  }

  /** The PR-keyed reconciliation blocker of an unbound owner: visible, durable, never a guessed delivery. */
  async writeUnboundBlocker(environment: string, repo: string, pr: number, detail: string): Promise<void> {
    const blocker: VerdictBlocker = { kind: 'owner_unbound', environment, repo, pr, detail, at: isoUtc(this.now) }
    await this.call('SET', [unboundBlockerKey(environment, repo, pr), JSON.stringify(blocker), 'EX', String(365 * DAY_SECONDS), 'NX'])
  }

  /** The single durable terminal blocker of one intent when the bounded deliveries are spent. */
  async writeTerminalBlocker(intent: VerdictIntent, detail: string): Promise<void> {
    const blocker: VerdictBlocker = {
      kind: 'delivery_blocked',
      environment: intent.environment,
      repo: intent.repo,
      pr: intent.pr,
      detail,
      at: isoUtc(this.now),
    }
    await this.call('SET', [terminalBlockerKey(intent), JSON.stringify(blocker), 'EX', String(365 * DAY_SECONDS)])
  }

  /** The stored value of one key, for tests and the reconciliation read. */
  async read(key: string): Promise<Record<string, unknown> | null> {
    const raw = await this.call('GET', [key])
    if (typeof raw !== 'string' || !raw) return null
    try {
      return JSON.parse(raw) as Record<string, unknown>
    } catch {
      return null
    }
  }
}

function pickConflict(binding: OwnerBinding): { environment: string, repo: string, pr: number, originAgentId: string, revision: number } {
  return { environment: binding.environment, repo: binding.repo, pr: binding.pr, originAgentId: binding.originAgentId, revision: binding.revision }
}
