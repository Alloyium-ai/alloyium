/**
 * One FORGEJO_EVENTS verdict message of the Forgejo event consumer: the isolated
 * verdict consumption from the existing signed event feed. No second webhook, no change to the
 * review dispatch filter: the review consumer keeps its durable identity and its filter subjects,
 * and this handler reads its own durable on the same signed subjects (`review.approved`,
 * `review.changes_requested`) with the same trust rule.
 *
 * Order (each step decides before the next one runs):
 * 1. Decode. A payload that is not a forgejo.event.v1 JSON object is terminated.
 * 2. Trust (`forgejo_event_trust.ts`): the trusted bridge key verifies the signature and the
 *    subject equals the subject of the body's repository, PR and event type.
 * 3. The verdict parse: only the two submitted verdict types; every other type is acked unread.
 * 4. The verdict rule on the payload (`forgejo_verdict_delivery.ts` + the trigger scope).
 * 5. The PR and the submitted review reread from Forgejo: the verdict must be the current full
 *    head's, APPROVED or REQUEST_CHANGES, not dismissed, not stale, by the configured reviewer.
 *    A delayed delivery is revalidated exactly like this on every delivery.
 * 6. The active owner binding (environment + canonical repo + PR). Unbound or conflicting: a
 *    visible durable blocker, never a guessed delivery.
 * 7. The intent claim, the one directed send and the receipt.
 *
 * Delivery (JetStream explicit ack, the same contract as the review consumer):
 * - `ack`: handled, skipped, untrusted or already delivered.
 * - `nak` with a delay: a Forgejo read, the binding read or the send failed; bounded by
 *   max_deliver and the same backoff.
 * - `term`: the payload is unusable, or the deliveries are spent; the terminal blocker is written
 *   first, so the failure is visible and durable.
 */
import type { Outcome, LogFn } from './forgejo_event_consumer_handler.ts'
import { backoffMs } from './forgejo_event_consumer_handler.ts'
import { decodeEnvelope, globMatch, verdictEventOf, type PrEvent, type TriggerScope } from './forgejo_review_trigger.ts'
import { verdictFreshSkip, type ForgejoReader } from './forgejo_review_state.ts'
import { prEventSubject, signatureProblem, type Signers } from './forgejo_event_trust.ts'
import {
  intentKey, transportMessageId, verdictBody, intentVerdict,
  type VerdictIntent, type VerdictBindings, type VerdictIntents, type VerdictSender,
} from './forgejo_verdict_delivery.ts'

/** One message: its subject and its payload. */
export type VerdictMessage = { subject: string, data: Uint8Array }

/** The settings one verdict message is handled with (the revision in force at that moment). */
export type VerdictHandlerSettings = {
  scope: TriggerScope
  repos: readonly string[]
  subjectPrefix: string
  /** The deployment environment the binding and the intent are namespaced by. */
  environment: string
  /** The Forgejo base URL the message body links to. */
  forgejoUrl: string
  recordTtlDays: number
  maxDeliver: number
  retry: { baseSeconds: number, maxSeconds: number }
}

/** The clients one verdict message is handled with. */
export type VerdictHandlerDeps = {
  forgejo: ForgejoReader
  signers: () => Promise<Signers>
  bindings: VerdictBindings
  intents: VerdictIntents
  sender: VerdictSender
  log: LogFn
  /** Counts one refused message by reason code and returns the new total. */
  count: (code: string) => number
}

/** Why a message is not trusted, or null. Never throws. */
async function trustProblem(message: VerdictMessage, envelope: Record<string, unknown>, settings: VerdictHandlerSettings, deps: VerdictHandlerDeps): Promise<string | null> {
  const problem = await signatureProblem(envelope, await deps.signers())
  if (problem !== null) return problem
  const parsed = verdictEventOf(envelope)
  if ('code' in parsed) return null
  const { repo, pr, eventType } = parsed.event
  return message.subject === prEventSubject(settings.subjectPrefix, repo, pr, eventType) ? null : 'subject_mismatch'
}

/** Why a verdict event asks for no delivery, or null when it does (the payload-level rule). */
export function verdictSkip(event: PrEvent, scope: TriggerScope): string | null {
  if (!scope.repos.some((pattern) => globMatch(pattern, event.repo))) return 'repo_not_configured'
  if (scope.excludeRepos.some((pattern) => globMatch(pattern, event.repo))) return 'repo_excluded'
  if (event.merged === null || event.draft === null || event.state === null) return 'pr_fields_missing'
  if (event.merged) return 'pr_merged'
  if (event.state !== 'open') return 'pr_closed'
  if (event.draft) return 'pr_draft'
  if (event.head === null) return 'head_invalid'
  const review = event.review
  if (review === null || review.id === null || review.reviewer === null || review.dismissed === null || review.stale === null) return 'review_fields_missing'
  if (review.reviewer !== scope.codeReviewerLogin && review.reviewer !== scope.securityAuditorLogin) return 'reviewer_not_configured'
  if (review.dismissed) return 'review_dismissed'
  if (review.stale) return 'review_stale'
  if (review.commitId !== event.head) return 'review_not_at_head'
  return null
}

/**
 * Handle one verdict message.
 *
 * Args:
 *   message: The message subject and payload.
 *   delivered: The JetStream delivery count of this message (1 on the first delivery).
 *   settings: The settings revision in force.
 *   deps: The Forgejo reader, the trusted keys, the binding/intent stores, the sender, the log and the counter.
 *
 * Returns:
 *   The outcome for JetStream.
 */
export async function handleVerdictEvent(message: VerdictMessage, delivered: number, settings: VerdictHandlerSettings, deps: VerdictHandlerDeps): Promise<Outcome> {
  const decoded = decodeEnvelope(message.data)
  if ('code' in decoded) {
    deps.log('warn', 'verdict_unusable', { code: decoded.code, subject: message.subject })
    return { action: 'term', code: decoded.code }
  }
  const untrusted = await trustProblem(message, decoded.envelope, settings, deps)
  if (untrusted !== null) {
    deps.log('warn', 'verdict_untrusted', { code: untrusted, subject: message.subject, count: deps.count(untrusted) })
    return { action: 'ack', code: untrusted }
  }
  const parsed = verdictEventOf(decoded.envelope)
  if ('code' in parsed) {
    if (parsed.code === 'event_type_ignored') return { action: 'ack', code: parsed.code }
    deps.log('warn', 'verdict_unusable', { code: parsed.code, subject: message.subject })
    return { action: 'term', code: parsed.code }
  }
  const event = parsed.event
  if (!settings.repos.includes(event.repo)) return skipped('verdict_repo_not_enrolled', event, deps.log)
  const skip = verdictSkip(event, settings.scope)
  if (skip !== null) return skipped(skip, event, deps.log)
  try {
    const outcome = await deliver(event, delivered, settings, deps)
    return outcome
  } catch (err) {
    return failed(err, event, delivered, settings, deps)
  }
}

async function deliver(event: PrEvent, delivered: number, settings: VerdictHandlerSettings, deps: VerdictHandlerDeps): Promise<Outcome> {
  // 5. The reread: a delayed delivery is revalidated against the current native state every time.
  const pull = await deps.forgejo.pull(event.repo, event.pr)
  const review = pull !== null ? await deps.forgejo.review(event.repo, event.pr, event.review?.id as number) : null
  const fresh = verdictFreshSkip(event, pull, review, settings.scope)
  if (fresh !== null) return skipped(fresh, event, deps.log)
  // 6. The active owner binding: revalidated on every delivery; never guessed.
  const resolution = await deps.bindings.resolve(settings.environment, event.repo, event.pr)
  if (resolution === null) {
    await deps.intents.writeUnboundBlocker(settings.environment, event.repo, event.pr,
      `awaiting owner for native review ${event.review?.id} on ${event.head}`)
    deps.log('warn', 'verdict_owner_unbound', { repo: event.repo, pr: event.pr, environment: settings.environment, count: deps.count('owner_unbound') })
    // PR publication and owner registration travel independently. Retain a current
    // verdict if it reaches this durable before the corresponding intake result.
    if (delivered >= settings.maxDeliver) return { action: 'term', code: 'owner_unbound' }
    return { action: 'nak', code: 'owner_unbound', delayMs: backoffMs(settings.retry, delivered) }
  }
  if (resolution.kind === 'conflict') {
    deps.log('error', 'verdict_owner_conflict', { repo: event.repo, pr: event.pr, environment: settings.environment, candidates: resolution.candidates.length, count: deps.count('owner_conflict') })
    return { action: 'ack', code: 'owner_conflict' }
  }
  const binding = resolution.record.binding
  // 7. The intent: unique across environment/repo/PR/native review id/head/verdict/binding revision.
  const verdict = intentVerdict(event)
  if (verdict === null) return skipped('event_type_ignored', event, deps.log)
  const intent: VerdictIntent = {
    environment: settings.environment,
    repo: event.repo,
    pr: event.pr,
    reviewId: event.review?.id as number,
    head: event.head as string,
    verdict,
    revision: binding.revision,
  }
  const claim = await deps.intents.claim(intent, settings.recordTtlDays)
  if (claim === 'delivered') {
    deps.log('debug', 'verdict_duplicate', { repo: event.repo, pr: event.pr, review_id: intent.reviewId, verdict })
    return { action: 'ack', code: 'verdict_duplicate' }
  }
  const messageId = transportMessageId(intent)
  const body = verdictBody({
    verdict,
    repo: event.repo,
    pr: event.pr,
    head: event.head as string,
    reviewId: intent.reviewId,
    ticket: binding.ticket,
    forgejoUrl: settings.forgejoUrl,
  })
  const sent = await deps.sender({ to: binding.originAgentId, body, messageId })
  if (!sent.ok) throw new Error(sent.error)
  await deps.intents.recordDelivered(intent, { to: binding.originAgentId, deliveredAt: new Date().toISOString() }, settings.recordTtlDays)
  await deps.bindings.recordReceipt(settings.environment, event.repo, event.pr, {
    verdict, reviewId: intent.reviewId, head: event.head as string, to: binding.originAgentId, messageId, deliveredAt: new Date().toISOString(),
  })
  deps.log('info', 'verdict_sent', { repo: event.repo, pr: event.pr, review_id: intent.reviewId, verdict, head: event.head, to: binding.originAgentId, message_id: messageId, retry: claim === 'retry' })
  return { action: 'ack', code: 'verdict_sent' }
}

function skipped(code: string, event: PrEvent, log: LogFn): Outcome {
  log('debug', 'verdict_skipped', { code, repo: event.repo, pr: event.pr, event_type: event.eventType })
  return { action: 'ack', code }
}

async function failed(err: unknown, event: PrEvent, delivered: number, settings: VerdictHandlerSettings, deps: VerdictHandlerDeps): Promise<Outcome> {
  const where = { repo: event.repo, pr: event.pr, error: String((err as Error)?.message ?? err) }
  if (delivered < settings.maxDeliver) {
    const delayMs = backoffMs(settings.retry, delivered)
    deps.log('warn', 'verdict_handling_failed', { ...where, delivered, retry_in_ms: delayMs })
    return { action: 'nak', code: 'verdict_handling_failed', delayMs }
  }
  // The deliveries are spent: the single durable terminal blocker makes the failure visible. The
  // binding revision of the active binding (when it resolves) is part of the blocker's intent.
  const verdict = intentVerdict(event)
  if (verdict !== null && event.review?.id != null && event.head !== null) {
    let revision = 0
    try {
      const resolution = await deps.bindings.resolve(settings.environment, event.repo, event.pr)
      if (resolution !== null && resolution.kind === 'binding') revision = resolution.record.binding.revision
    } catch { /* the blocker is written with the best known revision */ }
    const intent: VerdictIntent = {
      environment: settings.environment, repo: event.repo, pr: event.pr,
      reviewId: event.review.id, head: event.head, verdict, revision,
    }
    await deps.intents.writeTerminalBlocker(intent, String((err as Error)?.message ?? err)).catch(() => {})
  }
  deps.log('error', 'verdict_handling_abandoned', { ...where, max_deliver: settings.maxDeliver })
  return { action: 'term', code: 'deliveries_spent' }
}

/** The intent key of one event at one binding revision (exported for the reconciliation read). */
export function intentKeyOf(event: PrEvent, environment: string, revision: number): string | null {
  const verdict = intentVerdict(event)
  if (verdict === null || event.review?.id == null || event.head === null) return null
  return intentKey({ environment, repo: event.repo, pr: event.pr, reviewId: event.review.id, head: event.head, verdict, revision })
}
