/**
 * The delegated publication producer of the verdict owner binding store.
 *
 * A delegated one-shot build opens a PR that no enrolled agent bound through a tool: the work
 * was delegated to the queue and the queue published it. This module registers that publication
 * into the SAME durable authorized binding store (`forgejo_verdict_delivery.ts`) that the
 * production verdict consumer reads, so a review verdict of a delegated build reaches the
 * agent the work was assigned to — or stops at a visible durable blocker.
 *
 * Trust rules (every one verified before any binding write):
 * - The canonical repository comes from the ACCEPTED INTAKE RECEIPT of this dispatcher's own
 *   queue (the atomic receipt ledger on the queue Redis), never from the result entry: the
 *   result's `pr`, `head`, branch and text are arbitrary result fields and are never trusted.
 * - The published PR URL must parse to exactly the receipt's canonical repository, and the PR
 *   must be read NATIVELY from Forgejo as open, unmerged and non-draft, with its base repo
 *   equal to the canonical repository.
 * - The origin is the task's AUTHORIZED ENROLLED ASSIGNMENT (the server task record's
 *   implementation/agent field, read through the dispatcher's authenticated taskboard access).
 *   The constant queue requester is a requester marker, never an origin identity; a shared
 *   Forgejo login says nothing about ownership.
 * - Unknown or invalid assignment provenance is a visible durable blocker
 *   (`owner_ambiguous`), never a guessed delivery.
 * - Ownership advances only through the CAS-authorized handoff of the binding store; a manual
 *   provisional binder registration on the same PR is superseded by the verified assignment,
 *   while any other disagreement stays a durable conflict.
 *
 * The producer never throws: every failure class is a named outcome the caller logs, and the
 * binding store's own durable blockers carry the operator-visible reason.
 */
import { forgejoPullRequestRef } from '../taskboard/taskboard_tools.ts'
import {
  AGENT_ID_RE, advanceOwnerBinding, canonicalRepo,
  type BindingAdvanceOutcome, type VerdictBindings,
} from '../forgejo/forgejo_verdict_delivery.ts'

/** The environment label shape (the settings schema class). */
const ENVIRONMENT_RE = /^[a-z0-9][a-z0-9_-]{0,31}$/

/** Why a delegated publication produced no binding write. */
export type DelegatedBindingBlocked =
  | 'blocked_environment_invalid'
  | 'blocked_actor_invalid'
  | 'blocked_receipt_unavailable'
  | 'blocked_receipt_task_mismatch'
  | 'blocked_pr_url_invalid'
  | 'blocked_repo_mismatch'
  | 'blocked_pr_not_open'
  | 'blocked_assignment_unknown'

/** One delegated publication the result intake asks to bind. */
export type DelegatedBindingInput = {
  /** The decimal task id the result answers (from the verified idempotency key). */
  taskId: number
  /** The result entry's PR URL. Untrusted input: parsed and verified, never believed. */
  prUrl: string | undefined
  /** The intake stream entry id the result answers, when the result carries one. */
  intakeEntryId: string | null
}

/** The trusted intake facts this producer reads back from the queue's own receipt ledger. */
export type DelegatedReceiptFacts = {
  /** The canonical repository (`owner/name`) of the accepted intake spec. */
  repo: string
  /** The decimal task id of the accepted intake spec. */
  task: string
  branch: string
  base: string
  originAgentId?: string | null
}

/** The clients one delegated binding runs against. All seams are local controlled boundaries. */
export type DelegatedBindingDeps = {
  bindings: VerdictBindings
  /** The deployment environment, equal to the verdict consumer's `verdict.environment`. */
  environment: string
  /** The authenticated dispatcher principal that registers on the queue's behalf. */
  actor: string
  /** The accepted intake receipt's trusted facts for one (task, intake entry), or null. */
  readReceipt(taskId: number, intakeEntryId: string): Promise<DelegatedReceiptFacts | null>
  /** The native Forgejo read of the PR: true only when it exists, is open, unmerged, non-draft
   * and its base repository equals the canonical repository. */
  readOpenPull(repo: string, pr: number, facts: DelegatedReceiptFacts): Promise<boolean>
  /** The server task record's enrolled assignment agent, or null when it names none. */
  readAssignment(taskId: number): Promise<string | null>
  log?: (message: string) => void
}

/** The result of one delegated binding attempt. */
export type DelegatedBindingOutcome = BindingAdvanceOutcome | DelegatedBindingBlocked | 'failed'

/**
 * Build the delegated publication producer. The returned function never throws: a failure is a
 * named outcome (and, for the provenance classes, a visible durable blocker in the store).
 */
export function createDelegatedVerdictBinding(deps: DelegatedBindingDeps): (input: DelegatedBindingInput) => Promise<DelegatedBindingOutcome> {
  return async (input) => {
    try {
      if (!ENVIRONMENT_RE.test(deps.environment)) return 'blocked_environment_invalid'
      if (!AGENT_ID_RE.test(deps.actor)) return 'blocked_actor_invalid'
      if (!input.intakeEntryId) return 'blocked_receipt_unavailable'
      // 1. The trusted receipt: the accepted intake spec of THIS dispatcher's queue. The result
      // entry's own fields are never the provenance.
      const facts = await deps.readReceipt(input.taskId, input.intakeEntryId)
      if (facts === null || canonicalRepo(facts.repo) === null) return 'blocked_receipt_unavailable'
      if (facts.task !== String(input.taskId)) return 'blocked_receipt_task_mismatch'
      const repo = canonicalRepo(facts.repo) as string
      // 2. The published PR URL: parsed, and required to name exactly the receipt's repository.
      const ref = input.prUrl == null ? null : forgejoPullRequestRef(input.prUrl)
      if (ref === null) return 'blocked_pr_url_invalid'
      if (`${ref.owner}/${ref.repo}` !== repo) return 'blocked_repo_mismatch'
      // 3. The native PR: read from Forgejo, open, unmerged, non-draft, base repo equal.
      if (!await deps.readOpenPull(repo, ref.number, facts)) return 'blocked_pr_not_open'
      // 4. The authorized enrolled assignment: the server task record, never the constant
      // queue requester, never a result field. Unknown provenance is a durable blocker.
      // Legacy receipts predate the admission snapshot. Only consult the canonical
      // implementation identity for those receipts, never the current stage's reviewer.
      const assignment = facts.originAgentId === undefined ? await deps.readAssignment(input.taskId) : facts.originAgentId
      if (assignment === null || !AGENT_ID_RE.test(assignment)) {
        await deps.bindings.writeOwnerBlocker(deps.environment, repo, ref.number, 'owner_ambiguous',
          `delegated publication of ${repo}#${ref.number} for ticket ${input.taskId} names no valid enrolled assignment`)
        return 'blocked_assignment_unknown'
      }
      // 5. The binding: register, or supersede a provisional manual binder registration through
      // the CAS-authorized handoff. Equal-authority disagreements stay durable conflicts.
      return await advanceOwnerBinding(deps.bindings, deps.environment, {
        repo,
        pr: ref.number,
        originAgentId: assignment,
        ticket: String(input.taskId),
        source: 'delegated',
        actor: deps.actor,
      }, { assignmentVerified: true })
    } catch (err) {
      const detail = err instanceof Error ? err.message : String(err)
      deps.log?.(`verdict_delegated_binding_failed task=${input.taskId} error=${detail}`)
      return 'failed'
    }
  }
}
