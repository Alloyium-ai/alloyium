// Atomic agent-run claim client contract (task #11240).
//
// WHY: `POST /api/agent-runs` is unreachable for this dispatcher. The Taskboard refuses any create
// that carries both a `trigger_event_id` and a dispatcher `source_component` with
// 409 `agent_run_claim_required`, so the historical list-then-create path could never succeed --
// it produced zero agent runs between 2026-09-13 and 2026-09-22. The canonical replacement is
// `POST /api/agent-runs/claim`, which performs the lookup/create/reclaim decision inside one
// `BEGIN IMMEDIATE` transaction and hands back a fencing token.
//
// This module holds the pure request/response halves of that contract so they can be tested
// without HTTP. The transport lives in `TaskboardHttpRunStore`.

export const AGENT_RUN_CLAIM_CONTRACT_VERSION = '1'

/**
 * Server floor for `lease_seconds` (`AgentRunClaim.lease_seconds` is `ge=30`). Reused as the
 * minimum remaining lease we insist on before treating a claim as usable: a lease shorter than the
 * server's own floor cannot cover a dispatch, so accepting one would risk admitting a run whose
 * fence has already rotated.
 */
export const AGENT_RUN_CLAIM_MIN_LEASE_SECONDS = 30
/**
 * Server default and ceiling for `lease_seconds` (`ge=30, le=3600`).
 *
 * The default matches the Taskboard's own. It trades one failure mode against another:
 *
 * - Too SHORT and a slow repo resolution can let the lease lapse mid-dispatch. The A2A send has
 *   already happened by then, so the admission PATCH takes 409 `agent_run_claim_expired`.
 * - Too LONG and a dispatcher that crashed after claiming holds the run until the lease expires,
 *   and every redelivery in the meantime is answered `busy`.
 *
 * Redelivery spacing is NOT `ack_wait`. The dispatcher naks explicitly, and a bare `-NAK` asks the
 * server to redeliver immediately (`nats` encodes a delay only when one is passed); `ack_wait`
 * governs only the unacknowledged-timeout path. A retryable claim is therefore nak'd with an
 * explicit delay -- see `TASKBOARD_DISPATCH_RETRY_DELAY_MS` in the dispatcher -- and it is that
 * delay, not `ack_wait`, that has to span the lease for the retry budget to be meaningful.
 * `max_deliver` counts DELIVERIES and the first one costs no delay, so the span that budget covers
 * is `(max_deliver - 1) x delay`, which is what must reach this lease.
 *
 * A dispatcher that dies mid-dispatch is recovered by `POST /api/agent-runs/{id}/claim/recover`
 * rather than by waiting out the lease. The residual double-dispatch window for a *new* fire after
 * a lapsed lease stays open and is tracked by #11241 / #11242.
 */
export const AGENT_RUN_CLAIM_DEFAULT_LEASE_SECONDS = 600
export const AGENT_RUN_CLAIM_MAX_LEASE_SECONDS = 3600

/** Dispositions the Taskboard can return. `acquired`/`reclaimed` are the only dispatchable ones. */
export type AgentRunClaimDisposition =
  | 'acquired'
  | 'reclaimed'
  | 'already_dispatched'
  | 'duplicate'
  | 'obsolete'
  | 'terminal_replay'
  | 'busy'
  | string

export type AgentRunClaimCredentials = {
  token: string
  fencingToken: number
  leaseExpiresAtMs: number
}

export type AgentRunClaimRequest = {
  contract_version: string
  task_id: number
  role: string
  source_component: string
  status: 'queued'
  agent_id: string
  fire_generation?: number
  trigger_event_id: string
  claimant_id: string
  lease_seconds: number
  dispatch_job_id: string
  dispatch_thread_key: string
  review_request_id?: number
  review_cycle?: number
  review_repo_owner?: string
  review_repo_name?: string
  review_pr_number?: number
  review_commit_sha?: string
  review_commitless?: boolean
}

export type AgentRunClaimParsed =
  | {
      outcome: 'dispatch'
      runId: number
      run: Record<string, unknown>
      disposition: AgentRunClaimDisposition
      credentials: AgentRunClaimCredentials
    }
  | {
      outcome: 'no_dispatch'
      runId: number
      run: Record<string, unknown>
      disposition: AgentRunClaimDisposition
      settlementAuthority?: string
      retryable: boolean
    }

export function objectRecord(value: unknown): Record<string, unknown> | null {
  return value !== null && typeof value === 'object' && !Array.isArray(value)
    ? (value as Record<string, unknown>)
    : null
}

/** A non-empty string, exactly typed. Rejects numbers that merely stringify. */
export function exactString(value: unknown): string | null {
  return typeof value === 'string' && value.trim() !== '' ? value : null
}

/** A safe positive integer. Rejects floats, strings and 0 (0 means "no fence"). */
export function strictPositiveInteger(value: unknown): number | null {
  return typeof value === 'number' && Number.isSafeInteger(value) && value > 0 ? value : null
}

/**
 * The claim token is opaque and must be long enough to satisfy the server's own `min_length=32`
 * on the write-back path; a shorter token would be rejected on the next PATCH rather than here,
 * turning a credential defect into an unexplained mid-dispatch 422.
 */
export function opaqueClaimToken(value: unknown): string | null {
  const token = exactString(value)
  return token && token.length >= 32 ? token : null
}

export function clampLeaseSeconds(seconds: number | undefined): number {
  if (seconds == null || !Number.isFinite(seconds)) return AGENT_RUN_CLAIM_DEFAULT_LEASE_SECONDS
  const whole = Math.floor(seconds)
  if (whole < AGENT_RUN_CLAIM_MIN_LEASE_SECONDS) return AGENT_RUN_CLAIM_MIN_LEASE_SECONDS
  if (whole > AGENT_RUN_CLAIM_MAX_LEASE_SECONDS) return AGENT_RUN_CLAIM_MAX_LEASE_SECONDS
  return whole
}

/**
 * The immutable review target a `task.review_requested` claim must carry.
 *
 * The server compares this, field for field, against what it stored for the request
 * (`read_review_request_target`). `commitSha` is therefore normalized the same way the server
 * normalizes it (trimmed, lower-cased) and `cycle` comes from the stored `review_request.cycle`.
 */
export type AgentRunReviewBinding = {
  requestId: number
  cycle: number
  repoOwner?: string
  repoName?: string
  prNumber?: number
  commitSha?: string
  commitless: boolean
}

/**
 * Whether a binding satisfies `_validate_agent_run_review_binding`.
 *
 * Partial bindings are 422, so an incomplete one must never be sent -- and must not be silently
 * downgraded to "no binding" either, because that routes the claim into the task fire_generation
 * gate and settles a live review event `obsolete`.
 */
export function isCompleteReviewBinding(binding: AgentRunReviewBinding | null): binding is AgentRunReviewBinding {
  if (!binding) return false
  if (strictPositiveInteger(binding.requestId) == null) return false
  if (strictPositiveInteger(binding.cycle) == null) return false
  // Repository coordinates are all-or-nothing.
  const repoParts = [binding.repoOwner, binding.repoName, binding.prNumber]
  const present = repoParts.filter((value) => value != null && value !== '').length
  if (present !== 0 && present !== repoParts.length) return false
  if (binding.prNumber != null && strictPositiveInteger(binding.prNumber) == null) return false
  // Exactly one immutable binding: a commit SHA, or an explicit commitless marker.
  const hasSha = typeof binding.commitSha === 'string' && binding.commitSha.trim() !== ''
  if (hasSha === binding.commitless) return false
  // A PR-bearing request must be commit-bound (the server raises otherwise).
  if (binding.prNumber != null && !hasSha) return false
  return true
}

export type BuildAgentRunClaimRequestInput = {
  taskId: number
  role: string
  sourceComponent: string
  targetAgentId: string
  fireGeneration?: number | null
  triggerEventId: string
  claimantId: string
  leaseSeconds?: number
  dispatchJobId: string
  dispatchThreadKey: string
  reviewBinding?: AgentRunReviewBinding | null
}

/**
 * Build the claim body.
 *
 * When a review binding is supplied the server keys the claim on the review identity and decides
 * obsolescence from `review_requests.status`. When it is absent the server falls through to the
 * task `fire_generation` gate instead (`app.py`: the two branches are mutually exclusive). For a
 * review event that gate is the wrong authority -- consecutive review requests for one task are
 * emitted at consecutive generations, so the earlier request's event is already stale by the time
 * the next one is enqueued, and it would be settled `obsolete` and acked away. Callers must
 * therefore supply a complete binding for `task.review_requested` and fail closed without one;
 * `isCompleteReviewBinding` is the gate.
 */
export function buildAgentRunClaimRequest(input: BuildAgentRunClaimRequestInput): AgentRunClaimRequest {
  const binding = input.reviewBinding ?? null
  if (binding && !isCompleteReviewBinding(binding)) {
    throw new Error('agent_run_claim_review_binding_incomplete')
  }
  const hasRepo = binding?.repoOwner != null && binding.repoName != null && binding.prNumber != null
  return {
    contract_version: AGENT_RUN_CLAIM_CONTRACT_VERSION,
    task_id: input.taskId,
    role: input.role,
    source_component: input.sourceComponent,
    status: 'queued',
    agent_id: input.targetAgentId,
    ...(input.fireGeneration != null ? { fire_generation: input.fireGeneration } : {}),
    trigger_event_id: input.triggerEventId,
    claimant_id: input.claimantId,
    lease_seconds: clampLeaseSeconds(input.leaseSeconds),
    dispatch_job_id: input.dispatchJobId,
    dispatch_thread_key: input.dispatchThreadKey,
    ...(binding
      ? {
          review_request_id: binding.requestId,
          review_cycle: binding.cycle,
          ...(hasRepo
            ? {
                review_repo_owner: binding.repoOwner,
                review_repo_name: binding.repoName,
                review_pr_number: binding.prNumber,
              }
            : {}),
          ...(binding.commitless ? {} : { review_commit_sha: binding.commitSha }),
          review_commitless: binding.commitless,
        }
      : {}),
  }
}

export type ParseAgentRunClaimOptions = {
  claimantId: string
  /** Minimum remaining lease, in ms, for the claim to be considered usable. */
  minimumLeaseWindowMs: number
  nowMs?: number
}

/**
 * Validate a claim response against the contract and decide whether dispatch is permitted.
 *
 * Throws on contract violations rather than degrading to "no dispatch": a malformed claim response
 * means we do not know whether another dispatcher owns the run, and silently skipping would drop a
 * real fire. Callers surface the throw as a retryable message failure.
 */
export function parseAgentRunClaimResponse(
  body: unknown,
  opts: ParseAgentRunClaimOptions,
): AgentRunClaimParsed {
  const envelope = objectRecord(body)
  if (!envelope) throw new Error('agent_run_claim_invalid_response')
  if (envelope.contract_version !== AGENT_RUN_CLAIM_CONTRACT_VERSION) {
    throw new Error('agent_run_claim_invalid_contract')
  }
  const run = objectRecord(envelope.run)
  const claim = objectRecord(envelope.claim)
  const disposition = exactString(claim?.disposition)
  if (!run || !claim || !disposition || typeof claim.dispatch_allowed !== 'boolean') {
    throw new Error('agent_run_claim_invalid_response')
  }
  const runId = strictPositiveInteger(run.id)
  if (runId == null) throw new Error('agent_run_claim_invalid_run_identity')

  if (claim.dispatch_allowed !== true) {
    const settlementAuthority = exactString(claim.settlement_authority)
    return {
      outcome: 'no_dispatch',
      runId,
      run,
      disposition,
      ...(settlementAuthority ? { settlementAuthority } : {}),
      // `busy` means a live lease is held by some claimant on a still-queued run: the fire is not
      // settled, so the message must be redelivered rather than acked away.
      retryable: disposition === 'busy',
    }
  }

  const token = opaqueClaimToken(claim.token)
  const fencingToken = strictPositiveInteger(claim.fencing_token)
  const runFence = strictPositiveInteger(run.claim_fencing_token)
  const claimLease = exactString(claim.lease_expires_at)
  const runLease = exactString(run.claim_lease_expires_at)
  const leaseMs = claimLease ? Date.parse(claimLease) : Number.NaN
  const nowMs = opts.nowMs ?? Date.now()
  if (
    !token
    || fencingToken == null
    // The fence in the claim envelope and the fence on the row must agree, or we would stamp
    // writes with a token the row will not accept.
    || runFence !== fencingToken
    || !claimLease
    || claimLease !== runLease
    || !Number.isFinite(leaseMs)
    || leaseMs <= nowMs + opts.minimumLeaseWindowMs
    // The row must actually name us as owner; a claim granted to someone else is not ours to use.
    || exactString(run.claim_owner_id) !== opts.claimantId
  ) {
    throw new Error('agent_run_claim_invalid_credentials')
  }

  return {
    outcome: 'dispatch',
    runId,
    run,
    disposition,
    credentials: { token, fencingToken, leaseExpiresAtMs: leaseMs },
  }
}

/**
 * Validate a `POST /api/agent-runs/{id}/claim/recover` response and return the rotated credentials.
 *
 * Recovery deliberately answers `dispatch_allowed:false` -- it restores write ownership of an
 * already-admitted run without authorizing a second dispatch -- so it cannot reuse the claim
 * parser, which treats that flag as "no credentials". The server still returns a token and a
 * rotated fence, and those must be verified against the row exactly as a fresh claim would be.
 */
export function parseAgentRunClaimRecoveryResponse(
  body: unknown,
  opts: ParseAgentRunClaimOptions,
): { runId: number; run: Record<string, unknown>; credentials: AgentRunClaimCredentials } {
  const envelope = objectRecord(body)
  if (!envelope) throw new Error('agent_run_claim_recovery_invalid_response')
  if (envelope.contract_version !== AGENT_RUN_CLAIM_CONTRACT_VERSION) {
    throw new Error('agent_run_claim_recovery_invalid_contract')
  }
  const run = objectRecord(envelope.run)
  const claim = objectRecord(envelope.claim)
  if (!run || !claim) throw new Error('agent_run_claim_recovery_invalid_response')
  // Recovery must never be mistaken for dispatch authority.
  if (exactString(claim.disposition) !== 'recovered' || claim.dispatch_allowed !== false) {
    throw new Error('agent_run_claim_recovery_invalid_response')
  }
  const runId = strictPositiveInteger(run.id)
  if (runId == null) throw new Error('agent_run_claim_recovery_invalid_run_identity')

  const token = opaqueClaimToken(claim.token)
  const fencingToken = strictPositiveInteger(claim.fencing_token)
  const runFence = strictPositiveInteger(run.claim_fencing_token)
  const claimLease = exactString(claim.lease_expires_at)
  const runLease = exactString(run.claim_lease_expires_at)
  const leaseMs = claimLease ? Date.parse(claimLease) : Number.NaN
  const nowMs = opts.nowMs ?? Date.now()
  if (
    !token
    || fencingToken == null
    || runFence !== fencingToken
    || !claimLease
    || claimLease !== runLease
    || !Number.isFinite(leaseMs)
    || leaseMs <= nowMs + opts.minimumLeaseWindowMs
    || exactString(run.claim_owner_id) !== opts.claimantId
  ) {
    throw new Error('agent_run_claim_recovery_invalid_credentials')
  }
  return { runId, run, credentials: { token, fencingToken, leaseExpiresAtMs: leaseMs } }
}
