// vv/proposer.ts — `vv-proposer` core (spec §2 row 1, §3 Message Flow, claims
// registry).
//
// The proposer is NEVER allowed to surface a size directly. For each proposal it:
//   1. checks `a2a_peers` for live vv-verifier + vv-gate + vv-surface and fails
//      CLOSED (withhold + audit) if ANY is absent;
//   2. sends a `verify_veto.sizing_proposal.v1` request to vv-verifier AND a
//      `verify_veto.gate_check.v1` request to vv-gate, both carrying the same
//      byte-identical candidate (hence the same proposal_hash);
//   3. correlates the two replies STRICTLY by request-envelope corr, validating
//      each through the frozen receiver procedure (schema → forbidden → advisory →
//      hash → expiry → corr);
//   4. assembles ONE `verify_veto.recommendation_ready.v1` to vv-surface ONLY when
//      verifier=APPROVE AND gate=ALLOW (and the candidate notional is within the
//      gate's cap); otherwise it withholds and emits a `verify_veto.audit_event.v1`.
//
// It holds no fire authority: the surface still independently re-validates the
// proofs, hash, expiry, and cap before anything renders.
import type { Bus, Inbound } from '../triage/bus.ts'
import {
  receiverValidate, validateCandidate, buildSizingProposal, buildGateCheck,
  buildRecommendationReady, buildAuditEvent, proposalHash, threadFor,
  safeParse, VV_AGENTS, VV_TOPICS, VV_TTL_MS,
  type Candidate, type SourceRefs, type VerifierProof, type GateProof,
  type VerificationReply, type GateReply, type RecommendationReady,
} from './schemas.ts'

export type ProposerOpts = {
  verifier?: string
  gate?: string
  surface?: string
  auditTopic?: string
  ttlMs?: number
  now?: () => number
  /** Surfaced for evals/ops: the assembled recommendation actually sent to surface. */
  onRecommendation?: (rec: RecommendationReady) => void
  /** Surfaced for evals/ops: a proposal that was withheld, with the canonical reason. */
  onWithheld?: (proposalId: string, reason: string) => void
}

export type ProposeInput = {
  proposalId: string
  candidate: Candidate
  sourceRefs: SourceRefs
  /** Operator-facing render line; defaults to a conservative one-liner. */
  renderText?: string
  /** Override the flow TTL for this proposal (default VV_TTL_MS). */
  ttlMs?: number
}

type Pending = {
  proposalId: string
  hash: string
  candidate: Candidate
  renderText: string
  expiresAtMs: number
  verifierReqId?: string
  gateReqId?: string
  // Decisions + proof bindings captured from the VALIDATED replies. The proof
  // objects are assembled in maybeFinalize, AFTER the APPROVE/ALLOW guards, so the
  // proof.decision is derived from the reply rather than asserted blindly.
  verifier?: { decision: VerificationReply['decision']; replyId: string; corr: string }
  gate?: { decision: GateReply['decision']; sizeCapUsd: number; replyId: string; corr: string }
  finalized: boolean
  timer?: ReturnType<typeof setTimeout>
}

export class VvProposer {
  private pending = new Map<string, Pending>()
  private dropped = { presenceFail: 0, badCandidate: 0, badVerifierReply: 0, badGateReply: 0, withheld: 0, recommended: 0, dupReply: 0 }
  constructor(private bus: Bus, private opts: ProposerOpts = {}) {}

  private now(): number { return this.opts.now ? this.opts.now() : Date.now() }
  private get verifier(): string { return this.opts.verifier ?? VV_AGENTS.verifier }
  private get gate(): string { return this.opts.gate ?? VV_AGENTS.gate }
  private get surface(): string { return this.opts.surface ?? VV_AGENTS.surface }
  private get auditTopic(): string { return `topic:${this.opts.auditTopic ?? VV_TOPICS.audit}` }
  get counters() { return { ...this.dropped } }

  /**
   * Drive ONE proposal flow. Returns the outcome so a caller (eval/ops) can act on
   * it without waiting for the async assembly; the actual recommendation/withhold
   * also fires through the onRecommendation/onWithheld callbacks.
   */
  async propose(input: ProposeInput): Promise<{ proposalId: string; status: 'pending' | 'withheld'; reason?: string }> {
    const cand = validateCandidate(input.candidate)
    if (!cand.ok) { this.dropped.badCandidate++; await this.withhold(input.proposalId, `bad_candidate:${cand.error}`, input.candidate); return { proposalId: input.proposalId, status: 'withheld', reason: cand.error } }

    // 1. presence: fail CLOSED if verifier, gate, OR surface is not live.
    const peers = new Set(await this.bus.peers())
    const absent = [this.verifier, this.gate, this.surface].filter((p) => !peers.has(p))
    if (absent.length) {
      this.dropped.presenceFail++
      await this.withhold(input.proposalId, `presence_loss:${absent.join(',')}`, input.candidate)
      return { proposalId: input.proposalId, status: 'withheld', reason: 'presence_loss' }
    }

    const t0 = this.now()
    const ttl = input.ttlMs ?? this.opts.ttlMs ?? VV_TTL_MS
    const createdAt = new Date(t0).toISOString()
    const expiresAt = new Date(t0 + ttl).toISOString()
    const hash = proposalHash(input.candidate)
    const st: Pending = {
      proposalId: input.proposalId, hash, candidate: input.candidate,
      renderText: input.renderText ?? this.defaultRender(input.candidate),
      expiresAtMs: t0 + ttl, finalized: false,
    }
    this.pending.set(input.proposalId, st)

    // 2. send sizing_proposal → verifier and gate_check → gate, same candidate.
    const proposal = buildSizingProposal({ proposalId: input.proposalId, candidate: input.candidate, createdAt, expiresAt, sourceRefs: input.sourceRefs })
    const gateCheck = buildGateCheck({ proposalId: input.proposalId, candidate: input.candidate, createdAt, expiresAt, sourceRefs: input.sourceRefs })
    const thread = threadFor(input.proposalId)
    const [vr, gr] = await Promise.all([
      this.bus.send(this.verifier, proposal, { type: 'request', thread, ttl_ms: ttl }),
      this.bus.send(this.gate, gateCheck, { type: 'request', thread, ttl_ms: ttl }),
    ])
    if (vr.ok && vr.id) st.verifierReqId = vr.id
    if (gr.ok && gr.id) st.gateReqId = gr.id

    // withhold on expiry if both proofs have not landed.
    st.timer = setTimeout(() => { void this.onTimeout(input.proposalId) }, ttl)
    return { proposalId: input.proposalId, status: 'pending' }
  }

  // Single inbound entry point. Consumes corr-bound verifier + gate replies.
  async handle(content: string, attrs: Inbound): Promise<void> {
    if (attrs.feed !== 'a2a' || attrs.type !== 'reply') return
    const corr = attrs.corr
    if (!corr) return
    const body = safeParse(content)
    if (!body || typeof body !== 'object') return

    // Route by which outstanding request this corr answers.
    for (const st of this.pending.values()) {
      if (st.finalized) continue
      if (corr === st.verifierReqId && body.kind === 'verify_veto.verification_reply.v1') return this.onVerifierReply(st, body, attrs)
      if (corr === st.gateReqId && body.kind === 'verify_veto.gate_reply.v1') return this.onGateReply(st, body, attrs)
    }
  }

  private async onVerifierReply(st: Pending, body: any, attrs: Inbound): Promise<void> {
    if (st.verifier) { this.dropped.dupReply++; return } // idempotent per proposal
    // A proof must bind to non-empty reply_id (this reply's envelope id) and corr
    // (our outstanding request id). Bridge always assigns both; refuse to mint an
    // empty-binding proof if either is absent.
    if (!attrs.id || !attrs.corr) { this.dropped.badVerifierReply++; return }
    const v = receiverValidate(body, {
      expectedKind: 'verify_veto.verification_reply.v1',
      envelope: { type: 'reply', corr: attrs.corr }, outstandingCorr: st.verifierReqId,
      expectedHash: st.hash, now: new Date(this.now()),
    })
    if (!v.ok) { this.dropped.badVerifierReply++; return }
    const reply = v.value as VerificationReply
    if (reply.proposal_id !== st.proposalId) { this.dropped.badVerifierReply++; return }
    st.verifier = { decision: reply.decision, replyId: attrs.id, corr: attrs.corr }
    await this.maybeFinalize(st)
  }

  private async onGateReply(st: Pending, body: any, attrs: Inbound): Promise<void> {
    if (st.gate) { this.dropped.dupReply++; return }
    if (!attrs.id || !attrs.corr) { this.dropped.badGateReply++; return }
    const v = receiverValidate(body, {
      expectedKind: 'verify_veto.gate_reply.v1',
      envelope: { type: 'reply', corr: attrs.corr }, outstandingCorr: st.gateReqId,
      expectedHash: st.hash, now: new Date(this.now()),
    })
    if (!v.ok) { this.dropped.badGateReply++; return }
    const reply = v.value as GateReply
    if (reply.proposal_id !== st.proposalId) { this.dropped.badGateReply++; return }
    st.gate = { decision: reply.decision, sizeCapUsd: reply.size_cap_usd, replyId: attrs.id, corr: attrs.corr }
    await this.maybeFinalize(st)
  }

  // Assemble the recommendation ONLY on APPROVE + ALLOW + within-cap; else withhold.
  private async maybeFinalize(st: Pending): Promise<void> {
    if (st.finalized || !st.verifier || !st.gate) return
    const vr = st.verifier, gr = st.gate // const locals so the decision narrowing below sticks
    if (this.now() >= st.expiresAtMs) return this.finalizeWithheld(st, 'expired_proposal')
    if (vr.decision !== 'APPROVE') return this.finalizeWithheld(st, `verifier_${vr.decision.toLowerCase()}`)
    if (gr.decision !== 'ALLOW') return this.finalizeWithheld(st, 'gate_veto')
    // Defense in depth: never assemble a recommendation above the gate's own cap,
    // even though an ALLOW already implies within-cap (the surface re-checks too).
    if (st.candidate.recommended_notional_usd > gr.sizeCapUsd) return this.finalizeWithheld(st, 'over_cap')

    st.finalized = true
    if (st.timer) clearTimeout(st.timer)
    // Proofs assembled HERE, from the validated replies: decision is the narrowed
    // reply decision (APPROVE/ALLOW), reply_id/corr the captured non-empty bindings.
    // proposal_hash is stamped by buildRecommendationReady from the candidate hash
    // (VVG-2 single source of truth), so the proofs are passed WITHOUT it. Surface
    // authorization comes from independently-observed gate/verifier replies anyway.
    const verifierProof: Omit<VerifierProof, 'proposal_hash'> = { agent_id: 'vv-verifier', reply_id: vr.replyId, corr: vr.corr, decision: vr.decision }
    const gateProof: Omit<GateProof, 'proposal_hash'> = { agent_id: 'vv-gate', reply_id: gr.replyId, corr: gr.corr, decision: gr.decision, size_cap_usd: gr.sizeCapUsd }
    const rec = buildRecommendationReady({
      proposalId: st.proposalId, candidate: st.candidate,
      expiresAt: new Date(st.expiresAtMs).toISOString(),
      verifierProof, gateProof, renderText: st.renderText,
    })
    this.dropped.recommended++
    await this.bus.send(this.surface, rec, { type: 'msg', thread: threadFor(st.proposalId) })
    this.opts.onRecommendation?.(rec)
  }

  private async onTimeout(proposalId: string): Promise<void> {
    const st = this.pending.get(proposalId)
    if (!st || st.finalized) return
    await this.finalizeWithheld(st, 'expired_proposal')
  }

  private async finalizeWithheld(st: Pending, reason: string): Promise<void> {
    if (st.finalized) return
    st.finalized = true
    if (st.timer) clearTimeout(st.timer)
    this.dropped.withheld++
    await this.emitAudit('withheld', reason, st.proposalId, st.hash, st.candidate)
    this.opts.onWithheld?.(st.proposalId, reason)
  }

  // Withhold path that runs before a Pending state exists (bad candidate / presence).
  private async withhold(proposalId: string, reason: string, candidate: Candidate): Promise<void> {
    this.dropped.withheld++
    let hash: string | undefined
    try { hash = proposalHash(candidate) } catch { hash = undefined }
    await this.emitAudit('withheld', reason, proposalId, hash, candidate)
    this.opts.onWithheld?.(proposalId, reason)
  }

  private async emitAudit(event: string, reason: string, proposalId: string, hash: string | undefined, candidate: Candidate): Promise<void> {
    const audit = buildAuditEvent({
      event, emittedBy: this.bus.id, emittedAt: new Date(this.now()).toISOString(),
      proposalId, proposalHash: hash, reason,
      detail: { game_pk: candidate.game_pk, matchup: candidate.matchup, sizing_tier: candidate.sizing_tier },
    })
    await this.bus.send(this.auditTopic, audit, { type: 'msg' })
  }

  private defaultRender(c: Candidate): string {
    return `[advisory] ${c.matchup} ${c.market_slug} ${c.side} ${c.line} — ${c.sizing_tier} $${c.recommended_notional_usd} (gate ${c.gate_label}). Human approval + existing executor required; A2A has no fire authority.`
  }
}
