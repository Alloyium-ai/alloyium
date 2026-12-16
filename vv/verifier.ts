// vv/verifier.ts — `vv-verifier` core (spec §2 row 2, §3, claims registry).
//
// Independent second-opinion reviewer. On a `verify_veto.sizing_proposal.v1`
// request it:
//   1. runs the frozen receiver procedure (schema → forbidden → advisory → hash
//      recompute → expiry) — the hash recompute is the integrity check that
//      rejects `verify_veto_hash_mismatch` when the proposer's candidate doesn't
//      hash to its declared proposal_hash;
//   2. RECOMPUTES the candidate from its OWN read-only sources — never from the
//      proposer's `rationale`/prose — via an injected, independent assessor;
//   3. attests independence (used_fresh_source_reads:true,
//      did_not_reuse_proposer_rationale:true) and replies APPROVE / REJECT /
//      ABSTAIN, corr-bound to the request.
//
// The hash integrity check and the source recomputation are SEPARATE concerns:
// the hash proves "this is exactly the candidate the proposer built"; the
// assessor's fresh source reads prove "and the numbers in it are actually true".
// A compromised verifier that rubber-stamps is still backstopped by the
// deterministic gate's caps and hard vetoes.
import type { Bus, Inbound } from '../triage/bus.ts'
import {
  receiverValidate, buildVerificationReply, safeParse, threadFor, VV_AGENTS,
  type Candidate, type VerifierDecision, type VerifierCheck, type IndependenceAttestation,
} from './schemas.ts'

/** The independent verdict the assessor returns after its OWN source reads. The
 *  assessor MUST derive this from fresh reads of the candidate's underlying facts
 *  (model p_win, market ask, gate label, freshness…), NOT from proposer prose. */
export type VerifierAssessment = {
  decision: VerifierDecision
  checks: VerifierCheck[]
  reason: string
  confidence?: number
  sourceFingerprints?: string[]
}
export type VerifierAssessor = (candidate: Candidate) => Promise<VerifierAssessment> | VerifierAssessment

// Conservative default: with no independent source reader wired, the verifier
// cannot corroborate anything, so it ABSTAINS (fail-soft — the gate still gates).
const DEFAULT_ASSESSOR: VerifierAssessor = () => ({
  decision: 'ABSTAIN',
  checks: [{ name: 'independent_source_recompute', status: 'unknown', note: 'no independent source reader configured' }],
  reason: 'no independent source reader configured; cannot corroborate the candidate',
})

export type VerifierOpts = {
  assess?: VerifierAssessor
  now?: () => number
  /** Where to ALSO send the signed verification_reply on APPROVE (VVG-2 #10478). Default `VV_AGENTS.surface`. */
  surface?: string
  onReply?: (decision: VerifierDecision, proposalId: string) => void
}

export class VvVerifier {
  private seen = new Set<string>()   // dedupe by (proposal_id, proposal_hash, envelope.id)
  private dropped = { badRequest: 0, hashMismatch: 0, forbidden: 0, expired: 0, dup: 0, replied: 0, assessorError: 0, forwardedApprove: 0 }
  constructor(private bus: Bus, private opts: VerifierOpts = {}) {}

  private now(): number { return this.opts.now ? this.opts.now() : Date.now() }
  private get assess(): VerifierAssessor { return this.opts.assess ?? DEFAULT_ASSESSOR }
  private get surface(): string { return this.opts.surface ?? VV_AGENTS.surface }
  get counters() { return { ...this.dropped } }

  async handle(content: string, attrs: Inbound): Promise<void> {
    if (attrs.feed !== 'a2a' || attrs.kind !== 'direct' || attrs.type !== 'request') return
    if (!attrs.from || !attrs.id) return
    const body = safeParse(content)
    if (!body || body.kind !== 'verify_veto.sizing_proposal.v1') return

    const dedupeKey = `${body.proposal_id}|${body.proposal_hash}|${attrs.id}`
    if (this.seen.has(dedupeKey)) { this.dropped.dup++; return }
    this.seen.add(dedupeKey)

    // 1. frozen receiver procedure (schema → forbidden → advisory → hash → expiry).
    const v = receiverValidate(body, { expectedKind: 'verify_veto.sizing_proposal.v1', now: new Date(this.now()) })
    if (!v.ok) {
      // A forbidden / schema-broken proposal is a poisoned/attack message — drop it
      // silently rather than dignify it with a reply. A genuine hash mismatch or
      // expiry gets a corr-bound REJECT/ABSTAIN so the proposer learns the outcome.
      if (v.error === 'verify_veto_hash_mismatch') {
        this.dropped.hashMismatch++
        return this.reply(attrs, body, 'REJECT', [{ name: 'proposal_hash_recompute', status: 'fail', note: 'verify_veto_hash_mismatch' }], 'verify_veto_hash_mismatch: candidate does not hash to declared proposal_hash')
      }
      if (v.error === 'expired_proposal') {
        this.dropped.expired++
        return this.reply(attrs, body, 'ABSTAIN', [{ name: 'expiry', status: 'fail', note: 'expired_proposal' }], 'expired_proposal: cannot verify a stale proposal')
      }
      if (v.error === 'verify_veto_forbidden_execution_field') this.dropped.forbidden++
      else this.dropped.badRequest++
      return
    }
    const proposal = v.value
    const candidate = proposal.candidate as Candidate

    // 2. independent source recompute — over the candidate's facts, never prose.
    let a: VerifierAssessment
    try { a = await this.assess(candidate) } catch (e) {
      this.dropped.assessorError++
      a = { decision: 'ABSTAIN', checks: [{ name: 'independent_source_recompute', status: 'unknown', note: 'assessor error' }], reason: `assessor error: ${e instanceof Error ? e.message : String(e)}` }
    }

    // 3. attest independence + reply corr-bound.
    return this.reply(attrs, proposal, a.decision, a.checks, a.reason, a.confidence, a.sourceFingerprints)
  }

  private async reply(
    attrs: Inbound, proposal: any, decision: VerifierDecision, checks: VerifierCheck[],
    reason: string, confidence?: number, sourceFingerprints?: string[],
  ): Promise<void> {
    // CAVEAT (see vvg #2 proof-hardening follow-up): the attestation booleans are
    // `const:true` in the frozen schema, so they are stamped UNCONDITIONALLY — even
    // for the DEFAULT_ASSESSOR ABSTAIN path that did zero source reads. They are a
    // schema-locked claim, NOT a verified signal, until #2 binds a real, checkable
    // attestation (e.g. signed source fingerprints) to the proof. Harmless today:
    // an unverified candidate ABSTAINs → proposer withholds; nothing renders on it.
    const attestation: IndependenceAttestation = {
      used_fresh_source_reads: true,
      did_not_reuse_proposer_rationale: true,
      ...(sourceFingerprints ? { source_fingerprints: sourceFingerprints } : {}),
    }
    const replyBody = buildVerificationReply({
      proposalId: proposal.proposal_id,
      proposalHash: proposal.proposal_hash,
      decision, attestation, checks, reason, confidence,
    })
    await this.bus.send(attrs.from!, replyBody, { type: 'reply', corr: attrs.id! })
    this.dropped.replied++
    // VVG-2 / #10478: on APPROVE, ALSO send the SAME signed verification_reply
    // directly to the surface (durable direct msg). The surface authorizes a render
    // only on this INDEPENDENTLY-received reply (ed25519 from-auth proves it is the
    // verifier's), correlated by (proposal_id, proposal_hash) — never on the
    // proposer-embedded verifier_proof. No forward on REJECT/ABSTAIN: no positive
    // to relay, and a non-APPROVE must never seed a render.
    if (decision === 'APPROVE') {
      await this.bus.send(this.surface, replyBody, { type: 'msg', thread: threadFor(proposal.proposal_id) })
      this.dropped.forwardedApprove++
    }
    this.opts.onReply?.(decision, proposal.proposal_id)
  }
}
