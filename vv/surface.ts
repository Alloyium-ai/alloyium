// vv/surface.ts — `vv-surface`, the ONLY component allowed to render an
// operator-facing sizing recommendation (spec §2/§3/§5 + VVG-2 design #10478).
//
// THREAT MODEL. The surface is the last line, and the proposer that sends the
// recommendation is HOSTILE-CAPABLE: a validly-signed `vv-proposer` can embed a
// FORGED `gate_proof{ALLOW, size_cap_usd:999999}` and a matching hash. A proposer-
// embedded proof is a self-attested summary the surface never witnessed — so under
// VVG-2 the surface NO LONGER TRUSTS IT FOR AUTHORIZATION. Instead it renders only
// when it has INDEPENDENTLY received the gate's and the verifier's OWN signed A2A
// replies for the exact proposal. The bridge's ed25519 `from`-authentication proves
// origin: a compromised proposer (its own key) CANNOT sign as `vv-gate`/`vv-verifier`,
// so it cannot inject a genuine ALLOW/APPROVE.
//
// Correlation is by `key = proposal_id + '::' + proposal_hash`:
//   • indepGateAllow      ← inbound gate_reply.v1     iff from===gateId    AND decision===ALLOW
//   • indepVerifierApprove← inbound verification_reply.v1 iff from===verifierId AND decision===APPROVE
//   • pendingReady        ← the recommendation_ready (buffered; either arrival order)
//
// A recommendation_ready renders ONCE iff ALL hold (design rules 1-6):
//   1. from === proposerId (§5 sender gate);
//   2. VV.receiverValidate passes (forbidden scan, schema incl. proof discriminators,
//      advisory invariant, candidate-hash recompute, expiry, AND rule-6 embedded
//      proof.proposal_hash === body.proposal_hash — all enforced by the contract);
//   3. a genuine signed gate ALLOW was independently observed for this key;
//   4. a genuine signed verifier APPROVE was independently observed for this key;
//   5. candidate.recommended_notional_usd <= the GATE'S OWN size_cap_usd (from the
//      independent gate_reply — NEVER the proposer-embedded gate_proof);
//   6. at most one render per proposal_id (§6).
// Buffering (§6 — ordering is per-receiver, not global): a recommendation_ready with
// approvals not yet seen is HELD until they arrive or expires_at passes; on expiry it
// is rejected with the SPECIFIC missing piece (no_independent_gate_allow /
// no_independent_verifier_approve / expired_proposal) — never rendered.
//
// The surface NEVER publishes to render — it emits through host callbacks only, so
// "no fire message, no executor call" is structural. The non-durable hard_veto.v1
// topic broadcast is UI status ONLY, never a gate proof (§3 non-authoritative).

import type { Bus, Inbound } from '../triage/bus.ts'
import * as VV from './schemas.ts'

// ─────────────────────────────────────────────────────────────────────────────
// Rendered / withheld outputs
// ─────────────────────────────────────────────────────────────────────────────

export type RenderedRecommendation = {
  proposal_id: string
  proposal_hash: string
  render_text: string
  candidate: VV.Candidate
  /** The cap actually enforced — from the gate's OWN independent reply. */
  size_cap_usd: number
  recommended_notional_usd: number
}

export type WithheldStatus = {
  proposal_id: string
  /** `gate_veto` when sourced from a topic `hard_veto.v1`; otherwise a rejection reason. */
  reason: string
}

export type VvSurfaceOpts = {
  /** The surface's clock (ms epoch) for expiry. Injected for deterministic tests. */
  now?: () => number
  /** The ONLY agent id whose recommendation_ready packets may render (§5). Default `VV_AGENTS.proposer`. */
  proposerId?: string
  /** The ONLY agent id whose independent gate_reply is authoritative. Default `VV_AGENTS.gate`. */
  gateId?: string
  /** The ONLY agent id whose independent verification_reply is authoritative. Default `VV_AGENTS.verifier`. */
  verifierId?: string
  /** Topic name (no `topic:` prefix) carrying non-authoritative veto status. Default `VV_TOPICS.vetoes`. */
  vetoTopic?: string
  /** Max age (ms) an independent gate/verifier approval is kept while awaiting its
   *  recommendation_ready before being swept (memory hygiene). Default `VV_TTL_MS`. */
  maxIndepAgeMs?: number
  onRender?: (rec: RenderedRecommendation) => void
  onReject?: (reason: string, ctx: { proposal_id?: string; from?: string }) => void
  onWithheld?: (status: WithheldStatus) => void
}

type Pending = {
  ready: VV.RecommendationReady
  from: string
  expiresAtMs: number
  timer?: ReturnType<typeof setTimeout>
}

/** An independently-observed approval, stamped with its arrival time for lazy eviction. */
type IndepEntry<T> = { reply: T; at: number }

const keyOf = (proposalId: string, proposalHash: string): string => `${proposalId}::${proposalHash}`

// ─────────────────────────────────────────────────────────────────────────────
// VvSurface — the agent core (same code prod + eval)
// ─────────────────────────────────────────────────────────────────────────────

export class VvSurface {
  /** proposal_ids already rendered — enforces "at most one recommendation per proposal_id" (§6). */
  readonly rendered = new Set<string>()
  /** proposal_id → withheld/vetoed UI status (last writer wins). */
  readonly withheld = new Map<string, string>()
  /** key → the gate's OWN independently-observed signed ALLOW (+ arrival time). */
  private readonly indepGateAllow = new Map<string, IndepEntry<VV.GateReply>>()
  /** key → the verifier's OWN independently-observed signed APPROVE (+ arrival time). */
  private readonly indepVerifierApprove = new Map<string, IndepEntry<VV.VerificationReply>>()
  /** key → a validated recommendation_ready awaiting its independent approvals. */
  private readonly pendingReady = new Map<string, Pending>()
  readonly counters = {
    ready: 0, accepted: 0, rejected: 0, duplicates: 0, veto_status: 0,
    gate_allows: 0, verifier_approves: 0, buffered: 0,
  }
  readonly rejections: string[] = []

  constructor(private bus: Bus, private opts: VvSurfaceOpts = {}) {}

  private now(): number { return (this.opts.now ?? (() => Date.now()))() }
  private get proposerId(): string { return this.opts.proposerId ?? VV.VV_AGENTS.proposer }
  private get gateId(): string { return this.opts.gateId ?? VV.VV_AGENTS.gate }
  private get verifierId(): string { return this.opts.verifierId ?? VV.VV_AGENTS.verifier }
  private get maxIndepAgeMs(): number { return this.opts.maxIndepAgeMs ?? VV.VV_TTL_MS }

  // Lazy eviction (no timer): drop independent approvals whose recommendation_ready
  // never arrived within the max proposal TTL — an approval older than that can't match
  // any still-valid ready, so it is dead weight. Runs on every inbound; uses the SAME
  // injected clock as expiry, so it's deterministic. Keeps the always-on surface's
  // indep maps from growing unboundedly when a proposer crashes after the gate/verifier
  // replied, or an approval lands after its ready already expired + was cleaned.
  private sweepIndep(): void {
    const cutoff = this.now() - this.maxIndepAgeMs
    for (const [k, e] of this.indepGateAllow) if (e.at < cutoff) this.indepGateAllow.delete(k)
    for (const [k, e] of this.indepVerifierApprove) if (e.at < cutoff) this.indepVerifierApprove.delete(k)
  }

  private reject(reason: string, ctx: { proposal_id?: string; from?: string }): void {
    this.counters.rejected++
    this.rejections.push(reason)
    this.opts.onReject?.(reason, ctx)
  }

  async handle(content: string, attrs: Inbound): Promise<void> {
    this.sweepIndep() // memory hygiene: evict stale orphaned independent approvals
    const body = VV.safeParse(content)
    if (body === null || typeof body !== 'object') return this.reject(VV.REJECT.schemaInvalid, { from: attrs.from })

    switch (body.kind) {
      case 'verify_veto.hard_veto.v1': return this.onTopicVeto(body, attrs)
      case 'verify_veto.gate_reply.v1': return this.onIndepGateReply(body, attrs)
      case 'verify_veto.verification_reply.v1': return this.onIndepVerifierReply(body, attrs)
      case 'verify_veto.recommendation_ready.v1': return this.onRecommendationReady(body, attrs)
      default: return // not a packet the surface acts on
    }
  }

  // ── independent gate_reply (VVG-2): authoritative ONLY from the real gate ───────
  private onIndepGateReply(body: any, attrs: Inbound): void {
    // The real gate sends a DIRECT durable msg; a topic/broadcast is never authoritative.
    if (attrs.kind !== 'direct') return
    // Origin gate: a proposer-sent fake has from=vv-proposer, never the gate's id.
    if (attrs.from !== this.gateId) return
    const v = VV.validateGateReply(body)
    if (!v.ok) return
    const reply = v.value
    if (reply.decision !== 'ALLOW') return // only a genuine ALLOW authorizes
    const key = keyOf(reply.proposal_id, reply.proposal_hash)
    this.indepGateAllow.set(key, { reply, at: this.now() })
    this.counters.gate_allows++
    this.tryFinalize(key)
  }

  // ── independent verification_reply (VVG-2): authoritative ONLY from the real verifier ──
  private onIndepVerifierReply(body: any, attrs: Inbound): void {
    if (attrs.kind !== 'direct') return
    if (attrs.from !== this.verifierId) return
    const v = VV.validateVerificationReply(body)
    if (!v.ok) return
    const reply = v.value
    if (reply.decision !== 'APPROVE') return // REJECT/ABSTAIN never authorize
    const key = keyOf(reply.proposal_id, reply.proposal_hash)
    this.indepVerifierApprove.set(key, { reply, at: this.now() })
    this.counters.verifier_approves++
    this.tryFinalize(key)
  }

  // ── recommendation_ready.v1 — validated, then BUFFERED until independent approvals ──
  private onRecommendationReady(body: any, attrs: Inbound): void {
    this.counters.ready++
    const from = attrs.from
    const proposal_id: string | undefined = typeof body.proposal_id === 'string' ? body.proposal_id : undefined

    // §5 sender gate — only vv-proposer's packets are ever considered.
    if (from !== this.proposerId) return this.reject('sender_not_proposer', { from, proposal_id })

    // Receiver procedure: forbidden scan, schema (incl. proof discriminators + rule-6
    // embedded proof.proposal_hash === body hash), advisory invariant, candidate-hash
    // recompute, expiry. A packet already expired on arrival is rejected here.
    const validated = VV.receiverValidate(body, {
      expectedKind: 'verify_veto.recommendation_ready.v1',
      envelope: { type: attrs.type, corr: attrs.corr },
      now: new Date(this.now()),
    })
    if (!validated.ok) return this.reject(validated.error, { from, proposal_id })
    const v = validated.value as VV.RecommendationReady

    // One render per proposal_id (§6) — drop a duplicate before buffering.
    if (this.rendered.has(v.proposal_id)) { this.counters.duplicates++; return }

    // Buffer and arm an expiry timer; the cap + approvals are checked in tryFinalize.
    // (NOTE: authorization is the INDEPENDENT gate/verifier replies — the embedded
    // gate_proof.size_cap_usd is deliberately NOT used to authorize a size.)
    const key = keyOf(v.proposal_id, v.proposal_hash)
    const expiresAtMs = Date.parse(v.expires_at)
    const existing = this.pendingReady.get(key)
    if (existing?.timer) clearTimeout(existing.timer)
    const pend: Pending = { ready: v, from: from!, expiresAtMs }
    const delay = Math.max(0, expiresAtMs - this.now())
    pend.timer = setTimeout(() => this.expireReady(key), delay)
    ;(pend.timer as any).unref?.() // never hold the event loop open for a buffered packet
    this.pendingReady.set(key, pend)
    this.counters.buffered++
    this.tryFinalize(key)
  }

  // ── the render gate: fires once both independent approvals are in (or on expiry) ──
  private tryFinalize(key: string): void {
    const pend = this.pendingReady.get(key)
    if (!pend) return // recommendation_ready not arrived yet (approvals may be buffering)
    if (this.rendered.has(pend.ready.proposal_id)) { this.cleanup(key); return }
    if (this.now() >= pend.expiresAtMs) return this.expireReady(key)

    const gate = this.indepGateAllow.get(key)?.reply
    const ver = this.indepVerifierApprove.get(key)?.reply
    if (!gate || !ver) return // hold — independent approval(s) not yet observed

    // Cap from the GATE'S OWN independent reply, never the proposer-embedded proof.
    if (pend.ready.candidate.recommended_notional_usd > gate.size_cap_usd) {
      this.finish(key, pend.ready.proposal_id)
      return this.reject(VV.REJECT.overCap, { from: pend.from, proposal_id: pend.ready.proposal_id })
    }

    // RENDER (once).
    this.rendered.add(pend.ready.proposal_id)
    this.counters.accepted++
    const rec = pend.ready
    this.finish(key, rec.proposal_id)
    this.opts.onRender?.({
      proposal_id: rec.proposal_id,
      proposal_hash: rec.proposal_hash,
      render_text: rec.render_text,
      candidate: rec.candidate,
      size_cap_usd: gate.size_cap_usd,
      recommended_notional_usd: rec.candidate.recommended_notional_usd,
    })
  }

  // Buffered packet hit its expiry without both approvals → reject with the SPECIFIC
  // missing piece, so the operator/audit sees WHY (not a generic expiry).
  private expireReady(key: string): void {
    const pend = this.pendingReady.get(key)
    if (!pend) return
    if (this.rendered.has(pend.ready.proposal_id)) { this.cleanup(key); return }
    const reason = !this.indepGateAllow.has(key) ? VV.REJECT.noIndependentGateAllow
      : !this.indepVerifierApprove.has(key) ? VV.REJECT.noIndependentVerifierApprove
      : VV.REJECT.expired
    this.finish(key, pend.ready.proposal_id)
    this.reject(reason, { from: pend.from, proposal_id: pend.ready.proposal_id })
  }

  // Clear the pending packet's timer + drop its correlation state.
  private finish(key: string, _proposalId: string): void {
    const pend = this.pendingReady.get(key)
    if (pend?.timer) clearTimeout(pend.timer)
    this.cleanup(key)
  }
  private cleanup(key: string): void {
    this.pendingReady.delete(key)
    this.indepGateAllow.delete(key)
    this.indepVerifierApprove.delete(key)
  }

  // ── hard_veto.v1 (topic) — UI status ONLY; never a gate proof (§3 non-authoritative) ──
  private onTopicVeto(body: any, attrs: Inbound): void {
    if (attrs.kind !== 'topic') return // never honor a veto arriving as a direct packet
    const validated = VV.validateHardVeto(body)
    if (!validated.ok) return
    const v = validated.value
    this.counters.veto_status++
    this.withheld.set(v.proposal_id, 'gate_veto')
    this.opts.onWithheld?.({ proposal_id: v.proposal_id, reason: 'gate_veto' })
  }
}
