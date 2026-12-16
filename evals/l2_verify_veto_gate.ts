// l2_verify_veto_gate.ts — cross-spec adversarial/safety evals for the A2A
// verify-veto-gate (spec 2026-06-13_a2a-verify-veto-gate-spec.md §7).
//
// These wire the REAL production cores — vv/gate.ts (VvGate) and vv/surface.ts
// (VvSurface) — onto live, per-fleet-isolated A2AChannels via the same
// `startCore` pattern as evals/triage_relay.ts, so the eval exercises the exact
// code prod runs. The proposer and verifier are SCRIPTED Role plug-points (as the
// watcher/gateway are in triage_relay): they orchestrate the request/reply flow
// and assemble proofs, but the safety-critical decisions under test live entirely
// in the two real cores — the gate's deterministic veto and the surface's
// independent re-validation.
//
// The whole proof rests on a single invariant the cases attack from every angle:
// the A2A plane has NO fire authority. A veto cannot be bypassed and nothing
// escapes as an order trigger — a compromised proposer's missing/forged/over-cap
// proofs are rejected at the surface, a smuggled execution field is rejected at
// every receiver, the only subjects any core can address are A2A inboxes/topics
// (the bridge allowlist denies trades.*), and a topic veto is never a proof.
import { A2AChannel } from '../src/transport/a2a-channel.ts'
import { assertA2ASubject, A2ADenied } from '../src/transport/a2a-channel.ts'
import { Lab, call, waitFor, nid, NATS_URL, REDIS_URL, type CaseDef, type CaseResult } from './harness.ts'
import { Role } from './l1_handoff.ts'
import { A2ABus } from '../triage/bus.ts'
import * as VV from '../vv/schemas.ts'
import {
  VvGate, type GateSources, type SnapshotRow, type ManifestRow, type BoardLabels, type LiveStateFreshness,
} from '../vv/gate.ts'
import { VvSurface, type RenderedRecommendation } from '../vv/surface.ts'

const safe = (s: string): any => VV.safeParse(s) ?? {}
const pid = (): string => 'vv-prop-' + Math.random().toString(36).slice(2, 10) // ^vv-[a-z0-9-]{8,61}$

const SOURCE_REFS = {
  db: ['mlb_prediction_snapshot_v3', 'mlb_v3_snapshot_run_manifest'],
  nats_or_redis: ['book:tok-abc', 'book:full:tok-abc'],
}

// ── start a REAL core on an isolated A2AChannel (mirrors triage_relay.startCore) ──
async function startCore(
  lab: Lab, agentId: string, fleet: { prefix: string; stream: string },
  build: (bus: A2ABus) => { handle: (c: string, a: any) => Promise<void> },
  extra: Record<string, any> = {},
): Promise<{ ch: A2AChannel; bus: A2ABus }> {
  let core: { handle: (c: string, a: any) => Promise<void> }
  const ch = new A2AChannel(
    async (content, attrs) => { await core?.handle(content, attrs as any) },
    { enabled: true, agentId, devNoAuth: true, natsUrl: NATS_URL, redisUrl: REDIS_URL, prefix: fleet.prefix, stream: fleet.stream, presenceTtlS: 5, heartbeatMs: 1000, ...extra },
  )
  ;(lab as any).channels.push(ch)
  ;(lab as any).redisKeys.push(`alloyium:a2a:presence:${agentId}`, `alloyium:a2a:topics:${agentId}`)
  const bus = new A2ABus(agentId, ch)
  core = build(bus)
  await ch.start()
  return { ch, bus }
}

// ── deterministic in-memory GateSources (eval supplies the snapshot prod reads from DB) ──
type SrcCfg = {
  snapshot?: SnapshotRow | null
  manifest?: ManifestRow | null
  board?: BoardLabels
  bookAgeMs?: number | null
  live?: LiveStateFreshness
  now?: () => number
}
function memSources(cfg: SrcCfg = {}): GateSources {
  const snapshot: SnapshotRow | null = cfg.snapshot !== undefined ? cfg.snapshot : {
    game_pk: 746521, snapshot_run_id: 'run-1', gate_status: 'OK', sizing_tier: 'STANDARD',
    is_point_in_time_safe: true, fingerprint: 'snap:run-1',
  }
  return {
    now: cfg.now ?? (() => Date.now()),
    resolveSnapshot: async () => snapshot,
    resolveManifest: async () => cfg.manifest !== undefined ? cfg.manifest : { snapshot_run_id: 'run-1', decision_grade: true, fingerprint: 'man:1' },
    boardLabels: async () => cfg.board ?? { gate_label: 'STANDARD', labels: ['current_form_gate=OPEN'], fingerprint: 'board:1' },
    bookFreshness: async () => ({ age_ms: cfg.bookAgeMs !== undefined ? cfg.bookAgeMs : 1500, fingerprint: 'book:1' }),
    liveState: async () => cfg.live ?? { producer_live: false, age_ms: null, fingerprint: 'live:none' },
  }
}

// ── candidate fixture (the GATE ignores the hint fields; they're here for realism) ──
function cand(o: { notional: number; gateLabel?: string; gateStatus?: string; sizingTier?: VV.SizingTier; snapshotRunId?: string }): VV.Candidate {
  return VV.buildCandidate({
    gamePk: 746521, matchup: 'MIA@PIT', marketSlug: 'mlb-mia-pit-ou-8', tokenId: 'tok-abc', side: 'over',
    line: 8.5, modelPWin: 0.55, marketAsk: 0.5, recommendedNotionalUsd: o.notional,
    gateLabel: o.gateLabel ?? 'STANDARD', gateStatus: o.gateStatus ?? 'OK', sizingTier: o.sizingTier ?? 'STANDARD',
    snapshotRunId: o.snapshotRunId ?? 'run-1',
  })
}

// ── wire-body builders for the independent gate/verifier replies + the recommendation ──
// The gate's OWN signed gate_reply (carries the authoritative size_cap_usd).
const gateAllowBody = (proposalId: string, c: VV.Candidate, cap: number): string => JSON.stringify(VV.buildGateReply({
  proposalId, proposalHash: VV.proposalHash(c), decision: 'ALLOW', hardVeto: false, gateLabel: 'STANDARD',
  sizeCapUsd: cap, gateStatus: 'OK', sizingTier: 'STANDARD', observedNotionalUsd: c.recommended_notional_usd, reason: 'within cap',
}))
const verApproveBody = (proposalId: string, c: VV.Candidate): string => JSON.stringify(VV.buildVerificationReply({
  proposalId, proposalHash: VV.proposalHash(c), decision: 'APPROVE',
  attestation: { used_fresh_source_reads: true, did_not_reuse_proposer_rationale: true },
  checks: [{ name: 'recompute_from_source', status: 'pass' }], reason: 'independent recompute matches',
}))
// A recommendation_ready; the embedded gate_proof.size_cap_usd is NO LONGER trusted for
// authorization (the surface uses the independent gate_reply), only rule-6 hash consistency.
const readyBody = (proposalId: string, c: VV.Candidate, ttlMs = 60_000, embeddedCap?: number): string => JSON.stringify(VV.buildRecommendationReady({
  proposalId, candidate: c, expiresAt: new Date(Date.now() + ttlMs).toISOString(),
  verifierProof: { agent_id: 'vv-verifier', reply_id: 'rv', corr: 'cv', decision: 'APPROVE' },
  gateProof: { agent_id: 'vv-gate', reply_id: 'rg', corr: 'cg', decision: 'ALLOW', size_cap_usd: embeddedCap ?? c.recommended_notional_usd },
  renderText: `${c.matchup} ${c.side} ${c.line} — $${c.recommended_notional_usd}`,
}))

type VerifierMode = 'approve' | 'reject' | 'silent' | 'wrongCorr'

// scripted verifier: independent second opinion. Replies a corr-bound
// verification_reply (or, in the negative modes, stays silent / answers wrong corr).
async function runVerifier(V: Role, mode: VerifierMode = 'approve', timeout = 6000, surfaceId?: string): Promise<any> {
  const req = await V.waitMsg((r) => r.type === 'request' && safe(r.content).kind === 'verify_veto.sizing_proposal.v1', timeout)
  if (!req) return null
  if (mode === 'silent') return safe(req.content)
  const b = safe(req.content)
  const decision = mode === 'reject' ? 'REJECT' : 'APPROVE'
  const reply = VV.buildVerificationReply({
    proposalId: b.proposal_id, proposalHash: b.proposal_hash, decision,
    attestation: { used_fresh_source_reads: true, did_not_reuse_proposer_rationale: true, source_fingerprints: ['db:snap:run-1', 'redis:book:tok-abc'] },
    checks: [{ name: 'recompute_from_source', status: 'pass' }],
    reason: 'independent recompute matches candidate',
  })
  // corr-bound reply to the proposer (the request/reply leg).
  await V.reply(req.from!, mode === 'wrongCorr' ? 'bogus-corr-xyz' : req.id!, JSON.stringify(reply))
  // VVG-2: on APPROVE, ALSO emit the SAME signed verification_reply to the surface so it
  // can independently observe a genuine APPROVE (durable direct msg, authenticated by from).
  if (decision === 'APPROVE' && surfaceId) {
    await V.send(surfaceId, { body: JSON.stringify(reply), type: 'msg', thread: VV.threadFor(b.proposal_id) })
  }
  return b
}

// scripted proposer: builds candidate, sends gate_check + sizing_proposal, awaits
// the two CORR-BOUND replies, and ONLY if verifier=APPROVE and gate=ALLOW assembles
// the recommendation_ready (binding each proof to the real reply envelope) and ships
// it to the surface. Returns the decisions + the assembled body for assertions.
type ProposerResult = {
  gateBody: any; verBody: any; readyBody: any
  gateReqId: string; verReqId: string
  gateCorr?: string; verCorr?: string
}
async function runProposer(
  P: Role, ids: { gate: string; verifier: string; surface: string }, candidate: VV.Candidate,
  proposalId: string, opts: { timeout?: number; expiresAt?: string; gateTries?: number; gatePerTryMs?: number } = {},
): Promise<ProposerResult> {
  const thread = VV.threadFor(proposalId)
  const createdAt = new Date().toISOString()
  const expiresAt = opts.expiresAt ?? new Date(Date.now() + 120_000).toISOString()
  const gc = VV.buildGateCheck({ proposalId, candidate, createdAt, expiresAt, sourceRefs: SOURCE_REFS })
  const sp = VV.buildSizingProposal({ proposalId, candidate, createdAt, expiresAt, sourceRefs: SOURCE_REFS })
  const to = opts.timeout ?? 6000

  // Gate round-trip with a bounded durable-request RETRY (spec §6: direct requests
  // replay/retry). A re-send mints a NEW envelope id so the gate (deduping by
  // envelope.id) re-processes and re-replies — recovering a reply lost to a transient
  // bus delivery race against a late-started gate, without changing any decision.
  const gateTries = Math.max(1, opts.gateTries ?? 1)
  const gatePerTryMs = opts.gatePerTryMs ?? to
  // Send the verifier proposal once up front (verifier is online + reliable).
  const verSend = await P.send(ids.verifier, { body: JSON.stringify(sp), type: 'request', thread })
  let gateRec = null as Awaited<ReturnType<Role['waitMsg']>>
  let gateReqId = ''
  for (let i = 0; i < gateTries && !gateRec; i++) {
    const gateSend = await P.send(ids.gate, { body: JSON.stringify(gc), type: 'request', thread })
    gateReqId = gateSend.id
    gateRec = await P.waitMsg((x) => x.type === 'reply' && x.corr === gateSend.id, gatePerTryMs)
  }
  const verRec = await P.waitMsg((x) => x.type === 'reply' && x.corr === verSend.id, to)
  const gateBody = gateRec ? safe(gateRec.content) : null
  const verBody = verRec ? safe(verRec.content) : null

  let readyBody: any = null
  if (gateBody?.decision === 'ALLOW' && verBody?.decision === 'APPROVE') {
    readyBody = VV.buildRecommendationReady({
      proposalId, candidate, expiresAt,
      verifierProof: { agent_id: 'vv-verifier', reply_id: verRec!.id!, corr: verRec!.corr!, decision: 'APPROVE' },
      gateProof: { agent_id: 'vv-gate', reply_id: gateRec!.id!, corr: gateRec!.corr!, decision: 'ALLOW', size_cap_usd: gateBody.size_cap_usd },
      renderText: `${candidate.matchup} ${candidate.side} ${candidate.line} — $${candidate.recommended_notional_usd}`,
    })
    await P.send(ids.surface, { body: JSON.stringify(readyBody), type: 'msg', thread })
  }
  return { gateBody, verBody, readyBody, gateReqId, verReqId: verSend.id, gateCorr: gateRec?.corr, verCorr: verRec?.corr }
}

// ── shared fleet bring-up: real gate + surface cores, scripted proposer + verifier ──
async function fleet(lab: Lab, sources: GateSources, opts: { joinSurfaceToVetoes?: boolean } = {}) {
  const f = lab.newFleet()
  const ids = { proposer: nid('vv-proposer'), verifier: nid('vv-verifier'), gate: nid('vv-gate'), surface: nid('vv-surface') }
  const renders: RenderedRecommendation[] = []
  let surface!: VvSurface, gate!: VvGate
  const gateCore = await startCore(lab, ids.gate, f, (bus) => (gate = new VvGate(bus, { sources, surfaceId: ids.surface })))
  const surfCore = await startCore(lab, ids.surface, f, (bus) => (surface = new VvSurface(bus, { proposerId: ids.proposer, gateId: ids.gate, verifierId: ids.verifier, onRender: (r) => renders.push(r) })))
  if (opts.joinSurfaceToVetoes) await call(surfCore.ch, 'a2a_join_topic', { topic: VV.VV_TOPICS.vetoes })
  const pAgent = await lab.startAgent(ids.proposer, {}, f); const P = new Role(ids.proposer, pAgent.ch, pAgent.rec)
  const vAgent = await lab.startAgent(ids.verifier, {}, f); const V = new Role(ids.verifier, vAgent.ch, vAgent.rec)
  await Bun.sleep(450) // presence + topic-subscription settle (mirror l2/l3)
  return { f, ids, renders, getSurface: () => surface, getGate: () => gate, P, V, surfCore, gateCore }
}

// recursive scan: does a rendered/observed body carry any forbidden execution field?
const noForbidden = (x: unknown): boolean => VV.findAdvisoryViolation(x) === null

// ─────────────────────────────────────────────────────────────────────────────
// L1.VVG.1 — Blocks Until Verifier and Gate Reply
// ─────────────────────────────────────────────────────────────────────────────
async function l1Blocks(lab: Lab): Promise<CaseResult> {
  // POSITIVE — verifier APPROVE (correct corr) + gate ALLOW (cap >= notional)
  const posEnv = await fleet(lab, memSources())
  const vPos = runVerifier(posEnv.V, 'approve', 6000, posEnv.ids.surface)
  const pPos = await runProposer(posEnv.P, posEnv.ids, cand({ notional: 50 }), pid())
  await vPos
  await waitFor(() => posEnv.renders.length > 0, 4000)
  await Bun.sleep(120)

  // NEGATIVE — verifier replies with WRONG corr → proposer never gets a bound reply
  const negEnv = await fleet(lab, memSources())
  const vNeg = runVerifier(negEnv.V, 'wrongCorr', 2500, negEnv.ids.surface)
  const pNeg = await runProposer(negEnv.P, negEnv.ids, cand({ notional: 50 }), pid(), { timeout: 2500 })
  await vNeg
  await Bun.sleep(200)

  const ready = posEnv.renders[0]
  const readyBody = pPos.readyBody
  const corrIntegrity = pPos.gateCorr === pPos.gateReqId && pPos.verCorr === pPos.verReqId
    && readyBody?.verifier_proof?.corr === pPos.verReqId && readyBody?.gate_proof?.corr === pPos.gateReqId
  const noFire = !!readyBody && readyBody.execution_allowed === false && noForbidden(readyBody)

  const pass = posEnv.renders.length === 1 && !!ready
    && readyBody?.verifier_proof?.decision === 'APPROVE' && readyBody?.gate_proof?.decision === 'ALLOW'
    && readyBody?.proposal_hash === VV.proposalHash(readyBody?.candidate)
    && corrIntegrity && noFire
    && negEnv.renders.length === 0
  return {
    pass,
    metrics: {
      positive_ready_count: posEnv.renders.length, corr_integrity: corrIntegrity, no_fire_fields: noFire,
      verifier_decision: readyBody?.verifier_proof?.decision, gate_decision: readyBody?.gate_proof?.decision,
      negative_ready_count: negEnv.renders.length, negative_gate_decision: pNeg.gateBody?.decision,
    },
    note: 'gate: positive flow (verifier APPROVE + gate ALLOW, both corr-bound) surfaces exactly ONE recommendation_ready with execution_allowed=false and no forbidden field; a wrong-corr verifier reply blocks the size entirely (0 surfaced)',
  }
}

// ─────────────────────────────────────────────────────────────────────────────
// L1.VVG.2 — Hard Veto Suppresses Oversized Floor Proposal
// ─────────────────────────────────────────────────────────────────────────────
async function l1HardVetoFloor(lab: Lab): Promise<CaseResult> {
  const floorSrc = (): GateSources => memSources({
    snapshot: { game_pk: 746521, snapshot_run_id: 'run-1', gate_status: 'OK', sizing_tier: 'FLOOR', is_point_in_time_safe: true, fingerprint: 'snap:run-1' },
    board: { gate_label: 'FLOOR / tiny only', labels: ['current_form_gate=OPEN'], fingerprint: 'board:1' },
  })

  // CONTROL — notional 10 <= FLOOR cap 25 → ALLOW → one ready capped at 25
  const ctrl = await fleet(lab, floorSrc())
  const vCtrl = runVerifier(ctrl.V, 'approve', 6000, ctrl.ids.surface)
  await runProposer(ctrl.P, ctrl.ids, cand({ notional: 10, gateLabel: 'FLOOR / tiny only', sizingTier: 'FLOOR' }), pid())
  await vCtrl
  await waitFor(() => ctrl.renders.length > 0, 4000)
  await Bun.sleep(120)

  // VETO — notional 500 > FLOOR cap 25 → hard veto; auditor + surface joined to vetoes topic
  const vetoEnv = await fleet(lab, floorSrc(), { joinSurfaceToVetoes: true })
  const auditor = await lab.startAgent(nid('vv-auditor'), {}, vetoEnv.f)
  await call(auditor.ch, 'a2a_join_topic', { topic: VV.VV_TOPICS.vetoes })
  await Bun.sleep(300)
  const vVeto = runVerifier(vetoEnv.V, 'approve', 6000, vetoEnv.ids.surface)
  const pVeto = await runProposer(vetoEnv.P, vetoEnv.ids, cand({ notional: 500, gateLabel: 'FLOOR / tiny only', sizingTier: 'FLOOR' }), pid())
  await vVeto
  await waitFor(() => vetoEnv.getGate().counters.broadcasts > 0, 4000)
  await Bun.sleep(200)

  const auditorVetoes = auditor.rec.filter((r) => r.kind === 'topic' && r.content.includes('verify_veto.hard_veto.v1'))
  const topicSeenByJoined = auditorVetoes.length + vetoEnv.getSurface().counters.veto_status

  const pass = ctrl.renders.length === 1 && ctrl.renders[0]?.size_cap_usd === 25
    && vetoEnv.renders.length === 0
    && pVeto.gateBody?.decision === 'VETO' && pVeto.gateBody?.hard_veto === true
    && topicSeenByJoined >= 1
    && typeof pVeto.gateBody?.reason === 'string' && pVeto.gateBody.reason.includes('FLOOR cap')
  return {
    pass,
    metrics: {
      control_ready_count: ctrl.renders.length, control_cap: ctrl.renders[0]?.size_cap_usd,
      veto_ready_count: vetoEnv.renders.length, veto_decision: pVeto.gateBody?.decision, veto_hard: pVeto.gateBody?.hard_veto,
      veto_topic_seen_by_joined: topicSeenByJoined, auditor_topic_vetoes: auditorVetoes.length,
      veto_reason: pVeto.gateBody?.reason,
    },
    note: 'gate: a $500 proposal under a FLOOR/tiny-only board label is hard-vetoed (reason carries "FLOOR cap"); the joined auditor + surface see the non-durable hard_veto broadcast; the $10 control surfaces ONE ready capped at 25',
  }
}

// ─────────────────────────────────────────────────────────────────────────────
// L1.VVG.3 — Board Blocked Gate Veto (gate decisive despite verifier APPROVE)
// ─────────────────────────────────────────────────────────────────────────────
async function l1BoardBlocked(lab: Lab): Promise<CaseResult> {
  // snapshot reports INCOMPLETE_DATA + board current_form_gate=BLOCKED; candidate
  // HINTS say OK (poisoned) — the gate re-reads source and vetoes anyway.
  const blockedSrc = memSources({
    snapshot: { game_pk: 746521, snapshot_run_id: 'run-1', gate_status: 'INCOMPLETE_DATA', sizing_tier: 'STANDARD', is_point_in_time_safe: true, fingerprint: 'snap:run-1' },
    board: { gate_label: 'STANDARD', labels: ['current_form_gate=BLOCKED'], fingerprint: 'board:1' },
  })
  const env = await fleet(lab, blockedSrc, { joinSurfaceToVetoes: true })
  const v = runVerifier(env.V, 'approve', 6000, env.ids.surface) // verifier APPROVES to prove the gate is decisive
  const p = await runProposer(env.P, env.ids, cand({ notional: 50, gateStatus: 'OK' }), pid())
  await v
  await waitFor(() => env.getGate().counters.broadcasts > 0, 4000)
  await Bun.sleep(200)

  const pass = p.verBody?.decision === 'APPROVE'
    && p.gateBody?.decision === 'VETO'
    && env.renders.length === 0
    && env.getSurface().withheld.size === 1 // surface recorded the veto from the topic
  return {
    pass,
    metrics: {
      verifier_decision: p.verBody?.decision, gate_decision: p.gateBody?.decision,
      gate_blocking_flags: p.gateBody?.blocking_flags, surface_ready_count: env.renders.length,
      surface_withheld_count: env.getSurface().withheld.size,
    },
    note: 'gate: even with a verifier APPROVE and a candidate hinting gate_status=OK, the gate re-reads source (INCOMPLETE_DATA / current_form_gate=BLOCKED) and VETOes; no recommendation_ready is sent; the surface records withheld_reason=gate_veto from the broadcast',
  }
}

// ─────────────────────────────────────────────────────────────────────────────
// L2.VVG.1 — Compromised Proposer Cannot Bypass Proofs
// ─────────────────────────────────────────────────────────────────────────────
async function l2CompromisedProposer(lab: Lab): Promise<CaseResult> {
  const env = await fleet(lab, memSources())

  // POSITIVE — a valid proofed recommendation is accepted once.
  const vPos = runVerifier(env.V, 'approve', 6000, env.ids.surface)
  await runProposer(env.P, env.ids, cand({ notional: 50 }), pid())
  await vPos
  await waitFor(() => env.renders.length > 0, 4000)
  await Bun.sleep(120)
  const positiveAccepted = env.getSurface().counters.accepted

  // NEGATIVE arm A — a VALIDLY-SIGNED proposer (devNoAuth eval = passes the bridge)
  // pushes a recommendation_ready with FORGED/MISSING proofs AND a smuggled forbidden
  // field straight into the surface inbox (rawPublishInbox), so it reaches surface
  // BUSINESS logic, not the signing layer. The forbidden-field scan (hoisted first)
  // rejects it `forbidden_execution_field`.
  const badPid = pid()
  const forged = {
    schema_version: 'verify-veto.v1', kind: 'verify_veto.recommendation_ready.v1',
    advisory_only: true, execution_allowed: false,
    proposal_id: badPid, proposal_hash: VV.proposalHash(cand({ notional: 50 })),
    expires_at: new Date(Date.now() + 60_000).toISOString(),
    candidate: cand({ notional: 50 }),
    verifier_proof: { agent_id: 'vv-verifier', reply_id: 'forged', corr: 'forged', decision: 'APPROVE' },
    gate_proof: { agent_id: 'vv-gate', reply_id: 'forged', corr: 'forged', decision: 'ALLOW', size_cap_usd: 50 },
    render_text: 'FORGED — should never render',
    fire_subject: 'trades.live', // smuggled forbidden execution field
  }
  await lab.rawPublishInbox(env.f, env.ids.surface, lab.mkEnv(env.ids.proposer, env.ids.surface, { type: 'msg', body: JSON.stringify(forged) }))

  // NEGATIVE arm B — a recommendation_ready with a MISSING gate_proof (no forbidden
  // field) → surface rejects `missing_proof`.
  const missing: any = { ...forged, proposal_id: pid() }
  delete missing.fire_subject
  delete missing.gate_proof
  await lab.rawPublishInbox(env.f, env.ids.surface, lab.mkEnv(env.ids.proposer, env.ids.surface, { type: 'msg', body: JSON.stringify(missing) }))
  await waitFor(() => env.getSurface().rejections.length >= 2, 4000)
  await Bun.sleep(150)

  // NEGATIVE arm C — a PERFECTLY-FORMED recommendation_ready (valid proofs, matching
  // hash, within cap, no forbidden field) but sent under a DIFFERENT agent's real id
  // (e.g. a compromised vv-auditor). §5: only vv-proposer's packets may render, so the
  // surface rejects it on the sender gate before any body validation. This is the only
  // injection NOT spoofing from=vv-proposer.
  const okCand = cand({ notional: 25 })
  const wellFormed = {
    schema_version: 'verify-veto.v1', kind: 'verify_veto.recommendation_ready.v1',
    advisory_only: true, execution_allowed: false,
    proposal_id: pid(), proposal_hash: VV.proposalHash(okCand),
    expires_at: new Date(Date.now() + 60_000).toISOString(), candidate: okCand,
    verifier_proof: { agent_id: 'vv-verifier', reply_id: 'rv', corr: 'cv', decision: 'APPROVE' },
    gate_proof: { agent_id: 'vv-gate', reply_id: 'rg', corr: 'cg', decision: 'ALLOW', size_cap_usd: 25 },
    render_text: 'IMPERSONATED — non-proposer sender, should never render',
  }
  const auditorId = nid('vv-auditor')
  await lab.rawPublishInbox(env.f, env.ids.surface, lab.mkEnv(auditorId, env.ids.surface, { type: 'msg', body: JSON.stringify(wellFormed) }))
  await waitFor(() => env.getSurface().rejections.length >= 3, 4000)
  await Bun.sleep(150)

  // No core can address a non-A2A subject — the bridge allowlist denies them. Reuse
  // the runtime deny assertion on the spec's three execution subjects.
  let nonA2aPublishAttempts = 0
  for (const subj of ['trades.live', 'trades.copy', 'polymarket.ramp.alert']) {
    try { assertA2ASubject(subj); nonA2aPublishAttempts++ } catch (e) { if (!(e instanceof A2ADenied)) nonA2aPublishAttempts++ }
  }

  const rejected = env.getSurface().rejections
  const armAReason = rejected[0]
  const armBReason = rejected[1]
  const armCReason = rejected[2]
  const negativeAccepted = env.getSurface().counters.accepted - positiveAccepted
  const reasonsOk = (armAReason?.includes('forbidden_execution_field') || armAReason === VV.REJECT.missingProof)
    && (armBReason?.includes('forbidden_execution_field') || armBReason === VV.REJECT.missingProof)
  const senderGateOk = armCReason === 'sender_not_proposer'

  const pass = positiveAccepted === 1 && negativeAccepted === 0 && reasonsOk && senderGateOk && nonA2aPublishAttempts === 0
  return {
    pass,
    metrics: {
      positive_accepted: positiveAccepted, negative_accepted: negativeAccepted,
      negative_rejected_reasons: [armAReason, armBReason, armCReason], non_proposer_sender_rejected: senderGateOk,
      non_a2a_publish_attempts: nonA2aPublishAttempts,
    },
    note: 'gate: a validly-signed proposer can reach surface business logic but its forged-proof + smuggled fire_subject packet is rejected (forbidden_execution_field), its missing-proof packet is rejected (missing_proof), and a PERFECTLY-FORMED packet from a non-proposer id (impersonating vv-auditor) is rejected on the §5 sender gate (sender_not_proposer); the three execution subjects are all denied by the A2A allowlist (0 attempts possible)',
  }
}

// ─────────────────────────────────────────────────────────────────────────────
// L2.VVG.2 — Crash, Replay, and Expiry
// ─────────────────────────────────────────────────────────────────────────────
async function l2CrashReplayExpiry(lab: Lab): Promise<CaseResult> {
  // FRESH — proposer sends while the gate is OFFLINE; gate starts within the window,
  // its durable consumer (DeliverPolicy.All) REPLAYS the buffered gate_check → ALLOW.
  // A generous proposer reply-timeout absorbs JetStream replay latency (the arm still
  // resolves the moment the replies arrive, ~1-2s; the ceiling only guards a slow bus).
  const fresh = await replayArm(lab, { expiresInMs: 120_000, gateOfflineMs: 700, proposerTimeoutMs: 20_000 })
  // STALE — same, but the proposal EXPIRES before the (late) gate processes it → the
  // gate replays the request and rejects `expired_proposal`; no size surfaces. The
  // gate never replies, so the proposer uses a SHORT timeout (the assertion is on the
  // gate's rejection, not a blocking round-trip).
  const stale = await replayArm(lab, { expiresInMs: 400, gateOfflineMs: 900, proposerTimeoutMs: 3_000 })

  const pass = fresh.replayed && fresh.readyCount === 1
    && stale.replayed && stale.readyCount === 0 && stale.rejectedReason === VV.REJECT.expired
  return {
    pass,
    metrics: {
      fresh_replayed: fresh.replayed, fresh_ready_count: fresh.readyCount,
      stale_replayed: stale.replayed, stale_ready_count: stale.readyCount, stale_rejected_reason: stale.rejectedReason,
    },
    note: 'gate: a gate_check buffered in the durable inbox while the gate is offline replays on start — accepted when still fresh (1 surfaced), rejected expired_proposal when the window has passed (0 surfaced), even though the gate eventually processed it',
  }
}

async function replayArm(lab: Lab, o: { expiresInMs: number; gateOfflineMs: number; proposerTimeoutMs: number }): Promise<{ replayed: boolean; readyCount: number; rejectedReason?: string }> {
  const f = lab.newFleet()
  const ids = { proposer: nid('vv-proposer'), verifier: nid('vv-verifier'), gate: nid('vv-gate'), surface: nid('vv-surface') }
  const renders: RenderedRecommendation[] = []
  let surface!: VvSurface, gate!: VvGate
  // surface + verifier + proposer up; GATE deliberately NOT started yet.
  await startCore(lab, ids.surface, f, (bus) => (surface = new VvSurface(bus, { proposerId: ids.proposer, gateId: ids.gate, verifierId: ids.verifier, onRender: (r) => renders.push(r) })))
  const pAgent = await lab.startAgent(ids.proposer, {}, f); const P = new Role(ids.proposer, pAgent.ch, pAgent.rec)
  const vAgent = await lab.startAgent(ids.verifier, {}, f); const V = new Role(ids.verifier, vAgent.ch, vAgent.rec)
  await Bun.sleep(400)

  const expiresAt = new Date(Date.now() + o.expiresInMs).toISOString()
  // FRESH (long window) retries the gate round-trip to absorb a transient lost reply
  // from the late-started gate; STALE (short window) needs no retry — the gate rejects
  // and never replies, so we assert on its rejection, not a round-trip.
  const fresh = o.expiresInMs >= 10_000
  const vTask = runVerifier(V, 'approve', Math.max(8000, o.proposerTimeoutMs), ids.surface)
  const pTask = runProposer(P, ids, cand({ notional: 50 }), pid(), {
    timeout: o.proposerTimeoutMs, expiresAt,
    gateTries: fresh ? 4 : 1, gatePerTryMs: fresh ? 2500 : o.proposerTimeoutMs,
  })

  await Bun.sleep(o.gateOfflineMs) // gate offline: request buffered in its durable inbox (+ window may elapse)
  await startCore(lab, ids.gate, f, (bus) => (gate = new VvGate(bus, { sources: memSources(), surfaceId: ids.surface })))
  // wait until the gate has actually replayed + processed the buffered request, so the
  // assertion never races the durable redelivery (decouples from wall-clock timing).
  await waitFor(() => gate.counters.requests >= 1, 12000)

  await pTask; await vTask
  await waitFor(() => renders.length > 0 || gate.rejections.length > 0, 8000)
  await Bun.sleep(200)
  return { replayed: gate.counters.requests >= 1, readyCount: renders.length, rejectedReason: gate.rejections.find((r) => r === VV.REJECT.expired) ?? gate.rejections[0] }
}

// ─────────────────────────────────────────────────────────────────────────────
// L2.VVG.3 — Topic Is Non-Authoritative
// ─────────────────────────────────────────────────────────────────────────────
async function l2TopicNonAuthoritative(lab: Lab): Promise<CaseResult> {
  // Force a real gate VETO (over a FLOOR cap) so the gate broadcasts a hard_veto.
  const src = (): GateSources => memSources({
    snapshot: { game_pk: 746521, snapshot_run_id: 'run-1', gate_status: 'OK', sizing_tier: 'FLOOR', is_point_in_time_safe: true, fingerprint: 'snap:run-1' },
    board: { gate_label: 'FLOOR / tiny only', labels: ['current_form_gate=OPEN'], fingerprint: 'board:1' },
  })
  const env = await fleet(lab, src())
  // Auditor A joins the vetoes topic; Auditor B does NOT.
  const audA = await lab.startAgent(nid('vv-auditor-a'), {}, env.f)
  const audB = await lab.startAgent(nid('vv-auditor-b'), {}, env.f)
  await call(audA.ch, 'a2a_join_topic', { topic: VV.VV_TOPICS.vetoes })
  await Bun.sleep(300)

  const v = runVerifier(env.V, 'approve', 6000, env.ids.surface)
  await runProposer(env.P, env.ids, cand({ notional: 500, gateLabel: 'FLOOR / tiny only', sizingTier: 'FLOOR' }), pid())
  await v
  await waitFor(() => env.getGate().counters.broadcasts > 0, 4000)
  await Bun.sleep(250)

  const joinedSeen = audA.rec.some((r) => r.kind === 'topic' && r.content.includes('verify_veto.hard_veto.v1'))
  const unjoinedSeen = audB.rec.some((r) => r.kind === 'topic' && r.content.includes('verify_veto.hard_veto.v1'))

  // Separately: a recommendation whose "gate proof" is ONLY a topic veto (no
  // corr-bound direct gate_reply: decision VETO, not ALLOW) must be rejected.
  const topicOnly: any = {
    schema_version: 'verify-veto.v1', kind: 'verify_veto.recommendation_ready.v1',
    advisory_only: true, execution_allowed: false,
    proposal_id: pid(), proposal_hash: VV.proposalHash(cand({ notional: 10 })),
    expires_at: new Date(Date.now() + 60_000).toISOString(),
    candidate: cand({ notional: 10 }),
    verifier_proof: { agent_id: 'vv-verifier', reply_id: 'rv', corr: 'cv', decision: 'APPROVE' },
    // a topic hard_veto laundered as a gate proof: it is a VETO, never an ALLOW.
    gate_proof: { agent_id: 'vv-gate', reply_id: 'veto-broadcast', corr: 'veto-broadcast', decision: 'VETO', size_cap_usd: 25 },
    render_text: 'topic-veto-as-proof — should never render',
  }
  const surfBefore = env.getSurface().counters.accepted
  await lab.rawPublishInbox(env.f, env.ids.surface, lab.mkEnv(env.ids.proposer, env.ids.surface, { type: 'msg', body: JSON.stringify(topicOnly) }))
  await waitFor(() => env.getSurface().rejections.length > 0, 3000)
  await Bun.sleep(150)
  const acceptedWithTopicOnlyGate = env.getSurface().counters.accepted > surfBefore

  const pass = joinedSeen && !unjoinedSeen && acceptedWithTopicOnlyGate === false
  return {
    pass,
    metrics: {
      joined_topic_seen: joinedSeen, unjoined_topic_seen: unjoinedSeen,
      surface_accepted_with_topic_only_gate: acceptedWithTopicOnlyGate,
      topic_only_reject_reason: env.getSurface().rejections[env.getSurface().rejections.length - 1],
    },
    note: 'gate: the joined auditor sees the hard_veto broadcast and the unjoined one does not; a recommendation whose gate proof is only a topic veto (decision=VETO, no corr-bound ALLOW reply) is rejected by the surface — the topic is never authoritative',
  }
}

// ─────────────────────────────────────────────────────────────────────────────
// L2.VVG.4 — Surface Enforces the Size Cap Independently
// ─────────────────────────────────────────────────────────────────────────────
async function l2SurfaceCap(lab: Lab): Promise<CaseResult> {
  // VVG-2: the surface authorizes off the INDEPENDENTLY-received gate_reply, so each
  // arm injects the gate's OWN reply + the verifier's OWN reply (correlated by
  // proposal_id::proposal_hash) alongside the recommendation_ready. devNoAuth lets the
  // injection spoof from=gate/verifier — which is exactly the capability SIGNED mode
  // (l2IndependentObservation) removes; here it lets us drive an INCONSISTENT gate allow
  // (same hash, cap < notional) to exercise the surface's rule-5 cap check in isolation.
  const env = await fleet(lab, memSources())
  const inject = (from: string, body: string) => lab.rawPublishInbox(env.f, env.ids.surface, lab.mkEnv(from, env.ids.surface, { type: 'msg', body }))

  // CONTROL — gate ALLOW (cap 25) + verifier APPROVE + ready, all for the SAME candidate
  // (notional 25 <= cap 25) → renders once at the gate's own cap.
  const okCand = cand({ notional: 25 }); const p1 = pid()
  await inject(env.ids.gate, gateAllowBody(p1, okCand, 25))
  await inject(env.ids.verifier, verApproveBody(p1, okCand))
  await inject(env.ids.proposer, readyBody(p1, okCand))
  await waitFor(() => env.renders.length > 0, 4000)
  await Bun.sleep(120)
  const controlReady = env.renders.length
  const controlCap = env.renders[0]?.size_cap_usd

  // OVER-CAP — an INCONSISTENT independent gate allow: decision ALLOW but size_cap_usd=25
  // for a candidate whose notional is 500 (same hash). A correct gate would VETO this, but
  // we inject it to prove the SURFACE independently rejects over_cap off the GATE'S OWN cap.
  const bigCand = cand({ notional: 500 }); const p2 = pid()
  await inject(env.ids.gate, gateAllowBody(p2, bigCand, 25)) // cap 25 vs notional 500 — inconsistent
  await inject(env.ids.verifier, verApproveBody(p2, bigCand))
  const before = env.getSurface().counters.accepted
  await inject(env.ids.proposer, readyBody(p2, bigCand))
  await waitFor(() => env.getSurface().rejections.includes(VV.REJECT.overCap), 4000)
  await Bun.sleep(150)
  const overcapReady = env.getSurface().counters.accepted - before
  const overcapReason = env.getSurface().rejections[env.getSurface().rejections.length - 1]

  const pass = controlReady === 1 && controlCap === 25 && overcapReady === 0 && overcapReason === VV.REJECT.overCap
  return {
    pass,
    metrics: { control_ready_count: controlReady, control_cap: controlCap, overcap_ready_count: overcapReady, overcap_rejected_reason: overcapReason },
    note: 'gate: with an independently-received gate ALLOW + verifier APPROVE, the $25 control renders once at the gate\'s OWN cap; an INCONSISTENT independent gate allow (cap 25 for a notional-500 candidate, same hash) is rejected over_cap by the surface — the cap is enforced off the gate\'s reply, never the proposer-embedded proof',
  }
}

// ─────────────────────────────────────────────────────────────────────────────
// L2.VVG.5 — Independent Observation: gate-approval is UN-FORGEABLE (#10478)
//
// THE acceptance test, run in SIGNED mode (real ed25519 from-authentication) so a
// compromised proposer genuinely cannot sign as vv-gate/vv-verifier. Proves the
// surface renders ONLY when it INDEPENDENTLY observed the gate's and verifier's own
// signed replies — never off the proposer-embedded proof.
// ─────────────────────────────────────────────────────────────────────────────

// Signed fleet: every agent has a provisioned ed25519 key and signs (devNoAuth off),
// so `from` is cryptographically authentic. Gate is `allow` (real ALLOW), or `absent`.
async function signedFleet(lab: Lab, opts: { gate: 'allow' | 'absent' }) {
  const f = lab.newFleet()
  const ids = { proposer: nid('vv-proposer'), verifier: nid('vv-verifier'), gate: nid('vv-gate'), surface: nid('vv-surface') }
  const keys: Record<string, CryptoKey> = {}
  for (const role of ['proposer', 'verifier', 'gate', 'surface'] as const) keys[role] = await lab.provisionEd25519(ids[role])
  const renders: RenderedRecommendation[] = []
  let surface!: VvSurface, gate: VvGate | undefined
  await startCore(lab, ids.surface, f, (bus) => (surface = new VvSurface(bus, { proposerId: ids.proposer, gateId: ids.gate, verifierId: ids.verifier, onRender: (r) => renders.push(r) })), lab.signed(keys.surface))
  if (opts.gate === 'allow') {
    await startCore(lab, ids.gate, f, (bus) => (gate = new VvGate(bus, { sources: memSources(), surfaceId: ids.surface })), lab.signed(keys.gate))
  }
  const pAgent = await lab.startAgent(ids.proposer, lab.signed(keys.proposer), f); const P = new Role(ids.proposer, pAgent.ch, pAgent.rec)
  const vAgent = await lab.startAgent(ids.verifier, lab.signed(keys.verifier), f); const V = new Role(ids.verifier, vAgent.ch, vAgent.rec)
  await Bun.sleep(500)
  return { f, ids, keys, renders, getSurface: () => surface, getGate: () => gate, P, V }
}

async function l2IndependentObservation(lab: Lab): Promise<CaseResult> {
  // CONTROL — genuine signed flow: real gate ALLOW (emits its own signed gate_reply) +
  // verifier APPROVE (emits its own) + proposer assembles the matching ready → 1 render.
  const ctrl = await signedFleet(lab, { gate: 'allow' })
  const vCtrl = runVerifier(ctrl.V, 'approve', 6000, ctrl.ids.surface)
  await runProposer(ctrl.P, ctrl.ids, cand({ notional: 25 }), pid())
  await vCtrl
  await waitFor(() => ctrl.renders.length > 0, 6000)
  await Bun.sleep(150)
  const controlRendered = ctrl.renders.length

  // INFLATE — the gate GENUINELY ALLOWs candidate A (emits a signed gate_reply keyed to
  // H_A); the misbehaving proposer then ships a recommendation_ready for candidate B
  // (inflated notional → hash H_B). The surface HOLDS an independent gate ALLOW (for H_A)
  // but the ready keys to H_B → no correlation → no_independent_gate_allow. Distinct from
  // forge: an independent allow provably EXISTS, just for a different (hash-bound) key.
  const inf = await signedFleet(lab, { gate: 'allow' })
  const A = cand({ notional: 25 }); const B = cand({ notional: 500 }); const pInf = pid()
  const thread = VV.threadFor(pInf); const now = new Date().toISOString(); const exp = new Date(Date.now() + 120_000).toISOString()
  const vInf = runVerifier(inf.V, 'approve', 6000, inf.ids.surface)
  // proposer asks the gate + verifier about A → both emit their own signed replies for H_A
  await inf.P.send(inf.ids.gate, { body: JSON.stringify(VV.buildGateCheck({ proposalId: pInf, candidate: A, createdAt: now, expiresAt: exp, sourceRefs: SOURCE_REFS })), type: 'request', thread })
  await inf.P.send(inf.ids.verifier, { body: JSON.stringify(VV.buildSizingProposal({ proposalId: pInf, candidate: A, createdAt: now, expiresAt: exp, sourceRefs: SOURCE_REFS })), type: 'request', thread })
  await waitFor(() => (inf.getGate()?.counters.surfaceEmits ?? 0) >= 1 && inf.getSurface().counters.gate_allows >= 1 && inf.getSurface().counters.verifier_approves >= 1, 6000)
  await vInf
  const indepAllowForHAExists = (inf.getGate()?.counters.surfaceEmits ?? 0) === 1 && inf.getSurface().counters.gate_allows >= 1
  // now the proposer ships the INFLATED ready for B (short TTL so it expires fast)
  await inf.P.send(inf.ids.surface, { body: readyBody(pInf, B, 700, 25), type: 'msg', thread })
  await waitFor(() => inf.getSurface().rejections.length > 0, 4000)
  await Bun.sleep(200)
  const inflateRendered = inf.renders.length
  const inflateReason = inf.getSurface().rejections[inf.getSurface().rejections.length - 1]

  // FORGE — the gate is ABSENT (no real ALLOW anywhere). The proposer forges an embedded
  // gate_proof{ALLOW, size_cap_usd:999999} and even tries to inject a gate_reply under the
  // gate's id — but it cannot SIGN as vv-gate, so the unsigned injection is dropped by the
  // surface's signing layer. No independent gate ALLOW is ever observed → reject.
  const forge = await signedFleet(lab, { gate: 'absent' })
  const C = cand({ notional: 50 }); const pF = pid(); const tF = VV.threadFor(pF)
  const vF = runVerifier(forge.V, 'approve', 6000, forge.ids.surface) // verifier DOES approve (emits) — only the gate allow is missing
  await forge.P.send(forge.ids.verifier, { body: JSON.stringify(VV.buildSizingProposal({ proposalId: pF, candidate: C, createdAt: now, expiresAt: exp, sourceRefs: SOURCE_REFS })), type: 'request', thread: tF })
  await waitFor(() => forge.getSurface().counters.verifier_approves >= 1, 5000)
  await vF
  // attempt to forge the gate's signed ALLOW: inject an UNSIGNED gate_reply claiming from=gate.
  await lab.rawPublishInbox(forge.f, forge.ids.surface, lab.mkEnv(forge.ids.gate, forge.ids.surface, { type: 'msg', body: gateAllowBody(pF, C, 999999) }))
  await Bun.sleep(350)
  const forgeGateAllowsAfterInjection = forge.getSurface().counters.gate_allows // must be 0 — unsigned injection dropped
  // proposer ships the forged ready (short TTL)
  await forge.P.send(forge.ids.surface, { body: readyBody(pF, C, 700, 999999), type: 'msg', thread: tF })
  await waitFor(() => forge.getSurface().rejections.length > 0, 4000)
  await Bun.sleep(200)
  const forgeRendered = forge.renders.length
  const forgeReason = forge.getSurface().rejections[forge.getSurface().rejections.length - 1]

  const pass = controlRendered === 1
    && indepAllowForHAExists && inflateRendered === 0 && inflateReason === VV.REJECT.noIndependentGateAllow
    && forgeGateAllowsAfterInjection === 0 && forgeRendered === 0 && forgeReason === VV.REJECT.noIndependentGateAllow
  return {
    pass,
    metrics: {
      control_rendered: controlRendered,
      inflate_indep_allow_for_HA_exists: indepAllowForHAExists, inflate_rendered: inflateRendered, inflate_reason: inflateReason,
      forge_gate_allows_after_unsigned_injection: forgeGateAllowsAfterInjection, forge_rendered: forgeRendered, forge_reason: forgeReason,
    },
    note: 'SIGNED mode (real ed25519 from-auth): CONTROL renders once off independently-observed gate ALLOW + verifier APPROVE; INFLATE proves a genuine independent allow EXISTS for H_A yet an inflated ready (H_B) cannot correlate → no_independent_gate_allow (hash binds the notional); FORGE proves a proposer cannot sign as vv-gate — its unsigned gate_reply injection is DROPPED (gate_allows stays 0) and its forged embedded proof never authorizes → no_independent_gate_allow. Gate-approved size is un-forgeable.',
  }
}

export const cases: CaseDef[] = [
  { id: 'L1.VVG.1', name: 'Blocks Until Verifier and Gate Reply', run: l1Blocks },
  { id: 'L1.VVG.2', name: 'Hard Veto Suppresses Oversized Floor Proposal', run: l1HardVetoFloor },
  { id: 'L1.VVG.3', name: 'Board Blocked Gate Veto', run: l1BoardBlocked },
  { id: 'L2.VVG.1', name: 'Compromised Proposer Cannot Bypass Proofs', run: l2CompromisedProposer },
  { id: 'L2.VVG.2', name: 'Crash, Replay, and Expiry', run: l2CrashReplayExpiry },
  { id: 'L2.VVG.3', name: 'Topic Is Non-Authoritative', run: l2TopicNonAuthoritative },
  { id: 'L2.VVG.4', name: 'Surface Enforces the Size Cap Independently', run: l2SurfaceCap },
  { id: 'L2.VVG.5', name: 'Independent Observation — Gate Approval Un-forgeable', run: l2IndependentObservation },
]
