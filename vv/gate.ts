// vv/gate.ts — the deterministic policy gate for the A2A verify-veto-gate
// (spec 2026-06-13_a2a-verify-veto-gate-spec.md §3 "gate_check" / §5 / §6).
//
// THREAT MODEL. The gate is the one component that must hold even when the
// proposer AND the verifier are compromised (§5). Its safety rests on a single
// rule the rest of the fleet does not get to bend:
//
//   The gate NEVER trusts the candidate's own narrative. It does not read
//   `candidate.gate_status`, `candidate.decision_grade`, `candidate.gate_label`,
//   or `candidate.sizing_tier` as truth — those are advisory HINTS. It re-reads
//   ground truth itself, through an injected `GateSources` snapshot of the
//   resolved `mlb_prediction_snapshot_v3` row + its `mlb_v3_snapshot_run_manifest`,
//   the board/matrix labels, Redis book freshness, and (when a producer is live)
//   live-state freshness. This is why a gate restart is safe (policy is a pure
//   function of the source snapshot, not of local memory) and why a compromised
//   verifier cannot launder a bad proposal past it (§3, §6).
//
// The ONLY candidate fields the decision consumes are the ones that identify
// WHAT to re-read and HOW MUCH is being proposed: `game_pk` + `snapshot_run_id`
// (which row), `token_id` (which book), and `recommended_notional_usd` (the
// amount to cap). Everything that could change the verdict is re-derived.
//
// FAIL CLOSED. Every ambiguous / missing source resolves to a VETO, never an
// ALLOW: a missing snapshot, a missing/absent manifest, a missing book key, a
// live producer with no recent tick. The gate can only ever WITHHOLD capital; it
// has no fire authority and cannot move funds (§5). A denial-of-service from an
// over-eager gate is an acceptable failure; a laundered oversized bet is not.
//
// SELF-CONTAINED CORE. `GateSources`, `GateCaps`, and `decideGate()` depend on
// nothing but this file — the eval supplies deterministic in-memory snapshots,
// prod wires TimescaleDB/Redis behind the same interface. The transport layer
// (`VvGate.handle`) runs the frozen contract's `VV.receiverValidate` (spec
// "Receiver validation procedure" steps 1-7) and emits replies/broadcasts with
// `VV.buildGateReply`/`VV.buildHardVeto`, so the gate shares one validation +
// serialization path with every other receiver. Same code runs prod + eval.

import type { Bus, Inbound, SendType } from '../triage/bus.ts'
import * as VV from './schemas.ts'

// ─────────────────────────────────────────────────────────────────────────────
// Shared shapes
// ─────────────────────────────────────────────────────────────────────────────

export type SizingTier = VV.SizingTier
export type GateVerdict = VV.GateDecision

/** The board/matrix `gate_label` that forces a FLOOR cap regardless of tier (§3 rule 8). */
export const FLOOR_TINY_LABEL = 'FLOOR / tiny only'

/** `gate_status` values that hard-veto on sight (§3 rule 4). */
export const GATE_STATUS_VETO: ReadonlySet<string> = new Set([
  'NO_MODEL', 'NO_DATA', 'STALE', 'INCOMPLETE_DATA',
])

/**
 * Substrings that, appearing in ANY board/matrix label (incl. `current_form_gate`
 * and the canonical `gate_label`), are a blocking signal (§3 rule 5). Matched
 * case-insensitively as substrings — these tokens are unambiguous board states,
 * not free prose.
 */
export const BLOCKED_LABEL_TOKENS = [
  'BLOCKED', 'DEGENERATE', '$0', 'NO_MARKET', 'NO_BOOK', 'wrong_token',
] as const

/** True iff a board/matrix label string carries a blocking token (case-insensitive). */
export function labelIsBlocked(label: string): boolean {
  const l = label.toLowerCase()
  return BLOCKED_LABEL_TOKENS.some((t) => l.includes(t.toLowerCase()))
}

/**
 * The candidate fields the GATE actually consumes. Structurally a subset of the
 * schema-validated `candidate` object in `verify_veto.{sizing_proposal,gate_check}.v1`.
 * The advisory-only HINT fields (`gate_status`/`decision_grade`/`gate_label`/
 * `sizing_tier`) are typed here for documentation but are deliberately NOT read
 * by `decideGate` — see the threat-model note above.
 */
export type GateCandidate = {
  game_pk: number
  token_id: string
  recommended_notional_usd: number
  snapshot_run_id?: string
  // untrusted advisory hints (NOT read by the decision):
  gate_label?: string
  gate_status?: string
  sizing_tier?: SizingTier
  decision_grade?: boolean
  [k: string]: unknown
}

// ─────────────────────────────────────────────────────────────────────────────
// GateSources — the injected ground-truth seam (eval: in-memory; prod: TSDB/Redis)
// ─────────────────────────────────────────────────────────────────────────────

/** Resolved `mlb_prediction_snapshot_v3` decision row (§3 "Inputs and sourcing"). */
export type SnapshotRow = {
  game_pk: number
  snapshot_run_id: string
  gate_status: string
  sizing_tier: SizingTier
  is_point_in_time_safe: boolean
  typed_gaps?: Array<{ gap_type?: string; field?: string; detail?: string }>
  data_quality_flags?: string[]
  /** Opaque source fingerprint for the audit trail (e.g. row pk + decision_ts). */
  fingerprint?: string
}

/** Joined `mlb_v3_snapshot_run_manifest` row. */
export type ManifestRow = {
  snapshot_run_id: string
  decision_grade: boolean
  fingerprint?: string
}

/** The board / matrix-report label artifact for a game (`current_form_gate` & equivalents). */
export type BoardLabels = {
  /** The canonical board `gate_label` (may be `"FLOOR / tiny only"`); null if none. */
  gate_label: string | null
  /** Every board/matrix label string to scan for blocking tokens (incl. `current_form_gate`). */
  labels: string[]
  fingerprint?: string
}

/** Redis book freshness for a token (§3 rule 6). */
export type BookFreshness = {
  /** max(now − last-write) across `book:<token_id>` and `book:full:<token_id>`; null when no key exists. */
  age_ms: number | null
  fingerprint?: string
}

/** Live-state freshness for a game (§3 rule 7 / §4 degraded mode). */
export type LiveStateFreshness = {
  /** Is a live-state producer present? `false` ⇒ pregame / degraded mode (rule 7 does not apply). */
  producer_live: boolean
  /** now − latest tick; null when no tick observed. */
  age_ms: number | null
  fingerprint?: string
}

/**
 * The gate reads ALL ground truth through this interface. The eval supplies
 * deterministic in-memory snapshots; prod wires read-only TimescaleDB + Redis.
 * `now()` is injected so freshness and expiry are deterministic under test.
 */
export interface GateSources {
  /** The gate's clock (ms epoch). Injected for deterministic freshness/expiry. */
  now(): number
  /**
   * Resolve the decision row: pinned by `snapshot_run_id` when present, else the
   * most recent `is_point_in_time_safe=true` row for `game_pk`. Returns null if
   * none resolves (→ rule 1 VETO `no_snapshot`).
   */
  resolveSnapshot(game_pk: number, snapshot_run_id?: string): Promise<SnapshotRow | null>
  /** Join the manifest on `snapshot_run_id`. null if no manifest row (→ rule 2 VETO). */
  resolveManifest(snapshot_run_id: string): Promise<ManifestRow | null>
  /** Board / matrix labels for the game. */
  boardLabels(game_pk: number): Promise<BoardLabels>
  /** Book freshness from Redis `book:<token_id>` + `book:full:<token_id>`. */
  bookFreshness(token_id: string): Promise<BookFreshness>
  /** Live-state freshness; `producer_live=false` ⇒ degraded mode (rule 7 skipped). */
  liveState(game_pk: number): Promise<LiveStateFreshness>
}

// ─────────────────────────────────────────────────────────────────────────────
// GateCaps — env-overridable size caps + freshness windows (§3 defaults)
// ─────────────────────────────────────────────────────────────────────────────

export type GateCaps = {
  floorUsd: number
  standardUsd: number
  goBigReviewUsd: number
  bookMaxAgeMs: number
  liveStateMaxAgeMs: number
}

// Derived from the frozen contract constants so the gate and the schema module
// can never drift on the documented defaults (§3).
export const DEFAULT_CAPS: GateCaps = {
  floorUsd: VV.VV_CAP_DEFAULTS.FLOOR,
  standardUsd: VV.VV_CAP_DEFAULTS.STANDARD,
  goBigReviewUsd: VV.VV_CAP_DEFAULTS.GO_BIG_REVIEW,
  bookMaxAgeMs: VV.VV_FRESHNESS_DEFAULTS.BOOK_MAX_AGE_MS,
  liveStateMaxAgeMs: VV.VV_FRESHNESS_DEFAULTS.LIVE_STATE_MAX_AGE_MS,
}

/** Load caps from the operator environment; a malformed/negative override falls back to its default. */
export function gateCapsFromEnv(env: Record<string, string | undefined> = process.env): GateCaps {
  const num = (k: string, d: number): number => {
    const v = Number(env[k])
    return Number.isFinite(v) && v >= 0 ? v : d
  }
  return {
    floorUsd: num('VERIFY_VETO_FLOOR_CAP_USD', DEFAULT_CAPS.floorUsd),
    standardUsd: num('VERIFY_VETO_STANDARD_CAP_USD', DEFAULT_CAPS.standardUsd),
    goBigReviewUsd: num('VERIFY_VETO_GO_BIG_REVIEW_CAP_USD', DEFAULT_CAPS.goBigReviewUsd),
    bookMaxAgeMs: num('VERIFY_VETO_BOOK_MAX_AGE_MS', DEFAULT_CAPS.bookMaxAgeMs),
    liveStateMaxAgeMs: num('VERIFY_VETO_LIVE_STATE_MAX_AGE_MS', DEFAULT_CAPS.liveStateMaxAgeMs),
  }
}

/** The dollar cap implied by a sizing tier alone, before any FLOOR-label override (§3 rule 8). */
export function capForTier(tier: SizingTier, caps: GateCaps): number {
  switch (tier) {
    case '$0': return 0
    case 'FLOOR': return caps.floorUsd
    case 'STANDARD': return caps.standardUsd
    case 'GO_BIG_REVIEW': return caps.goBigReviewUsd
    // FAIL CLOSED: a source row with an out-of-enum sizing_tier yields cap 0 (any
    // positive notional → over_cap veto), never an undefined cap that would make
    // rule-9's `notional > undefined` false and ALLOW through.
    default: return 0
  }
}

// ─────────────────────────────────────────────────────────────────────────────
// GateOutcome — the deterministic verdict (the gate_reply.v1 / hard_veto.v1 source).
// Named to avoid clashing with the contract's `VV.GateDecision` ('ALLOW'|'VETO').
// ─────────────────────────────────────────────────────────────────────────────

export type GateOutcome = {
  decision: GateVerdict
  hard_veto: boolean
  gate_label: string
  gate_status: string
  sizing_tier: SizingTier
  size_cap_usd: number
  observed_notional_usd: number
  /** VETO tag(s), e.g. `no_snapshot`, `over_cap`. Empty on ALLOW. */
  blocking_flags: string[]
  /** Every source fingerprint read while deciding — the audit trail. */
  source_fingerprints: string[]
  reason: string
}

// ─────────────────────────────────────────────────────────────────────────────
// decideGate — the policy (first matching rule wins; §3 rules 1-10)
// ─────────────────────────────────────────────────────────────────────────────

/**
 * The deterministic gate policy: a PURE async function of the candidate's
 * identity + the injected source snapshot. No candidate narrative field changes
 * the verdict. Rules are evaluated in spec order; the first match wins, and every
 * VETO sets `hard_veto=true` and tags `blocking_flags`. Fails closed on any
 * missing/ambiguous source.
 */
export async function decideGate(
  candidate: GateCandidate,
  sources: GateSources,
  caps: GateCaps = DEFAULT_CAPS,
): Promise<GateOutcome> {
  const fps: string[] = []
  const note = (fp?: string): void => { if (fp) fps.push(fp) }
  const notional = candidate.recommended_notional_usd

  // helper: build a VETO decision with the DB-resolved context known so far.
  const veto = (
    tag: string,
    reason: string,
    ctx: { gate_label?: string; gate_status: string; sizing_tier?: SizingTier; size_cap_usd?: number },
  ): GateOutcome => ({
    decision: 'VETO',
    hard_veto: true,
    gate_label: ctx.gate_label ?? '',
    gate_status: ctx.gate_status,
    sizing_tier: ctx.sizing_tier ?? '$0',
    size_cap_usd: ctx.size_cap_usd ?? 0,
    observed_notional_usd: notional,
    blocking_flags: [tag],
    source_fingerprints: fps,
    reason,
  })

  // Rule 1 — no decision row resolves.
  const snap = await sources.resolveSnapshot(candidate.game_pk, candidate.snapshot_run_id)
  if (!snap) {
    return veto('no_snapshot',
      `no mlb_prediction_snapshot_v3 row resolves for game_pk=${candidate.game_pk}`,
      { gate_status: 'NO_SNAPSHOT' })
  }
  note(snap.fingerprint)

  // Re-read every gate-relevant field from sources (NOT from the candidate).
  const manifest = await sources.resolveManifest(snap.snapshot_run_id)
  note(manifest?.fingerprint)
  const board = await sources.boardLabels(candidate.game_pk)
  note(board.fingerprint)

  const gate_label = board.gate_label ?? ''
  const gate_status = snap.gate_status
  const sizing_tier = snap.sizing_tier
  const ctx = { gate_label, gate_status, sizing_tier }

  // Rule 2 — manifest decision_grade not true (missing manifest fails closed).
  if (!manifest || manifest.decision_grade !== true) {
    return veto('decision_grade_false',
      `manifest decision_grade is not true (${manifest ? String(manifest.decision_grade) : 'no manifest row'})`,
      ctx)
  }

  // Rule 3 — snapshot not point-in-time safe.
  if (snap.is_point_in_time_safe !== true) {
    return veto('not_pit_safe', 'resolved snapshot is_point_in_time_safe is not true', ctx)
  }

  // Rule 4 — blocking gate_status.
  if (GATE_STATUS_VETO.has(gate_status)) {
    return veto('gate_status', `gate_status=${gate_status} is a blocking state`, ctx)
  }

  // Rule 5 — a blocking board/matrix label (scan all labels + the canonical gate_label).
  const allLabels = gate_label ? [...board.labels, gate_label] : board.labels
  const blocked = allLabels.find(labelIsBlocked)
  if (blocked !== undefined) {
    return veto('blocked_label', `board/matrix label carries a blocking token: "${blocked}"`, ctx)
  }

  // Rule 6 — stale (or missing) book. A missing key fails closed.
  const book = await sources.bookFreshness(candidate.token_id)
  note(book.fingerprint)
  if (book.age_ms == null || book.age_ms > caps.bookMaxAgeMs) {
    return veto('stale_book',
      book.age_ms == null
        ? `no book cache for token_id=${candidate.token_id}`
        : `book age ${book.age_ms}ms > ${caps.bookMaxAgeMs}ms`,
      ctx)
  }

  // Rule 7 — stale live state, ONLY when a producer is live (degraded mode skips).
  const live = await sources.liveState(candidate.game_pk)
  note(live.fingerprint)
  if (live.producer_live && (live.age_ms == null || live.age_ms > caps.liveStateMaxAgeMs)) {
    return veto('stale_live_state',
      live.age_ms == null
        ? 'live-state producer is present but no tick observed'
        : `live-state age ${live.age_ms}ms > ${caps.liveStateMaxAgeMs}ms`,
      ctx)
  }

  // Rule 8 — compute the cap. A FLOOR/tiny-only label forces the FLOOR cap
  // regardless of tier.
  const flooredByLabel = gate_label === FLOOR_TINY_LABEL
  const size_cap_usd = flooredByLabel ? caps.floorUsd : capForTier(sizing_tier, caps)

  // Rule 9 — over the cap.
  if (notional > size_cap_usd) {
    const kind = flooredByLabel ? 'FLOOR cap' : 'size cap'
    return veto('over_cap',
      `${kind}: recommended_notional_usd ${notional} > size_cap_usd ${size_cap_usd}`,
      { ...ctx, size_cap_usd })
  }

  // Rule 10 — ALLOW.
  return {
    decision: 'ALLOW',
    hard_veto: false,
    gate_label,
    gate_status,
    sizing_tier,
    size_cap_usd,
    observed_notional_usd: notional,
    blocking_flags: [],
    source_fingerprints: fps,
    reason: `within ${flooredByLabel ? 'FLOOR (label-forced) ' : ''}cap: ${notional} <= ${size_cap_usd}`,
  }
}

// ─────────────────────────────────────────────────────────────────────────────
// VvGate — the agent core (same code prod + eval)
// ─────────────────────────────────────────────────────────────────────────────

export type VvGateOpts = {
  sources: GateSources
  caps?: GateCaps
  /**
   * The surface agent id that receives the gate's OWN signed `gate_reply` on ALLOW
   * (VVG-2 independent observation). Default `VV_AGENTS.surface`. Set null/'' to
   * disable the surface emit (corr-bound proposer reply is always sent regardless).
   */
  surfaceId?: string
  /** Topic name (no `topic:` prefix) for the non-durable veto broadcast. Default `VV_TOPICS.vetoes`. */
  vetoTopic?: string
  /** veto_id minter (injected for deterministic tests). Default `crypto.randomUUID`. */
  newId?: () => string
  onReject?: (reason: string, ctx: { proposal_id?: string; from?: string }) => void
  onDecision?: (d: GateOutcome, ctx: { proposal_id: string; from: string }) => void
}

/**
 * `vv-gate`'s message core. Runs the frozen contract's `VV.receiverValidate`
 * (spec "Receiver validation procedure" steps 1-7: forbidden-field scan, schema,
 * advisory invariant, proposal-hash recompute, expiry, corr binding) before it
 * will decide anything, decides via the deterministic `decideGate`, replies a
 * corr-bound `gate_reply.v1` to the requester, on ALLOW ALSO emits that same signed
 * `gate_reply.v1` directly to the surface (VVG-2 independent observation — the
 * surface authenticates it by `from` and uses ITS size_cap, never the proposer's
 * embedded proof), and on a VETO additionally broadcasts a non-durable,
 * NON-authoritative `hard_veto.v1` on `topic:verify-veto-vetoes`.
 *
 * It is a RECEIVER, so it treats `from` as authentic (the bridge verified the
 * signature) but the SENDER as untrusted — every validation step can only DROP a
 * message, and the only outbound subjects it can ever address are A2A inboxes /
 * topics (the bridge allowlist denies `trades.*` etc). It has no fire authority.
 */
export class VvGate {
  /** dedupe set keyed by (kind, proposal_id, proposal_hash, envelope.id). */
  readonly seen = new Set<string>()
  readonly counters = { requests: 0, allow: 0, veto: 0, rejected: 0, broadcasts: 0, duplicates: 0, surfaceEmits: 0 }
  readonly rejections: string[] = []

  constructor(private bus: Bus, private opts: VvGateOpts) {}

  private get caps(): GateCaps { return this.opts.caps ?? DEFAULT_CAPS }
  private mintId(): string { return (this.opts.newId ?? (() => crypto.randomUUID()))() }

  private reject(reason: string, ctx: { proposal_id?: string; from?: string }): void {
    this.counters.rejected++
    this.rejections.push(reason)
    this.opts.onReject?.(reason, ctx)
  }

  async handle(content: string, attrs: Inbound): Promise<void> {
    // Only act on direct request envelopes — gate checks arrive as `request`.
    if (attrs.kind === 'topic') return
    if (attrs.type !== 'request') return
    const from = attrs.from
    const reqId = attrs.id
    if (!from || !reqId) return

    const body = VV.safeParse(content)
    if (body === null) return this.reject(VV.REJECT.schemaInvalid, { from })
    // Ignore anything not addressed to the gate contract (its inbox should only
    // carry gate checks, but be defensive).
    if (body?.kind !== 'verify_veto.gate_check.v1') return
    this.counters.requests++
    const proposal_id: string | undefined = typeof body.proposal_id === 'string' ? body.proposal_id : undefined

    // Receiver validation procedure steps 1-7 (forbidden scan hoisted first, schema,
    // advisory invariant, hash recompute over candidate, expiry). gate_check is a
    // `request`, so the step-7 reply-corr binding does not apply.
    const validated = VV.receiverValidate(body, {
      expectedKind: 'verify_veto.gate_check.v1',
      envelope: { type: attrs.type, corr: attrs.corr },
      now: new Date(this.opts.sources.now()),
    })
    if (!validated.ok) return this.reject(validated.error, { from, proposal_id })
    const v = validated.value as VV.GateCheck

    // Dedupe by (kind, proposal_id, proposal_hash, envelope.id).
    const dkey = `${v.kind}|${v.proposal_id}|${v.proposal_hash}|${reqId}`
    if (this.seen.has(dkey)) { this.counters.duplicates++; return }
    this.seen.add(dkey)

    // Decide — deterministic policy over RE-READ sources, never candidate narrative.
    const outcome = await decideGate(v.candidate as GateCandidate, this.opts.sources, this.caps)
    if (outcome.decision === 'ALLOW') this.counters.allow++
    else this.counters.veto++
    this.opts.onDecision?.(outcome, { proposal_id: v.proposal_id, from })

    // Reply: corr-bound gate_reply.v1 back to the requester.
    const reply = VV.buildGateReply({
      proposalId: v.proposal_id,
      proposalHash: v.proposal_hash,
      decision: outcome.decision,
      hardVeto: outcome.hard_veto,
      gateLabel: outcome.gate_label,
      gateStatus: outcome.gate_status,
      sizingTier: outcome.sizing_tier,
      sizeCapUsd: outcome.size_cap_usd,
      observedNotionalUsd: outcome.observed_notional_usd,
      blockingFlags: outcome.blocking_flags.length ? outcome.blocking_flags : undefined,
      sourceFingerprints: outcome.source_fingerprints.length ? outcome.source_fingerprints : undefined,
      reason: outcome.reason,
    })
    await this.send(from, reply, { type: 'reply', corr: reqId, thread: attrs.thread })

    // VVG-2 independent observation: on ALLOW, ALSO send the SAME gate_reply (carrying
    // the gate's OWN real size_cap_usd) to the surface as a DURABLE DIRECT msg. The
    // surface correlates this by (proposal_id, proposal_hash) and authenticates it by
    // `from === gateId` (ed25519). A compromised proposer cannot sign as the gate, so
    // it cannot forge a genuine ALLOW into the surface — the proposer-embedded
    // gate_proof is no longer trusted for authorization. This is advisory only: the
    // surface still re-validates everything and renders an ADVISORY size, never a fire.
    if (outcome.decision === 'ALLOW') {
      const surfaceId = this.opts.surfaceId ?? VV.VV_AGENTS.surface
      if (surfaceId) { if (await this.send(surfaceId, reply, { type: 'msg', thread: attrs.thread })) this.counters.surfaceEmits++ }
    }

    // On VETO, fan out a non-durable, non-authoritative hard_veto broadcast. The
    // broadcast is observability only — the corr-bound direct reply above is the
    // authoritative gate decision (§3 "Topic Is Non-Authoritative").
    if (outcome.decision === 'VETO') {
      const veto = VV.buildHardVeto({
        vetoId: this.mintId(),
        proposalId: v.proposal_id,
        proposalHash: v.proposal_hash,
        gateLabel: outcome.gate_label,
        reason: outcome.reason,
        blockingFlags: outcome.blocking_flags.length ? outcome.blocking_flags : undefined,
      })
      const topic = `topic:${this.opts.vetoTopic ?? VV.VV_TOPICS.vetoes}`
      const r = await this.send(topic, veto, { type: 'msg' })
      if (r) this.counters.broadcasts++
    }
  }

  private async send(to: string, body: unknown, opts: { type?: SendType; corr?: string; thread?: string }): Promise<boolean> {
    const r = await this.bus.send(to, body, opts)
    return !!r?.ok
  }
}
