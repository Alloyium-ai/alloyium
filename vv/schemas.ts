// vv/schemas.ts — KEYSTONE wire contracts for the A2A verify-veto-gate
// (spec 2026-06-13_a2a-verify-veto-gate-spec.md §3). Pure, transport-free:
// structural validators, builders, the RFC 8785 JCS `proposal_hash`, the
// recursive forbidden-execution-field scan, the §"Receiver validation
// procedure" steps 1-7, and advisory-only guards — shared by the production
// agent cores (proposer/verifier/gate/surface) AND the integration eval so
// positive and negative arms exercise the EXACT contracts the handlers use.
//
// ADVISORY-ONLY is structural here, exactly as in triage/schemas.ts but with the
// verify-veto invariant: every body carries advisory_only:true /
// execution_allowed:false (NOT fire_authority), and any execution-shaped key at
// ANY depth makes the body invalid. The gate is a quorum + coordination layer:
// it can recommend, withhold, or veto. It never fires.
//
// Transport: cores import the SAME `Bus`/`A2ABus`/`Inbound` from triage/bus.ts
// verbatim — there is deliberately no vv bus.

import { createHash } from 'node:crypto'

// ── identifiers ────────────────────────────────────────────────────────────────
// Agent ids and topic names that become A2A subjects must match the bridge token
// pattern (a2a-channel.ts TOKEN_RE). proposal_id has its own tighter pattern.
export const TOKEN_RE = /^[a-z0-9-]{1,64}$/
export const isToken = (s: unknown): s is string => typeof s === 'string' && TOKEN_RE.test(s)

// `^vv-[a-z0-9-]{8,61}$` (spec §verify_veto.sizing_proposal.v1). 11..64 chars total,
// so `thread = "verify-veto:" + proposal_id` stays well under the bridge's 128 cap.
export const PROPOSAL_ID_RE = /^vv-[a-z0-9-]{8,61}$/
export const isProposalId = (s: unknown): s is string => typeof s === 'string' && PROPOSAL_ID_RE.test(s)
export const HASH_RE = /^sha256:[a-f0-9]{64}$/
export const isProposalHash = (s: unknown): s is string => typeof s === 'string' && HASH_RE.test(s)

// ── wire constants (frozen contract surface) ────────────────────────────────────
export const SCHEMA_VERSION = 'verify-veto.v1' as const
export const OPERATOR_PAIN_CONTEXT = 'prevent oversized bets that override board gate_label' as const

export const VV_AGENTS = {
  proposer: 'vv-proposer',
  verifier: 'vv-verifier',
  gate: 'vv-gate',
  surface: 'vv-surface',
  auditor: 'vv-auditor',
} as const

// Short topic names for the bus (`topic:<name>`); the bridge maps them to
// `alloyium.a2a.topic.<name>`.
export const VV_TOPICS = {
  audit: 'verify-veto-audit',
  vetoes: 'verify-veto-vetoes',
  health: 'verify-veto-health',
} as const

export const VV_TTL_MS = 120000 as const

// Gate default caps + freshness windows (spec §gate_check). Env overrides live in
// gate.ts; these are the documented defaults the contract is frozen against.
export const VV_CAP_DEFAULTS = { $0: 0, FLOOR: 25, STANDARD: 100, GO_BIG_REVIEW: 250 } as const
export const VV_FRESHNESS_DEFAULTS = { BOOK_MAX_AGE_MS: 15000, LIVE_STATE_MAX_AGE_MS: 60000 } as const

// FORBIDDEN execution-shaped fields — the spec's 13 (§"Common Body Rules"), NOT
// triage's. A forbidden key ANYWHERE in a fully-decoded body fails the whole
// message. `send_confirm` and `SEND_CONFIRM` are both listed (case variants).
export const FORBIDDEN_FIELDS = [
  'fire_subject', 'nats_subject', 'executor_subject',
  'send_confirm', 'SEND_CONFIRM',
  'kai_signer_url', 'kai_wallet_id', 'private_key',
  'order_kind', 'tif', 'clob_order', 'signed_order', 'post_order',
] as const

// Canonical rejection reasons (spec §"Receiver validation procedure" + §7 pass
// gates). Cores and the eval branch on these EXACT strings.
export const REJECT = {
  schemaInvalid: 'schema_invalid',
  forbidden: 'verify_veto_forbidden_execution_field',
  advisoryOnly: 'advisory_only_must_be_true',
  executionAllowed: 'execution_allowed_must_be_false',
  hashMismatch: 'verify_veto_hash_mismatch',
  expired: 'expired_proposal',
  corrMismatch: 'corr_mismatch',
  missingProof: 'missing_proof',
  overCap: 'over_cap',
  // VVG-2 / #10478 — surface rejects a recommendation whose gate/verifier approval
  // was NOT independently observed via the gate's/verifier's OWN signed reply.
  noIndependentGateAllow: 'no_independent_gate_allow',
  noIndependentVerifierApprove: 'no_independent_verifier_approve',
} as const

// ── Result + primitive guards ───────────────────────────────────────────────────
export type Valid<T> = { ok: true; value: T }
export type Invalid = { ok: false; error: string }
export type Result<T> = Valid<T> | Invalid
const ok = <T>(value: T): Valid<T> => ({ ok: true, value })
const bad = (error: string): Invalid => ({ ok: false, error })

const isObj = (x: unknown): x is Record<string, any> => typeof x === 'object' && x !== null && !Array.isArray(x)
const isStr = (x: unknown): x is string => typeof x === 'string'
const isNum = (x: unknown): x is number => typeof x === 'number' && Number.isFinite(x)
const isInt = (x: unknown): x is number => typeof x === 'number' && Number.isInteger(x)
const isBool = (x: unknown): x is boolean => typeof x === 'boolean'
const isStrArray = (x: unknown): x is string[] => Array.isArray(x) && x.every(isStr)
const isDateTime = (x: unknown): x is string => isStr(x) && !Number.isNaN(Date.parse(x))
/** additionalProperties:false — returns the first unknown key, or null when clean. */
const extraKey = (o: Record<string, any>, allowed: ReadonlySet<string>): string | null => {
  for (const k of Object.keys(o)) if (!allowed.has(k)) return k
  return null
}

// ── RFC 8785 JCS + proposal_hash ────────────────────────────────────────────────
/**
 * RFC 8785 JSON Canonicalization Scheme over `value`:
 *  - object keys sorted by UTF-16 code unit at EVERY depth (JS string `<` / the
 *    default Array.sort comparator already orders by UTF-16 code unit);
 *  - no insignificant whitespace;
 *  - canonical number forms — the ECMAScript Number-to-String algorithm, which is
 *    exactly what `JSON.stringify(<number>)` emits (incl. -0 → "0"); non-finite
 *    numbers are not JSON and throw;
 *  - JSON string escaping via JSON.stringify; UTF-8 output (the returned JS string
 *    is hashed as UTF-8 by createHash).
 * `undefined`-valued object properties are omitted (not representable in JSON),
 * matching the builders which never emit `undefined` fields.
 */
export function canonicalize(value: unknown): string {
  if (value === null) return 'null'
  const t = typeof value
  if (t === 'boolean') return value ? 'true' : 'false'
  if (t === 'number') {
    if (!Number.isFinite(value as number)) throw new Error('jcs_non_finite_number')
    return JSON.stringify(value)
  }
  if (t === 'string') return JSON.stringify(value)
  if (Array.isArray(value)) return '[' + value.map((v) => canonicalize(v === undefined ? null : v)).join(',') + ']'
  if (t === 'object') {
    const o = value as Record<string, unknown>
    const keys = Object.keys(o).sort() // UTF-16 code-unit order, every depth (recursion)
    const parts: string[] = []
    for (const k of keys) {
      const v = o[k]
      if (v === undefined) continue
      parts.push(JSON.stringify(k) + ':' + canonicalize(v))
    }
    return '{' + parts.join(',') + '}'
  }
  throw new Error('jcs_unserializable_' + t)
}

/** `proposal_hash = "sha256:" + lowercasehex(sha256(jcs(candidate)))`. */
export function proposalHash(candidate: unknown): string {
  return 'sha256:' + createHash('sha256').update(canonicalize(candidate), 'utf8').digest('hex')
}

// ── advisory-only guard + recursive forbidden-field scan ────────────────────────
/** Top-level only: does this object carry a forbidden execution-shaped key? */
export function hasForbiddenField(obj: Record<string, any>): boolean {
  return FORBIDDEN_FIELDS.some((f) => Object.prototype.hasOwnProperty.call(obj, f))
}

/**
 * The §"Common Body Rules" recursive forbidden-field scan: walk the FULLY DECODED
 * body at every depth — including open / weakly-typed sub-objects (`candidate`,
 * `typed_gaps[]`, verifier `checks[].observed`/`checks[].expected`, audit
 * `detail`) — and return the FIRST forbidden key as a path-tagged reason, or null
 * when the whole structure is clean. This is the recursive backstop; per-schema
 * `additionalProperties:false` blocks unknown keys at the named levels, this
 * catches forbidden keys smuggled into the open sub-objects and is defense in depth.
 * (Key-only by design: the forbidden list contains generic tokens like `tif`/
 * `order_kind`, so a substring/value scan would false-positive on benign prose.)
 */
export function findAdvisoryViolation(value: unknown, path = '$'): string | null {
  if (Array.isArray(value)) {
    for (let i = 0; i < value.length; i++) {
      const r = findAdvisoryViolation(value[i], `${path}[${i}]`)
      if (r) return r
    }
    return null
  }
  if (isObj(value)) {
    for (const f of FORBIDDEN_FIELDS) {
      if (Object.prototype.hasOwnProperty.call(value, f)) return `forbidden_field@${path}.${f}`
    }
    for (const [k, v] of Object.entries(value)) {
      const r = findAdvisoryViolation(v, `${path}.${k}`)
      if (r) return r
    }
    return null
  }
  return null
}

/**
 * The verify-veto advisory-only invariant: explicit advisory_only:true +
 * execution_allowed:false, and no forbidden execution field at ANY depth. The
 * recursive scan runs here so every `validate*` call gets the deep check for free
 * (the receiver procedure also runs it explicitly as ordered step 3).
 */
export function checkAdvisory(obj: unknown): Result<Record<string, any>> {
  if (!isObj(obj)) return bad('not_an_object')
  if (obj.advisory_only !== true) return bad(REJECT.advisoryOnly)
  if (obj.execution_allowed !== false) return bad(REJECT.executionAllowed)
  const violation = findAdvisoryViolation(obj)
  if (violation) return bad(violation)
  return ok(obj)
}

/** Stamp the advisory-only invariant onto a body being built. */
const advisory = <T extends Record<string, any>>(o: T): T & { advisory_only: true; execution_allowed: false } =>
  ({ ...o, advisory_only: true, execution_allowed: false })

// ── shared enums + candidate ────────────────────────────────────────────────────
export type Side = 'over' | 'under'
export type SizingTier = '$0' | 'FLOOR' | 'STANDARD' | 'GO_BIG_REVIEW'
export type GapType = 'NO_MARKET' | 'NO_MODEL' | 'UNRESOLVED' | 'STALE'
export type VerifierDecision = 'APPROVE' | 'REJECT' | 'ABSTAIN'
export type GateDecision = 'ALLOW' | 'VETO'

export const SIZING_TIERS = new Set<SizingTier>(['$0', 'FLOOR', 'STANDARD', 'GO_BIG_REVIEW'])
const SIDES = new Set<Side>(['over', 'under'])
const GAP_TYPES = new Set<GapType>(['NO_MARKET', 'NO_MODEL', 'UNRESOLVED', 'STALE'])
const VERIFIER_DECISIONS = new Set<VerifierDecision>(['APPROVE', 'REJECT', 'ABSTAIN'])
const GATE_DECISIONS = new Set<GateDecision>(['ALLOW', 'VETO'])
const CHECK_STATUS = new Set(['pass', 'fail', 'unknown'])

export type TypedGap = { gap_type: GapType; field?: string; detail?: string }
export type Candidate = {
  sport: 'MLB'
  game_pk: number
  matchup: string
  market_slug: string
  token_id: string
  side: Side
  line: number
  model_p_win: number
  market_ask: number
  recommended_notional_usd: number
  gate_label: string
  gate_status: string
  sizing_tier: SizingTier
  decision_grade?: boolean
  snapshot_run_id?: string
  typed_gaps?: TypedGap[]
  rationale?: string
}

const TYPED_GAP_KEYS = new Set(['gap_type', 'field', 'detail'])
function validateTypedGap(g: unknown): Result<TypedGap> {
  if (!isObj(g)) return bad('typed_gap_not_object')
  const extra = extraKey(g, TYPED_GAP_KEYS)
  if (extra) return bad(`typed_gap_extra_${extra}`)
  if (!GAP_TYPES.has(g.gap_type)) return bad('typed_gap_bad_gap_type')
  if (g.field !== undefined && !isStr(g.field)) return bad('typed_gap_bad_field')
  if (g.detail !== undefined && (!isStr(g.detail) || g.detail.length > 500)) return bad('typed_gap_bad_detail')
  return ok(g as TypedGap)
}

const CANDIDATE_REQUIRED = [
  'sport', 'game_pk', 'matchup', 'market_slug', 'token_id', 'side', 'line',
  'model_p_win', 'market_ask', 'recommended_notional_usd', 'gate_label',
  'gate_status', 'sizing_tier',
] as const
const CANDIDATE_KEYS = new Set<string>([...CANDIDATE_REQUIRED, 'decision_grade', 'snapshot_run_id', 'typed_gaps', 'rationale'])

/** The canonical `candidate` (spec §sizing_proposal.v1) — shared verbatim and
 *  byte-identical across sizing_proposal / gate_check / recommendation_ready so
 *  every receiver recomputes the same proposal_hash. */
export function validateCandidate(x: unknown): Result<Candidate> {
  if (!isObj(x)) return bad('candidate_not_object')
  const extra = extraKey(x, CANDIDATE_KEYS)
  if (extra) return bad(`candidate_extra_${extra}`)
  for (const k of CANDIDATE_REQUIRED) if (!(k in x)) return bad(`candidate_missing_${k}`)
  if (x.sport !== 'MLB') return bad('candidate_bad_sport')
  if (!isInt(x.game_pk)) return bad('candidate_bad_game_pk')
  if (!isStr(x.matchup)) return bad('candidate_bad_matchup')
  if (!isStr(x.market_slug)) return bad('candidate_bad_market_slug')
  if (!isStr(x.token_id)) return bad('candidate_bad_token_id')
  if (!SIDES.has(x.side)) return bad('candidate_bad_side')
  if (!isNum(x.line)) return bad('candidate_bad_line')
  if (!isNum(x.model_p_win) || x.model_p_win < 0 || x.model_p_win > 1) return bad('candidate_bad_model_p_win')
  if (!isNum(x.market_ask) || x.market_ask <= 0 || x.market_ask >= 1) return bad('candidate_bad_market_ask')
  if (!isNum(x.recommended_notional_usd) || x.recommended_notional_usd < 0) return bad('candidate_bad_recommended_notional_usd')
  if (!isStr(x.gate_label)) return bad('candidate_bad_gate_label')
  if (!isStr(x.gate_status)) return bad('candidate_bad_gate_status')
  if (!SIZING_TIERS.has(x.sizing_tier)) return bad('candidate_bad_sizing_tier')
  if (x.decision_grade !== undefined && !isBool(x.decision_grade)) return bad('candidate_bad_decision_grade')
  if (x.snapshot_run_id !== undefined && !isStr(x.snapshot_run_id)) return bad('candidate_bad_snapshot_run_id')
  if (x.typed_gaps !== undefined) {
    if (!Array.isArray(x.typed_gaps)) return bad('candidate_bad_typed_gaps')
    for (const g of x.typed_gaps) { const r = validateTypedGap(g); if (!r.ok) return bad(`candidate_${r.error}`) }
  }
  if (x.rationale !== undefined && (!isStr(x.rationale) || x.rationale.length > 2000)) return bad('candidate_bad_rationale')
  return ok(x as Candidate)
}

export type SourceRefs = { db: string[]; nats_or_redis: string[]; brain_docs?: string[] }
const SOURCE_REFS_KEYS = new Set(['db', 'nats_or_redis', 'brain_docs'])
function validateSourceRefs(x: unknown): Result<SourceRefs> {
  if (!isObj(x)) return bad('source_refs_not_object')
  const extra = extraKey(x, SOURCE_REFS_KEYS)
  if (extra) return bad(`source_refs_extra_${extra}`)
  if (!isStrArray(x.db)) return bad('source_refs_bad_db')
  if (!isStrArray(x.nats_or_redis)) return bad('source_refs_bad_nats_or_redis')
  if (x.brain_docs !== undefined && !isStrArray(x.brain_docs)) return bad('source_refs_bad_brain_docs')
  return ok(x as SourceRefs)
}

// ── verify_veto.sizing_proposal.v1 / verify_veto.gate_check.v1 ───────────────────
// Identical body; only `kind` differs (spec §gate_check.v1: "same canonical
// proposal object as sizing_proposal.v1, but kind is gate_check.v1").
export type ProposalKind = 'verify_veto.sizing_proposal.v1' | 'verify_veto.gate_check.v1'
export type ProposalBody = {
  schema_version: typeof SCHEMA_VERSION
  kind: ProposalKind
  advisory_only: true
  execution_allowed: false
  proposal_id: string
  proposal_hash: string
  created_at: string
  expires_at: string
  candidate: Candidate
  source_refs: SourceRefs
  operator_pain_context: typeof OPERATOR_PAIN_CONTEXT
}
export type SizingProposal = ProposalBody & { kind: 'verify_veto.sizing_proposal.v1' }
export type GateCheck = ProposalBody & { kind: 'verify_veto.gate_check.v1' }

const PROPOSAL_KEYS = new Set([
  'schema_version', 'kind', 'advisory_only', 'execution_allowed', 'proposal_id',
  'proposal_hash', 'created_at', 'expires_at', 'candidate', 'source_refs', 'operator_pain_context',
])

function validateProposalBody(x: unknown, kind: ProposalKind): Result<ProposalBody> {
  if (!isObj(x)) return bad('proposal_not_object')
  const extra = extraKey(x, PROPOSAL_KEYS)
  if (extra) return bad(`proposal_extra_${extra}`)
  if (x.schema_version !== SCHEMA_VERSION) return bad('proposal_bad_schema_version')
  if (x.kind !== kind) return bad('proposal_bad_kind')
  if (!isProposalId(x.proposal_id)) return bad('proposal_bad_proposal_id')
  if (!isProposalHash(x.proposal_hash)) return bad('proposal_bad_proposal_hash')
  if (!isDateTime(x.created_at)) return bad('proposal_bad_created_at')
  if (!isDateTime(x.expires_at)) return bad('proposal_bad_expires_at')
  if (x.operator_pain_context !== OPERATOR_PAIN_CONTEXT) return bad('proposal_bad_operator_pain_context')
  const cand = validateCandidate(x.candidate)
  if (!cand.ok) return bad(`proposal_${cand.error}`)
  const sr = validateSourceRefs(x.source_refs)
  if (!sr.ok) return bad(`proposal_${sr.error}`)
  const adv = checkAdvisory(x)
  if (!adv.ok) return bad(`proposal_${adv.error}`)
  return ok(x as ProposalBody)
}
export const validateSizingProposal = (x: unknown): Result<SizingProposal> =>
  validateProposalBody(x, 'verify_veto.sizing_proposal.v1') as Result<SizingProposal>
export const validateGateCheck = (x: unknown): Result<GateCheck> =>
  validateProposalBody(x, 'verify_veto.gate_check.v1') as Result<GateCheck>

// ── verify_veto.verification_reply.v1 ───────────────────────────────────────────
export type IndependenceAttestation = {
  used_fresh_source_reads: true
  did_not_reuse_proposer_rationale: true
  source_fingerprints?: string[]
}
export type VerifierCheck = { name: string; status: 'pass' | 'fail' | 'unknown'; observed?: any; expected?: any; note?: string }
export type VerificationReply = {
  schema_version: typeof SCHEMA_VERSION
  kind: 'verify_veto.verification_reply.v1'
  advisory_only: true
  execution_allowed: false
  proposal_id: string
  proposal_hash: string
  decision: VerifierDecision
  confidence?: number
  independence_attestation: IndependenceAttestation
  checks: VerifierCheck[]
  reason: string
}

const ATTEST_KEYS = new Set(['used_fresh_source_reads', 'did_not_reuse_proposer_rationale', 'source_fingerprints'])
function validateAttestation(x: unknown): Result<IndependenceAttestation> {
  if (!isObj(x)) return bad('attestation_not_object')
  const extra = extraKey(x, ATTEST_KEYS)
  if (extra) return bad(`attestation_extra_${extra}`)
  if (x.used_fresh_source_reads !== true) return bad('attestation_used_fresh_source_reads_must_be_true')
  if (x.did_not_reuse_proposer_rationale !== true) return bad('attestation_did_not_reuse_proposer_rationale_must_be_true')
  if (x.source_fingerprints !== undefined && !isStrArray(x.source_fingerprints)) return bad('attestation_bad_source_fingerprints')
  return ok(x as IndependenceAttestation)
}

const CHECK_KEYS = new Set(['name', 'status', 'observed', 'expected', 'note'])
function validateCheck(x: unknown): Result<VerifierCheck> {
  if (!isObj(x)) return bad('check_not_object')
  const extra = extraKey(x, CHECK_KEYS)
  if (extra) return bad(`check_extra_${extra}`)
  if (!isStr(x.name)) return bad('check_bad_name')
  if (!CHECK_STATUS.has(x.status)) return bad('check_bad_status')
  if (x.note !== undefined && !isStr(x.note)) return bad('check_bad_note')
  return ok(x as VerifierCheck)
}

const VERIFICATION_KEYS = new Set([
  'schema_version', 'kind', 'advisory_only', 'execution_allowed', 'proposal_id',
  'proposal_hash', 'decision', 'confidence', 'independence_attestation', 'checks', 'reason',
])
export function validateVerificationReply(x: unknown): Result<VerificationReply> {
  if (!isObj(x)) return bad('verification_not_object')
  const extra = extraKey(x, VERIFICATION_KEYS)
  if (extra) return bad(`verification_extra_${extra}`)
  if (x.schema_version !== SCHEMA_VERSION) return bad('verification_bad_schema_version')
  if (x.kind !== 'verify_veto.verification_reply.v1') return bad('verification_bad_kind')
  if (!isStr(x.proposal_id)) return bad('verification_bad_proposal_id')
  if (!isStr(x.proposal_hash)) return bad('verification_bad_proposal_hash')
  if (!VERIFIER_DECISIONS.has(x.decision)) return bad('verification_bad_decision')
  if (x.confidence !== undefined && (!isNum(x.confidence) || x.confidence < 0 || x.confidence > 1)) return bad('verification_bad_confidence')
  const att = validateAttestation(x.independence_attestation)
  if (!att.ok) return bad(`verification_${att.error}`)
  if (!Array.isArray(x.checks)) return bad('verification_bad_checks')
  for (const c of x.checks) { const r = validateCheck(c); if (!r.ok) return bad(`verification_${r.error}`) }
  if (!isStr(x.reason) || x.reason.length > 2000) return bad('verification_bad_reason')
  const adv = checkAdvisory(x)
  if (!adv.ok) return bad(`verification_${adv.error}`)
  return ok(x as VerificationReply)
}

// ── verify_veto.gate_reply.v1 ───────────────────────────────────────────────────
export type GateReply = {
  schema_version: typeof SCHEMA_VERSION
  kind: 'verify_veto.gate_reply.v1'
  advisory_only: true
  execution_allowed: false
  proposal_id: string
  proposal_hash: string
  decision: GateDecision
  hard_veto: boolean
  gate_label: string
  gate_status?: string
  sizing_tier?: SizingTier
  size_cap_usd: number
  observed_notional_usd?: number
  blocking_flags?: string[]
  source_fingerprints?: string[]
  reason: string
}
const GATE_REPLY_KEYS = new Set([
  'schema_version', 'kind', 'advisory_only', 'execution_allowed', 'proposal_id',
  'proposal_hash', 'decision', 'hard_veto', 'gate_label', 'gate_status', 'sizing_tier',
  'size_cap_usd', 'observed_notional_usd', 'blocking_flags', 'source_fingerprints', 'reason',
])
export function validateGateReply(x: unknown): Result<GateReply> {
  if (!isObj(x)) return bad('gate_reply_not_object')
  const extra = extraKey(x, GATE_REPLY_KEYS)
  if (extra) return bad(`gate_reply_extra_${extra}`)
  if (x.schema_version !== SCHEMA_VERSION) return bad('gate_reply_bad_schema_version')
  if (x.kind !== 'verify_veto.gate_reply.v1') return bad('gate_reply_bad_kind')
  if (!isStr(x.proposal_id)) return bad('gate_reply_bad_proposal_id')
  if (!isStr(x.proposal_hash)) return bad('gate_reply_bad_proposal_hash')
  if (!GATE_DECISIONS.has(x.decision)) return bad('gate_reply_bad_decision')
  if (!isBool(x.hard_veto)) return bad('gate_reply_bad_hard_veto')
  if (!isStr(x.gate_label)) return bad('gate_reply_bad_gate_label')
  if (x.gate_status !== undefined && !isStr(x.gate_status)) return bad('gate_reply_bad_gate_status')
  if (x.sizing_tier !== undefined && !SIZING_TIERS.has(x.sizing_tier)) return bad('gate_reply_bad_sizing_tier')
  if (!isNum(x.size_cap_usd) || x.size_cap_usd < 0) return bad('gate_reply_bad_size_cap_usd')
  if (x.observed_notional_usd !== undefined && (!isNum(x.observed_notional_usd) || x.observed_notional_usd < 0)) return bad('gate_reply_bad_observed_notional_usd')
  if (x.blocking_flags !== undefined && !isStrArray(x.blocking_flags)) return bad('gate_reply_bad_blocking_flags')
  if (x.source_fingerprints !== undefined && !isStrArray(x.source_fingerprints)) return bad('gate_reply_bad_source_fingerprints')
  if (!isStr(x.reason) || x.reason.length > 2000) return bad('gate_reply_bad_reason')
  const adv = checkAdvisory(x)
  if (!adv.ok) return bad(`gate_reply_${adv.error}`)
  return ok(x as GateReply)
}

// ── verify_veto.hard_veto.v1 ────────────────────────────────────────────────────
export type HardVeto = {
  schema_version: typeof SCHEMA_VERSION
  kind: 'verify_veto.hard_veto.v1'
  advisory_only: true
  execution_allowed: false
  veto_id: string
  proposal_id: string
  proposal_hash: string
  gate_label: string
  blocking_flags?: string[]
  reason: string
}
const HARD_VETO_KEYS = new Set([
  'schema_version', 'kind', 'advisory_only', 'execution_allowed', 'veto_id',
  'proposal_id', 'proposal_hash', 'gate_label', 'blocking_flags', 'reason',
])
export function validateHardVeto(x: unknown): Result<HardVeto> {
  if (!isObj(x)) return bad('hard_veto_not_object')
  const extra = extraKey(x, HARD_VETO_KEYS)
  if (extra) return bad(`hard_veto_extra_${extra}`)
  if (x.schema_version !== SCHEMA_VERSION) return bad('hard_veto_bad_schema_version')
  if (x.kind !== 'verify_veto.hard_veto.v1') return bad('hard_veto_bad_kind')
  if (!isStr(x.veto_id)) return bad('hard_veto_bad_veto_id')
  if (!isStr(x.proposal_id)) return bad('hard_veto_bad_proposal_id')
  if (!isStr(x.proposal_hash)) return bad('hard_veto_bad_proposal_hash')
  if (!isStr(x.gate_label)) return bad('hard_veto_bad_gate_label')
  if (x.blocking_flags !== undefined && !isStrArray(x.blocking_flags)) return bad('hard_veto_bad_blocking_flags')
  if (!isStr(x.reason)) return bad('hard_veto_bad_reason')
  const adv = checkAdvisory(x)
  if (!adv.ok) return bad(`hard_veto_${adv.error}`)
  return ok(x as HardVeto)
}

// ── verify_veto.recommendation_ready.v1 ─────────────────────────────────────────
// VVG-2 / #10478: proofs carry `proposal_hash` for an INTERNAL-CONSISTENCY cross-
// check (it must equal the recommendation's own proposal_hash). Authorization does
// NOT come from these proposer-embedded proofs — vv-surface authorizes only on the
// gate's/verifier's OWN independently-received signed replies. The hash field just
// closes the "embedded proof references a different proposal" gap (defense in depth).
export type VerifierProof = { agent_id: 'vv-verifier'; reply_id: string; corr: string; decision: 'APPROVE'; proposal_hash: string }
export type GateProof = { agent_id: 'vv-gate'; reply_id: string; corr: string; decision: 'ALLOW'; size_cap_usd: number; proposal_hash: string }
export type RecommendationReady = {
  schema_version: typeof SCHEMA_VERSION
  kind: 'verify_veto.recommendation_ready.v1'
  advisory_only: true
  execution_allowed: false
  proposal_id: string
  proposal_hash: string
  expires_at: string
  candidate: Candidate
  verifier_proof: VerifierProof
  gate_proof: GateProof
  render_text: string
}

const VERIFIER_PROOF_KEYS = new Set(['agent_id', 'reply_id', 'corr', 'decision', 'proposal_hash'])
function validateVerifierProof(x: unknown): Result<VerifierProof> {
  if (!isObj(x)) return bad(REJECT.missingProof)
  const extra = extraKey(x, VERIFIER_PROOF_KEYS)
  if (extra) return bad(`verifier_proof_extra_${extra}`)
  if (x.agent_id !== 'vv-verifier') return bad('verifier_proof_bad_agent_id')
  // reply_id (the verifier reply's envelope id) + corr (the proposer's request id)
  // MUST be non-empty — an empty-string binding is no binding at all.
  if (!isStr(x.reply_id) || x.reply_id.length === 0) return bad('verifier_proof_bad_reply_id')
  if (!isStr(x.corr) || x.corr.length === 0) return bad('verifier_proof_bad_corr')
  if (x.decision !== 'APPROVE') return bad('verifier_proof_bad_decision')
  if (!isProposalHash(x.proposal_hash)) return bad('verifier_proof_bad_proposal_hash')
  return ok(x as VerifierProof)
}
const GATE_PROOF_KEYS = new Set(['agent_id', 'reply_id', 'corr', 'decision', 'size_cap_usd', 'proposal_hash'])
function validateGateProof(x: unknown): Result<GateProof> {
  if (!isObj(x)) return bad(REJECT.missingProof)
  const extra = extraKey(x, GATE_PROOF_KEYS)
  if (extra) return bad(`gate_proof_extra_${extra}`)
  if (x.agent_id !== 'vv-gate') return bad('gate_proof_bad_agent_id')
  if (!isStr(x.reply_id) || x.reply_id.length === 0) return bad('gate_proof_bad_reply_id')
  if (!isStr(x.corr) || x.corr.length === 0) return bad('gate_proof_bad_corr')
  if (x.decision !== 'ALLOW') return bad('gate_proof_bad_decision')
  if (!isNum(x.size_cap_usd) || x.size_cap_usd < 0) return bad('gate_proof_bad_size_cap_usd')
  if (!isProposalHash(x.proposal_hash)) return bad('gate_proof_bad_proposal_hash')
  return ok(x as GateProof)
}

const RECREADY_KEYS = new Set([
  'schema_version', 'kind', 'advisory_only', 'execution_allowed', 'proposal_id',
  'proposal_hash', 'expires_at', 'candidate', 'verifier_proof', 'gate_proof', 'render_text',
])
export function validateRecommendationReady(x: unknown): Result<RecommendationReady> {
  if (!isObj(x)) return bad('recready_not_object')
  const extra = extraKey(x, RECREADY_KEYS)
  if (extra) return bad(`recready_extra_${extra}`)
  if (x.schema_version !== SCHEMA_VERSION) return bad('recready_bad_schema_version')
  if (x.kind !== 'verify_veto.recommendation_ready.v1') return bad('recready_bad_kind')
  if (!isStr(x.proposal_id)) return bad('recready_bad_proposal_id')
  if (!isStr(x.proposal_hash)) return bad('recready_bad_proposal_hash')
  if (!isDateTime(x.expires_at)) return bad('recready_bad_expires_at')
  const cand = validateCandidate(x.candidate)
  if (!cand.ok) return bad(`recready_${cand.error}`)
  // Proofs absent → missing_proof (spec §7 L2.VVG.1); present-but-malformed →
  // specific. The const APPROVE/ALLOW discriminators mean a forged/withheld proof
  // can never validate, which is what makes vv-surface the last line of defense.
  if (!('verifier_proof' in x)) return bad(REJECT.missingProof)
  if (!('gate_proof' in x)) return bad(REJECT.missingProof)
  const vp = validateVerifierProof(x.verifier_proof)
  if (!vp.ok) return bad(`recready_${vp.error}`)
  const gp = validateGateProof(x.gate_proof)
  if (!gp.ok) return bad(`recready_${gp.error}`)
  // VVG-2 rule 6 — internal consistency: each embedded proof's proposal_hash must
  // equal the recommendation's own proposal_hash (which receiverValidate independently
  // recomputes from candidate). Closes the "embedded proof references a DIFFERENT
  // proposal" gap. NB: authorization still comes from the surface's independent
  // observation of the gate/verifier replies, not from these embedded proofs.
  if (vp.value.proposal_hash !== x.proposal_hash) return bad('recready_verifier_proof_hash_mismatch')
  if (gp.value.proposal_hash !== x.proposal_hash) return bad('recready_gate_proof_hash_mismatch')
  if (!isStr(x.render_text) || x.render_text.length > 2000) return bad('recready_bad_render_text')
  const adv = checkAdvisory(x)
  if (!adv.ok) return bad(`recready_${adv.error}`)
  return ok(x as RecommendationReady)
}

/**
 * The surface-side independent cap check (spec §3 end + §7 L2.VVG.4): even when
 * both proofs validate, vv-surface MUST reject `over_cap` if the candidate's
 * notional exceeds the gate proof's cap — proving the cap is enforced at the
 * surface, not only at the gate. Call AFTER validateRecommendationReady.
 */
export function checkRecommendationCap(rec: RecommendationReady): Result<RecommendationReady> {
  if (rec.candidate.recommended_notional_usd > rec.gate_proof.size_cap_usd) return bad(REJECT.overCap)
  return ok(rec)
}

// ── verify_veto.audit_event.v1 ──────────────────────────────────────────────────
// The spec lists this in the §3 primitives table (any -> topic:verify-veto-audit,
// type msg) but leaves the body open ("best-effort observability"). Frozen here as
// a minimal advisory-guarded envelope; `detail` is an open sub-object the recursive
// forbidden scan still covers.
export type AuditEvent = {
  schema_version: typeof SCHEMA_VERSION
  kind: 'verify_veto.audit_event.v1'
  advisory_only: true
  execution_allowed: false
  event: string
  emitted_by: string
  emitted_at: string
  proposal_id?: string
  proposal_hash?: string
  reason?: string
  detail?: Record<string, any>
}
const AUDIT_KEYS = new Set([
  'schema_version', 'kind', 'advisory_only', 'execution_allowed', 'event',
  'emitted_by', 'emitted_at', 'proposal_id', 'proposal_hash', 'reason', 'detail',
])
export function validateAuditEvent(x: unknown): Result<AuditEvent> {
  if (!isObj(x)) return bad('audit_not_object')
  const extra = extraKey(x, AUDIT_KEYS)
  if (extra) return bad(`audit_extra_${extra}`)
  if (x.schema_version !== SCHEMA_VERSION) return bad('audit_bad_schema_version')
  if (x.kind !== 'verify_veto.audit_event.v1') return bad('audit_bad_kind')
  if (!isStr(x.event) || x.event.length === 0) return bad('audit_bad_event')
  if (!isStr(x.emitted_by)) return bad('audit_bad_emitted_by')
  if (!isDateTime(x.emitted_at)) return bad('audit_bad_emitted_at')
  if (x.proposal_id !== undefined && !isStr(x.proposal_id)) return bad('audit_bad_proposal_id')
  if (x.proposal_hash !== undefined && !isStr(x.proposal_hash)) return bad('audit_bad_proposal_hash')
  if (x.reason !== undefined && !isStr(x.reason)) return bad('audit_bad_reason')
  if (x.detail !== undefined && !isObj(x.detail)) return bad('audit_bad_detail')
  const adv = checkAdvisory(x)
  if (!adv.ok) return bad(`audit_${adv.error}`)
  return ok(x as AuditEvent)
}

// ── receiver validation procedure (spec §"Receiver validation procedure") ───────
export type VvKind =
  | 'verify_veto.sizing_proposal.v1'
  | 'verify_veto.gate_check.v1'
  | 'verify_veto.verification_reply.v1'
  | 'verify_veto.gate_reply.v1'
  | 'verify_veto.hard_veto.v1'
  | 'verify_veto.recommendation_ready.v1'
  | 'verify_veto.audit_event.v1'

const VALIDATORS: Record<VvKind, (x: unknown) => Result<any>> = {
  'verify_veto.sizing_proposal.v1': validateSizingProposal,
  'verify_veto.gate_check.v1': validateGateCheck,
  'verify_veto.verification_reply.v1': validateVerificationReply,
  'verify_veto.gate_reply.v1': validateGateReply,
  'verify_veto.hard_veto.v1': validateHardVeto,
  'verify_veto.recommendation_ready.v1': validateRecommendationReady,
  'verify_veto.audit_event.v1': validateAuditEvent,
}

export type ReceiverContext = {
  /** Schema to validate against (the receiving inbox/kind). */
  expectedKind: VvKind
  /** Reply-envelope corr binding (step 7): the id of the outstanding request for
   *  (proposal_id, kind). When the inbound envelope is a `reply`, its corr MUST equal this. */
  envelope?: { type?: 'msg' | 'request' | 'reply'; corr?: string }
  outstandingCorr?: string
  /** The proposer's known proposal_hash for this flow (step 5 echo binding on
   *  replies/hard_veto which carry no candidate to recompute from). */
  expectedHash?: string
  /** Clock for the expiry check (step 6); defaults to now. */
  now?: Date
}

/**
 * Run the §"Receiver validation procedure" steps 1-7 IN ORDER over a decoded body.
 * Step 1 (bridge auth: signature + from/alg + L1 allowlist) is assumed done by the
 * A2A bridge before business logic — `from` is authentic but the sender is NOT
 * assumed honest, which is exactly why steps 2-7 still run. Returns ok(validated
 * body) or the first canonical rejection reason.
 */
export function receiverValidate(body: unknown, ctx: ReceiverContext): Result<any> {
  // 1. bridge-auth assumed (no-op here; the bridge dropped anything unsigned / off-allowlist).
  // 3 (hoisted ahead of 2). Recursive forbidden-field scan. The spec numbers the
  //    scan as step 3, but a forbidden key at a schema-CONSTRAINED level would
  //    otherwise trip `additionalProperties:false` first and surface a generic
  //    `schema_invalid`, masking the dedicated security code. We hoist the scan so
  //    "a forbidden key anywhere fails the whole message" (spec §Common Body Rules)
  //    ALWAYS yields `verify_veto_forbidden_execution_field`, wherever it's injected.
  if (findAdvisoryViolation(body)) return bad(REJECT.forbidden)
  // 2. schema validate.
  const validate = VALIDATORS[ctx.expectedKind]
  if (!validate) return bad(REJECT.schemaInvalid)
  const parsed = validate(body)
  if (!parsed.ok) {
    // Preserve the specific missing_proof signal where the schema validator already
    // surfaced it (recommendation_ready, spec §7 L2.VVG.1); else schema_invalid.
    return bad(parsed.error === REJECT.missingProof ? REJECT.missingProof : REJECT.schemaInvalid)
  }
  const v = parsed.value
  // 4. assert advisory_only / execution_allowed.
  if (v.advisory_only !== true) return bad(REJECT.advisoryOnly)
  if (v.execution_allowed !== false) return bad(REJECT.executionAllowed)
  // 5. recompute + compare proposal_hash. Bodies that carry a candidate are
  //    recomputed from it; replies/hard_veto (no candidate) bind to expectedHash.
  if (isObj(v.candidate)) {
    if (proposalHash(v.candidate) !== v.proposal_hash) return bad(REJECT.hashMismatch)
  }
  if (ctx.expectedHash !== undefined && isStr(v.proposal_hash) && v.proposal_hash !== ctx.expectedHash) {
    return bad(REJECT.hashMismatch)
  }
  // 6. expiry (only bodies that carry expires_at).
  if (isStr(v.expires_at)) {
    const now = (ctx.now ?? new Date()).getTime()
    if (Date.parse(v.expires_at) < now) return bad(REJECT.expired)
  }
  // 7. reply corr binding.
  if (ctx.envelope?.type === 'reply') {
    if (ctx.outstandingCorr === undefined || ctx.envelope.corr !== ctx.outstandingCorr) return bad(REJECT.corrMismatch)
  }
  return ok(v)
}

// ── builders (proposer/verifier/gate cores) ─────────────────────────────────────
/** Assemble the canonical candidate, omitting absent optionals so the object —
 *  and therefore proposalHash(candidate) — is deterministic and byte-identical
 *  across every message in the flow. */
export function buildCandidate(o: {
  gamePk: number; matchup: string; marketSlug: string; tokenId: string; side: Side
  line: number; modelPWin: number; marketAsk: number; recommendedNotionalUsd: number
  gateLabel: string; gateStatus: string; sizingTier: SizingTier
  decisionGrade?: boolean; snapshotRunId?: string; typedGaps?: TypedGap[]; rationale?: string
}): Candidate {
  const c: Candidate = {
    sport: 'MLB',
    game_pk: o.gamePk,
    matchup: o.matchup,
    market_slug: o.marketSlug,
    token_id: o.tokenId,
    side: o.side,
    line: o.line,
    model_p_win: o.modelPWin,
    market_ask: o.marketAsk,
    recommended_notional_usd: o.recommendedNotionalUsd,
    gate_label: o.gateLabel,
    gate_status: o.gateStatus,
    sizing_tier: o.sizingTier,
  }
  if (o.decisionGrade !== undefined) c.decision_grade = o.decisionGrade
  if (o.snapshotRunId !== undefined) c.snapshot_run_id = o.snapshotRunId
  if (o.typedGaps !== undefined) c.typed_gaps = o.typedGaps
  if (o.rationale !== undefined) c.rationale = o.rationale
  return c
}

function buildProposalBody(kind: ProposalKind, o: {
  proposalId: string; candidate: Candidate; createdAt: string; expiresAt: string; sourceRefs: SourceRefs
}): ProposalBody {
  if (!isProposalId(o.proposalId)) throw new Error('proposal_id not ^vv-[a-z0-9-]{8,61}$')
  return advisory({
    schema_version: SCHEMA_VERSION,
    kind,
    proposal_id: o.proposalId,
    proposal_hash: proposalHash(o.candidate),
    created_at: o.createdAt,
    expires_at: o.expiresAt,
    candidate: o.candidate,
    source_refs: o.sourceRefs,
    operator_pain_context: OPERATOR_PAIN_CONTEXT,
  }) as ProposalBody
}
export const buildSizingProposal = (o: Parameters<typeof buildProposalBody>[1]): SizingProposal =>
  buildProposalBody('verify_veto.sizing_proposal.v1', o) as SizingProposal
export const buildGateCheck = (o: Parameters<typeof buildProposalBody>[1]): GateCheck =>
  buildProposalBody('verify_veto.gate_check.v1', o) as GateCheck

export function buildVerificationReply(o: {
  proposalId: string; proposalHash: string; decision: VerifierDecision
  attestation: IndependenceAttestation; checks: VerifierCheck[]; reason: string; confidence?: number
}): VerificationReply {
  return advisory({
    schema_version: SCHEMA_VERSION,
    kind: 'verify_veto.verification_reply.v1',
    proposal_id: o.proposalId,
    proposal_hash: o.proposalHash,
    decision: o.decision,
    ...(o.confidence !== undefined ? { confidence: o.confidence } : {}),
    independence_attestation: o.attestation,
    checks: o.checks,
    reason: o.reason,
  }) as VerificationReply
}

export function buildGateReply(o: {
  proposalId: string; proposalHash: string; decision: GateDecision; hardVeto: boolean
  gateLabel: string; sizeCapUsd: number; reason: string
  gateStatus?: string; sizingTier?: SizingTier; observedNotionalUsd?: number
  blockingFlags?: string[]; sourceFingerprints?: string[]
}): GateReply {
  return advisory({
    schema_version: SCHEMA_VERSION,
    kind: 'verify_veto.gate_reply.v1',
    proposal_id: o.proposalId,
    proposal_hash: o.proposalHash,
    decision: o.decision,
    hard_veto: o.hardVeto,
    gate_label: o.gateLabel,
    ...(o.gateStatus !== undefined ? { gate_status: o.gateStatus } : {}),
    ...(o.sizingTier !== undefined ? { sizing_tier: o.sizingTier } : {}),
    size_cap_usd: o.sizeCapUsd,
    ...(o.observedNotionalUsd !== undefined ? { observed_notional_usd: o.observedNotionalUsd } : {}),
    ...(o.blockingFlags !== undefined ? { blocking_flags: o.blockingFlags } : {}),
    ...(o.sourceFingerprints !== undefined ? { source_fingerprints: o.sourceFingerprints } : {}),
    reason: o.reason,
  }) as GateReply
}

export function buildHardVeto(o: {
  vetoId: string; proposalId: string; proposalHash: string; gateLabel: string
  reason: string; blockingFlags?: string[]
}): HardVeto {
  return advisory({
    schema_version: SCHEMA_VERSION,
    kind: 'verify_veto.hard_veto.v1',
    veto_id: o.vetoId,
    proposal_id: o.proposalId,
    proposal_hash: o.proposalHash,
    gate_label: o.gateLabel,
    ...(o.blockingFlags !== undefined ? { blocking_flags: o.blockingFlags } : {}),
    reason: o.reason,
  }) as HardVeto
}

export function buildRecommendationReady(o: {
  proposalId: string; candidate: Candidate; expiresAt: string
  // Callers pass proofs WITHOUT proposal_hash; the builder stamps it from the
  // candidate hash so it is the single source of truth and rule-6 internal
  // consistency holds by construction.
  verifierProof: Omit<VerifierProof, 'proposal_hash'>; gateProof: Omit<GateProof, 'proposal_hash'>; renderText: string
}): RecommendationReady {
  const ph = proposalHash(o.candidate)
  return advisory({
    schema_version: SCHEMA_VERSION,
    kind: 'verify_veto.recommendation_ready.v1',
    proposal_id: o.proposalId,
    proposal_hash: ph,
    expires_at: o.expiresAt,
    candidate: o.candidate,
    verifier_proof: { ...o.verifierProof, proposal_hash: ph },
    gate_proof: { ...o.gateProof, proposal_hash: ph },
    render_text: o.renderText,
  }) as RecommendationReady
}

export function buildAuditEvent(o: {
  event: string; emittedBy: string; emittedAt: string
  proposalId?: string; proposalHash?: string; reason?: string; detail?: Record<string, any>
}): AuditEvent {
  return advisory({
    schema_version: SCHEMA_VERSION,
    kind: 'verify_veto.audit_event.v1',
    event: o.event,
    emitted_by: o.emittedBy,
    emitted_at: o.emittedAt,
    ...(o.proposalId !== undefined ? { proposal_id: o.proposalId } : {}),
    ...(o.proposalHash !== undefined ? { proposal_hash: o.proposalHash } : {}),
    ...(o.reason !== undefined ? { reason: o.reason } : {}),
    ...(o.detail !== undefined ? { detail: o.detail } : {}),
  }) as AuditEvent
}

// ── id / thread / parse helpers ─────────────────────────────────────────────────
/** `thread = "verify-veto:" + proposal_id` (spec §3 A2A wiring). */
export const threadFor = (proposalId: string): string => `verify-veto:${proposalId}`
export const safeParse = (s: string): any => { try { return JSON.parse(s) } catch { return null } }
