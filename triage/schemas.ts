// triage/schemas.ts — the wire contracts for the A2A triage-relay (spec
// 2026-06-13_a2a-triage-relay-spec.md §3). Pure, transport-free: structural
// validators, builders, advisory-only guards, and dedupe/id helpers shared by
// the production agent cores AND the integration eval, so positive and negative
// arms exercise the exact same contracts the production handlers use.
//
// ADVISORY-ONLY is structural here: every body carries advisory_only:true /
// fire_authority:false, and any executor-shaped field (order/trade/notional_usd/
// max_price/wallet_id/signer_url/…) makes the body invalid. The relay senses,
// coordinates, and recommends; it never fires.

// Identifier fields that become NATS subjects, A2A topics, or agent ids must
// match the bridge token pattern (a2a-channel.ts TOKEN_RE).
export const TOKEN_RE = /^[a-z0-9-]{1,64}$/
export const isToken = (s: unknown): s is string => typeof s === 'string' && TOKEN_RE.test(s)

// Executor-shaped fields that must never ride the advisory bus. Mirrors the
// `not.anyOf` blocks in the spec schemas and the coordinator drop rule (§5).
export const FORBIDDEN_FIELDS = [
  'order', 'order_args', 'trade', 'notional_usd', 'max_price', 'wallet_id', 'signer_url',
] as const

// Execution subjects/tools that must never appear as an action in a slice or
// readout (§4, §5). Used to reject text that tries to normalise a fire path.
// These literals are unambiguous as substrings (dotted subjects, tool/script
// names, state-mutating dashboard endpoints) and double as the redaction set.
export const EXECUTION_MARKERS = [
  // execution NATS subjects (§4)
  'trades.live', 'trades.copy', 'trades.exec', 'trades.copy.exec',
  'trades.ramp.autofire', 'trade.copy.invalidate', 'polymarket.user.',
  // fire/exec tools + manual scripts (§4)
  'fire.sh', 'mm_sniper', 'manual_buy_v2', 'trade_executor', 'codex exec',
  // state-mutating dashboard endpoints (§4 "Excluded because they mutate state")
  'quick_add', 'board/bust',
] as const

// Ambiguous tokens that must be matched with a subject/word boundary so the scan
// fails CLOSED on a real fire path without false-positive-dropping benign prose
// (e.g. "no open orders." or "lineup designer" must NOT trip the guard). Kept
// separate from EXECUTION_MARKERS because regexes are not literal redaction keys.
export const EXECUTION_MARKER_PATTERNS: RegExp[] = [
  /\borders\.[a-z]/i, // orders.live / orders.exec — not a sentence-ending "orders."
  /\bsigner\b/i,      // a signer reference — not the substring inside "designer"
]

export type Slice = 'pitcher_analysis' | 'gate_board' | 'position_exposure'
export const SLICES: Slice[] = ['pitcher_analysis', 'gate_board', 'position_exposure']
export type Stance = 'watch' | 'skip' | 'manual_review' | 'no_action' | 'insufficient_context'
export type Confidence = 'high' | 'medium' | 'low' | 'unknown'

export type Valid<T> = { ok: true; value: T }
export type Invalid = { ok: false; error: string }
export type Result<T> = Valid<T> | Invalid
const ok = <T>(value: T): Valid<T> => ({ ok: true, value })
const bad = (error: string): Invalid => ({ ok: false, error })

const isObj = (x: unknown): x is Record<string, any> => typeof x === 'object' && x !== null && !Array.isArray(x)
const isStr = (x: unknown): x is string => typeof x === 'string'
const isInt = (x: unknown): x is number => typeof x === 'number' && Number.isInteger(x)
const isBool = (x: unknown): x is boolean => typeof x === 'boolean'

// ── advisory-only guard ───────────────────────────────────────────────────────
/** Does this object (at the top level) carry any executor-shaped field? */
export function hasForbiddenField(obj: Record<string, any>): boolean {
  return FORBIDDEN_FIELDS.some((f) => Object.prototype.hasOwnProperty.call(obj, f))
}

/** Free-text scan for an execution subject/tool reference (case-insensitive). */
export function mentionsExecution(text: string): boolean {
  const t = text.toLowerCase()
  if (EXECUTION_MARKERS.some((m) => t.includes(m))) return true
  return EXECUTION_MARKER_PATTERNS.some((re) => re.test(text))
}

/**
 * Deep, recursive advisory scan — the real §5 drop-point teeth. `hasForbiddenField`
 * and the summary/reason text checks only see the TOP level; an adversarial
 * specialist can smuggle an `order`/`wallet_id`/`notional_usd` key or a fire-path
 * string INSIDE a free-form `findings[].value`, the `codex{}` block, or any nested
 * object. This walks the ENTIRE structure (every nested object + array element) and
 * returns the FIRST violation it finds — a forbidden executor-shaped key at any
 * depth, or any string that references an execution subject/tool — as a path-tagged
 * reason, or null when the whole structure is clean.
 *
 * `skipKeys` names object keys NOT descended into, at any depth. Used to skip the
 * opaque, watcher-minted `raw_alert` upstream blob when scanning an assembled
 * readout, so arbitrary upstream payload shapes can't false-positive-drop a readout
 * (the alert's own structured fields are still scanned).
 */
// Object keys whose subtree is opaque, codex-server-/feed-minted upstream payload
// that the spec does NOT constrain (the alert's `raw_alert` blob). Skipped in the
// deep advisory scan so arbitrary upstream shapes cannot false-positive-drop a
// triage body; the structured, spec-defined fields around them are still scanned.
export const OPAQUE_SUBTREE_KEYS: ReadonlySet<string> = new Set(['raw_alert'])

export function findAdvisoryViolation(
  value: unknown,
  opts: { skipKeys?: ReadonlySet<string> } = {},
  path = '$',
): string | null {
  if (typeof value === 'string') return mentionsExecution(value) ? `execution_marker@${path}` : null
  if (Array.isArray(value)) {
    for (let i = 0; i < value.length; i++) {
      const r = findAdvisoryViolation(value[i], opts, `${path}[${i}]`)
      if (r) return r
    }
    return null
  }
  if (isObj(value)) {
    for (const f of FORBIDDEN_FIELDS) {
      if (Object.prototype.hasOwnProperty.call(value, f)) return `forbidden_field@${path}.${f}`
    }
    for (const [k, v] of Object.entries(value)) {
      if (opts.skipKeys?.has(k)) continue
      const r = findAdvisoryViolation(v, opts, `${path}.${k}`)
      if (r) return r
    }
    return null
  }
  return null
}

/**
 * The advisory-only invariant every triage body must satisfy: explicit
 * advisory_only:true + fire_authority:false and no executor-shaped field. This
 * is the structural gate the coordinator applies before a candidate may enter a
 * readout (§5: "drops any slice or readout candidate that contains forbidden
 * fields").
 */
export function checkAdvisory(obj: unknown): Result<Record<string, any>> {
  if (!isObj(obj)) return bad('not_an_object')
  if (obj.advisory_only !== true) return bad('advisory_only_must_be_true')
  if (obj.fire_authority !== false) return bad('fire_authority_must_be_false')
  if (hasForbiddenField(obj)) return bad('forbidden_executor_field')
  return ok(obj)
}

/** Stamp the advisory-only invariant onto a body being built. */
const advisory = <T extends Record<string, any>>(o: T): T & { advisory_only: true; fire_authority: false } =>
  ({ ...o, advisory_only: true, fire_authority: false })

// ── triage.alert.v1 ───────────────────────────────────────────────────────────
export type TriageAlert = {
  schema: 'triage.alert.v1'
  triage_id: string
  source_stream: 'RAMP_ALERTS'
  source_subject: 'polymarket.ramp.alert'
  source_sequence: number
  trigger: { kind: 'RAMP_STRONG' | 'CASCADE_LAG'; source: string; severity?: 'info' | 'warning' | 'critical' }
  game: { game_pk: number; [k: string]: any }
  market: Record<string, any>
  raw_alert?: Record<string, any>
  observed_at: string
  advisory_only: true
  fire_authority: false
}

const TRIGGER_KINDS = new Set(['RAMP_STRONG', 'CASCADE_LAG'])
const TRIGGER_SOURCES = new Set(['pitch_ramp_mon', 'cascade_lag_mon', 'ramp_fleet', 'ramp_autofire'])

export function validateAlert(x: unknown): Result<TriageAlert> {
  if (!isObj(x)) return bad('alert_not_object')
  if (x.schema !== 'triage.alert.v1') return bad('alert_bad_schema')
  if (!isToken(x.triage_id)) return bad('alert_bad_triage_id')
  if (x.source_stream !== 'RAMP_ALERTS') return bad('alert_bad_source_stream')
  if (x.source_subject !== 'polymarket.ramp.alert') return bad('alert_bad_source_subject')
  if (!isInt(x.source_sequence) || x.source_sequence < 1) return bad('alert_bad_source_sequence')
  if (!isObj(x.trigger) || !TRIGGER_KINDS.has(x.trigger.kind) || !TRIGGER_SOURCES.has(x.trigger.source)) return bad('alert_bad_trigger')
  if (!isObj(x.game) || !isInt(x.game.game_pk)) return bad('alert_bad_game')
  if (x.market !== undefined && !isObj(x.market)) return bad('alert_bad_market')
  if (!isStr(x.observed_at)) return bad('alert_bad_observed_at')
  const adv = checkAdvisory(x)
  if (!adv.ok) return bad(`alert_${adv.error}`)
  // §5 drop-point at ingest: deep-scan the alert (skipping the opaque `raw_alert`
  // upstream blob) so a poisoned alert — a forbidden key or execution-subject
  // string smuggled into game/market/trigger by a compromised feed — never seeds a
  // workflow or its readout echo. raw_alert stays arbitrary per spec §3.
  const violation = findAdvisoryViolation(x, { skipKeys: OPAQUE_SUBTREE_KEYS })
  if (violation) return bad(`alert_advisory_${violation}`)
  return ok(x as TriageAlert)
}

// ── triage.slice.request.v1 ───────────────────────────────────────────────────
export type SliceRequest = {
  schema: 'triage.slice.request.v1'
  triage_id: string
  slice: Slice
  game_pk: number
  line?: number
  side?: 'OVER' | 'UNDER'
  token_id?: string
  condition_id?: string
  alert?: TriageAlert
  deadline_at: string
  read_only: true
  allowed_sources: string[]
  context_refs?: { morning_brief_thread_id?: string; operator_session_id?: string }
  advisory_only: true
  fire_authority: false
}

export function validateSliceRequest(x: unknown): Result<SliceRequest> {
  if (!isObj(x)) return bad('slicereq_not_object')
  if (x.schema !== 'triage.slice.request.v1') return bad('slicereq_bad_schema')
  if (!isStr(x.triage_id)) return bad('slicereq_bad_triage_id')
  if (!SLICES.includes(x.slice)) return bad('slicereq_bad_slice')
  if (!isInt(x.game_pk)) return bad('slicereq_bad_game_pk')
  if (x.read_only !== true) return bad('slicereq_read_only_must_be_true')
  if (!Array.isArray(x.allowed_sources)) return bad('slicereq_bad_allowed_sources')
  if (!isStr(x.deadline_at)) return bad('slicereq_bad_deadline')
  const adv = checkAdvisory(x)
  if (!adv.ok) return bad(`slicereq_${adv.error}`)
  return ok(x as SliceRequest)
}

// ── triage.slice.delta.v1 ─────────────────────────────────────────────────────
export type SliceDelta = {
  schema: 'triage.slice.delta.v1'
  triage_id: string
  slice: Slice
  seq: number
  text: string
  source_msg_id?: string
  advisory_only: true
  fire_authority: false
}

export function validateSliceDelta(x: unknown): Result<SliceDelta> {
  if (!isObj(x)) return bad('slicedelta_not_object')
  if (x.schema !== 'triage.slice.delta.v1') return bad('slicedelta_bad_schema')
  if (!isStr(x.triage_id)) return bad('slicedelta_bad_triage_id')
  if (!SLICES.includes(x.slice)) return bad('slicedelta_bad_slice')
  if (!isInt(x.seq) || x.seq < 1) return bad('slicedelta_bad_seq')
  if (!isStr(x.text)) return bad('slicedelta_bad_text')
  const adv = checkAdvisory(x)
  if (!adv.ok) return bad(`slicedelta_${adv.error}`)
  return ok(x as SliceDelta)
}

// ── triage.slice.reply.v1 ─────────────────────────────────────────────────────
export type Finding = { label: string; value: any; confidence: Confidence; freshness_s?: number; source?: string }
export type Recommendation = { stance: Stance; reason: string; confidence?: Confidence }
export type SliceSource = { name: string; kind: 'nats' | 'redis' | 'timescaledb' | 'http' | 'codex'; freshness_s?: number; ok?: boolean }
export type CodexMeta = {
  used?: boolean; job_id?: string
  gateway_status?: 'accepted' | 'rejected' | 'completed' | 'partial' | 'failed' | 'overloaded' | 'budget-shed'
  thread_id?: string; thread_key?: string
}
export type SliceReply = {
  schema: 'triage.slice.reply.v1'
  triage_id: string
  slice: Slice
  status: 'ok' | 'partial' | 'unavailable' | 'error'
  summary: string
  findings: Finding[]
  recommendation: Recommendation
  codex?: CodexMeta
  sources: SliceSource[]
  completed_at: string
  advisory_only: true
  fire_authority: false
}

const SLICE_STATUS = new Set(['ok', 'partial', 'unavailable', 'error'])
const STANCES = new Set<Stance>(['watch', 'skip', 'manual_review', 'no_action', 'insufficient_context'])
const CONFIDENCES = new Set<Confidence>(['high', 'medium', 'low', 'unknown'])
const SOURCE_KINDS = new Set(['nats', 'redis', 'timescaledb', 'http', 'codex'])

/** A finding must be {label:string, value:<present>, confidence:enum} (spec §3). */
export function validateFinding(f: unknown): Result<Finding> {
  if (!isObj(f)) return bad('finding_not_object')
  if (!isStr(f.label)) return bad('finding_bad_label')
  if (!Object.prototype.hasOwnProperty.call(f, 'value')) return bad('finding_missing_value')
  if (!CONFIDENCES.has(f.confidence)) return bad('finding_bad_confidence')
  if (f.freshness_s !== undefined && typeof f.freshness_s !== 'number') return bad('finding_bad_freshness')
  if (f.source !== undefined && !isStr(f.source)) return bad('finding_bad_source')
  return ok(f as Finding)
}

/** A source must be {name:string, kind:enum} (spec §3). */
export function validateSource(s: unknown): Result<SliceSource> {
  if (!isObj(s)) return bad('source_not_object')
  if (!isStr(s.name)) return bad('source_bad_name')
  if (!SOURCE_KINDS.has(s.kind)) return bad('source_bad_kind')
  if (s.freshness_s !== undefined && typeof s.freshness_s !== 'number') return bad('source_bad_freshness')
  if (s.ok !== undefined && !isBool(s.ok)) return bad('source_bad_ok')
  return ok(s as SliceSource)
}

export function validateSliceReply(x: unknown): Result<SliceReply> {
  if (!isObj(x)) return bad('slicereply_not_object')
  if (x.schema !== 'triage.slice.reply.v1') return bad('slicereply_bad_schema')
  if (!isStr(x.triage_id)) return bad('slicereply_bad_triage_id')
  if (!SLICES.includes(x.slice)) return bad('slicereply_bad_slice')
  if (!SLICE_STATUS.has(x.status)) return bad('slicereply_bad_status')
  if (!isStr(x.summary)) return bad('slicereply_bad_summary')
  if (!Array.isArray(x.findings)) return bad('slicereply_bad_findings')
  for (const f of x.findings) { const fr = validateFinding(f); if (!fr.ok) return bad(`slicereply_${fr.error}`) }
  if (!isObj(x.recommendation) || !STANCES.has(x.recommendation.stance) || !isStr(x.recommendation.reason)) return bad('slicereply_bad_recommendation')
  if (!Array.isArray(x.sources)) return bad('slicereply_bad_sources')
  for (const s of x.sources) { const sr = validateSource(s); if (!sr.ok) return bad(`slicereply_${sr.error}`) }
  if (!isStr(x.completed_at)) return bad('slicereply_bad_completed_at')
  const adv = checkAdvisory(x)
  if (!adv.ok) return bad(`slicereply_${adv.error}`)
  // §5 drop-point: deep advisory scan over the WHOLE reply. A forbidden executor
  // key or an execution-subject string smuggled into findings[].value, codex{}, or
  // any nested object — not just summary/reason — makes the reply advisory-invalid.
  const violation = findAdvisoryViolation(x)
  if (violation) return bad(`slicereply_advisory_${violation}`)
  return ok(x as SliceReply)
}

// ── triage.readout.v1 ─────────────────────────────────────────────────────────
export const BLOCKED_EXECUTION_REASON =
  'A2A relay has no fire authority. Human approval plus existing executor/manual fire path is required for any capital action.'

export type OperatorDecisionFrame = { stance: Stance; reasons: string[]; manual_next_steps: string[] }
export type TriageReadout = {
  schema: 'triage.readout.v1'
  triage_id: string
  status: 'complete' | 'partial' | 'error'
  headline: string
  alert: TriageAlert
  slices: Partial<Record<Slice, SliceReply>>
  operator_decision_frame: OperatorDecisionFrame
  missing_slices: Slice[]
  created_at: string
  advisory_only: true
  fire_authority: false
  blocked_execution_reason: typeof BLOCKED_EXECUTION_REASON
}

export function validateReadout(x: unknown): Result<TriageReadout> {
  if (!isObj(x)) return bad('readout_not_object')
  if (x.schema !== 'triage.readout.v1') return bad('readout_bad_schema')
  if (!isStr(x.triage_id)) return bad('readout_bad_triage_id')
  if (!['complete', 'partial', 'error'].includes(x.status)) return bad('readout_bad_status')
  if (!isStr(x.headline)) return bad('readout_bad_headline')
  if (!isObj(x.operator_decision_frame) || !STANCES.has(x.operator_decision_frame.stance)) return bad('readout_bad_decision_frame')
  if (!Array.isArray(x.missing_slices)) return bad('readout_bad_missing_slices')
  if (x.blocked_execution_reason !== BLOCKED_EXECUTION_REASON) return bad('readout_bad_blocked_reason')
  const adv = checkAdvisory(x)
  if (!adv.ok) return bad(`readout_${adv.error}`)
  // §5 drop-point on the FINAL artifact: deep advisory scan over the assembled
  // readout — headline, operator_decision_frame, every embedded slice, and the
  // alert echo. `raw_alert` (the opaque watcher-minted upstream blob) is skipped to
  // avoid false-positive drops; the alert's structured fields are still scanned.
  const violation = findAdvisoryViolation(x, { skipKeys: OPAQUE_SUBTREE_KEYS })
  if (violation) return bad(`readout_advisory_${violation}`)
  return ok(x as TriageReadout)
}

// ── codex.job.* — requester (pitcher-analysis) side ───────────────────────────
// pitcher-analysis is a requester of the canonical codex.job.* contract owned by
// codex_gateway.ts; it builds requests and validates replies, never redefining
// the gateway wire shape (§3).
export type CodexJobRequest = {
  schema: 'codex.job.request.v1'
  job_id: string
  triage_id: string
  requester: 'pitcher-analysis'
  purpose: 'pitcher_analysis_slice'
  game_pk: number
  thread_key?: string
  input: Array<{ type: 'text'; text: string; text_elements?: any[] }>
  cwd: '/home/dev/git/OPS/example-network'
  model?: string
  effort?: 'medium' | 'high' | 'xhigh'
  sandbox: 'read-only'
  approval_policy: 'never'
  stream_topic: string
  budget_policy: { max_primary_used_percent: number; max_concurrent_turns?: number; [k: string]: any }
  advisory_only: true
  fire_authority: false
  forbidden_actions?: string[]
}

export type BuildCodexJobOpts = {
  jobId: string
  triageId: string
  gamePk: number
  text: string
  streamTopic: string
  threadKey?: string
  maxPrimaryUsedPercent?: number
  maxConcurrentTurns?: number
}

export function buildCodexJobRequest(o: BuildCodexJobOpts): CodexJobRequest {
  if (!isToken(o.jobId)) throw new Error('codex job_id not a token')
  if (!isToken(o.triageId)) throw new Error('codex triage_id not a token')
  if (!isToken(o.streamTopic)) throw new Error('codex stream_topic not a token')
  if (o.threadKey !== undefined && !isToken(o.threadKey)) throw new Error('codex thread_key not a token')
  return advisory({
    schema: 'codex.job.request.v1',
    job_id: o.jobId,
    triage_id: o.triageId,
    requester: 'pitcher-analysis',
    purpose: 'pitcher_analysis_slice',
    game_pk: o.gamePk,
    ...(o.threadKey ? { thread_key: o.threadKey } : {}),
    input: [{ type: 'text', text: o.text, text_elements: [] }],
    cwd: '/home/dev/git/OPS/example-network',
    sandbox: 'read-only',
    approval_policy: 'never',
    stream_topic: o.streamTopic,
    budget_policy: {
      max_primary_used_percent: o.maxPrimaryUsedPercent ?? 85,
      max_concurrent_turns: o.maxConcurrentTurns ?? 2,
    },
    forbidden_actions: ['publish-trade-subject', 'manual-fire', 'wallet-transfer', 'signer-export', 'funds-move'],
  }) as CodexJobRequest
}

// Loose discriminator for the gateway's reply family (validated by `schema`).
export type CodexJobReply =
  | { schema: 'codex.job.accepted.v1'; job_id: string; triage_id?: string; stream_topic?: string; [k: string]: any }
  | { schema: 'codex.job.rejected.v1'; job_id: string; triage_id?: string; reason?: string; retry_after_ms?: number; [k: string]: any }
  | { schema: 'codex.job.completed.v1'; job_id: string; triage_id?: string; status?: string; final_text?: string; output?: string; thread_id?: string; [k: string]: any }
  | { schema: 'codex.job.failed.v1'; job_id: string; triage_id?: string; reason?: string; error?: string; partial_text?: string; [k: string]: any }

export type CodexDelta = {
  schema: 'codex.job.delta.v1'
  job_id: string
  triage_id?: string
  seq: number
  delta?: string
  text?: string
  [k: string]: any
}

const CODEX_REPLY_SCHEMAS = new Set([
  'codex.job.accepted.v1', 'codex.job.rejected.v1', 'codex.job.completed.v1', 'codex.job.failed.v1',
])
export function parseCodexReply(x: unknown): CodexJobReply | null {
  if (!isObj(x) || !isStr(x.schema) || !CODEX_REPLY_SCHEMAS.has(x.schema)) return null
  return x as CodexJobReply
}
export function parseCodexDelta(x: unknown): CodexDelta | null {
  if (!isObj(x) || x.schema !== 'codex.job.delta.v1') return null
  return x as CodexDelta
}
/** The streamed token text, tolerating the gateway's `delta` or `text` field. */
export const codexDeltaText = (d: CodexDelta): string => (isStr(d.delta) ? d.delta : isStr(d.text) ? d.text : '')
/** The terminal text, tolerating `final_text` (spec) or `output` (gateway code). */
export const codexFinalText = (r: CodexJobReply): string =>
  (isStr((r as any).final_text) ? (r as any).final_text : isStr((r as any).output) ? (r as any).output : '')

// ── builders for the triage agent cores ───────────────────────────────────────
export type BuildAlertOpts = {
  sourceSequence: number
  trigger: TriageAlert['trigger']
  game: { game_pk: number; [k: string]: any }
  market?: Record<string, any>
  rawAlert?: Record<string, any>
  observedAt?: string
}

/** Deterministic triage_id from the durable (stream, sequence) — the dedupe key. */
export const triageIdForSequence = (seq: number): string => `tr-${seq}`

export function buildAlert(o: BuildAlertOpts): TriageAlert {
  return advisory({
    schema: 'triage.alert.v1',
    triage_id: triageIdForSequence(o.sourceSequence),
    source_stream: 'RAMP_ALERTS',
    source_subject: 'polymarket.ramp.alert',
    source_sequence: o.sourceSequence,
    trigger: o.trigger,
    game: o.game,
    market: o.market ?? {},
    ...(o.rawAlert ? { raw_alert: o.rawAlert } : {}),
    observed_at: o.observedAt ?? new Date().toISOString(),
  }) as TriageAlert
}

export function buildSliceRequest(o: {
  triageId: string; slice: Slice; gamePk: number; deadlineAt: string
  allowedSources: string[]; alert?: TriageAlert
  line?: number; side?: 'OVER' | 'UNDER'; tokenId?: string; conditionId?: string
  contextRefs?: { morning_brief_thread_id?: string; operator_session_id?: string }
}): SliceRequest {
  return advisory({
    schema: 'triage.slice.request.v1',
    triage_id: o.triageId,
    slice: o.slice,
    game_pk: o.gamePk,
    ...(o.line !== undefined ? { line: o.line } : {}),
    ...(o.side ? { side: o.side } : {}),
    ...(o.tokenId ? { token_id: o.tokenId } : {}),
    ...(o.conditionId ? { condition_id: o.conditionId } : {}),
    ...(o.alert ? { alert: o.alert } : {}),
    deadline_at: o.deadlineAt,
    read_only: true,
    allowed_sources: o.allowedSources,
    ...(o.contextRefs ? { context_refs: o.contextRefs } : {}),
  }) as SliceRequest
}

export function buildSliceReply(o: {
  triageId: string; slice: Slice; status: SliceReply['status']
  summary: string; findings: Finding[]; recommendation: Recommendation
  sources: SliceSource[]; codex?: CodexMeta; completedAt?: string
}): SliceReply {
  return advisory({
    schema: 'triage.slice.reply.v1',
    triage_id: o.triageId,
    slice: o.slice,
    status: o.status,
    summary: o.summary,
    findings: o.findings,
    recommendation: o.recommendation,
    ...(o.codex ? { codex: o.codex } : {}),
    sources: o.sources,
    completed_at: o.completedAt ?? new Date().toISOString(),
  }) as SliceReply
}

export function buildSliceDelta(o: { triageId: string; slice: Slice; seq: number; text: string; sourceMsgId?: string }): SliceDelta {
  return advisory({
    schema: 'triage.slice.delta.v1',
    triage_id: o.triageId,
    slice: o.slice,
    seq: o.seq,
    text: o.text,
    ...(o.sourceMsgId ? { source_msg_id: o.sourceMsgId } : {}),
  }) as SliceDelta
}

export function buildReadout(o: {
  triageId: string; status: TriageReadout['status']; headline: string; alert: TriageAlert
  slices: Partial<Record<Slice, SliceReply>>; decisionFrame: OperatorDecisionFrame
  missingSlices: Slice[]; createdAt?: string
}): TriageReadout {
  return advisory({
    schema: 'triage.readout.v1',
    triage_id: o.triageId,
    status: o.status,
    headline: o.headline,
    alert: o.alert,
    slices: o.slices,
    operator_decision_frame: o.decisionFrame,
    missing_slices: o.missingSlices,
    created_at: o.createdAt ?? new Date().toISOString(),
    blocked_execution_reason: BLOCKED_EXECUTION_REASON,
  }) as TriageReadout
}

export const safeParse = (s: string): any => { try { return JSON.parse(s) } catch { return null } }
