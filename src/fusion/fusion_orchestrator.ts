// fusion_orchestrator.ts — the testable core of the Alloyium fusion panel.
//
// Extracted from fusion_service.ts so the orchestration can be exercised WITHOUT
// starting the live bus (Redis/NATS) on import. fusion_service.ts wires the real
// A2AChannel to `createFusionOrchestrator(...)`; tests inject fake gateway legs.
//
// The bug this fixes: the old orchestration used bare pending-resolver maps
// with 8-hour textual timeout sentinels and `Promise.all` fan-in, so a lost panel leg
// (gateway restart / presence flap / wedge before terminal reply) stranded a fusion
// job at "panel dispatch" for 8 hours. The requester received NO terminal reply during
// the useful window.
//
// The fix: structured `PanelLegState` per leg, bounded per-leg timeouts + an overall job
// deadline (24-hour floor: FUSION never abandons a model early — note the gateway turn timeout
// still caps the model process at 8h, 1h on ultra; see task 11106), bounded retry with a
// fresh child job id under the same parent, `Promise.allSettled` fan-in, a judge that is SKIPPED when
// its dependency is missing, additive degraded/timeout reply fields, and a hard
// guarantee that every accepted fusion request gets EXACTLY ONE bounded terminal reply.
import {
  putBlob, delBlob, previewMarked, truncateToBytes, sentOk, sendError,
  resolveRef, getBlob, buildClaimCheckedInput, utf8ByteLength,
  type BlobRef, type BlobRedis, type WrapFn,
} from '../transport/output_transport.ts'
import { CODEX_DEFAULT_MODEL } from '../codex/codex_model_policy.ts'

// ── Public types ────────────────────────────────────────────────────────────
// The panel's Codex leg IS a Codex worker: fusion dispatches it through codexGw, and it names no
// model of its own. It therefore shares the ONE Codex default from config/codex-model-defaults.json
// (`default_model`) instead of restating an id here — one meaning, one key.
export const DEFAULT_CODEX_PANEL_MODEL = CODEX_DEFAULT_MODEL
// An empty default is the authorization invariant: only configured principals may enter.
export const DEFAULT_FUSION_INGRESS_REQUESTERS: readonly string[] = []
const DIRECT_AGENT_ID_RE = /^[a-z0-9-]{1,64}$/
export type LegName = 'opus' | typeof DEFAULT_CODEX_PANEL_MODEL | 'judge'
export type LegStatus =
  | 'dispatched' | 'accepted' | 'completed' | 'failed'
  | 'rejected' | 'timed_out' | 'retrying' | 'lost'

// Serializable per-leg state — rides in the fusion reply's `leg_states`. The live
// timer handle / resolver live on the internal LegRecord, never in this object.
export interface PanelLegState {
  parent_job_id: string
  leg: LegName
  target: string
  child_job_id: string
  corr?: string
  attempt: number
  started_at: number
  accepted_at?: number
  completed_at?: number
  deadline_at: number
  status: LegStatus
  result_len?: number
  error?: string
  timeout_reason?: string
}

export interface FusionConfig {
  // Public policies supply these limits; optional fields retain the private adapter ABI.
  promptMaxBytes?: number
  inputMaxBytes?: number
  dispatchMaxBytes?: number
  retiredLegMax?: number
  previewBytes?: number
  // Requester-grade bounds. These are the EFFECTIVE bounds. Defaults are 24 hours:
  // a panel/judge leg must never be abandoned while the model is still reasoning.
  panelLegTimeoutMs: number   // FUSION_PANEL_LEG_TIMEOUT_MS   (default 86_400_000 = 24h)
  judgeTimeoutMs: number      // FUSION_JUDGE_TIMEOUT_MS       (default 86_400_000 = 24h)
  jobDeadlineMs: number       // FUSION_JOB_DEADLINE_MS        (>= (retries+1)*(leg+judge); 4d plus slack)
  inputReadTimeoutMs: number  // FUSION_INPUT_READ_TIMEOUT_MS  (default 60_000 = 1min; capped by the deadline)
  legMaxRetries: number       // FUSION_PANEL_LEG_MAX_RETRIES  (default 1)
  // Backward-compat OUTER ceilings. NOTE: these DO clamp (effJudge = min(judgeTimeoutMs, claudeCeilingMs)).
  claudeCeilingMs: number     // FUSION_CLAUDE_TIMEOUT_MS      (default 86_400_000 = 24h)
  codexCeilingMs: number      // FUSION_CODEX_TIMEOUT_MS       (default 86_400_000 = 24h)
  // OPT-IN cwd override for the codex leg. Empty (the default) means send NO cwd, so the
  // receiver resolves its own default selector — which is what keeps the loud-failure path
  // armed. Set this only on a deployment that needs a specific workspace. See buildCodexBody.
  codexLegCwd: string         // FUSION_CODEX_CWD              (default '' = omit)
  // Exact upstream principals admitted after A2AChannel has cryptographically verified the
  // direct envelope. Wildcards, malformed ids, duplicates, and an empty list fail closed.
  ingressRequesterAllowlist: string[] // FUSION_INGRESS_REQUESTER_ALLOWLIST
}

export interface FusionDeps {
  agentId: string
  claudeGw: string
  codexGw: string
  // send wraps a2a_send: resolves to the tool result parsed by sentOk()/sendError().
  send: (to: string, body: unknown, extra?: Record<string, unknown>) => Promise<any>
  redis: () => BlobRedis
  maxSendBytes: () => number
  config?: FusionConfig
  readConfig?: () => Promise<FusionConfig>
  // Public admission reads the signed policy per request, before input or dispatch.
  readIngressRequesterAllowlist?: () => Promise<string[]>
  // Public Cortex uses the channel's owner-guarded durable admission/delivery protocol.
  requestLifecycle?: {
    begin: (requestId: string) => Promise<{ ok: true } | { ok: false; reason: string }>
    finish: (requestId: string, delivered: boolean) => Promise<void>
  }
  ingressRequesters?: () => Promise<readonly string[]>
  now?: () => number
  setTimer?: (fn: () => void, ms: number) => any
  clearTimer?: (h: any) => void
  log?: (...a: any[]) => void
  // Injectable so tests can simulate a never-resolving / slow same-host input_file read.
  // Default reads via Bun.file. Bounded by the job deadline in runFusion (see withDeadline).
  readInputFile?: (path: string, maxBytes?: number) => Promise<string>
}

export type FusionReply = Record<string, any>

// Operator standard: a fusion model wait is 24 hours minimum. FUSION_TIMEOUT_FLOOR_MS is that
// floor, and it is ENFORCED, not merely defaulted. A configured value below the floor is raised
// to it, because a default alone is unreachable once any deployment supplies an explicit value —
// compose.yaml and .env.example both did, so the 5-minute value stayed effective while the code
// default said 24 hours. Only FUSION_ALLOW_SHORT_TIMEOUTS=1 disables the floor, for tests that must
// observe a timeout without waiting a day. Never set it in a deployment.
export const FUSION_TIMEOUT_FLOOR_MS = 86_400_000

// A JS timer delay is a signed 32-bit value. A larger delay does not wait longer — the runtime
// clamps it to 1 ms and fires almost immediately ("Timeout duration was set to 1"). So a value
// that PASSES the 24-hour floor can still cause instant abandonment, which is the opposite of
// what the floor promises. Never arm a raw timer with a duration above this.
export const MAX_TIMER_DELAY_MS = 2_147_483_647

export type SegmentedTimer = { cancelled: boolean; handle: any }

/**
 * Arm a callback after ANY delay, by chaining raw timers no longer than MAX_TIMER_DELAY_MS.
 * A single raw timer above that limit is clamped to 1 ms by the runtime, so a long wait would
 * fire immediately. Exported and injectable so the segmentation itself is testable: pass a fake
 * `raw` to observe every arm. Both the service and the client use this — one implementation, so
 * they cannot diverge.
 */
export function armSegmentedTimeout(
  fn: () => void,
  ms: number,
  raw: (fn: () => void, ms: number) => any = (f, m) => setTimeout(f, m),
): SegmentedTimer {
  const t: SegmentedTimer = { cancelled: false, handle: null }
  let remaining = Math.max(1, ms)
  const arm = () => {
    if (t.cancelled) return
    const slice = Math.min(remaining, MAX_TIMER_DELAY_MS)
    remaining -= slice
    t.handle = raw(() => {
      if (t.cancelled) return
      if (remaining > 0) arm()
      else fn()
    }, slice)
  }
  arm()
  return t
}

export function cancelSegmentedTimeout(t: SegmentedTimer | null, rawClear: (h: any) => void = clearTimeout): void {
  if (!t) return
  t.cancelled = true
  if (t.handle != null) rawClear(t.handle)
}

// Orchestration slack inside the parent deadline: scheduling, transport, phase transitions and the
// re-arm at dispatch. Without it the deadline is an exact fit and the LAST allowed attempt is armed
// below the floor, which is the failure this slack exists to prevent.
export const FUSION_DEADLINE_SLACK_MS = 3_600_000

// What a CLIENT must outlive. The service may legitimately run for its whole derived deadline, so a
// caller waiting only one leg-floor abandons a job the service is still working — orphaning the
// retries and the judge. Callers should use this, not the leg floor.
function humanMs(ms: number): string {
  if (ms >= 86_400_000) return `${(ms / 86_400_000).toFixed(1)}d`
  if (ms >= 3_600_000) return `${(ms / 3_600_000).toFixed(2)}h`
  return `${Math.round(ms / 1000)}s`
}

function defaultConfigCorrectionReporter(r: ConfigCorrection): void {
  // console.error, not a debug log: a corrected deployment value is a defect someone must fix.
  // The label, the unit and the reason all come from the PAYLOAD — rendering every correction as a
  // timeout floor once reported "the floor is 1ms" for a retry COUNT, fabricating both.
  const label = r.correction === 'floor-raise' ? 'TIMEOUT FLOOR APPLIED' : 'INVALID CONFIG VALUE'
  const applied = r.unit === 'ms' ? `${r.appliedValue}ms (${humanMs(r.appliedValue)})` : `${r.appliedValue}`
  const what = r.kind === 'invalid'
    ? `was set to a value that is not ${r.expected}`
    : `was configured at ${r.configured}ms (${humanMs(r.configured ?? 0)})`
  const why = r.correction === 'floor-raise' ? ` — the floor is ${applied}` : ''
  console.error(
    `[fusion] ${label}: ${r.name} ${what}${why}. Using ${applied}. ` +
    `Fix the deployment: this configuration is not what it claims to be.`,
  )
}

export function fusionClientTimeoutMs(env: Record<string, string | undefined> = process.env): number {
  return resolveFusionConfig(env).jobDeadlineMs + FUSION_DEADLINE_SLACK_MS
}

/** A configured value the floor had to raise. Reported so a silent correction never hides drift. */
export type ConfigCorrection = {
  name: string
  /** The configured value, or null when the value was present but did not parse as valid. */
  configured: number | null
  /** The value actually used. */
  appliedValue: number
  /** 'below-floor' = a valid but too-short value. 'invalid' = present and not a valid value. */
  kind: 'below-floor' | 'invalid'
  /**
   * WHY the value changed. A floor raise and a default substitution are different events and must
   * not render the same: a retry COUNT has no floor, so "the floor is 1ms" fabricated both a floor
   * and a unit.
   */
  correction: 'floor-raise' | 'default-substituted'
  /** Unit of `configured` / `appliedValue`, so the renderer never invents one. */
  unit: 'ms' | 'count'
  /** What a valid value looks like, e.g. 'a positive number of milliseconds'. */
  expected: string
}
/** @deprecated retained so existing callers keep compiling; use ConfigCorrection. */
export type FloorRaise = ConfigCorrection

/**
 * Resolve fusion config. `onCorrection` is called for every value this function CHANGES — a
 * value below the floor, or a value that is present but not parseable — so the
 * correction is observable rather than silent — otherwise we spend six months believing the
 * deployment is compliant while the floor quietly saves us, which is the same
 * detected-but-unreported failure this floor exists to end.
 */
export function parseFusionIngressRequesterAllowlist(value: string | undefined): string[] {
  if (value === undefined || !value.trim()) return [...DEFAULT_FUSION_INGRESS_REQUESTERS]
  const entries = value.split(',').map((entry) => entry.trim())
  if (entries.some((entry) => !entry)) {
    throw new Error('FUSION_INGRESS_REQUESTER_ALLOWLIST must contain at least one exact agent id')
  }
  for (const entry of entries) {
    if (!DIRECT_AGENT_ID_RE.test(entry)) {
      throw new Error('FUSION_INGRESS_REQUESTER_ALLOWLIST contains an invalid exact agent id')
    }
  }
  if (new Set(entries).size !== entries.length) {
    throw new Error('FUSION_INGRESS_REQUESTER_ALLOWLIST must not contain duplicate agent ids')
  }
  return entries
}

export function resolveFusionConfig(
  env: Record<string, string | undefined> = process.env,
  onCorrection: (r: ConfigCorrection) => void = defaultConfigCorrectionReporter,
): FusionConfig {
  const pos = (v: string | undefined, d: number) => { const n = Number(v); return Number.isFinite(n) && n > 0 ? n : d }
  const int0 = (v: string | undefined, d: number) => { const n = Number(v); return Number.isInteger(n) && n >= 0 ? n : d }
  // Number('') and Number('   ') are both 0, so Number() cannot tell absence from a blank value.
  // Check undefined separately and reject a trimmed empty string explicitly, for EVERY numeric key —
  // a blank retry count silently became 0 and halved the derived deadline.
  const present = (v: string | undefined) => v !== undefined
  const parses = (v: string | undefined, ok: (n: number) => boolean) =>
    v !== undefined && v.trim() !== '' && ok(Number(v))
  /** A numeric key that is NOT floor-bound: report a present-invalid value, then use the default. */
  const numeric = (
    v: string | undefined, d: number, name: string, ok: (n: number) => boolean,
    unit: 'ms' | 'count', expected: string,
  ) => {
    if (present(v) && !parses(v, ok)) {
      onCorrection({ name, configured: null, appliedValue: d, kind: 'invalid', correction: 'default-substituted', unit, expected })
      return d
    }
    return parses(v, ok) ? Number(v) : d
  }
  const str = (v: string | undefined, d: string) => (typeof v === 'string' && v.trim() ? v.trim() : d)
  // EXACTLY '1'. The contract names one value, so accepting true/yes/on would be a second way to
  // disable a safety floor — and the less-used spelling is the one that ends up in a deployment.
  // EXACTLY '1' — no trim. Trimming meant ' 1 ' also disabled the safety floor, while the code
  // comment, the tests and the release notes all promised exact '1'.
  const floorExempt = env.FUSION_ALLOW_SHORT_TIMEOUTS === '1'
  // A model wait. Never shorter than the floor unless explicitly exempted.
  const wait = (v: string | undefined, d: number, name = '') => {
    // A value that is PRESENT but unparseable was previously swallowed and replaced by the default.
    // A typo in a deployment then looked identical to no configuration at all — the silent
    // correction this floor exists to end, in its own implementation.
    // An EMPTY value is present-but-not-a-value: someone wrote the key and left it blank. Treating
    // it as unset hid exactly the deployment mistake this reporting exists to surface.
    if (v !== undefined && !(v.trim() !== '' && Number.isFinite(Number(v)) && Number(v) > 0)) {
      onCorrection({ name, configured: null, appliedValue: FUSION_TIMEOUT_FLOOR_MS, kind: 'invalid', correction: 'default-substituted', unit: 'ms', expected: 'a positive number of milliseconds' })
      return floorExempt ? d : FUSION_TIMEOUT_FLOOR_MS
    }
    const n = pos(v, d)
    if (floorExempt || n >= FUSION_TIMEOUT_FLOOR_MS) return n
    onCorrection({ name, configured: n, appliedValue: FUSION_TIMEOUT_FLOOR_MS, kind: 'below-floor', correction: 'floor-raise', unit: 'ms', expected: 'at least the floor' })
    return FUSION_TIMEOUT_FLOOR_MS
  }
  const panelLegTimeoutMs = wait(env.FUSION_PANEL_LEG_TIMEOUT_MS, FUSION_TIMEOUT_FLOOR_MS, 'FUSION_PANEL_LEG_TIMEOUT_MS')
  const judgeTimeoutMs = wait(env.FUSION_JUDGE_TIMEOUT_MS, FUSION_TIMEOUT_FLOOR_MS, 'FUSION_JUDGE_TIMEOUT_MS')
  const legMaxRetries = numeric(env.FUSION_PANEL_LEG_MAX_RETRIES, 1, 'FUSION_PANEL_LEG_MAX_RETRIES', (n) => Number.isInteger(n) && n >= 0, 'count', 'a non-negative integer')
  // The parent deadline CLAMPS every leg: runLeg arms each attempt with
  // min(legTimeout, remaining parent time). The panel and the judge run SEQUENTIALLY, and each may
  // retry. So a parent deadline equal to one leg timeout silently defeats the floor — after any
  // elapsed panel time the judge gets less than the floor, and after a full first panel timeout the
  // retry budget is exactly zero. The deadline must therefore cover every phase it is expected to
  // contain, or the floor is a promise the code cannot keep.
  const attempts = legMaxRetries + 1
  const inputReadTimeoutMs = numeric(env.FUSION_INPUT_READ_TIMEOUT_MS, 60_000, 'FUSION_INPUT_READ_TIMEOUT_MS', (n) => Number.isFinite(n) && n > 0, 'ms', 'a positive number of milliseconds')
  // The deadline starts BEFORE bounded input resolution, and every body build, send, timer and
  // phase transition also spends it. An exact-fit sum therefore leaves the LAST allowed attempt
  // short of the floor — with production defaults a full 60s input read left the final judge retry
  // 60 seconds below it. Include the bounded pre-dispatch phase and explicit orchestration slack.
  const requiredDeadlineMs =
    inputReadTimeoutMs
    + attempts * panelLegTimeoutMs
    + attempts * judgeTimeoutMs
    + FUSION_DEADLINE_SLACK_MS
  // Same invalid-value rule as the wait knobs: a present but unparseable deadline must be REPORTED,
  // not swallowed into the derived default. This path was missed the first time.
  const rawDeadline = env.FUSION_JOB_DEADLINE_MS
  const deadlineInvalid = rawDeadline !== undefined
    && !(rawDeadline.trim() !== '' && Number.isFinite(Number(rawDeadline)) && Number(rawDeadline) > 0)
  if (deadlineInvalid) {
    onCorrection({ name: 'FUSION_JOB_DEADLINE_MS', configured: null, appliedValue: requiredDeadlineMs, kind: 'invalid', correction: 'default-substituted', unit: 'ms', expected: 'a positive number of milliseconds' })
  }
  const configuredDeadlineMs = pos(rawDeadline, requiredDeadlineMs)
  if (!floorExempt && !deadlineInvalid && configuredDeadlineMs < requiredDeadlineMs) {
    onCorrection({ name: 'FUSION_JOB_DEADLINE_MS', configured: configuredDeadlineMs, appliedValue: requiredDeadlineMs, kind: 'below-floor', correction: 'floor-raise', unit: 'ms', expected: 'at least the derived deadline' })
  }
  return {
    panelLegTimeoutMs,
    judgeTimeoutMs,
    jobDeadlineMs: floorExempt ? configuredDeadlineMs : Math.max(configuredDeadlineMs, requiredDeadlineMs),
    // Bounds PRE-dispatch I/O only. It never abandons model reasoning, so the floor does not apply.
    inputReadTimeoutMs,
    legMaxRetries,
    // Outer per-gateway ceilings. The effective wait is min(leg timeout, ceiling), so a ceiling
    // below the floor becomes the real bound and would reintroduce a short timeout.
    claudeCeilingMs: wait(env.FUSION_CLAUDE_TIMEOUT_MS, FUSION_TIMEOUT_FLOOR_MS, 'FUSION_CLAUDE_TIMEOUT_MS'),
    codexCeilingMs: wait(env.FUSION_CODEX_TIMEOUT_MS, FUSION_TIMEOUT_FLOOR_MS, 'FUSION_CODEX_TIMEOUT_MS'),
    codexLegCwd: str(env.FUSION_CODEX_CWD, ''),
    ingressRequesterAllowlist: parseFusionIngressRequesterAllowlist(env.FUSION_INGRESS_REQUESTER_ALLOWLIST),
  }
}

// The Opus judge prompt (fuse two panelist answers). ADVISORY only.
export function judgePrompt(question: string, panel: Record<string, string>): string {
  const blocks = Object.entries(panel).map(([m, t]) => `### Panelist: ${m}\n${t}`).join('\n\n')
  return `You are the JUDGE in Alloyium Panel. The user's task:\n\n${question}\n\n` +
    `Two independent panelists (different models) answered below. SYNTHESIZE ONE answer per the Alloyium Panel method: ` +
    `note CONSENSUS (agree -> high confidence), resolve CONTRADICTIONS (say which you trust and why), and keep ` +
    `UNIQUE INSIGHTS only one surfaced. Be decisive and quantitative. ADVISORY only.\n\n${blocks}\n\n` +
    `Return the fused answer directly (it goes to the operator).`
}

// ── Internal per-leg / per-job runtime (not serialized) ───────────────────────
type AttemptResult = { kind: 'terminal' } | { kind: 'timeout' } | { kind: 'aborted'; reason: string }
interface LegRecord {
  state: PanelLegState
  resolve: (o: AttemptResult) => void
  timer: any | null
  result?: string
  effectiveModel?: string
}
interface JobRuntime {
  config: FusionConfig
  parentJobId: string
  deadlineAt: number
  aborted: boolean
  legs: Map<string, LegRecord> // child_job_id -> record
}
interface LegOutcome {
  leg: LegName
  usable: boolean
  text?: string
  state: PanelLegState
  attempts: number
  effectiveModel?: string
}

export function codexEffectiveModelFromReply(value: unknown): string | undefined {
  if (!value || typeof value !== 'object' || Array.isArray(value)) return undefined
  const policy = (value as any).codex_policy
  if (!policy || typeof policy !== 'object' || Array.isArray(policy)) return undefined
  const raw = (policy as any).effective_model ?? (policy as any).effective?.model
  if (typeof raw !== 'string') return undefined
  const model = raw.trim()
  if (!/^[A-Za-z0-9][A-Za-z0-9._:/-]{0,127}$/.test(model) || model === 'opus' || model === 'judge') return undefined
  return model
}

const RETIRED_MAX = 1000

export function createFusionOrchestrator(deps: FusionDeps) {
  const { agentId, claudeGw, codexGw, send, redis, maxSendBytes } = deps
  const readConfig = async (): Promise<FusionConfig> => {
    const config = deps.readConfig ? await deps.readConfig() : deps.config
    if (!config) throw new Error('fusion-policy-unavailable')
    // A job owns its policy even if an injected reader reuses a mutable object.
    return structuredClone(config)
  }
  const now = deps.now ?? Date.now
  const rawSetTimer = deps.setTimer ?? ((fn: () => void, ms: number) => setTimeout(fn, ms))
  const rawClearTimer = deps.clearTimer ?? ((h: any) => clearTimeout(h))

  // Arm any duration through the shared segmenting helper, so the service and the client cannot
  // diverge on this. A raw timer above the runtime limit is clamped to 1 ms and fires at once.
  const setTimer = (fn: () => void, ms: number) => armSegmentedTimeout(fn, ms, rawSetTimer)
  const clearTimer = (t: any) => {
    if (!t) return
    // Tolerate a raw handle from an injected timer that predates segmentation.
    if (typeof t === 'object' && 'cancelled' in t) { cancelSegmentedTimeout(t, rawClearTimer); return }
    rawClearTimer(t)
  }
  const log = deps.log ?? (() => {})
  const readInputFile = deps.readInputFile ?? (async (path: string, maxBytes?: number) => {
    const file = Bun.file(path)
    if (maxBytes !== undefined && file.size > maxBytes) throw new Error('input_limit_exceeded')
    return file.text()
  })
  const uid = (p: string) => `${p}-${now().toString(36)}-${Math.floor(Math.random() * 1e6).toString(36)}`

  // Race a promise against a bounded timeout. On timeout, reject with a coded error so
  // the caller can convert it into a single structured terminal reply. The underlying
  // work is abandoned (not cancellable), but the job is NEVER stranded on it.
  function withDeadline<T>(p: Promise<T>, ms: number, code: string): Promise<T> {
    return new Promise<T>((resolve, reject) => {
      let settled = false
      const timer = setTimer(() => { if (!settled) { settled = true; const e: any = new Error(code); e.code = code; reject(e) } }, Math.max(1, ms))
      p.then(
        (v) => { if (!settled) { settled = true; clearTimer(timer); resolve(v) } },
        (e) => { if (!settled) { settled = true; clearTimer(timer); reject(e) } },
      )
    })
  }

  // Active dispatched legs, keyed by child job id (replaces pendingClaude/pendingCodex).
  const pendingLegs = new Map<string, LegRecord>()
  let activeRequests = 0
  let undeliveredRequests = 0
  const jobs = new Map<string, JobRuntime>()
  // Legs we stopped waiting on (timeout / retry / abort / cleanup). A late terminal for
  // one of these is RECORDED, never allowed to double-complete a parent. Bounded LRU.
  const retiredLegs = new Map<string, { parentJobId: string; leg: LegName; reason: string }>()

  // Stop the CHILD job, not only our local wait. Both gateways implement owner-only cancel, and
  // fusion is the owner because fusion sent the child job — so this relay is the only thing that
  // was missing. Without it, abandoning a leg left the downstream gateway working, holding its
  // single worker slot for the full timeout. At a 5-minute bound that was survivable; at the
  // 24-hour floor it makes the panel unavailable to everyone until a gateway restart.
  // Best-effort and non-blocking: a failed cancel must never delay or fail the parent's reply.
  const cancelChild = (child: string, target: string, reason: string) => {
    const schema = target === codexGw ? 'codex.job.cancel.v1' : 'claude.job.cancel.v1'
    log('leg cancel relay', { child, target, reason, schema })
    void Promise.resolve()
      .then(() => send(target, { schema, job_id: child }, { type: 'request' }))
      .catch((e) => log('leg cancel relay failed', { child, target, err: e instanceof Error ? e.message : String(e) }))
  }

  const retire = (child: string, parentJobId: string, leg: LegName, reason: string, policy: FusionConfig, target?: string) => {
    retiredLegs.set(child, { parentJobId, leg, reason })
    while (retiredLegs.size > (policy.retiredLegMax ?? RETIRED_MAX)) { const first = retiredLegs.keys().next().value; if (first !== undefined) retiredLegs.delete(first) }
    if (target) cancelChild(child, target, reason)
  }

  // ── Byte-safe the fusion reply (unchanged behavior; moved here with the send path).
  // Claim-check the largest string fields to TTL'd blobs until the reply fits the cap;
  // if Redis is down, byte-truncate — never drop a fat reply. (RCA Issue 1.)
  async function fitFusionReply(res: any, bodyCap: number, policy?: FusionConfig): Promise<{ reply: any; refs: string[] }> {
    const measure = (o: any) => Buffer.byteLength(JSON.stringify(o), 'utf8')
    const out: any = { ...res }
    const refs: string[] = []
    if (measure(out) <= bodyCap) return { reply: out, refs }
    type Field = { get: () => string; setPreview: (p: string, r: BlobRef) => void; setText: (t: string) => void }
    const fields: Field[] = []
    if (typeof out.fused === 'string') fields.push({ get: () => out.fused, setPreview: (p, r) => { out.fused = p; out.output_preview = true; out.result_ref = r.result_ref; out.sha256 = r.sha256; out.len = r.len; out.encoding = r.encoding; out.expires_at = r.expires_at }, setText: (t) => { out.fused = t } })
    if (out.panel && typeof out.panel === 'object') {
      out.panel = { ...out.panel }; out.panel_refs = { ...(out.panel_refs ?? {}) }
      for (const k of Object.keys(out.panel)) if (typeof out.panel[k] === 'string') fields.push({ get: () => out.panel[k], setPreview: (p, r) => { out.panel[k] = p; out.panel_refs[k] = r }, setText: (t) => { out.panel[k] = t } })
    }
    const bySize = () => [...fields].sort((a, b) => Buffer.byteLength(b.get(), 'utf8') - Buffer.byteLength(a.get(), 'utf8'))
    for (const f of bySize()) {
      if (measure(out) <= bodyCap) break
      const full = f.get()
      try { const ref = await putBlob(redis(), { text: full }); refs.push(ref.result_ref); f.setPreview(previewMarked(full, policy?.previewBytes ?? 512, Buffer.byteLength(full, 'utf8')), ref) }
      catch (e) { log(`claim-check failed: ${e}`) }
    }
    if (measure(out) > bodyCap) {
      const f = bySize()[0]
      if (f) {
        const full = f.get(); const MARK = '\n…[truncated]'
        let lo = 0, hi = Buffer.byteLength(full, 'utf8'), best = ''
        while (lo <= hi) {
          const mid = (lo + hi) >> 1
          f.setText(truncateToBytes(full, mid).text + MARK)
          if (measure(out) <= bodyCap) { best = truncateToBytes(full, mid).text; lo = mid + 1 } else hi = mid - 1
        }
        f.setText(best + MARK); out.truncated = true
        log(`fusion reply byte-truncated (claim-check unavailable)`)
      }
    }
    return { reply: out, refs }
  }

  // ── Leg body builders (claim-check the input DOWN so a big prompt never trips the cap).
  const buildClaudeBody = (cfg: FusionConfig): BuildBody => async (childJobId, promptText) => {
    const wrap: WrapFn = (text, extra) => ({ schema: 'claude.job.request.v1', job_id: childJobId, input: [{ type: 'text', text }], ...(extra ?? {}) })
    return (await buildClaimCheckedInput(redis(), promptText, maxSendBytes(), wrap, { previewBytes: cfg.previewBytes, ...(cfg.dispatchMaxBytes !== undefined ? { inputLimits: { maxBytes: cfg.dispatchMaxBytes } } : {}) })).body
  }
  const buildCodexBody = (cfg: FusionConfig): BuildBody => async (childJobId, promptText) => {
    // stamp reply_to=<self> so the worker routes its terminal reply back here.
    //
    // codex-gw puts EVERY job through the workspace-write gate — isWriteJobSandbox() in
    // codex_gateway.ts returns true unconditionally, so there is no read-only path to fall
    // back to even though a panel leg only ever answers a question. The gate requires a
    // non-empty thread_key (validateWorkspaceWriteJob). Omitting it rejected the leg with
    // detail 'write-thread-key-required', which surfaced to the panel as a bare
    // 'write-unauthorized' and left every job silently single-model.
    //
    // thread_key is the child job id, which is already unique per leg per attempt. That is
    // deliberate: the gateway maps thread_key -> Codex threadId, so a shared constant would
    // leak conversation state between unrelated panel jobs and make concurrent legs collide
    // on one thread. A unique key gives each leg a fresh thread, and the Redis owner claim
    // (claimThreadKey, NX + TTL) can never conflict with itself.
    //
    // cwd is deliberately NOT sent. resolveGatewayWriteCwd() branches on it: a supplied cwd
    // takes 'explicit-path', an omitted one resolves the receiver's own default selector as
    // 'target-default'. Both land on the same directory here (every layer preregisters
    // exactly one cwd), but only the 'target-default' branch reports a failure LOUDLY — it
    // answers 'capacity-unavailable' with the admission payload attached and calls
    // refreshPresence() so the whole fleet sees the gateway stop admitting. 'explicit-path'
    // gets a bare 'write-unauthorized' and no presence refresh, which is exactly the silent
    // degradation this code exists to end. Pinning a cwd would buy nothing and cost that
    // signal, so FUSION_CODEX_CWD is an opt-in override for a deployment that genuinely
    // needs a specific workspace; empty means omit. (Omitting relies on the receiver having
    // a single default: a host listing more than one CODEX_BUILD_PREREGISTER_CWDS entry must
    // set CODEX_GW_DEFAULT_CWD or use this override.)
    const wrap: WrapFn = (text, extra) => ({ schema: 'codex.job.request.v1', job_id: childJobId, reply_to: agentId, input: [{ type: 'text', text }], ...(extra ?? {}), sandbox: 'danger-full-access', approval_policy: 'never', thread_key: childJobId, ...(cfg.codexLegCwd ? { cwd: cfg.codexLegCwd } : {}) })
    return (await buildClaimCheckedInput(redis(), promptText, maxSendBytes(), wrap, { previewBytes: cfg.previewBytes, ...(cfg.dispatchMaxBytes !== undefined ? { inputLimits: { maxBytes: cfg.dispatchMaxBytes } } : {}) })).body
  }

  function mkState(job: JobRuntime, leg: LegName, target: string, childJobId: string, attempt: number, deadlineAt: number): PanelLegState {
    return { parent_job_id: job.parentJobId, leg, target, child_job_id: childJobId, attempt, started_at: now(), deadline_at: deadlineAt, status: 'dispatched' }
  }

  // Dispatch ONE leg with a bounded per-attempt timeout + bounded retry. NEVER hangs:
  // it always resolves — completed/failed/rejected/timed_out/lost — within the effective
  // bound (min of the leg timeout and the remaining job deadline).
  async function runLeg(job: JobRuntime, leg: LegName, target: string, effTimeout: number, buildBody: BuildBody, promptText: string): Promise<LegOutcome> {
    let attempt = 0
    while (true) {
      attempt++
      if (job.aborted) {
        const st = mkState(job, leg, target, uid(`fusion-${leg}`), attempt, now())
        st.status = 'lost'; st.timeout_reason = 'job_aborted'
        return { leg, usable: false, state: st, attempts: attempt }
      }
      const childJobId = uid(`fusion-${leg}`)
      const remaining = job.deadlineAt - now()
      const armMs = Math.max(1, Math.min(effTimeout, remaining))
      const st = mkState(job, leg, target, childJobId, attempt, now() + armMs)
      const rec: LegRecord = { state: st, resolve: () => {}, timer: null }

      const attemptResult = await new Promise<AttemptResult>((resolve) => {
        rec.resolve = resolve
        pendingLegs.set(childJobId, rec)
        job.legs.set(childJobId, rec)
        rec.timer = setTimer(() => {
          if (pendingLegs.delete(childJobId)) {
            st.status = 'timed_out'; st.timeout_reason = 'leg_timeout'
            retire(childJobId, job.parentJobId, leg, 'leg_timeout', job.config, target)
            resolve({ kind: 'timeout' })
          }
        }, armMs)
        log('leg dispatched', { job: job.parentJobId, leg, child: childJobId, target, attempt, arm_ms: armMs })
        void (async () => {
          let body: unknown
          try { body = await buildBody(childJobId, promptText) }
          catch (e) {
            if (pendingLegs.delete(childJobId)) { if (rec.timer) clearTimer(rec.timer); st.status = 'failed'; st.error = `input claim-check failed: ${e}`; log('leg input-error', { job: job.parentJobId, leg, child: childJobId, err: st.error }); resolve({ kind: 'terminal' }) }
            return
          }
          // The timer is armed BEFORE the body is built, and building can outlive the deadline
          // (a large judge prompt resolves its claim-check through Redis). If the leg was already
          // retired we must NOT dispatch: the cancel has already been relayed, the gateway rejects
          // it as job-not-active, and the request that arrives afterwards is an orphan that holds a
          // worker slot with nothing left to cancel it.
          if (!pendingLegs.has(childJobId) || job.aborted) {
            log('leg dispatch skipped after retirement', { job: job.parentJobId, leg, child: childJobId, aborted: job.aborted })
            return
          }
          let dr: any
          try { dr = await send(target, body, { type: 'request' }) }
          catch (e) { dr = { content: [{ text: JSON.stringify({ ok: false, error: String(e) }) }] } }
          // The leg can also retire WHILE the send is in flight. The child now exists downstream,
          // so re-cancel it — the earlier cancel (if any) raced ahead of the request and was
          // rejected as job-not-active.
          if (sentOk(dr) && (!pendingLegs.has(childJobId) || job.aborted)) {
            log('leg retired during dispatch, re-cancelling', { job: job.parentJobId, leg, child: childJobId })
            cancelChild(childJobId, target, 'retired_during_dispatch')
            return
          }
          // RE-ARM FROM DISPATCH. The timer above is armed BEFORE the body is built and sent, so
          // claim-check and transport latency was being deducted from the model's window: a 24-hour
          // floor delivered 24 hours minus that latency, and a model that answered inside its
          // configured window could still be cancelled. Registration stays early so a fast terminal
          // can never race past the record; only the DURATION restarts, once the model actually has
          // the work. Bounded by the parent deadline, as every arm is.
          if (sentOk(dr) && pendingLegs.has(childJobId) && !job.aborted) {
            const remainingNow = job.deadlineAt - now()
            const rearmMs = Math.max(1, Math.min(effTimeout, remainingNow))
            if (rec.timer) clearTimer(rec.timer)
            st.deadline_at = now() + rearmMs
            rec.timer = setTimer(() => {
              if (pendingLegs.delete(childJobId)) {
                st.status = 'timed_out'; st.timeout_reason = 'leg_timeout'
                retire(childJobId, job.parentJobId, leg, 'leg_timeout', job.config, target)
                resolve({ kind: 'timeout' })
              }
            }, rearmMs)
            log('leg timer re-armed from dispatch', { job: job.parentJobId, leg, child: childJobId, arm_ms: rearmMs })
          }
          if (!sentOk(dr)) {
            if (pendingLegs.delete(childJobId)) { if (rec.timer) clearTimer(rec.timer); st.status = 'rejected'; st.error = `dispatch rejected: ${sendError(dr)}`; log('leg rejected', { job: job.parentJobId, leg, child: childJobId, err: st.error }); resolve({ kind: 'terminal' }) }
          }
        })()
      })

      if (attemptResult.kind === 'aborted') {
        st.status = 'lost'; st.timeout_reason = attemptResult.reason
        return { leg, usable: false, state: st, attempts: attempt, ...(rec.effectiveModel ? { effectiveModel: rec.effectiveModel } : {}) }
      }
      if (attemptResult.kind === 'terminal') {
        const usable = st.status === 'completed'
        log('leg terminal', { job: job.parentJobId, leg, child: childJobId, status: st.status, attempt })
        return { leg, usable, text: rec.result, state: st, attempts: attempt, ...(rec.effectiveModel ? { effectiveModel: rec.effectiveModel } : {}) }
      }
      // timeout — retry the MISSING leg with a FRESH child id if budget + deadline allow.
      log('leg timeout', { job: job.parentJobId, leg, child: childJobId, attempt })
      const remainingAfter = job.deadlineAt - now()
      if (attempt <= job.config.legMaxRetries && !job.aborted && remainingAfter > 1) {
        st.status = 'retrying'
        log('leg retry', { job: job.parentJobId, leg, from_child: childJobId, next_attempt: attempt + 1 })
        continue
      }
      st.status = 'timed_out'
      return { leg, usable: false, state: st, attempts: attempt, ...(rec.effectiveModel ? { effectiveModel: rec.effectiveModel } : {}) }
    }
  }

  function cleanupJob(job: JobRuntime) {
    // Mark aborted BEFORE cancelling so an in-flight runLeg does not start a retry against a
    // child we are tearing down. job.aborted was initialised false and never set until now.
    job.aborted = true
    for (const [child, rec] of job.legs) {
      if (pendingLegs.delete(child)) { if (rec.timer) clearTimer(rec.timer); retire(child, job.parentJobId, rec.state.leg, 'job_cleanup', job.config, rec.state.target) }
    }
  }

  async function resolveInput(req: any, jobId: string, cfg: FusionConfig): Promise<string> {
    if (req.input_ref && typeof req.input_ref.result_ref === 'string') {
      if (cfg.inputMaxBytes !== undefined && (!Number.isSafeInteger(req.input_ref.len)
        || req.input_ref.len < 0 || req.input_ref.len > cfg.inputMaxBytes)) throw new Error('input_limit_exceeded')
      const r = await getBlob(redis(), { result_ref: req.input_ref.result_ref, sha256: String(req.input_ref.sha256 ?? ''), len: req.input_ref.len })
      if (!r.ok) throw new Error(`input_ref blob ${r.reason}`)
      return r.text
    }
    if (typeof req.input_file === 'string' && req.input_file) {
      log(`JOB ${jobId}: SAME-HOST input_file read '${req.input_file}' (prefer input_ref)`)
      try { return await readInputFile(req.input_file, cfg.inputMaxBytes) }
      catch (e) { if (e instanceof Error && e.message === 'input_limit_exceeded') throw e; throw new Error(`input_file unreadable on this host (${req.input_file}) — from a REMOTE host send the input via claim-check (input_ref), not a local path: ${e}`) }
    }
    return ''
  }

  const completed = (job_id: string, fused: string | null, panel: Record<string, string>, codexModel: string, extra: Record<string, any>): FusionReply =>
    ({ schema: 'fusion.job.completed.v1', job_id, fused, panel, models: ['opus', codexModel], ...extra })

  // Decide the terminal reply from the two panel outcomes. GUARANTEE: returns exactly one
  // completed/failed reply, always before the overall deadline; the judge is dispatched
  // ONLY when both panelists are usable (never spends a second leg-timeout on a degraded panel).
  async function decide(req: any, parentJobId: string, prompt: string, deadlineAt: number, job: JobRuntime, opus: LegOutcome, gpt: LegOutcome): Promise<FusionReply> {
    const codexModel = gpt.effectiveModel ?? DEFAULT_CODEX_PANEL_MODEL
    const leg_states: Record<string, PanelLegState> = { opus: opus.state, [codexModel]: gpt.state }
    const attempts: Record<string, number> = { opus: opus.attempts, [codexModel]: gpt.attempts }
    const deadline_at = new Date(deadlineAt).toISOString()
    const missing_legs: string[] = []
    if (!opus.usable) missing_legs.push('opus')
    if (!gpt.usable) missing_legs.push(codexModel)
    const panel: Record<string, string> = {
      opus: opus.usable ? opus.text! : `(opus: ${opus.state.status}${opus.state.error ? ': ' + opus.state.error : ''})`,
      [codexModel]: gpt.usable ? gpt.text! : `(${codexModel}: ${gpt.state.status}${gpt.state.error ? ': ' + gpt.state.error : ''})`,
    }
    const usableCount = (opus.usable ? 1 : 0) + (gpt.usable ? 1 : 0)

    // 0 usable panel legs → structured failure (bounded, before the deadline).
    if (usableCount === 0) {
      const timedOut = [opus, gpt].some((o) => o.state.status === 'timed_out' || o.state.status === 'lost')
      const error = timedOut ? 'fusion_timeout' : 'no_usable_panel_legs'
      log('failed completion', { job: parentJobId, error, missing_legs })
      return { schema: 'fusion.job.failed.v1', job_id: parentJobId, error, timeout_ms: job.config.jobDeadlineMs, missing_legs, leg_states, attempts, deadline_at }
    }

    // Caller asked for panel-only: return both (usable) panelists, degraded iff a leg is missing.
    if (req.panel_only) {
      const degraded = missing_legs.length > 0
      log('panel_only completion', { job: parentJobId, degraded, missing_legs })
      return completed(parentJobId, null, panel, codexModel, { degraded, ...(degraded ? { degradation_reason: `missing:${missing_legs.join(',')}` } : {}), missing_legs, leg_states, attempts, deadline_at, mode: 'panel_only' })
    }

    // Full mode but only ONE usable panelist → the judge dependency (Opus) may be the
    // missing leg, and a single-panelist judge is degenerate. SKIP the judge; return a
    // deterministic degraded panel-only completion instead of spending another leg-timeout.
    if (usableCount < 2) {
      const reason = missing_legs.includes('opus') ? 'opus_unavailable' : `${codexModel}_unavailable`
      log('degraded panel_only (single usable leg — judge skipped)', { job: parentJobId, missing_legs, reason })
      return completed(parentJobId, null, panel, codexModel, { degraded: true, degradation_reason: reason, missing_legs, leg_states, attempts, deadline_at, mode: 'panel_only' })
    }

    // Both panelists usable → run the Opus judge, bounded by the remaining job deadline.
    if (now() >= deadlineAt) {
      log('deadline reached before judge — panel_only degraded', { job: parentJobId })
      return completed(parentJobId, null, panel, codexModel, { degraded: true, degradation_reason: 'deadline_before_judge', missing_legs: [], leg_states, attempts, deadline_at, mode: 'panel_only' })
    }
    log('judging', { job: parentJobId, via: claudeGw })
    const effJudge = Math.min(job.config.judgeTimeoutMs, job.config.claudeCeilingMs)
    const judge = await runLeg(job, 'judge', claudeGw, effJudge, buildClaudeBody(job.config), judgePrompt(prompt, panel))
    leg_states.judge = judge.state
    attempts.judge = judge.attempts
    if (judge.usable) {
      log('completed (judged)', { job: parentJobId, fused_len: judge.text!.length })
      return completed(parentJobId, judge.text!, panel, codexModel, { degraded: false, missing_legs: [], leg_states, attempts, deadline_at })
    }
    // Judge lost/failed but both panel answers exist → bounded degraded panel-only completion.
    const reason = (judge.state.status === 'timed_out' || judge.state.status === 'lost') ? 'judge_timeout' : `judge_${judge.state.status}`
    log('judge unavailable → panel_only degraded', { job: parentJobId, reason })
    return completed(parentJobId, null, panel, codexModel, { degraded: true, degradation_reason: reason, missing_legs: [], leg_states, attempts, deadline_at, mode: 'panel_only' })
  }

  // Orchestrate one fusion job end-to-end. NEVER throws for orchestration reasons — it
  // always resolves to a single completed/failed reply object.
  async function runFusion(req: any, admittedPolicy?: FusionConfig): Promise<FusionReply> {
    const cfg = admittedPolicy ?? await readConfig()
    const parentJobId = req.job_id || uid('fusion')
    const prompt = String(req.prompt ?? '').trim()
    if (cfg.promptMaxBytes !== undefined && utf8ByteLength(String(req.prompt ?? '')) > cfg.promptMaxBytes)
      return { schema: 'fusion.job.failed.v1', job_id: parentJobId, error: 'prompt_limit_exceeded' }
    if (!prompt) return { schema: 'fusion.job.failed.v1', job_id: parentJobId, error: 'empty prompt' }
    // The overall deadline covers the WHOLE job, INCLUDING input resolution — an accepted
    // request must never strand PRE-dispatch on an unbounded input_ref blob / input_file read.
    const deadlineAt = now() + cfg.jobDeadlineMs
    let inputText = ''
    try {
      const inputBudget = Math.max(1, Math.min(cfg.inputReadTimeoutMs, deadlineAt - now()))
      inputText = await withDeadline(resolveInput(req, parentJobId, cfg), inputBudget, 'input_resolution_timeout')
    } catch (e) {
      const code = (e as any)?.code === 'input_resolution_timeout' ? 'input_resolution_timeout' : (e instanceof Error ? e.message : String(e))
      log('input resolution failed → failed.v1', { job: parentJobId, error: code })
      return { schema: 'fusion.job.failed.v1', job_id: parentJobId, error: code, ...(code === 'input_resolution_timeout' ? { timeout_ms: cfg.inputReadTimeoutMs } : {}) }
    }
    if (cfg.inputMaxBytes !== undefined && utf8ByteLength(inputText) > cfg.inputMaxBytes)
      return { schema: 'fusion.job.failed.v1', job_id: parentJobId, error: 'input_limit_exceeded' }
    const merged = inputText ? `${prompt}\n\n--- INPUT ---\n${inputText}` : prompt
    const job: JobRuntime = { config: cfg, parentJobId, deadlineAt, aborted: false, legs: new Map() }
    jobs.set(parentJobId, job)
    log('panel dispatch', { job: parentJobId, opus_via: claudeGw, gpt_via: codexGw, input_bytes: inputText ? utf8ByteLength(inputText) : 0, deadline_ms: cfg.jobDeadlineMs })
    try {
      const effOpus = Math.min(cfg.panelLegTimeoutMs, cfg.claudeCeilingMs)
      const effGpt = Math.min(cfg.panelLegTimeoutMs, cfg.codexCeilingMs)
      const settled = await Promise.allSettled([
        runLeg(job, 'opus', claudeGw, effOpus, buildClaudeBody(cfg), merged),
        runLeg(job, DEFAULT_CODEX_PANEL_MODEL, codexGw, effGpt, buildCodexBody(cfg), merged),
      ])
      const opus = outcomeFrom(settled[0], job, 'opus', claudeGw)
      const gpt = outcomeFrom(settled[1], job, DEFAULT_CODEX_PANEL_MODEL, codexGw)
      return await decide(req, parentJobId, prompt, deadlineAt, job, opus, gpt)
    } catch (e) {
      // Defensive: decide()/runLeg never throw, but never strand a requester on a surprise.
      log('runFusion unexpected error', { job: parentJobId, err: e instanceof Error ? e.message : String(e) })
      return { schema: 'fusion.job.failed.v1', job_id: parentJobId, error: e instanceof Error ? e.message : String(e) }
    } finally {
      cleanupJob(job)
      jobs.delete(parentJobId)
    }
  }

  // Coerce a settled runLeg result into a LegOutcome (runLeg never rejects; this is defensive).
  function outcomeFrom(s: PromiseSettledResult<LegOutcome>, job: JobRuntime, leg: LegName, target: string): LegOutcome {
    if (s.status === 'fulfilled') return s.value
    const st = mkState(job, leg, target, `${leg}-errored`, 1, job.deadlineAt)
    st.status = 'failed'; st.error = String(s.reason)
    return { leg, usable: false, state: st, attempts: 1 }
  }

  // Record a gateway `accepted` (was ignored): distinguishes "never accepted" from "accepted then lost".
  function recordAccepted(childJobId: string, fromId: string, effectiveModel?: string) {
    const rec = pendingLegs.get(childJobId)
    if (rec && rec.state.target === fromId) {
      rec.state.accepted_at = now()
      if (rec.state.status === 'dispatched') rec.state.status = 'accepted'
      if (effectiveModel) rec.effectiveModel = effectiveModel
      log('leg accepted', { child: childJobId, leg: rec.state.leg })
    }
  }

  // Resolve a leg terminal. A late terminal for a retired/unknown child is RECORDED and
  // ignored — it must never double-complete a parent that already replied.
  async function resolveLegTerminal(childJobId: string, fromId: string, effectiveModel: string | undefined, produce: () => Promise<{ ok: true; text: string } | { ok: false; status: 'failed' | 'rejected'; error: string }>) {
    const rec = pendingLegs.get(childJobId)
    if (!rec) {
      const retired = retiredLegs.get(childJobId)
      if (retired) log('late terminal for retired leg — ignored (no double-complete)', { child: childJobId, parent: retired.parentJobId, leg: retired.leg, reason: retired.reason })
      else log('terminal for unknown child — ignored', { child: childJobId, from: fromId })
      return
    }
    if (rec.state.target !== fromId) { log('terminal from unexpected sender — ignored', { child: childJobId, expected: rec.state.target, got: fromId }); return }
    pendingLegs.delete(childJobId)
    if (rec.timer) clearTimer(rec.timer)
    if (effectiveModel) rec.effectiveModel = effectiveModel
    const out = await produce()
    if (out.ok) { rec.state.status = 'completed'; rec.state.completed_at = now(); rec.result = out.text; rec.state.result_len = out.text.length }
    else { rec.state.status = out.status; rec.state.error = out.error }
    rec.resolve({ kind: 'terminal' })
  }

  // Full request → single bounded terminal reply. Production calls `void handleRequest(...)`;
  // tests can `await` it. Exactly one `sendMsg(from, ...)` per accepted request.
  async function deliverRequest(req: any, from: string, corr: string | undefined, policy: FusionConfig): Promise<boolean> {
    let res: FusionReply
    try { res = await runFusion(req, policy) }
    catch (e) { res = { schema: 'fusion.job.failed.v1', job_id: req?.job_id, error: e instanceof Error ? e.message : String(e) } }
    try {
      const { reply, refs } = await fitFusionReply(res, maxSendBytes(), policy)
      const sres = await send(from, reply, { type: 'reply', corr })
      if (!sentOk(sres)) {
        log('final requester-send REJECTED — sending failed.v1', { job: res.job_id, err: sendError(sres) })
        for (const ref of refs) await delBlob(redis(), ref).catch(() => {})
        return sentOk(await send(from, { schema: 'fusion.job.failed.v1', job_id: res.job_id, error: 'reply_too_large' }, { type: 'reply', corr }).catch(() => undefined))
      } else {
        log('final requester-send OK', { job: res.job_id, schema: res.schema, degraded: res.degraded ?? false, mode: res.mode ?? 'judged' })
        return true
      }
    } catch (e) {
      return sentOk(await send(from, { schema: 'fusion.job.failed.v1', job_id: res?.job_id, error: e instanceof Error ? e.message : String(e) }, { type: 'reply', corr }).catch(() => undefined))
    }
  }

  /** Cover policy reads, model work and terminal delivery as one durable conversation. */
  async function handleRequest(req: any, from: string, corr: string | undefined, authorize = false, onAdmitted?: () => void): Promise<void> {
    // Request body/job ids are caller controlled and need not be unique. Each transport
    // conversation gets a separate reservation so a duplicate cannot settle another job.
    const requestId = crypto.randomUUID()
    activeRequests++
    let delivered = false
    try {
      const admission = await deps.requestLifecycle?.begin(requestId)
      let error = admission && !admission.ok ? admission.reason : undefined
      let policy: FusionConfig | undefined
      if (!error) {
        try { policy = await readConfig() } catch { error = 'fusion-policy-unavailable' }
      }
      if (!error && authorize) {
        try {
          const allowlist = deps.readIngressRequesterAllowlist ? await deps.readIngressRequesterAllowlist()
            : deps.ingressRequesters ? await deps.ingressRequesters() : policy!.ingressRequesterAllowlist
          if (!allowlist.includes(from)) error = 'requester-not-allowlisted'
        } catch { error = 'ingress-policy-unavailable' }
      }
      if (error) {
        log('request denied', { from, job: req.job_id, reason: error })
        delivered = sentOk(await send(from, { schema: 'fusion.job.failed.v1', job_id: req.job_id, error }, { type: 'reply', corr }).catch(() => undefined))
      } else {
        log('request accepted', { from, job: req.job_id })
        onAdmitted?.()
        delivered = await deliverRequest(req, from, corr, policy!)
      }
    } catch (error) {
      log('request control failed', { from, job: req.job_id, error: String(error) })
    } finally {
      try { await deps.requestLifecycle?.finish(requestId, delivered) }
      catch (error) { delivered = false; log('request lifecycle settlement failed', { from, error: String(error) }) }
      if (!delivered) undeliveredRequests++
      activeRequests--
    }
  }

  // The A2AChannel inbound handler: leg replies (accepted/terminal) + inbound fusion requests.
  async function onInbound(content: string, attrs: any): Promise<void> {
    if (attrs?.feed !== 'a2a' || attrs?.kind !== 'direct') return
    let m: any = null; try { m = JSON.parse(content) } catch {}

    // Record accepted (previously ignored).
    if (m && attrs.from === codexGw && m.schema === 'codex.job.accepted.v1') { recordAccepted(m.job_id, codexGw, codexEffectiveModelFromReply(m)); return }
    if (m && m.schema === 'claude.job.accepted.v1') { recordAccepted(m.job_id, claudeGw); return }

    // Codex panel leg terminals. Use gateway policy metadata when present so the
    // response reports the model that actually ran rather than a stale static label.
    if (m && attrs.from === codexGw && (m.schema === 'codex.job.completed.v1' || m.schema === 'codex.job.failed.v1' || m.schema === 'codex.job.rejected.v1')) {
      await resolveLegTerminal(m.job_id, attrs.from, codexEffectiveModelFromReply(m), async () => {
        if (m.schema === 'codex.job.completed.v1') return { ok: true as const, text: await resolveRef(redis(), m, (r) => log(`${DEFAULT_CODEX_PANEL_MODEL} blob ${r}`)) }
        if (m.schema === 'codex.job.failed.v1') return { ok: false as const, status: 'failed', error: m.error ? String(m.error) : `${DEFAULT_CODEX_PANEL_MODEL} failed` }
        return { ok: false as const, status: 'rejected', error: m.reason ? String(m.reason) : `${DEFAULT_CODEX_PANEL_MODEL} rejected` }
      })
      return
    }
    // Opus / judge (claude-gw) leg terminals.
    if (m && attrs.from === claudeGw && (m.schema === 'claude.job.completed.v1' || m.schema === 'claude.job.failed.v1')) {
      await resolveLegTerminal(m.job_id, attrs.from, undefined, async () => {
        if (m.schema === 'claude.job.completed.v1') return { ok: true as const, text: await resolveRef(redis(), m, (r) => log(`opus blob ${r}`)) }
        return { ok: false as const, status: 'failed', error: m.error ? String(m.error) : 'opus failed' }
      })
      return
    }

    // Inbound fusion requests. A2AChannel constructs feed=a2a attributes only after the
    // direct envelope's signature, route, TTL, and sender identity have passed its fail-closed
    // inbound pipeline. Authorize that verified transport principal here, before resolving
    // caller-controlled input or dispatching EITHER privileged downstream leg. Never accept a
    // requester claim from the body: only attrs.from is cryptographically bound upstream.
    if (attrs.type !== 'request') return
    const from = attrs.from, corr = attrs.id
    const req = (m && m.schema === 'fusion.job.request.v1') ? m : { prompt: content }
    if (typeof from !== 'string') return
    // Wait for the live admission decision (and any refusal delivery), but let
    // accepted model work run detached so this handler can still consume leg replies.
    let admitted!: () => void
    const admission = new Promise<void>(resolve => { admitted = resolve })
    await Promise.race([handleRequest(req, from, corr, true, admitted), admission])
  }

  return {
    onInbound,
    handleRequest,
    runFusion,
    isTransportIdle: () => activeRequests === 0 && undeliveredRequests === 0,
    // exposed for tests / observability
    _pendingLegCount: () => pendingLegs.size,
    _retiredLegCount: () => retiredLegs.size,
    _fitFusionReply: fitFusionReply,
  }
}

export type FusionOrchestrator = ReturnType<typeof createFusionOrchestrator>
type BuildBody = (childJobId: string, promptText: string) => Promise<unknown>
