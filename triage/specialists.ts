// triage/specialists.ts — the three triage specialists (spec §2 rows 3,5,6).
//
//   gate-board / position-exposure : read their own read-only source-of-truth and
//       return a bounded `triage.slice.reply.v1` (a `SliceProducer` injects the
//       real DB/API/Redis read; the default is a conservative degraded reply).
//   pitcher-analysis : delegates LLM synthesis to the LIVE `codex-gateway` over
//       A2A. It JOINs `topic:<stream_topic>` BEFORE sending a `codex.job.request.v1`,
//       streams `codex.job.delta.v1` into curated `triage.slice.delta.v1` partials,
//       and converts the durable terminal reply into the bounded slice reply. It
//       does NOT shell out to `codex exec` — Codex is only ever reached through the
//       gateway. Generated text that names an execution subject/tool is redacted.
import type { Bus, Inbound } from './bus.ts'
import {
  validateSliceRequest, buildSliceReply, buildSliceDelta, buildCodexJobRequest,
  parseCodexReply, parseCodexDelta, codexDeltaText, codexFinalText,
  mentionsExecution, EXECUTION_MARKERS, isToken, safeParse,
  type SliceRequest, type SliceReply, type Slice, type Finding, type Recommendation,
  type SliceSource, type CodexMeta,
} from './schemas.ts'
import type { RedisClient } from 'bun'
import { createResilientRedis } from '../src/transport/redis_client.ts'
import { getBlob } from '../src/transport/output_transport.ts'

export const DEFAULT_CODEX_GATEWAY = 'codex-gw'

// Lazy Redis for resolving claim-checked codex output (large gateway replies ride a
// blob+ref instead of a fat durable message). Connects only when a ref actually arrives.
let _specRedis: RedisClient | null = null
const specRedis = (): RedisClient => (_specRedis ??= createResilientRedis(process.env.REDIS_URL ?? 'redis://127.0.0.1:6379', { label: 'triage-specialists' }))

// ── data-reading specialists (gate-board, position-exposure) ──────────────────
// A SliceProducer turns a validated request into the slice content. Production
// wires a read-only DB/API/Redis reader; the eval injects deterministic fixtures.
export type SliceContent = {
  status: SliceReply['status']
  summary: string
  findings: Finding[]
  recommendation: Recommendation
  sources: SliceSource[]
}
export type SliceProducer = (req: SliceRequest) => Promise<SliceContent> | SliceContent

const degradedContent = (slice: Slice): SliceContent => ({
  status: 'unavailable',
  summary: `${slice} source-of-truth unavailable; no reader configured.`,
  findings: [],
  recommendation: { stance: 'insufficient_context', reason: 'no source reader available', confidence: 'unknown' },
  sources: [],
})

export class DataSpecialist {
  constructor(
    public readonly slice: Slice,
    private bus: Bus,
    private produce: SliceProducer = () => degradedContent(slice),
  ) {}

  async handle(content: string, attrs: Inbound): Promise<void> {
    if (attrs.feed !== 'a2a' || attrs.kind !== 'direct' || attrs.type !== 'request') return
    const body = safeParse(content)
    if (!body || body.schema !== 'triage.slice.request.v1' || body.slice !== this.slice) return
    const v = validateSliceRequest(body)
    if (!v.ok || !attrs.from || !attrs.id) return
    const req = v.value
    let c: SliceContent
    try { c = await this.produce(req) } catch (e) {
      c = { status: 'error', summary: `${this.slice} reader error: ${e instanceof Error ? e.message : String(e)}`, findings: [], recommendation: { stance: 'manual_review', reason: 'reader error', confidence: 'unknown' }, sources: [] }
    }
    const reply = buildSliceReply({ triageId: req.triage_id, slice: this.slice, ...c })
    await this.bus.send(attrs.from, reply, { type: 'reply', corr: attrs.id })
  }
}

// ── pitcher-analysis (codex via codex-gateway) ────────────────────────────────
export type PitcherOpts = {
  codexGateway?: string
  coordinatorReplyTo?: string   // unused override; reply goes to the requesting coordinator (attrs.from)
  operatorRelay?: string        // where curated partials are mirrored, in addition to the coordinator
  deadlineMs?: number
  budgetMaxPrimaryPct?: number
}

type JobCtx = {
  triageId: string
  slice: Slice
  sliceReqId: string            // the triage.slice.request envelope id (corr for the slice reply)
  coordinatorId: string         // who to reply to (attrs.from of the slice request)
  jobId: string
  streamTopic: string
  threadKey?: string
  deltaSeq: number              // curated triage.slice.delta seq (1-based)
  accumulated: string
  admitted: boolean
  terminal: boolean
  threadId?: string
  timer?: ReturnType<typeof setTimeout>
}

// Strip any execution subject/tool mention from generated text (spec §5: such
// text is advisory only and is redacted before it can reach the operator).
function redactExecution(text: string): string {
  let out = text
  for (const m of EXECUTION_MARKERS) out = out.split(m).join('[redacted]')
  return out
}

// Derive a token-safe thread_key for warm-context reuse from a (possibly
// free-form) morning-brief thread id, or from the game.
function deriveThreadKey(req: SliceRequest): string | undefined {
  const mb = req.context_refs?.morning_brief_thread_id
  if (mb) {
    const t = mb.toLowerCase().replace(/[^a-z0-9-]/g, '-').replace(/-+/g, '-').replace(/^-|-$/g, '').slice(0, 64)
    if (isToken(t)) return t
  }
  return undefined // no warm context → gateway will thread/start
}

export class PitcherAnalysis {
  readonly slice: Slice = 'pitcher_analysis'
  private byReqId = new Map<string, JobCtx>()  // codex request envelope id -> ctx (admission/terminal corr)
  private byJobId = new Map<string, JobCtx>()  // codex job_id -> ctx (topic delta routing)
  constructor(private bus: Bus, private opts: PitcherOpts = {}) {}

  private get gateway(): string { return this.opts.codexGateway ?? DEFAULT_CODEX_GATEWAY }
  private get deadlineMs(): number { return this.opts.deadlineMs ?? 8000 }

  async handle(content: string, attrs: Inbound): Promise<void> {
    if (attrs.feed !== 'a2a') return
    const body = safeParse(content)
    if (!body) return

    // 1) live codex token stream on the joined topic
    if (attrs.kind === 'topic') {
      const d = parseCodexDelta(body)
      if (d && this.byJobId.has(d.job_id)) return this.onCodexDelta(this.byJobId.get(d.job_id)!, d)
      return
    }
    // 2) durable codex admission / terminal reply (corr = our request id)
    if (attrs.type === 'reply' && attrs.corr && this.byReqId.has(attrs.corr)) {
      const rep = parseCodexReply(body)
      if (rep) return this.onCodexReply(this.byReqId.get(attrs.corr)!, rep)
      return
    }
    // 3) a fresh slice request from the coordinator → start a codex job
    if (attrs.type === 'request' && body.schema === 'triage.slice.request.v1' && body.slice === this.slice) {
      const v = validateSliceRequest(body)
      if (v.ok && attrs.from && attrs.id) await this.startJob(v.value, attrs.from, attrs.id)
    }
  }

  private async startJob(req: SliceRequest, coordinatorId: string, sliceReqId: string): Promise<void> {
    const jobId = `cj-pa-${req.triage_id}`
    const streamTopic = `codex-job-${req.triage_id}`
    if (!isToken(jobId) || !isToken(streamTopic)) return // triage_id too long to derive subjects
    const threadKey = deriveThreadKey(req)
    const ctx: JobCtx = {
      triageId: req.triage_id, slice: this.slice, sliceReqId, coordinatorId,
      jobId, streamTopic, threadKey, deltaSeq: 0, accumulated: '', admitted: false, terminal: false,
    }
    this.byReqId.set(sliceReqId, ctx) // placeholder; re-keyed to codex req id after send

    // JOIN the delta topic BEFORE submitting so no streamed token is lost (§3).
    await this.bus.joinTopic(streamTopic)

    const jobReq = buildCodexJobRequest({
      jobId, triageId: req.triage_id, gamePk: req.game_pk, streamTopic, threadKey,
      maxPrimaryUsedPercent: this.opts.budgetMaxPrimaryPct,
      text: this.prompt(req),
    })
    const sent = await this.bus.send(this.gateway, jobReq, { type: 'request', thread: `codex:${req.triage_id}` })
    this.byReqId.delete(sliceReqId)
    if (!sent.ok || !sent.id) {
      // gateway unreachable → degraded slice reply immediately
      await this.replyDegraded(ctx, 'unavailable', 'codex-gateway unreachable', { used: false, gateway_status: 'failed' })
      return
    }
    this.byReqId.set(sent.id, ctx)
    this.byJobId.set(jobId, ctx)
    ctx.timer = setTimeout(() => { void this.onDeadline(ctx) }, this.deadlineMs)
  }

  private prompt(req: SliceRequest): string {
    const m = req.alert?.market ?? {}
    const side = req.side ?? m.side ?? ''
    const line = req.line ?? m.line ?? ''
    return [
      `Read-only pitcher/BvP/live-matchup analysis for MLB game_pk ${req.game_pk}.`,
      side || line ? `Market: ${side} ${line}`.trim() : '',
      'Produce a bounded advisory slice: starting pitcher form, pitch-count trajectory,',
      'batter-vs-pitcher color, and live matchup state. Advisory only — do NOT trade,',
      'place orders, or move funds. Recommend a stance (watch/skip/manual_review/no_action).',
    ].filter(Boolean).join('\n')
  }

  private async onCodexDelta(ctx: JobCtx, d: ReturnType<typeof parseCodexDelta> & {}): Promise<void> {
    if (ctx.terminal) return
    const raw = codexDeltaText(d!)
    if (!raw) return
    ctx.accumulated += raw
    ctx.deltaSeq += 1
    const text = redactExecution(raw)
    const delta = buildSliceDelta({ triageId: ctx.triageId, slice: this.slice, seq: ctx.deltaSeq, text, sourceMsgId: d!.job_id })
    // Curated partial to BOTH the coordinator and the operator relay (§3).
    await this.bus.send(ctx.coordinatorId, delta)
    if (this.opts.operatorRelay) await this.bus.send(this.opts.operatorRelay, delta)
  }

  private async onCodexReply(ctx: JobCtx, rep: NonNullable<ReturnType<typeof parseCodexReply>>): Promise<void> {
    if (rep.schema === 'codex.job.accepted.v1') { ctx.admitted = true; return }
    if (rep.schema === 'codex.job.rejected.v1') {
      const reason = rep.reason === 'budget-shed' ? 'budget-shed' : 'rejected'
      await this.replyDegraded(ctx, 'unavailable', `codex gateway rejected: ${reason}`, { used: true, gateway_status: rep.reason === 'budget-shed' ? 'budget-shed' : 'rejected', job_id: ctx.jobId })
      return
    }
    if (rep.schema === 'codex.job.completed.v1') {
      // Large gateway output is claim-checked (blob+ref); resolve it LOSSLESSLY rather
      // than reasoning over the marked preview or the lossy accumulated deltas.
      let full: string
      const ref = (rep as any).result_ref
      if (ref) {
        const b = await getBlob(specRedis(), { result_ref: ref, sha256: (rep as any).sha256, len: (rep as any).len })
        full = b.ok ? b.text : (codexFinalText(rep) || ctx.accumulated)
      } else {
        full = codexFinalText(rep) || ctx.accumulated
      }
      const text = redactExecution(full)
      const partial = rep.status === 'partial'
      await this.replyFinal(ctx, partial ? 'partial' : 'ok', text, {
        used: true, gateway_status: partial ? 'partial' : 'completed', job_id: ctx.jobId, thread_id: rep.thread_id, thread_key: ctx.threadKey,
      })
      return
    }
    if (rep.schema === 'codex.job.failed.v1') {
      const text = redactExecution(rep.partial_text ? String(rep.partial_text) : ctx.accumulated)
      const status: SliceReply['status'] = text ? 'partial' : 'error'
      await this.replyFinal(ctx, status, text || `codex failed: ${rep.reason ?? 'error'}`, {
        used: true, gateway_status: rep.reason === 'overloaded' ? 'overloaded' : 'failed', job_id: ctx.jobId, thread_id: rep.thread_id, thread_key: ctx.threadKey,
      })
      return
    }
  }

  private async onDeadline(ctx: JobCtx): Promise<void> {
    if (ctx.terminal) return
    const text = redactExecution(ctx.accumulated)
    await this.replyFinal(ctx, text ? 'partial' : 'unavailable', text || 'codex slice timed out before terminal reply', {
      used: true, gateway_status: ctx.admitted ? 'partial' : 'failed', job_id: ctx.jobId, thread_key: ctx.threadKey,
    })
  }

  private buildReply(ctx: JobCtx, status: SliceReply['status'], text: string, codex: CodexMeta): SliceReply {
    const hasText = !!text.trim()
    // Conservative stance: streamed/partial or empty context never yields a
    // high-confidence "watch"; a clean completed synthesis recommends manual review.
    const stance: Recommendation['stance'] = hasText ? 'manual_review' : 'insufficient_context'
    const summary = (hasText ? text : 'No pitcher synthesis produced.').slice(0, 1200)
    const findings: Finding[] = hasText
      ? [{ label: 'codex_pitcher_synthesis', value: text.slice(0, 4000), confidence: status === 'ok' ? 'medium' : 'low', source: 'codex' }]
      : []
    return buildSliceReply({
      triageId: ctx.triageId, slice: this.slice, status, summary, findings,
      recommendation: { stance, reason: hasText ? 'codex pitcher synthesis available; human review advised before any action' : 'codex produced no usable pitcher context', confidence: status === 'ok' ? 'medium' : 'low' },
      sources: [{ name: 'codex-gateway', kind: 'codex', ok: status === 'ok' || status === 'partial' }],
      codex,
    })
  }

  private async replyFinal(ctx: JobCtx, status: SliceReply['status'], text: string, codex: CodexMeta): Promise<void> {
    if (ctx.terminal) return
    ctx.terminal = true
    if (ctx.timer) clearTimeout(ctx.timer)
    const reply = this.buildReply(ctx, status, text, codex)
    await this.bus.send(ctx.coordinatorId, reply, { type: 'reply', corr: ctx.sliceReqId })
    this.cleanup(ctx)
  }

  private async replyDegraded(ctx: JobCtx, status: SliceReply['status'], reason: string, codex: CodexMeta): Promise<void> {
    if (ctx.terminal) return
    ctx.terminal = true
    if (ctx.timer) clearTimeout(ctx.timer)
    const reply = buildSliceReply({
      triageId: ctx.triageId, slice: this.slice, status,
      summary: reason, findings: [],
      recommendation: { stance: 'insufficient_context', reason, confidence: 'unknown' },
      sources: [{ name: 'codex-gateway', kind: 'codex', ok: false }],
      codex,
    })
    await this.bus.send(ctx.coordinatorId, reply, { type: 'reply', corr: ctx.sliceReqId })
    this.cleanup(ctx)
  }

  private cleanup(ctx: JobCtx): void {
    this.byJobId.delete(ctx.jobId)
    for (const [k, v] of this.byReqId) if (v === ctx) this.byReqId.delete(k)
  }
}
