#!/usr/bin/env bun
// claude-gateway — the CANONICAL full-duplex Claude (Opus) agent on the A2A bus.
//
// The Claude analog of `codex_gateway.ts`: a persistent inference peer that owns a
// long-lived Claude CLI session and bridges the A2A `*.job.*` contract. NO Anthropic
// API key — it drives the logged-in `claude` CLI (OAuth subscription) exactly as the
// launched agents do; NO one-shot `claude -p` per request.
//
// Implements the EXACT mirror of codex_gateway's contract (code = spec):
//   inbound  direct request: claude.job.request.v1 { job_id, input[], stream_topic?, thread_key?, sandbox? }
//   reply    direct:         claude.job.accepted.v1, then claude.job.completed.v1 | claude.job.failed.v1
//   stream   topic:<stream_topic>: claude.job.delta.v1 { job_id, seq, text }   (non-durable; requester JOINs first)
// Back-compat: a plain-text request body (no schema) is treated as a one-shot prompt and answered with plain text.
//
// ── persistence model (investigated empirically, cc 2.1.177) ───────────────────
// `claude -p --input-format stream-json --output-format stream-json --verbose` is a
// LONG-LIVED multi-turn process: write one user-message JSON per turn to stdin, read
// `assistant`/`result` events from stdout, the process stays warm and RETAINS context
// across turns (verified). This is the analog of `codex app-server`. Three measured
// constraints shape the design: (1) a single process == a single conversation —
// per-message session_id is ignored; (2) `/clear` is unreliable in -p mode; (3) NO
// `system/init` is emitted until the FIRST user message, so warming can't wait on it.
// → thread ISOLATION (codex's thread/start per no-thread-key job) is provided by
// SEPARATE warm processes from a pool, not by multiplexing one process. thread_key →
// a sticky warm session (true multi-turn reuse); no thread_key → a fresh warm session
// leased from a pre-warmed pool and retired after the job (no cross-job leakage; no
// cold-start on the request path). Warming = spawn + a brief liveness window (catches
// an immediate exit) since init can't be awaited. The faithful mirror given the CLI.
//
// Turns run in the BACKGROUND of onInbound (ack-fast): the request is accepted, then
// the turn + reply are dispatched off the inbox consume loop. This (a) lets the warm
// pool actually serve concurrent jobs, and (b) keeps an 8h turn from holding the
// consume loop or piling up ack_wait redeliveries. Duplicate requests are deduped by
// the channel's id LRU, so ack-fast loses no job-once semantics.
//
// PLATFORM ACCESS: this peer is a worker with real Claude CLI tools and repo-root
// access by default (cwd /app plus --add-dir /app). `--strict-mcp-config` blocks
// project MCP/settings bleed; it is not a substitute for filesystem/tool access.
// Capital/fire authority is never exposed on the bus. Empty toolsets and /tmp cwd
// are forbidden regressions.
// Env from the agent's *.a2a.env (A2A_AGENT_ID, keys, NATS/REDIS, SUBS_KEY).
import { A2AChannel } from './src/transport/a2a-channel.ts'
import type { RedisClient } from 'bun'
import { createResilientRedis } from './src/transport/redis_client.ts'
import { planReply, fitTruncate, putBlob, delBlob, truncateToBytes, utf8ByteLength, sentOk, sendError, resolveJobInput, INPUT_BLOB_FAILURE, type WrapFn, type BlobRef } from './src/transport/output_transport.ts'
import { canSendTooLargeFallback, deliverCriticalReply, ON_PATH_REPLY_RETRY, TERMINAL_REPLY_RETRY, terminalReplyWindowMs } from './src/transport/critical_reply_delivery.ts'
import { workerTerminalOutcomeForStatus, type WorkerJobPhase } from './src/workers/worker_lifecycle.ts'

import { claudeWorkerSettingsSchema, type ClaudeWorkerSettings } from './src/workers/worker_runtime_config.ts'

const publicPeer = import.meta.main
  ? await (await import('./src/runtime/public_peer_runtime.ts')).openPublicPeerRuntime('claude', process.env.RUNTIME_CONFIG_BOOTSTRAP_FILE, process.env.A2A_AGENT_ID)
  : undefined
const publicWorkerSettings = publicPeer ? claudeWorkerSettingsSchema.parse(publicPeer.workerSettings) : undefined
const AGENT_ID = publicPeer?.principalId ?? process.env.A2A_AGENT_ID ?? 'claude-gw'
const POOL = publicWorkerSettings?.pool ?? Math.max(1, Number(process.env.CLAUDE_GW_POOL ?? process.env.CLAUDE_GW_CONCURRENCY ?? 2)) // warm idle sessions kept ready for no-thread-key jobs (CLAUDE_GW_CONCURRENCY = provisioned alias)
// A no-thread-key session is retired (killed) once it has served this many turns —
// default 1 ⇒ strict per-job isolation. Raise to enable warm multi-turn reuse of
// pooled sessions (trades isolation for fewer respawns). thread_key sessions are
// sticky and exempt (recycled only at THREAD_MAX_TURNS to bound runaway context).
const SESSION_MAX_TURNS = publicWorkerSettings?.sessionMaxTurns ?? Math.max(1, Number(process.env.CLAUDE_GW_SESSION_MAX_TURNS ?? 1))
const THREAD_MAX_TURNS = publicWorkerSettings?.threadMaxTurns ?? Math.max(1, Number(process.env.CLAUDE_GW_THREAD_MAX_TURNS ?? 200))
const MAX_ACTIVE = publicWorkerSettings?.maxActive ?? Math.max(1, Number(process.env.CLAUDE_GW_MAX_ACTIVE ?? Math.max(POOL + 2, 4))) // cap concurrent in-flight turns → bounds live `claude` processes under burst
const MAX_THREADS = publicWorkerSettings?.maxThreads ?? Math.max(1, Number(process.env.CLAUDE_GW_MAX_THREADS ?? 64)) // bound the sticky thread_key map (evict + kill the oldest)
const SPAWN_LIVENESS_MS = publicWorkerSettings?.spawnLivenessMs ?? Number(process.env.CLAUDE_GW_SPAWN_LIVENESS_MS ?? 3_000) // claude emits no init until the first turn; this brief window only catches an immediate exit (bad flags/auth/login)
// Generous turn cap: the GATEWAY ceiling so a long ML/deep-analysis turn is never
// prematurely killed (8h). Per-job/client timeouts stay overridable DOWNWARD.
const TURN_TIMEOUT_MS = publicWorkerSettings?.turnTimeoutMs ?? Number(process.env.CLAUDE_GW_TURN_TIMEOUT_MS ?? 28_800_000)
// Output transport (RCA Issue 1): the completed reply is byte-sized to THIS agent's
// A2A send cap (a2a.getMaxSendBytes()). Large output is delivered LOSSLESSLY by
// claim-check (TTL'd Redis blob + ref + marked preview) or, if Redis is down, by
// explicit byte-truncation — never a silent char-slice. (Reuses output_transport.ts.)
const log = (...a: any[]) => console.error(`[claude-gw ${AGENT_ID}]`, ...a)
let jobseq = 0
const jid = () => `clj-${AGENT_ID}-${(jobseq++).toString(36)}-${(Date.now() % 1e7).toString(36)}`
const CLAUDE_JOB_CANCEL_SCHEMA = 'claude.job.cancel.v1'
const CLAUDE_JOB_CANCELLED_SCHEMA = 'claude.job.cancelled.v1'

type ClaudeGatewayEnv = Record<string, string | undefined>
export type ClaudeSpawnConfig = { args: string[]; cwd: string }

const envDefault = (env: ClaudeGatewayEnv, key: string, fallback: string) => {
  const v = env[key]?.trim()
  return v ? v : fallback
}

export function buildClaudeArgs(env: ClaudeGatewayEnv = process.env): ClaudeSpawnConfig {
  const requestedCwd = envDefault(env, 'CLAUDE_GW_CWD', '/app')
  const cwd = requestedCwd === '/tmp' ? '/app' : requestedCwd
  return {
    cwd,
    args: [
      'claude', '-p',
      '--input-format', 'stream-json',
      '--output-format', 'stream-json',
      '--verbose',                       // required for stream-json output under -p
      '--model', envDefault(env, 'CLAUDE_GW_MODEL', 'opus'),
      '--effort', envDefault(env, 'CLAUDE_GW_EFFORT', 'high'), // low|medium|high|xhigh|max — high is the shared-endpoint default, env-overridable up
      '--tools', envDefault(env, 'CLAUDE_GW_TOOLS', 'default'),
      '--add-dir', envDefault(env, 'CLAUDE_GW_ADD_DIR', '/app'),
      '--strict-mcp-config',             // block settings/MCP bleed while keeping built-in worker tools
      '--dangerously-skip-permissions',  // never block on a prompt in detached gateway service mode
    ],
  }
}

/**
 * Managed dev Claude workers share the same non-downgradable execution floor as
 * Codex workers. Keep unmanaged/local gateways backwards compatible: only an
 * explicit managed contract (`ALLOYIUM_CONTRACT_REQUIRED=1`) activates this
 * startup gate. The gate has no GPU rule: gateways do not use a GPU (operator
 * decisions 2026-11-18 and 2026-11-21).
 */
export function managedClaudeGatewayContractIssue(env: ClaudeGatewayEnv = process.env): string | undefined {
  if (env.ALLOYIUM_CONTRACT_REQUIRED?.trim() !== '1') return undefined
  if (env.ALLOYIUM_WORKER_POLICY_ID?.trim() !== 'sample-gpu-v1') return 'worker_policy_id_must_be_dev_yolo_gpu_v1'
  if (env.CLAUDE_GW_ALLOW_WRITE?.trim() !== '1') return 'allow_write_must_be_1'
  if (env.CLAUDE_GW_SANDBOX?.trim().toLowerCase() !== 'danger-full-access') return 'sandbox_must_be_danger_full_access'
  if (env.CLAUDE_GW_WORKSPACE_WRITE_SANDBOX?.trim().toLowerCase() !== 'danger-full-access') {
    return 'workspace_write_sandbox_must_be_danger_full_access'
  }
  if (env.CLAUDE_GW_APPROVAL_POLICY?.trim().toLowerCase() !== 'never') return 'approval_policy_must_be_never'
  return undefined
}

// Lazy Redis for claim-check blobs; opened on first large reply, reused after.
let _redis: RedisClient | null = null
const getRedis = (): RedisClient => (_redis ??= createResilientRedis(process.env.REDIS_URL ?? 'redis://127.0.0.1:6379', { label: 'claude-gateway' }))

// Child env: inherit ours but STRIP any API-key auth so the `claude` child uses ONLY
// the logged-in OAuth subscription (spec: NO Anthropic API key — never bill the API).
const CHILD_ENV: Record<string, string> = (() => {
  const e: Record<string, string> = {}
  for (const [k, v] of Object.entries(process.env)) if (typeof v === 'string') e[k] = v
  delete e.ANTHROPIC_API_KEY; delete e.ANTHROPIC_AUTH_TOKEN; delete e.ANTHROPIC_BASE_URL
  return e
})()

export type ParsedClaudeStreamEvent =
  | { kind: 'init'; sessionId?: string }
  | { kind: 'rate_limit'; usedPct: number }
  | { kind: 'assistant'; text: string }
  | { kind: 'result'; text: string; status: string; isError: boolean }
  | { kind: 'error'; message: string }
  | { kind: 'other' }

export function parseStreamEvent(m: unknown): ParsedClaudeStreamEvent {
  if (!m || typeof m !== 'object') return { kind: 'other' }
  const ev = m as any
  const t = ev.type
  if (t === 'system' && ev.subtype === 'init') {
    return { kind: 'init', sessionId: typeof ev.session_id === 'string' ? ev.session_id : undefined }
  }
  if (t === 'rate_limit_event') {
    const u = ev.rate_limit_info?.utilization
    return typeof u === 'number' ? { kind: 'rate_limit', usedPct: Math.round(u * 100) } : { kind: 'other' }
  }
  if (t === 'assistant') {
    let text = ''
    const content = ev.message?.content
    if (Array.isArray(content)) {
      for (const c of content) if (c?.type === 'text' && typeof c.text === 'string') text += c.text
    }
    return { kind: 'assistant', text }
  }
  if (t === 'result') {
    const isError = ev.is_error === true
    return {
      kind: 'result',
      text: typeof ev.result === 'string' ? ev.result : '',
      status: typeof ev.subtype === 'string' ? ev.subtype : (isError ? 'unknown' : 'success'),
      isError,
    }
  }
  if (t === 'error') {
    const message = typeof ev.message === 'string' ? ev.message : (typeof ev.error === 'string' ? ev.error : 'error')
    return { kind: 'error', message }
  }
  return { kind: 'other' }
}

// ── persistent Claude CLI session (one process == one conversation) ────────────
// Mirrors CodexAppServer's read-loop/turn machinery, adapted to the Claude CLI's
// newline-delimited stream-json protocol. Turns are SERIALIZED (one in flight per
// process) via a promise queue, matching the CLI's serial turn handling.
class ClaudeSession {
  private spawnConfig = this.settings ? buildClaudeArgs({
    CLAUDE_GW_MODEL: this.settings.model, CLAUDE_GW_EFFORT: this.settings.effort,
    CLAUDE_GW_CWD: this.cwd, CLAUDE_GW_ADD_DIR: this.cwd,
  }) : buildClaudeArgs()
  private proc = Bun.spawn(
    [...this.spawnConfig.args, ...(this.resumeId ? ['--resume', this.resumeId] : [])],
    { stdin: 'pipe', stdout: 'pipe', stderr: 'pipe', cwd: this.spawnConfig.cwd, env: CHILD_ENV },
  )
  sessionId = ''
  turns = 0
  dead = false
  usedPct: number | null = null // latest rate-limit utilization (×100), best-effort budget signal
  private inflight: { resolve: (v: { text: string; status: string }) => void; text: string; onDelta?: (s: string) => void } | null = null
  private q: Promise<unknown> = Promise.resolve() // serialize turns
  constructor(readonly settings?: ClaudeWorkerSettings, private cwd?: string, private resumeId?: string) {
    // A model/effort revision resumes the idle conversation without killing a turn.
    // --resume is the Claude CLI's conversation continuity protocol.
    void this.readLoop(); void this.drainStderr()
  }

  private write(o: any) { this.proc.stdin.write(JSON.stringify(o) + '\n'); this.proc.stdin.flush() }

  private async readLoop() {
    const dec = new TextDecoder(); let buf = ''
    try {
      for await (const chunk of this.proc.stdout) {
        buf += dec.decode(chunk); let nl: number
        while ((nl = buf.indexOf('\n')) >= 0) {
          const line = buf.slice(0, nl).trim(); buf = buf.slice(nl + 1)
          if (!line) continue
          let m: any; try { m = JSON.parse(line) } catch { continue }
          this.onEvent(m)
        }
      }
    } catch { /* stdout closed */ }
    // process ended: fail any in-flight turn and mark dead so the pool drops us.
    this.dead = true
    if (this.inflight) { const f = this.inflight; this.inflight = null; f.resolve({ text: f.text.trim(), status: 'process_exited' }) }
  }

  // Drain stderr so a verbose long-lived child never blocks on a full stderr pipe;
  // log a bounded slice for diagnosability.
  private async drainStderr() {
    const dec = new TextDecoder()
    try { for await (const chunk of this.proc.stderr) { const s = dec.decode(chunk).trim(); if (s) log(`[child ${this.sessionId.slice(0, 8) || '?'}] ${s.slice(0, 500)}`) } }
    catch { /* stderr closed */ }
  }

  private onEvent(m: any) {
    const ev = parseStreamEvent(m)
    if (ev.kind === 'init') { if (ev.sessionId) this.sessionId = ev.sessionId; return }
    if (ev.kind === 'rate_limit') { this.usedPct = ev.usedPct; return }
    if (!this.inflight) return
    if (ev.kind === 'assistant') {
      if (ev.text) { this.inflight.text += ev.text; this.inflight.onDelta?.(ev.text) }
      return
    }
    if (ev.kind === 'result') {
      const f = this.inflight; this.inflight = null
      const status = ev.isError ? `error:${ev.status || 'unknown'}` : (ev.status || 'success')
      const text = (ev.text.length ? ev.text : f.text).trim()
      f.resolve({ text, status })
    }
  }

  // One turn: write the user message, await the matching `result` (or the turn cap).
  // Serialized behind `q` so concurrent callers on a sticky thread queue cleanly.
  runTurn(prompt: string, onDelta?: (s: string) => void, timeoutMs = TURN_TIMEOUT_MS): Promise<{ text: string; status: string }> {
    const run = async (): Promise<{ text: string; status: string }> => {
      if (this.dead) return { text: '', status: 'process_exited' }
      const done = new Promise<{ text: string; status: string }>((resolve) => { this.inflight = { resolve, text: '', onDelta } })
      this.turns++
      this.write({ type: 'user', message: { role: 'user', content: prompt } }) // buffers in the stdin pipe if the child is still booting
      const t0 = Date.now()
      const timeout = new Promise<{ text: string; status: string }>((resolve) => {
        const tick = () => {
          if (!this.inflight) return // already resolved (result event, or process exit via readLoop)
          if (Date.now() - t0 >= timeoutMs) {
            const f = this.inflight; this.inflight = null
            this.kill() // a timed-out turn leaves the CLI mid-work — reap it; never reuse a dirty session
            resolve({ text: f.text.trim(), status: 'timeout' })
            return
          }
          setTimeout(tick, 50)
        }
        setTimeout(tick, 50)
      })
      return Promise.race([done, timeout])
    }
    const r = this.q.then(run, run)
    this.q = r.catch(() => {})
    return r
  }

  kill() { this.dead = true; try { this.proc.stdin.end() } catch {} ; try { this.proc.kill() } catch {} }
}

// ── pool: thread_key → sticky warm session; no key → pre-warmed pool, retire-per-job ──
export class ClaudePool {
  private threads = new Map<string, ClaudeSession>() // thread_key → sticky warm conversation (insertion-ordered → oldest-first eviction)
  private idle: ClaudeSession[] = []                  // pre-warmed sessions for no-thread-key jobs
  private active = 0                                  // in-flight turns; bounded by MAX_ACTIVE
  private jobs = new Map<string, ClaudeSession | null>()
  private cancelledJobs = new Set<string>()
  private leases = new Map<ClaudeSession, number>()

  constructor(private options: { readWorkerSettings?: () => Promise<ClaudeWorkerSettings> } = {}) {}

  private async readWorkerSettings(): Promise<ClaudeWorkerSettings | undefined> {
    return this.options.readWorkerSettings ? claudeWorkerSettingsSchema.parse(await this.options.readWorkerSettings())
      : publicPeer ? publicPeer.readClaudeWorkerSettings() : undefined
  }

  private async spawnSession(settings?: ClaudeWorkerSettings, resumeId?: string): Promise<ClaudeSession> {
    const s = new ClaudeSession(settings, publicPeer?.workingDirectory, resumeId)
    // `claude -p` stream-json emits no system/init until the FIRST user message, so we
    // can't gate readiness on init. The process is warm once spawned; this brief window
    // only catches an immediate exit (bad flags / not logged in / auth).
    await Bun.sleep(settings?.spawnLivenessMs ?? SPAWN_LIVENESS_MS)
    if (s.dead) { s.kill(); throw new Error('claude session died on spawn (flags/auth/login?)') }
    return s
  }

  // Pre-warm the idle pool to POOL (best-effort, off the request path).
  private warming = false
  private async topUp() {
    if (this.warming) return
    this.warming = true
    try {
      const settings = await this.readWorkerSettings()
      const target = settings?.pool ?? POOL
      while (this.idle.length > target) this.idle.pop()?.kill()
      while (this.idle.length < target) {
        try { this.idle.push(await this.spawnSession(settings)) }
        catch (e) { log(`warm spawn failed: ${e}`); break }
      }
    }
    catch (error) { log(`pool refresh failed: ${error}`) }
    finally { this.warming = false }
  }
  async init() {
    await this.topUp()
    if (this.idle.length === 0) throw new Error('claude_pool_not_ready')
    log(`pool warmed (${this.idle.length}/${POOL} idle)`)
  }

  // Concurrency gate: bound concurrent in-flight turns → bounds live `claude` processes.
  private async acquire() {
    for (;;) {
      const limit = (await this.readWorkerSettings())?.maxActive ?? MAX_ACTIVE
      // Read active after the await, then reserve synchronously so concurrent
      // configuration reads cannot both admit against an earlier count.
      if (this.active < limit) { this.active++; return }
      await Bun.sleep(25)
    }
  }
  private release() { if (this.active > 0) this.active-- }

  private evictThreads(maxThreads = MAX_THREADS) {
    while (this.threads.size > maxThreads) {
      const idle = [...this.threads].find(([, session]) => !this.leases.has(session))
      if (!idle) break // A live limit revision never authorizes interrupting work.
      this.threads.delete(idle[0]); idle[1].kill()
    }
  }

  private async runJobSession(
    session: ClaudeSession,
    prompt: string,
    opts: { jobId?: string; onDelta?: (s: string) => void; timeoutMs?: number },
  ): Promise<{ text: string; status: string }> {
    if (opts.jobId) this.jobs.set(opts.jobId, session)
    if (opts.jobId && this.cancelledJobs.has(opts.jobId)) {
      session.kill()
      return { text: '', status: 'cancelled' }
    }
    this.leases.set(session, (this.leases.get(session) ?? 0) + 1)
    try {
      const result = await session.runTurn(prompt, opts.onDelta, opts.timeoutMs)
      return opts.jobId && this.cancelledJobs.has(opts.jobId)
        ? { text: result.text, status: 'cancelled' }
        : result
    } finally {
      const remaining = this.leases.get(session)! - 1
      if (remaining) this.leases.set(session, remaining); else this.leases.delete(session)
    }
  }

  cancelJob(jobId: string): boolean {
    if (!this.jobs.has(jobId)) return false
    this.cancelledJobs.add(jobId)
    this.jobs.get(jobId)?.kill()
    return true
  }

  async runTurn(prompt: string, opts: { threadKey?: string; jobId?: string; onDelta?: (s: string) => void } = {}): Promise<{ text: string; status: string }> {
    if (opts.jobId) this.jobs.set(opts.jobId, null)
    await this.acquire()
    try {
      const settings = await this.readWorkerSettings()
      const currentOpts = { ...opts, timeoutMs: settings?.turnTimeoutMs }
      const modelChanged = (session: ClaudeSession) => settings &&
        (session.settings?.model !== settings.model || session.settings?.effort !== settings.effort)
      if (opts.threadKey) {
        // sticky warm thread (true multi-turn reuse — the codex thread analog)
        let s = this.threads.get(opts.threadKey)
        if (!s || !this.leases.has(s) && (s.dead || s.turns >= (settings?.threadMaxTurns ?? THREAD_MAX_TURNS) || modelChanged(s))) {
          if (!s && settings) {
            this.evictThreads(settings.maxThreads - 1)
            if (this.threads.size >= settings.maxThreads) throw new Error('claude_thread_capacity_unavailable')
          }
          const resumeId = s && modelChanged(s) ? s.sessionId : undefined
          if (s) { this.threads.delete(opts.threadKey); s.kill() }
          s = await this.spawnSession(settings, resumeId); this.threads.set(opts.threadKey, s)
          if (!settings) this.evictThreads()
        }
        return await this.runJobSession(s, prompt, currentOpts)
      }
      // no thread_key: lease a pre-warmed session (or spawn one), run, then retire/recycle.
      let s = this.idle.pop()
      if (s && modelChanged(s)) { s.kill(); s = undefined }
      if (!s || s.dead) s = await this.spawnSession(settings)
      void this.topUp() // refill in the background so the next job stays warm
      try {
        return await this.runJobSession(s, prompt, currentOpts)
      } finally {
        if (s.dead || s.turns >= (settings?.sessionMaxTurns ?? SESSION_MAX_TURNS)) s.kill() // strict per-job isolation by default
        else this.idle.push(s)                               // reuse enabled when SESSION_MAX_TURNS > 1
      }
    } finally {
      this.release()
      if (opts.jobId) {
        this.jobs.delete(opts.jobId)
        this.cancelledJobs.delete(opts.jobId)
      }
    }
  }

  usedPct(): number | null {
    for (const s of [...this.idle, ...this.threads.values()]) if (typeof s.usedPct === 'number') return s.usedPct
    return null
  }
  stop() { for (const s of [...this.idle, ...this.threads.values()]) s.kill() }
}

// ── A2A bridge (EXACT mirror of codex_gateway's onInbound) ─────────────────────
const pool = new ClaudePool()
let a2a: A2AChannel
const activeJobOwners = new Map<string, string>()

const sendMsg = (to: string, body: any, extra: any = {}) =>
  a2a.callTool('a2a_send', { to, body: typeof body === 'string' ? body : JSON.stringify(body), ...extra })

async function sendCriticalReply(to: string, body: any, corr: string, context: string, detached = false): Promise<any> {
  const retry = detached ? TERMINAL_REPLY_RETRY : ON_PATH_REPLY_RETRY
  const send = () => detached
    ? a2a.sendTerminalReply({ to, body: typeof body === 'string' ? body : JSON.stringify(body), corr })
    : sendMsg(to, body, { type: 'reply', corr })
  const delivery = await deliverCriticalReply(send, retry)
  if (delivery.attempts > 1) log(`critical reply attempts=${delivery.attempts} context=${context} to=${to} corr=${corr}`)
  if (!sentOk(delivery.response)) log(`SEND-FAIL ${context} to=${to} corr=${corr} error=${delivery.error}`)
  return delivery.result
}

const sendTerminalReply = (to: string, body: any, corr: string, context: string) =>
  sendCriticalReply(to, body, corr, context, true)

async function onInbound(content: string, attrs: any) {
  if (attrs?.feed !== 'a2a' || attrs?.kind !== 'direct') return
  let parsed: any = null
  try { parsed = JSON.parse(content) } catch {}
  if (attrs.type !== 'request') return // jobs and cancellations arrive as requests
  const from = attrs.from, corr = attrs.id

  if (parsed?.schema === CLAUDE_JOB_CANCEL_SCHEMA) {
    const cancelJobId = typeof parsed.job_id === 'string' && parsed.job_id.length <= 256 ? parsed.job_id : ''
    const owner = cancelJobId ? activeJobOwners.get(cancelJobId) : undefined
    const accepted = !!cancelJobId && owner === from && pool.cancelJob(cancelJobId)
    await sendCriticalReply(from, accepted
      ? { schema: 'claude.job.cancel.accepted.v1', job_id: cancelJobId, status: 'cancelling' }
      : { schema: 'claude.job.cancel.rejected.v1', job_id: cancelJobId || null, reason: owner && owner !== from ? 'not-job-owner' : 'job-not-active' },
    corr, 'job cancel')
    log(`${accepted ? 'CANCEL' : 'CANCEL-REJECT'} ${cancelJobId || '?'} from ${from}`)
    return
  }

  // parse the canonical job, or fall back to a plain-text prompt
  const isJob = parsed?.schema === 'claude.job.request.v1'
  const job = isJob ? parsed : { job_id: jid(), input: [{ type: 'text', text: content }], stream_topic: null }
  const job_id = job.job_id || jid()
  const reservation = await a2a.queueWorkerJob(job_id, {
    to: from,
    corr,
    // The notice a requester gets if this job is lost keeps the claude failure schema it already matches.
    ...(isJob ? { failureBody: { schema: 'claude.job.failed.v1', job_id, ...(typeof job.triage_id === 'string' ? { triage_id: job.triage_id } : {}) } } : {}),
  })
  if (!reservation.ok) {
    await sendCriticalReply(from, {
      schema: 'claude.job.rejected.v1',
      job_id,
      reason: 'capacity-unavailable',
      detail: reservation.reason,
      lifecycle: a2a.getWorkerLifecycle(),
    }, corr, `capacity unavailable ${job_id}`)
    log(`REJECT ${job_id}: live capacity unavailable (${reservation.reason}) from ${from}`)
    return
  }
  // Resolve a possibly claim-checked input: a large prompt (e.g. the fusion judge
  // fan-in or opus-leg input) rides a Redis blob + tiny `input_ref` because the bus
  // caps `args.body`; recover the FULL prompt here. No `input_ref` → the inline join,
  // unchanged. Redis is opened lazily, so a ref-less job touches it not at all.
  const inputMiss = { reason: '' } // set iff input_ref was present but the blob couldn't be recovered
  const prompt = (await resolveJobInput(getRedis(), job, (r) => { inputMiss.reason = r; log(`input blob ${r}`) })) || String(content)
  const tid = typeof job.triage_id === 'string' ? { triage_id: job.triage_id } : {}
  const threadKey = typeof job.thread_key === 'string' ? job.thread_key : undefined
  const stream_topic = job.stream_topic ?? null

  // admission: always accept (Claude CLI exposes no cheap pre-turn budget gate; we
  // report the latest rate-limit utilization, like codex's primary_used_pct, but never
  // reject — budget admission was spec'd optional). MUST be a correlated reply.
  const used = pool.usedPct()
  const accepted = await sendCriticalReply(from, { schema: 'claude.job.accepted.v1', job_id, ...tid, stream_topic, primary_used_pct: used }, corr, `accepted ${job_id}`)
  if (!sentOk(accepted)) {
    await a2a.rejectWorkerJob(job_id, false)
    log(`REJECT ${job_id}: acceptance delivery failed; job will not run`)
    return
  }
  log(`ACCEPT ${job_id} from ${from} (util ${used ?? '?'}%, thread ${threadKey ?? '-'})`)

  // FAIL-CLOSED on a claim-checked-input miss: if `input_ref` was present but the blob
  // couldn't be recovered (miss/expiry/sha/len), REFUSE to run on the truncated inline
  // preview — that silent partial-prompt is exactly what claim-check exists to prevent.
  // One public failure class; the bounded reason stays in local logs.
  if (inputMiss.reason && isJob) {
    const terminal = await sendCriticalReply(from, { schema: 'claude.job.failed.v1', job_id, ...tid, error: INPUT_BLOB_FAILURE }, corr, `input blob ${job_id}`)
    await a2a.finishWorkerJob(job_id, 'failed', sentOk(terminal))
    log(`FAIL: input blob ${inputMiss.reason} — refusing to run on a partial prompt`)
    return
  }

  if (!await a2a.startWorkerJob(job_id)) {
    const terminal = await sendCriticalReply(from, { schema: 'claude.job.failed.v1', job_id, ...tid, error: 'lifecycle_start_failed' }, corr, `lifecycle start ${job_id}`)
    await a2a.finishWorkerJob(job_id, 'failed', sentOk(terminal))
    log(`FAIL ${job_id}: lifecycle reservation disappeared before turn start`)
    return
  }
  activeJobOwners.set(job_id, from)

  // Run the turn in the BACKGROUND so the inbox consume loop keeps flowing: this lets
  // the warm pool serve concurrent jobs and keeps an 8h turn from holding the loop /
  // piling up ack_wait redeliveries. (Channel id-dedup preserves job-once semantics.)
  void (async () => {
    try {
      let seq = 0
      const { text, status } = await pool.runTurn(prompt, {
        threadKey,
        jobId: job_id,
        onDelta: stream_topic ? (d) => { void sendMsg(`topic:${stream_topic}`, { schema: 'claude.job.delta.v1', job_id, ...tid, seq: seq++, text: d }) } : undefined,
      })
      // final delta marker so streaming consumers know the stream ended (lossy-tolerant)
      if (stream_topic) void sendMsg(`topic:${stream_topic}`, { schema: 'claude.job.delta.v1', job_id, ...tid, seq: seq++, text: '', final: true })

      const bodyCap = a2a.getMaxSendBytes()
      if (status !== 'success') {
        const outcome = workerTerminalOutcomeForStatus(status)
        const partialBudget = Math.max(0, Math.min(2048, bodyCap - 512))
        const partial = text && partialBudget > 0 ? truncateToBytes(text, partialBudget).text : ''
        const terminal = isJob
          ? await sendTerminalReply(from, outcome === 'cancelled'
            ? { schema: CLAUDE_JOB_CANCELLED_SCHEMA, job_id, ...tid, status: 'cancelled', ...(partial ? { partial_output: partial } : {}) }
            : { schema: 'claude.job.failed.v1', job_id, ...tid, error: `claude_turn_${status}`, status, ...(partial ? { partial_output: partial } : {}) }, corr, `failed ${job_id}`)
          : await sendTerminalReply(from, `(error: claude_turn_${status})${partial ? `\n\n${partial}` : ''}`, corr, `failed ${job_id}`)
        await a2a.finishWorkerJob(job_id, outcome, sentOk(terminal))
        log(`FAIL ${job_id}: status=${status}`)
        return
      }
      if (isJob) {
        // byte-safe completed reply: inline if it fits; else claim-check (lossless blob+ref
        // + marked preview); else (Redis down) explicit byte-truncation. Never silent.
        const wrap: WrapFn = (t, extra) => ({ schema: 'claude.job.completed.v1', job_id, ...tid, status, output: t, ...(extra ?? {}) })
        const plan = planReply(text, bodyCap, wrap)
        let reply: any
        let putRef: BlobRef | null = null
        if (plan.kind === 'inline') {
          reply = wrap(plan.output)
        } else if (plan.kind === 'claimcheck') {
          try {
            putRef = await putBlob(getRedis(), { text })
            reply = wrap(plan.preview, { output_preview: true, result_ref: putRef.result_ref, sha256: putRef.sha256, len: putRef.len, encoding: putRef.encoding, expires_at: putRef.expires_at, truncated: false })
          } catch (be) {
            const tp = fitTruncate(text, bodyCap, wrap)
            reply = wrap(tp.output, { truncated: true, original_bytes: tp.original_bytes, emitted_bytes: tp.emitted_bytes })
            log(`BLOB-FAIL ${job_id}: ${be} — byte-truncated ${tp.original_bytes}->${tp.emitted_bytes}B`)
          }
        } else {
          reply = wrap(plan.output, { truncated: true, original_bytes: plan.original_bytes, emitted_bytes: plan.emitted_bytes })
          log(`TRUNCATE ${job_id}: ${plan.original_bytes}->${plan.emitted_bytes}B (cap ${bodyCap})`)
        }
        const res = await sendTerminalReply(from, reply, corr, `completed ${job_id}`)
        if (!sentOk(res)) {
          if (canSendTooLargeFallback(res)) {
            if (putRef) await delBlob(getRedis(), putRef.result_ref).catch(() => {})
            const fallback = await sendTerminalReply(from, { schema: 'claude.job.failed.v1', job_id, ...tid, error: 'reply_too_large' }, corr, `oversize ${job_id}`)
            await a2a.finishWorkerJob(job_id, 'failed', sentOk(fallback))
            log(`SEND-FAIL ${job_id}: completed reply too large — sent failed.v1 (no DONE)`)
          } else {
            await a2a.finishWorkerJob(job_id, 'failed', false)
            log(`SEND-FAIL ${job_id}: completed reply undelivered error=${sendError(res)} (no fallback)`)
          }
        } else {
          await a2a.finishWorkerJob(job_id, 'completed', true)
          log(`DONE ${job_id} status=${status} ${text.length}c${plan.kind !== 'inline' ? ` [${plan.kind}]` : ''}`)
        }
      } else {
        // plain-text form: body IS the string (no schema to carry a ref) → inline or byte-truncate.
        const full = text || `(no output, status=${status})`
        let out = full
        if (utf8ByteLength(full) > bodyCap) {
          const marker = '\n…[truncated]'
          const mb = utf8ByteLength(marker)
          out = bodyCap >= mb ? truncateToBytes(full, bodyCap - mb).text + marker : truncateToBytes(full, bodyCap).text
          log(`TRUNCATE ${job_id} (plain): ${utf8ByteLength(full)}->${utf8ByteLength(out)}B`)
        }
        const res = await sendTerminalReply(from, out, corr, `completed ${job_id}`)
        if (!sentOk(res)) {
          if (canSendTooLargeFallback(res)) {
            const fallback = await sendTerminalReply(from, '(error: reply_too_large)', corr, `oversize ${job_id}`)
            await a2a.finishWorkerJob(job_id, 'failed', sentOk(fallback))
          } else {
            await a2a.finishWorkerJob(job_id, 'failed', false)
          }
          log(`SEND-FAIL ${job_id} (plain): error=${sendError(res)}`)
        } else {
          await a2a.finishWorkerJob(job_id, 'completed', true)
          log(`DONE ${job_id} status=${status} ${text.length}c`)
        }
      }
    } catch (e) {
      const terminal = await sendTerminalReply(from, { schema: 'claude.job.failed.v1', job_id, ...tid, error: e instanceof Error ? e.message : String(e) }, corr, `exception ${job_id}`)
      await a2a.finishWorkerJob(job_id, 'failed', sentOk(terminal))
      log(`FAIL ${job_id}: ${e}`)
    } finally {
      activeJobOwners.delete(job_id)
    }
  })()
}

/**
 * a Claude job is live from turn start until its terminal is finished (activeJobOwners
 * is cleared in the job's `finally`). A job still in admission cannot be judged: unknown.
 */
export function claudeWorkerJobLive(jobId: string, phase: WorkerJobPhase, activeJobs: ReadonlyMap<string, unknown>): boolean | undefined {
  if (activeJobs.has(jobId)) return true
  return phase === 'queued' ? undefined : false
}

export async function main(env: ClaudeGatewayEnv = process.env) {
  const managedContractIssue = managedClaudeGatewayContractIssue(env)
  if (managedContractIssue) {
    throw new Error(`managed_worker_contract_violation:${managedContractIssue}`)
  }
  a2a = new A2AChannel(onInbound, {
    enabled: true,
    agentId: AGENT_ID,
    // frozen-job detection and restart on an in-process bus fault. This gateway is not
    // an enrolled runtime-config consumer, so its recovery tunables are the validated defaults.
    workerJobLiveness: (jobId, phase) => claudeWorkerJobLive(jobId, phase, activeJobOwners),
    workerRuntimeBusy: () => activeJobOwners.size > 0,
    workerJobBudgetMs: () => TURN_TIMEOUT_MS + terminalReplyWindowMs(a2a.getPubTimeoutMs()),
    // Past its budget a job is killed; still running after the grace, the gateway restarts.
    onWorkerJobBudgetExceeded: (jobId) => { pool.cancelJob(jobId) },
    onWorkerRuntimeWedged: (reason) => {
      log(`FATAL: claude runtime wedged (${reason}); exiting so the service manager restarts the gateway`)
      void Promise.race([
        a2a.failWorker('claude-runtime-wedged').catch(() => {}).then(() => a2a.stop().catch(() => {})),
        Bun.sleep(2 * a2a.getWorkerRecoveryPolicy().probeTimeoutMs),
      ]).finally(() => { pool.stop(); process.exit(1) })
    },
    onBusUnrecoverable: (reason) => {
      log(`FATAL: bus unrecoverable in this process (${reason}); exiting so the service manager restarts the gateway`)
      void Promise.race([a2a.stop().catch(() => {}), Bun.sleep(a2a.getWorkerRecoveryPolicy().probeTimeoutMs)])
        .finally(() => { pool.stop(); process.exit(1) })
    },
    ...publicPeer?.channelOptions,
  })
  // Enroll the public identity before starting model processes; remain unready meanwhile.
  await a2a.start()
  if (!a2a.isStarted()) {
    log(`FATAL: could not join the bus as '${AGENT_ID}' (duplicate agent-id? another instance alive, or stale presence). Exiting.`)
    process.exit(1)
  }
  await pool.init()
  await a2a.markWorkerReady()
  log(`bus joined as '${AGENT_ID}' (Opus via Claude CLI, util ${pool.usedPct() ?? '?'}%). canonical claude.job.* contract ready.`)

  for (const sig of ['SIGTERM', 'SIGINT'] as const) process.on(sig, async () => {
    const before = a2a.getWorkerLifecycle()
    if (before?.state !== 'terminal' && before?.state !== 'error') await a2a.drainWorker('shutdown').catch(() => {})
    const lifecycle = a2a.getWorkerLifecycle()
    if ((lifecycle?.active_count ?? 0) > 0 || (lifecycle?.queue_count ?? 0) > 0) {
      await a2a.failWorker('shutdown-active-work').catch(() => {})
    }
    await a2a.stop().catch(() => {})
    pool.stop()
    process.exit(0)
  })
}

if (import.meta.main) await main()
