// MockAppServer — a deterministic, injectable fake of the `codex app-server`
// stdio JSON-RPC surface that codex_gateway.ts drives.
//
// codex_gateway.ts's CodexAppServer talks to a `Bun.spawn(['codex','app-server'])`
// child over newline-delimited JSON-RPC:
//   client → server  requests   : { id, method, params }   (initialize, thread/start, turn/start, account/rateLimits/read)
//   client → server  notifications: { method, params }       (initialized)
//   server → client  responses   : { id, result } | { id, error }
//   server → client  notifications: { method, params }       (thread/started, turn/started, item/agentMessage/delta, item/completed, turn/completed)
//   server → client  requests    : { id, method, params }     (*requestApproval) — client replies { id, result:{ decision } }
// (shapes verified against ../codex-protocol: ServerNotification, ServerRequest,
//  v2/AgentMessageDeltaNotification, v2/TurnCompletedNotification, v2/GetAccountRateLimitsResponse,
//  InitializeResponse, ExecCommandApprovalParams. No `jsonrpc` field — the gateway omits it too.)
//
// This is a true drop-in: `mock.proc` is shaped like a Bun.Subprocess (stdin.write/flush,
// stdout ReadableStream<Uint8Array>, stderr, kill, exited), so it can stand in for the real
// spawn. `MockAppServer.install(script)` patches `Bun.spawn` so that any `['codex','app-server']`
// spawn returns the mock's proc — install BEFORE the gateway constructs its CodexAppServer
// (i.e. before importing codex_gateway.ts, which builds one at module load), then `uninstall()`.
//
// Tests inject behaviour via MockScript:
//   deltas               — the scripted turn output, streamed one item/agentMessage/delta per entry
//   turnStatus           — the status reported on turn/completed ('completed' | 'failed' | 'interrupted' | …)
//   rateLimitUsedPercent — primary.usedPercent from account/rateLimits/read (exercises budget rejection)
//   error                — a JSON-RPC error injected on a chosen method (default turn/start → drives job.failed)
//   approval             — a server-initiated *requestApproval emitted mid-turn (exercises the approval relay)
//
// Pure in-process: no NATS/Redis, no real codex, no timers beyond a single approval-wait safety.

// ── injection surface ─────────────────────────────────────────────────────────
export type MockApprovalKind = 'exec' | 'patch'

export interface MockApproval {
  /** 'exec' → execCommandApproval, 'patch' → applyPatchApproval (default 'exec'). Both match the gateway's `includes('requestApproval')` route. */
  kind?: MockApprovalKind
  /** exec command argv (default ['rm','-rf','/tmp/x']) — a deliberately scary one so tests can assert the human relay fires. */
  command?: string[]
  cwd?: string
  reason?: string
}

export interface MockError {
  /** which client request rejects (default 'turn/start'). */
  on?: 'initialize' | 'thread/start' | 'turn/start' | 'account/rateLimits/read'
  /** JSON-RPC error code (default -32000). */
  code?: number
  message: string
}

export interface MockScript {
  models?: Array<Record<string, unknown>>
  accountType?: string
  turnErrorInfo?: string

  /** turn output, streamed one item/agentMessage/delta per entry (default a 4-chunk reply). */
  deltas?: string[]
  /** status reported on turn/completed (default 'completed'). */
  turnStatus?: string
  /** primary.usedPercent for account/rateLimits/read; null → primary window absent (default 0). */
  rateLimitUsedPercent?: number | null
  /** inject a JSON-RPC error on a method (default target: turn/start). */
  error?: MockError
  /** emit a server-initiated approval request during the turn, before the deltas. */
  approval?: MockApproval
  /** safety cap on waiting for the gateway's approval decision (default 30_000ms). */
  approvalTimeoutMs?: number
}

const DEFAULT_DELTAS = ['mock ', 'codex ', 'streamed ', 'reply']

// minimal Bun.Subprocess-compatible handle the gateway treats as its app-server child.
export interface MockProc {
  pid: number
  killed: boolean
  exitCode: number | null
  exited: Promise<number>
  stdin: { write: (chunk: string | ArrayBufferView | ArrayBuffer) => number; flush: () => number; end: () => void; ref: () => void; unref: () => void }
  stdout: ReadableStream<Uint8Array>
  stderr: ReadableStream<Uint8Array>
  kill: (sig?: number | string) => void
}

let pidSeq = 90000

export class MockAppServer {
  readonly proc: MockProc
  /** every client→server request seen, in order. */
  readonly requests: Array<{ method: string; params: any }> = []
  /** every approval decision the gateway returned, in order. */
  readonly decisions: string[] = []
  lastApprovalDecision: string | null = null

  private script: MockScript
  private out!: ReadableStreamDefaultController<Uint8Array>
  private outClosed = false
  private inbuf = ''
  private enc = new TextEncoder()
  private dec = new TextDecoder()
  private threadSeq = 0
  private turnSeq = 0
  private srvSeq = 0
  private pendingApprovals = new Map<string | number, (decision: string) => void>()
  private approvalWaiters: Array<(d: string) => void> = []

  constructor(script: MockScript = {}) {
    this.script = script
    const stdout = new ReadableStream<Uint8Array>({ start: (c) => { this.out = c } })
    const stderr = new ReadableStream<Uint8Array>({ start: () => {} })
    let exitResolve!: (v: number) => void
    const exited = new Promise<number>((r) => { exitResolve = r })
    const stdin = {
      write: (chunk: string | ArrayBufferView | ArrayBuffer): number => {
        const s = typeof chunk === 'string' ? chunk : this.dec.decode(chunk as any)
        this.feed(s)
        return this.enc.encode(s).length
      },
      flush: () => 0,
      end: () => {},
      ref: () => {},
      unref: () => {},
    }
    this.proc = {
      pid: pidSeq++,
      killed: false,
      exitCode: null,
      exited,
      stdin,
      stdout,
      stderr,
      kill: () => {
        if (this.outClosed) return
        this.outClosed = true
        this.proc.killed = true
        this.proc.exitCode = 0
        try { this.out.close() } catch {}
        exitResolve(0)
      },
    }
  }

  // ── injection / observability ────────────────────────────────────────────────
  /** merge-patch the script (e.g. reconfigure between turns in a multi-turn test). */
  setScript(patch: MockScript): this { this.script = { ...this.script, ...patch }; return this }
  /** the scripted turn output as the gateway will reassemble it. */
  text(): string { return (this.script.deltas ?? DEFAULT_DELTAS).join('').trim() }
  /** resolves with the gateway's decision the next time an injected approval is answered. */
  waitForApproval(): Promise<string> { return new Promise((r) => this.approvalWaiters.push(r)) }

  // ── stdio plumbing ───────────────────────────────────────────────────────────
  private emit(obj: any): void {
    if (this.outClosed) return
    try { this.out.enqueue(this.enc.encode(JSON.stringify(obj) + '\n')) } catch {}
  }
  private feed(s: string): void {
    this.inbuf += s
    let nl: number
    while ((nl = this.inbuf.indexOf('\n')) >= 0) {
      const line = this.inbuf.slice(0, nl).trim()
      this.inbuf = this.inbuf.slice(nl + 1)
      if (line) { let m: any; try { m = JSON.parse(line) } catch { continue } this.onMessage(m) }
    }
  }
  private onMessage(m: any): void {
    // gateway → mock reply to one of our server-initiated approval requests: { id, result:{decision} }
    if (m.method === undefined && m.id !== undefined && (m.result !== undefined || m.error !== undefined)) {
      const decision = m.result?.decision ?? 'decline'
      const r = this.pendingApprovals.get(m.id)
      if (r) { this.pendingApprovals.delete(m.id); r(typeof decision === 'string' ? decision : 'decline') }
      return
    }
    if (typeof m.method !== 'string') return
    if (m.id === undefined) return // a notification (e.g. 'initialized') — nothing to answer
    this.requests.push({ method: m.method, params: m.params })
    void this.handleRequest(m.id, m.method, m.params)
  }

  // ── JSON-RPC method surface ──────────────────────────────────────────────────
  private async handleRequest(id: string | number, method: string, params: any): Promise<void> {
    const err = this.script.error
    if (err && (err.on ?? 'turn/start') === method) {
      this.emit({ id, error: { code: err.code ?? -32000, message: err.message } })
      return
    }
    switch (method) {
      case 'initialize': {
        // InitializeResponse
        this.emit({ id, result: { userAgent: 'codex-mock/0.2.0', codexHome: '/tmp/codex-home', platformFamily: 'unix', platformOs: 'linux' } })
        return
      }
      case 'model/list': { this.emit({ id, result: { data: this.script.models ?? [], nextCursor: null } }); return }
      case 'account/read': { this.emit({ id, result: { account: { type: this.script.accountType ?? 'chatgpt' } } }); return }
      case 'mcpServerStatus/list': { this.emit({ id, result: { data: [], nextCursor: null } }); return }
      case 'config/read': { this.emit({ id, result: { config: { developer_instructions: '', mcp_servers: {} } } }); return }
      case 'thread/resume': { this.emit({ id, result: { model: params.model, modelProvider: params.modelProvider, sandbox: { type: params.sandbox === 'read-only' ? 'readOnly' : 'dangerFullAccess', networkAccess: false }, thread: { id: params.threadId, model: params.model, modelProvider: params.modelProvider } } }); return }
      case 'thread/start': {
        const threadId = `th-mock-${++this.threadSeq}`
        // result mirrors the real thread/start (gateway reads .threadId ?? .thread?.id ?? .id)
        this.emit({ id, result: { threadId, model: params.model, modelProvider: params.modelProvider, sandbox: { type: params.sandbox === 'read-only' ? 'readOnly' : 'dangerFullAccess', networkAccess: false }, thread: { id: threadId, model: params.model, modelProvider: params.modelProvider } } })
        this.emit({ method: 'thread/started', params: { thread: { id: threadId } } })
        return
      }
      case 'turn/start': {
        const threadId = params?.threadId ?? `th-mock-${this.threadSeq || 1}`
        const turnId = `turn-mock-${++this.turnSeq}`
        // ack the turn immediately; stream the body asynchronously (as the real server does)
        this.emit({ id, result: { turn: { id: turnId, status: 'inProgress' } } })
        void this.streamTurn(threadId, turnId)
        return
      }
      case 'account/rateLimits/read': {
        const used = this.script.rateLimitUsedPercent === undefined ? 0 : this.script.rateLimitUsedPercent
        // GetAccountRateLimitsResponse — gateway reads result.rateLimits.primary.usedPercent
        const primary = used === null ? null : { usedPercent: used, windowDurationMins: 300, resetsAt: null }
        this.emit({ id, result: { rateLimits: { limitId: 'codex', limitName: 'codex', primary, secondary: null, credits: null, individualLimit: null, planType: null, rateLimitReachedType: null }, rateLimitsByLimitId: null } })
        return
      }
      default: {
        this.emit({ id, result: {} }) // tolerate anything else the gateway might probe
        return
      }
    }
  }

  // emit the streaming notifications for one turn: started → (approval) → deltas → completed.
  private async streamTurn(threadId: string, turnId: string): Promise<void> {
    await Bun.sleep(0) // let the turn/start response land first
    const itemId = `item-mock-${this.turnSeq}`
    this.emit({ method: 'turn/started', params: { threadId, turn: { id: turnId, status: 'inProgress' } } })
    this.emit({ method: 'item/started', params: { threadId, turnId, startedAtMs: Date.now(), item: { type: 'agentMessage', id: itemId, text: '' } } })

    if (this.script.approval) {
      const decision = await this.emitApproval(threadId, turnId)
      this.decisions.push(decision)
      this.lastApprovalDecision = decision
      for (const w of this.approvalWaiters.splice(0)) w(decision)
    }

    const deltas = this.script.deltas ?? DEFAULT_DELTAS
    for (const d of deltas) {
      // AgentMessageDeltaNotification — method includes 'agentMessage', param `delta`
      this.emit({ method: 'item/agentMessage/delta', params: { threadId, turnId, itemId, delta: d } })
      await Bun.sleep(0)
    }
    this.emit({ method: 'item/completed', params: { threadId, turnId, completedAtMs: Date.now(), item: { type: 'agentMessage', id: itemId, text: deltas.join('') } } })

    const status = this.script.turnStatus ?? 'completed'
    // TurnCompletedNotification — gateway reads params.status ?? params.turn.status
    this.emit({ method: 'turn/completed', params: { threadId, turn: { id: turnId, status, ...(this.script.turnErrorInfo ? { error: { message: 'mock structured refusal', codexErrorInfo: this.script.turnErrorInfo } } : {}) } } })
  }

  // emit a server-initiated approval request and await the gateway's { id, result:{decision} }.
  private emitApproval(threadId: string, turnId: string): Promise<string> {
    const a = this.script.approval!
    const reqId = `mock-ap-${++this.srvSeq}`
    const itemId = `item-ap-${this.srvSeq}`
    const command = a.command ?? ['rm', '-rf', '/tmp/x']
    const cwd = a.cwd ?? '/tmp'
    const reason = a.reason ?? null
    if ((a.kind ?? 'exec') === 'patch') {
      // ServerRequest "applyPatchApproval" (also matched by the gateway's includes('requestApproval')? no —
      // the gateway routes on `includes('requestApproval')`, so use the v2 namespaced method name).
      this.emit({ id: reqId, method: 'item/fileChange/requestApproval', params: { threadId, turnId, itemId, startedAtMs: Date.now(), reason, grantRoot: null } })
    } else {
      // CommandExecutionRequestApprovalParams
      this.emit({ id: reqId, method: 'item/commandExecution/requestApproval', params: { threadId, turnId, itemId, startedAtMs: Date.now(), approvalId: reqId, reason, command: command.join(' '), cwd, commandActions: null } })
    }
    const timeoutMs = this.script.approvalTimeoutMs ?? 30_000
    return new Promise<string>((resolve) => {
      const t = setTimeout(() => { if (this.pendingApprovals.delete(reqId)) resolve('timed_out') }, timeoutMs)
      this.pendingApprovals.set(reqId, (d) => { clearTimeout(t); resolve(d) })
    })
  }

  // ── drop-in install: patch Bun.spawn so `codex app-server` returns this mock ───
  private static _orig: typeof Bun.spawn | null = null
  /** Patch Bun.spawn so the next `['codex','app-server']` spawn yields the returned mock's proc. Call before constructing the gateway. */
  static install(script: MockScript = {}): MockAppServer {
    const mock = new MockAppServer(script)
    if (!MockAppServer._orig) MockAppServer._orig = Bun.spawn
    const orig = MockAppServer._orig
    ;(Bun as any).spawn = (cmd: any, opts?: any) => {
      const argv = Array.isArray(cmd) ? cmd : (cmd && Array.isArray(cmd.cmd) ? cmd.cmd : [])
      if (argv[0] === 'codex' && argv[1] === 'app-server') return mock.proc as any
      return (orig as any)(cmd, opts)
    }
    return mock
  }
  /** Restore the real Bun.spawn. */
  static uninstall(): void {
    if (MockAppServer._orig) { (Bun as any).spawn = MockAppServer._orig; MockAppServer._orig = null }
  }
}
