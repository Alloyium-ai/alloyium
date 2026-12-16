/** Ticket 13718 contract checks. Run only in a disposable checkout: each mutant edits then restores one source file. */
import { readFileSync, writeFileSync } from 'node:fs'

const routing = 'tests/codex_job_message_routing.test.ts'
const storage = 'tests/codex_job_inbox_store.test.ts'
type Mutant = { name: string; file: string; from: string; to: string; test: string; suite?: string; assertionOnly?: boolean }
const gateway = 'codex_gateway.ts'
const store = 'src/transport/a2a_inbox_store.ts'
const channel = 'src/transport/a2a-channel.ts'
const legacyStorage = 'tests/a2a-inbox-store.test.ts'
const query = "WHERE recipient = ? AND thread = ? AND handled = 0 AND msg_type IN ('msg', 'reply')"
const mutants: Mutant[] = [
  { name: "budget option reaches instance controller", file: gateway, from: "onWorkerJobBudgetExceeded: async jobId => { await interruptOverBudgetCodexJob(jobId) },", to: "onWorkerJobBudgetExceeded: async jobId => {},", test: "the budget hooks interrupt the turn and restart a wedged runtime", suite: "tests/codex_gateway_self_heal.test.ts", assertionOnly: true },
  { name: "wedged option reaches restart", file: gateway, from: "onWorkerRuntimeWedged: restartWedgedCodexRuntime,", to: "onWorkerRuntimeWedged: (_reason) => {},", test: "the budget hooks interrupt the turn and restart a wedged runtime", suite: "tests/codex_gateway_self_heal.test.ts", assertionOnly: true },
  { name: "wedged restart records worker failure", file: gateway, from: "a2a?.failWorker('codex-runtime-wedged')", to: "undefined", test: "the budget hooks interrupt the turn and restart a wedged runtime", suite: "tests/codex_gateway_self_heal.test.ts", assertionOnly: true },
  { name: "wedged restart exits nonzero", file: gateway, from: "try { codex.stop() } catch {}\n    process.exit(1)", to: "try { codex.stop() } catch {}\n    process.exit(0)", test: "the budget hooks interrupt the turn and restart a wedged runtime", suite: "tests/codex_gateway_self_heal.test.ts", assertionOnly: true },

  { name: 'recipient isolation', file: store, from: query, to: query.replace('recipient = ?', '? IS NOT NULL'), test: 'durable gateway query', suite: storage },
  { name: 'thread isolation', file: store, from: query, to: query.replace('thread = ?', '? IS NOT NULL'), test: 'durable gateway query', suite: storage },
  { name: 'handled exclusion', file: store, from: query, to: query.replace('handled = 0', 'handled IN (0, 1)'), test: 'durable gateway query', suite: storage },
  { name: 'job request exclusion', file: store, from: query, to: query.replace("msg_type IN ('msg', 'reply')", 'msg_type IS NOT NULL'), test: 'durable gateway query', suite: storage },
  { name: 'oldest first', file: store, from: 'ORDER BY delivered_at ASC, env_id ASC LIMIT ?', to: 'ORDER BY delivered_at DESC, env_id DESC LIMIT ?', test: 'durable query uses oldest', suite: storage },
  { name: 'bounded page', file: store, from: 'ORDER BY delivered_at ASC, env_id ASC LIMIT ?', to: 'ORDER BY delivered_at ASC, env_id ASC LIMIT (? + 1)', test: 'expiry pages refill', suite: storage },
  { name: "expiry exclusion", file: store, from: "['expiry', 1, '<', 2]", to: "['expiry', 1, '<', 1]", test: "aggregate metadata work", suite: storage },
  { name: "expiry boundary", file: store, from: "['expiry', 1, '<', 2], ['retired', 2, '>=', 1]", to: "['expiry', 1, '<=', 2], ['retired', 2, '>', 1]", test: "metadata respects a clock rollback", suite: storage },
  { name: "legacy timestamp parser", file: store, from: "const timestamp = Date.parse(ts)", to: "const timestamp = ts[4] === '-' ? Date.parse(ts) : NaN", test: "live legacy timestamp" },
  { name: "malformed timestamp refusal", file: store, from: "if (!Number.isFinite(timestamp) || (at != null && !Number.isFinite(at))) return { state: 3, at: null }", to: "", test: "malformed or missing timestamps", suite: storage },
  { name: "metadata not-ready refusal", file: store, from: "if (result.state === 'pending') throw new A2AInboxNotReadyError()", to: "", test: "aggregate metadata work", suite: storage },
  { name: "metadata batch bound", file: store, from: ").all(recipient, thread, limit) as Pick", to: ").all(recipient, thread, limit + 1) as Pick", test: "aggregate metadata work", suite: storage },
  { name: "clock type refusal", file: store, from: "|| typeof now !== 'string'", to: "", test: "malformed or missing timestamps", suite: storage },
  { name: "clock validity refusal", file: store, from: "|| !Number.isFinite(Date.parse(now))", to: "", test: "malformed or missing timestamps", suite: storage },
  { name: "source edit invalidation", file: store, from: "AFTER UPDATE OF ts, ttl_ms ON", to: "AFTER UPDATE OF subject ON", test: "metadata progress survives reopen", suite: storage },
  { name: "transition batch bound", file: store, from: ").all(recipient, thread, nowMs, limit)", to: ").all(recipient, thread, nowMs, limit + 1)", test: "aggregate metadata work", suite: storage },
  { name: "unknown readiness", file: store, from: "['unknown', 'advisory_expiry_state = 0', []],", to: "", test: "unknown live rows and reversed expiry", suite: storage },
  { name: "expired readiness", file: store, from: "['expiry', 'advisory_expiry_state = 1 AND advisory_expires_at < ?', [nowMs]],", to: "", test: "expiry pages refill", suite: storage },
  { name: "reversed readiness", file: store, from: "['retired', 'advisory_expiry_state = 2 AND advisory_expires_at >= ?', [nowMs]],", to: "", test: "unknown live rows and reversed expiry", suite: storage },
  { name: "normalization write confirmation", file: store, from: "normalize.run(expiry.state, expiry.at, recipient, row.env_id).changes !== 1", to: "normalize.run(expiry.state, expiry.at, recipient, row.env_id).changes < 0", test: "zero-change normalization", suite: storage },
  { name: "transition write confirmation", file: store, from: "update.run(next, recipient, row.env_id, state).changes !== 1", to: "update.run(next, recipient, row.env_id, state).changes < 0", test: "zero-change expiry", suite: storage },
  { name: "ready validity refusal", file: store, from: "if (result.state === 'invalid') throw new Error('bad_pending_thread_timestamp')", to: "", test: "malformed or missing timestamps", suite: storage },
  { name: "expiry metadata at admission", file: store, from: "expiry.state,\n      expiry.at,", to: "expiry.state,\n      null,", test: "expired and typed", suite: storage },
  { name: "schema version progression", file: store, from: "if (userVersion < EXPIRY_METADATA_USER_VERSION) db.exec", to: "if (false) db.exec", test: "migrates legacy inbox rows", suite: legacyStorage },
  { name: "yield between bounded steps", file: channel, from: "await new Promise<void>(resolve => setImmediate(resolve))", to: "", test: "yielding backfill reaches", suite: storage },
  { name: "typed not-ready authority", file: channel, from: "if (!(error instanceof A2AInboxNotReadyError)) throw error", to: "", test: "a foreign not-ready error", suite: storage },
  { name: "stop before store open", file: channel, from: "async pendingThreadMessages(thread: string, limit: number, signal?: AbortSignal): Promise<Record<string, unknown>[]> {\n    signal?.throwIfAborted()\n    if (this.stopped) throw new Error('pending_thread_reader_stopped')", to: "async pendingThreadMessages(thread: string, limit: number, signal?: AbortSignal): Promise<Record<string, unknown>[]> {\n    signal?.throwIfAborted()", test: "stopped reader does not create", suite: storage },
  { name: "stop after metadata yield", file: channel, from: "for (;;) {\n      signal?.throwIfAborted()\n      if (this.stopped) throw new Error('pending_thread_reader_stopped')", to: "for (;;) {\n      signal?.throwIfAborted()", test: "stopping a pending reader", suite: storage },
  { name: "await internal reader", file: gateway, from: "messages = await a2a.pendingThreadMessages(job.threadKey!, batchLimit, job.signal)", to: "messages = a2a.pendingThreadMessages(job.threadKey!, batchLimit, job.signal)", test: "two running jobs consume" },
  { name: 'nonblocking metadata lock', file: store, from: "this.db.exec('PRAGMA busy_timeout = 0')", to: '', test: 'concurrent writer returns not-ready', suite: storage },
  { name: 'restore connection timeout', file: store, from: 'this.db.exec(`PRAGMA busy_timeout = ${priorTimeout}`)', to: '', test: 'concurrent writer returns not-ready', suite: storage },
  { name: 'busy classification', file: store, from: 'if ((error as { errno?: number })?.errno === 5) throw new A2AInboxNotReadyError()', to: 'if (false) throw new A2AInboxNotReadyError()', test: 'concurrent writer returns not-ready', suite: storage },
  { name: 'foreign database error refusal', file: store, from: 'if ((error as { errno?: number })?.errno === 5) throw new A2AInboxNotReadyError()', to: 'if (true) throw new A2AInboxNotReadyError()', test: 'zero-change normalization', suite: storage },
  { name: 'approval control exclusion', file: store, from: "AND (body_schema IS NULL OR body_schema != 'codex.approval.decision.v1')", to: '', test: 'expired and typed', suite: storage },
  { name: 'empty thread refusal', file: store, from: "|| !thread || thread.length > A2A_THREAD_MAX_LENGTH", to: '|| thread.length > A2A_THREAD_MAX_LENGTH', test: 'durable query uses oldest', suite: storage },
  { name: 'limit refusal', file: store, from: '|| !Number.isInteger(limit) || limit < 1 || limit > MAX_LIMIT', to: '|| false', test: 'durable query uses oldest', suite: storage },
  { name: 'body key compatibility', file: gateway, from: 'if (job.threadKey!.length > A2A_THREAD_MAX_LENGTH)', to: 'if (false)', test: 'valid long body thread key' },
  { name: 'carrier limit compatibility', file: gateway, from: 'Math.min(PEER_INBOX_MAX, A2A_INBOX_MAX_LIMIT)', to: 'PEER_INBOX_MAX', test: 'legacy inbox count' },
  { name: 'read error projection', file: gateway, from: "try { messages = await a2a.pendingThreadMessages(job.threadKey!, batchLimit, job.signal) }\n  catch { throw new Error('peer_inbox_read_failed') }", to: 'messages = await a2a.pendingThreadMessages(job.threadKey!, batchLimit, job.signal)', test: 'inbox read errors never expose' },
  { name: 'owner cleanup', file: gateway, from: 'if (peerInboxJobs.get(job_id) === inboxJob) peerInboxJobs.delete(job_id)', to: '', test: 'a finished job releases its thread' },
  { name: 'returned page bound', file: gateway, from: '|| messages.length > batchLimit', to: '', test: 'an oversized durable page' },
  { name: 'steering response identity', file: gateway, from: "if (result?.turnId && result.turnId !== active.turnId) throw new Error('peer_inbox_turn_mismatch')", to: '', test: 'a foreign steering response' },
  { name: 'active job identity', file: gateway, from: "async steerJobTurn(jobId: string, text: string): Promise<boolean> {\n    const active = this.jobTurns.get(jobId)", to: "async steerJobTurn(jobId: string, text: string): Promise<boolean> {\n    const active = this.jobTurns.values().next().value", test: 'two running jobs consume' },
  { name: 'expected turn identity', file: gateway, from: 'threadId: active.threadId, expectedTurnId: active.turnId, input:', to: "threadId: active.threadId, expectedTurnId: '', input:", test: 'two running jobs consume' },
  { name: 'closed turn refusal', file: gateway, from: '|| active.acceptingInput !== true', to: '', test: 'terminal notification closes input' },
  { name: 'cancelled turn refusal', file: gateway, from: '|| active.cancelled || active.signal?.aborted) return false', to: ') return false', test: 'cancelled turn refuses direct advisory input' },
  { name: 'ready input wake', file: gateway, from: '      if (!cancelled()) opts.onReady?.()', to: '', test: 'input during turn/start waits' },
  { name: 'unique owner', file: gateway, from: '&& [...peerInboxJobs.values()].filter(candidate => candidate.threadKey === job.threadKey).length === 1', to: '', test: 'ambiguous thread ownership' },
  { name: 'current job instance', file: gateway, from: 'peerInboxJobs.get(job.jobId) === job', to: 'true', test: 'a replaced job instance' },
  { name: 'owner recheck after read', file: gateway, from: 'if (!job.ready || !ownsPeerInbox(job)) break', to: 'if (!job.ready) break', test: 'ownership lost after an awaited read|initial input rechecks' },
  { name: 'row thread refusal', file: gateway, from: 'message.thread !== job.threadKey || ', to: '', test: 'a malformed thread row' },
  { name: 'row type refusal', file: gateway, from: "!['msg', 'reply'].includes(message.type as string) || ", to: '', test: 'a malformed type row' },
  { name: 'row id type refusal', file: gateway, from: "typeof message.id !== 'string'\n      || ", to: '', test: 'a malformed id-type row' },
  { name: 'row empty id refusal', file: gateway, from: '!message.id || ', to: '', test: 'a malformed id row' },
  { name: 'row body refusal', file: gateway, from: "typeof message.body !== 'string' || ", to: '', test: 'a malformed body row' },
  { name: 'row handled refusal', file: gateway, from: '|| message.handled !== false', to: '', test: 'a malformed handled row' },
  { name: 'ack success requirement', file: gateway, from: "result?.isError || value?.ok !== true", to: 'result?.isError', test: 'ack not-ok' },
  { name: 'ack error flag', file: gateway, from: "result?.isError || value?.ok !== true", to: 'value?.ok !== true', test: 'ack error-flag' },
  { name: 'ack exact id', file: gateway, from: 'result.message?.id !== event.id || ', to: '', test: 'ack wrong-id' },
  { name: 'ack handled confirmation', file: gateway, from: '|| result.message?.handled !== true', to: '', test: 'ack not-handled' },
  { name: 'no foreign cancel', file: gateway, from: 'owner?.has(from) === true && ', to: '', test: 'a foreign cancellation reaches' },
  { name: 'typed approval identity', file: gateway, from: 'const r = pendingApprovals.get(parsed.approval_id)', to: 'const r = pendingApprovals.values().next().value', test: 'typed approval decisions resolve' },
  { name: 'heartbeat envelope isolation', file: gateway,
    from: "`Heartbeat message from ${String(attrs.from ?? 'unknown')}:\\n${content}`",
    to: "`Heartbeat message from ${String(attrs.from ?? 'unknown')}:\\n${content}` + peerInboxResult(await a2a.callTool('a2a-inbox-messages', { action: 'list' })).messages.map((m: any) => m.body).join('\\n')",
    test: 'heartbeat wake receives only its own envelope' },
  { name: 'active heartbeat owner', file: gateway, from: 'isHeartbeatCheckAttrs(attrs) && !routed', to: 'isHeartbeatCheckAttrs(attrs)', test: 'a heartbeat for an active thread reaches' },
  { name: 'realtime owner', file: gateway, from: "if (access === 'owned') return session\n  log(`REALTIME-REFUSE", to: "if (session) return session\n  log(`REALTIME-REFUSE", test: 'codex.turn.steer.v1 selects' },
  { name: 'HTTP owner', file: gateway, from: "if (access === 'owned') return session\n  log(`HTTP-REALTIME-REFUSE", to: "if (session) return session\n  log(`HTTP-REALTIME-REFUSE", test: 'HTTP session events isolate' },
  { name: 'all-job cancellation registration', file: gateway, from: '  registerBatchJobControl(job_id, jobRuntime)', to: '  if (reviewSelection.selected) registerBatchJobControl(job_id, jobRuntime)', test: 'owner cancellation during real initial metadata backfill' },
  { name: 'job cancellation abort', file: gateway, from: '    jobAbort.abort()', to: '', test: 'owner cancellation during real initial metadata backfill' },
  { name: 'reader cancellation signal forwarding', file: gateway, from: 'a2a.pendingThreadMessages(job.threadKey!, batchLimit, job.signal)', to: 'a2a.pendingThreadMessages(job.threadKey!, batchLimit)', test: 'owner cancellation during real initial metadata backfill' },
  { name: 'reader abort before opening storage', file: channel, from: "    signal?.throwIfAborted()\n    if (this.stopped) throw new Error('pending_thread_reader_stopped')", to: "    if (this.stopped) throw new Error('pending_thread_reader_stopped')", test: 'pre-aborted thread reader', suite: storage },
  { name: 'reader abort between durable steps', file: channel, from: '    for (;;) {\n      signal?.throwIfAborted()', to: '    for (;;) {', test: 'owner cancellation during real initial metadata backfill' },
  { name: 'cancelled acknowledgement after transport wait', file: channel, from: "    signal?.throwIfAborted()\n    const row = action === 'read'", to: "    const row = action === 'read'", test: 'cancellation during initial-ack' },
  { name: 'ack cancellation forwarding', file: gateway, from: 'job.signal ? { signal: job.signal, beforePublish: async () => {} } : undefined', to: 'undefined', test: 'cancellation during initial-ack' },
  { name: 'turn handoff abort guard', file: gateway, from: '      if (cancelled()) {\n        return { text:', to: '      if (false) {\n        return { text:', test: 'owner cancellation before-start' },
  { name: 'exact cancel signal instance', file: gateway, from: '|| (expectedSignal && active.signal !== expectedSignal)', to: '', test: 'stale cancellation and cleanup' },
  { name: 'current cancel control instance', file: gateway, from: 'activeJobRuntimes.get(job_id) !== jobRuntime || ', to: '', test: 'old cleanup preserves replacement' },
  { name: 'turn cleanup instance', file: gateway, from: 'opts.jobId && this.jobTurns.get(opts.jobId) === active) this.jobTurns.delete', to: 'opts.jobId) this.jobTurns.delete', test: 'old cleanup preserves replacement' },
  { name: 'turn replacement refusal', file: gateway, from: '|| (!!opts.jobId && this.jobTurns.get(opts.jobId) !== active)', to: '', test: 'old cleanup preserves replacement' },
  { name: 'duplicate turn invocation refusal', file: gateway, from: "    if (opts.jobId && this.jobTurns.has(opts.jobId)) throw new Error('job_instance_conflict')", to: '', test: 'concurrent invocations cannot replace' },
  { name: 'post-steer cancellation recheck', file: gateway, from: 'return this.jobTurns.get(jobId) === active && !active.cancelled && !active.signal?.aborted', to: 'return true', test: 'cancellation during active-steer' },
  { name: 'control cleanup instance', file: gateway, from: 'if (activeJobRuntimes.get(job_id) === jobRuntime) activeJobRuntimes.delete(job_id)', to: 'activeJobRuntimes.delete(job_id)', test: 'old cleanup preserves replacement' },
  { name: 'owner cleanup instance', file: gateway, from: 'if (activeJobOwners.get(job_id) === jobOwners) activeJobOwners.delete(job_id)', to: 'activeJobOwners.delete(job_id)', test: 'old cleanup preserves replacement' },

  { name: 'model cancellation signal forwarding', file: gateway, from: 'cyberAccessProgram: reviewSelection.program, signal: jobAbort.signal,', to: 'cyberAccessProgram: reviewSelection.program,', test: 'owner cancellation settings|late followup preparation' },
  { name: 'one interrupt per accepted cancellation', file: gateway, from: '    if (jobCancelled) return true', to: '', test: 'cancelled turn refuses direct advisory input' },

  {"name": "budget producer preparation control", "file": "codex_gateway.ts", "from": "const stopped = expected.requestStop('budget')", "to": "const stopped = false", "test": "stop producer budget at before-read", "assertionOnly": true},
  {"name": "lease producer preparation control", "file": "codex_gateway.ts", "from": "  control?.requestStop('lease')", "to": "", "test": "stop producer lease at before-read", "assertionOnly": true},
  {"name": "shutdown producer preparation control", "file": "codex_gateway.ts", "from": "async function shutdownCodexGateway(): Promise<void> {\n  stopBatchJobs('shutdown')", "to": "async function shutdownCodexGateway(): Promise<void> {", "test": "stop producer shutdown at before-read", "assertionOnly": true},
  {"name": "runtime exit producer preparation control", "file": "codex_gateway.ts", "from": "function handleCodexRuntimeExit(code: number | null): void {\n  stopBatchJobs('runtime')", "to": "function handleCodexRuntimeExit(code: number | null): void {", "test": "stop producer runtime-exit at before-read", "assertionOnly": true},
  {"name": "bus producer preparation control", "file": "codex_gateway.ts", "from": "function exitForBusRestart(reason: string): void {\n  stopBatchJobs('bus')", "to": "function exitForBusRestart(reason: string): void {", "test": "stop producer bus at before-read", "assertionOnly": true},
  {"name": "wedged producer preparation control", "file": "codex_gateway.ts", "from": "function restartWedgedCodexRuntime(reason: string): void {\n  stopBatchJobs('runtime')", "to": "function restartWedgedCodexRuntime(reason: string): void {", "test": "stop producer wedged at before-read", "assertionOnly": true},
  {"name": "replacement producer preparation control", "file": "codex_gateway.ts", "from": "  activeJobRuntimes.get(jobId)?.requestStop('replaced')", "to": "", "test": "stop producer replacement at before-read", "assertionOnly": true},
  {"name": "channel stop producer preparation control", "file": "src/transport/a2a-channel.ts", "from": "      void this.interruptRegisteredJob(interrupt, 'shutdown')", "to": "", "test": "stop producer channel at before-read", "assertionOnly": true},
  {"name": "process stop producer preparation control", "file": "codex_gateway.ts", "from": "  stop() { this.opts?.onStopping?.();", "to": "  stop() {", "test": "native runtime stop closes", "assertionOnly": true},
  {"name": "lease process stop producer preparation control", "file": "codex_gateway.ts", "from": "  stopForLeaseLoss() { this.opts?.onStopping?.();", "to": "  stopForLeaseLoss() {", "test": "native runtime stopForLeaseLoss closes", "assertionOnly": true},
  {"name": "timeout process kill preparation control", "file": "codex_gateway.ts", "from": "          this.opts?.onStopping?.()\n          try { this.proc.kill() }", "to": "          try { this.proc.kill() }", "test": "a timeout that kills the native runtime", "assertionOnly": true},
  {"name": "budget terminal cause", "file": "codex_gateway.ts", "from": "jobStopCause === 'budget' || jobStopCause === 'timeout'", "to": "jobStopCause === 'timeout'", "test": "stop producer budget at before-read", "assertionOnly": true},
  {"name": "budget terminal error class", "file": "codex_gateway.ts", "from": "jobStopCause === 'budget' ? 'job_budget_exceeded'", "to": "jobStopCause === 'budget' ? 'usage_limit'", "test": "stop producer budget at before-read", "assertionOnly": true},
  {"name": "job cause capture", "file": "codex_gateway.ts", "from": "    jobStopCause = cause", "to": "", "test": "stop producer budget at before-read", "assertionOnly": true},
  {"name": "interruption outcome before provider classification", "file": "codex_gateway.ts", "from": "    if (jobStopCause) { await finishStoppedJob(); return }", "to": "", "test": "stop producer budget at handoff", "assertionOnly": true},
  {"name": "interruption outcome after failed read", "file": "codex_gateway.ts", "from": "if (jobCancelled && !jobCommitted) {", "to": "if (false) {", "test": "stop producer budget at read-failure", "assertionOnly": true},
  {"name": "stale timeout callback refusal", "file": "codex_gateway.ts", "from": "    if (!jobRuntime.requestStop('timeout')) return Promise.resolve(false)", "to": "    jobRuntime.requestStop('timeout')", "test": "turn timeout uses the same controller", "assertionOnly": true},
  {"name": "native deadline control callback", "file": "codex_gateway.ts", "from": "if (opts.onTimeout) {", "to": "if (false) {", "test": "an actual native turn deadline", "assertionOnly": true},
  {"name": "local deadline control callback", "file": "codex_gateway.ts", "from": "if (cause === 'timeout') { stopTimeoutMs = reviewPolicy.fallback!.timeout_ms; jobRuntime.requestStop('timeout') }", "to": "", "test": "review fallback time budget", "assertionOnly": true, "suite": "tests/codex_security_review_gateway.test.ts"},
  {"name": "local deadline cause propagation", "file": "src/codex/codex_security_review.ts", "from": "expired = true; stop('timeout');", "to": "expired = true; stop();", "test": "review fallback time budget", "assertionOnly": true, "suite": "tests/codex_security_review_gateway.test.ts"},
  {"name": "registered interruption cleanup", "file": "codex_gateway.ts", "from": "      unregisterInterruption()", "to": "", "test": "stop producer budget at backfill", "assertionOnly": true},
  {"name": "channel replaced registration stop", "file": "src/transport/a2a-channel.ts", "from": "if (previous && previous !== interrupt) void this.interruptRegisteredJob(previous, 'replaced')", "to": "", "test": "channel stop registrations preserve", "assertionOnly": true, "suite": "tests/codex_job_inbox_store.test.ts"},
  {"name": "closed channel registration refusal", "file": "src/transport/a2a-channel.ts", "from": "if (this.stopped) void this.interruptRegisteredJob(interrupt, 'shutdown')", "to": "", "test": "channel stop registrations preserve", "assertionOnly": true, "suite": "tests/codex_job_inbox_store.test.ts"},
  {"name": "registration cleanup exact identity", "file": "src/transport/a2a-channel.ts", "from": "if (this.jobInterruptions.get(jobId) === interrupt) this.jobInterruptions.delete(jobId)", "to": "this.jobInterruptions.delete(jobId)", "test": "channel stop registrations preserve", "assertionOnly": true, "suite": "tests/codex_job_inbox_store.test.ts"},
  {"name": "channel registry cleanup", "file": "src/transport/a2a-channel.ts", "from": "    this.jobInterruptions.clear()", "to": "", "test": "channel stop registrations preserve", "assertionOnly": true, "suite": "tests/codex_job_inbox_store.test.ts"},
  {"name": "budget candidate instance", "file": "src/transport/a2a-channel.ts", "from": "      if (this.jobInterruptions.get(job.jobId) !== interrupt) continue", "to": "", "test": "budget scans capture every stop target", "assertionOnly": true, "suite": "tests/worker_self_heal_channel.test.ts"},
  {"name": "registered stop prevents release fallback", "file": "src/transport/a2a-channel.ts", "from": "if (!interrupt && !this.onWorkerJobBudgetExceeded && !this.onWorkerRuntimeWedged)", "to": "if (!this.onWorkerJobBudgetExceeded && !this.onWorkerRuntimeWedged)", "test": "registered batch budget stops", "assertionOnly": true, "suite": "tests/worker_self_heal_channel.test.ts"},
  {"name": "budget stops before notice await", "file": "src/transport/a2a-channel.ts", "from": "const stopping = interrupt ? this.interruptRegisteredJob(interrupt, 'budget', terminalReady) : undefined", "to": "const stopping = undefined", "test": "a stale captured budget callback", "assertionOnly": true},
  {"name": "budget terminal waits for notice settlement", "file": "codex_gateway.ts", "from": "    if (jobStopCause === 'budget') await jobRuntime.terminalReady", "to": "", "test": "a stale captured budget callback", "assertionOnly": true},
  {"name": "legacy budget cannot select replacement", "file": "src/transport/a2a-channel.ts", "from": "else if (!this.jobInterruptions.has(job.jobId)) await this.onWorkerJobBudgetExceeded?.(job.jobId)", "to": "else await this.onWorkerJobBudgetExceeded?.(job.jobId)", "test": "a legacy budget callback cannot select", "assertionOnly": true, "suite": "tests/worker_self_heal_channel.test.ts"},
  {"name": "lease loss exact instance before entry", "file": "codex_gateway.ts", "from": "  if (!isCurrent()) return", "to": "", "test": "stale lease-loss callbacks refuse", "assertionOnly": true},
  {"name": "lease grace exact instance after wait", "file": "codex_gateway.ts", "from": "if (!cancelled && isCurrent() && (!control || activeJobRuntimes.get(jobId) === control))", "to": "if (!cancelled)", "test": "stale lease grace timers", "assertionOnly": true},
  {"name": "lease renewal timer instance", "file": "src/workers/worker_cwd_lease.ts", "from": "if (this.jobs.get(lease.jobId) === lease) void this.renew(lease.jobId)", "to": "void this.renew(lease.jobId)", "test": "queued lease renewal and confirmation timers", "assertionOnly": true, "suite": "tests/worker_concurrency_review.test.ts"},
  {"name": "lease confirmation timer instance", "file": "src/workers/worker_cwd_lease.ts", "from": "if (this.jobs.get(lease.jobId) === lease) void this.confirmStopped(lease.jobId)", "to": "void this.confirmStopped(lease.jobId)", "test": "queued lease renewal and confirmation timers", "assertionOnly": true, "suite": "tests/worker_concurrency_review.test.ts"},
  {"name": "deferred lease loss instance", "file": "src/workers/worker_cwd_lease.ts", "from": "      if (isCurrent()) return this.options.onLost?.", "to": "      return this.options.onLost?.", "test": "deferred lease loss checks", "assertionOnly": true, "suite": "tests/worker_concurrency_review.test.ts"},
  {"name": "lease loss carries identity predicate", "file": "src/workers/worker_cwd_lease.ts", "from": "Math.max(0, lease.expiresAt - this.now()), isCurrent)", "to": "Math.max(0, lease.expiresAt - this.now()))", "test": "an accepted lease-loss callback", "assertionOnly": true, "suite": "tests/worker_concurrency_review.test.ts"},
  {"name": "rejected stop log privacy", "file": "src/transport/a2a-channel.ts", "from": "log('warn', 'worker_job_stop_failed'); return false", "to": "log('warn', 'worker_job_stop_failed', { detail: 'synthetic-private-stop' }); return false", "test": "registered stop failures log fixed markers", "assertionOnly": true, "suite": "tests/codex_job_inbox_store.test.ts"},
  {"name": "synchronous stop log privacy", "file": "src/transport/a2a-channel.ts", "from": "catch { log('warn', 'worker_job_stop_failed'); return Promise.resolve(false) }", "to": "catch { log('warn', 'worker_job_stop_failed', { detail: 'synthetic-private-stop' }); return Promise.resolve(false) }", "test": "registered stop failures log fixed markers", "assertionOnly": true, "suite": "tests/codex_job_inbox_store.test.ts"},
  { name: 'stale lease cannot schedule confirmation', file: 'src/workers/worker_cwd_lease.ts', from: '  private scheduleStopReconciliation(lease: SharedLease): void {\n    if (this.jobs.get(lease.jobId) !== lease) return', to: '  private scheduleStopReconciliation(lease: SharedLease): void {', test: 'a released lease cannot schedule another', suite: 'tests/worker_concurrency_review.test.ts', assertionOnly: true },

  { name: 'owner stop requires preparation control', file: gateway, from: 'await activeJobRuntimes.get(cancelJobId)?.cancelJob(cancelJobId)', to: 'await (activeJobRuntimes.get(cancelJobId) ?? codex).cancelJob(cancelJobId)', test: 'owner stop refuses missing preparation control', assertionOnly: true },

  { name: 'settled budget candidate refusal', file: channel, from: '      if (!lifecycle.isActive(job.jobId)) continue', to: '', test: 'a settled budget candidate cannot restart', suite: 'tests/worker_self_heal_channel.test.ts', assertionOnly: true },

]

let killed = 0
for (const mutant of mutants) {
  const original = readFileSync(mutant.file, 'utf8')
  if (!original.includes(mutant.from)) throw new Error(`mutant_target_missing:${mutant.name}`)
  try {
    let changed = original.replace(mutant.from, mutant.to)
    // Removing a partial-index predicate needs a normal query plan. Keep the semantic mutant executable.
    if (['handled exclusion', 'job request exclusion', 'approval control exclusion'].includes(mutant.name)) changed = changed.replaceAll(/INDEXED BY a2a_inbox_pending_thread[^\s`]+/g, '')
    if (mutant.name === 'owner recheck after read') changed = changed.replace('if (!ownsPeerInbox(job)) return []', '')
    if (['control cleanup instance', 'owner cleanup instance', 'model cancellation signal forwarding'].includes(mutant.name)) changed = original.replaceAll(mutant.from, mutant.to)
    writeFileSync(mutant.file, changed)
    const child = Bun.spawn([process.execPath, 'test', '--timeout', '10000', '--test-name-pattern', mutant.test, mutant.suite ?? routing], {
      stdout: 'pipe', stderr: 'pipe',
    })
    const timer = setTimeout(() => child.kill(), 25000)
    const [out, err, code] = await Promise.all([new Response(child.stdout).text(), new Response(child.stderr).text(), child.exited])
    clearTimeout(timer)
    const output = out + err
    if (code === 0 || (mutant.assertionOnly && !output.includes('expect(received)')) || !output.includes('(fail)') || !(output.includes('expect(received)') || output.includes('fixture_wait_timeout:'))) {
      // An import, SQL binding or syntax error is not a contract failure.
      throw new Error(`mutant_not_proved:${mutant.name}\n${output.slice(-2000)}`)
    }
    killed++
    console.log(`KILLED ${killed}/${mutants.length} ${mutant.name} -> ${mutant.test}`)
  } finally { writeFileSync(mutant.file, original) }
}
console.log(`MUTANTS_RESULT killed=${killed} total=${mutants.length}`)
