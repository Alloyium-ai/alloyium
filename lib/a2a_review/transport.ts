import { buildClaimCheckedInput, delBlob, getBlob, isCanonicalInputBlobKey, type BlobRedis } from '../../src/transport/output_transport.ts'

export interface ReviewBus {
  call(name: string, args: Record<string, unknown>, timeoutMs: number): Promise<Record<string, any>>
}
const agentId = (s: unknown): s is string => typeof s === 'string' && /^[a-z0-9-]{1,64}$/.test(s)

/** Discover an idle, admitted Codex worker from full presence records. */
export async function selectGateway(bus: ReviewBus, target: string, timeoutMs: number): Promise<string> {
  if (target !== 'any') {
    if (!agentId(target)) throw new Error('invalid gateway id')
    return target
  }
  const roster = await bus.call('a2a_peers', {}, timeoutMs)
  if (!Array.isArray(roster.peers) || roster.peers.length > 10000) throw new Error('invalid peer roster')
  const ids = roster.peers.map(p => p.id).filter(agentId).sort()
  for (let i = 0; i < ids.length; i += 16) {
    const detail = await bus.call('a2a_peer_detail', { agent_ids: ids.slice(i, i + 16) }, timeoutMs)
    const peer = detail.peers?.find((p: any) => p.execution_policy?.provider === 'codex' && p.can_accept_jobs === true)
    if (peer && agentId(peer.id)) return peer.id
  }
  throw new Error('no available Codex gateway')
}

/** Dispatch one job and correlate authenticated admission/terminal replies. */
export async function requestReview(bus: ReviewBus, opts: {
  requester: string; gateway: string; jobId: string; input: string; timeoutMs: number; redis?: BlobRedis
}): Promise<{ gateway: string; output: string }> {
  if (!agentId(opts.requester) || !/^[a-z0-9-]{1,128}$/.test(opts.jobId)) throw new Error('invalid requester or job id')
  if (!Number.isSafeInteger(opts.timeoutMs) || opts.timeoutMs < 1 || opts.timeoutMs > 7_200_000) throw new Error('invalid timeout')
  const deadline = Date.now() + opts.timeoutMs
  const remaining = () => {
    const ms = deadline - Date.now()
    if (ms <= 0) throw new Error('review timeout; remote work may still be running')
    return ms
  }
  let timer: ReturnType<typeof setTimeout> | undefined
  const run = async () => {
    const gateway = await selectGateway(bus, opts.gateway, remaining())
    const wrap = (text: string, extra?: Record<string, unknown>) => ({
      schema: 'codex.job.request.v1', job_id: opts.jobId, reply_to: opts.requester,
      input: [{ type: 'text', text }], thread_key: `review-${opts.jobId}`,
      sandbox: 'danger-full-access', approval_policy: 'never', ...extra,
      // Budget and cwd omitted intentionally: the gateway's configured defaults apply.
    })
    let body: unknown = wrap(opts.input), ref: string | null = null
    if (opts.redis) ({ body, ref } = await buildClaimCheckedInput(opts.redis, opts.input, 8000, wrap))
    if (Buffer.byteLength(JSON.stringify(body)) > 8000) throw new Error('review input requires Redis claim-check')
    {
      const sent = await bus.call('a2a_send', { to: gateway, type: 'request', body: JSON.stringify(body), ttl_ms: Math.max(1000, opts.timeoutMs) }, remaining())
      if (sent.ok !== true) throw new Error('review dispatch refused')
    }
    // A transport error is ambiguous: the input blob's TTL reclaims it.
    // Never delete a possibly delivered job's input or interrupt its worker.
    let accepted = false
    let completion: Record<string, any> | undefined
    const seen = new Set<string>()
    for (;;) {
      const page = await bus.call('a2a-inbox-messages', { action: 'list', from: gateway, type: 'reply', job_id: opts.jobId, limit: 200 }, remaining())
      if (!Array.isArray(page.messages) || page.messages.length > 200 || page.next_cursor) throw new Error('invalid or excessive review replies')
      const replies: Record<string, any>[] = []
      for (const m of page.messages) {
        if (m.from !== gateway || m.type !== 'reply' || typeof m.id !== 'string' || seen.has(m.id)) continue
        let reply: any
        try { reply = JSON.parse(m.body) } catch { continue }
        if (reply?.job_id !== opts.jobId) continue
        seen.add(m.id)
        replies.push(reply)
      }
      // The durable inbox may return newest first; admission must precede terminals logically.
      if (replies.some(r => r.schema === 'codex.job.accepted.v1')) accepted = true
      for (const r of replies) {
        if (r.schema === 'codex.job.rejected.v1') throw new Error('review job rejected by gateway')
        if (r.schema === 'codex.job.failed.v1') throw new Error('review job failed on gateway')
        if (r.schema === 'codex.job.completed.v1') completion ??= r
      }
      // Completion can persist before an admission retry reaches the durable inbox.
      // Keep it pending across polls; only confirmed admission permits a result.
      if (accepted && completion) {
        const r = completion
        if (r.truncated === true) throw new Error('truncated review result')
        let output = r.output
        if (r.result_ref !== undefined) {
          if (!opts.redis || !isCanonicalInputBlobKey(r.result_ref) || !/^[0-9a-f]{64}$/.test(r.sha256)
            || !Number.isSafeInteger(r.len) || r.len < 0 || r.len > 4 * 1024 * 1024) throw new Error('invalid review result reference')
          const blob = await getBlob(opts.redis, r)
          if (!blob.ok) throw new Error('review result blob unavailable or invalid')
          output = blob.text
        } else if (r.output_preview === true) throw new Error('incomplete review result')
        if (typeof output !== 'string' || !output.trim()) throw new Error('empty review output')
        if (ref && opts.redis) await delBlob(opts.redis, ref)
        return { gateway, output }
      }
      await new Promise(resolve => setTimeout(resolve, Math.min(250, remaining())))
    }
  }
  try {
    return await Promise.race([run(), new Promise<never>((_, reject) => {
      timer = setTimeout(() => reject(new Error('review timeout; remote work may still be running')), opts.timeoutMs)
    })])
  } finally { if (timer) clearTimeout(timer) }
}
