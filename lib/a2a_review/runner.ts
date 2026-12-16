import { randomBytes, randomUUID } from 'node:crypto'
import { buildReviewJob, type ReviewContext } from './contract.ts'
import { parseVerdict } from './verdict.ts'
import { requestReview, type ReviewBus } from './transport.ts'
import { postReview, type ForgejoApi } from './post.ts'
import { boundedStore } from './store.ts'
import type { BlobRedis } from '../../src/transport/output_transport.ts'

/** Run one requester review. The role credential is loaded only after bus work ends. */
export async function runReview(c: ReviewContext, opts: {
  requester: string; gateway: string; timeoutMs: number; dryRun: boolean
}, deps: { bus: ReviewBus; redis: BlobRedis; api: () => ForgejoApi }) {
  const store = boundedStore(deps.redis)
  const nonce = randomBytes(16).toString('hex')
  const jobId = `review-${randomUUID()}`
  const input = buildReviewJob(c, nonce)
  const reply = await requestReview(deps.bus, { ...opts, jobId, input, redis: store })
  const result = parseVerdict(reply.output, nonce, c.head)
  // A NON-BLOCKING finding is valid review evidence (operator rule). It is posted in the
  // review body like any other finding; only BLOCKING findings forbid APPROVED, which
  // downgradeApproval enforces. Discarding the review here loses the audit trail.
  let posted: Awaited<ReturnType<typeof postReview>> | null = null
  if (!opts.dryRun) {
    // Serialize all requester processes for this repo/PR/head/role, then repeat the API
    // history check inside the lock. A crash expires the lease; no force-delete path.
    const key = `alloyium:a2a:review-post:${c.repo}:${c.pr}:${c.head}:${c.role}`
    const owner = randomUUID()
    const locked = await store.send('SET', [key, owner, 'NX', 'EX', '7200'])
    if (locked !== 'OK') throw new Error('review posting already in progress; retry later')
    try { posted = await postReview(deps.api(), c, result) }
    finally {
      await store.send('EVAL', ["if redis.call('GET',KEYS[1]) == ARGV[1] then return redis.call('DEL',KEYS[1]) end return 0", '1', key, owner])
    }
  }
  return { job_id: jobId, gateway: reply.gateway, repo: c.repo, pr: c.pr, role: c.role, frozen_head: c.head, dry_run: opts.dryRun, result, posted }
}
