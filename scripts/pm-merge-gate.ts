import { lstatSync, readFileSync } from 'node:fs'
import { runtimePmContracts, legacyMergeContract } from '../src/agents/pm_runtime_config.ts'
import { runtimeConfigResolverFromRedis } from '../src/runtime/runtime_config_consumer.ts'
import { createResilientRedis } from '../src/transport/redis_client.ts'

export const defaultContract = legacyMergeContract

type Contract = typeof defaultContract
type Request = { repository: string; pr: number; head: string; base: string; codeReview: number; securityReview: number }
type Api = (method: string, path: string, body?: unknown) => Promise<any>
const refuse = (condition: unknown, reason: string): void => { if (!condition) throw new Error(reason) }

/** This broker runs on the host. It never supplies merge credentials to a PM runtime. */
export async function pmMergeGate(request: Request, api: Api, contract: Contract = defaultContract, execute = false) {
  const owner = request.repository.split('/')[0]
  refuse(/^[A-Za-z0-9_.-]+\/[A-Za-z0-9_.-]+$/.test(request.repository) && contract.repository_owners.includes(owner), 'repository_outside_contract')
  refuse(Number.isSafeInteger(request.pr) && request.pr > 0 && /^[a-f0-9]{40}$/.test(request.head), 'invalid_merge_request')
  refuse(contract.base_prefixes.some(prefix => request.base.startsWith(prefix)), 'base_outside_contract')
  refuse(request.codeReview !== request.securityReview, 'distinct_reviews_required')
  const root = `/repos/${request.repository}`
  const actor = await api('GET', '/user')
  refuse(actor.login === contract.merge_actor && actor.is_admin !== true, 'merge_actor_mismatch')
  const pr = await api('GET', `${root}/pulls/${request.pr}`)
  const assertPr = (current: any) => {
    refuse(current.state === 'open' && !current.merged && !current.draft && !current.work_in_progress, 'pr_not_open')
    refuse(current.head?.sha === request.head && current.base?.ref === request.base, 'head_or_base_changed')
    refuse(current.base?.repo?.full_name === request.repository, 'base_repository_mismatch')
    refuse(/^[a-f0-9]{40}$/.test(current.base?.sha ?? ''), 'base_sha_missing')
  }
  assertPr(pr)
  const all: any[] = []
  const seen = new Set<number>()
  for (let page = 1; ; page++) {
    refuse(page <= contract.max_review_pages, 'review_pagination_limit')
    const batch = await api('GET', `${root}/pulls/${request.pr}/reviews?limit=${contract.review_page_size}&page=${page}`)
    refuse(Array.isArray(batch), 'review_page_invalid')
    if (!batch.length) break
    for (const review of batch) {
      refuse(Number.isSafeInteger(review.id) && !seen.has(review.id), 'review_pagination_stalled')
      seen.add(review.id); all.push(review)
    }
  }
  const approval = (reviewId: number, role: 'code' | 'security') => {
    const review = all.find((entry: any) => entry.id === reviewId)
    refuse(review?.state === 'APPROVED' && !review?.dismissed && review?.commit_id === request.head, 'approval_not_current')
    const login = review.user?.login
    refuse(contract.reviewer_logins[role].includes(login), 'reviewer_role_mismatch')
    refuse(login !== pr.user?.login && login !== actor.login, 'reviewer_not_independent')
    refuse(!all.some((entry: any) => entry.user?.login === login && entry.id > review.id &&
      !entry.dismissed && ['REQUEST_CHANGES', 'APPROVED'].includes(entry.state)), 'selected_review_superseded')
    return login
  }
  const code = approval(request.codeReview, 'code')
  const security = approval(request.securityReview, 'security')
  refuse(code !== security, 'distinct_reviewer_identities_required')
  const latest = new Map<string, any>()
  for (const review of all) {
    if (review.dismissed || !['REQUEST_CHANGES', 'APPROVED'].includes(review.state)) continue
    if (!latest.has(review.user?.login) || latest.get(review.user?.login).id < review.id) latest.set(review.user?.login, review)
  }
  refuse(![...latest.values()].some(review => review.state === 'REQUEST_CHANGES'), 'blocking_review')
  const status = await api('GET', `${root}/commits/${request.head}/status`)
  refuse(status.state === 'success', 'ci_not_green')
  for (const context of contract.required_contexts) {
    refuse(status.statuses?.some((entry: any) => entry.context === context && entry.status === 'success'), 'required_ci_context_missing')
  }
  refuse(status.statuses?.every((entry: any) => entry.status === 'success'), 'ci_context_not_green')
  const current = await api('GET', `${root}/pulls/${request.pr}`)
  assertPr(current)
  // Native execution has a separate reviewed owner and CI proof contract.
  refuse(!execute, 'native_execution_requires_owner_and_ci_proof')
  return { ok: true, checked: true, merged: false, execution_available: false,
    blocked_control: 'native_execution_requires_owner_and_ci_proof', head: request.head, base: request.base }

}

if (import.meta.main) {
  try {
    const file = process.env.FORGEJO_ORCHESTRATOR_TOKEN_PATH
    if (!file) throw new Error('host_merge_credential_required')
    const info = lstatSync(file)
    if (!info.isFile() || info.isSymbolicLink() || (info.mode & 0o077) || info.uid !== process.getuid?.()) throw new Error('host_merge_credential_custody_invalid')
    const token = readFileSync(file, 'utf8').trim()
    const base = process.env.FORGEJO_URL?.replace(/\/$/, '')
    if (!base || !token) throw new Error('host_merge_configuration_required')
    const api: Api = async (method, path, body) => {
      const response = await fetch(`${base}/api/v1${path}`, { method, redirect: 'error',
        headers: { Authorization: `token ${token}`, 'Content-Type': 'application/json' },
        body: body === undefined ? undefined : JSON.stringify(body), signal: AbortSignal.timeout(Number(process.env.PM_MERGE_API_TIMEOUT_MS ?? 10000)) })
      if (!response.ok) throw new Error(`forgejo_http_${response.status}`)
      const text = await response.text()
      return text.trim() ? JSON.parse(text) : null
    }
    const request = JSON.parse(readFileSync(process.argv[2], 'utf8'))
    if (!process.env.A2A_AGENT_ID) throw new Error('host_merge_identity_required')
    if (!process.env.REDIS_URL) throw new Error('host_merge_configuration_required')
    const redis = createResilientRedis(process.env.REDIS_URL, { label: 'pm-merge-gate' })
    let contract: Contract
    try { contract = (await runtimePmContracts(runtimeConfigResolverFromRedis(redis), process.env.A2A_AGENT_ID)).merge }
    finally { redis.close() }
    console.log(JSON.stringify(await pmMergeGate(request, api, contract, process.argv.includes('--execute'))))
  } catch (error) {
    console.log(JSON.stringify({ ok: false, error: error instanceof Error ? error.message : 'merge_gate_failed' }))
    process.exitCode = 1
  }
}
