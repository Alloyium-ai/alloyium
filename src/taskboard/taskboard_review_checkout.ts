import { configuredOneshotForgejoToken } from './taskboard_oneshot_queue.ts'
import { validDispatchHttpDeadlineMs } from './taskboard_dispatch_reliability.ts'

export type ReviewCheckoutTarget = { repoOwner: string; repoName: string; prNumber?: number; commitSha: string }

/** Accept only a remote repository on the configured Forgejo authority. */
export function reviewRepositoryFromWorktree(worktree: string | undefined, env: Record<string, string | undefined> = process.env): { repoOwner: string; repoName: string } | null {
  if (!worktree) return null
  const separator = worktree.lastIndexOf('@')
  if (separator <= 0) return null
  try {
    const base = new URL(env.FORGEJO_URL ?? '')
    const repo = new URL(worktree.slice(0, separator))
    if (!['http:', 'https:'].includes(base.protocol) || base.username || base.password || base.search || base.hash
      || repo.origin !== base.origin || repo.username || repo.password || repo.search || repo.hash) return null
    const prefix = base.pathname.replace(/\/+$/, '') + '/'
    if (!repo.pathname.startsWith(prefix)) return null
    const parts = repo.pathname.slice(prefix.length).replace(/\.git$/, '').split('/')
    if (parts.length !== 2 || !parts.every(part => /^[A-Za-z0-9][A-Za-z0-9._-]*$/.test(part))) return null
    return { repoOwner: parts[0]!, repoName: parts[1]! }
  } catch { return null }
}

/**
 * Resolve the claimed review repository and full head, without a project-branch fallback.
 *
 * @param opts.deadlineMs Per-request deadline from the signed `taskboard.dispatcher.reliability`
 *   row (`http_deadline_ms`). No environment value or literal fallback stands in for it.
 */
export async function resolveReviewCheckout(target: ReviewCheckoutTarget, opts: {
  env?: Record<string, string | undefined>; fetchImpl?: typeof fetch; deadlineMs: number
}): Promise<{ ok: true; worktree: string } | { ok: false; error: string }> {
  if (!validDispatchHttpDeadlineMs(opts.deadlineMs)) return { ok: false, error: 'review_http_deadline_invalid' }
  const env = opts.env ?? process.env
  const base = env.FORGEJO_URL?.trim().replace(/\/+$/, '')
  if (!base) return { ok: false, error: 'review_forgejo_unconfigured' }
  let url: URL
  try { url = new URL(base) } catch { return { ok: false, error: 'review_forgejo_invalid' } }
  if (!['http:', 'https:'].includes(url.protocol) || url.username || url.password || url.search || url.hash) {
    return { ok: false, error: 'review_forgejo_invalid' }
  }
  if (![target.repoOwner, target.repoName].every(value => /^[A-Za-z0-9][A-Za-z0-9._-]*$/.test(value))
      || (target.prNumber != null && (!Number.isSafeInteger(target.prNumber) || target.prNumber <= 0))
      || !/^(?:[a-f0-9]{40}|[a-f0-9]{64})$/.test(target.commitSha)) {
    return { ok: false, error: 'review_checkout_target_invalid' }
  }
  const repo = `${target.repoOwner}/${target.repoName}`
  const token = configuredOneshotForgejoToken(env)
  const headers: HeadersInit = token ? { Authorization: `token ${token}` } : {}
  const get = async (path: string) => {
    const response = await (opts.fetchImpl ?? fetch)(`${base}/api/v1/repos/${repo}${path ? '/' + path : ''}`, {
      headers, signal: AbortSignal.timeout(opts.deadlineMs), redirect: 'error',
    })
    if (!response.ok) throw Error('review_checkout_lookup_failed')
    return await response.json()
  }
  try {
    if (target.prNumber != null) {
      const pr = await get(`pulls/${target.prNumber}`) as any
      if (pr.base?.repo?.full_name !== repo || pr.head?.sha !== target.commitSha || pr.state !== 'open') {
        return { ok: false, error: 'review_pr_head_mismatch' }
      }
    } else {
      const repository = await get('') as any
      if (repository.full_name !== repo || repository.permissions?.pull !== true) {
        return { ok: false, error: 'review_repository_unauthorized' }
      }
    }
    const commit = await get(`git/commits/${target.commitSha}`) as any
    if (commit.sha !== target.commitSha) return { ok: false, error: 'review_commit_mismatch' }
    return { ok: true, worktree: `${base}/${repo}.git@${target.commitSha}` }
  } catch { return { ok: false, error: 'review_checkout_lookup_failed' } }
}
