const REQUIRED_RELEASE_JOBS = new Set(['pr-test/unit', 'pr-test/integration', 'pr-test/rust', 'companion-package/validate'])

type ReleaseContext = { identity: string; prefix: string; beforeEvent: string; afterEvent: string; trailing: string }

type CheckIssue = { revision: string; context: string; state: 'pending' | 'missing' | 'failed'; detail?: string }

class ReleaseChecksError extends Error {
  constructor(readonly issues: CheckIssue[]) {
    super(`Release publication requires successful exact-source checks: ${issues.map(issue =>
      `${issue.context} at ${issue.revision}: ${issue.state}${issue.detail ? ` (${issue.detail})` : ''}`).join('; ')}`)
  }
}

function releaseInteger(env: Record<string, string | undefined>, name: string, fallback: number, unit = ' milliseconds') {
  const raw = env[name] || String(fallback)
  const value = Number(raw)
  // Bun timers use a signed 32-bit delay. Reject values that would become 1 ms.
  if (!/^\d+$/.test(raw) || !Number.isSafeInteger(value) || value < 1 || value > 2147483647) {
    throw new Error(`${name} must be an integer from 1 to 2147483647${unit}`)
  }
  return value
}

/** Repo Actions variables enter the gate container through these environment values. */
export function releaseWaitConfig(env: Record<string, string | undefined>) {
  return {
    timeoutMs: releaseInteger(env, 'COMPANION_RELEASE_WAIT_TIMEOUT_MS', 1200000),
    pollIntervalMs: releaseInteger(env, 'COMPANION_RELEASE_POLL_INTERVAL_MS', 10000),
  }
}

export function releaseApiConfig(env: Record<string, string | undefined>) {
  return {
    timeoutMs: releaseInteger(env, 'COMPANION_RELEASE_API_TIMEOUT_MS', 10000),
    maxAttempts: releaseInteger(env, 'COMPANION_RELEASE_API_MAX_ATTEMPTS', 3, ''),
    retryDelayMs: releaseInteger(env, 'COMPANION_RELEASE_API_RETRY_DELAY_MS', 1000),
  }
}

class ReleaseApiStatusError extends Error {}
type ReleaseFetch = (url: string, init: RequestInit) => Promise<Response>

/** Retry request timeouts only. Every successful response still passes the complete release guard. */
export function createReleaseApiGet(env: Record<string, string | undefined>, token: string,
  fetcher: ReleaseFetch = fetch, sleep = (ms: number) => Bun.sleep(ms)) {
  const { timeoutMs, maxAttempts, retryDelayMs } = releaseApiConfig(env)
  return async (path: string) => {
    for (let attempt = 1; ; attempt++) {
      const signal = AbortSignal.timeout(timeoutMs)
      try {
        const response = await fetcher(`https://forge.example.invalid/api/v1/repos/sample-owner/alloyium${path}`, {
          headers: { Authorization: `token ${token}` }, redirect: 'error', signal,
        })
        if (!response.ok) {
          await response.body?.cancel().catch(() => {})
          throw new ReleaseApiStatusError(`Release guard API status ${response.status}`)
        }
        return await response.json()
      } catch (error) {
        if (error instanceof ReleaseApiStatusError) throw error
        const timedOut = error instanceof DOMException && error.name === 'TimeoutError'
          || signal.aborted && signal.reason instanceof DOMException && signal.reason.name === 'TimeoutError'
        if (!timedOut) throw error
        if (attempt >= maxAttempts) {
          throw new Error(`Release guard API timeout for ${path} after ${maxAttempts} attempts (${timeoutMs} milliseconds each)`)
        }
        // Linear backoff stays within the configured request timeout and the timer carrier's range.
        await sleep(Math.min(retryDelayMs * attempt, timeoutMs))
      }
    }
  }
}

/** Retry only pending or missing checks; all other release conditions fail immediately. */
export async function waitForReleaseGate(env: Record<string, string | undefined>, get: (path: string) => Promise<any>,
  clock = { now: () => Date.now(), sleep: (ms: number) => Bun.sleep(ms) }): Promise<void> {
  const { timeoutMs, pollIntervalMs } = releaseWaitConfig(env)
  const end = clock.now() + timeoutMs
  while (true) {
    try { await releaseGate(env, get); return }
    catch (error) {
      if (!(error instanceof ReleaseChecksError) || error.issues.some(issue => issue.state === 'failed')) throw error
      const remaining = end - clock.now()
      if (remaining <= 0) throw new Error(`${error.message}; timed out after ${timeoutMs} milliseconds (COMPANION_RELEASE_WAIT_TIMEOUT_MS)`)
      await clock.sleep(Math.min(pollIntervalMs, remaining))
    }
  }
}

/** Parse raw tokens once. Whitespace can surround tokens but cannot divide their names. */
function parseReleaseContext(context: unknown): ReleaseContext | null {
  if (typeof context !== 'string') return null
  const match = /^(\s*(?:pr-test\s*\/\s*(?:unit|integration|rust)|companion-package\s*\/\s*validate)\s*)\((\s*)(pull_request|push)(\s*)\)(\s*)$/.exec(context)
  if (!match) return null
  return { identity: match[1]!.replace(/\s/g, ''), prefix: match[1]!, beforeEvent: match[2]!,
    afterEvent: match[4]!, trailing: match[5]! }
}

/** Match complete job identities through the same raw parser used for source lookup. */
export function releaseJobIdentity(context: unknown): string | null {
  return parseReleaseContext(context)?.identity ?? null
}

/** Preserve the configured context bytes except for its supported terminal event name. */
function sourceContext(context: string, event: string): string {
  const parsed = parseReleaseContext(context)
  if (!parsed) throw new Error('Release publication has an invalid required check identity')
  return `${parsed.prefix}(${parsed.beforeEvent}${event}${parsed.afterEvent})${parsed.trailing}`
}

export function validateReleaseBranch(branch: any): string[] {
  if (!branch.protected) throw new Error('Release publication requires a protected release branch')
  if (!branch.enable_status_check) throw new Error('Release publication requires enforced status checks')
  if (branch.required_approvals < 2 || !Array.isArray(branch.status_check_contexts) || !branch.status_check_contexts.length) {
    throw new Error('Release publication requires independent reviews and required check contexts')
  }
  const identities = branch.status_check_contexts.map(releaseJobIdentity)
  if (identities.some((identity: string | null) => identity === null)) throw new Error('Release publication has an invalid required check identity')
  for (const name of REQUIRED_RELEASE_JOBS) {
    if (!identities.includes(name)) throw new Error('Release publication lacks a required package or test context')
  }
  return branch.status_check_contexts
}

/** A registry release requires the owner merge, exact source checks, and branch enforcement. */
export async function releaseGate(env: Record<string, string | undefined>, get: (path: string) => Promise<any>): Promise<void> {
  const branch = env.GITHUB_REF_NAME
  const sha = env.GITHUB_SHA
  if (env.GITHUB_EVENT_NAME !== 'push' || !branch?.startsWith('release-') || !/^[a-f0-9]{40}$/.test(sha ?? '')) throw new Error('Release publication requires an owner release push')
  if (!(env.COMPANION_RELEASE_OWNERS ?? '').split(',').map(item => item.trim()).includes(env.GITHUB_ACTOR ?? '')) throw new Error('Release publication requires an approved release owner')
  if (env.COMPANION_CLIENT_PIN_APPROVED !== 'v0.0.16') throw new Error('Release publication requires owner approval of the client pin')
  const protection = await get(`/branches/${encodeURIComponent(branch)}`)
  const contexts = validateReleaseBranch(protection)
  if (protection.commit?.id !== sha) throw new Error('Release publication source differs from the branch tip')
  const pulls = await get('/pulls?state=closed&limit=100')
  const candidate = Array.isArray(pulls) ? pulls.find((pull: any) => pull?.merged === true && pull.merge_commit_sha === sha && pull.base?.ref === branch) : undefined
  if (!candidate || !Number.isSafeInteger(candidate.number) || candidate.number < 1 ||
      !/^[a-f0-9]{40}$/.test(candidate.head?.sha ?? '') || !Number.isSafeInteger(candidate.user?.id)) {
    throw new Error('Release publication requires the owner reviewed merge')
  }
  // Forgejo list responses can omit the merger. Bind the authoritative detail to this exact candidate.
  const merged = await get(`/pulls/${candidate.number}`)
  if (merged?.number !== candidate.number || merged.merged !== true || merged.merge_commit_sha !== sha ||
      merged.base?.ref !== branch || merged.head?.sha !== candidate.head.sha || merged.user?.id !== candidate.user.id ||
      merged.merged_by?.login !== env.GITHUB_ACTOR) throw new Error('Release publication requires the owner reviewed merge')
  const reviews = await get(`/pulls/${merged.number}/reviews`)
  const latest = new Map<string, any>()
  for (const review of reviews) if (!latest.has(review.user.login) || review.id > latest.get(review.user.login).id) latest.set(review.user.login, review)
  const approved = [...latest.values()].filter(review => review.state === 'APPROVED' && review.commit_id === merged.head.sha && review.user.id !== merged.user.id)
  if (approved.length < protection.required_approvals) throw new Error('Release publication lacks exact-head independent approvals')
  const issues: CheckIssue[] = []
  for (const [revision, event] of [[merged.head.sha, 'pull_request'], [sha, 'push']]) {
    const statuses = await get(`/commits/${revision}/statuses?limit=100`)
    for (const context of contexts) {
      const selectedContext = sourceContext(context, event)
      const newest = statuses.filter((status: any) => status.context === selectedContext).sort((a: any, b: any) => b.id - a.id)[0]
      // Forgejo can report a skipped Actions job as success with a "Skipped" description.
      const skipped = newest?.status === 'skipped' || /\bskipped\b/i.test(newest?.description ?? '')
      if (!newest) issues.push({ revision, context: selectedContext, state: 'missing' })
      else if (skipped || newest.status !== 'success') {
        const pending = !skipped && ['pending', 'queued', 'running'].includes(newest.status)
        issues.push({ revision, context: selectedContext, state: pending ? 'pending' : 'failed',
          detail: skipped ? 'skipped' : String(newest.status) })
      }
    }
  }
  if (issues.length) throw new ReleaseChecksError(issues)
}

if (import.meta.main) {
  const env = process.env
  const token = env.COMPANION_RELEASE_TOKEN
  if (!token) throw new Error('Release publication requires the scoped API token')
  const get = createReleaseApiGet(env, token)
  await waitForReleaseGate(env, get)
  process.stdout.write('Protected owner release and exact-source checks verified\n')
}
