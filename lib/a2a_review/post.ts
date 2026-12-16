import { constants, openSync, readFileSync, closeSync, fstatSync } from 'node:fs'
import { ROLE_LOGIN, validateContext, type ReviewContext } from './contract.ts'
import { downgradeApproval, type ReviewResult } from './verdict.ts'

export type ForgejoReview = { id: number; state: string; commit_id: string; user: { login: string }; stale?: boolean }
export type ForgejoApi = (method: 'GET' | 'POST', path: string, body?: unknown) => Promise<any>

/** Read a bounded regular secret file without following links. Never invoke a shell. */
export function readRoleToken(path: string): string {
  const fd = openSync(path, constants.O_RDONLY | constants.O_NOFOLLOW | constants.O_NONBLOCK)
  try {
    const stat = fstatSync(fd)
    if (!stat.isFile() || stat.size > 4096 || (stat.mode & 0o077) !== 0) throw new Error('token file must be a private regular file')
    const token = readFileSync(fd, 'utf8').trim()
    if (!token || /\s/.test(token)) throw new Error('invalid token file')
    return token
  } finally { closeSync(fd) }
}

/** Keep credentials in HTTP headers only; redact all server errors and forbid redirects. */
export function forgejoApi(url: string, tokenFile: string, request: typeof fetch = fetch): ForgejoApi {
  const origin = new URL(url)
  if (!['http:', 'https:'].includes(origin.protocol) || origin.username || origin.password || origin.search || origin.hash || origin.pathname !== '/') throw new Error('Forgejo URL must be an origin')
  if (origin.protocol === 'http:' && !['localhost', '127.0.0.1', '[::1]'].includes(origin.hostname)) throw new Error('remote Forgejo requires HTTPS')
  const token = readRoleToken(tokenFile)
  return async (method, path, body) => {
    if (!/^\/api\/v1\//.test(path)) throw new Error('invalid Forgejo API path')
    let response: Response
    try {
      response = await request(new URL(path, origin), { method, redirect: 'error', signal: AbortSignal.timeout(30000),
        headers: { Authorization: `token ${token}`, 'Content-Type': 'application/json' }, ...(body === undefined ? {} : { body: JSON.stringify(body) }) })
    } catch { throw new Error('Forgejo request failed') }
    if (!response.ok) throw new Error(`Forgejo HTTP ${response.status}`)
    try { return await response.json() } catch { throw new Error('invalid Forgejo response') }
  }
}

/** Verify the server's review identity, terminal state and frozen commit. */
export function verifyReview(r: any, login: string, head: string, state: string): ForgejoReview {
  if (!r || !Number.isSafeInteger(r.id) || r.id < 1 || r.user?.login !== login || r.commit_id !== head || r.state !== state || r.stale === true) throw new Error('Forgejo review verification mismatch')
  return { id: r.id, state: r.state, commit_id: r.commit_id, user: { login } }
}

/** Re-read the head, find existing role reviews, post once, then read back. */
export async function postReview(api: ForgejoApi, c: ReviewContext, raw: ReviewResult): Promise<{ existing: boolean; review: ForgejoReview }> {
  validateContext(c)
  const result = downgradeApproval(raw, c.head)
  const login = ROLE_LOGIN[c.role]
  const user = await api('GET', '/api/v1/user')
  if (user?.login !== login) throw new Error('review token does not belong to the role')
  const path = `/api/v1/repos/${c.repo}/pulls/${c.pr}`
  const assertHead = async () => {
    const pr = await api('GET', path)
    if (pr?.head?.sha !== c.head || pr.state !== 'open') throw new Error('PR head moved or PR is closed')
    if (pr.user?.login === login) throw new Error('role cannot review its own PR')
  }
  await assertHead()
  // Bound pagination and refuse to post unless the entire history was inspected.
  for (let page = 1; page <= 100; page++) {
    const reviews = await api('GET', `${path}/reviews?limit=50&page=${page}`)
    if (!Array.isArray(reviews) || reviews.length > 50) throw new Error('invalid review history')
    const existing = reviews.find(r => r.user?.login === login && r.commit_id === c.head)
    if (existing) {
      if (!['APPROVED', 'REQUEST_CHANGES', 'COMMENT'].includes(existing.state)) throw new Error('existing review is not terminal')
      const verified = await api('GET', `${path}/reviews/${existing.id}`)
      if (verified?.id !== existing.id) throw new Error('Forgejo review verification mismatch')
      await assertHead()
      return { existing: true, review: verifyReview(verified, login, c.head, existing.state) }
    }
    if (reviews.length < 50) break
    if (page === 100) throw new Error('review history exceeds inspection limit')
  }
  await assertHead()
  const state = result.verdict === 'APPROVE' ? 'APPROVED' : result.verdict
  const body = `A2A ${c.role} review at ${c.head}\n\n${result.summary}\n\n\`\`\`json\n${JSON.stringify(result, null, 2)}\n\`\`\``
  const created = await api('POST', `${path}/reviews`, { event: result.verdict, commit_id: c.head, body })
  if (!Number.isSafeInteger(created?.id) || created.id < 1) throw new Error('Forgejo returned no review id')
  let verified = await api('GET', `${path}/reviews/${created.id}`)
  if (verified?.id !== created.id) throw new Error('Forgejo review verification mismatch')
  if (verified.state === 'PENDING') {
    verifyReview(verified, login, c.head, 'PENDING')
    await assertHead()
    // Forgejo 11 create uses APPROVE; submit uses terminal APPROVED.
    await api('POST', `${path}/reviews/${created.id}`, { event: state, body })
    verified = await api('GET', `${path}/reviews/${created.id}`)
  }
  if (verified?.id !== created.id) throw new Error('Forgejo review verification mismatch')
  const review = verifyReview(verified, login, c.head, state)
  await assertHead()
  return { existing: false, review }
}
