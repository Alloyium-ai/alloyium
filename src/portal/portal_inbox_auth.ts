import { randomUUID, timingSafeEqual } from 'node:crypto'

export type PortalInboxIdentity = {
  operator_id: string
  role: 'viewer' | 'admin'
  inbox_agents: string[]
  expires_at: number
}

const COOKIE_NAME = 'portal_inbox_session'

function equalToken(candidate: string, expected: string): boolean {
  const left = Buffer.from(candidate)
  const right = Buffer.from(expected)
  return !!right.length && left.length === right.length && timingSafeEqual(left, right)
}

function cookieId(req: Request): string | null {
  const cookie = req.headers.get('cookie') ?? ''
  for (const field of cookie.split(';')) {
    const [name, value] = field.trim().split('=', 2)
    if (name === COOKIE_NAME && /^[a-f0-9-]{36}$/.test(value ?? '')) return value
  }
  return null
}

export function sameOrigin(req: Request): boolean {
  return req.headers.get('origin') === new URL(req.url).origin
}

export async function readInboxLoginToken(req: Request): Promise<string | null> {
  if (Number(req.headers.get('content-length') ?? 0) > 4096) return null
  const reader = req.body?.getReader()
  if (!reader) return null
  const chunks: Uint8Array[] = []
  let length = 0
  for (;;) {
    const { done, value } = await reader.read()
    if (done) break
    length += value.byteLength
    if (length > 4096) { await reader.cancel(); return null }
    chunks.push(value)
  }
  try {
    const body = JSON.parse(Buffer.concat(chunks).toString())
    return typeof body?.token === 'string' && body.token.length <= 256 ? body.token : null
  } catch { return null }
}

export class PortalInboxAuth {
  private readonly sessions = new Map<string, PortalInboxIdentity>()
  private readonly now: () => number

  constructor(
    private readonly expectedToken: string,
    private readonly operatorId: string,
    private readonly inboxAgents: string[],
    private readonly role: 'viewer' | 'admin' = 'admin',
    now: () => number = Date.now,
  ) { this.now = now }

  get enabled(): boolean { return !!this.expectedToken }

  login(token: string, secure = false): string | null {
    if (!equalToken(token, this.expectedToken)) return null
    const at = this.now()
    for (const [id, session] of this.sessions) if (session.expires_at <= at) this.sessions.delete(id)
    while (this.sessions.size >= 256) this.sessions.delete(this.sessions.keys().next().value!)
    const id = randomUUID()
    this.sessions.set(id, { operator_id: this.operatorId, role: this.role,
      inbox_agents: this.inboxAgents, expires_at: at + 3_600_000 })
    return `${COOKIE_NAME}=${id}; HttpOnly; SameSite=Strict; Path=/api/portal-inbox; Max-Age=3600${secure ? '; Secure' : ''}`
  }

  session(req: Request): PortalInboxIdentity | null {
    const id = cookieId(req)
    if (!id) return null
    const session = this.sessions.get(id)
    if (!session) return null
    if (session.expires_at <= this.now()) { this.sessions.delete(id); return null }
    return session
  }

  authorize(req: Request, agent: string, write: boolean): { ok: boolean; status: number; error: string } {
    const session = this.session(req)
    if (!session) return { ok: false, status: 401, error: 'inbox_login_required' }
    if (!session.inbox_agents.includes(agent)) return { ok: false, status: 403, error: 'inbox_agent_forbidden' }
    if (write && session.role !== 'admin') return { ok: false, status: 403, error: 'inbox_write_forbidden' }
    return { ok: true, status: 200, error: '' }
  }
}
