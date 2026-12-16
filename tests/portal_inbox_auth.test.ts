import { expect, test } from 'bun:test'
import { PortalInboxAuth, readInboxLoginToken, sameOrigin } from '../src/portal/portal_inbox_auth.ts'

test('inbox access uses a server-issued session, not caller role headers', async () => {
  let now = 1_000
  const auth = new PortalInboxAuth('private-token', 'operator', ['agent-1'], 'admin', () => now)
  const spoofed = new Request('http://portal.local/api/portal-inbox/messages', {
    headers: { 'x-portal-role': 'admin', 'x-portal-inbox-agents': '*', 'x-portal-operator': 'operator' },
  })
  expect(auth.authorize(spoofed, 'agent-1', false)).toMatchObject({ ok: false, status: 401 })
  expect(auth.login('wrong')).toBeNull()
  const cookie = auth.login('private-token')!
  expect(cookie).toContain('HttpOnly; SameSite=Strict')
  const authenticated = new Request('http://portal.local/api/portal-inbox/messages', {
    headers: { cookie: cookie.split(';')[0], 'x-portal-role': 'viewer' },
  })
  expect(auth.authorize(authenticated, 'agent-1', true)).toMatchObject({ ok: true })
  expect(auth.authorize(authenticated, 'agent-2', false)).toMatchObject({ ok: false, status: 403 })
  now += 3_600_001
  expect(auth.authorize(authenticated, 'agent-1', false)).toMatchObject({ ok: false, status: 401 })
})

test('a viewer session cannot change inbox state', () => {
  const auth = new PortalInboxAuth('private-token', 'operator', ['agent-1'], 'viewer')
  const cookie = auth.login('private-token')!.split(';')[0]
  const req = new Request('http://portal.local/api/portal-inbox/messages', { headers: { cookie } })
  expect(auth.authorize(req, 'agent-1', false)).toMatchObject({ ok: true })
  expect(auth.authorize(req, 'agent-1', true)).toMatchObject({ ok: false, status: 403 })
})

test('login accepts only a same-origin, bounded JSON request', async () => {
  const good = new Request('http://portal.local/api/portal-inbox/login', {
    method: 'POST', headers: { origin: 'http://portal.local' }, body: JSON.stringify({ token: 'private-token' }),
  })
  expect(sameOrigin(good)).toBe(true)
  expect(await readInboxLoginToken(good)).toBe('private-token')
  const crossOrigin = new Request('http://portal.local/api/portal-inbox/login', {
    method: 'POST', headers: { origin: 'http://other.local' }, body: '{}',
  })
  expect(sameOrigin(crossOrigin)).toBe(false)
  const large = new Request('http://portal.local/api/portal-inbox/login', {
    method: 'POST', headers: { origin: 'http://portal.local' }, body: JSON.stringify({ token: 'x'.repeat(5000) }),
  })
  expect(await readInboxLoginToken(large)).toBeNull()
})
