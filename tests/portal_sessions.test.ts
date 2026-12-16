import { describe, expect, test } from 'bun:test'
import { auditPortalAction, authorizePortalSend, portalSessionFromRequest } from '../src/portal/portal_sessions.ts'

function req(headers: Record<string, string> = {}) {
  return new Request('http://portal.local/api/send', { headers })
}

describe('portal_sessions', () => {
  test('builds request sessions from headers and env defaults', () => {
    const session = portalSessionFromRequest(req({
      'x-portal-session-id': 'sess-1',
      'x-portal-operator': 'alice',
      'x-portal-role': 'viewer',
      'x-portal-recipients': '@agent-1,topic:ops',
    }))
    expect(session.session_id).toBe('sess-1')
    expect(session.operator_id).toBe('alice')
    expect(session.role).toBe('viewer')
    expect(session.scope.recipients).toEqual(['@agent-1', 'topic:ops'])
  })

  test('enforces send roles and recipient allowlists', () => {
    const viewer = portalSessionFromRequest(req({ 'x-portal-role': 'viewer' }))
    expect(authorizePortalSend(viewer, 'agent-1')).toEqual({ ok: false, reason: 'role_viewer_cannot_send' })

    const sender = portalSessionFromRequest(req({ 'x-portal-role': 'sender', 'x-portal-recipients': '@agent-1' }))
    expect(authorizePortalSend(sender, 'agent-1')).toEqual({ ok: true, reason: 'allowed' })
    expect(authorizePortalSend(sender, 'agent-2')).toEqual({ ok: false, reason: 'recipient_not_allowed' })
  })

  test('audits action metadata with redacted previews', () => {
    const session = portalSessionFromRequest(req({ 'x-portal-session-id': 'sess-1', 'x-portal-operator': 'alice' }))
    const audit = auditPortalAction({
      session,
      action: 'send',
      target: 'agent-1',
      outcome: 'allowed',
      body: { token: 'secret', text: 'hello' },
    })
    expect(audit.operator_id).toBe('alice')
    expect(audit.body_preview).toContain('[REDACTED]')
    expect(audit.body_preview).not.toContain('secret')
    expect(audit.body_sha256).toMatch(/^[a-f0-9]{64}$/)
  })
})
