import { describe, expect, test } from 'bun:test'
import { bindPortalTargetCwdRef, buildPortalDefaultCwd, buildPortalRealtimeStreamTopic, buildPortalSendArgs, buildPortalThreadKey, formatPortalRenderedBody, isCodexJobRecipient, isCodexSessionRecipient, isDirectPortalRequest, isSelfPortalRecipient, normalizePortalRecipient, portalSendBodyBytes, routePortalCodexTarget, wrapPlainCodexRealtimeInput, wrapPlainCodexRequest } from '../src/portal/a2a_portal_send.ts'

describe('a2a portal send helpers', () => {
  test('routes plain requests directly to an enrolled host peer in auto and one-off mode', () => {
    const peers = new Set(['codex-operator-nodeb'])
    const input = { to: 'codex-operator-nodeb', type: 'request' as const, body: 'Hello', thread: 'ops' }
    expect(isDirectPortalRequest(input, 'chat', peers)).toBe(true)
    expect(isDirectPortalRequest(input, 'one-off', peers)).toBe(true)
    expect(isDirectPortalRequest(input, 'job', peers)).toBe(false)
    expect(isDirectPortalRequest(input, 'session', peers)).toBe(false)
    expect(isDirectPortalRequest({ ...input, to: 'codex-gw-nodeb' }, 'chat', peers)).toBe(false)
    expect(isDirectPortalRequest({ ...input, type: 'reply' }, 'chat', peers)).toBe(false)
    expect(isDirectPortalRequest({ ...input, body: '{"schema":"codex.job.request.v1"}' }, 'chat', peers)).toBe(false)
  })

  test('normalizes dm and topic recipients from UI notation', () => {
    expect(normalizePortalRecipient('@Codex-GW')).toBe('codex-gw')
    expect(normalizePortalRecipient('#Ops-Room')).toBe('topic:ops-room')
    expect(normalizePortalRecipient('topic:Builds')).toBe('topic:builds')
    expect(normalizePortalRecipient('agent-1')).toBe('agent-1')
    expect(normalizePortalRecipient('   ')).toBeNull()
  })

  test('builds safe a2a_send args and rejects malformed inputs', () => {
    expect(buildPortalSendArgs({ to: '@agent-1', body: 'hello' })).toEqual({
      ok: true,
      args: { to: 'agent-1', body: 'hello', type: 'msg' },
      sendMode: 'one-off',
      chatContext: null,
    })
    expect(buildPortalSendArgs({ to: '#room', body: 'hello', type: 'request', thread: 't1', send_mode: 'chat', chat_context: 'C-Reset_01' })).toEqual({
      ok: true,
      args: { to: 'topic:room', body: 'hello', type: 'request', thread: 't1' },
      sendMode: 'chat',
      chatContext: 'c-reset-01',
    })
    expect(buildPortalSendArgs({ to: '@agent-1', body: 'x', type: 'request', send_mode: 'auto' })).toMatchObject({ ok: true, sendMode: 'chat' })
    expect(buildPortalSendArgs({ to: '@agent-1', body: 'x', type: 'request', send_mode: 'session' })).toMatchObject({ ok: true, sendMode: 'session' })
    expect(buildPortalSendArgs({ to: '@agent-1', body: 'x', type: 'request', send_mode: 'job' })).toMatchObject({ ok: true, sendMode: 'job' })
    expect(buildPortalSendArgs({ to: '@agent-1', body: 'x', direct_encryption: 'off' })).toMatchObject({ ok: true, args: { direct_encryption: 'off' } })
    expect(buildPortalSendArgs({ to: '@agent-1', body: 'x', directEncryption: 'required' })).toMatchObject({ ok: true, args: { direct_encryption: 'required' } })
    expect(buildPortalSendArgs({ to: '@agent-1', body: 'reply', type: 'reply' })).toEqual({ ok: false, error: 'bad_corr' })
    expect(buildPortalSendArgs({ to: '@agent-1', body: '   ' })).toEqual({ ok: false, error: 'empty_body' })
    expect(buildPortalSendArgs({ to: '@agent-1', body: 'x', type: 'bad' })).toEqual({ ok: false, error: 'bad_type' })
    expect(buildPortalSendArgs({ to: '@agent-1', body: 'x', send_mode: 'sticky' })).toEqual({ ok: false, error: 'bad_send_mode' })
    expect(buildPortalSendArgs({ to: '@agent-1', body: 'x', direct_encryption: 'plain' })).toEqual({ ok: false, error: 'bad_direct_encryption' })
    expect(buildPortalSendArgs({ to: '@agent-1', body: 'x', chat_context: '!' })).toEqual({ ok: false, error: 'bad_chat_context' })
  })

  test('binds write jobs to target-owned cwd refs and removes portal-local paths', () => {
    const args = {
      to: 'codex-gw', type: 'request',
      body: JSON.stringify({ schema: 'codex.job.request.v1', sandbox: 'danger-full-access', cwd: '/portal/local/repo' }),
    }
    const capabilities = {
      ok: true, can_accept_jobs: true,
      execution_policy: { admission: { ready: true, default_state: 'one', cwd_ref: 'cwd-target-default' } },
    }
    const bound = bindPortalTargetCwdRef(args, capabilities)
    expect(bound.ok).toBe(true)
    if (!bound.ok) return
    expect(JSON.parse(bound.args.body)).toEqual({
      schema: 'codex.job.request.v1', sandbox: 'danger-full-access', cwd_ref: 'cwd-target-default',
    })
    expect(bindPortalTargetCwdRef(args, { ok: true, can_accept_jobs: true })).toEqual({ ok: false, error: 'target_selector_unavailable' })
  })

  test('preflights UTF-8 bytes including JSON escaping, wrappers and target selectors', () => {
    expect(portalSendBodyBytes('界'.repeat(2730) + 'ab')).toBe(8192)
    const args = { to: 'codex-gw', type: 'request' as const, body: '"'.repeat(4000) }
    const caps = {
      ok: true, can_accept_jobs: true,
      execution_policy: { admission: { ready: true, default_state: 'one', cwd_ref: 'x'.repeat(96) } },
    }
    for (const wrapped of [
      wrapPlainCodexRequest(args, 'job-1'),
      wrapPlainCodexRealtimeInput(args, { sessionId: 'session-1' }),
    ]) {
      const bound = bindPortalTargetCwdRef(wrapped, caps)
      expect(bound.ok).toBe(true)
      if (!bound.ok) return
      const bytes = portalSendBodyBytes(wrapped.body)
      expect(bytes).toBeGreaterThan(8192)
      expect(bytes).toBe(Buffer.byteLength(bound.args.body))
    }
  })

  test('detects self recipients after UI normalization', () => {
    expect(isSelfPortalRecipient('@A2A-Portal', 'a2a-portal')).toBe(true)
    expect(isSelfPortalRecipient('a2a-portal', 'a2a-portal')).toBe(true)
    expect(isSelfPortalRecipient('@codex-gw', 'a2a-portal')).toBe(false)
    expect(isSelfPortalRecipient('#a2a-portal', 'a2a-portal')).toBe(false)
  })

  test('wraps plain codex-gw requests in the codex job contract', () => {
    const wrapped = wrapPlainCodexRequest({ to: 'codex-gw', type: 'request', body: 'say hi' }, 'job-1')
    expect(wrapped.to).toBe('codex-gw')
    expect(wrapped.type).toBe('request')
    expect(JSON.parse(wrapped.body)).toMatchObject({
      schema: 'codex.job.request.v1',
      job_id: 'job-1',
      input: [{ type: 'text', text: 'say hi' }],
      sandbox: 'danger-full-access',
      approval_policy: 'never',
      cwd: '/tmp',
    })
    expect(JSON.parse(wrapped.body).thread_key).toBeUndefined()

    const chatWrapped = wrapPlainCodexRequest({ to: 'codex-gw', type: 'request', body: 'say hi' }, 'job-chat', { threadKey: 'portal:chat:a2a-portal:codex-gw' })
    expect(JSON.parse(chatWrapped.body)).toMatchObject({
      schema: 'codex.job.request.v1',
      job_id: 'job-chat',
      thread_key: 'portal:chat:a2a-portal:codex-gw',
    })

    const body = JSON.stringify({ schema: 'codex.job.request.v1', job_id: 'existing' })
    expect(wrapPlainCodexRequest({ to: 'codex-gw', type: 'request', body }, 'job-2').body).toBe(body)
    expect(wrapPlainCodexRequest({ to: 'agent-1', type: 'request', body: 'say hi' }, 'job-3').body).toBe('say hi')
    expect(JSON.parse(wrapPlainCodexRequest({ to: 'agent-1', type: 'request', body: 'say hi' }, 'job-4', { force: true }).body)).toMatchObject({
      schema: 'codex.job.request.v1',
      job_id: 'job-4',
    })
  })

  test('wraps chat-mode codex requests in the realtime session contract', () => {
    const wrapped = wrapPlainCodexRealtimeInput(
      { to: 'codex-gw', type: 'request', body: 'say hi' },
      {
        sessionId: 'portal:chat:a2a-portal:codex-gw',
        threadKey: 'portal:chat:a2a-portal:codex-gw',
        cwd: '/app',
        streamTopic: 'portal-rt-a2a-portal-codex-gw',
      },
    )
    expect(wrapped.to).toBe('codex-gw')
    expect(wrapped.type).toBe('request')
    expect(JSON.parse(wrapped.body)).toMatchObject({
      schema: 'codex.session.input.v1',
      session_id: 'portal:chat:a2a-portal:codex-gw',
      thread_key: 'portal:chat:a2a-portal:codex-gw',
      input: [{ type: 'text', text: 'say hi' }],
      mode: 'auto',
      sandbox: 'danger-full-access',
      approval_policy: 'never',
      cwd: '/app',
      stream_topic: 'portal-rt-a2a-portal-codex-gw',
    })

    const existing = JSON.stringify({ schema: 'codex.turn.steer.v1', session_id: 's1', text: 'follow up' })
    expect(wrapPlainCodexRealtimeInput({ to: 'codex-gw', type: 'request', body: existing }, { sessionId: 's1' }).body).toBe(existing)
    expect(JSON.parse(wrapPlainCodexRealtimeInput({ to: 'agent-1', type: 'request', body: 'say hi' }, { sessionId: 's1', cwd: '/workspaces' }).body)).toMatchObject({
      schema: 'codex.session.input.v1',
      session_id: 's1',
      cwd: '/workspaces',
    })
    expect(wrapPlainCodexRealtimeInput({ to: 'codex-gw', type: 'request', body: 'say hi' }).body).toBe('say hi')
  })

  test('classifies codex job recipients separately from realtime session peers', () => {
    expect(isCodexJobRecipient('codex-gw')).toBe(true)
    expect(isCodexJobRecipient('host-ops-gw-nodea')).toBe(true)
    expect(isCodexJobRecipient('agent-1')).toBe(false)
    expect(isCodexSessionRecipient('agent-1')).toBe(true)
    expect(isCodexSessionRecipient('codex-rt-host-gw-e2e-nodea')).toBe(true)
  })

  test('can route default portal codex chat to a realtime session peer without changing one-off sends', () => {
    expect(routePortalCodexTarget(
      { to: 'codex-gw', type: 'request', body: 'hello' },
      'chat',
      { jobTarget: 'codex-gw', sessionTarget: 'codex-rt-gw' },
    )).toEqual({ to: 'codex-rt-gw', type: 'request', body: 'hello' })

    expect(routePortalCodexTarget(
      { to: 'codex-gw', type: 'request', body: 'hello' },
      'one-off',
      { jobTarget: 'codex-gw', sessionTarget: 'codex-rt-gw' },
    )).toEqual({ to: 'codex-gw', type: 'request', body: 'hello' })

    expect(routePortalCodexTarget(
      { to: 'codex-gw', type: 'request', body: 'hello' },
      'session',
      { jobTarget: 'codex-gw', sessionTarget: 'codex-rt-gw' },
    )).toEqual({ to: 'codex-rt-gw', type: 'request', body: 'hello' })
  })

  test('builds chat thread keys only for codex request chats', () => {
    expect(buildPortalThreadKey({ to: 'host-ops-gw', type: 'request', body: 'x' }, 'a2a-portal', 'chat'))
      .toBe('portal:chat:a2a-portal:host-ops-gw')
    expect(buildPortalThreadKey({ to: 'host-ops-gw', type: 'request', body: 'x' }, 'a2a-portal', 'chat', { chatContext: 'c-reset-01' }))
      .toBe('portal:chat:a2a-portal:host-ops-gw:c-reset-01')
    expect(buildPortalThreadKey({ to: 'host-ops-gw-nodea', type: 'request', body: 'x' }, 'a2a-portal', 'chat'))
      .toBe('portal:chat:a2a-portal:host-ops-gw-nodea')
    expect(buildPortalThreadKey({ to: 'codex-gw-sub-bus-test-mqjy2bqj-cde3f9b2', type: 'request', body: 'x' }, 'a2a-portal', 'chat'))
      .toBe('portal:chat:a2a-portal:codex-gw-sub-bus-test-mqjy2bqj-cde3f9b2')
    expect(buildPortalThreadKey({ to: 'agent-1', type: 'request', body: 'x' }, 'a2a-portal', 'session'))
      .toBe('portal:chat:a2a-portal:agent-1')
    expect(buildPortalThreadKey({ to: 'host-ops-gw', type: 'request', body: 'x' }, 'a2a-portal', 'one-off')).toBeNull()
    expect(buildPortalThreadKey({ to: 'host-ops-gw', type: 'msg', body: 'x' }, 'a2a-portal', 'chat')).toBeNull()
    expect(buildPortalThreadKey({ to: 'topic:ops', type: 'request', body: 'x' }, 'a2a-portal', 'chat')).toBeNull()
  })

  test('builds deterministic realtime stream topics for portal chat sessions', () => {
    expect(buildPortalRealtimeStreamTopic('portal:chat:a2a-portal:codex-gw'))
      .toBe('portal-rt-portal-chat-a2a-portal-codex-gw')
    expect(buildPortalRealtimeStreamTopic(null)).toBeNull()
  })

  test('builds mode-aware default cwd for plain codex requests', () => {
    expect(buildPortalDefaultCwd({ to: 'host-ops-gw', type: 'request', body: 'x' }, 'chat'))
      .toBe('/workspaces')
    expect(buildPortalDefaultCwd({ to: 'host-ops-gw-nodea', type: 'request', body: 'x' }, 'chat'))
      .toBe('/workspaces')
    expect(buildPortalDefaultCwd({ to: 'host-ops-gw-nodea', type: 'request', body: 'x' }, 'chat', { remoteHostOpsCwd: '/remote/repo' }))
      .toBe('/remote/repo')
    expect(buildPortalDefaultCwd({ to: 'codex-gw', type: 'request', body: 'x' }, 'chat'))
      .toBe('/app')
    expect(buildPortalDefaultCwd({ to: 'codex-gw-sub-bus-test-mqjy2bqj-cde3f9b2', type: 'request', body: 'x' }, 'chat'))
      .toBe('/app')
    expect(buildPortalDefaultCwd({ to: 'host-ops-gw', type: 'request', body: 'x' }, 'one-off'))
      .toBe('/tmp')
    expect(buildPortalDefaultCwd({ to: 'agent-1', type: 'request', body: 'x' }, 'chat'))
      .toBe('/workspaces')
    expect(buildPortalDefaultCwd({ to: 'agent-1', type: 'request', body: 'x' }, 'job', { agentSessionCwd: '/opt/services/agent-1' }))
      .toBe('/opt/services/agent-1')
    expect(buildPortalDefaultCwd({ to: 'host-ops-gw', type: 'request', body: 'x' }, 'chat', { hostOpsCwd: '/opt/services/repo' }))
      .toBe('/opt/services/repo')
  })

  test('wraps host and launched codex peers in the codex job contract', () => {
    for (const to of ['host-ops-gw', 'host-ops-gw-nodea', 'codex-gw-pm', 'codex-mlb-m1-quality-v2', 'codex-gw-sub-bus-test-mqjy2bqj-cde3f9b2']) {
      const wrapped = wrapPlainCodexRequest({ to, type: 'request', body: 'status please' }, 'job-host', { cwd: '/work' })
      expect(JSON.parse(wrapped.body)).toMatchObject({
        schema: 'codex.job.request.v1',
        job_id: 'job-host',
        input: [{ type: 'text', text: 'status please' }],
        approval_policy: 'never',
        cwd: '/work',
      })
    }
  })

  test('extracts readable codex job output for portal rendering', () => {
    const body = JSON.stringify({
      schema: 'codex.job.completed.v1',
      job_id: 'job-1',
      status: 'completed',
      output: 'A2A tools worked.\n\n- brain search\n- peer list',
    })
    expect(formatPortalRenderedBody(body)).toBe('A2A tools worked.\n\n- brain search\n- peer list')
    expect(formatPortalRenderedBody('{"schema":"codex.job.completed.v1","output":"49 pass.\\n\\nNo failures."}'))
      .toBe('49 pass.\n\nNo failures.')
  })

  test('keeps codex job metadata out of rendered output', () => {
    const body = JSON.stringify({
      schema: 'codex.job.completed.v1',
      output: 'partial result',
      output_preview: true,
      truncated: true,
      result_ref: 'blob:job-1',
    })
    expect(formatPortalRenderedBody(body)).toBe('partial result')
    expect(formatPortalRenderedBody(JSON.stringify({
      schema: 'codex.job.completed.v1',
      output: 'full resolved result',
      result_ref: 'blob:job-1',
      output_preview: false,
    }))).toBe('full resolved result')
    expect(formatPortalRenderedBody(JSON.stringify({
      schema: 'codex.job.completed.v1',
      output: 'partial result',
      output_preview: true,
      blob_error: 'missing',
      result_ref: 'blob:job-1',
    }))).toBe('partial result')
  })

  test('ignores non-codex bodies and renders codex failures compactly', () => {
    expect(formatPortalRenderedBody('plain text')).toBeNull()
    expect(formatPortalRenderedBody(JSON.stringify({ schema: 'codex.job.accepted.v1', job_id: 'job-1' }))).toBe('Codex job accepted')
    expect(formatPortalRenderedBody(JSON.stringify({ schema: 'codex.job.accepted.v1', job_id: 'job-1', primary_used_pct: 4 }))).toBe('Codex job accepted (primary 4%)')
    expect(formatPortalRenderedBody(JSON.stringify({ schema: 'codex.job.rejected.v1', reason: 'write-unauthorized', detail: 'approval-policy-not-never' }))).toBe('Codex job rejected: write-unauthorized: approval-policy-not-never')
    expect(formatPortalRenderedBody(JSON.stringify({ schema: 'codex.job.failed.v1', error: 'rate limited' }))).toBe('Codex job failed: rate limited')
  })

  test('renders codex realtime session messages compactly', () => {
    expect(formatPortalRenderedBody(JSON.stringify({ schema: 'codex.session.ready.v1', session_id: 's1' }))).toBe('Codex session ready: s1')
    expect(formatPortalRenderedBody(JSON.stringify({ schema: 'codex.turn.started.v1', turn_id: 'turn-1' }))).toBe('Codex turn started: turn-1')
    expect(formatPortalRenderedBody(JSON.stringify({ schema: 'codex.turn.completed.v1', status: 'completed' }))).toBe('Codex turn completed: completed')
    expect(formatPortalRenderedBody(JSON.stringify({ schema: 'codex.turn.completed.v1', status: 'completed', output: 'final text' }))).toBe('Codex turn completed: completed\n\nfinal text')
    expect(formatPortalRenderedBody(JSON.stringify({ schema: 'codex.turn.failed.v1', error: 'no_active_turn' }))).toBe('Codex turn failed: no_active_turn')
    expect(formatPortalRenderedBody(JSON.stringify({ schema: 'codex.session.event.v1', event: 'agent_text_delta', text: 'delta' }))).toBe('delta')
    expect(formatPortalRenderedBody(JSON.stringify({ schema: 'codex.session.event.v1', event: 'turn_completed' }))).toBe('Codex realtime turn_completed')
  })
})
