import { describe, expect, test } from 'bun:test'
import { A2A_THREAD_MAX_LENGTH } from '../src/transport/a2a_inbox_store.ts'
import { readCodexTuiLimits } from '../src/codex/codex_tui_limits.ts'
import { CodexTuiDelivery } from '../src/codex/codex_tui_delivery.ts'

const peer = 'test-operator'
const root = 'operator-thread'
const start = { id: 1, method: 'thread/start', params: { threadSource: 'user' } }
const bound = { id: 1, result: { thread: { id: root, status: { type: 'idle' } } } }
const envelope = (id: string, meta = {}) => ({ method: 'notifications/claude/channel', params: {
  content: 'test message', meta: { feed: 'a2a', from: 'portal', to: peer, type: 'msg', kind: 'direct', id, notifId: id, ...meta },
} })
function fixture(limits = readCodexTuiLimits({}), portal?: string) {
  const writes: any[] = []
  const events: string[] = []
  const router = new CodexTuiDelivery(peer, frame => writes.push(frame), e => events.push(e), limits, portal)
  return { router, writes, events }
}
function turn(event: 'started' | 'completed', threadId: string, id: string) {
  return { method: 'turn/' + event, params: { threadId, turn: { id } } }
}
function threadStatus(type: string) {
  return { method: 'thread/status/changed', params: { threadId: root, status: { type } } }
}

describe('interactive peer push', () => {
  test('queues startup messages and binds only the successful TUI request', () => {
    const { router, writes } = fixture()
    router.channel(envelope('e1', { thread: 'sender-selected-thread' }))
    router.tui(start)
    router.server({ method: 'thread/started', params: { thread: { id: 'different' } } })
    router.server({ ...bound, id: 2 })
    expect(writes).toEqual([start])
    expect(router.server(bound)).toBe(true)
    expect(writes[1]).toMatchObject({ method: 'turn/start', params: { threadId: root, clientUserMessageId: 'e1' } })
    expect(JSON.parse(writes[1].params.input[0].text.split('\n')[1])).toMatchObject({
      id: 'e1', thread: 'sender-selected-thread', body: 'test message',
    })
    expect(router.server({ id: writes[1].id, result: { turn: { id: 'turn-1' } } })).toBe(false)
    router.channel(envelope('e1'))
    expect(writes.length).toBe(2)
    router.close()
  })

  test.each([
    ['a2a-portal', 'msg', 'a2a-portal', true],
    ['a2a-portal', 'request', 'a2a-portal', true],
    ['a2a-portal', 'reply', 'a2a-portal', false],
    ['other-peer', 'msg', 'a2a-portal', false],
    ['a2a-portal', 'msg', undefined, false],
  ] as const)('routes response guidance for %s %s with Portal %s', (from, type, portal, expected) => {
    const { router, writes } = fixture(readCodexTuiLimits({}), portal)
    router.tui(start)
    router.server(bound)
    router.channel(envelope('operator-input', { from, type }))
    const [guidance, input] = writes[1].params.input[0].text.split('\n')
    expect(guidance.includes('a2a_send')).toBe(expected)
    expect(JSON.parse(input)).toMatchObject({ from, type, id: 'operator-input' })
    router.close()
  })

  test('preserves reply correlation while steering the bound local turn', () => {
    const { router, writes } = fixture()
    router.tui(start); router.server(bound); router.server(turn('started', root, 'local-turn'))
    const transportThread = 't'.repeat(A2A_THREAD_MAX_LENGTH)
    router.channel(envelope('reply-id', { type: 'reply', thread: transportThread, corr: 'request-id' }))
    expect(writes[1]).toMatchObject({ method: 'turn/steer', params: { threadId: root, expectedTurnId: 'local-turn' } })
    expect(JSON.parse(writes[1].params.input[0].text.split('\n')[1])).toMatchObject({
      type: 'reply', id: 'reply-id', thread: transportThread, corr: 'request-id',
    })
    router.close()
  })

  test('omits malformed transport metadata while preserving the incoming message', () => {
    for (const thread of [null, '', { threadId: 'other' }, 'x'.repeat(A2A_THREAD_MAX_LENGTH + 1)]) {
      const { router, writes } = fixture()
      router.tui(start); router.server(bound)
      router.channel(envelope('e', { type: 'reply', thread, corr: ['wrong-type'] }))
      const data = JSON.parse(writes[1].params.input[0].text.split('\n')[1])
      expect(data.thread).toBeUndefined()
      expect(data.corr).toBeUndefined()
      expect(writes[1].params.threadId).toBe(root)
      router.close()
    }
  })

  test('queue and history roll over independently without evicting pending envelopes', () => {
    const { router, writes, events } = fixture(readCodexTuiLimits({ CODEX_TUI_QUEUE_CAPACITY: '2', CODEX_TUI_SEEN_CAPACITY: '1' }))
    router.channel(envelope('a')); router.channel(envelope('b')); router.channel(envelope('c'))
    expect(events).toContain('queue_full_inbox_retained')
    router.tui(start); router.server(bound)
    router.channel(envelope('a')); router.channel(envelope('b')); router.channel(envelope('c'))
    const ack = () => router.server({ id: writes.at(-1).id, result: { turn: { id: 't1' }, turnId: 't1' } })
    ack()
    router.channel(envelope('a'))
    ack(); ack()
    expect(writes.slice(1).map(rpc => rpc.params.clientUserMessageId)).toEqual(['a', 'b', 'c'])
    router.channel(envelope('c'))
    expect(writes.length).toBe(4)
    router.channel(envelope('a'))
    expect(writes.at(-1).params.clientUserMessageId).toBe('a')
    router.close()
  })

  test('uses the configured turn RPC deadline', async () => {
    const { router, writes, events } = fixture(readCodexTuiLimits({ CODEX_TUI_RPC_TIMEOUT_MS: '1' }))
    router.tui(start); router.server(bound); router.channel(envelope('a'))
    await Bun.sleep(10)
    expect(events).toContain('rpc_timeout_inbox_retained')
    router.channel(envelope('b'))
    expect(writes.length).toBe(2)
  })

  test('serializes delivery across a pending operator start and steers that exact turn', () => {
    const { router, writes } = fixture()
    router.tui(start); router.server(bound)
    router.tui({ id: 8, method: 'turn/start', params: { threadId: root } })
    router.channel(envelope('e1'))
    router.server(turn('started', 'subagent', 'different'))
    expect(writes.length).toBe(2)
    router.server(turn('started', root, 't1'))
    router.server({ id: 8, result: { turn: { id: 't1' } } })
    expect(writes[2]).toMatchObject({ method: 'turn/steer', params: { threadId: root, expectedTurnId: 't1' } })
    router.server(turn('completed', root, 't1'))
    router.server({ id: writes[2].id, result: { turnId: 't1' } })
    router.channel(envelope('e2'))
    expect(writes[3].method).toBe('turn/start')
    router.close()
  })

  test('title generation and its turn never displace the operator thread', () => {
    const { router, writes } = fixture()
    router.tui(start); router.server(bound)
    router.tui({ id: 'title', method: 'thread/start', params: { threadSource: 'thread_title' } })
    router.server({ id: 'title', result: { thread: { id: 'title-thread', status: { type: 'idle' } } } })
    router.server(turn('started', 'title-thread', 'title-turn'))
    router.channel(envelope('e'))
    expect(writes.at(-1)).toMatchObject({ method: 'turn/start', params: { threadId: root } })
    router.close()
  })

  test('holds messages during active status without an exact turn id', () => {
    const { router, writes } = fixture()
    router.tui(start); router.server(bound)
    router.server({ method: 'thread/status/changed', params: { threadId: root, status: { type: 'active' } } })
    router.channel(envelope('e'))
    expect(writes).toEqual([start])
    router.server(turn('started', root, 'known'))
    expect(writes.at(-1)).toMatchObject({ method: 'turn/steer', params: { expectedTurnId: 'known' } })
    router.close()
  })

  test.each(['systemError', 'idle'])('waits for the exact completion after %s before starting new input once', status => {
    const { router, writes, events } = fixture()
    router.tui(start); router.server(bound); router.channel(envelope('first'))
    router.server({ id: writes[1].id, result: { turn: { id: 't1' } } })
    router.server(threadStatus('active'))
    router.server(turn('started', root, 't1'))
    // The native app-server publishes the non-running status before turn/completed.
    router.server(threadStatus(status))
    router.channel(envelope('first')); router.channel(envelope('next')); router.channel(envelope('next'))
    router.server(turn('completed', 'other-thread', 't1'))
    router.server(turn('completed', root, 'unrelated-turn'))
    expect(writes).toHaveLength(2)
    router.server(turn('completed', root, 't1'))
    expect(writes).toHaveLength(3)
    expect(writes[2]).toMatchObject({ method: 'turn/start', params: { threadId: root, clientUserMessageId: 'next' } })
    router.server({ id: writes[2].id, result: { turn: { id: 't2' } } })
    router.channel(envelope('first')); router.channel(envelope('next'))
    expect(writes).toHaveLength(3)
    expect(events).toEqual(['turn_started', 'turn_started'])
    router.close()
  })

  test('a delayed start receipt cannot revive a failed turn or replay its envelope', () => {
    const { router, writes } = fixture()
    router.tui(start); router.server(bound); router.channel(envelope('first'))
    const firstRpc = writes[1].id
    router.server(threadStatus('active')); router.server(turn('started', root, 'failed'))
    router.server(turn('completed', root, 'failed'))
    router.channel(envelope('first')); router.channel(envelope('next'))
    router.server(threadStatus('systemError'))
    expect(writes).toHaveLength(2)
    router.server({ id: firstRpc, result: { turn: { id: 'failed' } } })
    expect(writes).toHaveLength(3)
    expect(writes[2]).toMatchObject({ method: 'turn/start', params: { threadId: root, clientUserMessageId: 'next' } })
    router.close()
  })

  test.each(['notLoaded', 'unknown'])('keeps an unavailable %s thread suspended after later status updates', status => {
    const { router, writes, events } = fixture()
    router.tui(start); router.server(bound); router.server(threadStatus(status))
    router.server(threadStatus('systemError')); router.server(threadStatus('idle'))
    router.channel(envelope('e'))
    expect(events).toEqual(['thread_unavailable'])
    expect(writes).toEqual([start])
    router.close()
  })

  test('keeps server requests and responses out of the private RPC id space', () => {
    const { router, writes } = fixture()
    router.tui(start); router.server(bound); router.channel(envelope('e'))
    const privateId = writes[1].id
    expect(router.server({ method: 'tool/requestUserInput', id: privateId, params: {} })).toBe(true)
    router.tui({ id: privateId, result: {} })
    expect(writes[2]).toEqual({ id: privateId, result: {} })
    expect(() => router.tui({ method: 'turn/start', id: privateId })).toThrow('reserved_rpc_id')
    router.close()
  })

  test('fails closed on a new thread request or missing root identity', () => {
    for (const method of ['thread/start', 'thread/resume', 'thread/fork', 'thread/unsubscribe']) {
      const { router, writes, events } = fixture()
      router.tui(start); router.server(bound)
      router.tui({ id: 2, method, params: { threadId: root, threadSource: 'user' } })
      router.server({ ...bound, id: 2 }); router.channel(envelope('e'))
      expect(events).toContain('thread_selection_changed')
      expect(writes.length).toBe(2)
    }
    const { router, writes, events } = fixture()
    router.tui(start); router.server({ id: 1, result: { thread: { ...bound.result.thread, parentThreadId: 'child-parent' } } })
    router.channel(envelope('e'))
    expect(events).toContain('unbound_thread')
    expect(writes).toEqual([start])
  })

  test('ignores topics, foreign recipients and incomplete receiver metadata', () => {
    const { router, writes } = fixture()
    router.tui(start); router.server(bound)
    for (const meta of [{ kind: 'topic' }, { feed: 'webhook' }, { to: 'other' }, { notifId: 'other' }, { type: 'job' }]) {
      router.channel(envelope('e', meta))
    }
    expect(writes).toEqual([start])
  })

  test('does not retry a failed steer against a different turn', () => {
    const { router, writes, events } = fixture()
    router.tui(start); router.server(bound); router.server(turn('started', root, 't1'))
    router.channel(envelope('e'))
    router.server(turn('completed', root, 't1'))
    router.server({ id: writes[1].id, error: { code: -1 } })
    router.channel(envelope('e'))
    expect(writes.length).toBe(2)
    expect(events).toContain('rpc_rejected_inbox_retained')
    router.close()
  })
})
