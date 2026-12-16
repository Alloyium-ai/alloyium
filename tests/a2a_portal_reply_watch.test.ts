import { describe, expect, test } from 'bun:test'
import { findTerminalPortalReply, portalReplyOutcome, watchForReply, type DeliveryWait } from '../src/portal/a2a_portal_reply_watch.ts'

test('portal reply watch ignores a turn-start reply and finds the final result', () => {
  const started = { id: 'start', from: 'agent-1', to: 'a2a-portal', corr: 'send-1', t: 1000, body: '{"schema":"codex.turn.started.v1"}' }
  const wrong = { id: 'wrong', from: 'agent-2', to: 'a2a-portal', corr: 'send-1', t: 1001, body: 'other agent' }
  expect(findTerminalPortalReply([started, wrong], 'agent-1', 'a2a-portal', 'send-1')).toBeNull()
  const terminal = { ...started, id: 'final', t: 1002, body: '{"schema":"codex.turn.completed.v1"}' }
  expect(findTerminalPortalReply([started, wrong, terminal], 'agent-1', 'a2a-portal', 'send-1')?.id).toBe('final')
})

test('the portal marks a terminal worker failure as failed', () => {
  const failed = '{"schema":"codex.turn.failed.v1","error":"capacity-unavailable"}'
  expect(portalReplyOutcome(failed)).toBe('failed')
  expect(portalReplyOutcome('{"schema":"codex.turn.completed.v1","output":"PONG"}')).toBe('reply')
})

test('an older callback does not hide an earlier arriving terminal reply', () => {
  const terminal = { id: 'final', from: 'agent-1', to: 'a2a-portal', corr: 'send-1', t: 2000,
    body: '{"schema":"codex.turn.completed.v1"}' }
  const delayedOld = { ...terminal, id: 'old-start', t: 1, body: '{"schema":"codex.turn.started.v1"}' }
  expect(findTerminalPortalReply([terminal, delayedOld], 'agent-1', 'a2a-portal', 'send-1')?.id).toBe('final')
})

test('a verified reply with a skewed peer timestamp still matches its correlation', () => {
  const terminal = { id: 'clock-skew', from: 'agent-1', to: 'a2a-portal', corr: 'bus-1', t: 1,
    body: '{"schema":"codex.turn.completed.v1"}' }
  expect(findTerminalPortalReply([terminal], 'agent-1', 'a2a-portal', 'bus-1')?.id).toBe('clock-skew')
})

// Virtual clock: now() reads current time, sleep(ms) advances it and records the interval.
// No real timers — the whole suite runs synchronously in well under a second.
function fakeClock(start = 0) {
  let t = start
  const sleeps: number[] = []
  return {
    now: () => t,
    sleep: async (ms: number) => { sleeps.push(ms); t += ms },
    sleeps,
  }
}

describe('watchForReply', () => {
  test('reply found immediately → status reply, waited_ms 0, never sleeps', async () => {
    const clock = fakeClock()
    let calls = 0
    const res: DeliveryWait = await watchForReply({
      findReply: () => { calls++; return { id: 'reply-1' } },
      timeoutMs: 120_000,
      pollMs: 250,
      now: clock.now,
      sleep: clock.sleep,
    })
    expect(res).toEqual({ status: 'reply', reply_id: 'reply-1', waited_ms: 0 })
    expect(calls).toBe(1)
    expect(clock.sleeps.length).toBe(0)
  })

  test('reply found after N polls → sleeps twice with max(50, pollMs)', async () => {
    const clock = fakeClock()
    const seq: (null | { id: string })[] = [null, null, { id: 'reply-2' }]
    let i = 0
    const res = await watchForReply({
      findReply: () => seq[i++] ?? null,
      timeoutMs: 120_000,
      pollMs: 250,
      now: clock.now,
      sleep: clock.sleep,
    })
    expect(res).toEqual({ status: 'reply', reply_id: 'reply-2', waited_ms: 500 })
    expect(clock.sleeps).toEqual([250, 250])
  })

  test('never replies → status timeout with timeout_ms === timeoutMs', async () => {
    const clock = fakeClock()
    let calls = 0
    const res = await watchForReply({
      findReply: () => { calls++; return null },
      timeoutMs: 1_000,
      pollMs: 250,
      now: clock.now,
      sleep: clock.sleep,
    })
    expect(res).toEqual({ status: 'timeout', timeout_ms: 1_000 })
    // deadline=1000, interval=250 → polls at t=0,250,500,750 then t=1000 is not < 1000
    expect(calls).toBe(4)
    expect(clock.sleeps).toEqual([250, 250, 250, 250])
  })

  test('timeoutMs 0 → disabled without polling or sleeping', async () => {
    const clock = fakeClock()
    let calls = 0
    const res = await watchForReply({
      findReply: () => { calls++; return { id: 'x' } },
      timeoutMs: 0,
      pollMs: 250,
      now: clock.now,
      sleep: clock.sleep,
    })
    expect(res).toEqual({ status: 'disabled' })
    expect(calls).toBe(0)
    expect(clock.sleeps.length).toBe(0)
  })

  test('poll floor: pollMs 10 → sleeps are 50', async () => {
    const clock = fakeClock()
    const seq: (null | { id: string })[] = [null, { id: 'reply-5' }]
    let i = 0
    const res = await watchForReply({
      findReply: () => seq[i++] ?? null,
      timeoutMs: 120_000,
      pollMs: 10,
      now: clock.now,
      sleep: clock.sleep,
    })
    expect(res.status).toBe('reply')
    expect(clock.sleeps).toEqual([50])
  })
})
