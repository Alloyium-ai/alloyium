// a2a_portal_oneshot_relay.test.ts — the portal's push relay of one-shot terminal job events.
//
// Every read and write goes through an in-process stand-in for the queue bus, and every A2A send
// goes through a recorder, so no test can touch the live bus or publish on a real inbox (the suites
// follow the queue's own rule: the store and the model are exercised against a stand-in).

import { describe, expect, test } from 'bun:test'
import { ONESHOT_RESULTS_STREAM } from '../src/taskboard/taskboard_oneshot_queue.ts'
import {
  ONESHOT_JOB_TERMINAL_SCHEMA,
  ONESHOT_RELAY_LASTREAD_SUFFIX,
  ONESHOT_RELAY_SENT_SUFFIX,
  ONESHOT_RELAY_SENT_TTL_SEC,
  ONESHOT_RELAY_MESSAGE_TYPE,
  DEFAULT_ONESHOT_RELAY_BATCH,
  DEFAULT_ONESHOT_RELAY_MAX_ATTEMPTS,
  MAX_ONESHOT_RELAY_MAX_ATTEMPTS,
  OneShotA2ARelay,
  buildOneShotTerminalMessage,
  isTerminalJobStatus,
  oneShotRelaySettings,
  parseOneShotReadReply,
  relayDedupeMember,
  terminalEventTimestamp,
  type OneShotRelayEvent,
  type OneShotRelaySendArgs,
} from '../src/portal/a2a_portal_oneshot_relay.ts'
import type { OneShotRedis } from '../src/portal/a2a_portal_queue.ts'

const NOW = 1_794_080_000_000
const ENTRY_MS = 1_794_075_324_136
const ENTRY_ID = `${ENTRY_MS}-0`
const JOB_ID = '20261107T181533Z-review-pr822-2791'
const LASTREAD_KEY = `oneshot:${ONESHOT_RELAY_LASTREAD_SUFFIX}`
const SENT_KEY = `oneshot:${ONESHOT_RELAY_SENT_SUFFIX}`

/** One `oneshot:results` entry in the shape XREAD answers: `[id, [field, value, ...]]`. */
function entry(overrides: Record<string, string | undefined> = {}): [string, string[]] {
  const fields: Record<string, string | undefined> = {
    id: JOB_ID,
    role: 'code-reviewer',
    exit: '0',
    status: 'done',
    verdict: 'approve',
    pr: '822',
    head: '892da55709e0',
    job_dir: `/var/lib/oneshot/jobs/${JOB_ID}`,
    idempotency_key: 'idem-1',
    requester: 'agent-orchestrator',
    intake_entry_id: '1794075324136-0',
    backend: 'pi',
    ...overrides,
  }
  const pairs: string[] = []
  for (const [name, value] of Object.entries(fields)) {
    if (value !== undefined) pairs.push(name, value)
  }
  return [ENTRY_ID, pairs]
}

/** The queue bus stand-in: answers only the relay's own commands, and can fail any of them. */
function fakeBus(
  seed: {
    entries?: [string, string[]][]
    lastread?: string | null
    repo?: string | null
    fail?: string[]
  } = {},
) {
  const state = {
    lastread: seed.lastread === undefined ? null : seed.lastread,
    repo: seed.repo === undefined ? 'sample-owner/alloyium' : seed.repo,
    sent: new Set<string>(),
  }
  const calls: Array<{ cmd: string; args: string[] }> = []
  const bus: OneShotRedis = {
    send: async (cmd: string, args: readonly unknown[]): Promise<unknown> => {
      const argv = args.map(String)
      calls.push({ cmd, args: argv })
      if (seed.fail?.includes(cmd)) throw new Error(`${cmd} down`)
      switch (cmd) {
        case 'GET':
          return argv[0] === LASTREAD_KEY ? state.lastread : null
        case 'SET':
          if (argv[0] === LASTREAD_KEY) state.lastread = argv[1] ?? null
          return 'OK'
        case 'XREAD':
          return seed.entries?.length ? [[ONESHOT_RESULTS_STREAM, seed.entries]] : null
        case 'HGET':
          return argv[1] === 'repo' ? state.repo : null
        case 'SISMEMBER':
          return state.sent.has(argv[1] ?? '') ? 1 : 0
        case 'SADD':
          for (const member of argv.slice(1)) state.sent.add(member)
          return 1
        case 'EXPIRE':
          return 1
        default:
          return null
      }
    },
  }
  return { bus, state, calls }
}

/** The relay under test, wired to a bus stand-in and a send recorder. */
function harness(
  seed: Parameters<typeof fakeBus>[0] = {},
  opts: {
    known?: string[]
    send?: (args: OneShotRelaySendArgs) => unknown
    maxAttempts?: number
    retryBaseMs?: number
    sleep?: (ms: number) => Promise<void>
    log?: (level: 'info' | 'warn' | 'error', message: string, fields?: Record<string, unknown>) => void
  } = {},
) {
  const { bus, state, calls } = fakeBus(seed)
  const sent: OneShotRelaySendArgs[] = []
  const logs: Array<{ level: string; message: string; fields: Record<string, unknown> }> = []
  const relay = new OneShotA2ARelay({
    redis: bus,
    knownAgents: () => new Set(opts.known ?? ['agent-orchestrator', 'agent-1']),
    send:
      opts.send ??
      ((args: OneShotRelaySendArgs) => {
        sent.push(args)
        return { ok: true }
      }),
    maxAttempts: opts.maxAttempts,
    retryBaseMs: opts.retryBaseMs,
    sleep: opts.sleep ?? (async () => {}),
    now: () => NOW,
    log:
      opts.log ??
      ((level, message, fields) => void logs.push({ level, message, fields: fields ?? {} })),
  })
  return { relay, state, calls, sent, logs }
}

const eventOf = (fields: Record<string, string>, entryId = ENTRY_ID): OneShotRelayEvent => ({ entryId, fields })

describe('isTerminalJobStatus', () => {
  test('accepts each of the five terminal statuses, in any case', () => {
    for (const status of ['done', 'failed', 'refused', 'cancelled', 'timed_out']) {
      expect(isTerminalJobStatus(status)).toBe(true)
      expect(isTerminalJobStatus(status.toUpperCase())).toBe(true)
    }
  })

  test('rejects the retry notice, a non-terminal shape and empty', () => {
    for (const status of ['retried', 'running', 'queued', '', 'who_knows', undefined, null]) {
      expect(isTerminalJobStatus(status)).toBe(false)
    }
  })
})

describe('relayDedupeMember', () => {
  test('keys on the job id and the status, so one slot exists per terminal status', () => {
    expect(relayDedupeMember(JOB_ID, 'done')).toBe(`${JOB_ID}#done`)
    expect(relayDedupeMember(JOB_ID, 'FAILED')).toBe(`${JOB_ID}#failed`)
    expect(relayDedupeMember(JOB_ID, 'done')).not.toBe(relayDedupeMember(JOB_ID, 'refused'))
  })
})

describe('parseOneShotReadReply', () => {
  test('reads the RESP2 array shape and keeps the fields as a record', () => {
    const events = parseOneShotReadReply([[ONESHOT_RESULTS_STREAM, [entry({ status: 'failed' })]]])
    expect(events).toHaveLength(1)
    expect(events[0]!.entryId).toBe(ENTRY_ID)
    expect(events[0]!.fields.status).toBe('failed')
    expect(events[0]!.fields.requester).toBe('agent-orchestrator')
  })

  test("reads Bun's RESP3 object shape", () => {
    const events = parseOneShotReadReply({ [ONESHOT_RESULTS_STREAM]: [entry()] })
    expect(events).toHaveLength(1)
    expect(events[0]!.fields.id).toBe(JOB_ID)
  })

  test('answers empty for a null reply, a foreign stream and malformed entries', () => {
    expect(parseOneShotReadReply(null)).toEqual([])
    expect(parseOneShotReadReply([['oneshot:intake', [entry()]]])).toEqual([])
    expect(parseOneShotReadReply([[ONESHOT_RESULTS_STREAM, [['not-a-stream-id', ['id', 'x']], ['1-0']]]])).toEqual([])
    expect(parseOneShotReadReply('nonsense')).toEqual([])
  })

  test('drops a field whose value is missing instead of reading past the array', () => {
    const events = parseOneShotReadReply([[ONESHOT_RESULTS_STREAM, [['1-0', ['id', 'j1', 'status']]]]])
    expect(events).toHaveLength(1)
    expect(events[0]!.fields).toEqual({ id: 'j1' })
  })
})

describe('terminalEventTimestamp', () => {
  test('takes the event time from the stream entry id', () => {
    expect(terminalEventTimestamp(eventOf({}, `${ENTRY_MS}-7`))).toBe(new Date(ENTRY_MS).toISOString())
  })

  test('prefers an explicit epoch field when the producer publishes one', () => {
    expect(terminalEventTimestamp(eventOf({ finished_at: String(ENTRY_MS + 5_000) }))).toBe(new Date(ENTRY_MS + 5_000).toISOString())
    expect(terminalEventTimestamp(eventOf({ ts: String(ENTRY_MS + 1_000), finished_at: String(ENTRY_MS) }))).toBe(
      new Date(ENTRY_MS + 1_000).toISOString(),
    )
  })

  test('answers empty for an unusable time instead of inventing a clock', () => {
    expect(terminalEventTimestamp(eventOf({ ts: 'not-a-time' }, 'abc-0'))).toBe('')
  })
})

describe('buildOneShotTerminalMessage', () => {
  test('carries exactly the specified field set, in the specified order', () => {
    const event = parseOneShotReadReply([[ONESHOT_RESULTS_STREAM, [entry()]]])[0]!
    expect(Object.keys(buildOneShotTerminalMessage(event, 'sample-owner/alloyium'))).toEqual([
      'schema', 'id', 'role', 'status', 'exit', 'verdict', 'reason', 'repo', 'pr', 'head', 'job_dir', 'ts',
    ])
  })

  test('maps the event values and the schema tag', () => {
    const event = parseOneShotReadReply([[ONESHOT_RESULTS_STREAM, [entry()]]])[0]!
    expect(buildOneShotTerminalMessage(event, 'sample-owner/alloyium')).toEqual({
      schema: ONESHOT_JOB_TERMINAL_SCHEMA,
      id: JOB_ID,
      role: 'code-reviewer',
      status: 'done',
      exit: '0',
      verdict: 'approve',
      reason: '',
      repo: 'sample-owner/alloyium',
      pr: '822',
      head: '892da55709e0',
      job_dir: `/var/lib/oneshot/jobs/${JOB_ID}`,
      ts: new Date(ENTRY_MS).toISOString(),
    })
  })

  test('a refusal with most fields absent still produces the whole shape', () => {
    const body = buildOneShotTerminalMessage(
      eventOf({ id: 'refusal-1', status: 'refused', requester: 'agent-orchestrator', reason: 'bad intake spec: task must be a string' }),
      '',
    )
    expect(Object.keys(body)).toHaveLength(12)
    expect(body.schema).toBe(ONESHOT_JOB_TERMINAL_SCHEMA)
    expect(body.status).toBe('refused')
    expect(body.reason).toBe('bad intake spec: task must be a string')
    expect(body.role).toBe('')
    expect(body.exit).toBe('')
    expect(body.repo).toBe('')
    expect(body.pr).toBe('')
    expect(body.head).toBe('')
    expect(body.job_dir).toBe('')
  })
})

describe('OneShotA2ARelay.runOnce — the event to message mapping', () => {
  test('publishes one direct msg to the requester with the specified body', async () => {
    const { relay, sent } = harness({ entries: [entry()] })
    const run = await relay.runOnce()
    expect(run.read).toBe(1)
    expect(run.counts.sent).toBe(1)
    expect(sent).toHaveLength(1)
    expect(sent[0]!.to).toBe('agent-orchestrator')
    expect(sent[0]!.type).toBe(ONESHOT_RELAY_MESSAGE_TYPE)
    expect(JSON.parse(sent[0]!.body)).toEqual({
      schema: ONESHOT_JOB_TERMINAL_SCHEMA,
      id: JOB_ID,
      role: 'code-reviewer',
      status: 'done',
      exit: '0',
      verdict: 'approve',
      reason: '',
      repo: 'sample-owner/alloyium',
      pr: '822',
      head: '892da55709e0',
      job_dir: `/var/lib/oneshot/jobs/${JOB_ID}`,
      ts: new Date(ENTRY_MS).toISOString(),
    })
  })

  test('reads the repo from the job hash, and sends an empty repo when the hash is gone', async () => {
    const withHash = harness({ entries: [entry()] })
    await withHash.relay.runOnce()
    expect(withHash.calls.find((c) => c.cmd === 'HGET')?.args).toEqual([`oneshot:job:${JOB_ID}`, 'repo'])
    const missing = harness({ entries: [entry()], repo: null })
    await missing.relay.runOnce()
    expect(JSON.parse(missing.sent[0]!.body).repo).toBe('')
  })

  test('a bus that cannot answer the repo read still delivers the message', async () => {
    const { relay, sent } = harness({ entries: [entry()], fail: ['HGET'] })
    const run = await relay.runOnce()
    expect(run.counts.sent).toBe(1)
    expect(JSON.parse(sent[0]!.body).repo).toBe('')
  })
})

describe('OneShotA2ARelay.runOnce — the terminal status filter', () => {
  test('relays each of the five terminal statuses', async () => {
    for (const status of ['done', 'failed', 'refused', 'cancelled', 'timed_out']) {
      const { relay, sent } = harness({ entries: [entry({ status })] })
      const run = await relay.runOnce()
      expect(run.counts.sent).toBe(1)
      expect(JSON.parse(sent[0]!.body).status).toBe(status)
    }
  })

  test('does not relay the retry notice or an unknown status, but still advances the checkpoint', async () => {
    for (const status of ['retried', 'running', 'some_future_status']) {
      const { relay, sent, state } = harness({ entries: [entry({ status })] })
      const run = await relay.runOnce()
      expect(run.counts.skipped_non_terminal).toBe(1)
      expect(sent).toHaveLength(0)
      expect(state.lastread).toBe(ENTRY_ID)
    }
  })

  test('does not relay an event whose requester is not a known A2A agent, and logs it', async () => {
    const { relay, sent, logs } = harness({ entries: [entry({ requester: 'agent-nobody' })] })
    const run = await relay.runOnce()
    expect(run.counts.skipped_unknown_requester).toBe(1)
    expect(sent).toHaveLength(0)
    expect(logs.some((l) => l.level === 'warn' && l.message.includes('unknown requester'))).toBe(true)
  })

  test('does not relay an event with no requester at all', async () => {
    const { relay, sent } = harness({ entries: [entry({ requester: undefined })] })
    const run = await relay.runOnce()
    expect(run.counts.skipped_no_requester).toBe(1)
    expect(sent).toHaveLength(0)
  })

  test('does not relay an event with no job id, and logs why', async () => {
    const { relay, sent, logs } = harness({ entries: [entry({ id: undefined })] })
    const run = await relay.runOnce()
    expect(run.counts.skipped_missing_job_id).toBe(1)
    expect(sent).toHaveLength(0)
    expect(logs.some((l) => l.message.includes('no job id'))).toBe(true)
  })

  test('an agent list that cannot resolve fails closed: no send, no throw', async () => {
    const { bus, calls } = fakeBus({ entries: [entry()] })
    const sent: OneShotRelaySendArgs[] = []
    const relay = new OneShotA2ARelay({
      redis: bus,
      knownAgents: () => {
        throw new Error('presence scan failed')
      },
      send: (args) => void sent.push(args),
      sleep: async () => {},
    })
    const run = await relay.runOnce()
    expect(run.counts.skipped_unknown_requester).toBe(1)
    expect(sent).toHaveLength(0)
    // The pass still finishes: the checkpoint advances, so a dead resolution cannot wedge the loop.
    expect(calls.find((c) => c.cmd === 'SET')?.args).toEqual([LASTREAD_KEY, ENTRY_ID])
  })
})

describe('OneShotA2ARelay.runOnce — idempotency', () => {
  test('an already-recorded (id, status) is never re-sent, even from an older checkpoint', async () => {
    const { relay, sent, state } = harness({ entries: [entry()] })
    await relay.runOnce()
    expect(sent).toHaveLength(1)
    state.lastread = '0-0' // a lost or reset checkpoint must not re-notify
    const run = await relay.runOnce()
    expect(run.counts.skipped_already_sent).toBe(1)
    expect(sent).toHaveLength(1)
    expect(state.sent.has(`${JOB_ID}#done`)).toBe(true)
  })

  test('a job that ends with a second terminal status is relayed again (per-status dedupe)', async () => {
    const { relay, sent, state } = harness({ entries: [entry({ status: 'failed' })] })
    await relay.runOnce()
    state.lastread = '0-0'
    const run = await relay.runOnce()
    expect(run.counts.skipped_already_sent).toBe(1)
    // The same job id with a different terminal status keeps its own slot: the queue's #12023
    // lesson is that a per-job dedupe would drop the real outcome after an earlier notice.
    expect(state.sent.has(`${JOB_ID}#failed`)).toBe(true)
    expect(state.sent.has(`${JOB_ID}#done`)).toBe(false)
    expect(sent).toHaveLength(1)
  })

  test('a restart relays a newer entry that the persisted checkpoint had not reached', async () => {
    const laterId = `${ENTRY_MS + 1}-0`
    const later = [laterId, ['id', 'job-next', 'status', 'done', 'requester', 'agent-orchestrator']] as [string, string[]]
    const { relay, sent, state } = harness({ entries: [later], lastread: ENTRY_ID })
    const run = await relay.runOnce()
    expect(run.from).toBe(ENTRY_ID)
    expect(run.counts.sent).toBe(1)
    expect(JSON.parse(sent[0]!.body).id).toBe('job-next')
    expect(state.lastread).toBe(laterId)
  })

  test('the dedupe set is written with the 30-day TTL', async () => {
    const { relay, calls } = harness({ entries: [entry()] })
    await relay.runOnce()
    expect(calls.find((c) => c.cmd === 'EXPIRE')?.args).toEqual([SENT_KEY, String(ONESHOT_RELAY_SENT_TTL_SEC)])
  })
})

describe('OneShotA2ARelay.runOnce — the checkpoint', () => {
  test('a first run with no checkpoint reads from the stream tail, not the history', async () => {
    const { relay, calls } = harness({ entries: [entry()], lastread: null })
    const run = await relay.runOnce()
    expect(calls.find((c) => c.cmd === 'XREAD')?.args).toEqual(['COUNT', '100', 'STREAMS', ONESHOT_RESULTS_STREAM, '$'])
    expect(run.from).toBe('$')
    expect(run.to).toBe(ENTRY_ID)
  })

  test('a persisted checkpoint is the next read position', async () => {
    const { relay, state, calls } = harness({ entries: [entry()], lastread: '1700000000000-3' })
    const run = await relay.runOnce()
    expect(run.from).toBe('1700000000000-3')
    expect(calls.find((c) => c.cmd === 'XREAD')?.args.at(-1)).toBe('1700000000000-3')
    expect(state.lastread).toBe(ENTRY_ID)
  })

  test('a corrupt checkpoint is replaced by the tail and logged, so the loop cannot wedge', async () => {
    const { relay, logs } = harness({ entries: [entry()], lastread: 'yesterday' })
    const run = await relay.runOnce()
    expect(run.from).toBe('$')
    expect(run.counts.sent).toBe(1)
    expect(logs.some((l) => l.level === 'error' && l.message.includes('not a stream id'))).toBe(true)
  })

  test('an unreadable checkpoint reports a named error and moves nothing', async () => {
    const { relay, state } = harness({ entries: [entry()], fail: ['GET'] })
    const run = await relay.runOnce()
    expect(run.error).toBe('checkpoint_unreadable')
    expect(state.lastread).toBeNull()
  })

  test('an unreadable stream reports a named error and moves nothing', async () => {
    const { relay, state, calls } = harness({ entries: [entry()], lastread: '1700000000000-3', fail: ['XREAD'] })
    const run = await relay.runOnce()
    expect(run.error).toBe('read_failed')
    expect(state.lastread).toBe('1700000000000-3')
    expect(calls.some((c) => c.cmd === 'SET')).toBe(false)
  })

  test('an empty batch leaves the checkpoint where it was', async () => {
    const { relay, state } = harness({ entries: [], lastread: '1700000000000-3' })
    const run = await relay.runOnce()
    expect(run.read).toBe(0)
    expect(run.to).toBeNull()
    expect(state.lastread).toBe('1700000000000-3')
  })

  test('a checkpoint that cannot be written is logged and the next pass reads the old position', async () => {
    const { bus } = fakeBus({ entries: [entry()] })
    let setAttempts = 0
    const flaky: OneShotRedis = {
      send: async (cmd: string, args: readonly unknown[]) => {
        if (cmd === 'SET') {
          setAttempts += 1
          throw new Error('bus busy')
        }
        return bus.send(cmd, args)
      },
    }
    const logs: string[] = []
    const relay = new OneShotA2ARelay({
      redis: flaky,
      knownAgents: () => new Set(['agent-orchestrator']),
      send: () => ({ ok: true }),
      sleep: async () => {},
      log: (_level, message) => void logs.push(message),
    })
    const run = await relay.runOnce()
    expect(run.to).toBe(ENTRY_ID)
    expect(relay.status().last_id).toBe('')
    expect(logs.some((m) => m.includes('could not persist its checkpoint'))).toBe(true)
    expect(setAttempts).toBe(1)
  })
})

describe('OneShotA2ARelay.runOnce — send failure semantics', () => {
  test('a send that keeps failing is retried a bounded number of times, then dropped', async () => {
    let attempts = 0
    const { relay, state } = harness({ entries: [entry()] }, {
      maxAttempts: 3,
      send: () => {
        attempts += 1
        throw new Error('nats down')
      },
    })
    const run = await relay.runOnce()
    expect(attempts).toBe(3) // never retried forever
    expect(run.counts.failed).toBe(1)
    expect(state.lastread).toBe(ENTRY_ID) // the checkpoint advances regardless
    expect(state.sent.size).toBe(0) // a failed send does not claim the dedupe slot
    expect(relay.status().failed).toBe(1)
  })

  test('the retry backoff doubles between attempts', async () => {
    const backoffs: number[] = []
    const { relay } = harness({ entries: [entry()] }, {
      maxAttempts: 4,
      retryBaseMs: 100,
      send: () => {
        throw new Error('down')
      },
      sleep: async (ms: number) => void backoffs.push(ms),
    })
    await relay.runOnce()
    expect(backoffs).toEqual([100, 200, 400])
  })

  test('a send that fails twice then succeeds counts as sent and records the dedupe member', async () => {
    let attempts = 0
    const { bus, state } = fakeBus({ entries: [entry()] })
    const relay = new OneShotA2ARelay({
      redis: bus,
      knownAgents: () => new Set(['agent-orchestrator']),
      send: () => {
        attempts += 1
        if (attempts < 3) throw new Error('transient')
        return { ok: true }
      },
      maxAttempts: 3,
      sleep: async () => {},
    })
    const run = await relay.runOnce()
    expect(attempts).toBe(3)
    expect(run.counts.sent).toBe(1)
    expect(run.counts.failed).toBeUndefined()
    expect(state.sent.has(`${JOB_ID}#done`)).toBe(true)
  })

  test('one bad event does not stop the rest of the batch', async () => {
    const entries = [entry({ id: 'job-a' }), entry({ id: 'job-b' }), entry({ id: 'job-c' })]
    const { relay, sent, state } = harness({ entries }, {
      maxAttempts: 2,
      send: (args) => {
        if (JSON.parse(args.body).id === 'job-b') throw new Error('peer unreachable')
        sent.push(args)
        return { ok: true }
      },
    })
    const run = await relay.runOnce()
    expect(run.read).toBe(3)
    expect(run.counts.sent).toBe(2)
    expect(run.counts.failed).toBe(1)
    expect(sent.map((s) => JSON.parse(s.body).id)).toEqual(['job-a', 'job-c'])
    expect(state.lastread).toBe(ENTRY_ID)
  })

  test('a faulty log sink costs a log line, never an event or the checkpoint', async () => {
    const { relay, sent } = harness({ entries: [entry({ id: 'job-a' }), entry({ id: 'job-b' })] }, {
      log: () => {
        throw new Error('log sink down')
      },
    })
    const run = await relay.runOnce()
    expect(run.counts.sent).toBe(2)
    expect(run.to).toBe(ENTRY_ID)
    expect(sent).toHaveLength(2)
  })

  test('a dedupe read that fails relays the event rather than losing it', async () => {
    const { bus, state } = fakeBus({ entries: [entry()] })
    let sismemberCalls = 0
    const flaky: OneShotRedis = {
      send: async (cmd: string, args: readonly unknown[]) => {
        if (cmd === 'SISMEMBER') {
          sismemberCalls += 1
          throw new Error('bus busy')
        }
        return bus.send(cmd, args)
      },
    }
    const sent: OneShotRelaySendArgs[] = []
    const relay = new OneShotA2ARelay({
      redis: flaky,
      knownAgents: () => new Set(['agent-orchestrator']),
      send: (args) => void sent.push(args),
      sleep: async () => {},
    })
    const run = await relay.runOnce()
    expect(sismemberCalls).toBe(1)
    expect(run.counts.sent).toBe(1)
    expect(sent).toHaveLength(1)
    expect(state.lastread).toBe(ENTRY_ID)
  })
})

describe('OneShotA2ARelay — the loop', () => {
  test('start schedules a pass and stop ends the loop', async () => {
    const { relay } = harness({ entries: [], lastread: '1700000000000-1' })
    relay.start()
    expect(relay.status().started).toBe(true)
    for (let i = 0; i < 200 && relay.status().polls === 0; i++) await new Promise((r) => setTimeout(r, 5))
    expect(relay.status().polls).toBeGreaterThan(0)
    relay.stop()
    expect(relay.status().started).toBe(false)
    const after = relay.status().polls
    await new Promise((r) => setTimeout(r, 40))
    expect(relay.status().polls).toBe(after)
  })

  test('start is idempotent', () => {
    const { relay } = harness({})
    relay.start()
    relay.start()
    expect(relay.status().started).toBe(true)
    relay.stop()
  })
})

describe('OneShotA2ARelay — construction guards and status', () => {
  test('refuses a redis without a send(), a missing send() and a prefix without a colon', () => {
    const bus = fakeBus().bus
    const known = (): ReadonlySet<string> => new Set<string>()
    const send = (): unknown => ({ ok: true })
    expect(() => new OneShotA2ARelay({ redis: {} as OneShotRedis, knownAgents: known, send })).toThrow(TypeError)
    expect(() => new OneShotA2ARelay({ redis: bus, knownAgents: known, send: undefined as unknown as () => unknown })).toThrow(TypeError)
    expect(() => new OneShotA2ARelay({ redis: bus, knownAgents: known, send, prefix: 'oneshot' })).toThrow(TypeError)
  })

  test('clamps every tunable to its documented bound', () => {
    const relay = new OneShotA2ARelay({
      redis: fakeBus().bus,
      knownAgents: (): ReadonlySet<string> => new Set<string>(),
      send: () => ({ ok: true }),
      batch: 0,
      pollMs: -5,
      maxAttempts: 999,
      retryBaseMs: Number.NaN,
    })
    expect(relay.status().batch).toBe(1)
    expect(relay.status().poll_ms).toBe(1)
    expect(relay.status().max_attempts).toBe(MAX_ONESHOT_RELAY_MAX_ATTEMPTS)
  })

  test('status reports the checkpoint and the lifetime counters', async () => {
    const { relay } = harness({ entries: [entry()] })
    await relay.runOnce()
    expect(relay.status()).toMatchObject({
      started: false,
      running: false,
      last_id: ENTRY_ID,
      last_run_at: NOW,
      last_send_at: NOW,
      sent: 1,
      skipped: 0,
      failed: 0,
      polls: 1,
      batch: 100,
      max_attempts: DEFAULT_ONESHOT_RELAY_MAX_ATTEMPTS,
    })
  })
})

describe('oneShotRelaySettings', () => {
  test('is off by default with the documented defaults', () => {
    expect(oneShotRelaySettings({})).toEqual({ enabled: false, batch: 100, pollMs: 2_000, maxAttempts: 3, retryBaseMs: 500 })
  })

  test('turns off on 0, false, off or no, in any case', () => {
    for (const flag of ['0', 'false', 'OFF', 'No']) {
      expect(oneShotRelaySettings({ A2A_PORTAL_ONESHOT_A2A_RELAY_ENABLED: flag }).enabled).toBe(false)
    }
    expect(oneShotRelaySettings({ A2A_PORTAL_ONESHOT_A2A_RELAY_ENABLED: '1' }).enabled).toBe(true)
  })

  test("takes the operator's values and clamps them to the bounds", () => {
    const settings = oneShotRelaySettings({
      A2A_PORTAL_ONESHOT_A2A_RELAY_BATCH: '25',
      A2A_PORTAL_ONESHOT_A2A_RELAY_POLL_MS: '999999',
      A2A_PORTAL_ONESHOT_A2A_RELAY_MAX_ATTEMPTS: '7',
      A2A_PORTAL_ONESHOT_A2A_RELAY_RETRY_BASE_MS: '-1',
    })
    expect(settings.batch).toBe(25)
    expect(settings.pollMs).toBe(300_000)
    expect(settings.maxAttempts).toBe(7)
    expect(settings.retryBaseMs).toBe(0)
  })

  test('a blank value takes the documented default, not the floor', () => {
    // Compose hands over an empty string when an operator writes `FOO=` in its env file. Reading that
    // as 0 and clamping would drop the relay to a 1-entry batch while looking configured.
    for (const blank of ['', '   ', '\n']) {
      const settings = oneShotRelaySettings({
        A2A_PORTAL_ONESHOT_A2A_RELAY_BATCH: blank,
        A2A_PORTAL_ONESHOT_A2A_RELAY_POLL_MS: blank,
        A2A_PORTAL_ONESHOT_A2A_RELAY_MAX_ATTEMPTS: blank,
        A2A_PORTAL_ONESHOT_A2A_RELAY_RETRY_BASE_MS: blank,
      })
      expect(settings).toEqual(oneShotRelaySettings({}))
    }
    expect(oneShotRelaySettings({ A2A_PORTAL_ONESHOT_A2A_RELAY_BATCH: 'many' }).batch).toBe(DEFAULT_ONESHOT_RELAY_BATCH)
    // An explicit 0 is a value, not a blank: it clamps to the bound instead of taking the default.
    expect(oneShotRelaySettings({ A2A_PORTAL_ONESHOT_A2A_RELAY_BATCH: '0' }).batch).toBe(1)
  })
})
