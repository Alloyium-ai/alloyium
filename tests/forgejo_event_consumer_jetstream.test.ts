import { describe, expect, test } from 'bun:test'
import { AckPolicy, DeliverPolicy, nanos, type ConsumerConfig, type ConsumerInfo } from 'nats'
import { forgejoEventSubject } from '../src/forgejo/forgejo_event_envelope.ts'
import { ConsumerIdentityConflict, consumerPlan, ensureConsumer, filterSubjects, identityMismatch, tunableUpdate, type ConsumerApi } from '../src/forgejo/forgejo_event_consumer_jetstream.ts'

const SETTINGS = {
  nats: { url: 'nats://bus.test:4222', stream: 'FORGEJO_EVENTS', subjectPrefix: 'forgejo.v1', durable: 'forgejo-event-consumer-dev', connectTimeoutMs: 5000 },
  consumer: { ackWaitSeconds: 60, maxDeliver: 50, maxAckPending: 100 },
}

/** True when a NATS subject matches a filter with `*` and `>` wildcards. */
function subjectMatches(filter: string, subject: string): boolean {
  const f = filter.split('.')
  const s = subject.split('.')
  for (let i = 0; i < f.length; i++) {
    if (f[i] === '>') return s.length > i
    if (f[i] !== '*' && f[i] !== s[i]) return false
  }
  return f.length === s.length
}

function fakeApi(found: Partial<ConsumerConfig> | 'missing' | Error) {
  const calls: Array<[string, unknown]> = []
  const api: ConsumerApi = {
    info: async () => {
      calls.push(['info', null])
      if (found === 'missing') throw Object.assign(new Error('consumer not found'), { code: '404' })
      if (found instanceof Error) throw found
      return { config: found } as ConsumerInfo
    },
    add: async (_stream, config) => { calls.push(['add', config]); return {} as ConsumerInfo },
    update: async (_stream, _durable, config) => { calls.push(['update', config]); return {} as ConsumerInfo },
  }
  return { api, calls }
}

describe('consumer plan', () => {
  test('filters the four PR trigger actions and review.approved, and matches the bridge subjects', () => {
    const filters = filterSubjects('forgejo.v1')
    expect(filters).toEqual([
      'forgejo.v1.*.*.pr.*.opened', 'forgejo.v1.*.*.pr.*.reopened', 'forgejo.v1.*.*.pr.*.synchronized',
      'forgejo.v1.*.*.pr.*.draft_changed', 'forgejo.v1.*.*.pr.*.review.approved',
    ])
    for (const kind of ['pr.opened', 'pr.reopened', 'pr.synchronized', 'pr.draft_changed', 'review.approved']) {
      const subject = forgejoEventSubject('example-team', 'oneshot.sandbox', 'pr:7', kind)
      expect(filters.some((filter) => subjectMatches(filter, subject))).toBe(true)
    }
    for (const kind of ['pr.closed', 'pr.merged', 'review.changes_requested', 'review.commented', 'review.dismissed']) {
      expect(filters.some((filter) => subjectMatches(filter, forgejoEventSubject('o', 'r', 'pr:7', kind)))).toBe(false)
    }
  })

  test('is a durable pull consumer with explicit ack and deliver policy new', () => {
    expect(consumerPlan(SETTINGS)).toEqual({
      durable_name: 'forgejo-event-consumer-dev',
      ack_policy: AckPolicy.Explicit,
      deliver_policy: DeliverPolicy.New,
      filter_subjects: filterSubjects('forgejo.v1'),
      ack_wait: nanos(60_000),
      max_deliver: 50,
      max_ack_pending: 100,
    })
  })

  test('identityMismatch names a push consumer, ack none and other filters', () => {
    const plan = consumerPlan(SETTINGS)
    expect(identityMismatch(plan, { ...plan, filter_subjects: [...plan.filter_subjects!].reverse() })).toEqual([])
    expect(identityMismatch(plan, { ...plan, ack_policy: AckPolicy.None, deliver_subject: 'inbox' })).toEqual(['ack_policy', 'deliver_subject'])
    expect(identityMismatch(plan, { ack_policy: AckPolicy.Explicit, deliver_policy: DeliverPolicy.New, filter_subject: 'forgejo.v1.>' })).toEqual(['filter_subjects'])
  })

  test('tunableUpdate is null when the consumer already has the tunables', () => {
    const plan = consumerPlan(SETTINGS)
    expect(tunableUpdate(SETTINGS, plan)).toBeNull()
    expect(tunableUpdate(SETTINGS, { ...plan, max_deliver: 20 })).toEqual({ ack_wait: nanos(60_000), max_deliver: 50, max_ack_pending: 100 })
  })
})

describe('ensureConsumer', () => {
  test('creates the consumer when it is missing', async () => {
    const { api, calls } = fakeApi('missing')
    expect(await ensureConsumer(api, SETTINGS)).toBe('created')
    expect(calls.map(([name]) => name)).toEqual(['info', 'add'])
    expect(calls[1][1]).toEqual(consumerPlan(SETTINGS))
  })

  test('accepts a matching consumer and updates changed tunables in place', async () => {
    expect(await ensureConsumer(fakeApi(consumerPlan(SETTINGS)).api, SETTINGS)).toBe('ok')
    const { api, calls } = fakeApi({ ...consumerPlan(SETTINGS), ack_wait: nanos(300_000) })
    expect(await ensureConsumer(api, SETTINGS)).toBe('updated')
    expect(calls.map(([name]) => name)).toEqual(['info', 'update'])
  })

  test('refuses a consumer of the same name with another identity and changes nothing', async () => {
    const { api, calls } = fakeApi({ ...consumerPlan(SETTINGS), ack_policy: AckPolicy.None })
    await expect(ensureConsumer(api, SETTINGS)).rejects.toBeInstanceOf(ConsumerIdentityConflict)
    expect(calls.map(([name]) => name)).toEqual(['info'])
  })

  test('a bus error other than not-found is raised', async () => {
    await expect(ensureConsumer(fakeApi(new Error('timeout')).api, SETTINGS)).rejects.toThrow('timeout')
  })
})
