// Dispatcher intake wire (ticket 13453, decision D5): the live one-shot owner on nodee refuses an
// unknown job field, measured as `status=refused reason='unknown job field "pr_base"'`. The local and
// stored spec keep `pr_base`; the stream entry does not (ported from the live dispatcher 1080bfec).
// The key parser also reads the per-event key form that the live dispatcher wrote, so a job in flight
// at the cutover still maps to its ticket. The client XADD path is covered by the intake contract test
// of tests/taskboard_oneshot_queue.test.ts.
import { describe, expect, test } from 'bun:test'
import { createHash } from 'node:crypto'
import { buildOneshotIntakeSpec, oneshotOwnerWireSpec, oneshotTaskIdFromKey } from '../src/taskboard/taskboard_oneshot_queue.ts'
import { RedisOneshotIntakeLedger } from '../src/taskboard/taskboard_oneshot_receipts.ts'

const release = 'release-01.11.05a'
const spec = () => buildOneshotIntakeSpec({ taskId: 12969, repo: 'sample-owner/alloyium', base: release, branch: 'feat/12969-wire',
  prompt: 'Small controlled build.', endpoint: 'east', priority: 50, eventId: 'event-A' })

describe('owner wire spec', () => {
  test('the local spec keeps pr_base and the wire entry drops only pr_base', () => {
    const planned = spec(), wire = oneshotOwnerWireSpec(planned)
    expect(planned.pr_base).toBe(release)
    expect(wire).not.toHaveProperty('pr_base')
    const { pr_base: _dropped, ...rest } = planned
    expect(wire).toEqual(rest)
  })

  test('a spec whose PR target differs from base cannot be published', () => {
    expect(() => oneshotOwnerWireSpec({ ...spec(), pr_base: 'release-01.10.07a' })).toThrow('oneshot_owner_publication_base_mismatch')
    expect(oneshotOwnerWireSpec({ ...spec(), pr_base: undefined })).not.toHaveProperty('pr_base')
  })

  test('the atomic receipt stores the full spec and hands the owner wire spec to the stream', async () => {
    const evals: unknown[][] = []
    const redis = { async send(command: string, args: unknown[]) {
      expect(command).toBe('EVAL'); evals.push(args)
      return [JSON.stringify({ id: '1-0', spec: JSON.parse(String(args[6])) }), 'new']
    } }
    const ledger = new RedisOneshotIntakeLedger(redis as never, 60, 'fixture:intake:')
    const receipt = await ledger.submitAtomic('taskboard:12969', 'event-A', 'oneshot:intake', spec())
    expect(receipt.spec.pr_base).toBe(release)
    const [script, keys] = evals[0]!
    expect(String(script)).toContain("redis.call('XADD', KEYS[3], '*', 'spec', ARGV[4])")
    expect(keys).toBe(4)
    expect(JSON.parse(String(evals[0]![6]))).toHaveProperty('pr_base', release)
    expect(JSON.parse(String(evals[0]![9]))).not.toHaveProperty('pr_base')
  })
})

describe('intake key parser', () => {
  const eventKey = (task: number, event: string) => `taskboard:${task}:event:${createHash('sha256').update(event).digest('hex')}`

  test('the per-event key of the live dispatcher maps to its ticket (read-only acceptance)', () => {
    expect(oneshotTaskIdFromKey(eventKey(12969, 'event-A'))).toBe(12969)
    expect(oneshotTaskIdFromKey('taskboard:12969')).toBe(12969)
  })

  test('malformed per-event keys are refused', () => {
    const good = eventKey(12969, 'event-A')
    for (const bad of [good.replace(/.$/, 'z'), good.slice(0, -1), `${good}0`, 'taskboard:12969:event:', 'taskboard:0:event:' + 'a'.repeat(64),
      'taskboard:12969:other:' + 'a'.repeat(64), good.toUpperCase()]) {
      expect(oneshotTaskIdFromKey(bad), bad).toBeNull()
    }
  })

  test('new intake keeps the per-task key form', () => {
    expect(spec().idempotency_key).toBe('taskboard:12969')
  })
})
