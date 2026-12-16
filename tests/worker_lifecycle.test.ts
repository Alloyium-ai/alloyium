import { describe, expect, test } from 'bun:test'
import {
  WorkerLifecycleTracker,
  publicWorkerJobRef,
  sanitizeWorkerLifecycle,
  staleJobVerdict,
  workerTerminalOutcomeForStatus,
  workerCleanupMetadata,
  WORKER_LIFECYCLE_EVENT_SCHEMA,
  launcherLifecycleEvent,
  workerLifecycleEvent,
} from '../src/workers/worker_lifecycle.ts'
import { DEFAULT_WORKER_RECOVERY_POLICY, sanitizeWorkerRecoveryPolicy } from '../src/workers/worker_recovery_policy.ts'
import { resolve } from 'node:path'

const POLICY = DEFAULT_WORKER_RECOVERY_POLICY

const rollbackRunbook = await Bun.file(
  resolve(import.meta.dir, '../docs/runbooks/worker-rollback.md'),
).text()

function clock(start = Date.parse('2026-07-11T12:00:00.000Z')) {
  let now = start
  return { now: () => now, advance: (ms: number) => { now += ms } }
}

describe('truthful worker lifecycle and admission', () => {
  test('live queue limits preserve active work and reject unrepresentable protocol counts', () => {
    const lifecycle = new WorkerLifecycleTracker({ policyEligible: true, maxQueue: 2 })
    lifecycle.markReady()
    lifecycle.queue('working')
    lifecycle.start('working')
    expect(lifecycle.setMaxQueue(3)).toBe(true)
    expect(lifecycle.snapshot()).toMatchObject({ state: 'running', active_count: 1, max_queue: 3 })
    expect(sanitizeWorkerLifecycle(lifecycle.snapshot())).not.toBeNull()
    for (const invalid of [0, -1, 1.5, 1025]) expect(() => lifecycle.setMaxQueue(invalid)).toThrow('worker_lifecycle_queue_limit_invalid')
    lifecycle.finish('working', 'completed', true)
    expect(lifecycle.snapshot()).toMatchObject({ state: 'idle', active_count: 0, max_queue: 3 })
    expect(lifecycle.setMaxQueue(1)).toBe(true)
    expect(lifecycle.snapshot().max_queue).toBe(1)
  })
  test('starting is unavailable; idle admits exactly one queued/running job', () => {
    const c = clock()
    const lifecycle = new WorkerLifecycleTracker({ policyEligible: true, now: c.now })
    expect(lifecycle.snapshot()).toMatchObject({ state: 'starting', runtime_ready: false, can_accept_jobs: false })
    lifecycle.markReady()
    expect(lifecycle.snapshot()).toMatchObject({ state: 'idle', runtime_ready: true, can_accept_jobs: true })
    expect(lifecycle.queue('job-one')).toEqual({ ok: true })
    expect(lifecycle.snapshot()).toMatchObject({ state: 'queued', queue_count: 1, active_count: 0, can_accept_jobs: false })
    expect(lifecycle.queue('job-two')).toEqual({ ok: false, reason: 'capacity-unavailable' })
    expect(lifecycle.start('job-one')).toBe(true)
    expect(lifecycle.snapshot()).toMatchObject({ state: 'running', queue_count: 0, active_count: 1, can_accept_jobs: false })
  })

  test('successful preserve/reusable work returns idle only after terminal delivery', () => {
    const lifecycle = new WorkerLifecycleTracker({ policyEligible: true, cleanupPolicy: 'preserve' })
    lifecycle.markReady(); lifecycle.queue('success'); lifecycle.start('success')
    lifecycle.finish('success', 'completed', true)
    expect(lifecycle.snapshot()).toMatchObject({
      state: 'idle',
      active_count: 0,
      can_accept_jobs: true,
      cleanup: { policy: 'preserve', reusable: true, renewal: 'idle-after-success' },
      last_terminal: { outcome: 'completed', delivered: true },
    })
  })

  test('remove-after-job becomes terminal after delivery and never reopens admission', () => {
    const lifecycle = new WorkerLifecycleTracker({ policyEligible: true, cleanupPolicy: 'remove-after-job' })
    lifecycle.markReady(); lifecycle.queue('ephemeral'); lifecycle.start('ephemeral')
    lifecycle.finish('ephemeral', 'completed', true)
    expect(lifecycle.snapshot()).toMatchObject({
      state: 'terminal',
      can_accept_jobs: false,
      cleanup: { reuse_intent: 'ephemeral', reusable: false, retire_after_terminal: true, renewal: 'never' },
      last_terminal: { outcome: 'completed', delivered: true },
    })
  })

  test('drain closes admission but preserves queued/running work until terminal', () => {
    const lifecycle = new WorkerLifecycleTracker({ policyEligible: true })
    lifecycle.markReady(); lifecycle.queue('long-job'); lifecycle.start('long-job')
    lifecycle.drain('max-lifetime', '2026-07-11T12:01:00.000Z')
    expect(lifecycle.snapshot()).toMatchObject({ state: 'draining', active_count: 1, can_accept_jobs: false })
    expect(lifecycle.queue('new-job')).toEqual({ ok: false, reason: 'lifecycle-draining' })
    lifecycle.finish('long-job', 'completed', true)
    expect(lifecycle.snapshot()).toMatchObject({ state: 'terminal', active_count: 0, can_accept_jobs: false })
  })

  // A failed terminal still closes admission, but only for a bounded backoff that the
  // record publishes as retry_at, and the worker reopens by itself when it ends.
  test('failed terminal clears running, backs off with a published retry_at, and reopens by itself', () => {
    const c = clock()
    const lifecycle = new WorkerLifecycleTracker({ policyEligible: true, now: c.now })
    lifecycle.markReady(); lifecycle.queue('failed'); lifecycle.start('failed')
    lifecycle.finish('failed', 'failed', true)
    expect(lifecycle.snapshot()).toMatchObject({
      state: 'error', queue_count: 0, active_count: 0, can_accept_jobs: false,
      reason: 'runtime-failure-backoff', last_terminal: { outcome: 'failed', delivered: true },
      retry_at: new Date(c.now() + POLICY.errorBackoffBaseMs).toISOString(),
    })
    expect(lifecycle.recoveryDue()).toBe('none')
    c.advance(POLICY.errorBackoffBaseMs)
    expect(lifecycle.recoveryDue()).toBe('reopen')
    expect(lifecycle.completeRecovery()).toBe(true)
    expect(lifecycle.snapshot()).toMatchObject({ state: 'idle', can_accept_jobs: true, reason: 'recovered-after-backoff' })
    expect(lifecycle.snapshot().retry_at).toBeUndefined()
  })

  // A delivered `timeout`/`cancelled` terminal describes the JOB's fate, not the
  // worker's health. Treating it as a worker fault is what killed agent-1 four times in one
  // night: the heartbeat wake turn exceeded its bound, finished with timedOut=true, and the
  // agent went to `error` permanently while its container stayed up and healthy.
  test.each([
    ['timeout', 'timeout'],
    ['cancelled', 'cancelled'],
  ] as const)('%s terminal keeps a reusable worker available, like a delivered rejection', (_label, outcome) => {
    const lifecycle = new WorkerLifecycleTracker({ policyEligible: true })
    lifecycle.markReady(); lifecycle.queue(outcome); lifecycle.start(outcome)
    lifecycle.finish(outcome, outcome, true)
    expect(lifecycle.snapshot()).toMatchObject({
      state: 'idle', queue_count: 0, active_count: 0, can_accept_jobs: true,
      reason: `reusable-after-${outcome}`, last_terminal: { outcome, delivered: true },
    })
    // and it must genuinely take the next job, not merely report idle
    expect(lifecycle.queue('next-job')).toMatchObject({ ok: true })
  })

  // A failed delivery is a debt to retry in the background, not a reason to refuse work.
  test('an UNDELIVERED timeout terminal keeps the worker open and records the debt', () => {
    const lifecycle = new WorkerLifecycleTracker({ policyEligible: true })
    lifecycle.markReady(); lifecycle.queue('t'); lifecycle.start('t')
    lifecycle.finish('t', 'timeout', false)
    expect(lifecycle.snapshot()).toMatchObject({
      state: 'idle', can_accept_jobs: true, reason: 'reusable-after-timeout-delivery-retrying',
      last_terminal: { outcome: 'timeout', delivered: false },
      delivery_debt: { outcome: 'timeout', delivered: false, job_ref: publicWorkerJobRef('t') },
    })
  })

  // A non-reusable/retiring worker must still retire, not linger as idle.
  test('a timeout on a retiring worker still goes terminal, not idle', () => {
    const lifecycle = new WorkerLifecycleTracker({ policyEligible: true, cleanupPolicy: 'remove-after-job' })
    lifecycle.markReady(); lifecycle.queue('t'); lifecycle.start('t')
    lifecycle.finish('t', 'timeout', true)
    expect(lifecycle.snapshot()).toMatchObject({ state: 'terminal', can_accept_jobs: false })
  })

  // Heals agents wedged by the OLD behaviour, whose persisted record says error/timeout.
  test('restart recovers a worker wedged as error/timeout by an older build', () => {
    // Build a genuine error snapshot, then relabel it the way the old build wrote it.
    const wedged = new WorkerLifecycleTracker({ policyEligible: true, cleanupPolicy: 'preserve' })
    wedged.markReady(); wedged.queue('t'); wedged.start('t'); wedged.finish('t', 'failed', true)
    const base = wedged.snapshot()
    expect(base).toMatchObject({ state: 'error', reason: 'runtime-failure-backoff' })
    const previous = { ...base, reason: 'timeout', last_terminal: { ...base.last_terminal!, outcome: 'timeout' as const } }
    const after = new WorkerLifecycleTracker({ policyEligible: true, cleanupPolicy: 'preserve' })
    expect(after.recover(previous)).toBe('recoverable-error')
  })

  // Ticket 13184 replaces the evidence allow-lists (review finding on 7027c73) with one rule: a
  // REUSABLE worker restarts clean from any error. Every one of these used to re-latch on restart.
  test.each([
    ['no terminal evidence', (base: any) => { const { last_terminal: _drop, ...rest } = base; return { ...rest, reason: 'timeout' } }],
    ['a terminal of a different outcome', (base: any) => ({ ...base, reason: 'cancelled' })],
    ['an undelivered terminal', (base: any) => ({ ...base, last_terminal: { ...base.last_terminal, delivered: false } })],
    ['an outstanding debt', (base: any) => ({ ...base, delivery_debt: { ...base.last_terminal, delivered: false } })],
    ['an unknown reason', (base: any) => ({ ...base, reason: 'meteor-strike' })],
    ['no reason at all', (base: any) => { const { reason: _drop, ...rest } = base; return rest }],
  ] as const)('a reusable error with %s restarts clean and keeps its evidence', (_label, shape) => {
    const wedged = new WorkerLifecycleTracker({ policyEligible: true, cleanupPolicy: 'preserve' })
    wedged.markReady(); wedged.queue('t'); wedged.start('t'); wedged.finish('t', 'failed', true)
    const previous = JSON.parse(JSON.stringify(shape(wedged.snapshot())))
    expect(sanitizeWorkerLifecycle(previous)).not.toBeNull()
    const after = new WorkerLifecycleTracker({ policyEligible: true, cleanupPolicy: 'preserve' })
    expect(after.recover(previous)).toBe('recoverable-error')
    expect(after.snapshot()).toMatchObject({ state: 'starting', reason: 'restart-error-recovered', can_accept_jobs: false })
    after.markReady()
    expect(after.snapshot()).toMatchObject({ state: 'idle', can_accept_jobs: true })
    expect(after.snapshot().last_terminal).toEqual(previous.last_terminal)
  })

  test('a control-reason error still recovers with NO terminal at all', () => {
    const before = new WorkerLifecycleTracker({ policyEligible: true, cleanupPolicy: 'preserve' })
    before.markReady(); before.degradeControlPlane('lifecycle-publish-failed')
    expect(before.snapshot().last_terminal).toBeUndefined()
    const after = new WorkerLifecycleTracker({ policyEligible: true, cleanupPolicy: 'preserve' })
    expect(after.recover(before.snapshot())).toBe('recoverable-error')
  })

  test('a cancelled record with its own matching delivered terminal DOES recover', () => {
    const wedged = new WorkerLifecycleTracker({ policyEligible: true, cleanupPolicy: 'preserve' })
    wedged.markReady(); wedged.queue('c'); wedged.start('c'); wedged.finish('c', 'failed', true)
    const base = wedged.snapshot()
    const previous = { ...base, reason: 'cancelled', last_terminal: { ...base.last_terminal!, outcome: 'cancelled' as const } }
    const after = new WorkerLifecycleTracker({ policyEligible: true, cleanupPolicy: 'preserve' })
    expect(after.recover(previous)).toBe('recoverable-error')
  })

  test('rejection returns a reusable idle worker without leaving queued state', () => {
    const lifecycle = new WorkerLifecycleTracker({ policyEligible: true })
    lifecycle.markReady(); lifecycle.queue('rejected-job'); lifecycle.reject('rejected-job', true)
    expect(lifecycle.snapshot()).toMatchObject({ state: 'idle', queue_count: 0, active_count: 0, can_accept_jobs: true, last_terminal: { outcome: 'rejected' } })
  })

  test('reservation release advances the exact revision while draining', () => {
    const lifecycle = new WorkerLifecycleTracker({ policyEligible: true })
    lifecycle.markReady(); lifecycle.queue('released-job'); lifecycle.drain('operator')
    const before = lifecycle.publication()
    expect(before.snapshot).toMatchObject({ state: 'draining', queue_count: 1, reason: 'operator' })
    expect(lifecycle.releaseReservation('released-job')).toBe(true)
    const after = lifecycle.publication()
    expect(after.revision).toBe(before.revision + 1)
    expect(after.snapshot).toMatchObject({ state: 'draining', queue_count: 0, reason: 'operator' })
    expect(lifecycle.matchesQueuedReservation('released-job', { revision: before.revision, job_ref: before.snapshot.active_job_ref! })).toBe(false)
  })

  test('an unreserved rejection cannot overwrite unrelated running capacity', () => {
    const lifecycle = new WorkerLifecycleTracker({ policyEligible: true })
    lifecycle.markReady(); lifecycle.queue('active-job'); lifecycle.start('active-job')
    lifecycle.reject('different-job', true)
    expect(lifecycle.snapshot()).toMatchObject({ state: 'running', active_count: 1, can_accept_jobs: false })
  })

  test('an undelivered rejection during a drain stays draining and records the debt', () => {
    const lifecycle = new WorkerLifecycleTracker({ policyEligible: true })
    lifecycle.markReady(); lifecycle.queue('rejected-job'); lifecycle.drain('max-lifetime')
    lifecycle.reject('rejected-job', false)
    expect(lifecycle.snapshot()).toMatchObject({
      state: 'draining', can_accept_jobs: false, reason: 'rejected-while-draining',
      last_terminal: { outcome: 'rejected', delivered: false }, delivery_debt: { outcome: 'rejected', delivered: false },
    })
  })

  test('an undelivered rejection returns an idle worker to admission and records the debt', () => {
    const lifecycle = new WorkerLifecycleTracker({ policyEligible: true })
    lifecycle.markReady(); lifecycle.queue('rejected-job')
    lifecycle.reject('rejected-job', false)
    expect(lifecycle.snapshot()).toMatchObject({
      state: 'idle', can_accept_jobs: true, reason: 'rejection-delivery-retrying',
      delivery_debt: { outcome: 'rejected', delivered: false, job_ref: publicWorkerJobRef('rejected-job') },
    })
  })

  // The reaper still refuses to retire an ephemeral worker whose terminal never arrived: the
  // terminal stays `delivered: false` until the background redelivery settles it.
  test('an undelivered terminal on an ephemeral worker retires it with the delivery still owed', () => {
    const lifecycle = new WorkerLifecycleTracker({ policyEligible: true, cleanupPolicy: 'ephemeral' })
    lifecycle.markReady(); lifecycle.queue('undelivered'); lifecycle.start('undelivered')
    lifecycle.finish('undelivered', 'completed', false)
    expect(lifecycle.snapshot()).toMatchObject({
      state: 'terminal', can_accept_jobs: false, reason: 'terminal-delivery-retrying',
      last_terminal: { delivered: false }, delivery_debt: { delivered: false },
    })
    expect(lifecycle.drain('max-lifetime')).toBe(false)
    expect(lifecycle.settleDeliveryDebt(publicWorkerJobRef('undelivered')!)).toBe(true)
    expect(lifecycle.snapshot()).toMatchObject({ state: 'terminal', last_terminal: { delivered: true } })
    expect(lifecycle.snapshot().delivery_debt).toBeUndefined()
  })

  test('terminal state is monotonic when a late drain intent is replayed', () => {
    const lifecycle = new WorkerLifecycleTracker({ policyEligible: true, cleanupPolicy: 'remove-after-job' })
    lifecycle.markReady(); lifecycle.queue('done'); lifecycle.start('done'); lifecycle.finish('done', 'completed', true)
    expect(lifecycle.drain('max-lifetime')).toBe(false)
    expect(lifecycle.snapshot()).toMatchObject({ state: 'terminal', last_terminal: { outcome: 'completed', delivered: true } })
  })

  test('control/runtime failure during active work remains explicitly undelivered', () => {
    const lifecycle = new WorkerLifecycleTracker({ policyEligible: true, cleanupPolicy: 'ephemeral' })
    lifecycle.markReady(); lifecycle.queue('still-active'); lifecycle.start('still-active')
    expect(lifecycle.fail('drain-control-unavailable')).toEqual(['still-active'])
    expect(lifecycle.snapshot()).toMatchObject({
      state: 'error', active_count: 0, can_accept_jobs: false,
      last_terminal: { outcome: 'failed', delivered: false },
    })
    // An ephemeral worker retires on a failure: no automatic reopen is scheduled.
    expect(lifecycle.snapshot().retry_at).toBeUndefined()
    expect(lifecycle.recoveryDue()).toBe('none')
  })

  test('a runtime failure on a reusable worker records the lost job and reopens after the backoff', () => {
    const c = clock()
    const lifecycle = new WorkerLifecycleTracker({ policyEligible: true, now: c.now })
    lifecycle.markReady(); lifecycle.queue('lost'); lifecycle.start('lost')
    expect(lifecycle.fail('codex-runtime-exited')).toEqual(['lost'])
    expect(lifecycle.snapshot()).toMatchObject({
      state: 'error', reason: 'codex-runtime-exited', active_count: 0,
      last_terminal: { outcome: 'failed', delivered: false, job_ref: publicWorkerJobRef('lost') },
      delivery_debt: { job_ref: publicWorkerJobRef('lost') },
      retry_at: new Date(c.now() + POLICY.errorBackoffBaseMs).toISOString(),
    })
    c.advance(POLICY.errorBackoffBaseMs)
    expect(lifecycle.completeRecovery()).toBe(true)
    expect(lifecycle.snapshot()).toMatchObject({ state: 'idle', can_accept_jobs: true })
  })

  test('transient control failure degrades and self-heals only a proven idle reusable worker', () => {
    const lifecycle = new WorkerLifecycleTracker({ policyEligible: true, cleanupPolicy: 'preserve' })
    lifecycle.markReady()
    expect(lifecycle.degradeControlPlane('drain-control-unavailable')).toBe(true)
    expect(lifecycle.snapshot()).toMatchObject({
      state: 'error', runtime_ready: false, queue_count: 0, active_count: 0,
      can_accept_jobs: false, reason: 'drain-control-unavailable',
    })
    expect(lifecycle.snapshot().last_terminal).toBeUndefined()
    expect(lifecycle.confirmRuntimeHealthy()).toBe(true)
    expect(lifecycle.snapshot()).toMatchObject({ state: 'idle', runtime_ready: true, can_accept_jobs: true })
  })

  test('control failure preserves queued and active evidence and never self-heals around work', () => {
    const queued = new WorkerLifecycleTracker({ policyEligible: true })
    queued.markReady(); queued.queue('queued-work')
    queued.degradeControlPlane('lifecycle-publish-failed')
    expect(queued.snapshot()).toMatchObject({ state: 'queued', queue_count: 1, runtime_ready: false, can_accept_jobs: false })
    expect(queued.confirmRuntimeHealthy()).toBe(false)

    const active = new WorkerLifecycleTracker({ policyEligible: true })
    active.markReady(); active.queue('active-work'); active.start('active-work')
    active.degradeControlPlane('drain-control-unavailable')
    expect(active.snapshot()).toMatchObject({ state: 'running', active_count: 1, runtime_ready: false, can_accept_jobs: false })
    expect(active.confirmRuntimeHealthy()).toBe(false)
  })

  test('restart heals every reusable error, and only a non-reusable worker stays closed', () => {
    const before = new WorkerLifecycleTracker({ policyEligible: true, cleanupPolicy: 'preserve' })
    before.markReady(); before.degradeControlPlane('lifecycle-publish-failed')
    const after = new WorkerLifecycleTracker({ policyEligible: true, cleanupPolicy: 'preserve' })
    expect(after.recover(before.snapshot())).toBe('recoverable-error')
    expect(after.snapshot()).toMatchObject({ state: 'starting', runtime_ready: false, can_accept_jobs: false })
    after.markReady()
    expect(after.snapshot()).toMatchObject({ state: 'idle', runtime_ready: true, can_accept_jobs: true })

    // An undelivered terminal under an error used to be unrecoverable. It is now evidence only.
    const undelivered = new WorkerLifecycleTracker({ policyEligible: true })
    undelivered.markReady(); undelivered.queue('undelivered'); undelivered.start('undelivered')
    undelivered.finish('undelivered', 'failed', false)
    expect(undelivered.snapshot().state).toBe('error')
    const healed = new WorkerLifecycleTracker({ policyEligible: true })
    expect(healed.recover(undelivered.snapshot())).toBe('recoverable-error')
    healed.markReady()
    expect(healed.snapshot()).toMatchObject({ state: 'idle', can_accept_jobs: true, delivery_debt: { delivered: false } })

    const ephemeralBefore = new WorkerLifecycleTracker({ policyEligible: true, cleanupPolicy: 'ephemeral' })
    ephemeralBefore.markReady(); ephemeralBefore.degradeControlPlane('lifecycle-publish-failed')
    const ephemeralAfter = new WorkerLifecycleTracker({ policyEligible: true, cleanupPolicy: 'ephemeral' })
    expect(ephemeralAfter.recover(ephemeralBefore.snapshot())).toBe('error')
    ephemeralAfter.markReady()
    expect(ephemeralAfter.confirmRuntimeHealthy()).toBe(false)
    expect(ephemeralAfter.snapshot()).toMatchObject({ state: 'error', can_accept_jobs: false })
  })

  test('restart reopens only a clean reusable shutdown drain', () => {
    const before = new WorkerLifecycleTracker({ policyEligible: true, cleanupPolicy: 'preserve' })
    before.markReady(); before.drain('shutdown')
    expect(before.snapshot()).toMatchObject({ state: 'draining', reason: 'shutdown', queue_count: 0, active_count: 0 })

    const after = new WorkerLifecycleTracker({ policyEligible: true, cleanupPolicy: 'preserve' })
    expect(after.recover(before.snapshot())).toBe('shutdown-recovery')
    expect(after.snapshot()).toMatchObject({ state: 'starting', runtime_ready: false, can_accept_jobs: false, reason: 'restart-shutdown-recovery' })
    expect(after.snapshot().drain_requested_at).toBeUndefined()
    after.markReady()
    expect(after.snapshot()).toMatchObject({ state: 'idle', runtime_ready: true, can_accept_jobs: true, reason: 'ready' })

    const operatorDrain = new WorkerLifecycleTracker({ policyEligible: true, cleanupPolicy: 'preserve' })
    operatorDrain.markReady(); operatorDrain.drain('operator')
    const operatorRestart = new WorkerLifecycleTracker({ policyEligible: true, cleanupPolicy: 'preserve' })
    expect(operatorRestart.recover(operatorDrain.snapshot())).toBe('draining')
    operatorRestart.markReady()
    expect(operatorRestart.snapshot()).toMatchObject({ state: 'draining', can_accept_jobs: false, reason: 'operator' })

    const ephemeralDrain = new WorkerLifecycleTracker({ policyEligible: true, cleanupPolicy: 'remove-after-job' })
    ephemeralDrain.markReady(); ephemeralDrain.drain('shutdown')
    const ephemeralRestart = new WorkerLifecycleTracker({ policyEligible: true, cleanupPolicy: 'remove-after-job' })
    expect(ephemeralRestart.recover(ephemeralDrain.snapshot())).toBe('draining')
    ephemeralRestart.markReady()
    expect(ephemeralRestart.snapshot()).toMatchObject({ state: 'draining', can_accept_jobs: false, reason: 'shutdown' })
  })

  test('an unreadable record restarts clean, and presence loss keeps the running job tracked', () => {
    const unknown = new WorkerLifecycleTracker({ policyEligible: true })
    expect(unknown.recover({ schema: 'alloyium.worker.lifecycle.v1', state: 'idle' })).toBe('invalid')
    expect(unknown.snapshot()).toMatchObject({ state: 'starting', reason: 'restart-state-invalid-reset', can_accept_jobs: false })
    unknown.markReady()
    expect(unknown.snapshot()).toMatchObject({ state: 'idle', can_accept_jobs: true })

    // Presence loss is a control fault: the job still runs in this process, so it is NOT declared
    // dead (it used to be marked failed/undelivered and latch the worker).
    const lost = new WorkerLifecycleTracker({ policyEligible: true })
    lost.markReady(); lost.queue('owned-work'); lost.start('owned-work')
    expect(lost.degradeControlPlane('presence-ownership-lost')).toBe(true)
    expect(lost.snapshot()).toMatchObject({ state: 'running', active_count: 1, can_accept_jobs: false, reason: 'presence-ownership-lost' })
    expect(lost.snapshot().last_terminal).toBeUndefined()
    expect(lost.confirmRuntimeHealthy()).toBe(false)
    lost.finish('owned-work', 'completed', true)
    expect(lost.confirmRuntimeHealthy()).toBe(true)
    expect(lost.snapshot()).toMatchObject({ state: 'idle', can_accept_jobs: true })
  })

  // The agent-1 incident of 2026-10-30: a restart found `running a=1` and latched
  // `restart-active-work-lost` with can_accept_jobs=false until a human deleted the key.
  test.each(['queued', 'running'] as const)('restart with %s work records the interrupted job and reopens the reusable worker', state => {
    const before = new WorkerLifecycleTracker({ policyEligible: true })
    before.markReady(); before.queue('interrupted')
    if (state === 'running') before.start('interrupted')
    expect(before.snapshot()).toMatchObject({ state, queue_count: state === 'queued' ? 1 : 0, active_count: state === 'running' ? 1 : 0 })
    const after = new WorkerLifecycleTracker({ policyEligible: true })
    expect(after.recover(before.snapshot())).toBe('active-interrupted')
    expect(after.snapshot()).toMatchObject({ state: 'starting', reason: 'restart-active-work-interrupted' })
    after.markReady()
    expect(after.snapshot()).toMatchObject({
      state: 'idle', queue_count: 0, active_count: 0, can_accept_jobs: true,
      last_terminal: { outcome: 'restart-recovery', delivered: false, job_ref: publicWorkerJobRef('interrupted') },
      delivery_debt: { outcome: 'restart-recovery', delivered: false, job_ref: publicWorkerJobRef('interrupted') },
    })
    // The interruption notice settles the debt (a2a-channel.ts sends it).
    expect(after.settleDeliveryDebt(publicWorkerJobRef('interrupted')!)).toBe(true)
    expect(after.snapshot()).toMatchObject({ last_terminal: { outcome: 'restart-recovery', delivered: true } })
    expect(after.snapshot().delivery_debt).toBeUndefined()
  })

  test('restart with active work retires a non-reusable worker instead of reopening it', () => {
    const before = new WorkerLifecycleTracker({ policyEligible: true, cleanupPolicy: 'remove-after-job' })
    before.markReady(); before.queue('interrupted'); before.start('interrupted')
    const after = new WorkerLifecycleTracker({ policyEligible: true, cleanupPolicy: 'remove-after-job' })
    expect(after.recover(before.snapshot())).toBe('active-interrupted')
    after.markReady()
    expect(after.snapshot()).toMatchObject({ state: 'terminal', can_accept_jobs: false, last_terminal: { delivered: false } })
    expect(sanitizeWorkerLifecycle(JSON.parse(JSON.stringify(after.snapshot())))).not.toBeNull()
  })

  test('invalid recovered state starts clean, and invalid public state is still rejected', () => {
    const lifecycle = new WorkerLifecycleTracker({ policyEligible: true })
    expect(lifecycle.recover({ schema: 'alloyium.worker.lifecycle.v1', state: 'running', active_count: 0 })).toBe('invalid')
    lifecycle.markReady()
    expect(lifecycle.snapshot()).toMatchObject({ state: 'idle', can_accept_jobs: true })
    expect(sanitizeWorkerLifecycle({ ...lifecycle.snapshot(), state: 'running', active_count: 0 })).toBeNull()
    const idle = new WorkerLifecycleTracker({ policyEligible: true }); idle.markReady()
    expect(sanitizeWorkerLifecycle({ ...idle.snapshot(), active_job_ref: publicWorkerJobRef('ghost') })).toBeNull()
    expect(sanitizeWorkerLifecycle({
      ...idle.snapshot(),
      cleanup: { policy: 'ephemeral', reuse_intent: 'preserve', reusable: true, retire_after_terminal: false, renewal: 'idle-after-success' },
    })).toBeNull()
  })

  // state_since is read back from a persisted record, so it must be validated AND canonicalised.
  // Dropping cleanTimestamp() here left every other lifecycle assertion green.
  test('state_since is validated and canonicalised', () => {
    const ready = new WorkerLifecycleTracker({ policyEligible: true })
    ready.markReady()
    const base = ready.snapshot()

    // Non-strings and unparseable values fail closed rather than becoming a fingerprint.
    for (const bad of [undefined, null, 42, {}, [], '', 'not-a-timestamp', '2026-08-16']) {
      expect(sanitizeWorkerLifecycle({ ...base, state_since: bad }),
        `state_since ${JSON.stringify(bad)} was accepted`).toBeNull()
    }

    // A parseable non-canonical spelling is normalised to the canonical ISO form, so the
    // fingerprint an operator can actually read is the only one that exists.
    const canonical = '2026-08-16T12:00:00.000Z'
    for (const equivalent of ['2026-08-16T12:00:00.000+00:00', '2026-08-16T12:00:00Z']) {
      const sanitized = sanitizeWorkerLifecycle({ ...base, state_since: equivalent })
      expect(sanitized, `state_since ${equivalent} was rejected`).not.toBeNull()
      expect(sanitized!.state_since, `${equivalent} was not canonicalised`).toBe(canonical)
    }
  })

  test('fleet identity is a bounded hash and never exposes a raw job id', () => {
    const raw = 'customer/project/private-task-123'
    const ref = publicWorkerJobRef(raw)
    expect(ref).toMatch(/^job:[a-f0-9]{16}$/)
    expect(ref).not.toContain('customer')
    const lifecycle = new WorkerLifecycleTracker({ policyEligible: true })
    lifecycle.markReady(); lifecycle.queue(raw)
    expect(JSON.stringify(lifecycle.snapshot())).not.toContain(raw)
  })

  test('cleanup defaults and renewal rules are explicit', () => {
    expect(workerCleanupMetadata(undefined)).toEqual({
      policy: 'preserve', reuse_intent: 'preserve', reusable: true,
      retire_after_terminal: false, renewal: 'idle-after-success',
    })
    expect(workerCleanupMetadata('remove-after-job')).toEqual({
      policy: 'remove-after-job', reuse_intent: 'ephemeral', reusable: false,
      retire_after_terminal: true, renewal: 'never',
    })
  })

  test('Codex/Claude terminal statuses map deterministically', () => {
    expect(workerTerminalOutcomeForStatus('completed')).toBe('completed')
    expect(workerTerminalOutcomeForStatus('success')).toBe('completed')
    expect(workerTerminalOutcomeForStatus('failed')).toBe('failed')
    expect(workerTerminalOutcomeForStatus('process_exited')).toBe('failed')
    expect(workerTerminalOutcomeForStatus('timeout')).toBe('timeout')
    expect(workerTerminalOutcomeForStatus('running', true)).toBe('timeout')
    expect(workerTerminalOutcomeForStatus('interrupted')).toBe('cancelled')
    expect(workerTerminalOutcomeForStatus('canceled')).toBe('cancelled')
  })

  // PR #127 rollback race: inspecting a candidate does not stop it accepting work. An idle reusable
  // child can reserve a job between the operator's inspection and the `docker stop`, and the stop then
  // races that job's terminal delivery. Only an operator drain closes admission — this asserts the
  // barrier the rollback runbook now requires before approving any candidate for quarantine.
  // The other branch of the rollback procedure: drain() refuses terminal/error by design, so those
  // candidates can never acknowledge a drain. Demanding one from every candidate would stall the
  // rollback on timeout for exactly the containers most likely to be quarantined. They are approved on
  // closed admission + zero counts + delivered-terminal evidence instead.
  // A candidate can already be draining before the operator reviews it. drainRequestedAt is assigned
  // with ??=, so a second intent returns true but does NOT replace the first timestamp. The runbook
  // therefore requires an intent to be IN EFFECT, not one freshly minted by the operator -- what matters
  // for quarantine is that admission is closed with nothing outstanding, not who closed it.
  // The state a candidate is in at APPROVAL is not the state it is in at STOP. A worker drained while
  // running can reach `error` via failed terminal delivery, and that error presents with closed
  // admission, zero counts and a retained drain_requested_at -- indistinguishable from a cleanly drained
  // candidate unless the branch is re-selected on current state. This is why the runbook re-reads state
  // immediately before stopping rather than repeating the approval-time branch.
  test('a candidate drained while running can reach terminal with an UNDELIVERED terminal', () => {
    const lifecycle = new WorkerLifecycleTracker({ policyEligible: true, cleanupPolicy: 'preserve' })
    lifecycle.markReady(); lifecycle.queue('j'); lifecycle.start('j')
    expect(lifecycle.drain('operator')).toBe(true)
    // drained, but work is still outstanding — not yet approvable
    expect(lifecycle.snapshot()).toMatchObject({ state: 'draining', active_count: 1 })
    // the job then ends and its terminal FAILS to deliver
    lifecycle.finish('j', 'completed', false)
    const snap = lifecycle.snapshot()
    // it now looks approvable on step 2's checks alone...
    expect(snap).toMatchObject({ can_accept_jobs: false, queue_count: 0, active_count: 0 })
    expect(snap.drain_requested_at).toBeDefined()
    // ...but its terminal is undelivered, which step 1 must reject
    expect(snap).toMatchObject({ state: 'terminal', last_terminal: { delivered: false }, delivery_debt: { delivered: false } })
  })

  test('an already-draining candidate keeps its first drain timestamp and is still safe to quarantine', () => {
    // Injected clock: without it both drains land in the same millisecond and the assertion below
    // passes even if drainRequestedAt is overwritten, which makes the test vacuous.
    let clock = 1_700_000_000_000
    const lifecycle = new WorkerLifecycleTracker({ policyEligible: true, cleanupPolicy: 'preserve', now: () => clock })
    lifecycle.markReady()
    expect(lifecycle.drain('max-lifetime')).toBe(true)
    const first = lifecycle.snapshot().drain_requested_at
    expect(first).toBeDefined()
    // the operator's later intent is accepted but does not replace the original timestamp
    clock += 60_000
    expect(lifecycle.drain('operator')).toBe(true)
    expect(lifecycle.snapshot().drain_requested_at).toBe(first)
    // the condition the rollback actually depends on still holds
    expect(lifecycle.snapshot()).toMatchObject({
      state: 'draining', can_accept_jobs: false, queue_count: 0, active_count: 0,
    })
    expect(lifecycle.queue('late-job')).toMatchObject({ ok: false, reason: 'lifecycle-draining' })
  })

  test('a terminal candidate refuses drain, so the rollback must approve it on delivered-terminal evidence', () => {
    const lifecycle = new WorkerLifecycleTracker({ policyEligible: true, cleanupPolicy: 'remove-after-job' })
    lifecycle.markReady(); lifecycle.queue('j'); lifecycle.start('j'); lifecycle.finish('j', 'completed', true)
    expect(lifecycle.snapshot()).toMatchObject({ state: 'terminal' })
    // drain() refuses — this is why the runbook branches rather than draining everything
    expect(lifecycle.drain('operator')).toBe(false)
    expect(lifecycle.snapshot()).toMatchObject({
      state: 'terminal', can_accept_jobs: false, queue_count: 0, active_count: 0,
      last_terminal: { delivered: true },
    })
  })

  test('an error candidate also refuses drain and is approved on the same evidence', () => {
    const lifecycle = new WorkerLifecycleTracker({ policyEligible: true, cleanupPolicy: 'preserve' })
    lifecycle.markReady(); lifecycle.queue('j'); lifecycle.start('j'); lifecycle.finish('j', 'failed', true)
    expect(lifecycle.snapshot()).toMatchObject({ state: 'error', reason: 'runtime-failure-backoff' })
    expect(lifecycle.snapshot().retry_at).toBeDefined()
    expect(lifecycle.drain('operator')).toBe(false)
    expect(lifecycle.snapshot()).toMatchObject({
      state: 'error', can_accept_jobs: false, queue_count: 0, active_count: 0,
      last_terminal: { delivered: true },
    })
  })

  test('operator drain closes admission on an idle worker, so a rollback candidate cannot take new work', () => {
    const lifecycle = new WorkerLifecycleTracker({ policyEligible: true, cleanupPolicy: 'preserve' })
    lifecycle.markReady()
    // 1. the operator inspects it: idle and accepting — inspection alone is not a barrier
    expect(lifecycle.snapshot()).toMatchObject({ state: 'idle', can_accept_jobs: true })
    // 2. the operator sets a drain intent
    expect(lifecycle.drain('operator')).toBe(true)
    // 3. work submitted AFTER the inspection is refused, and names the draining lifecycle
    expect(lifecycle.queue('late-arriving-job')).toMatchObject({ ok: false, reason: 'lifecycle-draining' })
    // 4. admission is closed with nothing outstanding — the state the runbook requires before stopping
    expect(lifecycle.snapshot()).toMatchObject({
      state: 'draining', can_accept_jobs: false, queue_count: 0, active_count: 0,
    })
    expect(lifecycle.snapshot().drain_requested_at).toBeDefined()
  })

})

// The rollback procedure's safety lives in PROSE, not in code — nothing in worker_lifecycle.ts can
// enforce that an operator drained a candidate before stopping it. These assertions are the only thing
// standing between a reverted runbook and a silent return to "inspect, then stop, and hope". Reverting
// the documentation change must fail the suite; before these existed it passed all 41 tests.
describe('rollback runbook contract (docs/runbooks/worker-rollback.md)', () => {
  test('terminal and error candidates are approved WITHOUT a drain, on delivered-terminal evidence', () => {
    expect(rollbackRunbook).toContain('do NOT drain it')
    expect(rollbackRunbook).toContain('last_terminal.delivered=true')
    expect(rollbackRunbook).toMatch(/undelivered terminal is a hard\s+stop/)
  })

  test('every other state requires a drain intent in effect, not a freshly-minted timestamp', () => {
    expect(rollbackRunbook).toContain('ensure a drain intent is in effect')
    expect(rollbackRunbook).toContain('Do not require that timestamp to be the intent you just set')
  })

  test('the pre-stop check re-reads CURRENT state rather than repeating the approval-time branch', () => {
    expect(rollbackRunbook).toMatch(/re-read the candidate's CURRENT\s+state/)
    expect(rollbackRunbook).toContain('do not repeat the branch it')
  })

  // NEGATIVE contract check. The runbook must not contain any claim that the digest or the drain
  // acknowledgement prove nothing moved all the way to the stop — that is precisely the guarantee the
  // accepted limitation says cannot be made. This wording survived four revisions in the same document
  // that declares it false, and no behavioural test could see the contradiction.
  test('the runbook does NOT claim the digest proves stillness through to the stop', () => {
    expect(rollbackRunbook).not.toMatch(/establish that nothing moved between\s+approval and stop/)
    expect(rollbackRunbook).not.toMatch(/nothing (moved|changed)[^.]{0,40}until (the )?stop/i)
    // the permitted, bounded form must be the one present
    expect(rollbackRunbook).toMatch(/FINAL PRE-STOP READ/)
    expect(rollbackRunbook).toContain('They say')
    expect(rollbackRunbook).toMatch(/nothing about the interval between that read and the stop/)
  })

  test('the non-atomic check-to-stop gap is recorded as an accepted limitation, not claimed closed', () => {
    expect(rollbackRunbook).toContain('ACCEPTED LIMITATION')
    expect(rollbackRunbook).toContain('are not atomic')
    expect(rollbackRunbook).toContain('they do not eliminate it')
    // and the operator is told what to do about it
    expect(rollbackRunbook).toContain('treat each stop as best-effort')
    expect(rollbackRunbook).toContain('record it as an incident')
  })
})

describe('a clean shutdown recovers even when the last terminal was never delivered', () => {
  // Task 11162. Replacing the codex-gw container wrote `state=draining reason=shutdown` to the
  // SHARED lifecycle key. The replacement read it back, found an undelivered terminal from the
  // interrupted run, refused to recover, and stayed closed for admission for 37 minutes -- healthy
  // container, presence heartbeating, nothing in its own logs saying it was closed. Only a manual
  // Redis delete cleared it.
  const drained = (over: Record<string, unknown> = {}) => ({
    schema: 'alloyium.worker.lifecycle.v1',
    state: 'draining', reason: 'shutdown',
    state_since: '2026-08-13T16:50:48.557Z', updated_at: '2026-08-13T16:50:48.557Z',
    drain_requested_at: '2026-08-13T16:50:48.557Z',
    policy_eligible: true, runtime_ready: true, can_accept_jobs: false,
    queue_count: 0, active_count: 0, max_queue: 1, max_active: 1,
    cleanup: { policy: 'preserve', reuse_intent: 'preserve', reusable: true, retire_after_terminal: false, renewal: 'idle-after-success' },
    ...over,
  })
  const tracker = () => new WorkerLifecycleTracker({ policyEligible: true, cleanupPolicy: 'preserve' })

  test('an undelivered terminal no longer wedges a shut-down worker', () => {
    const t = tracker()
    expect(t.recover(drained({
      last_terminal: { outcome: 'completed', at: '2026-08-13T03:29:23.912Z', delivered: false },
    }))).toBe('shutdown-recovery')
    // Recovered to starting, and NOT advertising capacity until the runtime is ready.
    expect(t.snapshot().state).toBe('starting')
    expect(t.snapshot().drain_requested_at).toBeUndefined()
  })

  test('the undelivered terminal is PRESERVED, not discarded, by recovering', () => {
    // Recovering must not destroy the evidence that an outcome never reached its requester.
    const t = tracker()
    t.recover(drained({ last_terminal: { outcome: 'failed', at: '2026-08-13T03:29:23.912Z', delivered: false } }))
    expect(t.snapshot().last_terminal).toMatchObject({ outcome: 'failed', delivered: false })
  })

  test('a delivered terminal and an absent one still recover', () => {
    expect(tracker().recover(drained({
      last_terminal: { outcome: 'completed', at: '2026-08-13T03:29:23.912Z', delivered: true },
    }))).toBe('shutdown-recovery')
    expect(tracker().recover(drained())).toBe('shutdown-recovery')
  })

  test('REAL pending work is still refused -- this is what makes the relaxation safe', () => {
    // queue/active are the authoritative statement that nothing is pending. With work outstanding
    // the active-interrupted branch runs first and forces error, regardless of the drain reason.
    expect(tracker().recover(drained({
      state: 'running', active_count: 1, active_job_ref: 'job:2e5b600bdb44d8d5',
      last_terminal: { outcome: 'completed', at: '2026-08-13T03:29:23.912Z', delivered: false },
    }))).toBe('active-interrupted')
    expect(tracker().recover(drained({ state: 'queued', queue_count: 1, active_job_ref: 'job:2e5b600bdb44d8d5' }))).toBe('active-interrupted')
  })

  test('a non-shutdown drain and a non-reusable worker still stay drained', () => {
    // Only a CLEAN shutdown recovers. An operator-requested drain must survive a restart, and an
    // ephemeral worker being retired must not resurrect itself.
    expect(tracker().recover(drained({ reason: 'operator-drain' }))).toBe('draining')
    expect(tracker().recover(drained({
      cleanup: { policy: 'remove-after-job', reuse_intent: 'ephemeral', reusable: false, retire_after_terminal: true, renewal: 'never' },
    }))).toBe('draining')
  })
})

describe('delivery debt survives the work that follows recovery', () => {
  // agent-security-auditor, PR 138. My first version of this test called queue()/start() without
  // checking them. queue() returns {ok:boolean} -- always a truthy OBJECT -- and an undelivered
  // terminal drives the worker to `error`, where it cannot accept anything. So the "later job"
  // never ran, and the debt survived because nothing overwrote it rather than because the sticky
  // field worked. The test proved nothing it claimed. Every step is now asserted.
  const tracker = () => new WorkerLifecycleTracker({ policyEligible: true, cleanupPolicy: 'preserve' })
  const run = (t: ReturnType<typeof tracker>, id: string, outcome: 'completed' | 'failed' | 'timeout', delivered: boolean) => {
    expect(t.queue(id)).toEqual({ ok: true })
    expect(t.start(id)).toBe(true)
    t.finish(id, outcome, delivered)
  }

  test('an undelivered terminal keeps the worker open, and the debt is recorded', () => {
    const t = tracker()
    t.markReady()
    run(t, 'job-a', 'completed', false)
    // a failed delivery is retried in the background; it does not close admission.
    expect(t.snapshot()).toMatchObject({ state: 'idle', can_accept_jobs: true, reason: 'reusable-after-success-delivery-retrying' })
    expect(t.snapshot().delivery_debt).toMatchObject({ outcome: 'completed', delivered: false })
    // and it genuinely takes more work in this state
    expect(t.queue('job-b')).toEqual({ ok: true })
  })

  test('the debt survives a REAL later job', () => {
    const t = tracker()
    t.markReady()
    run(t, 'job-a', 'completed', false)
    const debt = t.snapshot().delivery_debt
    run(t, 'job-b', 'completed', true)
    expect(t.snapshot().last_terminal).toMatchObject({ outcome: 'completed', delivered: true })
    expect(t.snapshot().delivery_debt).toEqual(debt!)   // last_terminal moved on; the debt did not

    // and it survives a restart through the shutdown-drain route as well
    const shutdownRecord = { ...JSON.parse(JSON.stringify(t.snapshot())), state: 'draining', reason: 'shutdown', drain_requested_at: '2026-08-13T16:50:48.557Z' }
    const after = tracker()
    expect(after.recover(shutdownRecord)).toBe('shutdown-recovery')
    expect(after.snapshot().delivery_debt).toEqual(debt!)
  })

  test('the FIRST debt is kept; a second failure does not overwrite it', () => {
    const t = tracker()
    t.markReady()
    run(t, 'job-a', 'failed', false)
    const first = t.snapshot().delivery_debt
    const after = tracker()
    after.recover({ ...JSON.parse(JSON.stringify(t.snapshot())), state: 'draining', reason: 'shutdown', drain_requested_at: '2026-08-13T16:50:48.557Z' })
    after.markReady()
    run(after, 'job-b', 'timeout', false)
    expect(after.snapshot().delivery_debt).toEqual(first!)
  })

  test('only reconciliation, a redelivery of THAT job, or the retention window clears the debt', () => {
    const t = tracker()
    t.markReady()
    run(t, 'job-a', 'completed', false)
    expect(t.deliveryDebtOutstanding()).toBe(true)
    expect(t.reconcileDeliveryDebt()).toMatchObject({ delivered: false })
    expect(t.deliveryDebtOutstanding()).toBe(false)
    expect(t.snapshot().delivery_debt).toBeUndefined()

    const s = tracker()
    s.markReady()
    run(s, 'job-a', 'completed', false)
    expect(s.settleDeliveryDebt(publicWorkerJobRef('some-other-job')!)).toBe(false)
    expect(s.deliveryDebtOutstanding()).toBe(true)
    expect(s.settleDeliveryDebt(publicWorkerJobRef('job-a')!)).toBe(true)
    expect(s.snapshot()).toMatchObject({ last_terminal: { outcome: 'completed', delivered: true } })
    expect(s.snapshot().delivery_debt).toBeUndefined()
  })

  test('a debt nothing retries is written off after the retention window, never while a retry is scheduled', () => {
    const c = clock()
    const t = new WorkerLifecycleTracker({ policyEligible: true, cleanupPolicy: 'preserve', now: c.now })
    t.markReady()
    run(t, 'job-a', 'completed', false)
    t.setDeliveryRetryAt(c.now() + 1_000)
    expect(t.snapshot().delivery_retry_at).toBe(new Date(c.now() + 1_000).toISOString())
    c.advance(POLICY.deliveryDebtRetentionMs)
    expect(t.expireDeliveryDebt()).toBeUndefined()
    t.setDeliveryRetryAt(undefined)
    expect(t.snapshot().delivery_retry_at).toBeUndefined()
    expect(t.expireDeliveryDebt()).toMatchObject({ outcome: 'completed', job_ref: publicWorkerJobRef('job-a') })
    expect(t.snapshot().delivery_debt).toBeUndefined()
  })

  test('debt survives a restart, and an older record is upgraded rather than forgiven', () => {
    const drained = (over: Record<string, unknown> = {}) => ({
      schema: 'alloyium.worker.lifecycle.v1', state: 'draining', reason: 'shutdown',
      state_since: '2026-08-13T16:50:48.557Z', updated_at: '2026-08-13T16:50:48.557Z',
      drain_requested_at: '2026-08-13T16:50:48.557Z',
      policy_eligible: true, runtime_ready: true, can_accept_jobs: false,
      queue_count: 0, active_count: 0, max_queue: 1, max_active: 1,
      cleanup: { policy: 'preserve', reuse_intent: 'preserve', reusable: true, retire_after_terminal: false, renewal: 'idle-after-success' },
      ...over,
    })
    // Pre-field records carry the signal only in last_terminal; dropping it on upgrade would
    // silently forgive every debt outstanding at the moment of a fleet roll.
    const upgraded = tracker()
    upgraded.recover(drained({ last_terminal: { outcome: 'completed', at: '2026-08-13T03:29:23.912Z', delivered: false } }))
    expect(upgraded.snapshot().delivery_debt).toMatchObject({ delivered: false })

    const carried = tracker()
    carried.recover(drained({
      last_terminal: { outcome: 'completed', at: '2026-08-13T10:00:00.000Z', delivered: true },
      delivery_debt: { outcome: 'failed', at: '2026-08-13T03:29:23.912Z', delivered: false },
    }))
    expect(carried.snapshot().delivery_debt).toMatchObject({ outcome: 'failed', delivered: false })
  })
})

describe('SIGTERM must not undo an operator drain', () => {
  // agent-code-reviewer, PR 138. The gateways call drainWorker('shutdown') on SIGTERM regardless of
  // current state. Recovery keys on the reason -- a clean shutdown reopens the worker, an operator
  // drain deliberately survives a restart. So letting shutdown overwrite `operator` on the way down
  // meant a restart silently reopened a worker an operator had deliberately closed.
  const drainedRecord = (reason: string) => ({
    schema: 'alloyium.worker.lifecycle.v1', state: 'draining', reason,
    state_since: '2026-08-13T16:50:48.557Z', updated_at: '2026-08-13T16:50:48.557Z',
    drain_requested_at: '2026-08-13T16:50:48.557Z',
    policy_eligible: true, runtime_ready: true, can_accept_jobs: false,
    queue_count: 0, active_count: 0, max_queue: 1, max_active: 1,
    cleanup: { policy: 'preserve', reuse_intent: 'preserve', reusable: true, retire_after_terminal: false, renewal: 'idle-after-success' },
  })

  test('shutdown does not overwrite an operator drain, so the restart keeps it drained', () => {
    const t = new WorkerLifecycleTracker({ policyEligible: true, cleanupPolicy: 'preserve' })
    t.markReady()
    t.drain('operator')
    expect(t.snapshot().reason).toBe('operator')
    t.drain('shutdown')                       // SIGTERM arrives afterwards
    expect(t.snapshot().reason).toBe('operator')

    // and the record that survives must still refuse to reopen on restart
    const after = new WorkerLifecycleTracker({ policyEligible: true, cleanupPolicy: 'preserve' })
    expect(after.recover(drainedRecord(t.snapshot().reason!))).toBe('draining')
  })

  test('a plain shutdown still records shutdown and still recovers', () => {
    const t = new WorkerLifecycleTracker({ policyEligible: true, cleanupPolicy: 'preserve' })
    t.markReady()
    t.drain('shutdown')
    expect(t.snapshot().reason).toBe('shutdown')
    const after = new WorkerLifecycleTracker({ policyEligible: true, cleanupPolicy: 'preserve' })
    expect(after.recover(drainedRecord('shutdown'))).toBe('shutdown-recovery')
  })

  test('a stronger reason may still escalate a shutdown drain', () => {
    // Shutdown is the weakest reason; an operator draining a shutting-down worker must still win.
    const t = new WorkerLifecycleTracker({ policyEligible: true, cleanupPolicy: 'preserve' })
    t.markReady()
    t.drain('shutdown')
    t.drain('operator')
    expect(t.snapshot().reason).toBe('operator')
  })
})

describe('a delivery debt must be an undelivered terminal', () => {
  // agent-security-auditor, PR 138 at 99684746. `delivered: true` in delivery_debt is
  // self-contradictory -- it asserts an outstanding obligation and its own settlement at once.
  const rec = (debt: unknown) => ({
    schema: 'alloyium.worker.lifecycle.v1', state: 'idle', reason: 'ready',
    state_since: '2026-08-13T16:50:48.557Z', updated_at: '2026-08-13T16:50:48.557Z',
    policy_eligible: true, runtime_ready: true, can_accept_jobs: true,
    queue_count: 0, active_count: 0, max_queue: 1, max_active: 1,
    cleanup: { policy: 'preserve', reuse_intent: 'preserve', reusable: true, retire_after_terminal: false, renewal: 'idle-after-success' },
    delivery_debt: debt,
  })

  test('delivered:true is rejected outright, not silently repaired', () => {
    expect(sanitizeWorkerLifecycle(rec({ outcome: 'completed', at: '2026-08-13T03:29:23.912Z', delivered: true }))).toBeNull()
  })

  test('a debt missing its delivered flag is rejected', () => {
    expect(sanitizeWorkerLifecycle(rec({ outcome: 'completed', at: '2026-08-13T03:29:23.912Z' }))).toBeNull()
  })

  test('a genuine undelivered debt is still accepted', () => {
    const ok = sanitizeWorkerLifecycle(rec({ outcome: 'failed', at: '2026-08-13T03:29:23.912Z', delivered: false }))
    expect(ok).not.toBeNull()
    expect(ok!.delivery_debt).toMatchObject({ outcome: 'failed', delivered: false })
  })

  test('the full sequence: debt taken, survives a later job, survives a restart, then reconciles', () => {
    const t = new WorkerLifecycleTracker({ policyEligible: true, cleanupPolicy: 'preserve' })
    t.markReady()
    expect(t.queue('a')).toEqual({ ok: true }); expect(t.start('a')).toBe(true)
    t.finish('a', 'completed', false)                               // debt taken; worker stays open
    expect(t.snapshot().delivery_debt).toMatchObject({ delivered: false })

    // Through serialization, via the shutdown-drain route.
    const published = { ...JSON.parse(JSON.stringify(t.snapshot())), state: 'draining', reason: 'shutdown', drain_requested_at: '2026-08-13T16:50:48.557Z' }
    const restarted = new WorkerLifecycleTracker({ policyEligible: true, cleanupPolicy: 'preserve' })
    expect(restarted.recover(published)).toBe('shutdown-recovery')
    restarted.markReady()
    expect(restarted.deliveryDebtOutstanding()).toBe(true)
    expect(restarted.queue('b')).toEqual({ ok: true }); expect(restarted.start('b')).toBe(true)
    restarted.finish('b', 'completed', true)                         // a REAL later job
    expect(restarted.deliveryDebtOutstanding()).toBe(true)

    expect(restarted.reconcileDeliveryDebt()).toMatchObject({ delivered: false })
    expect(restarted.snapshot().delivery_debt).toBeUndefined()
  })
})


// ── an exhausted account usage limit is not a broken runtime ────────────────────────────────
//
// Observed on nodeb at 2026-08-16T14:52 and still latched four days later. The heartbeat wake turn
// hit the Codex account usage limit:
//
//   [codex-gw agent-1] HEARTBEAT-WAKE done status=failed timedOut=false timeoutMs=120000
//     outputBytes=0 error=You've hit your usage limit. Visit https://chatgpt.com/codex/settings/...
//
// status=failed -> outcome `failed`, DELIVERED -> touch('error', 'failed'), and `failed` is in
// neither recoverable set, so every restart re-latched it and canAccept() stayed false forever.
// This is the record that was read out of Redis; the fields the dump did not show are the ones a
// preserve/reusable worker publishes.
const AGENT_1_LATCH = {
  schema: 'alloyium.worker.lifecycle.v1',
  state: 'error',
  reason: 'failed',
  state_since: '2026-08-16T14:52:02.946Z',
  updated_at: '2026-08-16T14:52:02.946Z',
  terminal_at: '2026-08-16T14:52:02.946Z',
  ready_at: '2026-08-16T14:30:00.000Z',
  policy_eligible: true,
  runtime_ready: true,
  can_accept_jobs: false,
  queue_count: 0,
  active_count: 0,
  max_queue: 1,
  max_active: 1,
  cleanup: { policy: 'preserve', reuse_intent: 'preserve', reusable: true, retire_after_terminal: false, renewal: 'idle-after-success' },
  last_terminal: { outcome: 'failed', at: '2026-08-16T14:52:02.946Z', delivered: true, job_ref: 'job:0330f74172e1c4e1' },
} as const

function ranAndFailed(fault?: 'runtime' | 'environment', delivered = true, cleanupPolicy = 'preserve', now?: () => number) {
  const lifecycle = new WorkerLifecycleTracker({ policyEligible: true, cleanupPolicy, now })
  lifecycle.markReady(); lifecycle.queue('quota-job'); lifecycle.start('quota-job')
  lifecycle.finish('quota-job', 'failed', delivered, fault)
  return lifecycle
}

describe('an environmental failure never latches; it backs off until the limit window ends', () => {
  test('a DELIVERED quota failure backs off, probes readiness, and reopens when the probe passes', () => {
    const c = clock()
    const lifecycle = new WorkerLifecycleTracker({ policyEligible: true, cleanupPolicy: 'preserve', now: c.now })
    lifecycle.markReady(); lifecycle.queue('quota-job'); lifecycle.start('quota-job')
    lifecycle.finish('quota-job', 'failed', true, 'environment')
    expect(lifecycle.snapshot()).toMatchObject({
      state: 'error', can_accept_jobs: false, queue_count: 0, active_count: 0,
      reason: 'environment-failure-backoff',
      last_terminal: { outcome: 'failed', delivered: true, fault: 'environment' },
      retry_at: new Date(c.now() + POLICY.errorBackoffBaseMs).toISOString(),
    })
    c.advance(POLICY.errorBackoffBaseMs)
    expect(lifecycle.recoveryDue()).toBe('probe')
    // The limit window is still exhausted and resets in 40 minutes: the next check is capped.
    expect(lifecycle.completeRecovery({ ready: false, retryAtMs: c.now() + 40 * 60_000 })).toBe(false)
    expect(lifecycle.snapshot()).toMatchObject({
      state: 'error', can_accept_jobs: false,
      retry_at: new Date(c.now() + POLICY.errorBackoffMaxMs).toISOString(),
    })
    c.advance(POLICY.errorBackoffMaxMs)
    expect(lifecycle.completeRecovery({ ready: true })).toBe(true)
    expect(lifecycle.snapshot()).toMatchObject({ state: 'idle', can_accept_jobs: true })
  })

  test('a probe hint earlier than the backoff base is raised to the base', () => {
    const c = clock()
    const lifecycle = ranAndFailed('environment', true, 'preserve', c.now)
    c.advance(POLICY.errorBackoffBaseMs)
    lifecycle.completeRecovery({ ready: false, retryAtMs: c.now() + 1 })
    expect(lifecycle.snapshot().retry_at).toBe(new Date(c.now() + POLICY.errorBackoffBaseMs).toISOString())
  })

  test('without a probe result the environment backoff reopens: an unknown condition is not a live one', () => {
    const c = clock()
    const lifecycle = ranAndFailed('environment', true, 'preserve', c.now)
    c.advance(POLICY.errorBackoffBaseMs)
    expect(lifecycle.completeRecovery(undefined)).toBe(true)
    expect(lifecycle.canAccept()).toBe(true)
  })

  test('runtime and unclassified failures back off without a probe and reopen at retry_at', () => {
    for (const fault of ['runtime', undefined] as const) {
      const c = clock()
      const lifecycle = ranAndFailed(fault, true, 'preserve', c.now)
      expect(lifecycle.snapshot()).toMatchObject({ state: 'error', reason: 'runtime-failure-backoff', can_accept_jobs: false })
      expect(lifecycle.snapshot().last_terminal?.fault).toBe(fault)
      c.advance(POLICY.errorBackoffBaseMs - 1)
      expect(lifecycle.recoveryDue()).toBe('none')
      c.advance(1)
      expect(lifecycle.recoveryDue()).toBe('reopen')
      expect(lifecycle.completeRecovery()).toBe(true)
      expect(lifecycle.canAccept()).toBe(true)
    }
  })

  test('consecutive failures double the backoff up to the cap, and a success resets it', () => {
    const c = clock()
    const lifecycle = new WorkerLifecycleTracker({ policyEligible: true, cleanupPolicy: 'preserve', now: c.now })
    lifecycle.markReady()
    const delays: number[] = []
    for (let i = 0; i < 12; i++) {
      lifecycle.queue(`f${i}`); lifecycle.start(`f${i}`); lifecycle.finish(`f${i}`, 'failed', true)
      const delay = Date.parse(lifecycle.snapshot().retry_at!) - c.now()
      delays.push(delay)
      c.advance(delay)
      expect(lifecycle.completeRecovery()).toBe(true)
    }
    expect(delays.slice(0, 3)).toEqual([POLICY.errorBackoffBaseMs, POLICY.errorBackoffBaseMs * 2, POLICY.errorBackoffBaseMs * 4])
    expect(Math.max(...delays)).toBe(POLICY.errorBackoffMaxMs)
    lifecycle.queue('ok'); lifecycle.start('ok'); lifecycle.finish('ok', 'completed', true)
    lifecycle.queue('again'); lifecycle.start('again'); lifecycle.finish('again', 'failed', true)
    expect(Date.parse(lifecycle.snapshot().retry_at!) - c.now()).toBe(POLICY.errorBackoffBaseMs)
  })

  test('a changed policy applies to the next backoff without a restart', () => {
    const c = clock()
    const lifecycle = new WorkerLifecycleTracker({ policyEligible: true, cleanupPolicy: 'preserve', now: c.now })
    lifecycle.markReady()
    lifecycle.setRecoveryPolicy(sanitizeWorkerRecoveryPolicy({ errorBackoffBaseMs: 2_000, errorBackoffMaxMs: 2_000 }).policy)
    lifecycle.queue('f'); lifecycle.start('f'); lifecycle.finish('f', 'failed', true)
    expect(Date.parse(lifecycle.snapshot().retry_at!) - c.now()).toBe(2_000)
  })

  test('a drain in force before the failure is kept: the backoff reopens into draining, never idle', () => {
    const c = clock()
    const lifecycle = new WorkerLifecycleTracker({ policyEligible: true, cleanupPolicy: 'preserve', now: c.now })
    lifecycle.markReady(); lifecycle.queue('j'); lifecycle.start('j'); lifecycle.drain('operator')
    lifecycle.fail('runtime-error')
    c.advance(POLICY.errorBackoffBaseMs)
    expect(lifecycle.completeRecovery()).toBe(true)
    expect(lifecycle.snapshot()).toMatchObject({ state: 'draining', can_accept_jobs: false, reason: 'recovered-into-drain' })
  })

  test('an UNDELIVERED quota failure backs off and keeps the debt', () => {
    expect(ranAndFailed('environment', false).snapshot()).toMatchObject({
      state: 'error',
      reason: 'environment-failure-backoff',
      can_accept_jobs: false,
      delivery_debt: { outcome: 'failed', delivered: false, fault: 'environment' },
    })
  })

  test('an ephemeral worker retires on a quota failure rather than reopening', () => {
    expect(ranAndFailed('environment', true, 'remove-after-job').snapshot()).toMatchObject({
      state: 'terminal', can_accept_jobs: false, cleanup: { reusable: false },
    })
  })

  test('a fault is recorded for `failed` only, never for another outcome', () => {
    const lifecycle = new WorkerLifecycleTracker({ policyEligible: true, cleanupPolicy: 'preserve' })
    lifecycle.markReady(); lifecycle.queue('ok'); lifecycle.start('ok')
    lifecycle.finish('ok', 'completed', true, 'environment')
    expect(lifecycle.snapshot()).toMatchObject({ state: 'idle', reason: 'reusable-after-success' })
    expect(lifecycle.snapshot().last_terminal?.fault).toBeUndefined()
  })
})

describe('the classification survives Redis, and a restart never re-latches it', () => {
  test('a classified terminal round-trips through sanitizeWorkerLifecycle and recover()', () => {
    const wire = JSON.parse(JSON.stringify(ranAndFailed('environment').snapshot()))
    expect(sanitizeWorkerLifecycle(wire)).toMatchObject({
      state: 'error', last_terminal: { outcome: 'failed', delivered: true, fault: 'environment' },
    })
    expect(sanitizeWorkerLifecycle(wire)!.retry_at).toBe(wire.retry_at)
    const after = new WorkerLifecycleTracker({ policyEligible: true, cleanupPolicy: 'preserve' })
    expect(after.recover(wire)).toBe('recoverable-error')
    after.markReady()
    expect(after.snapshot()).toMatchObject({
      state: 'idle', can_accept_jobs: true,
      last_terminal: { outcome: 'failed', delivered: true, fault: 'environment' },
    })
  })

  // Forward compatibility. If an unknown fault invalidated the record, a build meeting a NEWER
  // build's value would reset its own record. Dropping the value keeps the rest of the evidence.
  test('an UNRECOGNISED fault is dropped rather than invalidating the record', () => {
    const wire = { ...JSON.parse(JSON.stringify(ranAndFailed('runtime').snapshot())) }
    wire.last_terminal.fault = 'meteor-strike'
    const clean = sanitizeWorkerLifecycle(wire)
    expect(clean).not.toBeNull()
    expect(clean!.last_terminal).toMatchObject({ outcome: 'failed', delivered: true })
    expect(clean!.last_terminal?.fault).toBeUndefined()
    const after = new WorkerLifecycleTracker({ policyEligible: true, cleanupPolicy: 'preserve' })
    expect(after.recover(wire)).toBe('recoverable-error')
    after.markReady()
    expect(after.canAccept()).toBe(true)
  })

  test('the OLD agent-1 latch record is still valid, and a restart now reopens it with no operator step', () => {
    expect(sanitizeWorkerLifecycle(AGENT_1_LATCH)).toMatchObject({
      state: 'error', reason: 'failed', can_accept_jobs: false,
      last_terminal: { outcome: 'failed', delivered: true },
    })
    expect(sanitizeWorkerLifecycle(AGENT_1_LATCH)!.last_terminal?.fault).toBeUndefined()
    const after = new WorkerLifecycleTracker({ policyEligible: true, cleanupPolicy: 'preserve' })
    expect(after.recover(AGENT_1_LATCH)).toBe('recoverable-error')
    after.markReady()
    expect(after.snapshot()).toMatchObject({ state: 'idle', can_accept_jobs: true })
    expect(after.snapshot().last_terminal).toMatchObject({ outcome: 'failed', delivered: true })
  })

  test('the retry timestamps are strict: a malformed value rejects the record', () => {
    const wire = JSON.parse(JSON.stringify(ranAndFailed('runtime').snapshot()))
    expect(sanitizeWorkerLifecycle({ ...wire, retry_at: 'soon' })).toBeNull()
    expect(sanitizeWorkerLifecycle({ ...wire, delivery_retry_at: 42 })).toBeNull()
    expect(sanitizeWorkerLifecycle({ ...wire, delivery_retry_at: '2026-08-16T14:52:02Z' })!.delivery_retry_at).toBe('2026-08-16T14:52:02.000Z')
  })
})

describe('no operator latch-clear exists any more (ticket 13184)', () => {
  const read = (rel: string) => Bun.file(resolve(import.meta.dir, rel)).text()

  test('the tracker and the channel no longer read A2A_WORKER_CLEAR_LATCHED_ERROR', async () => {
    expect(await read('../src/workers/worker_lifecycle.ts')).not.toContain('clearLatchedErrorAt')
    expect(await read('../src/transport/a2a-channel.ts')).not.toContain('A2A_WORKER_CLEAR_LATCHED_ERROR')
  })

  test('the runbook says no operator clear is needed, and names the automatic paths', async () => {
    const runbook = await read('../docs/runbooks/clear-latched-worker-lifecycle-error.md')
    expect(runbook).toContain('No operator clear is needed')
    expect(runbook).not.toContain('A2A_WORKER_CLEAR_LATCHED_ERROR=')
    for (const event of ['a2a_worker_lifecycle_recovery', 'a2a_worker_lifecycle_reopened', 'a2a_presence_reclaimed', 'a2a_worker_stale_job_resolved', 'a2a_bus_unrecoverable']) {
      expect(runbook).toContain(event)
    }
  })

  // PR 711 review finding 9: no document may still tell an operator to use the removed flag.
  test('every document that names the removed flag marks it as superseded by 01.10.30b', async () => {
    const { readdirSync, statSync } = await import('node:fs')
    const root = resolve(import.meta.dir, '../docs')
    const walk = (dir: string): string[] => readdirSync(dir).flatMap((name) => {
      const path = resolve(dir, name)
      return statSync(path).isDirectory() ? walk(path) : path.endsWith('.md') ? [path] : []
    })
    const naming = []
    for (const path of walk(root)) {
      const text = await Bun.file(path).text()
      if (!text.includes('A2A_WORKER_CLEAR_LATCHED_ERROR')) continue
      naming.push(path)
      expect(text, path).toContain('01.10.30b')
    }
    expect(naming.length).toBeGreaterThan(0)
  })

  test('a former operator-only latch reopens on restart with no flag at all', () => {
    const after = new WorkerLifecycleTracker({ policyEligible: true, cleanupPolicy: 'preserve' })
    expect(after.recover({ ...AGENT_1_LATCH, delivery_debt: { outcome: 'failed', at: AGENT_1_LATCH.state_since, delivered: false } })).toBe('recoverable-error')
    after.markReady()
    expect(after.canAccept()).toBe(true)
    // The evidence is preserved, not erased.
    expect(after.snapshot().delivery_debt).toMatchObject({ outcome: 'failed', delivered: false })
  })

  test('a non-reusable worker that ended in error stays closed: it ran its one job', () => {
    const after = new WorkerLifecycleTracker({ policyEligible: true, cleanupPolicy: 'remove-after-job' })
    expect(after.recover(AGENT_1_LATCH)).toBe('error')
    after.markReady()
    expect(after.canAccept()).toBe(false)
  })

  test('a restart never reopens an operator drain or a retired terminal', () => {
    const drained = { ...AGENT_1_LATCH, state: 'draining', reason: 'operator', drain_requested_at: AGENT_1_LATCH.state_since }
    expect(new WorkerLifecycleTracker({ policyEligible: true, cleanupPolicy: 'preserve' }).recover(drained)).toBe('draining')
    const terminal = { ...AGENT_1_LATCH, state: 'terminal', reason: 'completed' }
    expect(new WorkerLifecycleTracker({ policyEligible: true, cleanupPolicy: 'remove-after-job' }).recover(terminal)).toBe('terminal')
    // A REUSABLE drained terminal (SIGTERM drain, then the job ended) restarts clean.
    expect(new WorkerLifecycleTracker({ policyEligible: true, cleanupPolicy: 'preserve' }).recover(terminal)).toBe('recoverable-error')
  })
})

// ── Ticket 13184: every former latch site returns to accepting work by itself ───────────────
//
// Each row reproduces one `touch('error', …)` site of release-01.10.30a worker_lifecycle.ts and
// asserts that the worker accepts work again with no operator step, using only the configured
// timing, and that the evidence (terminal, debt) is recorded.
describe('every former latch site returns to accepting work automatically', () => {
  type Row = [site: string, run: (c: ReturnType<typeof clock>) => WorkerLifecycleTracker]
  const fresh = (c: ReturnType<typeof clock>, cleanupPolicy = 'preserve') =>
    new WorkerLifecycleTracker({ policyEligible: true, cleanupPolicy, now: c.now })
  const running = (c: ReturnType<typeof clock>, id = 'job') => {
    const t = fresh(c); t.markReady(); t.queue(id); t.start(id); return t
  }
  const restartFrom = (c: ReturnType<typeof clock>, record: unknown) => {
    const t = fresh(c); t.recover(JSON.parse(JSON.stringify(record))); t.markReady(); return t
  }
  const reopen = (t: WorkerLifecycleTracker, c: ReturnType<typeof clock>) => {
    const retryAt = t.snapshot().retry_at
    if (retryAt) c.advance(Date.parse(retryAt) - c.now())
    if (t.recoveryDue() !== 'none') t.completeRecovery(undefined)
    if (!t.canAccept()) t.confirmRuntimeHealthy()
    return t
  }
  const rows: Row[] = [
    [':462 restart-state-invalid', (c) => restartFrom(c, { schema: 'alloyium.worker.lifecycle.v1', state: 'running' })],
    [':477 restart-active-work-lost', (c) => restartFrom(c, running(c).snapshot())],
    [':556 restart-error (re-latch on restart)', (c) => restartFrom(c, AGENT_1_LATCH)],
    [':592 control fault (degradeControlPlane)', (c) => { const t = fresh(c); t.markReady(); t.degradeControlPlane('drain-control-unavailable'); return t }],
    [':657 rejection-delivery-failed', (c) => { const t = fresh(c); t.markReady(); t.queue('r'); t.reject('r', false); return t }],
    [':684 terminal-delivery-failed', (c) => { const t = running(c); t.finish('job', 'completed', false); return t }],
    [':712 failed outcome (runtime)', (c) => { const t = running(c); t.finish('job', 'failed', true, 'runtime'); return t }],
    [':712 failed outcome (environment)', (c) => { const t = running(c); t.finish('job', 'failed', true, 'environment'); return t }],
    [':751 runtime-error (fail)', (c) => { const t = running(c); t.fail('runtime-error'); return t }],
  ]
  test.each(rows)('%s', (_site, run) => {
    const c = clock()
    const t = run(c)
    const before = t.snapshot()
    // Whatever it refuses, it says when it will try again (or it is already open).
    if (!before.can_accept_jobs && before.state === 'error' && before.reason !== 'drain-control-unavailable') {
      expect(before.retry_at).toBeDefined()
      expect(Date.parse(before.retry_at!) - c.now()).toBeLessThanOrEqual(POLICY.errorBackoffMaxMs)
    }
    reopen(t, c)
    expect(t.snapshot()).toMatchObject({ state: 'idle', can_accept_jobs: true, queue_count: 0, active_count: 0 })
    expect(t.queue('next')).toEqual({ ok: true })
  })

  // A debt is data: a control fault that follows an undelivered terminal still self-heals.
  test('a control fault after an undelivered terminal reopens on the next healthy heartbeat', () => {
    const c = clock()
    const t = fresh(c); t.markReady(); t.queue('j'); t.start('j'); t.finish('j', 'completed', false)
    expect(t.degradeControlPlane('lifecycle-publish-failed')).toBe(true)
    expect(t.canAccept()).toBe(false)
    expect(t.confirmRuntimeHealthy()).toBe(true)
    expect(t.snapshot()).toMatchObject({ state: 'idle', can_accept_jobs: true, delivery_debt: { delivered: false } })
  })

  test('the terminal and the debt are recorded at each site that ended a job', () => {
    const c = clock()
    for (const t of [rows[1]![1](c), rows[4]![1](c), rows[5]![1](c), rows[8]![1](c)]) {
      expect(t.snapshot().last_terminal?.delivered).toBe(false)
      expect(t.snapshot().delivery_debt).toMatchObject({ delivered: false })
    }
  })
})

describe('a frozen queued or running job is detected and resolved', () => {
  // PR 711 review finding 1: a job the runtime reports live is never resolved, at any age.
  test('staleJobVerdict: live is never resolved; not-live after the probe age; unknown after the ceiling', () => {
    const p = POLICY
    expect(staleJobVerdict(p.staleJobProbeAfterMs - 1, false, p)).toBe('keep')
    expect(staleJobVerdict(p.staleJobProbeAfterMs, false, p)).toBe('resolve')
    for (const age of [p.staleJobProbeAfterMs, p.staleJobMaxMs, 100 * p.staleJobMaxMs]) {
      expect(staleJobVerdict(age, true, p)).toBe('keep')
    }
    expect(staleJobVerdict(p.staleJobProbeAfterMs, undefined, p)).toBe('keep')
    expect(staleJobVerdict(p.staleJobMaxMs - 1, undefined, p)).toBe('keep')
    expect(staleJobVerdict(p.staleJobMaxMs, undefined, p)).toBe('resolve')
  })

  test('the ceiling for an unknown job is never below the runtime job budget (two 8 h turns)', () => {
    const budget = 2 * 8 * 3_600_000
    expect(staleJobVerdict(POLICY.staleJobMaxMs, undefined, POLICY, budget)).toBe('keep')
    expect(staleJobVerdict(budget - 1, undefined, POLICY, budget)).toBe('keep')
    expect(staleJobVerdict(budget, undefined, POLICY, budget)).toBe('resolve')
  })

  test('staleJobs lists only jobs past the probe age, by phase', () => {
    const c = clock()
    const t = new WorkerLifecycleTracker({ policyEligible: true, now: c.now })
    t.markReady(); t.queue('frozen'); t.start('frozen')
    expect(t.staleJobs()).toEqual([])
    c.advance(POLICY.staleJobProbeAfterMs)
    expect(t.staleJobs()).toEqual([{ jobId: 'frozen', jobRef: publicWorkerJobRef('frozen')!, phase: 'active', ageMs: POLICY.staleJobProbeAfterMs }])
  })

  // agent-1, 2026-10-25 02:20Z .. 10-30: `running a=1` on job:0786f0b721df11fb for five days.
  test('resolving a frozen job records it, frees the slot, and reopens the worker without a backoff', () => {
    const c = clock()
    const t = new WorkerLifecycleTracker({ policyEligible: true, now: c.now })
    t.markReady(); t.queue('frozen'); t.start('frozen')
    c.advance(POLICY.staleJobMaxMs)
    expect(t.resolveStaleJob('frozen')).toMatchObject({ outcome: 'failed', delivered: false, job_ref: publicWorkerJobRef('frozen') })
    expect(t.snapshot()).toMatchObject({
      state: 'idle', can_accept_jobs: true, active_count: 0, reason: 'stale-job-resolved',
      delivery_debt: { job_ref: publicWorkerJobRef('frozen') },
    })
    expect(t.resolveStaleJob('frozen')).toBeUndefined()
  })

  test('a late terminal for a resolved job does not rewrite the state of newer work', () => {
    const c = clock()
    const t = new WorkerLifecycleTracker({ policyEligible: true, now: c.now })
    t.markReady(); t.queue('frozen'); t.start('frozen')
    t.resolveStaleJob('frozen')
    t.queue('newer'); t.start('newer')
    t.finish('frozen', 'completed', true)
    expect(t.snapshot()).toMatchObject({ state: 'running', active_count: 1, active_job_ref: publicWorkerJobRef('newer') })
    expect(sanitizeWorkerLifecycle(JSON.parse(JSON.stringify(t.snapshot())))).not.toBeNull()
  })
})


describe('R14 durable request delivery reservations', () => {
  test('policy reads, rejected replies and admitted jobs publish valid serial busy snapshots', () => {
    const lifecycle = new WorkerLifecycleTracker({ policyEligible: true, cleanupPolicy: 'preserve', reusable: true })
    lifecycle.markReady()
    lifecycle.beginRequestDelivery('first')
    expect(lifecycle.snapshot()).toMatchObject({ state: 'running', active_count: 1, can_accept_jobs: false })
    expect(sanitizeWorkerLifecycle(lifecycle.snapshot())).not.toBeNull()
    expect(lifecycle.queueRequest('first')).toEqual({ ok: true })
    lifecycle.start('first')
    lifecycle.beginRequestDelivery('second')
    expect(lifecycle.queueRequest('second').ok).toBe(false)
    expect(sanitizeWorkerLifecycle(lifecycle.snapshot())).not.toBeNull()
    lifecycle.finishRequestDelivery('first', true)
    expect(lifecycle.snapshot()).toMatchObject({ state: 'running', active_count: 1, can_accept_jobs: false })
    lifecycle.finishRequestDelivery('second', true)
    expect(lifecycle.snapshot()).toMatchObject({ state: 'idle', active_count: 0, can_accept_jobs: true })
    expect(sanitizeWorkerLifecycle(lifecycle.snapshot())).not.toBeNull()
  })

  // Ticket 13122 forward-port of 13184: a debt is data and never closes admission.
  test('a concurrent undelivered rejection keeps its debt; Cortex reopens after the admitted job finishes', () => {
    const lifecycle = new WorkerLifecycleTracker({ policyEligible: true, cleanupPolicy: 'preserve', reusable: true })
    lifecycle.markReady(); lifecycle.beginRequestDelivery('admitted')
    expect(lifecycle.queueRequest('admitted')).toEqual({ ok: true }); lifecycle.start('admitted')
    lifecycle.beginRequestDelivery('denied')
    expect(lifecycle.queueRequest('denied').ok).toBe(false)
    lifecycle.finishRequestDelivery('denied', false)
    expect(sanitizeWorkerLifecycle(lifecycle.snapshot())).toMatchObject({ state: 'running', active_count: 1, delivery_debt: { delivered: false } })
    lifecycle.finishRequestDelivery('admitted', true)
    expect(sanitizeWorkerLifecycle(lifecycle.snapshot())).toMatchObject({ state: 'idle', active_count: 0, can_accept_jobs: true, delivery_debt: { delivered: false } })
  })

  test('drain covers rejected reply delivery; the debt and the operator drain survive restart and later replies', () => {
    const lifecycle = new WorkerLifecycleTracker({ policyEligible: true, cleanupPolicy: 'preserve', reusable: true })
    lifecycle.markReady(); lifecycle.drain('operator')
    lifecycle.beginRequestDelivery('denied')
    expect(lifecycle.queueRequest('denied')).toEqual({ ok: false, reason: 'lifecycle-draining' })
    expect(lifecycle.snapshot()).toMatchObject({ state: 'draining', active_count: 1, can_accept_jobs: false })
    expect(sanitizeWorkerLifecycle(lifecycle.snapshot())).not.toBeNull()
    lifecycle.finishRequestDelivery('denied', false)
    lifecycle.beginRequestDelivery('later'); lifecycle.finishRequestDelivery('later', true)
    // The undelivered reply keeps the operator's drain reason: the drain release tool checks it.
    expect(lifecycle.snapshot()).toMatchObject({ state: 'draining', reason: 'operator', active_count: 0, delivery_debt: { delivered: false } })
    const restarted = new WorkerLifecycleTracker({ policyEligible: true, cleanupPolicy: 'preserve', reusable: true })
    expect(restarted.recover(lifecycle.snapshot())).toBe('draining'); restarted.markReady()
    expect(restarted.snapshot()).toMatchObject({ state: 'draining', reason: 'operator', can_accept_jobs: false, delivery_debt: { delivered: false } })
  })
})

// The 01.10.12 auditor line (9a71f35d) added the `job` fault: a structured refusal of one job
// (Codex `cyberPolicy`, a security-review admission refusal). Under ticket 13184 it reopens the
// worker at once, exactly like `timeout` and `cancelled`, and never through a backoff.
describe('a job refusal (fault `job`) reopens the worker at once (tickets 13122, 13184)', () => {
  const refusedWorker = (c = clock(), delivered = true, cleanupPolicy = 'preserve') => {
    const t = new WorkerLifecycleTracker({ policyEligible: true, cleanupPolicy, now: c.now })
    t.markReady(); t.queue('refused'); t.start('refused')
    t.finish('refused', 'failed', delivered, 'job')
    return t
  }

  test('a delivered refusal reopens at once with no backoff and keeps its evidence until the next terminal', () => {
    const t = refusedWorker()
    const evidence = t.snapshot().last_terminal
    expect(t.snapshot()).toMatchObject({
      state: 'idle', can_accept_jobs: true, queue_count: 0, active_count: 0,
      reason: 'reusable-after-job-failure',
      last_terminal: { outcome: 'failed', delivered: true, fault: 'job' },
    })
    expect(t.snapshot().retry_at).toBeUndefined()
    expect(t.snapshot().delivery_debt).toBeUndefined()
    expect(t.recoveryDue()).toBe('none')
    expect(t.queue('next')).toEqual({ ok: true })
    expect(t.start('next')).toBe(true)
    expect(t.snapshot().last_terminal).toEqual(evidence)
    t.finish('next', 'completed', true)
    expect(t.snapshot()).toMatchObject({ state: 'idle', can_accept_jobs: true, last_terminal: { outcome: 'completed' } })
  })

  test('a refusal neither grows nor resets the runtime failure backoff', () => {
    const c = clock()
    const t = new WorkerLifecycleTracker({ policyEligible: true, cleanupPolicy: 'preserve', now: c.now })
    t.markReady(); t.queue('a'); t.start('a'); t.finish('a', 'failed', true, 'runtime')
    expect(Date.parse(t.snapshot().retry_at!) - c.now()).toBe(POLICY.errorBackoffBaseMs)
    c.advance(POLICY.errorBackoffBaseMs)
    expect(t.completeRecovery(undefined)).toBe(true)
    t.queue('b'); t.start('b'); t.finish('b', 'failed', true, 'job')
    expect(t.snapshot()).toMatchObject({ state: 'idle', can_accept_jobs: true })
    t.queue('c'); t.start('c'); t.finish('c', 'failed', true, 'runtime')
    // Streak 2 (runtime, runtime): the refusal between them counted as neither a failure nor a success.
    expect(Date.parse(t.snapshot().retry_at!) - c.now()).toBe(POLICY.errorBackoffBaseMs * 2)
  })

  test('an undelivered refusal reopens at once and keeps the debt for the background resend', () => {
    const t = refusedWorker(clock(), false)
    expect(t.snapshot()).toMatchObject({
      state: 'idle', can_accept_jobs: true,
      reason: 'reusable-after-job-failure-delivery-retrying',
      last_terminal: { outcome: 'failed', delivered: false, fault: 'job' },
      delivery_debt: { outcome: 'failed', delivered: false, fault: 'job' },
    })
    expect(t.snapshot().retry_at).toBeUndefined()
  })

  test('a refusal after a control fault stays closed until the runtime is proven healthy', () => {
    const t = new WorkerLifecycleTracker({ policyEligible: true, cleanupPolicy: 'preserve' })
    t.markReady(); t.queue('refused'); t.start('refused')
    expect(t.degradeControlPlane('lifecycle-publish-failed')).toBe(true)
    t.finish('refused', 'failed', true, 'job')
    expect(t.snapshot()).toMatchObject({ state: 'idle', runtime_ready: false, can_accept_jobs: false })
    expect(t.confirmRuntimeHealthy()).toBe(true)
    expect(t.snapshot()).toMatchObject({ state: 'idle', can_accept_jobs: true, last_terminal: { fault: 'job' } })
  })

  test('a non-reusable worker retires after a refusal, as after any terminal', () => {
    const t = refusedWorker(clock(), true, 'remove-after-job')
    expect(t.snapshot()).toMatchObject({ state: 'terminal', can_accept_jobs: false, last_terminal: { fault: 'job' } })
  })

  test('the `job` fault applies only to a failed outcome', () => {
    const t = new WorkerLifecycleTracker({ policyEligible: true, cleanupPolicy: 'preserve' })
    t.markReady(); t.queue('x'); t.start('x'); t.finish('x', 'completed', true, 'job')
    expect(t.snapshot().last_terminal).toMatchObject({ outcome: 'completed' })
    expect(t.snapshot().last_terminal?.fault).toBeUndefined()
  })

  test('the `job` fault survives Redis, and a restart reopens the worker with the evidence kept', () => {
    const wire = JSON.parse(JSON.stringify(refusedWorker().snapshot()))
    expect(sanitizeWorkerLifecycle(wire)!.last_terminal).toMatchObject({ outcome: 'failed', delivered: true, fault: 'job' })
    const after = new WorkerLifecycleTracker({ policyEligible: true, cleanupPolicy: 'preserve' })
    expect(after.recover(wire)).toBe('clean')
    after.markReady()
    expect(after.snapshot()).toMatchObject({ state: 'idle', can_accept_jobs: true, last_terminal: { fault: 'job' } })
  })

  // A guard miss on the 01.10.12 line left a refusal as `error` / reason `failed`. On that line a
  // restart reopened it only when every guard held; this build reopens every such record.
  test('a refusal record left by the 01.10.12 auditor line reopens on restart', () => {
    const saved = { ...JSON.parse(JSON.stringify(refusedWorker().snapshot())), state: 'error', reason: 'failed', can_accept_jobs: false }
    const records = [
      saved,
      { ...saved, runtime_ready: false },
      { ...saved, last_terminal: { ...saved.last_terminal, delivered: false }, delivery_debt: { ...saved.last_terminal, delivered: false } },
    ]
    for (const record of records) {
      const after = new WorkerLifecycleTracker({ policyEligible: true, cleanupPolicy: 'preserve' })
      expect(after.recover(record)).toBe('recoverable-error')
      after.markReady()
      expect(after.snapshot()).toMatchObject({ state: 'idle', can_accept_jobs: true, last_terminal: { fault: 'job' } })
    }
  })
})

// PR 711 review finding 5: a job whose runtime may still execute it keeps its slot until the runtime
// reports the end. No timer alone reopens it, and its terminal is the one the gateway sent.
describe('a held job keeps the slot until the runtime reports the turn ended', () => {
  const heldTracker = (c: ReturnType<typeof clock>) => {
    const t = new WorkerLifecycleTracker({ policyEligible: true, cleanupPolicy: 'preserve', now: c.now })
    t.markReady(); t.queue('rt'); t.start('rt')
    expect(t.hold('rt', 'failed', true, 'realtime-start-interrupt-failed')).toBe(true)
    return t
  }

  test('hold records the terminal, keeps admission closed, and publishes the next check as retry_at', () => {
    const c = clock()
    const t = heldTracker(c)
    expect(t.snapshot()).toMatchObject({
      state: 'running', active_count: 1, can_accept_jobs: false, reason: 'realtime-start-interrupt-failed',
      last_terminal: { outcome: 'failed', delivered: true, job_ref: publicWorkerJobRef('rt') },
      retry_at: new Date(c.now() + POLICY.errorBackoffBaseMs).toISOString(),
    })
    // Release-01.10.06a admission reports a busy slot as capacity-unavailable (concurrent capacity).
    expect(t.queue('second')).toEqual({ ok: false, reason: 'capacity-unavailable' })
    expect(sanitizeWorkerLifecycle(JSON.parse(JSON.stringify(t.snapshot())))).not.toBeNull()
    // A held job is not a stale-sweep candidate: only the runtime's answer releases it.
    c.advance(10 * POLICY.staleJobMaxMs)
    expect(t.staleJobs()).toEqual([])
    expect(t.recoveryDue()).toBe('none')
    expect(t.canAccept()).toBe(false)
  })

  test('a still-live check publishes a later retry_at, doubling to the cap', () => {
    const c = clock()
    const t = heldTracker(c)
    const delays: number[] = []
    for (let i = 0; i < 10; i++) {
      t.extendHold('rt')
      delays.push(Date.parse(t.snapshot().retry_at!) - c.now())
    }
    expect(delays[0]).toBe(POLICY.errorBackoffBaseMs * 2)
    expect(Math.max(...delays)).toBe(POLICY.errorBackoffMaxMs)
    expect(t.canAccept()).toBe(false)
  })

  test('release frees the slot and keeps the terminal the requester received', () => {
    const c = clock()
    const t = heldTracker(c)
    expect(t.releaseHeldJob('rt')).toBe(true)
    expect(t.snapshot()).toMatchObject({ state: 'idle', can_accept_jobs: true, reason: 'held-job-ended', last_terminal: { outcome: 'failed', delivered: true } })
    expect(t.snapshot().retry_at).toBeUndefined()
    expect(t.releaseHeldJob('rt')).toBe(false)
  })

  test("the runtime's own late end of the turn releases the held job without replacing its terminal", () => {
    const c = clock()
    const t = heldTracker(c)
    t.finish('rt', 'completed', true)
    expect(t.snapshot()).toMatchObject({ state: 'idle', can_accept_jobs: true, last_terminal: { outcome: 'failed' } })
  })

  test('an undelivered held terminal is a debt', () => {
    const c = clock()
    const t = new WorkerLifecycleTracker({ policyEligible: true, cleanupPolicy: 'preserve', now: c.now })
    t.markReady(); t.queue('rt'); t.start('rt')
    t.hold('rt', 'failed', false, 'realtime-start-interrupt-failed')
    expect(t.snapshot().delivery_debt).toMatchObject({ outcome: 'failed', delivered: false, job_ref: publicWorkerJobRef('rt') })
  })

  test('only a tracked job can be held', () => {
    const t = new WorkerLifecycleTracker({ policyEligible: true })
    t.markReady()
    expect(t.hold('ghost', 'failed', true, 'x')).toBe(false)
    expect(t.canAccept()).toBe(true)
  })
})

describe('process exit and job budget in the tracker', () => {
  test('markProcessExit ends a worker that recorded a terminal; it reopens only through a restart', () => {
    const c = clock()
    const t = new WorkerLifecycleTracker({ policyEligible: true, cleanupPolicy: 'preserve', now: c.now })
    t.markReady(); t.queue('j'); t.start('j')
    expect(t.fail('shutdown-active-work')).toEqual(['j'])
    expect(t.markProcessExit('shutdown-active-work')).toBe(true)
    const snap = t.snapshot()
    expect(snap).toMatchObject({ state: 'terminal', can_accept_jobs: false, reason: 'shutdown-active-work', last_terminal: { outcome: 'failed' } })
    expect(snap.retry_at).toBeUndefined()
    expect(sanitizeWorkerLifecycle(JSON.parse(JSON.stringify(snap)))).not.toBeNull()
    const restarted = new WorkerLifecycleTracker({ policyEligible: true, cleanupPolicy: 'preserve', now: c.now })
    expect(restarted.recover(JSON.parse(JSON.stringify(snap)))).toBe('recoverable-error')
    restarted.markReady()
    expect(restarted.canAccept()).toBe(true)
  })

  test('markProcessExit needs a terminal and no tracked work', () => {
    const t = new WorkerLifecycleTracker({ policyEligible: true })
    t.markReady()
    expect(t.markProcessExit('x')).toBe(false)
    t.queue('j'); t.start('j')
    expect(t.markProcessExit('x')).toBe(false)
  })

  test('exceedBudget decides a timeout terminal once, holds the slot, and publishes the grace end', () => {
    const c = clock()
    const t = new WorkerLifecycleTracker({ policyEligible: true, cleanupPolicy: 'preserve', now: c.now })
    t.markReady(); t.queue('j'); t.start('j')
    expect(t.exceedBudget('j', 120_000)).toBe(true)
    expect(t.snapshot()).toMatchObject({
      state: 'running', can_accept_jobs: false, reason: 'job-budget-exceeded',
      last_terminal: { outcome: 'timeout', delivered: false, job_ref: publicWorkerJobRef('j') },
      delivery_debt: { outcome: 'timeout' },
      // The next check: the earlier of the held-job check and the end of the grace.
      retry_at: new Date(c.now() + Math.min(POLICY.errorBackoffBaseMs, 120_000)).toISOString(),
    })
    expect(t.exceedBudget('j', 120_000)).toBe(false)
    expect(t.allWorkOverdue()).toBe(false)
    c.advance(120_000)
    expect(t.allWorkOverdue()).toBe(true)
    expect(t.releaseHeldJob('j')).toBe(true)
    expect(t.canAccept()).toBe(true)
  })

  test('an already-held job keeps its terminal when it exceeds the budget', () => {
    const c = clock()
    const t = new WorkerLifecycleTracker({ policyEligible: true, cleanupPolicy: 'preserve', now: c.now })
    t.markReady(); t.queue('j'); t.start('j'); t.hold('j', 'failed', true, 'realtime-start-interrupt-failed')
    expect(t.exceedBudget('j', 60_000)).toBe(false)
    expect(t.snapshot().last_terminal).toMatchObject({ outcome: 'failed', delivered: true })
    expect(t.heldJobs()[0]).toMatchObject({ budgetGraceUntilMs: c.now() + 60_000 })
  })
})

describe('lifecycle bus events (13455)', () => {
  test('a worker event copies the written transition and names the previous state', () => {
    const c = clock()
    const t = new WorkerLifecycleTracker({ policyEligible: true, now: c.now })
    t.markReady()
    const publication = t.publication()
    const event = workerLifecycleEvent({ agentId: 'w-1', host: 'h'.repeat(400), publication, prevState: 'starting' })
    expect(event).toEqual({
      schema: WORKER_LIFECYCLE_EVENT_SCHEMA, agent_id: 'w-1', host: 'h'.repeat(253), source: 'worker',
      state: 'idle', prev_state: 'starting', reason: 'ready', revision: publication.revision,
      can_accept_jobs: true, active_count: 0, queue_count: 0, updated_at: publication.snapshot.updated_at,
    })
  })
  test('a launcher event carries revision 0, no capacity, and the counts it read', () => {
    const now = Date.parse('2026-11-04T12:00:00.000Z')
    expect(launcherLifecycleEvent({ agentId: 'w-1', host: 'h', state: 'draining', reason: 'max-lifetime', now, counts: { active_count: 1 } })).toEqual({
      schema: WORKER_LIFECYCLE_EVENT_SCHEMA, agent_id: 'w-1', host: 'h', source: 'launcher', state: 'draining',
      prev_state: null, reason: 'max-lifetime', revision: 0, can_accept_jobs: false, active_count: 1, queue_count: 0,
      updated_at: '2026-11-04T12:00:00.000Z',
    })
  })
  test('a launcher event refuses a reason that is not a public token', () => {
    expect(launcherLifecycleEvent({ agentId: 'w-1', host: 'h', state: 'reaped', reason: 'Bearer abc def' })).toBeNull()
  })
})
