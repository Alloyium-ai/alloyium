import { expect, test } from 'bun:test'
import { portalWorkerNeedsThreadHeadroom } from '../a2a_launcher.ts'

test('thread headroom requires the enrolled broker, matching Portal operation and isolated Forgejo workspace', () => {
  const broker = 'codex-gw-host-a'
  const operation = '0123456789abcdef0123456789abcdef'
  const plan = { isolated: true, sourceKind: 'remote' as const, cleanupPolicy: 'preserve', baseRef: 'release-stable', jobId: `portal-launch-${operation}`, requested: 'https://forgejo.example.invalid/sample-owner/alloyium.git@release-stable' }
  const request = { createdBy: broker, agentId: `${broker}-sub-${operation.slice(0, 20)}`, worktreePlan: plan }
  expect(portalWorkerNeedsThreadHeadroom(request, broker, plan.requested)).toBe(true)
  expect(portalWorkerNeedsThreadHeadroom({ ...request, worktreePlan: { ...plan, sourceKind: 'local' } }, broker, plan.requested)).toBe(true)
  expect(portalWorkerNeedsThreadHeadroom({ ...request, worktreePlan: { ...plan, baseRef: 'main' } }, broker, plan.requested)).toBe(false)
  expect(portalWorkerNeedsThreadHeadroom(request, '', plan.requested)).toBe(false)
  expect(portalWorkerNeedsThreadHeadroom({ ...request, createdBy: 'codex-gw-host-d' }, broker, plan.requested)).toBe(false)
  expect(portalWorkerNeedsThreadHeadroom({ ...request, agentId: `${broker}-sub-other` }, broker, plan.requested)).toBe(false)
  expect(portalWorkerNeedsThreadHeadroom({ ...request, worktreePlan: { ...plan, isolated: false } }, broker, plan.requested)).toBe(false)
  expect(portalWorkerNeedsThreadHeadroom({ ...request, worktreePlan: { ...plan, requested: plan.requested.replace('https:', 'http:') } }, broker, plan.requested)).toBe(false)
  expect(portalWorkerNeedsThreadHeadroom(request, broker, '')).toBe(false)
  expect(portalWorkerNeedsThreadHeadroom(request, broker, plan.requested.replace('alloyium', 'another'))).toBe(false)
  for (const requested of ['http://example.org/a/b.git@release-stable', 'https://user@example.org/a/b.git@release-stable', 'https://example.org/a/../b.git@release-stable']) {
    expect(portalWorkerNeedsThreadHeadroom({ ...request, worktreePlan: { ...plan, requested } }, broker, requested)).toBe(false)
  }
})
