import { Database } from 'bun:sqlite'
import { expect, test } from 'bun:test'
import { acceptPortalLaunchResult, portalLaunchParents, portalLaunchWorkspace, queuePortalChildLaunch, readPortalChildLaunch, readPortalLaunchInput } from '../src/portal/portal_agent_launch.ts'
import { PortalSendOutboxStore } from '../src/portal/portal_send_outbox.ts'
import type { PortalMessage } from '../src/portal/a2a_portal_messages.ts'

const workspace = 'https://forge.example.invalid/example/repo.git@release-1'
const input = { parent: 'test-parent', request_id: 'a'.repeat(32), task: 'Check the fixture' }

test('launch configuration filters parents and requires a release workspace', () => {
  expect([...portalLaunchParents(' test-parent,Invalid,,test-parent ')]).toEqual(['test-parent'])
  expect(portalLaunchWorkspace(workspace, 'https://forge.example.invalid')).toEqual({ spec: workspace, label: 'repo · release-1' })
  expect(portalLaunchWorkspace(workspace.replace('release-1', 'main'), 'https://forge.example.invalid')).toBeNull()
})

test('launch input reads bounded JSON and rejects oversized or malformed input', async () => {
  const request = (body: string) => new Request('http://fixture.test/', { method: 'POST', body })
  expect(await readPortalLaunchInput(request(JSON.stringify(input)))).toEqual(input)
  expect(await readPortalLaunchInput(request('{"'))).toBeNull()
  expect(await readPortalLaunchInput(request(JSON.stringify('a'.repeat(8192))))).toBeNull()
})

test('a retry reuses one operation and only its matching result can queue the child task', () => {
  const db = new Database(':memory:')
  try {
    const store = new PortalSendOutboxStore(db)
    const parents = new Set([input.parent])
    const queue = (data: typeof input) => queuePortalChildLaunch(store, 'test-operator', parents, data, workspace)
    expect(queuePortalChildLaunch(store, 'test-operator', new Set(), input, workspace)).toMatchObject({error: 'parent_unavailable'})
    const queued = queue(input)
    if (!queued.ok) throw new Error(queued.error)
    const {id} = queued.operation
    expect(queue(input)).toEqual(queued)
    expect(queue({...input, task: 'Different task'})).toMatchObject({error: 'launch_request_conflict'})
    expect(readPortalChildLaunch(store, 'different-operator', id)).toBeNull()
    const child = store.read(id)!.payload.launch!.child
    store.markPublished(id, 'bus-id', {ok: true})
    const result = { schema: 'a2a.launch.result.v1', status: 'launched', job_id: id, agent_id: child, parent_agent_id: input.parent }
    const msg: PortalMessage = { id: 'reply-1', kind: 'dm', channel: 'fixture', type: 'reply', from: input.parent,
      to: 'test-portal', corr: 'bus-id', body: JSON.stringify(result), t: 1, ts: new Date(1).toISOString() }
    for (const mismatch of [{job_id: 'other'}, {agent_id: 'other'}, {parent_agent_id: 'other'}, {dry_run: true}]) {
      expect(acceptPortalLaunchResult(store, {...msg, body: JSON.stringify({...result, ...mismatch})}, 'test-portal')).toBe(false)
    }
    expect(acceptPortalLaunchResult(store, {...msg, from: 'different-parent'}, 'test-portal')).toBe(false)
    expect(store.read(id + '-task')).toBeNull()
    expect(acceptPortalLaunchResult(store, msg, 'test-portal')).toBe(true)
    expect(acceptPortalLaunchResult(store, msg, 'test-portal')).toBe(false)
    expect(store.read(id + '-task')?.payload.args.to).toBe(child)
    expect(readPortalChildLaunch(store, 'test-operator', id)).toMatchObject({child, state: 'assigning_task'})
  } finally { db.close() }
})

test('only the configured HTTPS origin and a release ref can be selected', () => {
  expect(portalLaunchWorkspace(workspace)).toBeNull()
  for (const forge of ['https://other.example.invalid', 'http://forge.example.invalid',
    'https://name@forge.example.invalid', 'https://forge.example.invalid/path']) {
    expect(portalLaunchWorkspace(workspace, forge)).toBeNull()
  }
  for (const invalid of [workspace + '?q=1', workspace + '#topic',
    workspace.replace('/example/', '/../'), workspace.replace('.invalid/', '.invalid.other/'),
    workspace + '..branch', workspace + '.lock']) {
    expect(portalLaunchWorkspace(invalid, 'https://forge.example.invalid')).toBeNull()
  }
  const other = workspace.replace('forge.example.invalid', 'forge.test:9743')
  expect(portalLaunchWorkspace(other, 'https://forge.test:9743/')).toEqual({spec: other, label: 'repo · release-1'})
})
