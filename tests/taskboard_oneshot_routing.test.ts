import { expect, test } from 'bun:test'
import { RuntimeConfigResolver, type RuntimeConfigSnapshot } from '../src/runtime/runtime_config_plane.ts'
import { resolveOneshotExecution } from '../src/taskboard/taskboard_oneshot_routing.ts'
import { ONESHOT_ENDPOINTS } from '../src/taskboard/taskboard_oneshot_queue.ts'
const provenance = { actor_id: 'fixture', reason: 'Authorized defaults', recorded_at: new Date().toISOString() }
function snapshot(): RuntimeConfigSnapshot {
  return { schema: 'alloyium.runtime-config.v1', deployment_id: 'dev', revision: 6, parent_revision: 5,
    committed_at: new Date().toISOString(), publication: { actor_id: 'fixture', reason: 'Fixture', request_id: crypto.randomUUID(), artifact_digests: {} },
    migration: { surfaces: { 'codex-gateway.startup': 'store' }, project_registry: 'legacy' },
    freshness: { authorization_stale_after_ms: 60000, configuration_stale_after_ms: 60000 }, projects: [], acl_rules: [],
    config: ['model', 'effort'].map(field => ({ entry_id: field, key: `codex.default.${field}`,
      value: field === 'model' ? 'gpt-6.1-sol' : 'high', subject_pattern: '*', target_pattern: 'agent:*', provenance })) }
}
function resolver(s: RuntimeConfigSnapshot) {
  return new RuntimeConfigResolver({ read: async () => ({ ok: true, snapshot: s, telemetry: {
    db_revision: 6, projection_revision: 6, effective_revision: 6, stale: false, fallback: false,
    source: 'redis', propagation_latency_ms: 0, projection_sha256: null, stale_age_ms: 0 } }) })
}
test('omitted selection uses signed fleet defaults and records the routing revision', async () => {
  const s = snapshot()
  expect(await resolveOneshotExecution({ resolver: resolver(s), agentId: 'taskboard-dispatcher', projectId: 13 }))
    .toMatchObject({ backend: 'codex', endpoint: 'codex', model: 'gpt-6.1-sol', effort: 'high', routing_revision: 6 })
  s.config[0]!.value = 'gpt-6-sol'
  expect((await resolveOneshotExecution({ resolver: resolver(s), agentId: 'taskboard-dispatcher' })).model).toBe('gpt-6-sol')
})
test('explicit request wins over exact signed project configuration and fleet defaults', async () => {
  const s = snapshot()
  s.config.push({ entry_id: 'project-model', key: 'project.13.oneshot.model', value: 'gpt-6-sol',
    subject_pattern: '*', target_pattern: 'project:13', provenance })
  const options = { resolver: resolver(s), agentId: 'taskboard-dispatcher', projectId: 13 }
  expect((await resolveOneshotExecution(options)).model).toBe('gpt-6-sol')
  expect((await resolveOneshotExecution({ ...options, explicit: { model: 'gpt-6.1-sol', effort: 'medium' } })))
    .toMatchObject({ model: 'gpt-6.1-sol', effort: 'medium' })
})
test('local execution requires an explicit endpoint and does not inherit hosted model values', async () => {
  const options = { resolver: resolver(snapshot()), agentId: 'taskboard-dispatcher' }
  // Every configured local endpoint, and the full list.
  for (const endpoint of [...ONESHOT_ENDPOINTS, ONESHOT_ENDPOINTS.join(',')]) {
    expect(await resolveOneshotExecution({ ...options, explicit: { backend: 'pi', endpoint } }))
      .toMatchObject({ backend: 'pi', endpoint, model: '', effort: '' })
  }
  await expect(resolveOneshotExecution({ ...options, explicit: { backend: 'pi', endpoint: `${ONESHOT_ENDPOINTS[0]},codex` } }))
    .rejects.toThrow('local_endpoint_required')
  await expect(resolveOneshotExecution({ ...options, explicit: { backend: 'pi' } })).rejects.toThrow('local_endpoint_required')
  await expect(resolveOneshotExecution({ ...options, explicit: { api_key: 'forbidden' } })).rejects.toThrow('override_invalid')
})
test('missing signed defaults fail before an intake can be emitted', async () => {
  await expect(resolveOneshotExecution({ resolver: null, agentId: 'taskboard-dispatcher' })).rejects.toThrow('signed_defaults_required')
})
test('explicit local selection does not inherit a hosted project model', async () => {
  const s = snapshot()
  s.config.push({ entry_id: 'project-model', key: 'project.13.oneshot.model', value: 'gpt-6-sol',
    subject_pattern: '*', target_pattern: 'project:13', provenance })
  for (const endpoint of ONESHOT_ENDPOINTS) {
    expect(await resolveOneshotExecution({ resolver: resolver(s), agentId: 'taskboard-dispatcher', projectId: 13,
      explicit: { backend: 'pi', endpoint } })).toMatchObject({ backend: 'pi', endpoint, model: '' })
  }
})

function workflowRows(s: RuntimeConfigSnapshot, kind: 'task' | 'epic', id: number, values: Record<string, string>) {
  for (const [field, value] of Object.entries(values)) s.config.push({ entry_id: `${kind}-${id}-${field}`, key: `${kind}.${id}.oneshot.${field}`,
    value, subject_pattern: 'taskboard-dispatcher', target_pattern: `${kind}:${id}`, provenance })
}
test('exact epic routing and task persona preserve neighboring umbrella tasks', async () => {
  const s = snapshot()
  workflowRows(s, 'epic', 10213, { project_id: '7', repo: 'example-team/example-platform', base: 'release-01.09.22a' })
  workflowRows(s, 'task', 12249, { project_id: '7', profile: 'architect' })
  const input = { resolver: resolver(s), agentId: 'taskboard-dispatcher', projectId: 7 }
  expect((await resolveOneshotExecution({ ...input, taskId: 12249, epicId: 10213 })).workflow)
    .toEqual({ repo: 'example-team/example-platform', base: 'release-01.09.22a', profile: 'architect', scope: 'task:12249,epic:10213' })
  expect((await resolveOneshotExecution({ ...input, taskId: 12250, epicId: 10213 })).workflow?.profile).toBeUndefined()
  expect((await resolveOneshotExecution({ ...input, taskId: 100, epicId: 100 })).workflow).toBeUndefined()
  await expect(resolveOneshotExecution({ ...input, projectId: 13, taskId: 12249, epicId: 10213 })).rejects.toThrow('project_mismatch')
})
test('workflow authority rejects wildcard scope, unsafe refs and incomplete repository overrides', async () => {
  for (const values of [ { project_id: '7', repo: 'org/repo' }, { project_id: '7', repo: 'org/repo', base: 'main' },
    { project_id: '7', profile: '../architect' }, { repo: 'org/repo', base: 'release-01.09.22a' } ]) {
    const s = snapshot(); workflowRows(s, 'epic', 10213, values)
    await expect(resolveOneshotExecution({ resolver: resolver(s), agentId: 'taskboard-dispatcher', projectId: 7, epicId: 10213 })).rejects.toThrow('oneshot_workflow')
  }
  const s = snapshot(); workflowRows(s, 'task', 12249, { project_id: '7', profile: 'architect' }); s.config.at(-1)!.target_pattern = 'task:*'
  await expect(resolveOneshotExecution({ resolver: resolver(s), agentId: 'taskboard-dispatcher', projectId: 7, taskId: 12249 })).rejects.toThrow('exact_scope')
})
