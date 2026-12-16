import { describe, expect, test } from 'bun:test'
import {
  AGENT_PROFILE_FEATURE_TOKENS,
} from '../src/agents/agent_profile_refs.ts'
import { WORKER_EXECUTION_POLICY_SCHEMA } from '../src/transport/peer_protocol.ts'
import { WorkerLifecycleTracker } from '../src/workers/worker_lifecycle.ts'
import {
  computeFleet as computeFleetImpl,
  computeFleetActivity,
  disabledTaskboardTotals,
  KNOWN_HOSTS,
  normalizeHost as normalizeHostImpl,
  normalizePresence as normalizePresenceImpl,
  parseHostAliases as parseHostAliasesImpl,
  primaryAgentId,
  launcherParentAgent,
  type RawPresence,
} from '../src/portal/a2a_portal_hosts.ts'

import { validateFleetHostIdentity } from '../src/launch/fleet_host_identity.ts'

// Explicit private-fleet configuration preserves the audited historical grouping.
const FLEET_CONFIG = validateFleetHostIdentity({
  known_hosts: ['nodeb', 'nodea', 'nodec'],
  host_aliases: 'nodeb=nodeb,nodea=nodea,nodec=nodec,nodealias=nodea,noded=nodec',
  agent_host_rules: [
    { kind: 'component', pattern: 'nodea', host: 'nodea' },
    { kind: 'component', pattern: 'nodec', host: 'nodec' },
    { kind: 'glob', pattern: 'a2a-portal', host: 'nodeb' },
    { kind: 'hex-suffix', pattern: 'a2a-core-', min_suffix_length: 6, host: 'nodeb' },
    ...['codex-gw', 'taskboard', 'agent-1', 'v3rca'].flatMap(pattern => [
      { kind: 'glob', pattern, host: 'nodeb' }, { kind: 'glob', pattern: pattern + '-*', host: 'nodeb' },
    ]),
    { kind: 'glob', pattern: 'codex-operator-nodeb', host: 'nodeb' },
    { kind: 'glob', pattern: 'gameday-*-pm', host: 'nodeb' },
  ],
  container_host_fallback: 'nodeb',
})
const normalizeHost: typeof normalizeHostImpl = (host, id, opts = {}) => normalizeHostImpl(host, id, { ...FLEET_CONFIG, ...opts })
const normalizePresence: typeof normalizePresenceImpl = (items, opts = {}) => normalizePresenceImpl(items, { ...FLEET_CONFIG, ...opts })
const computeFleet: typeof computeFleetImpl = (items, opts = {}, extras = {}) => computeFleetImpl(items, { ...FLEET_CONFIG, ...opts }, extras)
const parseHostAliases: typeof parseHostAliasesImpl = spec => parseHostAliasesImpl(spec, FLEET_CONFIG.knownHosts)

// Real /api/presence snapshot (192.0.2.243:8901), 2026-06-22. This is the bug:
// ~20 distinct raw "host" values that are really 3 physical servers. The fix must
// collapse these to exactly nodeb / nodea / nodec.
const LIVE_SAMPLE: RawPresence[] = [
  { id: 'a2a-core-720c249c8d88', host: '720c249c8d88', ttl: 71 },
  { id: 'a2a-core-nodea', host: 'nodealias', ttl: 64 },
  { id: 'a2a-core-nodec', host: 'noded', ttl: 64 },
  { id: 'a2a-portal', host: '03934522b862', ttl: 75 },
  { id: 'agent-1', host: '720c249c8d88', ttl: 72 },
  { id: 'agent-1-pm', host: '720c249c8d88', ttl: 78 },
  { id: 'agent-1-pm-2', host: '720c249c8d88', ttl: 68 },
  { id: 'agent-1-pm-3', host: '720c249c8d88', ttl: 73 },
  { id: 'agent-1-pm-4', host: '720c249c8d88', ttl: 75 },
  { id: 'agent-1-pm-5', host: '720c249c8d88', ttl: 75 },
  { id: 'agent-1-pm-6', host: '720c249c8d88', ttl: 61 },
  { id: 'agent-1-pm-7', host: '720c249c8d88', ttl: 75 },
  { id: 'agent-1-pm-8', host: '720c249c8d88', ttl: 75 },
  { id: 'agent-1-pm-9', host: '720c249c8d88', ttl: 74 },
  { id: 'agent-code-reviewer', host: 'f45e1d3be0bb', ttl: 80 },
  { id: 'agent-security-auditor', host: '3fbe4541cd92', ttl: 83 },
  { id: 'codex-gw', host: '3722ea92b966', ttl: 68 },
  { id: 'codex-gw-pm', host: 'e5e19a4a0de0', ttl: 76 },
  { id: 'codex-gw-pm-sub-a4-code-review-mqo8qvxh-b6f1f5a9', host: '65ca66961fc3', ttl: 81 },
  { id: 'codex-gw-pm-sub-a4-security-review-mqo8qwib-2b28d024', host: '00ae1cd4503c', ttl: 82 },
  { id: 'codex-gw-pm-sub-kai-code-review-mqmcs4y7-83b12b35', host: '7e9a5793230e', ttl: 76 },
  { id: 'codex-gw-pm-sub-kai-runtime-review-mqmcs5mr-5d01d3a8', host: '5aa4590ba25e', ttl: 76 },
  { id: 'codex-gw-pm-sub-portal-cr-mqolqh13-00010d6b', host: 'c94da8b8f794', ttl: 87 },
  { id: 'codex-gw-pm-sub-portal-qa-mqolqhy4-81b2a1fe', host: '7ae119cb843a', ttl: 88 },
  { id: 'codex-gw-pm-sub-portal-sa-mqolqhln-1f06bcb3', host: '6d7e4bb1bac5', ttl: 87 },
  { id: 'codex-gw-pm-sub-portal-ux-mqolqib1-b8e836ee', host: '209439b0d109', ttl: 88 },
  { id: 'codex-gw-pm-sub-pr26-gpt55-code-mqob3yuu-87f8ff32', host: 'e14f9b6338ce', ttl: 61 },
  { id: 'codex-gw-pm-sub-pr26-gpt55-sec-mqob3z7y-a2f4409a', host: 'acce65add46e', ttl: 61 },
  { id: 'codex-gw-reviewer-mqlk9q67', host: '1ffa904bdf6e', ttl: 76 },
  { id: 'nodea-pm', host: 'nodealias', ttl: 75 },
  { id: 'host-ops-gw-nodea', host: 'nodealias', ttl: 64 },
  { id: 'taskboard-dispatcher', host: 'afe06d969784', ttl: 80 },
  { id: 'v3rca-data', host: '720c249c8d88', ttl: 69 },
  { id: 'v3rca-pm', host: '720c249c8d88', ttl: 87 },
  { id: 'v3rca-sched', host: '720c249c8d88', ttl: 63 },
]

describe('a2a portal host normalization (#10537)', () => {
  test('live sample collapses to exactly the 3 physical servers — no containers, no unmapped', () => {
    const fleet = normalizePresence(LIVE_SAMPLE)
    const hosts = new Set(fleet.map(f => f.logical_host))
    expect([...hosts].sort()).toEqual(['nodea', 'nodeb', 'nodec'])
    expect(fleet.some(f => f.logical_host === 'unknown')).toBe(false)

    // The bug measured: many raw host groups...
    const rawGroups = new Set(LIVE_SAMPLE.map(p => p.host))
    expect(rawGroups.size).toBeGreaterThan(15)
    // ...collapse to 3 logical groups.
    expect(hosts.size).toBe(3)
  })

  test('remote boxes resolve correctly (alias + agent-id token)', () => {
    expect(normalizeHost('nodealias', 'a2a-core-nodea')).toEqual({ logical_host: 'nodea', host_source: 'configured-alias' })
    expect(normalizeHost('noded', 'a2a-core-nodec')).toEqual({ logical_host: 'nodec', host_source: 'configured-alias' })
    expect(normalizeHost('nodealias', 'nodea-pm').logical_host).toBe('nodea')
    expect(normalizeHost('nodealias', 'host-ops-gw-nodea').logical_host).toBe('nodea')
    // Agent-id token wins even when the raw host is an unmapped container id.
    expect(normalizeHost('deadbeef0000', 'a2a-core-nodec')).toEqual({ logical_host: 'nodec', host_source: 'agent-id' })
  })

  test('nodeb service families map by agent id', () => {
    expect(normalizeHost('720c249c8d88', 'agent-1-pm-8')).toEqual({ logical_host: 'nodeb', host_source: 'agent-id' })
    expect(normalizeHost('03934522b862', 'a2a-portal').host_source).toBe('agent-id')
    expect(normalizeHost('afe06d969784', 'taskboard-dispatcher').logical_host).toBe('nodeb')
    expect(normalizeHost('720c249c8d88', 'a2a-core-720c249c8d88').logical_host).toBe('nodeb')
  })

  test('sub-agents inherit their primary root host', () => {
    expect(primaryAgentId('codex-gw-pm-sub-portal-cr-mqolqh13-00010d6b')).toBe('codex-gw-pm')
    expect(normalizeHost('c94da8b8f794', 'codex-gw-pm-sub-portal-cr-mqolqh13-00010d6b')).toEqual({ logical_host: 'nodeb', host_source: 'agent-id' })
  })

  test('bare 12-hex container id with no known family -> nodeb via flagged fallback', () => {
    expect(normalizeHost('f45e1d3be0bb', 'agent-code-reviewer')).toEqual({ logical_host: 'nodeb', host_source: 'container-id-fallback' })
    expect(normalizeHost('3fbe4541cd92', 'agent-security-auditor').host_source).toBe('container-id-fallback')
  })

  test('genuinely unmappable hosts surface as unknown, not force-fit', () => {
    expect(normalizeHost('some-new-box', 'mystery-service')).toEqual({ logical_host: 'unknown', host_source: 'unknown' })
    expect(normalizeHost('', '')).toEqual({ logical_host: 'unknown', host_source: 'unknown' })
    // A would-be container id that is not 12 hex chars is not assumed to be nodeb.
    expect(normalizeHost('notahexstring', 'unknown-agent').logical_host).toBe('unknown')
  })

  test('alias map is configurable via A2A_PORTAL_HOST_ALIASES', () => {
    const aliases = parseHostAliases('dev02=nodea box9=nodec bogus=mars junk')
    expect(aliases).toEqual({ dev02: 'nodea', box9: 'nodec' }) // bogus=mars dropped (unknown host)
    expect(normalizeHost('dev02', 'some-agent', { aliases }).logical_host).toBe('nodea')
  })

  test('explicit durable presence logical_host wins (forward-compat with #10541)', () => {
    const fleet = normalizePresence([{ id: 'future-remote-agent', host: 'abcabcabcabc', ttl: 30, logical_host: 'nodea' }])
    expect(fleet[0]).toMatchObject({ logical_host: 'nodea', host_source: 'presence-logical-host', raw_host: 'abcabcabcabc', online: true })
  })

  test('peer protocol runtime host beats legacy agent-id family heuristics', () => {
    const fleet = normalizePresence([{ id: 'a2a-portal', host: '03934522b862', ttl: 30, product: 'alloyium', product_version: 'release-test', protocol_version: '1.0.0', app: { name: 'alloyium', version: 'release-test', revision: 'abc123', image: { name: 'cc:abc123', tag: 'abc123' } }, runtime: { host: 'nodea' } }])
    expect(fleet[0]).toMatchObject({ logical_host: 'nodea', host_source: 'protocol-runtime-host', raw_host: '03934522b862', online: true, product: 'alloyium', product_version: 'release-test', protocol_version: '1.0.0', app: { name: 'alloyium', version: 'release-test', revision: 'abc123', image: { tag: 'abc123' } } })
    expect(normalizePresence([{ id: 'a2a-portal', host: '03934522b862', ttl: 30, logical_host: 'nodeb', runtime: { host: 'nodea' } }])[0]).toMatchObject({ logical_host: 'nodeb', host_source: 'presence-logical-host' })
  })

  test('KNOWN_HOSTS excludes unknown and online tracks ttl', () => {
    expect([...KNOWN_HOSTS]).toEqual([])
    expect(FLEET_CONFIG.knownHosts).toEqual(['nodeb', 'nodea', 'nodec'])
    expect(normalizePresence([{ id: 'agent-1', host: '720c249c8d88', ttl: 0 }])[0].online).toBe(false)
  })
})

describe('a2a portal fleet dashboard stats (#10538/#10539)', () => {
  test('surfaces only sanitized execution policy and the clamped admission indicator', () => {
    const policy = {
      schema: WORKER_EXECUTION_POLICY_SCHEMA,
      policy_id: 'sample-gpu-v1',
      provider: 'codex',
      requested_model: 'gpt-5.6-sol',
      effective_model: 'gpt-5.6-sol',
      requested_effort: 'ultra',
      effective_effort: 'ultra',
      cli_version: '0.144.0',
      allow_write: true,
      requested_sandbox: 'danger-full-access',
      effective_sandbox: 'danger-full-access',
      workspace_write_sandbox: 'danger-full-access',
      approval_policy: 'never',
      gpu: { visible_devices: 'all', driver_capabilities: ['all'] },
      admission: {
        ready: true,
        cwd_source: 'launch-worktree',
        reason: 'ready',
        cwd_ref: 'cwd-portal-ready',
        default_state: 'one',
        generation: 1,
      },
      can_accept_jobs: true,
    }
    const tracker = new WorkerLifecycleTracker({ policyEligible: true })
    tracker.markReady()
    const lifecycle = tracker.snapshot()
    const healthy = normalizePresence([{ id: 'agent-ultra', host: 'nodeb', ttl: 30, execution_policy: policy, lifecycle }])[0]
    expect(healthy.execution_policy).toMatchObject({
      requested_model: 'gpt-5.6-sol',
      effective_effort: 'ultra',
      gpu: { visible: true, visible_devices: 'all', driver_capabilities: ['all'] },
      eligible_for_jobs: true,
    })
    expect(healthy.can_accept_jobs).toBe(true)

    const cwdUnavailable = normalizePresence([{
      id: 'agent-cwd-unavailable',
      host: 'nodeb',
      ttl: 30,
      execution_policy: {
        ...policy,
        admission: { ready: false, cwd_source: 'gateway-default', reason: 'cwd-not-registered' },
      },
      lifecycle,
    }])[0]
    expect(cwdUnavailable).toMatchObject({
      can_accept_jobs: false,
      lifecycle: { state: 'idle', can_accept_jobs: true },
      execution_policy: { admission: { ready: false, reason: 'cwd-not-registered' } },
    })

    const poisoned = normalizePresence([{
      id: 'agent-poisoned',
      host: 'nodeb',
      ttl: 30,
      execution_policy: { ...policy, requested_model: 'gpt-5.6-sol\nTOKEN=secret', can_accept_jobs: true },
      lifecycle,
    }])[0]
    expect(poisoned.execution_policy?.requested_model).toBeNull()
    expect(poisoned.can_accept_jobs).toBe(false)
    expect(JSON.stringify(poisoned)).not.toContain('TOKEN=secret')
  })

  test('live sample computes the five dashboard counters from normalized presence', () => {
    const fleet = computeFleet(LIVE_SAMPLE)
    expect(fleet.stats).toEqual({
      servers: 3,
      agents: LIVE_SAMPLE.length,
      online_agents: LIVE_SAMPLE.length,
      offline_agents: 0,
      pms: 4,
      teams: 1,
      unmapped: 0,
      messages: 0,
      active_agents: 0,
      available_workers: 0,
      busy_workers: 0,
      draining_workers: 0,
      terminal_workers: 0,
      unknown_capacity_workers: 0,
      active_jobs: 0,
      queued_jobs: 0,
      tasks: null,
      open_tasks: null,
      done_tasks: null,
    })
    expect(fleet.servers.map(s => s.logical_host).sort()).toEqual(['nodea', 'nodeb', 'nodec'])
    expect(fleet.servers.find(s => s.logical_host === 'nodeb')?.warned_raw_hosts?.length).toBeGreaterThan(1)
  })

  test('counts truthful lifecycle capacity and fails legacy workers closed', () => {
    const policy = {
      schema: WORKER_EXECUTION_POLICY_SCHEMA,
      policy_id: 'sample-gpu-v1',
      provider: 'codex',
      requested_model: 'gpt-5.6-sol', effective_model: 'gpt-5.6-sol',
      requested_effort: 'max', effective_effort: 'max', cli_version: '0.144.0',
      allow_write: true, requested_sandbox: 'danger-full-access', effective_sandbox: 'danger-full-access',
      workspace_write_sandbox: 'danger-full-access', approval_policy: 'never',
      gpu: { visible_devices: 'all', driver_capabilities: ['all'] },
      admission: {
        ready: true,
        cwd_source: 'launch-worktree',
        reason: 'ready',
        cwd_ref: 'cwd-portal-lifecycle',
        default_state: 'one',
        generation: 1,
      },
      can_accept_jobs: true,
    }
    const idle = new WorkerLifecycleTracker({ policyEligible: true }); idle.markReady()
    const queued = new WorkerLifecycleTracker({ policyEligible: true }); queued.markReady(); queued.queue('queued-job')
    const running = new WorkerLifecycleTracker({ policyEligible: true }); running.markReady(); running.queue('running-job'); running.start('running-job')
    const draining = new WorkerLifecycleTracker({ policyEligible: true }); draining.markReady(); draining.drain('operator')
    const terminal = new WorkerLifecycleTracker({ policyEligible: true, cleanupPolicy: 'remove-after-job' }); terminal.markReady(); terminal.queue('terminal-job'); terminal.start('terminal-job'); terminal.finish('terminal-job', 'completed', true)
    const fleet = computeFleet([
      { id: 'worker-idle', host: 'nodeb', ttl: 30, execution_policy: policy, lifecycle: idle.snapshot() },
      { id: 'worker-queued', host: 'nodeb', ttl: 30, execution_policy: policy, lifecycle: queued.snapshot() },
      { id: 'worker-running', host: 'nodeb', ttl: 30, execution_policy: policy, lifecycle: running.snapshot() },
      { id: 'worker-draining', host: 'nodeb', ttl: 30, execution_policy: policy, lifecycle: draining.snapshot() },
      { id: 'worker-terminal', host: 'nodeb', ttl: 30, execution_policy: policy, lifecycle: terminal.snapshot() },
      { id: 'worker-legacy', host: 'nodeb', ttl: 30, execution_policy: policy },
    ])
    expect(fleet.stats).toMatchObject({
      available_workers: 1,
      busy_workers: 2,
      draining_workers: 1,
      terminal_workers: 1,
      unknown_capacity_workers: 1,
      active_jobs: 1,
      queued_jobs: 1,
    })
    expect(fleet.presence.find(p => p.id === 'worker-legacy')).toMatchObject({ capacity_known: false, lifecycle_missing: true, can_accept_jobs: false })
    expect(fleet.presence.find(p => p.id === 'worker-running')).toMatchObject({ can_accept_jobs: false, lifecycle: { state: 'running' } })
  })

  test('PMs and TEAMS are independent counters', () => {
    const fleet = computeFleet([
      { id: 'codex-gw-pm', host: '720c249c8d88', ttl: 30 },
      { id: 'codex-gw-pm-sub-cr-abc123', host: '720c249c8d88', ttl: 30 },
      { id: 'gameday-mlb-pm', host: '720c249c8d88', ttl: 30 },
    ])
    expect(fleet.stats.pms).toBe(2)
    expect(fleet.stats.teams).toBe(1)
    expect(fleet.teams).toEqual([{
      primary_id: 'codex-gw-pm',
      logical_host: 'nodeb',
      primary_present: true,
      sub_agents: 1,
      agents: 2,
    }])
  })

  test('orphan sub-agents count as teams without inflating PMs', () => {
    const fleet = computeFleet([
      { id: 'codex-gw-pm-sub-review-abc123', host: '720c249c8d88', ttl: 30 },
    ])
    expect(fleet.stats.pms).toBe(0)
    expect(fleet.stats.teams).toBe(1)
    expect(fleet.teams[0]).toMatchObject({ primary_id: 'codex-gw-pm', primary_present: false, sub_agents: 1, agents: 1 })
    expect(fleet.presence[0].primary_present).toBe(false)
  })

  test('offline records do not affect stats and unknown hosts drive unmapped only', () => {
    const fleet = computeFleet([
      { id: 'offline-pm', host: 'nodeb', ttl: 0 },
      { id: 'mystery-service', host: 'new-host', ttl: 30 },
      { id: 'agent-security-auditor', host: '3fbe4541cd92', ttl: 30 },
    ])
    expect(fleet.stats).toMatchObject({ servers: 1, agents: 2, online_agents: 2, offline_agents: 1, pms: 0, teams: 0, unmapped: 1 })
    expect(fleet.unmapped).toEqual([{ id: 'mystery-service', raw_host: 'new-host' }])
  })

  test('activity and task totals can be attached to fleet stats', () => {
    const taskboard = { enabled: true, project_id: 13, total: 4, open: 3, done: 1, by_status: { Backlog: 2, 'In Progress': 1, Done: 1 } }
    const fleet = computeFleet(
      [{ id: 'agent-1-pm', host: '720c249c8d88', ttl: 30 }],
      {},
      {
        messages: [
          { from: 'agent-1-pm', to: 'topic:a2a', t: 10 },
          { from: 'codex-gw-pm', to: 'agent-1-pm', t: 20 },
        ],
        taskboard,
      },
    )
    expect(fleet.stats).toMatchObject({
      messages: 2,
      active_agents: 2,
      tasks: 4,
      open_tasks: 3,
      done_tasks: 1,
    })
    expect(fleet.activity.agents.map(a => a.id)).toEqual(['agent-1-pm', 'codex-gw-pm'])
    expect(fleet.taskboard).toEqual(taskboard)
  })

  test('activity ignores topics and placeholders', () => {
    const activity = computeFleetActivity([
      { from: '?', to: 'topic:ops', t: 1 },
      { from: 'a', to: 'b', t: 2 },
      { from: 'a', to: 'b', t: 3 },
    ])
    expect(activity).toMatchObject({
      messages: 3,
      active_agents: 2,
      agents: [
        { id: 'a', messages: 2, last_t: 3 },
        { id: 'b', messages: 2, last_t: 3 },
      ],
    })
    expect(activity.trend).toHaveLength(12)
    expect(activity.trend.every(bucket => typeof bucket.label === 'string' && typeof bucket.start_t === 'number')).toBe(true)
  })

  test('disabled taskboard totals preserve project id and null counters', () => {
    expect(disabledTaskboardTotals(13, 'missing_token')).toEqual({
      enabled: false,
      project_id: 13,
      total: null,
      open: null,
      done: null,
      by_status: {},
      error: 'missing_token',
    })
  })

  test('profile summaries are sanitized and never expose full SOUL.md text', () => {
    const fleet = computeFleet([
      {
        id: 'codex-gw-sub-profile',
        host: '720c249c8d88',
        ttl: 30,
        features: [...AGENT_PROFILE_FEATURE_TOKENS, 'not-a-profile-feature'],
        profile: {
          role: 'developer',
          profile_id: 'developer',
          revision: 'abcdef1234567890',
          source: 'roles/developer',
          soul_bytes: 842,
          soul_md: '# Developer\nThis full SOUL body must not leak.',
          soul: { body: 'also forbidden' },
        },
      },
    ])

    expect(fleet.presence[0].features).toEqual(AGENT_PROFILE_FEATURE_TOKENS)
    expect(fleet.presence[0].profile).toEqual({
      role: 'developer',
      profile_id: 'developer',
      revision: 'abcdef123456',
      source: 'roles/developer',
      soul_bytes: 842,
    })
    const serialized = JSON.stringify(fleet)
    expect(serialized).not.toContain('This full SOUL body')
    expect(serialized).not.toContain('also forbidden')
  })
})


test('fleet payload exposes the current configured sidebar order', () => {
  expect(computeFleet([], { knownHosts: ['west', 'east'] }).host_order).toEqual(['west', 'east'])
  expect(computeFleet([], { knownHosts: ['east', 'west'] }).host_order).toEqual(['east', 'west'])
})

describe('launcher-owned fleet lineage', () => {
  const raw = { agent_id: 'chosen-name', provider: 'docker', status: 'ready', kind: 'codex', created_by: 'parent',
    runtime_id: 'a1b2c3d4e5f6', deployment_id: 'dev', bus_id: 'dev-bus' }
  const lease = { host: raw.runtime_id, deployment_id: 'dev', bus_id: 'dev-bus' }
  const read = (grant = {}, holder = {}) => launcherParentAgent(JSON.stringify({ ...raw, ...grant }), raw.agent_id, { ...lease, ...holder })

  test('accepts the ready Docker grant from the same container, deployment and bus', () => {
    expect(read()).toBe('parent')
    expect(read({ kind: 'claude' })).toBe('parent')
    for (const grant of [{ status: 'starting' }, { provider: 'systemd' }, { agent_id: 'other' },
      { created_by: 'bad<parent>' }, { created_by: raw.agent_id }, { runtime_id: 'aaaaaaaaaaaa' },
      { deployment_id: 'prod' }, { bus_id: 'foreign' }]) expect(read(grant)).toBeUndefined()
    for (const holder of [{ host: 'nodeb' }, { host: 'deadbeef1234' }, { bus_id: undefined }, { deployment_id: undefined }]) {
      expect(read({}, holder)).toBeUndefined()
    }
    const unscoped = { bus_id: undefined, deployment_id: undefined }
    expect(read(unscoped, unscoped)).toBe('parent')
    expect(read({ bus_id: undefined }, { bus_id: undefined })).toBeUndefined()
    expect(launcherParentAgent('{', raw.agent_id, lease)).toBeUndefined()
  })

  test('preserves the immediate parent and resolves custom names, legacy descendants and cycles', () => {
    const records = normalizePresence([
      { id: 'owner', ttl: 90 },
      { id: 'custom-worker', launcher_parent_id: 'owner', ttl: 90 },
      { id: 'custom-worker-sub-legacy', ttl: 90 },
      { id: 'cycle-a', launcher_parent_id: 'cycle-b', ttl: 90 },
      { id: 'cycle-b', launcher_parent_id: 'cycle-a', ttl: 90 },
    ])
    expect(records[1]).toMatchObject({ parent_agent_id: 'owner', primary_id: 'owner', primary_present: true })
    expect(records[2]).toMatchObject({ parent_agent_id: 'custom-worker', primary_id: 'owner', is_sub_agent: true })
    for (const cycle of records.slice(3)) {
      expect(cycle.parent_agent_id).toBeUndefined()
      expect(cycle.primary_id).toBe(cycle.id)
      expect(cycle.is_sub_agent).toBe(false)
    }
  })
})
