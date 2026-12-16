// A 39-record presence snapshot shaped like the live fleet the operator complained about:
// five logical hosts, a majority of records that are ephemeral `-sub-` workers or stale
// offline stragglers, and a minority that are the standing primaries an operator actually
// steers. The exact ids are representative, not captured — what matters for task 11605 is
// the RATIO, which is what drives the row count: 14 online primaries, 11 online sub-agents,
// 14 offline records.
//
// `-sub-` is the portal's own sub-agent convention: `primaryForAgent()` (a2a_portal.ts) and
// `src/portal/a2a_portal_hosts.ts` both split on it, and `a2a_launcher.ts` enforces it on launch.

export type PresenceRecord = {
  id: string
  logical_host: string
  ttl: number
  profile: { role: string }
  lifecycle: { state: string }
}

const on = (id: string, logical_host: string, role: string, state = 'idle'): PresenceRecord =>
  ({ id, logical_host, ttl: 60, profile: { role }, lifecycle: { state } })
const off = (id: string, logical_host: string, role: string): PresenceRecord =>
  ({ id, logical_host, ttl: 0, profile: { role }, lifecycle: { state: 'terminal' } })

export const FLEET_39: PresenceRecord[] = [
  // -- nodeb: 5 online primaries, 3 online subs, 4 offline -- 12 records
  on('a2a-portal', 'nodeb', 'portal'),
  on('agent-1', 'nodeb', 'project manager'),
  on('agent-developer', 'nodeb', 'developer', 'busy'),
  on('claude-host-shim-nodeb-1', 'nodeb', 'host shim'),
  on('claude-host-shim-nodeb-2', 'nodeb', 'host shim'),
  on('agent-1-sub-triage', 'nodeb', 'triage', 'busy'),
  on('agent-developer-sub-impl', 'nodeb', 'developer', 'busy'),
  on('claude-host-shim-nodeb-1-sub-probe', 'nodeb', 'probe', 'busy'),
  off('agent-2', 'nodeb', 'project manager'),
  off('agent-1-sub-9f31', 'nodeb', 'triage'),
  off('agent-developer-sub-7a02', 'nodeb', 'developer'),
  off('claude-host-shim-nodeb-2-sub-c14', 'nodeb', 'probe'),

  // -- nodea: 4 online primaries, 5 online subs, 5 offline -- 14 records
  on('agent-code-reviewer', 'nodea', 'reviewer'),
  on('agent-security-auditor', 'nodea', 'security'),
  on('codex-gw', 'nodea', 'developer'),
  on('operator-pi-halo', 'nodea', 'operator'),
  on('agent-code-reviewer-sub-qa', 'nodea', 'qa', 'busy'),
  on('agent-code-reviewer-sub-sec', 'nodea', 'security', 'busy'),
  on('codex-gw-sub-build', 'nodea', 'developer', 'busy'),
  on('codex-gw-sub-test', 'nodea', 'qa', 'busy'),
  on('operator-pi-halo-sub-bench', 'nodea', 'operator', 'busy'),
  off('agent-qa', 'nodea', 'qa'),
  off('agent-code-reviewer-sub-4d7', 'nodea', 'reviewer'),
  off('codex-gw-sub-3b1', 'nodea', 'developer'),
  off('codex-gw-sub-8c2', 'nodea', 'developer'),
  off('operator-pi-halo-sub-e05', 'nodea', 'operator'),

  // -- nodec: 3 online primaries, 2 online subs, 3 offline -- 8 records
  on('claude-gw', 'nodec', 'developer'),
  on('deepseek-1', 'nodec', 'reviewer'),
  on('forgejo-runner-agent', 'nodec', 'ci'),
  on('claude-gw-sub-fusion', 'nodec', 'developer', 'busy'),
  on('deepseek-1-sub-review', 'nodec', 'reviewer', 'busy'),
  off('deepseek-2', 'nodec', 'reviewer'),
  off('deepseek-3', 'nodec', 'reviewer'),
  off('claude-gw-sub-stale', 'nodec', 'developer'),

  // -- west: 2 online primaries, 1 online sub, 2 offline -- 5 records
  on('operator-pi-halo-west', 'west', 'operator'),
  on('halogen-eval', 'west', 'eval'),
  on('operator-pi-halo-west-sub-qa', 'west', 'qa', 'busy'),
  off('halogen-eval-sub-old', 'west', 'eval'),
  off('west-probe', 'west', 'probe'),
]

export const FLEET_39_STATS = {
  servers: 4, online_agents: 25, offline_agents: 14, available_workers: 12, busy_workers: 11,
  active_jobs: 11, unknown_capacity_workers: 0, pms: 2, teams: 8, unmapped: 0, messages: 240,
  active_agents: 17, open_tasks: 9, done_tasks: 31,
}
