// Canonical physical-host normalization using the validated live fleet identity map.
import { sanitizeProfileFeatures, sanitizeProfileSummary, type AgentProfileFeatureToken, type AgentProfileSummary } from '../agents/agent_profile_refs.ts'
import {
  normalizeFeatureList,
  normalizePeerAppMetadata,
  sanitizeWorkerExecutionPolicy,
  type PeerAppMetadata,
  type WorkerExecutionPolicyMetadata,
} from '../transport/peer_protocol.ts'
import { sanitizeWorkerLifecycle, type WorkerLifecycleSnapshot } from '../workers/worker_lifecycle.ts'
import { AGENT_ID_RE } from '../knowledge/skill_namespace.ts'

export type LogicalHost = string
export type HostSource =
  | 'presence-logical-host' // explicit durable host from presence metadata (#10541)
  | 'protocol-runtime-host' // explicit host from the peer protocol descriptor
  | 'configured-alias'      // matched the configured alias on the raw host
  | 'agent-id'              // inferred from a configured agent-id selector
  | 'container-id-fallback' // configured Docker-id fallback (flagged for audit)
  | 'unknown'               // could not be normalized -> counts as UNMAPPED

export type HostNormalization = { logical_host: LogicalHost; host_source: HostSource }

// No deployment topology is part of the public default.
export const KNOWN_HOSTS: readonly LogicalHost[] = []

const CONTAINER_ID_RE = /^[0-9a-f]{12}$/

// Sub-agents inherit their root agent's configured host; the sub-agent marker
// is a protocol identity convention, independent of the deployment topology.
export function primaryAgentId(id: unknown): string {
  const s = String(id || '')
  const i = s.indexOf('-sub-')
  return i > 0 ? s.slice(0, i) : s
}

// The A2A_PORTAL_HOST_ALIASES pair syntax is retained in live config. Canonical
// targets must belong to the deployment's validated logical-host list.
export function parseHostAliases(spec: string | undefined | null, knownHosts: readonly string[] = KNOWN_HOSTS): Record<string, LogicalHost> {
  const out: Record<string, LogicalHost> = Object.create(null)
  if (!spec) return out
  for (const pair of String(spec).split(/[,\s]+/)) {
    if (!pair) continue
    const parts = pair.split('=').map(s => s.trim().toLowerCase())
    if (parts.length === 2 && parts[0] && knownHosts.includes(parts[1])) out[parts[0]] = parts[1]
  }
  return out
}

export type AgentHostRule = {
  kind: 'component' | 'glob' | 'hex-suffix'
  pattern: string
  host: LogicalHost
  min_suffix_length?: number
}

export type NormalizeOpts = {
  knownHosts?: readonly LogicalHost[]
  aliases?: Record<string, LogicalHost>
  agentHostRules?: readonly AgentHostRule[]
  containerHostFallback?: LogicalHost
  logicalHost?: string
  runtimeHost?: string
}

// Literal glob matching avoids executing deployment-provided regular expressions.
function globMatches(value: string, pattern: string): boolean {
  const parts = pattern.split('*')
  if (!value.startsWith(parts[0])) return false
  let offset = parts[0].length
  for (const part of parts.slice(1, -1)) {
    const next = value.indexOf(part, offset)
    if (next < 0) return false
    offset = next + part.length
  }
  if (parts.length === 1) return value === pattern
  return value.slice(offset).endsWith(parts.at(-1)!)
}

export function normalizeHost(rawHost: unknown, agentId: unknown, opts: NormalizeOpts = {}): HostNormalization {
  const raw = String(rawHost || '').trim().toLowerCase()
  const prim = primaryAgentId(String(agentId || '').trim().toLowerCase())
  const knownHosts = opts.knownHosts ?? KNOWN_HOSTS
  const explicit = String(opts.logicalHost || '').trim().toLowerCase()
  if (knownHosts.includes(explicit)) return { logical_host: explicit, host_source: 'presence-logical-host' }
  const runtimeHost = String(opts.runtimeHost || '').trim().toLowerCase()
  if (knownHosts.includes(runtimeHost)) return { logical_host: runtimeHost, host_source: 'protocol-runtime-host' }
  const alias = opts.aliases?.[raw]
  if (alias && Object.hasOwn(opts.aliases!, raw) && knownHosts.includes(alias)) {
    return { logical_host: alias, host_source: 'configured-alias' }
  }
  for (const rule of opts.agentHostRules ?? []) {
    if (!knownHosts.includes(rule.host)) continue
    const suffix = prim.slice(rule.pattern.length)
    const matches = rule.kind === 'component'
      ? (`-${prim}-`).includes(`-${rule.pattern}-`)
      : rule.kind === 'glob' ? globMatches(prim, rule.pattern)
      : prim.startsWith(rule.pattern) && suffix.length >= (rule.min_suffix_length ?? Infinity) && /^[0-9a-f]+$/.test(suffix)
    if (matches) return { logical_host: rule.host, host_source: 'agent-id' }
  }
  if (CONTAINER_ID_RE.test(raw) && opts.containerHostFallback && knownHosts.includes(opts.containerHostFallback)) {
    return { logical_host: opts.containerHostFallback, host_source: 'container-id-fallback' }
  }
  return { logical_host: 'unknown', host_source: 'unknown' }
}

export type RawPresence = {
  id: string
  launcher_parent_id?: string
  host?: string
  ttl?: number
  logical_host?: string
  features?: unknown
  profile_features?: unknown
  profile?: unknown
  product?: string
  product_version?: string
  app?: unknown
  protocol_version?: string
  deployment_id?: string
  bus_id?: string
  host_id?: string
  contract_fingerprint?: string
  runtime?: { kind?: string; mcp_path?: string; host?: string; pid?: number }
  execution_policy?: unknown
  lifecycle?: unknown
  metadata_missing?: boolean
  metadata_invalid?: boolean
}
export type FleetPresence = {
  id: string
  raw_host: string          // original presence.host (process / container hostname) — kept for debug
  logical_host: LogicalHost // canonical physical server used for grouping/counts
  host_source: HostSource
  ttl: number
  online: boolean
  is_pm: boolean
  is_sub_agent: boolean
  parent_agent_id?: string
  primary_id: string
  primary_present: boolean
  profile?: AgentProfileSummary
  product?: string
  product_version?: string
  app?: PeerAppMetadata
  protocol_version: string
  deployment_id?: string
  bus_id?: string
  host_id?: string
  contract_fingerprint?: string
  features: string[]
  profile_features?: AgentProfileFeatureToken[]
  runtime?: { kind?: string; mcp_path?: string; host?: string; pid?: number }
  execution_policy?: WorkerExecutionPolicyMetadata
  lifecycle?: WorkerLifecycleSnapshot
  policy_eligible?: boolean
  can_accept_jobs?: boolean
  capacity_known?: boolean
  lifecycle_missing?: boolean
  lifecycle_invalid?: boolean
  metadata_missing?: boolean
  metadata_invalid?: boolean
}

function sanitizePresenceFeatures(value: unknown, profileValue?: unknown): string[] {
  const protocolFeatures = normalizeFeatureList(value)
  const profileFeatures = sanitizeProfileFeatures(profileValue ?? (protocolFeatures ? undefined : value))
  if (protocolFeatures && profileFeatures) return normalizeFeatureList([...protocolFeatures, ...profileFeatures]) ?? protocolFeatures
  return protocolFeatures ?? profileFeatures ?? []
}

/** Only launcher-owned ready records can supply an explicit parent. */
export function launcherParentAgent(raw: string | null, agentId: string, presence: { host?: string; deployment_id?: string; bus_id?: string }): string | undefined {
  if (!raw) return undefined
  let record: unknown
  try { record = JSON.parse(raw) } catch { return undefined }
  if (!record || typeof record !== 'object' || Array.isArray(record)) return undefined
  const grant = record as Record<string, unknown>
  if (grant.agent_id !== agentId || grant.status !== 'ready' || grant.provider !== 'docker') return undefined
  if (grant.kind !== 'codex' && grant.kind !== 'claude') return undefined
  // A retired container's grant cannot attach a new runtime using the same agent ID.
  if (!presence.host || !CONTAINER_ID_RE.test(presence.host) || grant.runtime_id !== presence.host) return undefined
  // Managed records carry both contract fields. An unscoped pair is valid only on an unscoped lease.
  if (grant.deployment_id !== presence.deployment_id || grant.bus_id !== presence.bus_id) return undefined
  if ((grant.deployment_id === undefined) !== (grant.bus_id === undefined)) return undefined
  if (grant.deployment_id !== undefined && (typeof grant.deployment_id !== 'string' || !grant.deployment_id
    || typeof grant.bus_id !== 'string' || !grant.bus_id)) return undefined
  const parent = grant.created_by
  if (typeof parent !== 'string' || !AGENT_ID_RE.test(parent) || parent === agentId) return undefined
  return parent
}

export function toFleetPresence(item: RawPresence, opts: NormalizeOpts = {}): FleetPresence {
  const raw_host = String(item?.host || '')
  const { logical_host, host_source } = normalizeHost(raw_host, item?.id, { ...opts, logicalHost: item?.logical_host, runtimeHost: item?.runtime?.host })
  const ttl = Number(item?.ttl) || 0
  const id = String(item?.id || '')
  const parent = item.launcher_parent_id || primaryAgentId(id)
  const primary_id = parent
  const features = sanitizePresenceFeatures(item?.features, item?.profile_features)
  const profileFeatures = sanitizeProfileFeatures(item?.profile_features ?? item?.features)
  const profile = sanitizeProfileSummary(item?.profile)
  const app = normalizePeerAppMetadata(item?.app)
  const executionPolicy = sanitizeWorkerExecutionPolicy(item?.execution_policy)
  const lifecycle = sanitizeWorkerLifecycle(item?.lifecycle)
  const online = ttl > 0
  return {
    id,
    raw_host,
    logical_host,
    host_source,
    ttl,
    online,
    is_pm: /-pm$/.test(id),
    is_sub_agent: primary_id !== id,
    ...(parent !== id ? { parent_agent_id: parent } : {}),
    primary_id,
    primary_present: false,
    product: item.product,
    product_version: item.product_version,
    ...(app ? { app } : {}),
    protocol_version: item.protocol_version ?? 'baseline',
    deployment_id: item.deployment_id,
    bus_id: item.bus_id,
    host_id: item.host_id,
    contract_fingerprint: item.contract_fingerprint,
    features,
    ...(profileFeatures ? { profile_features: profileFeatures } : {}),
    ...(profile ? { profile } : {}),
    runtime: item.runtime,
    ...(executionPolicy ? {
      execution_policy: executionPolicy,
      policy_eligible: executionPolicy.eligible_for_jobs,
      ...(lifecycle ? { lifecycle } : {}),
      capacity_known: !!lifecycle,
      lifecycle_missing: item.lifecycle === undefined,
      lifecycle_invalid: item.lifecycle !== undefined && !lifecycle,
      // Presence proves process liveness only. Legacy/invalid lifecycle is not
      // counted as an available slot.
      can_accept_jobs: online && executionPolicy.eligible_for_jobs && executionPolicy.admission.ready && lifecycle?.can_accept_jobs === true,
    } : {}),
    metadata_missing: item.metadata_missing,
    metadata_invalid: item.metadata_invalid,
  }
}

export function normalizePresence(items: RawPresence[], opts: NormalizeOpts = {}): FleetPresence[] {
  const normalized = (items || []).map(it => toFleetPresence(it, opts))
  const byId = new Map(normalized.map(peer => [peer.id, peer]))
  return normalized.map(peer => {
    const visited = new Set([peer.id])
    let root = peer.id
    let parent = peer.parent_agent_id
    while (parent) {
      if (visited.has(parent)) {
        return { ...peer, parent_agent_id: undefined, primary_id: peer.id, primary_present: peer.online, is_sub_agent: false }
      }
      visited.add(parent)
      root = parent
      parent = byId.get(root)?.parent_agent_id
    }
    return { ...peer, primary_id: root, primary_present: byId.get(root)?.online === true }
  })
}

export type FleetStats = {
  servers: number
  agents: number
  online_agents: number
  offline_agents: number
  pms: number
  teams: number
  unmapped: number
  messages: number
  active_agents: number
  available_workers: number
  busy_workers: number
  draining_workers: number
  terminal_workers: number
  unknown_capacity_workers: number
  active_jobs: number
  queued_jobs: number
  tasks: number | null
  open_tasks: number | null
  done_tasks: number | null
}

export type FleetServer = {
  logical_host: Exclude<LogicalHost, 'unknown'>
  label: string
  agents: number
  pms: number
  teams: number
  warned_raw_hosts?: string[]
}

export type FleetTeam = {
  primary_id: string
  logical_host: LogicalHost
  primary_present: boolean
  sub_agents: number
  agents: number
}

export type Fleet = {
  host_order: string[]
  presence: FleetPresence[]
  stats: FleetStats
  servers: FleetServer[]
  teams: FleetTeam[]
  unmapped: Array<{ id: string; raw_host: string }>
  activity: FleetActivity
  taskboard: FleetTaskboardTotals
}

export type FleetActivityMessage = {
  from?: string
  to?: string
  t?: number
}

export type FleetActivity = {
  messages: number
  active_agents: number
  agents: Array<{ id: string; messages: number; last_t: number }>
  trend: Array<{ label: string; start_t: number; messages: number }>
}

export type FleetTaskboardTotals = {
  enabled: boolean
  project_id: number
  total: number | null
  open: number | null
  done: number | null
  by_status: Record<string, number>
  error?: string
}

export type FleetExtras = {
  messages?: FleetActivityMessage[]
  taskboard?: FleetTaskboardTotals
}

export function computeFleet(rawPresence: RawPresence[], opts: NormalizeOpts = {}, extras: FleetExtras = {}): Fleet {
  const presence = normalizePresence(rawPresence, opts)
  const online = presence.filter(p => p.online)
  const offline = presence.filter(p => !p.online)
  const serverHosts = new Set(online.filter(p => p.logical_host !== 'unknown').map(p => p.logical_host))
  const subAgentsByPrimary = new Map<string, FleetPresence[]>()
  for (const p of online) {
    if (!p.is_sub_agent) continue
    const arr = subAgentsByPrimary.get(p.primary_id) ?? []
    arr.push(p)
    subAgentsByPrimary.set(p.primary_id, arr)
  }

  const teams: FleetTeam[] = [...subAgentsByPrimary.entries()].map(([primary_id, subs]) => {
    const primary = online.find(p => p.id === primary_id)
    const hostCounts = new Map<LogicalHost, number>()
    for (const p of subs) hostCounts.set(p.logical_host, (hostCounts.get(p.logical_host) ?? 0) + 1)
    if (primary) hostCounts.set(primary.logical_host, (hostCounts.get(primary.logical_host) ?? 0) + 1)
    const logical_host = [...hostCounts.entries()].sort((a, b) => b[1] - a[1] || a[0].localeCompare(b[0]))[0]?.[0] ?? 'unknown'
    return {
      primary_id,
      logical_host,
      primary_present: !!primary,
      sub_agents: subs.length,
      agents: subs.length + (primary ? 1 : 0),
    }
  }).sort((a, b) => a.primary_id.localeCompare(b.primary_id))

  const servers: FleetServer[] = (opts.knownHosts ?? KNOWN_HOSTS).map((logical_host) => {
    const agents = online.filter(p => p.logical_host === logical_host)
    const hostTeams = teams.filter(t => t.logical_host === logical_host)
    const warned = [...new Set(agents.filter(p => p.host_source === 'container-id-fallback').map(p => p.raw_host).filter(Boolean))].sort()
    return {
      logical_host,
      label: logical_host,
      agents: agents.length,
      pms: agents.filter(p => p.is_pm).length,
      teams: hostTeams.length,
      ...(warned.length ? { warned_raw_hosts: warned } : {}),
    }
  }).filter(s => s.agents > 0) as FleetServer[]

  const unmapped = online
    .filter(p => p.logical_host === 'unknown')
    .map(p => ({ id: p.id, raw_host: p.raw_host }))
    .sort((a, b) => a.id.localeCompare(b.id))
  const activity = computeFleetActivity(extras.messages ?? [])
  const taskboard = extras.taskboard ?? disabledTaskboardTotals()
  const workers = online.filter(p => !!p.execution_policy)
  const availableWorkers = workers.filter(p => p.can_accept_jobs === true).length
  const busyWorkers = workers.filter(p => (p.lifecycle?.active_count ?? 0) > 0 || (p.lifecycle?.queue_count ?? 0) > 0).length
  const drainingWorkers = workers.filter(p => p.lifecycle?.state === 'draining').length
  const terminalWorkers = workers.filter(p => p.lifecycle?.state === 'terminal' || p.lifecycle?.state === 'error').length
  const unknownCapacityWorkers = workers.filter(p => !p.lifecycle).length
  const activeJobs = workers.reduce((sum, p) => sum + (p.lifecycle?.active_count ?? 0), 0)
  const queuedJobs = workers.reduce((sum, p) => sum + (p.lifecycle?.queue_count ?? 0), 0)

  return {
    host_order: [...(opts.knownHosts ?? KNOWN_HOSTS)],
    presence,
    stats: {
      servers: serverHosts.size,
      agents: online.length,
      online_agents: online.length,
      offline_agents: offline.length,
      pms: online.filter(p => p.is_pm).length,
      teams: teams.length,
      unmapped: unmapped.length,
      messages: activity.messages,
      active_agents: activity.active_agents,
      available_workers: availableWorkers,
      busy_workers: busyWorkers,
      draining_workers: drainingWorkers,
      terminal_workers: terminalWorkers,
      unknown_capacity_workers: unknownCapacityWorkers,
      active_jobs: activeJobs,
      queued_jobs: queuedJobs,
      tasks: taskboard.total,
      open_tasks: taskboard.open,
      done_tasks: taskboard.done,
    },
    servers,
    teams,
    unmapped,
    activity,
    taskboard,
  }
}

export function computeFleetActivity(messages: FleetActivityMessage[]): FleetActivity {
  const agents = new Map<string, { id: string; messages: number; last_t: number }>()
  for (const m of messages || []) {
    for (const raw of [m.from, m.to]) {
      const id = String(raw || '').trim()
      if (!id || id === '?' || id.startsWith('topic:')) continue
      const cur = agents.get(id) ?? { id, messages: 0, last_t: 0 }
      cur.messages += 1
      cur.last_t = Math.max(cur.last_t, Number(m.t) || 0)
      agents.set(id, cur)
    }
  }
  const rows = [...agents.values()].sort((a, b) => b.messages - a.messages || b.last_t - a.last_t || a.id.localeCompare(b.id))
  return { messages: messages.length, active_agents: rows.length, agents: rows, trend: computeActivityTrend(messages) }
}

function computeActivityTrend(messages: FleetActivityMessage[]): Array<{ label: string; start_t: number; messages: number }> {
  const now = Date.now()
  const bucketMs = 60 * 60 * 1000
  const buckets = Array.from({ length: 12 }, (_, i) => {
    const start = now - (11 - i) * bucketMs
    const d = new Date(start)
    return {
      label: `${String(d.getHours()).padStart(2, '0')}:00`,
      start_t: start,
      messages: 0,
    }
  })
  const first = buckets[0]?.start_t ?? now
  for (const m of messages || []) {
    const t = Number(m.t) || 0
    if (t < first || t > now + bucketMs) continue
    const idx = Math.min(buckets.length - 1, Math.max(0, Math.floor((t - first) / bucketMs)))
    buckets[idx].messages += 1
  }
  return buckets
}

export function disabledTaskboardTotals(projectId = 13, error = 'disabled'): FleetTaskboardTotals {
  return { enabled: false, project_id: projectId, total: null, open: null, done: null, by_status: {}, error }
}
