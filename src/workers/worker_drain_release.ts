import { createHash } from 'node:crypto'
import { canonicalJson } from '../runtime/runtime_config_plane.ts'
import { sanitizeWorkerLifecycle, sanitizeWorkerDrainIntent } from './worker_lifecycle.ts'

export const OPERATOR_DRAIN_RELEASE_LUA = `
-- operator-drain-release-v1: inactive owner only; no job or terminal evidence lost.
if redis.call('EXISTS', KEYS[2]) == 1 then return 'worker_owned' end
local raw = redis.call('GET', KEYS[1])
local drainRaw = redis.call('GET', KEYS[3])
if raw ~= ARGV[1] or drainRaw ~= ARGV[2] then return 'snapshot_changed' end
local life = cjson.decode(raw)
local drain = cjson.decode(drainRaw)
if life.schema ~= 'alloyium.worker.lifecycle.v1' or life.state ~= 'draining' or life.reason ~= 'operator'
  or life.state_since ~= ARGV[3] or life.queue_count ~= 0 or life.active_count ~= 0 or life.active_job_ref
  or life.delivery_debt or (life.last_terminal and life.last_terminal.delivered ~= true) then return 'lifecycle_unsafe' end
if drain.schema ~= 'alloyium.worker.drain-intent.v1' or drain.reason ~= 'operator'
  or drain.requested_at ~= ARGV[4] or life.drain_requested_at ~= ARGV[7] then return 'drain_mismatch' end
local ttl = redis.call('PTTL', KEYS[1])
if ttl <= 0 then return 'lifecycle_expired' end
if redis.call('EXISTS', KEYS[4]) == 1 then return 'audit_conflict' end
life.state = 'starting'
life.reason = 'operator-drain-released'
life.state_since = ARGV[5]
life.updated_at = ARGV[5]
life.runtime_ready = false
life.can_accept_jobs = false
life.drain_requested_at = nil
redis.call('SET', KEYS[4], ARGV[6], 'NX')
redis.call('SET', KEYS[1], cjson.encode(life), 'PX', ttl)
redis.call('DEL', KEYS[3])
return 'released'
`

export async function releaseOperatorDrain(args: {
  redis: { get(key: string): Promise<string | null>; send(command: string, args: string[]): Promise<unknown> };
  agentId: string; requestedAt: string; stateSince: string; operatorId: string;
  lifecyclePrefix: string; presencePrefix: string; apply: boolean
}) {
  if (!/^[a-z0-9-]{1,64}$/.test(args.agentId) || !Number.isFinite(Date.parse(args.requestedAt))
    || !Number.isFinite(Date.parse(args.stateSince)) || !/^[a-z0-9._-]{1,128}$/.test(args.operatorId)) throw new Error('drain_release_bad_contract')
  if (args.lifecyclePrefix !== 'alloyium:a2a:launcher:' || args.presencePrefix !== 'alloyium:a2a:presence:') throw new Error('drain_release_namespace_required')
  const lifecycleKey = args.lifecyclePrefix + 'lifecycle:' + args.agentId
  const drainKey = args.lifecyclePrefix + 'drain:' + args.agentId
  const [raw, drainRaw, presence] = await Promise.all([args.redis.get(lifecycleKey), args.redis.get(drainKey), args.redis.get(args.presencePrefix + args.agentId)])
  if (presence) throw new Error('drain_release_worker_owned')
  if (!raw || !drainRaw) throw new Error('drain_release_snapshot_missing')
  let lifecycle: unknown; let drain: unknown
  try { lifecycle = JSON.parse(raw); drain = JSON.parse(drainRaw) } catch { throw new Error('drain_release_snapshot_invalid') }
  const life = sanitizeWorkerLifecycle(lifecycle); const intent = sanitizeWorkerDrainIntent(drain)
  if (!life || life.state !== 'draining' || life.reason !== 'operator' || life.state_since !== args.stateSince
    || life.active_count !== 0 || life.queue_count !== 0 || life.active_job_ref || life.delivery_debt
    || (life.last_terminal && life.last_terminal.delivered !== true)) throw new Error('drain_release_lifecycle_unsafe')
  const canonicalRequestedAt = new Date(args.requestedAt).toISOString()
  if (!intent || intent.reason !== 'operator' || (drain as { requested_at?: unknown }).requested_at !== args.requestedAt
    || intent.requested_at !== canonicalRequestedAt || life.drain_requested_at !== canonicalRequestedAt) throw new Error('drain_release_intent_mismatch')
  const releaseId = createHash('sha256').update(`${args.agentId}\0${args.requestedAt}\0${args.stateSince}`).digest('hex')
  const audit = { schema: 'alloyium.worker.operator-drain-release.audit.v1', agent_id: args.agentId,
    operator_id: args.operatorId, requested_at: args.requestedAt, state_since: args.stateSince,
    terminal_evidence: life.last_terminal ? 'delivered-terminal' : 'none-recorded',
    lifecycle_sha256: createHash('sha256').update(raw).digest('hex'), drain_sha256: createHash('sha256').update(drainRaw).digest('hex'), at: new Date().toISOString() }
  if (!args.apply) return { released: false, dry_run: true, agent_id: args.agentId, release_id: releaseId }
  const result = await args.redis.send('EVAL', [OPERATOR_DRAIN_RELEASE_LUA, '4', lifecycleKey,
    args.presencePrefix + args.agentId, drainKey, args.lifecyclePrefix + 'drain-release:' + releaseId,
    raw, drainRaw, args.stateSince, args.requestedAt, audit.at, canonicalJson(audit), canonicalRequestedAt])
  if (result !== 'released') throw new Error('drain_release_cas_refused')
  return { released: true, dry_run: false, agent_id: args.agentId, release_id: releaseId }
}
