import standingManifest from '../../config/standing-peers.dev.json'
import pmContract from '../../config/pm-access-parity.dev.json'
import { bindDirectRequester, type RuntimeConfigResolver } from '../runtime/runtime_config_plane.ts'

// The launcher's standing-agent allowlist parser. It lives in its own module so the
// runtime-config import generator can read A2A_LAUNCH_STANDING_AGENT_IDS with the launcher's
// own rules (id grammar, sub-agent rejection, the empty-means-default rule) without loading
// the launcher. a2a_launcher.ts re-exports every function from here.

export function parseStandingAgentIds(value: string | undefined): Set<string> {
  // Delegates to the checked variant so the sub-agent rule cannot be bypassed by a caller that picks the
  // unchecked name. A sub-agent must never be standing. Review note from the PR 168 pass.
  return parseStandingAgentIdsChecked(value).ids
}

/**
 * Validate the standing id list and report every dropped entry. A silent drop voids one id in
 * the allowlist, and the operator sees only a refused launch for that id much later. Review
 * finding [5], 2026-09-13.
 */
export function parseStandingAgentIdsChecked(value: string | undefined): { ids: Set<string>; rejected: string[]; subAgentRejected: string[] } {
  const ids = new Set<string>()
  const rejected: string[] = []
  const subAgentRejected: string[] = []
  for (const raw of (value ?? '').split(',')) {
    const id = raw.trim()
    if (!id) continue
    if (isSubAgentId(id)) {
      // A sub-agent is a one-off. Exempting one from reaping is the exact leak this release closes.
      subAgentRejected.push(id)
      continue
    }
    if (/^[a-z0-9][a-z0-9-]{0,63}$/.test(id)) ids.add(id)
    else rejected.push(id)
  }
  return { ids, rejected, subAgentRejected }
}
/**
 * The standing contract ids. A host whose env file was materialized before this change has no
 * A2A_LAUNCH_STANDING_AGENT_IDS, and an empty allowlist bounds the standing peers and reaps them.
 * The default keeps the contract safe during that transition. `none` states explicitly that this
 * host has no standing peer. Review finding CR-8, 2026-09-13.
 */
// A sub-agent id must NEVER be standing. The operator's rule is exact: standing peers may stay, subs
// may not. The markers below are how the fleet names a one-off worker, and an entry that matches is
// rejected from the standing set with a warning rather than honoured.
const SUB_AGENT_ID_RE = /-sub-|-sub$|^sub-/
function isSubAgentId(id: string): boolean { return SUB_AGENT_ID_RE.test(id) }

export function resolveStandingAgentIds(raw: string | undefined): { ids: Set<string>; rejected: string[]; subAgentRejected: string[]; source: 'default' | 'env' | 'none' } {
  const value = (raw ?? '').trim()
  if (value === '') {
    const parsed = parseStandingAgentIdsChecked(standingBootstrapPeers().map(peer => peer.agent_id).join(','))
    return { ids: parsed.ids, rejected: parsed.rejected, subAgentRejected: parsed.subAgentRejected, source: 'default' }
  }
  if (value.toLowerCase() === 'none') return { ids: new Set(), rejected: [], subAgentRejected: [], source: 'none' }
  const parsed = parseStandingAgentIdsChecked(value)
  return { ids: parsed.ids, rejected: parsed.rejected, subAgentRejected: parsed.subAgentRejected, source: 'env' }
}

/** Managed materialization preserves existing IDs and includes the versioned standing roster. */
export function managedStandingAgentIds(raw: string | undefined): Set<string> {
  const existing = resolveStandingAgentIds(raw)
  const required = parseStandingAgentIdsChecked(standingBootstrapPeers().map(peer => peer.agent_id).join(','))
  if (existing.rejected.length || existing.subAgentRejected.length || required.rejected.length || required.subAgentRejected.length) {
    throw new Error('managed_standing_identity_invalid')
  }
  return new Set([...existing.ids, ...required.ids])
}

export type StandingBootstrapPeer = { agent_id: string; kind: string; effort: string; role: string; label: string }

/** One manifest defines the fixed roster and defaults for the existing PM contract. */
export function standingBootstrapPeers(rawPm?: string): StandingBootstrapPeer[] {
  if (standingManifest.schema !== 'a2a.standing-peers.v1') throw new Error('standing_bootstrap_manifest_invalid')
  const defaults = standingManifest.pm_contract_defaults
  const pmPeer = (agent_id: string): StandingBootstrapPeer => ({ agent_id, kind: defaults.kind,
    effort: defaults.effort, role: defaults.role, label: defaults.label_prefix + agent_id })
  let peers: StandingBootstrapPeer[] = [...standingManifest.peers]
  if (rawPm?.trim()) {
    const custom = parseStandingAgentIdsChecked(rawPm.trim().split(/\s+/).join(','))
    if (custom.rejected.length || custom.subAgentRejected.length) throw new Error('standing_bootstrap_override_invalid')
    peers = [...peers.filter(peer => peer.kind !== defaults.kind), ...[...custom.ids].map(pmPeer)]
  }
  peers.push(...pmContract.agent_ids.filter(id => !peers.some(peer => peer.agent_id === id)).map(pmPeer))
  const result = new Map<string, StandingBootstrapPeer>()
  for (const peer of peers) {
    const checked = parseStandingAgentIdsChecked(peer.agent_id)
    if (checked.ids.size !== 1 || checked.rejected.length || checked.subAgentRejected.length
      || !/^[a-z0-9][a-z0-9-]{0,63}$/.test(peer.role) || !/^(pm|canary|orchestrator|partner)$/.test(peer.kind)
      || !/^(low|medium|high|xhigh|max|ultra)$/.test(peer.effort) || !peer.label || /[\t\r\n\0]/.test(peer.label)) {
      throw new Error('standing_bootstrap_manifest_invalid')
    }
    if (result.has(peer.agent_id)) throw new Error('standing_bootstrap_duplicate_identity')
    result.set(peer.agent_id, peer)
  }
  return [...result.values()]
}

/** Resolve the imported standing list at admission and before every reaper action.
 * Missing/invalid configuration blocks maintenance instead of revoking exemptions.
 */
export async function readRuntimeStandingAgentIds(resolver: RuntimeConfigResolver | null, consumerId: string): Promise<Set<string> | null> {
  if (!resolver) return null
  try {
    const result = await resolver.config({ requester: bindDirectRequester(consumerId), key: 'launcher.standing_agent_ids', purpose: 'authorization' })
    if (!result.found || !Array.isArray(result.value) || result.value.some(value => typeof value !== 'string' || !/^[a-z0-9][a-z0-9-]{0,63}$/.test(value))) return null
    const parsed = parseStandingAgentIdsChecked(result.value.join(','))
    if (parsed.rejected.length || parsed.subAgentRejected.length || parsed.ids.size !== result.value.length) return null
    return parsed.ids
  } catch { return null }
}

if (import.meta.main) {
  if (process.argv[2] === '--bootstrap') {
    console.log(standingBootstrapPeers(process.argv[3]).map(peer => [peer.kind, peer.agent_id, peer.effort, peer.role, peer.label].join('\t')).join('\n'))
  } else {
    console.log([...managedStandingAgentIds(process.argv[2])].join(','))
  }
}
