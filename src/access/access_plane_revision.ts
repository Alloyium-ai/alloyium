import { supportedPmNamespace } from '../agents/pm_identity.ts'
import pmContract from '../../config/pm-access-parity.dev.json'
import { PM_CONTRACT_KEY, PM_GATE_KEY, PM_CONTRACT_SURFACE, PM_GATE_SURFACE, legacyMergeContract } from '../agents/pm_runtime_config.ts'
// Build a reviewed candidate from the current active snapshot. This function never publishes it.
import { REGISTERED_RUNTIME_CONFIG_SURFACES, isSubjectPattern, type RuntimeConfigSnapshot } from '../runtime/runtime_config_plane.ts'
import { codexStartupPatternKey, CODEX_STARTUP_SETTINGS, codexStartupKey } from '../codex/codex_startup_config.ts'
import { LAUNCHER_POLICY_KEY, ROLE_SCOPES_KEY, ROLE_SCOPES_SURFACE, STANDING_KEY, STANDING_SURFACE } from './access_policy_config.ts'
import type { AccessPolicy } from './access_token_issuer.ts'

export function accessPlaneCandidate(active: RuntimeConfigSnapshot, policy: AccessPolicy,
  input: { subject_pattern: string; role: string; source_agent: string; stage: 'shadow' | 'store'; actor_id: string; recorded_at: string }) {
  if (!supportedPmNamespace(input.subject_pattern) || !isSubjectPattern(input.subject_pattern) || !Object.hasOwn(policy.roles ?? {}, input.role)
    || !/^[a-z0-9-]{1,64}$/.test(input.source_agent)) throw new Error('access_plane_input_invalid')
  const next = structuredClone(active)
  const provenance = { actor_id: input.actor_id, recorded_at: input.recorded_at,
    reason: 'Task 13328 reviewed access plane migration.' }
  for (const surface of Object.keys(REGISTERED_RUNTIME_CONFIG_SURFACES)) {
    // Preserve existing modes. The role migration must pass shadow before store.
    if (!next.migration.surfaces[surface]) next.migration.surfaces[surface] = 'legacy'
  }
  for (const surface of ['access-policy.agent-roles', ROLE_SCOPES_SURFACE, STANDING_SURFACE, PM_CONTRACT_SURFACE, PM_GATE_SURFACE]) next.migration.surfaces[surface] = input.stage
  const upsert = (entry: RuntimeConfigSnapshot['config'][number]) => {
    next.config = next.config.filter(row => row.entry_id !== entry.entry_id && !(entry.key === ROLE_SCOPES_KEY && row.key === ROLE_SCOPES_KEY))
    next.config.push(entry)
  }
  upsert({ entry_id: 'access-plane-role-scopes', key: ROLE_SCOPES_KEY, value: policy.roles, provenance })
  upsert({ entry_id: 'access-plane-launcher', key: LAUNCHER_POLICY_KEY, value: policy.launcher ?? {}, provenance })
  upsert({ entry_id: 'access-plane-pm-contract', key: PM_CONTRACT_KEY, value: pmContract, provenance })
  upsert({ entry_id: 'access-plane-pm-merge', key: PM_GATE_KEY, value: legacyMergeContract, provenance })
  const standing = next.config.filter(row => row.key === STANDING_KEY)
  if (standing.length !== 1 || !Array.isArray(standing[0]!.value)) throw new Error('access_plane_standing_source_required')
  standing[0]!.value = [...new Set([...standing[0]!.value, input.subject_pattern])]
  for (const [surface, capability] of Object.entries(REGISTERED_RUNTIME_CONFIG_SURFACES)) {
    if (!['codex-gateway.write', 'codex-gateway.launch-request', 'a2a-core.launch-tool', 'launcher.create', 'access-policy.agent-roles'].includes(surface)) continue
    const rule_id = `access-plane-${surface.replaceAll('.', '-')}`
    next.acl_rules = next.acl_rules.filter(row => row.rule_id !== rule_id)
    next.acl_rules.push({ rule_id, subject_pattern: input.subject_pattern, target_pattern: surface === 'access-policy.agent-roles' ? input.role : 'agent:*',
      capability_pattern: capability, effect: 'allow', provenance })
  }
  for (const key of Object.keys(CODEX_STARTUP_SETTINGS)) {
    const sources = active.config.filter(row => row.key === codexStartupKey(input.source_agent, key)
      && row.subject_pattern === input.source_agent && row.target_pattern === `agent:${input.source_agent}`)
    if (!sources.length) continue
    if (sources.length !== 1) throw new Error('access_plane_startup_source_ambiguous')
    const source = sources[0]!
    if (key === 'CODEX_GW_SECURITY_REVIEW_POLICY_REF') throw new Error('access_plane_review_policy_requires_exact_identity')
    upsert({ ...source, entry_id: `access-plane-startup-${key.toLowerCase().replaceAll('_', '-')}`,
      key: codexStartupPatternKey(key), subject_pattern: input.subject_pattern, target_pattern: `agent:${input.subject_pattern}`, provenance })
  }
  return structuredClone(next)
}
