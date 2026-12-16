import { validPmIdentity, supportedPmNamespace } from './pm_identity.ts'
import { bindDirectRequester, isSubjectPattern, subjectPatternMatches, type RuntimeConfigResolver } from '../runtime/runtime_config_plane.ts'
import accessContract from '../../config/pm-access-parity.dev.json'
import gateSettings from '../../config/pm-merge-gate.dev.json'

export const PM_CONTRACT_SURFACE = 'pm.contract'
export const PM_GATE_SURFACE = 'pm.merge-gate'
export const PM_CONTRACT_KEY = 'pm.contract'
export const PM_GATE_KEY = 'pm.merge-gate'
export type PmContract = typeof accessContract
export const legacyMergeContract = { ...gateSettings, repository_owners: [...accessContract.repo_owners, ...Object.keys(accessContract.owner_aliases)] }
export type MergeContract = typeof legacyMergeContract

export function exactPmIdentity(id: string, contract: PmContract): boolean {
  return /^[a-z0-9][a-z0-9-]{0,63}$/.test(id) && validPmIdentity(id, contract.subject_pattern)
    && (contract.agent_ids.includes(id) || (isSubjectPattern(contract.subject_pattern) && subjectPatternMatches(id, contract.subject_pattern)))
}

/** The caller supplies its authenticated process identity, never a request body identity. */
export async function runtimePmContracts(resolver: RuntimeConfigResolver | null, requesterId: string,
  legacy: { access: PmContract; merge: MergeContract } = { access: accessContract, merge: legacyMergeContract }) {
  if (!resolver) return legacy
  const pinned = await resolver.pin()
  const requester = bindDirectRequester(requesterId)
  const access = await pinned.config({ requester, key: PM_CONTRACT_KEY, surface: PM_CONTRACT_SURFACE,
    legacy: () => ({ found: true, value: legacy.access }) })
  const merge = await pinned.config({ requester, key: PM_GATE_KEY, surface: PM_GATE_SURFACE,
    legacy: () => ({ found: true, value: legacy.merge }) })
  const a = access.value as PmContract, m = merge.value as MergeContract
  if (!access.found || !a || !Array.isArray(a.agent_ids) || a.agent_ids.some(id => typeof id !== 'string' || !/^[a-z0-9][a-z0-9-]{0,63}$/.test(id))
    || !supportedPmNamespace(a.subject_pattern) || !isSubjectPattern(a.subject_pattern) || !a.queue_ssh || typeof a.queue_ssh.container_directory !== 'string'
    || !a.queue_ssh.container_directory.startsWith('/') || /[:\n\r]/.test(a.queue_ssh.container_directory)
    || a.queue_ssh.container_directory.split('/').includes('..')) throw new Error('pm_contract_unavailable')
  if (!merge.found || !m || !Array.isArray(m.repository_owners) || !Array.isArray(m.base_prefixes) || !m.repository_owners.length
    || m.repository_owners.some(v => typeof v !== 'string' || !/^[A-Za-z0-9_.-]+$/.test(v))
    || !m.base_prefixes.length || m.base_prefixes.some(v => typeof v !== 'string' || !v.trim())
    || typeof m.merge_actor !== 'string' || !m.merge_actor || !m.reviewer_logins
    || !['code', 'security'].every(role => Array.isArray(m.reviewer_logins[role]) && m.reviewer_logins[role].every(v => typeof v === 'string'))
    || !Array.isArray(m.required_contexts) || !m.required_contexts.length || m.required_contexts.some(v => typeof v !== 'string' || !v.trim()) || !Number.isSafeInteger(m.review_page_size) || m.review_page_size < 1
    || !Number.isSafeInteger(m.max_review_pages) || m.max_review_pages < 1) throw new Error('pm_merge_contract_unavailable')
  return { access: a, merge: m }
}
