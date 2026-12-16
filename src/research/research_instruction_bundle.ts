import { resolve } from 'node:path'
import { createHash } from 'node:crypto'
import { resolveAgentProfile } from '../agents/agent_profile.ts'
import { buildAgentProfileBootstrap } from '../codex/codex_agent_tools.ts'
import { isResearchReviewerPeer } from './research_reviewer_peers.ts'
import { isResultsQueryPeer } from './research_results_peer.ts'

/** The reviewed role of each research peer; no other identity receives a research bundle. */
export function researchRole(agentId: string): 'quant-research' | 'research-results' {
  if (isResearchReviewerPeer(agentId)) return 'quant-research'
  if (isResultsQueryPeer(agentId)) return 'research-results'
  throw new Error('research_profile_identity_required')
}

/** Fixed peer metadata makes the signed runtime context reproducible across hosts. */
export function researchInstructionBundle(agentId: string) {
  const role = researchRole(agentId)
  const resolved = resolveAgentProfile({ channelsDir: resolve(import.meta.dir, '../..'), agentId,
    env: { CODEX_AGENT_ROLE: role, CODEX_AGENT_PROFILE_REQUIRED: '1' } })
  if (!resolved.enabled || !resolved.profile.prompt.document?.required) throw new Error('research_profile_documents_required')
  const profile = resolved.profile
  const bootstrap = buildAgentProfileBootstrap(profile, { agentId })
  if (Buffer.byteLength(bootstrap) > 24576) throw new Error('research_profile_bootstrap_size')
  const hash = (value: string) => createHash('sha256').update(value).digest('hex')
  return { bootstrap, bootstrapSha256: hash(bootstrap), soulSha256: hash(profile.soul.markdown),
    promptSha256: profile.prompt.document!.sha256, profileRevision: profile.revision }
}
