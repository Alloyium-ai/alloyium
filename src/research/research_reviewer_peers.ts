import { z } from 'zod'
import manifest from '../../config/research-reviewers.json'
const id = z.string().regex(/^[a-z0-9-]{1,64}$/)
export const RESEARCH_REVIEWERS = z.object({ schema: z.literal('alloyium.research-reviewers.v1'),
  pi: z.object({ peerId: id, runtime: z.literal('pi') }).strict(),
  codex: z.object({ peerId: id, runtime: z.literal('codex-app-server') }).strict(),
}).strict().refine(value => value.pi.peerId !== value.codex.peerId).parse(manifest)
export const RESEARCH_REVIEWER_PEER_ID = RESEARCH_REVIEWERS.pi.peerId
export const RESEARCH_CODEX_PEER_ID = RESEARCH_REVIEWERS.codex.peerId
const ids = new Set([RESEARCH_REVIEWER_PEER_ID, RESEARCH_CODEX_PEER_ID])
export function isResearchReviewerPeer(id: string): boolean { return ids.has(id) }
