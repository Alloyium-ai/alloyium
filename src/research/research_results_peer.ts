import { z } from 'zod'
import manifest from '../../config/research-results-peers.json'
import { isResearchReviewerPeer } from './research_reviewer_peers.ts'
import { RESULTS_TOOLS } from './research_results_tools.ts'
import type { ToolsConfiguration } from './research_results_runtime_config.ts'

const id = z.string().regex(/^[a-z0-9-]{1,64}$/)
// A results peer is a reviewed identity: its tool boundary does not depend on configuration availability.
const peersSchema = z.object({ schema: z.literal('alloyium.research-results-peers.v1'),
  peers: z.array(z.object({ peerId: id, runtime: z.literal('pi'), role: z.literal('research-results') }).strict()).min(1).max(16),
}).strict().refine(value => value.peers.every(peer => !isResearchReviewerPeer(peer.peerId)), 'results_peer_overlaps_quant_peer')
/** Parse a results-peer manifest; a peer that is also a quant research peer is refused. */
export function parseResultsPeers(value: unknown) { return peersSchema.parse(value) }
export const RESULTS_PEERS = parseResultsPeers(manifest)
const ids = new Set(RESULTS_PEERS.peers.map(peer => peer.peerId))
export function isResultsQueryPeer(agentId: string): boolean { return ids.has(agentId) }

/** A results peer sees only the conversation tools and the four read-only results tools. */
export const RESULTS_CONVERSATION_TOOLS = new Set<string>(['a2a_send', 'a2a_peers', 'a2a-inbox-messages', ...Object.values(RESULTS_TOOLS)])

type Attrs = Record<string, unknown>

/**
 * A results peer may send only a reply to a direct request it received from a configured requester.
 * The model cannot open a conversation or message another agent first. A failed reply can be sent again.
 */
export class ResultsReplyGuard {
  private readonly pending = new Map<string, string>()
  constructor(private readonly readConfig: () => Promise<ToolsConfiguration | null>) {}

  async observe(attrs: Attrs): Promise<void> {
    const config = await this.readConfig().catch(() => null)
    if (!config || attrs.feed !== 'a2a' || attrs.kind !== 'direct' || attrs.type !== 'request'
      || typeof attrs.id !== 'string' || typeof attrs.from !== 'string' || !config.requesters.includes(attrs.from)) return
    this.pending.delete(attrs.id)
    this.pending.set(attrs.id, attrs.from)
    while (this.pending.size > config.maxPendingRequests) this.pending.delete(this.pending.keys().next().value!)
  }

  async authorizeSend(args: Attrs): Promise<boolean> {
    const config = await this.readConfig().catch(() => null)
    if (!config || args.type !== 'reply' || typeof args.corr !== 'string' || typeof args.to !== 'string') return false
    return this.pending.get(args.corr) === args.to && config.requesters.includes(args.to)
  }
}
