import { bindDirectRequester, type RuntimeConfigResolver } from '../runtime/runtime_config_plane.ts'

export type ReviewerCapacity = {id: string; live: boolean; authorized: boolean; ready: boolean; role: string; active: number; queued: number}
/** Only a fresh signed configuration can select a reviewer. */
export async function readReviewPeers(resolver: Pick<RuntimeConfigResolver, 'config'>, agentId: string, projectId: number, role: string): Promise<string[]> {
  const result = await resolver.config({requester: bindDirectRequester(agentId), key: 'review.peers', target: `project:${projectId}:role:${role}`})
  if (result.found !== true || result.stale !== false || result.fallback !== false || result.migration_mode !== 'store' || result.wildcard_match !== false
    || !Array.isArray(result.value) || result.value.some(id => typeof id !== 'string' || !/^[a-z0-9-]{1,64}$/.test(id))) throw Error('review_pool_unavailable')
  return [...new Set(result.value)]
}
export function leastBusyReviewer(pool: string[], peers: ReviewerCapacity[], role: string): string | null {
  return peers.filter(p => pool.includes(p.id) && p.live && p.ready && p.authorized === true && p.role === role
    && Number.isSafeInteger(p.active) && p.active >= 0 && Number.isSafeInteger(p.queued) && p.queued >= 0)
    .sort((a,b) => (a.active + a.queued) - (b.active + b.queued) || pool.indexOf(a.id) - pool.indexOf(b.id))[0]?.id ?? null
}
