import { truncateToBytes } from '../transport/output_transport.ts'
import type { PendingResearchRequest } from './quant_research_codex_policy.ts'
type Options = { list: (afterRequestId?: string) => Promise<PendingResearchRequest[]>;
  process: (request: PendingResearchRequest) => Promise<void>; onPage: (count: number) => void;
  onError: (request: PendingResearchRequest) => void }
/** An individual revoked or failed request cannot prevent later requests from making progress. */
export async function recoverResearchRequests(options: Options) {
  let afterRequestId: string | undefined
  const observed = new Set<string>()
  for (;;) {
    const requests = await options.list(afterRequestId)
    if (!Array.isArray(requests)) throw new Error('research_pending_invalid')
    for (const request of requests) observed.add(request.id)
    options.onPage(requests.length)
    for (const request of requests) {
      try { await options.process(request) } catch { options.onError(request) }
    }
    if (requests.length < 16) return observed
    afterRequestId = requests[requests.length - 1]!.id
  }
}


/** Delivery debt remains visible until the core records a correlated successful reply. */
export class ResearchDeliveryState {
  private readonly undelivered = new Set<string>()
  private last: { delivered: boolean; requestId: string } | null = null
  begin(id: string) { this.undelivered.add(id); this.last = { delivered: false, requestId: id } }
  settle(id: string) { this.undelivered.delete(id); this.last = { delivered: true, requestId: id } }
  reconcilePending(ids: ReadonlySet<string>) {
    for (const id of this.undelivered) if (!ids.has(id)) this.settle(id)
  }
  snapshot() { return this.last ? { ...this.last, delivered: this.last.delivered && this.undelivered.size === 0 } : null }
}


type ReplyOptions = { list: (afterRequestId?: string) => Promise<PendingResearchRequest[]>;
  send: (body: string) => Promise<{ ok: boolean; id?: string }>; settle: () => void;
  onDelivered: (id: string | undefined) => void }
/** Missing pending state proves a prior correlated reply, so avoid duplicate sends and settle health. */
export async function deliverResearchReply(request: PendingResearchRequest, text: string, maxBytes: number, options: ReplyOptions) {
  let afterRequestId: string | undefined
  for (;;) {
    const rows = await options.list(afterRequestId)
    if (!Array.isArray(rows)) throw new Error('research_pending_invalid')
    if (rows.some(row => row.id === request.id)) {
      const receipt = await options.send(truncateToBytes(text, maxBytes).text)
      if (receipt.ok !== true) throw new Error('research_reply_not_delivered')
      options.settle(); options.onDelivered(receipt.id); return
    }
    if (rows.length < 16) { options.settle(); return }
    afterRequestId = rows[rows.length - 1]!.id
  }
}
