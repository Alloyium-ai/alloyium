// Peer roster shapes for A2A discovery.
//
// Why this module exists: a live fleet carries 80+ peers and a full peer record is
// ~3 KB. A full roster therefore costs ~240 KB (~60k tokens) per `a2a_peers` call
// and forces context compaction in every agent that lists the mesh. `a2a_peers`
// returns the compact roster below; `a2a_peer_detail` returns the full record for
// the peers the caller actually named.
//
// Pure functions only — no Redis, no NATS — so they unit-test without a bus.
import { normalizePeerAppMetadata } from './peer_protocol.ts'

/** Upper bound on peers in one `a2a_peer_detail` call. Bounds the reply at
 *  roughly PEER_DETAIL_MAX * 3 KB so a detail call cannot itself force compaction. */
export const PEER_DETAIL_MAX_IDS = 16

/** Trim a value to a bounded single-line string. Returns undefined when absent. */
export function peerText(value: unknown, max = 128): string | undefined {
  if (typeof value !== 'string') return undefined
  const trimmed = value.trim()
  if (!trimmed) return undefined
  return trimmed.length > max ? trimmed.slice(0, max) : trimmed
}

/**
 * Compact roster entry: id, name, version, encryption.
 *
 * `name`/`version` come from advertised app metadata, then the presence product
 * fields, then `unknown`. `encryption` is the recipient-side direct-encryption
 * capability (the same key `a2a_send` consults), not a wish.
 */
export function compactPeerRecord(
  id: string,
  presence: Record<string, unknown> | null,
  encryptionCapable: boolean,
): Record<string, unknown> {
  const app = normalizePeerAppMetadata(presence?.app ?? undefined)
  return {
    id,
    name: app?.name ?? peerText(presence?.product) ?? 'unknown',
    version: app?.version ?? peerText(presence?.product_version) ?? 'unknown',
    encryption: encryptionCapable === true,
  }
}

/**
 * Read one direct-encryption capability record.
 *
 * Current records are JSON `{ alg, agent, token, ts }`. A bare alg string is
 * accepted for legacy writers. Anything else is "not capable" — fail closed.
 */
export function parseDirectEncCapable(raw: string | null | undefined, alg: string): boolean {
  if (!raw) return false
  try {
    const parsed = JSON.parse(raw) as { alg?: unknown }
    return parsed?.alg === alg
  } catch {
    return raw.trim() === alg
  }
}

/**
 * Resolve `a2a_peer_detail` arguments to a de-duplicated id list.
 *
 * Accepts `agent_ids: [...]` or a single `agent_id`. Rejects (error, not a
 * partial list) when an id is malformed or the batch is empty or too large, so a
 * caller can never smuggle an unbounded read.
 */
export function resolveDetailIds(
  args: Record<string, any>,
  max: number = PEER_DETAIL_MAX_IDS,
  idRe: RegExp = /^[a-z0-9-]{1,64}$/,
): { ids: string[] } | { error: string } {
  const raw: unknown[] = Array.isArray(args.agent_ids)
    ? args.agent_ids
    : args.agent_id != null ? [args.agent_id] : []
  if (raw.length === 0) return { error: 'agent_ids_required' }
  if (raw.length > max) return { error: `too_many_agent_ids_max_${max}` }
  const ids: string[] = []
  for (const value of raw) {
    if (typeof value !== 'string' || !idRe.test(value)) return { error: 'bad_agent_id' }
    if (!ids.includes(value)) ids.push(value)
  }
  if (ids.length === 0) return { error: 'agent_ids_required' }
  return { ids }
}

/** Split a list into chunks of at most `size`. Empty input yields no chunks. */
export function chunk<T>(items: T[], size: number): T[][] {
  const out: T[][] = []
  const step = size > 0 ? size : 1
  for (let i = 0; i < items.length; i += step) out.push(items.slice(i, i + step))
  return out
}
