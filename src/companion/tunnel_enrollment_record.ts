import { tunnelEnrollmentKey, tunnelEnrollmentSchema, type TunnelEnrollment } from './tunnel_policy.ts'

/** Persistent classification never depends on whether the live grant still exists. */
export async function readTunnelEnrollment(redis: { get(key: string): Promise<string | null> }, peerId: string): Promise<TunnelEnrollment | null> {
  const raw = await redis.get(tunnelEnrollmentKey(peerId))
  if (raw === null) return null
  let value: unknown
  try { value = JSON.parse(raw) } catch { throw new Error('tunnel_enrollment_invalid') }
  const parsed = tunnelEnrollmentSchema.safeParse(value)
  if (!parsed.success || parsed.data.peer_id !== peerId) throw new Error('tunnel_enrollment_invalid')
  return parsed.data
}
