import type { BlobRedis } from '../../src/transport/output_transport.ts'

/** Bound store operations, including posting leases, without exposing connection errors. */
export function boundedStore(redis: BlobRedis, timeoutMs = 5000): BlobRedis {
  async function bounded<T>(operation: () => Promise<T>): Promise<T> {
    let timer: ReturnType<typeof setTimeout> | undefined
    try {
      return await Promise.race([Promise.resolve().then(operation), new Promise<never>((_, reject) => {
        timer = setTimeout(() => reject(new Error('review store timeout')), timeoutMs)
      })])
    } catch { throw new Error('review store unavailable') }
    finally { if (timer) clearTimeout(timer) }
  }
  return { get: key => bounded(() => redis.get(key)), send: (command, args) => bounded(() => redis.send(command, args)) }
}
