import { afterAll, beforeAll, expect, spyOn } from 'bun:test'
import type { RedisClient } from 'bun'
import * as redisClients from '../../src/transport/redis_client.ts'

/** Own every resilient client created by this file, including private module clients. */
export function trackRedisClients() {
  const clients = new Set<RedisClient>()
  const scopes = new Set<RedisClient[]>()
  let factory: { mockRestore(): void } | undefined
  beforeAll(() => {
    const create = redisClients.createResilientRedis
    factory = spyOn(redisClients, 'createResilientRedis').mockImplementation((url, options) => {
      const client = create(url, options)
      clients.add(client)
      for (const scope of scopes) scope.push(client)
      return client
    })
  })
  return {
    // Register last: file-owned teardown can still use Redis before this hook runs.
    closeAfterAll() {
      afterAll(() => {
        try {
          for (const client of clients) client.close()
          for (const client of clients) expect(redisClients.redisHealth(client)?.state).toBe('closed')
        } finally {
          factory?.mockRestore()
          clients.clear()
        }
      })
    },
    async withClients<T>(run: (clients: RedisClient[]) => T | Promise<T>): Promise<T> {
      const owned: RedisClient[] = []
      scopes.add(owned)
      try { return await run(owned) }
      finally {
        scopes.delete(owned)
        for (const client of owned) client.close()
      }
    },
  }
}
