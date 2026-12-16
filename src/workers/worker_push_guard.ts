#!/usr/bin/env bun
// git pre-push hook body for launched workers (ticket 13446, S1-a). worker-git-hooks/pre-push runs
// this file; the launcher points core.hooksPath at that directory. git passes the remote name and URL
// as arguments and the refs on stdin. The decision is in worker_push_scope.ts.
//
// One JSON line goes to stderr. It names the agent, the decision code and the refs. It never names
// the remote URL (a URL can embed a credential), a credential path or a credential value.
import { accessSync, constants as fsConstants, statSync } from 'node:fs'
import { createResilientRedis } from '../transport/redis_client.ts'
import { runtimeConfigResolverFromRedis } from '../runtime/runtime_config_consumer.ts'
import { guardWorkerPush, readWorkerPushScope, type WorkerPushGuardResult, type WorkerPushScopeRead } from './worker_push_scope.ts'

/** True when `path` is a readable, non-empty regular file. The file content is never read. */
export function credentialFileReadable(path: string): boolean {
  try {
    accessSync(path, fsConstants.R_OK)
    const info = statSync(path)
    return info.isFile() && info.size > 0
  } catch {
    return false
  }
}

/** The one stderr line for a push decision. */
export function workerPushGuardReport(agentId: string | undefined, result: WorkerPushGuardResult): string {
  return JSON.stringify(result.allowed
    ? { event: 'worker_push_allowed', agent_id: agentId ?? null, branches: result.branches, revision: result.revision }
    : { event: 'worker_push_refused', agent_id: agentId ?? null, code: result.code, ...(result.ref ? { ref: result.ref } : {}) })
}

async function readScopeFromBus(agentId: string): Promise<WorkerPushScopeRead> {
  const redisUrl = process.env.REDIS_URL?.trim()
  if (!redisUrl) return { ok: false, code: 'push_scope_unavailable' }
  const redis = createResilientRedis(redisUrl, { label: 'worker-push-guard' })
  try {
    return await readWorkerPushScope(runtimeConfigResolverFromRedis(redis), agentId)
  } finally {
    redis.close()
  }
}

if (import.meta.main) {
  const agentId = process.env.A2A_AGENT_ID
  const result = await guardWorkerPush({
    agentId,
    remoteUrl: process.argv[3],
    stdin: await Bun.stdin.text(),
    credentialFile: process.env.FORGEJO_CLONE_TOKEN_FILE,
    credentialReadable: credentialFileReadable,
    readScope: readScopeFromBus,
  })
  console.error(workerPushGuardReport(agentId, result))
  process.exitCode = result.allowed ? 0 : 1
}
