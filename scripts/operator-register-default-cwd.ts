#!/usr/bin/env bun
// Explicit local operator action. Private host bootstrap ownership authenticates
// this path; the signed runtime snapshot supplies the exact default and revision.
import { constants } from 'node:fs'
import { open, readFile, stat } from 'node:fs/promises'
import { RedisClient } from 'bun'
import { parseDotenvEntries } from '../src/runtime/runtime_config_import.ts'
import { codexStartupRedisOptions, loadCodexStartupFromRedis } from '../codex_gateway_boot.ts'
import { operatorDeploymentContract } from '../src/runtime/operator_deployment.ts'
import { repairSignedDefaultCwd } from '../src/workers/cwd_registration_repair.ts'
import { readRuntimeConfigUrlFile } from '../src/runtime/runtime_config_connection_urls.ts'

function flag(name: string): string {
  const index = process.argv.indexOf(name), value = process.argv[index + 1]
  if (index < 0 || !value || value.startsWith('--')) throw new Error('cwd_repair_required_flag')
  return value
}
export async function main() {
  const file = await open(flag('--bootstrap-env-file'), constants.O_RDONLY | constants.O_NOFOLLOW | constants.O_NONBLOCK)
  try {
    const stat = await file.stat()
    if (!stat.isFile() || stat.uid !== process.getuid?.() || (stat.mode & 0o077) || stat.size > 1024 * 1024) throw new Error('cwd_repair_private_bootstrap_required')
    Object.assign(process.env, Object.fromEntries(parseDotenvEntries(await file.readFile('utf8'), true)))
  } finally { await file.close() }
  const agentId = flag('--agent'), revision = Number(flag('--expect-revision'))
  const expectedPid = Number(flag('--expect-pid'))
  if (!Number.isSafeInteger(expectedPid) || expectedPid < 1) throw new Error('cwd_repair_live_pid_invalid')
  const procStat = await stat(`/proc/${expectedPid}`)
  if (procStat.uid !== process.getuid?.()) throw new Error('cwd_repair_live_owner_mismatch')
  // A managed wrapper can override the public verifier reference after loading
  // the bootstrap file. Pin this read to the existing process's actual context.
  // No credential value or signing material is copied or emitted.
  const activeEnv = Object.fromEntries((await readFile(`/proc/${expectedPid}/environ`, 'utf8')).split('\0')
    .filter(item => item.startsWith('A2A_AGENT_ID=') || item.startsWith('RUNTIME_CONFIG_TRUST_FILE='))
    .map(item => { const split = item.indexOf('='); return [item.slice(0, split), item.slice(split + 1)] }))
  if (activeEnv.A2A_AGENT_ID !== agentId || !activeEnv.RUNTIME_CONFIG_TRUST_FILE) throw new Error('cwd_repair_live_identity_mismatch')
  process.env.RUNTIME_CONFIG_TRUST_FILE = activeEnv.RUNTIME_CONFIG_TRUST_FILE
  const redisUrl = process.env.REDIS_URL_FILE ? readRuntimeConfigUrlFile(process.env.REDIS_URL_FILE, 'redis') : process.env.REDIS_URL
  // The deployment contract checks the managed identity, the paired endpoints and the namespace.
  const contract = operatorDeploymentContract(process.env, redisUrl, agentId)
  const redis = new RedisClient(redisUrl!, codexStartupRedisOptions(process.env))
  try {
    const presencePrefix = contract.namespace.A2A_PRESENCE_KEY_PREFIX
    const presenceRaw = await redis.get(presencePrefix + agentId)
    const presence = presenceRaw ? JSON.parse(presenceRaw) : null
    if (!presence || presence.runtime?.pid !== expectedPid) throw new Error('cwd_repair_live_owner_mismatch')
    const receipt = await loadCodexStartupFromRedis(redis)
    if (receipt.effective_revision !== revision || !process.env.CODEX_GW_DEFAULT_CWD) throw new Error('cwd_repair_signed_revision_mismatch')
    const result = await repairSignedDefaultCwd({ redis, agentId, signedCwd: process.env.CODEX_GW_DEFAULT_CWD,
      expectedCwd: flag('--expect-cwd'), roots: (process.env.CODEX_BUILD_CWD_ROOTS ?? '').split(',').filter(Boolean),
      ttlS: Number(process.argv.includes('--ttl-sec') ? flag('--ttl-sec') : 43200), apply: process.argv.includes('--apply') })
    console.log(JSON.stringify({ ...result, source_revision: receipt.effective_revision, snapshot_sha256: receipt.snapshot_sha256 }))
  } finally { redis.close() }
}
if (import.meta.main) main().catch(() => { console.error('cwd_repair_refused'); process.exitCode = 1 })
