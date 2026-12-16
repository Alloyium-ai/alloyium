#!/usr/bin/env bun
// Local same-owner private bootstrap authenticates the operator action. Never
// borrows another agent's signing identity and never starts or stops a worker.
import { constants } from 'node:fs'
import { open } from 'node:fs/promises'
import { RedisClient } from 'bun'
import { parseDotenvEntries } from '../src/runtime/runtime_config_import.ts'
import { releaseOperatorDrain } from '../src/workers/worker_drain_release.ts'
import { readRuntimeConfigUrlFile } from '../src/runtime/runtime_config_connection_urls.ts'
import { codexStartupRedisOptions } from '../codex_gateway_boot.ts'
import { operatorDeploymentContract } from '../src/runtime/operator_deployment.ts'
function flag(name: string): string { const i = process.argv.indexOf(name), value = process.argv[i + 1]; if (i < 0 || !value || value.startsWith('--')) throw new Error('drain_release_required_flag'); return value }
export async function main() {
  const file = await open(flag('--bootstrap-env-file'), constants.O_RDONLY | constants.O_NOFOLLOW | constants.O_NONBLOCK)
  let env: Record<string, string>
  try { const stat = await file.stat(); if (!stat.isFile() || stat.uid !== process.getuid?.() || (stat.mode & 0o077) || stat.size > 1024 * 1024) throw new Error('drain_release_private_bootstrap_required'); env = Object.fromEntries(parseDotenvEntries(await file.readFile('utf8'), true)) } finally { await file.close() }
  const agentId = flag('--agent')
  const url = env.REDIS_URL_FILE ? readRuntimeConfigUrlFile(env.REDIS_URL_FILE, 'redis') : env.REDIS_URL
  // The deployment contract checks the managed identity, the paired endpoints and the namespace.
  let contract: ReturnType<typeof operatorDeploymentContract>
  try { contract = operatorDeploymentContract(env, url, agentId) } catch { throw new Error('drain_release_managed_contract_required') }
  const redis = new RedisClient(url!, codexStartupRedisOptions(env))
  try { console.log(JSON.stringify(await releaseOperatorDrain({ redis, agentId, requestedAt: flag('--expect-requested-at'),
    stateSince: flag('--expect-state-since'), operatorId: `local-uid-${process.getuid?.()}`,
    lifecyclePrefix: contract.namespace.A2A_LAUNCHER_KEY_PREFIX, presencePrefix: contract.namespace.A2A_PRESENCE_KEY_PREFIX, apply: process.argv.includes('--apply') }))) }
  finally { redis.close() }
}
if (import.meta.main) main().catch(error => { const message = error instanceof Error ? error.message : ''; console.error(/^drain_release_[a-z_]+$/.test(message) ? message : 'drain_release_refused'); process.exitCode = 1 })
