import { RedisClient } from 'bun'
import { migrateAgentInbox } from '../src/transport/agent_inbox_storage.ts'
import { errorFields, parseOfflineArgs, runOfflineBatch } from '../src/transport/agent_inbox_cutover.ts'

/** Online single-id mode: the launcher lifecycle record in Redis is the proof of quiet. */
async function runOnline(args: string[]): Promise<void> {
  const [source, root, agentId] = args
  try {
    if (!source || !root || !/^[a-z0-9-]{1,64}$/.test(agentId ?? '') || !process.env.REDIS_URL || !process.env.A2A_LAUNCHER_KEY_PREFIX) throw new Error('inbox_migration_configuration_required')
    const redis = new RedisClient(process.env.REDIS_URL)
    try {
      const raw = await redis.get(`${process.env.A2A_LAUNCHER_KEY_PREFIX}lifecycle:${agentId}`)
      if (!raw) throw new Error('inbox_migration_lifecycle_unknown')
      console.log(JSON.stringify({ ok: true, ...migrateAgentInbox(source, root, agentId, JSON.parse(raw)) }))
    } finally { redis.close() }
  } catch (error) {
    console.log(JSON.stringify({ ok: false, error: error instanceof Error ? error.message : 'inbox_migration_failed' }))
    process.exitCode = 1
  }
}

/** Offline batch mode (ticket 13331): the stopped core is the proof of quiet. See docs/runbooks/agent-inbox-core-cutover.md. */
async function runOffline(args: string[]): Promise<void> {
  try {
    const { lines, exitCode } = await runOfflineBatch(parseOfflineArgs(args))
    for (const line of lines) console.log(JSON.stringify(line))
    process.exitCode = exitCode
  } catch (error) {
    console.log(JSON.stringify({ ok: false, summary: true, ...errorFields(error) }))
    process.exitCode = 2
  }
}

const args = process.argv.slice(2)
await (args.includes('--offline') ? runOffline(args) : runOnline(args))
