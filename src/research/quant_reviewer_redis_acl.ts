import { RedisClient } from 'bun'
import { createHash, randomUUID } from 'node:crypto'
import { constants } from 'node:fs'
import { lstat, open, rename, unlink } from 'node:fs/promises'
import { dirname, join } from 'node:path'
import { z } from 'zod'
import { readTunnelSecretFile } from '../companion/tunnel_secret_file.ts'

const key = 'alloyium:pi-a2a:config:quant-research-agent'
const common = ['reset', 'on', '~' + key, '~' + key + ':audit']
export const REVIEWER_REDIS_PRINCIPALS = [
  { username: 'quant-reviewer-bridge-reader', vaultPath: 'alloyium-dev/quant-research-agent/bridge-reader',
    destination: '/runtime-secrets/config-redis', rules: [...common, '&' + key + ':changed', '+auth', '+select', '+ping', '+eval', '+get', '+xrevrange', '+subscribe', '+unsubscribe'] },
  { username: 'quant-reviewer-bridge-writer', vaultPath: 'alloyium-dev/quant-research-agent/bridge-writer',
    destination: '/publisher-secrets/bridge-writer', rules: [...common, '~' + key + ':changed', '&' + key + ':changed', '+auth', '+select', '+ping', '+eval', '+get', '+xrevrange', '+xadd', '+set', '+del', '+publish'] },
] as const
const principal = z.object({ username: z.string(), vaultPath: z.string(), vaultField: z.literal('password'), destination: z.string(), rules: z.array(z.string()) }).strict()
export const reviewerRedisAclSchema = z.object({ schema: z.literal('alloyium.quant-reviewer.redis-acl-bootstrap.v1'),
  environment: z.literal('dev'), peerId: z.literal('quant-research-agent'), redis_url: z.string(), existingAuthority: z.literal('dev-default-noauth'),
  vault: z.object({ url: z.url(), token_file: z.literal('/run/secrets/redis-acl-materializer'), timeoutMs: z.number().int().min(100).max(5000), maxBytes: z.number().int().min(64).max(4096) }).strict(),
  connectionTimeoutMs: z.number().int().min(100).max(5000), maxAttempts: z.number().int().min(1).max(6), retryMs: z.number().int().min(100).max(1000),
  principals: z.array(principal).length(2), verification: z.object({ readerRejectsSet: z.literal(true), readerRejectsUnrelatedGet: z.literal(true), writerRejectsUnrelatedGet: z.literal(true), otherUsersUnchanged: z.literal(true) }).strict(),
  status: z.string().max(256).optional(),
}).strict().superRefine((value, context) => {
  try {
    const redis = new URL(value.redis_url), vault = new URL(value.vault.url)
    if (!['redis:', 'rediss:'].includes(redis.protocol) || redis.username || redis.password || redis.search || redis.hash
      || vault.protocol !== 'https:' || vault.username || vault.password || vault.search || vault.hash || vault.pathname !== '/') throw new Error()
    for (const [index, expected] of REVIEWER_REDIS_PRINCIPALS.entries()) {
      const actual = value.principals[index]!
      if (actual.username !== expected.username || actual.vaultPath !== expected.vaultPath || actual.destination !== expected.destination
        || JSON.stringify(actual.rules) !== JSON.stringify(expected.rules)) throw new Error()
    }
  } catch { context.addIssue({ code: 'custom', message: 'reviewer_acl_scope_invalid' }) }
})
type Config = z.infer<typeof reviewerRedisAclSchema>
type Client = { send(command: string, args: string[]): Promise<unknown>; close(): void }

async function privateCredential(path: string, value: unknown): Promise<void> {
  const directory = dirname(path), stat = await lstat(directory)
  if (!stat.isDirectory() || stat.isSymbolicLink() || stat.uid !== process.getuid?.() || (stat.mode & 0o022)) throw new Error('reviewer_acl_directory')
  const temporary = join(directory, '.credential-' + randomUUID())
  const file = await open(temporary, constants.O_WRONLY | constants.O_CREAT | constants.O_EXCL | constants.O_NOFOLLOW, 0o600)
  try { await file.writeFile(JSON.stringify(value)); await file.sync() }
  finally { await file.close() }
  try { await rename(temporary, path); const parent = await open(directory, constants.O_RDONLY); try { await parent.sync() } finally { await parent.close() } }
  finally { await unlink(temporary).catch(() => {}) }
}

async function password(config: Config, item: Config['principals'][number], token: string): Promise<string> {
  const path = item.vaultPath.split('/').map(encodeURIComponent).join('/')
  const response = await fetch(`${new URL(config.vault.url).origin}/v1/secrets/${path}/field/password`, {
    headers: { Authorization: `Bearer ${token}` }, redirect: 'error', signal: AbortSignal.timeout(config.vault.timeoutMs) })
  if (!response.ok || !response.body) throw new Error('reviewer_acl_vault_denied')
  const reader = response.body.getReader(), chunks: Uint8Array[] = []
  let size = 0
  try {
    for (;;) { const part = await reader.read(); if (part.done) break
      size += part.value.length; if (size > config.vault.maxBytes) throw new Error('reviewer_acl_vault_size'); chunks.push(part.value) }
  } finally { await reader.cancel().catch(() => {}); reader.releaseLock() }
  const value = Buffer.concat(chunks).toString('utf8').trim()
  if (value.length < 32 || /[\s\0]/.test(value)) throw new Error('reviewer_acl_password')
  return value
}

/** Restore only these two protocol principals. Other users remain byte-identical. */
export async function restoreReviewerRedisAcl(config: Config, secrets: string[], client: Client,
  create: () => Client, materialize: typeof privateCredential = privateCredential): Promise<void> {
  config = reviewerRedisAclSchema.parse(config)
  if (secrets.length !== 2 || secrets.some(value => typeof value !== 'string' || value.length < 32 || /[\s\0]/.test(value))) throw new Error('reviewer_acl_password')
  const names = new Set(REVIEWER_REDIS_PRINCIPALS.map(value => value.username))
  const others = async () => (await client.send('ACL', ['LIST']) as string[]).filter(row => !names.has(row.split(' ')[1] as any)).sort()
  const before = await others()
  for (const [index, item] of config.principals.entries()) {
    const secret = secrets[index]!
    await client.send('ACL', ['SETUSER', item.username, ...item.rules, '#' + createHash('sha256').update(secret).digest('hex')])
    const scoped = create()
    try {
      await scoped.send('AUTH', [item.username, secret])
      await scoped.send('PING', [])
      await scoped.send('GET', [key])
      const denied = async (command: string, args: string[]) => {
        try { await scoped.send(command, args) } catch (error) {
          if (/NOPERM/.test(String(error))) return
          throw new Error('reviewer_acl_probe_transport')
        }
        throw new Error('reviewer_acl_scope_broadened')
      }
      await denied('GET', ['alloyium:unrelated:reviewer-acl-probe'])
      if (index === 0) await denied('SET', [key, 'denied-probe'])
    } finally { scoped.close() }
    await materialize(item.destination, { username: item.username, password: secret })
  }
  if (JSON.stringify(await others()) !== JSON.stringify(before)) throw new Error('reviewer_acl_other_users_changed')
}

/** Run a bounded configuration transaction inside a reviewed Docker image. */
export async function runReviewerRedisAcl(path: string): Promise<void> {
  const config = reviewerRedisAclSchema.parse(JSON.parse(await readTunnelSecretFile(path, 16384)))
  const token = await readTunnelSecretFile(config.vault.token_file, 4096)
  const secrets = await Promise.all(config.principals.map(item => password(config, item, token)))
  const create = () => {
    const redis = new RedisClient(config.redis_url, { connectionTimeout: config.connectionTimeoutMs })
    return { send: async (command: string, args: string[]) => {
      let timer: ReturnType<typeof setTimeout> | undefined
      try { return await Promise.race([redis.send(command, args), new Promise<never>((_, reject) => {
        timer = setTimeout(() => { redis.close(); reject(new Error('reviewer_acl_redis_deadline')) }, config.connectionTimeoutMs)
      })]) } finally { if (timer) clearTimeout(timer) }
    }, close: () => redis.close() }
  }
  for (let attempt = 0; attempt < config.maxAttempts; attempt++) {
    const client = create()
    try { await restoreReviewerRedisAcl(config, secrets, client, create); return }
    catch { if (attempt + 1 === config.maxAttempts) throw new Error('reviewer_acl_restore_failed') }
    finally { client.close() }
    await Bun.sleep(config.retryMs)
  }
}
