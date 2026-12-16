// Run only against the disposable local demo services, from the release root.
import assert from 'node:assert/strict'
import { mkdtemp, mkdir, rm, writeFile } from 'node:fs/promises'
import { join, resolve } from 'node:path'
import { RedisClient } from 'bun'
import { A2ACore } from '../../../a2a_core.ts'
import { startUdsAcceptor } from '../../../src/transport/uds_acceptor.ts'
import { onboard } from '../../../onboard.ts'
import { connect } from 'nats'

assert.equal(process.env.PI_DISPOSABLE_DEMO, '1')
const redisUrl = 'redis://127.0.0.1:16379'
const natsUrl = 'nats://127.0.0.1:14222'
assert.equal(process.env.REDIS_URL, redisUrl)
assert.equal(process.env.NATS_URL, natsUrl)
const tmp = await mkdtemp('/tmp/alloyium-pi-')
const socketDir = join(tmp, 'sock')
const socketPath = join(socketDir, 'core.sock')
const tag = String(Date.now())
const id = 'pi-test-' + tag
const stream = 'ALLOYIUM_PI_' + tag
const prefix = 'alloyium.a2a.pi' + tag + '.'
const redis = new RedisClient(redisUrl)
const core = new A2ACore({devNoAuth: true, natsUrl, redisUrl, prefix, stream,
  sessionDefaults: {devNoAuth: true}})
let acceptor: Awaited<ReturnType<typeof startUdsAcceptor>> | undefined
try {
  const identity = await onboard({id, dir: tmp, redis, transport: 'none'})
  assert.equal(identity.verified, true)
  await core.start()
  await mkdir(socketDir, {mode: 0o700})
  acceptor = await startUdsAcceptor({core, redis, socketDir, socketPath})
  const envFile = join(tmp, 'session.shim.env')
  await writeFile(envFile, [
    'A2A_AGENT_ID=' + id,
    'A2A_SIGNING_KEY=' + identity.files.seedPath,
    'A2A_CORE_SOCK=' + socketPath,
    'A2A_INBOX_DB=' + join(tmp, 'inbox.sqlite3'), '',
  ].join('\n'), {mode: 0o600})
  const env = {HOME: tmp, PATH: process.env.PATH!, A2A_PI_ENABLE: '1',
    A2A_PI_SHIM_ENV: envFile, A2A_SHIM_BIN: resolve('a2a-shim/target/debug/a2a-shim')}
  async function run(cmd: string[]) {
    const child = Bun.spawn(cmd, {env, stdout: 'inherit', stderr: 'inherit'})
    const timer = setTimeout(() => child.kill(), 35000)
    try { return await child.exited } finally { clearTimeout(timer) }
  }
  assert.equal(await run(['./bin/alloyium-pi', 'mismatched', '--version']), 1)
  assert.equal(await run(['./bin/alloyium-pi', id + ':coder', '--version']), 0)
  assert.equal(await run([Bun.which('node')!, join(import.meta.dir, 'client.mjs'), id]), 0)
} finally {
  await acceptor?.close()
  await core.stop()
  await rm(tmp, {recursive: true, force: true})
  for (const key of ['pubkey:', 'presence:', 'org:core-epoch:']) {
    await redis.del('alloyium:a2a:' + key + id)
  }
  redis.close()
  const nc = await connect({servers: natsUrl})
  try { await (await nc.jetstreamManager()).streams.delete(stream) } finally { await nc.drain() }
}
