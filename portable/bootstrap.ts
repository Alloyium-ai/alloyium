import { RedisClient } from 'bun'
import { randomBytes, createHash, createPrivateKey, createPublicKey } from 'node:crypto'
import { chownSync, chmodSync, existsSync, lstatSync, mkdirSync, readFileSync, readdirSync, writeFileSync } from 'node:fs'
import { dirname, join } from 'node:path'
import { generateEd25519Keypair, registerPubkey, verifyRoundTrip } from '../onboard.ts'
import { runtimePaths } from '../runtime_paths.ts'

/** Run only in the setup container. Peer containers get separate read-only mounts. */
export async function bootstrap(redis: RedisClient, env = process.env) {
  const paths = runtimePaths(env)
  const token = env.BRAIN_API_TOKEN_FILE || join(paths.config, 'brain.token')
  const stamp = join(paths.identities, 'installed')
  const id = 'a2a-portal'
  const seed = join(paths.identities, id + '.seed')
  const pub = join(paths.identities, id + '.pub')
  const uid = process.getuid?.() === 0 ? 1000 : undefined
  function secure(file: string, mode: number, owner = uid) {
    if (uid !== undefined && owner !== undefined) chownSync(file, owner, uid)
    chmodSync(file, mode)
  }
  for (const dir of [paths.identities, dirname(token), paths.run, paths.workspace, paths.state, dirname(paths.portal)]) {
    mkdirSync(dir, { recursive: true, mode: 0o700 })
    if (!lstatSync(dir).isDirectory()) throw new Error('Expected a private state directory')
    secure(dir, dir === dirname(token) ? 0o750 : 0o700, dir === dirname(token) ? 10001 : uid)
  }
  const files = [token, seed, pub, stamp]
  const fresh = !files.some(file => existsSync(file))
  if (fresh) {
    if ([paths.identities, dirname(token), paths.state, dirname(paths.portal)].some(d => readdirSync(d).length))
      throw new Error('Existing deployment without credentials. Restore volumes together.')
    const keys = await generateEd25519Keypair()
    function save(file: string, value: string) {
      writeFileSync(file, value + '\n', { mode: 0o600, flag: 'wx' })
    }
    save(seed, keys.seedB64)
    save(pub, keys.pubB64)
    const bearer = randomBytes(32).toString('hex')
    save(token, bearer)
    save(stamp, digest(keys.pubB64, bearer))
  }
  if (files.some(file => !existsSync(file) || !lstatSync(file).isFile()))
    throw new Error('Incomplete installation. Restore volumes together.')
  const read = (file: string) => readFileSync(file, 'utf8').trim()
  const bearer = read(token)
  const secret = read(seed)
  const publicKey = read(pub)
  if (!/^[a-f0-9]{64}$/.test(bearer) || !/^[a-zA-Z0-9+/]{43}=$/.test(secret)
      || digest(publicKey, bearer) !== read(stamp))
    throw new Error('Credential integrity check failed')
  const privateKey = createPrivateKey({ key: Buffer.concat([
    Buffer.from('302e020100300506032b657004220420', 'hex'), Buffer.from(secret, 'base64')
  ]), type: 'pkcs8', format: 'der' })
  const derived = createPublicKey(privateKey).export({ format: 'der', type: 'spki' }).subarray(-32)
  if (derived.toString('base64') !== publicKey) throw new Error('Portal identity mismatch')
  secure(token, 0o440, 10001)
  for (const path of [seed, pub, stamp]) secure(path, 0o400)
  await registerPubkey(redis, id, publicKey)
  if (!await verifyRoundTrip(redis, id, secret)) throw new Error('Portal signature check failed')
  console.log(fresh ? 'Portal identity and Brain credential initialized' : 'Existing credentials verified')
}

function digest(pub: string, token: string) {
  return createHash('sha256').update(pub + ':' + token).digest('hex')
}

if (import.meta.main) {
  const redis = new RedisClient(process.env.REDIS_URL!)
  try { await bootstrap(redis) } finally { redis.close() }
}
