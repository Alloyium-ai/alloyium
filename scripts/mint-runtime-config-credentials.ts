#!/usr/bin/env bun
// Mint the credentials the runtime configuration plane needs before its first use.
//
// Nothing else in the tree can produce these: config/runtime-config-trust.json.example
// ships with empty projection_writers/admin_issuers, config/runtime-config-signing-key.example
// is a comment, and materialize-dev-host-config.sh installs the empty example verbatim.
// Without this tool the runbook's first instruction (`bun run runtime-config migrate`)
// cannot be carried out from shipped artifacts.
//
//   bun scripts/mint-runtime-config-credentials.ts init \
//     --deployment dev --subject runtime-admin --out-dir /etc/alloyium/runtime-config
//
//   bun scripts/mint-runtime-config-credentials.ts credential \
//     --admin-key <seed-file> --key-id admin-issuer-1 \
//     --deployment dev --subject runtime-admin --out credential.json
//
// `init` writes trust.json, projection-signing.seed, admin-issuer.seed and
// admin-credential.json. `credential` re-mints only a credential from an existing
// issuer seed, which is what you want for renewal: the trust document is unchanged,
// so consumers do not need to be updated.
import { chmod, mkdir, writeFile } from 'node:fs/promises'
import { readFileSync } from 'node:fs'
import { join } from 'node:path'
import { holdEventLoopWhile } from '../src/runtime/event_loop_hold.ts'
import { canonicalJson } from '../src/runtime/runtime_config_plane.ts'
import { RUNTIME_CONFIG_ADMIN_CREDENTIAL_SCHEMA, type RuntimeConfigAdminClaims } from '../src/runtime/runtime_config_admin_auth.ts'
import { RUNTIME_CONFIG_TRUST_SCHEMA, runtimeConfigCryptoHoldTimeoutMs } from '../src/runtime/runtime_config_trust.ts'

const ID_RE = /^[A-Za-z0-9][A-Za-z0-9._-]{0,127}$/

type KeyPair = { publicKeyB64: string; seedB64: string; privateKey: CryptoKey }

async function generateKeyPair(): Promise<KeyPair> {
  const pair = (await crypto.subtle.generateKey({ name: 'Ed25519' }, true, ['sign', 'verify'])) as CryptoKeyPair
  const raw = Buffer.from(await crypto.subtle.exportKey('raw', pair.publicKey))
  const pkcs8 = Buffer.from(await crypto.subtle.exportKey('pkcs8', pair.privateKey))
  // RFC 8410 Ed25519 PKCS8 is 48 bytes: a 16-byte header then the 32-byte seed.
  if (pkcs8.length !== 48) throw new Error('unexpected_pkcs8_length')
  return { publicKeyB64: raw.toString('base64'), seedB64: pkcs8.subarray(16).toString('base64'), privateKey: pair.privateKey }
}

async function importSeed(seedB64: string): Promise<CryptoKey> {
  const seed = Buffer.from(seedB64.trim(), 'base64')
  if (seed.length !== 32 || seed.toString('base64') !== seedB64.trim()) throw new Error('signing_seed_invalid')
  const pkcs8 = Buffer.concat([Buffer.from('302e020100300506032b657004220420', 'hex'), seed])
  return crypto.subtle.importKey('pkcs8', pkcs8, { name: 'Ed25519' }, false, ['sign'])
}

async function signCredential(
  privateKey: CryptoKey,
  keyId: string,
  claims: RuntimeConfigAdminClaims,
  cryptoHoldTimeoutMs: number,
): Promise<string> {
  const unsigned = { schema: 'alloyium.runtime-config.admin-credential-envelope.v1' as const, alg: 'Ed25519' as const, key_id: keyId, claims }
  // Ticket 12623: hold the loop, or the process can exit 0 before it writes the credential. A
  // signature that never settles rejects at the hold deadline, and main() exits 1.
  const signature = Buffer.from(
    await holdEventLoopWhile('admin-credential.sign',
      () => crypto.subtle.sign('Ed25519', privateKey, new TextEncoder().encode(canonicalJson(unsigned))), cryptoHoldTimeoutMs),
  ).toString('base64')
  return `${JSON.stringify({ ...unsigned, signature }, null, 2)}\n`
}

function buildClaims(flags: Flags): RuntimeConfigAdminClaims {
  const deployments = list(flags, 'deployment')
  if (!deployments.length) throw new Error('at least one --deployment is required')
  for (const deployment of deployments) if (!ID_RE.test(deployment)) throw new Error(`invalid --deployment: ${deployment}`)
  const subject = one(flags, 'subject')
  if (!ID_RE.test(subject)) throw new Error(`invalid --subject: ${subject}`)
  const credentialId = flags.get('credential-id')?.[0] ?? `${subject}-${new Date().toISOString().slice(0, 10)}`
  if (!ID_RE.test(credentialId)) throw new Error(`invalid --credential-id: ${credentialId}`)
  const ttlHours = Number(flags.get('ttl-hours')?.[0] ?? '24')
  if (!Number.isFinite(ttlHours) || ttlHours <= 0 || ttlHours > 24 * 365) throw new Error('invalid --ttl-hours')
  const now = Date.now()
  const capabilities = list(flags, 'capability')
  return {
    schema: RUNTIME_CONFIG_ADMIN_CREDENTIAL_SCHEMA,
    credential_id: credentialId,
    subject_id: subject,
    deployments,
    capabilities: capabilities.length ? capabilities : ['runtime-config.*'],
    issued_at: new Date(now).toISOString(),
    expires_at: new Date(now + ttlHours * 3_600_000).toISOString(),
  }
}

type Flags = Map<string, string[]>

// Unknown flags are refused rather than ignored. `capabilities` defaults to the full-admin
// wildcard, so a silently-swallowed `--capabilty` (one-letter typo) would mint a full-admin
// credential while the operator believed they had scoped it -- the one default here that
// fails open.
const KNOWN_FLAGS: Record<string, readonly string[]> = {
  init: ['out-dir', 'deployment', 'subject', 'credential-id', 'ttl-hours', 'capability',
    'projection-key-id', 'admin-key-id', 'admin-max-clock-skew-ms'],
  credential: ['admin-key', 'key-id', 'out', 'deployment', 'subject', 'credential-id',
    'ttl-hours', 'capability'],
}

function parse(argv: string[], command: string): Flags {
  const known = KNOWN_FLAGS[command]
  if (!known) throw new Error('usage: mint-runtime-config-credentials.ts <init|credential> [flags]')
  const flags: Flags = new Map()
  for (let i = 0; i < argv.length; i += 1) {
    const arg = argv[i]
    if (!arg.startsWith('--')) throw new Error(`unexpected argument: ${arg}`)
    const name = arg.slice(2)
    if (!known.includes(name)) {
      throw new Error(`unknown flag --${name} for \`${command}\`; known flags: ${known.map((f) => `--${f}`).join(' ')}`)
    }
    const value = argv[i + 1]
    if (value === undefined || value.startsWith('--')) throw new Error(`--${name} needs a value`)
    flags.set(name, [...(flags.get(name) ?? []), value])
    i += 1
  }
  return flags
}

const list = (flags: Flags, name: string): string[] => flags.get(name) ?? []
function one(flags: Flags, name: string): string {
  const values = list(flags, name)
  if (values.length !== 1) throw new Error(`--${name} is required exactly once`)
  return values[0]
}

/**
 * Write a secret 0600. `writeFile`'s `mode` applies only when the file is CREATED, so an
 * attacker (or a careless operator) who pre-creates the target 0666 would otherwise get an
 * 0666 Ed25519 seed or admin bearer credential. chmod after the write makes the mode
 * unconditional. Nothing downstream verifies these modes -- no consumer stats them -- so this
 * is the only place the property is enforced.
 */
async function writeSecret(path: string, body: string): Promise<void> {
  await writeFile(path, body, { mode: 0o600 })
  await chmod(path, 0o600)
}

/** Same reasoning for the world-readable trust document: 0644 regardless of prior state. */
async function writePublic(path: string, body: string): Promise<void> {
  await writeFile(path, body, { mode: 0o644 })
  await chmod(path, 0o644)
}

async function main(argv: string[]): Promise<void> {
  // Ticket 12623: refuse an invalid crypto hold deadline before anything is written.
  const cryptoHoldTimeoutMs = runtimeConfigCryptoHoldTimeoutMs()
  const command = argv[0]
  const flags = parse(argv.slice(1), command)

  if (command === 'init') {
    const outDir = one(flags, 'out-dir')
    const projectionKeyId = flags.get('projection-key-id')?.[0] ?? 'projector-1'
    const adminKeyId = flags.get('admin-key-id')?.[0] ?? 'admin-issuer-1'
    for (const id of [projectionKeyId, adminKeyId]) if (!ID_RE.test(id)) throw new Error(`invalid key id: ${id}`)
    const skew = Number(flags.get('admin-max-clock-skew-ms')?.[0] ?? '0')
    if (!Number.isInteger(skew) || skew < 0 || skew > 2_147_483_647) throw new Error('invalid --admin-max-clock-skew-ms')

    const claims = buildClaims(flags)
    await mkdir(outDir, { recursive: true, mode: 0o700 })
    const projection = await generateKeyPair()
    const admin = await generateKeyPair()

    await writeSecret(join(outDir, 'projection-signing.seed'), `${projection.seedB64}\n`)
    await writeSecret(join(outDir, 'admin-issuer.seed'), `${admin.seedB64}\n`)
    await writePublic(join(outDir, 'trust.json'), `${JSON.stringify({
      schema: RUNTIME_CONFIG_TRUST_SCHEMA,
      projection_writers: { [projectionKeyId]: projection.publicKeyB64 },
      admin_issuers: { [adminKeyId]: admin.publicKeyB64 },
      admin_max_clock_skew_ms: skew,
    }, null, 2)}\n`)
    await writeSecret(join(outDir, 'admin-credential.json'), await signCredential(admin.privateKey, adminKeyId, claims, cryptoHoldTimeoutMs))

    process.stdout.write(`${JSON.stringify({
      ok: true,
      out_dir: outDir,
      trust_file: join(outDir, 'trust.json'),
      projection_signing_key_file: join(outDir, 'projection-signing.seed'),
      projection_signing_key_id: projectionKeyId,
      admin_issuer_seed_file: join(outDir, 'admin-issuer.seed'),
      admin_credential_file: join(outDir, 'admin-credential.json'),
      subject_id: claims.subject_id,
      deployments: claims.deployments,
      capabilities: claims.capabilities,
      expires_at: claims.expires_at,
    }, null, 2)}\n`)
    return
  }

  if (command === 'credential') {
    const keyId = one(flags, 'key-id')
    if (!ID_RE.test(keyId)) throw new Error(`invalid --key-id: ${keyId}`)
    const privateKey = await importSeed(readFileSync(one(flags, 'admin-key'), 'utf8'))
    const claims = buildClaims(flags)
    const out = one(flags, 'out')
    await writeSecret(out, await signCredential(privateKey, keyId, claims, cryptoHoldTimeoutMs))
    process.stdout.write(`${JSON.stringify({
      ok: true,
      credential_file: out,
      credential_id: claims.credential_id,
      subject_id: claims.subject_id,
      deployments: claims.deployments,
      capabilities: claims.capabilities,
      expires_at: claims.expires_at,
    }, null, 2)}\n`)
    return
  }

  throw new Error('usage: mint-runtime-config-credentials.ts <init|credential> [flags]')
}

main(process.argv.slice(2)).catch((error) => {
  process.stderr.write(`${(error as Error)?.message ?? String(error)}\n`)
  process.exit(1)
})
