// Offline, operator-only enrollment for the unmanaged public Codex fleet.
// The private directory is never mounted into a gateway.
import { createPrivateKey, createPublicKey, generateKeyPairSync, randomUUID, sign } from 'node:crypto'
import { chmodSync, lstatSync, mkdirSync, readFileSync, readdirSync, renameSync, writeFileSync } from 'node:fs'
import { isAbsolute, join, resolve, sep } from 'node:path'
import { CODEX_BUDGET_MAX_PCT_CONFIG_KEY, parseCodexBudgetMaxPct } from '../src/runtime/runtime_config_plane.ts'
import { LOCAL_BUDGET_SCHEMA, LOCAL_BUDGET_LIFETIME_MS, checkBudgetDirectory,
  localBudgetScope, verifyBudgetDocument } from '../src/codex/local_codex_budget.ts'

export function enrollLocalBudget(action: 'init' | 'renew', signer: string, directory: string,
  scope: string, seed: unknown, now = Date.now()) {
  localBudgetScope(scope, process.env)
  const value = parseCodexBudgetMaxPct(seed)
  if (value === null) throw new Error('local_codex_budget_invalid_seed')
  if (!isAbsolute(signer) || !isAbsolute(directory) || (resolve(signer) + sep).startsWith(resolve(directory) + sep) ||
      (resolve(directory) + sep).startsWith(resolve(signer) + sep)) throw new Error('local_codex_budget_separate_directories_required')

  if (action === 'init') {
    mkdirSync(signer, { recursive: true, mode: 0o700 })
    mkdirSync(directory, { recursive: true, mode: 0o755 })
  }
  checkBudgetDirectory(signer)
  checkBudgetDirectory(directory)
  const keyFile = join(signer, 'signer.pem')
  const trustFile = join(directory, 'trust.pem')
  const policyFile = join(directory, 'policy.json')
  // Never regenerate either half of a partial enrollment. A missing volume
  // must be restored, not silently paired with a new signing key.
  const fresh = action === 'init' && readdirSync(signer).length === 0 && readdirSync(directory).length === 0
  if (fresh) {
    const key = generateKeyPairSync('ed25519').privateKey
    writeFileSync(keyFile, key.export({ format: 'pem', type: 'pkcs8' }), { mode: 0o600, flag: 'wx' })
  }
  const info = lstatSync(keyFile)
  if (!info.isFile() || info.nlink !== 1 || info.uid !== process.getuid?.() || (info.mode & 0o077) || info.size > 4096) {
    throw new Error('local_codex_budget_unsafe_signer')
  }
  const key = createPrivateKey(readFileSync(keyFile))
  if (key.asymmetricKeyType !== 'ed25519') throw new Error('local_codex_budget_invalid_signer')
  const pin = createPublicKey(key).export({ format: 'pem', type: 'spki' }).toString()
  if (fresh) {
    writeFileSync(trustFile, pin, { mode: 0o644, flag: 'wx' })
    chmodSync(trustFile, 0o644)
  } else {
    const current = verifyBudgetDocument(directory, scope, pin, now, action === 'renew')
    if (action === 'init') {
      if (current.value !== value) throw new Error('local_codex_budget_renew_required')
      return current
    }
  }
  const payload = JSON.stringify({ schema: LOCAL_BUDGET_SCHEMA, scope, key: CODEX_BUDGET_MAX_PCT_CONFIG_KEY,
    value, issued: now, expires: now + LOCAL_BUDGET_LIFETIME_MS })
  const signature = sign(null, Buffer.from(payload), key).toString('base64')
  const temp = policyFile + '.' + randomUUID()
  writeFileSync(temp, JSON.stringify({ payload, signature }), { mode: 0o644, flag: 'wx' })
  chmodSync(temp, 0o644)
  renameSync(temp, policyFile)
  return verifyBudgetDocument(directory, scope, pin, now)
}

if (import.meta.main) {
  try {
    const [action, signer, directory, ...extra] = process.argv.slice(2)
    if (!signer || !directory || extra.length || (action !== 'init' && action !== 'renew')) {
      throw new Error('local_codex_budget_expected_init_or_renew_signer_dir_public_dir')
    }
    const scope = localBudgetScope(process.env.ALLOYIUM_LOCAL_CODEX_BUDGET_SCOPE, process.env)
    const seed = JSON.parse(readFileSync(join(import.meta.dir, '../config/codex-budget-max-pct.seed.json'), 'utf8'))
    const result = enrollLocalBudget(action, signer, directory, scope, seed)
    console.log(JSON.stringify({ scope, key: result.key, value: result.value, expires: new Date(result.expires).toISOString() }))
  } catch (error) {
    console.error(error instanceof Error && /^local_codex_budget_[a-z_]+$/.test(error.message)
      ? error.message : 'local_codex_budget_enrollment_failed')
    process.exitCode = 1
  }
}
