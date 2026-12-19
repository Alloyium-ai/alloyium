// The public Compose projects have no central configuration plane. Their operator
// enrolls one offline signer per project, independent of the shared Redis bus.
import { createPublicKey, verify } from 'node:crypto'
import { lstatSync, readFileSync, realpathSync } from 'node:fs'
import { isAbsolute, join, resolve } from 'node:path'
import { z } from 'zod'
import { deploymentContractRequired } from '../../deployment_contract.ts'
import { CODEX_BUDGET_MAX_PCT_CONFIG_KEY, parseCodexBudgetMaxPct } from '../runtime/runtime_config_plane.ts'

type Env = Record<string, string | undefined>
export const LOCAL_BUDGET_LIFETIME_MS = 90 * 24 * 60 * 60 * 1000
export const LOCAL_BUDGET_SCHEMA = 'alloyium.local-codex-budget.v1'
const policy = z.object({
  schema: z.literal(LOCAL_BUDGET_SCHEMA),
  scope: z.string(),
  key: z.literal(CODEX_BUDGET_MAX_PCT_CONFIG_KEY),
  value: z.number().refine(value => parseCodexBudgetMaxPct(value) !== null),
  issued: z.number().int(),
  expires: z.number().int(),
}).strict()

export function localBudgetScope(scope: string | undefined, env: Env): string {
  if (!scope || !/^[a-z0-9][a-z0-9_-]{0,127}$/.test(scope)) throw new Error('local_codex_budget_invalid_scope')
  // A partial or broken managed enrollment must never select the local authority.
  if (deploymentContractRequired(env) || env.CODEX_GW_STARTUP_CONFIG_SOURCE === 'signed-store' ||
      Object.keys(env).some(key => /^RUNTIME_CONFIG_(BOOTSTRAP|TRUST|CONSUMER)_/.test(key) && env[key])) {
    throw new Error('local_codex_budget_authority_conflict')
  }
  return scope
}

export function checkBudgetDirectory(path: string) {
  if (!isAbsolute(path) || realpathSync(path) !== resolve(path)) throw new Error('local_codex_budget_invalid_directory')
  const info = lstatSync(path)
  if (!info.isDirectory() || (info.mode & 0o022) || (info.uid !== 0 && info.uid !== process.getuid?.())) {
    throw new Error('local_codex_budget_unsafe_directory')
  }
}

function readFile(path: string): string {
  const info = lstatSync(path)
  if (!info.isFile() || info.nlink !== 1 || info.size > 4096 || (info.mode & 0o022) ||
      (info.uid !== 0 && info.uid !== process.getuid?.())) throw new Error('local_codex_budget_unsafe_file')
  return readFileSync(path, 'utf8')
}

/** Verify the exact payload bytes before interpreting them. Only the offline
 * renewal command may accept an expired, previously signed policy. */
export function verifyBudgetDocument(directory: string, scope: string, pin: string, now: number, renewal = false) {
  checkBudgetDirectory(directory)
  const publicKey = createPublicKey(pin)
  if (publicKey.asymmetricKeyType !== 'ed25519' || readFile(join(directory, 'trust.pem')) !== pin) {
    throw new Error('local_codex_budget_trust_changed')
  }
  const { payload, signature } = JSON.parse(readFile(join(directory, 'policy.json')))
  if (typeof payload !== 'string' || typeof signature !== 'string' ||
      !verify(null, Buffer.from(payload), publicKey, Buffer.from(signature, 'base64'))) {
    throw new Error('local_codex_budget_bad_signature')
  }
  const value = policy.parse(JSON.parse(payload))
  if (value.scope !== scope || value.issued > now || value.expires !== value.issued + LOCAL_BUDGET_LIFETIME_MS ||
      (!renewal && value.expires <= now)) throw new Error('local_codex_budget_invalid_or_expired')
  return value
}

/** Pin the trusted volume's key once. No key ever comes from the signed message.
 * Recheck policy and expiration at startup and on every new job. */
export function openLocalCodexBudget(env: Env = process.env): (() => number) | undefined {
  const directory = env.ALLOYIUM_LOCAL_CODEX_BUDGET_DIR
  if (directory === undefined && env.ALLOYIUM_LOCAL_CODEX_BUDGET_SCOPE === undefined) return undefined
  const scope = localBudgetScope(env.ALLOYIUM_LOCAL_CODEX_BUDGET_SCOPE, env)
  if (!directory) throw new Error('local_codex_budget_directory_required')
  checkBudgetDirectory(directory)
  const pin = readFile(join(directory, 'trust.pem'))
  let latest = 0
  return () => {
    const value = verifyBudgetDocument(directory, scope, pin, Date.now())
    if (value.issued < latest) throw new Error('local_codex_budget_replayed')
    latest = value.issued
    return value.value
  }
}
