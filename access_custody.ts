// Custody deny overlay (consolidation lead decision G3, 2026-11-11).
//
// Reach comes from policy grants (the 05a model, with organization-wide patterns). Custody comes
// from contract documents: a scope on a contract repository is allowed only when the subject and
// the verb are permitted by the contract, whatever the grants say. evaluatePolicy and
// launcherGrantAllowsScope apply this check after the grant match, so the token issuer,
// scripts/access-canary.ts and scripts/preflight_policy_check.ts give one answer.
//
// Contract shape: config/reviewer-repo-access-contract.dev.json plus four optional
// lists. Reviewer roles and identities get `permitted_verbs`; `read_only_roles` get `read`;
// `writer_roles` and `writer_identities` get `writer_verbs`. Every other subject and every other
// verb is denied. A missing or malformed contract denies every repository scope (fail closed).
//
// The contracts are runtime configuration (review #831 SA-4): the issuer resolves them for each
// request from the `access-policy.custody` plane surface (access_policy_config.ts runtimeCustody).
// Mode `legacy` reads the release files below through a CustodyFileSource, which notices a changed
// file. This module keeps no process-wide state: every caller passes the CustodyState it resolved.
import { readFileSync, statSync } from 'node:fs'
import { dirname, join } from 'node:path'
import { canonicalRepositoryKey, isCanonicalRepositoryName, scopeRepositoryRefusal } from './forgejo_repository_name.ts'

export type CustodyContract = {
  repositories: string[]
  reviewer_roles: string[]
  reviewer_identities: string[]
  permitted_verbs: string[]
  denied_verbs: string[]
  read_only_roles?: string[]
  writer_roles?: string[]
  writer_identities?: string[]
  writer_verbs?: string[]
}

export type CustodyState = { ok: true; contracts: CustodyContract[] } | { ok: false; error: string }
export type CustodySubject = { identity?: string; roles: readonly string[] }
export type CustodyDecision = 'outside' | 'allow' | 'deny'
export type CustodyLog = (line: string) => void

const REQUIRED_LISTS = ['repositories', 'reviewer_roles', 'reviewer_identities', 'permitted_verbs', 'denied_verbs'] as const
const OPTIONAL_LISTS = ['read_only_roles', 'writer_roles', 'writer_identities', 'writer_verbs'] as const
// `description` is documentation in a contract file; it never changes a decision.
const KNOWN_KEYS = new Set<string>([...REQUIRED_LISTS, ...OPTIONAL_LISTS, 'description'])
// The `read` verb of the Forgejo scope grammar (isAllowedAccessScope): a protocol name, not a tunable.
const READ_VERB = 'read'
/** The named error of an unreadable custody source. A protocol error code, not a tunable. */
export const CUSTODY_UNAVAILABLE = 'custody_contract_unavailable'
// The release manifest that names the contract files. Paths in it are relative to the release root,
// the directory of this module. It is the value of mode `legacy`; the plane holds the other modes.
export const CUSTODY_MANIFEST_FILE = join(dirname(new URL(import.meta.url).pathname), 'config', 'custody-contracts.dev.json')

function uniqueStrings(value: unknown, allowEmpty: boolean): value is string[] {
  return Array.isArray(value) && (allowEmpty || value.length > 0)
    && value.every((item) => typeof item === 'string' && item.length > 0) && new Set(value).size === value.length
}

/** Validate one contract and return it without documentation keys. Throws a named error on any fault. */
export function parseCustodyContract(raw: unknown): CustodyContract {
  if (!raw || typeof raw !== 'object' || Array.isArray(raw)) throw new Error('custody_contract_invalid: expected an object')
  const record = raw as Record<string, unknown>
  const unknown = Object.keys(record).find((key) => !KNOWN_KEYS.has(key))
  if (unknown !== undefined) throw new Error('custody_contract_invalid: unknown key')
  for (const key of REQUIRED_LISTS) {
    if (!uniqueStrings(record[key], false)) throw new Error(`custody_contract_invalid: ${key}`)
  }
  for (const key of OPTIONAL_LISTS) {
    if (record[key] !== undefined && !uniqueStrings(record[key], false)) throw new Error(`custody_contract_invalid: ${key}`)
  }
  const contract = Object.fromEntries([...REQUIRED_LISTS, ...OPTIONAL_LISTS]
    .filter((key) => record[key] !== undefined).map((key) => [key, [...(record[key] as string[])]])) as CustodyContract
  // A contract names canonical repositories only, so no alias of a contract repository can escape it.
  if (!contract.repositories.every((repo) => isCanonicalRepositoryName(repo) && canonicalRepositoryKey(repo) === repo)) {
    throw new Error('custody_contract_invalid: repositories')
  }
  const granted = [...contract.permitted_verbs, ...(contract.writer_verbs ?? [])]
  if (granted.some((verb) => contract.denied_verbs.includes(verb))) throw new Error('custody_contract_invalid: verb both permitted and denied')
  if (Boolean(contract.writer_verbs) !== Boolean(contract.writer_roles || contract.writer_identities)) {
    throw new Error('custody_contract_invalid: writer lists')
  }
  return contract
}

/** Validate a list of contract documents (the plane value shape). Throws a named error on any fault. */
export function parseCustodyContracts(raw: unknown): CustodyContract[] {
  if (!Array.isArray(raw) || raw.length === 0) throw new Error('custody_contract_invalid: contracts')
  return raw.map(parseCustodyContract)
}

/** A failed state with the named error of `error`, never "no contract". */
export function failedCustody(error: unknown): CustodyState {
  const detail = error instanceof Error ? error.message : String(error)
  return { ok: false, error: detail.startsWith('custody_contract_invalid') ? detail : CUSTODY_UNAVAILABLE }
}

function readManifestFiles(manifestFile: string): string[] {
  const manifest = JSON.parse(readFileSync(manifestFile, 'utf8')) as { contracts?: unknown }
  if (!uniqueStrings(manifest?.contracts, false)) throw new Error('custody_contract_invalid: manifest')
  const root = dirname(dirname(manifestFile))
  return (manifest.contracts as string[]).map((file) => join(root, file))
}

/** Read the manifest and every contract it names. Any fault gives a failed state, never "no contract". */
export function loadCustodyContracts(manifestFile: string = CUSTODY_MANIFEST_FILE): CustodyState {
  try {
    const contracts = readManifestFiles(manifestFile).map((file) => parseCustodyContract(JSON.parse(readFileSync(file, 'utf8'))))
    return { ok: true, contracts }
  } catch (error) {
    return failedCustody(error)
  }
}

/** One log line for a failed state; the same error is not repeated until the state changes. */
export class CustodyFailureLog {
  private last: string | null = null
  constructor(private readonly log: CustodyLog = (line) => console.error(line)) {}

  report(state: CustodyState): CustodyState {
    if (state.ok) { this.last = null; return state }
    if (this.last !== state.error) {
      this.last = state.error
      this.log(JSON.stringify({ event: CUSTODY_UNAVAILABLE, error: state.error }))
    }
    return state
  }
}

type FileIdentity = { file: string; id: string | null }
export type CustodyFileSourceOpts = { manifestFile?: string; log?: CustodyLog; stat?: (file: string) => string | null }

export function statIdentity(file: string): string | null {
  try {
    const info = statSync(file, { bigint: true })
    return `${info.dev}:${info.ino}:${info.size}:${info.mtimeNs}:${info.ctimeNs}`
  } catch { return null }
}

/**
 * The release contract files (mode `legacy`). `read()` costs one stat per file while nothing changed
 * and reloads every file when the manifest or any contract file changes identity, size or time. A
 * failed read is logged once (CustodyFailureLog) and retried on the next call.
 */
export class CustodyFileSource {
  private readonly manifestFile: string
  private readonly stat: (file: string) => string | null
  private readonly failures: CustodyFailureLog
  private cached: { state: CustodyState; files: FileIdentity[] } | null = null

  constructor(opts: CustodyFileSourceOpts = {}) {
    this.manifestFile = opts.manifestFile ?? CUSTODY_MANIFEST_FILE
    this.stat = opts.stat ?? statIdentity
    this.failures = new CustodyFailureLog(opts.log)
  }

  read(): CustodyState {
    if (this.cached?.state.ok && this.cached.files.every(({ file, id }) => id !== null && this.stat(file) === id)) return this.cached.state
    // Take every identity before the read: a file that changes during the read changes its identity
    // again, so the next call reloads it.
    const manifest = { file: this.manifestFile, id: this.stat(this.manifestFile) }
    let files: FileIdentity[] = [manifest]
    try { files = [manifest, ...readManifestFiles(this.manifestFile).map((file) => ({ file, id: this.stat(file) }))] } catch { /* the load below names the fault */ }
    const state = loadCustodyContracts(this.manifestFile)
    this.cached = { state, files }
    return this.failures.report(state)
  }
}

/** The repository (canonical key) and verb of a Forgejo repository scope, or null for any other scope. */
export function repositoryScope(scope: string): { repo: string; verb: string } | null {
  const match = /^forgejo:repo:([^:]+):(.+)$/.exec(scope)
  return match ? { repo: canonicalRepositoryKey(match[1]!), verb: match[2]! } : null
}

/** The verbs that one contract permits to one subject. */
export function permittedVerbs(contract: CustodyContract, subject: CustodySubject): Set<string> {
  const verbs = new Set<string>()
  const hasRole = (list?: string[]) => (list ?? []).some((role) => subject.roles.includes(role))
  const isIdentity = (list?: string[]) => subject.identity !== undefined && (list ?? []).includes(subject.identity)
  if (hasRole(contract.reviewer_roles) || isIdentity(contract.reviewer_identities)) contract.permitted_verbs.forEach((verb) => verbs.add(verb))
  if (hasRole(contract.read_only_roles)) verbs.add(READ_VERB)
  if (hasRole(contract.writer_roles) || isIdentity(contract.writer_identities)) (contract.writer_verbs ?? []).forEach((verb) => verbs.add(verb))
  return verbs
}

/**
 * The custody decision for one scope. `outside`: no contract covers the scope. With a failed
 * state, or for a repository name that is not canonical, every repository scope is denied.
 */
export function custodyDecision(state: CustodyState, scope: string, subject: CustodySubject): CustodyDecision {
  const target = repositoryScope(scope)
  if (!target) return 'outside'
  if (!state.ok || scopeRepositoryRefusal(scope)) return 'deny'
  const contracts = state.contracts.filter((contract) => contract.repositories.some((repo) => canonicalRepositoryKey(repo) === target.repo))
  if (!contracts.length) return 'outside'
  return contracts.every((contract) => permittedVerbs(contract, subject).has(target.verb)) ? 'allow' : 'deny'
}

/** True when custody does not deny the scope for the subject (outside every contract, or permitted). */
export function custodyPermits(scope: string, subject: CustodySubject, state: CustodyState): boolean {
  return custodyDecision(state, scope, subject) !== 'deny'
}
