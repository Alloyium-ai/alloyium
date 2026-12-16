#!/usr/bin/env bun
import { chownSync, chmodSync, closeSync, constants, fstatSync, lstatSync, openSync, realpathSync, mkdirSync, readFileSync, renameSync, rmSync, writeFileSync } from 'node:fs'
import { basename, dirname, isAbsolute, resolve } from 'node:path'
import { randomUUID } from 'node:crypto'
import projectManagerPolicy from '../../config/forgejo-project-manager-materializer.json'
import { RedisClient } from 'bun'
import { runtimeConfigResolverFromRedis } from '../runtime/runtime_config_consumer.ts'
import type { RuntimeConfigResolver } from '../runtime/runtime_config_plane.ts'
import { parseVaultMaterializationPolicy, readVaultConfig, VAULT_MATERIALIZATION_CONFIG_KEY, validateVaultOrigin, validateVaultPathTemplate } from './vault_config.ts'

export type TokenLabel = 'kai' | 'taskboard' | 'forgejo' | 'github'
export type AgentRole = 'developer' | 'code-reviewer' | 'security-auditor' | 'qa' | 'architect' | 'orchestrator' | 'project-manager'

export type CliOpts = {
  tokensPath: string
  outPath: string
  vaultUrl: string
  vaultPath: string
  vaultField: string
  uid: number
  gid: number
  tokenLabel: TokenLabel
  role: AgentRole
  authRole?: string
  diagnostics: boolean
  forgejoValidation?: ForgejoValidation
  forgejoCustody?: { developerOutput: string; projectManagerOutput: string }
}

export type ForgejoValidation = {
  url: string
  expectedLogin: string
  requiredPushRepos: string[]
  requireNonAdmin?: boolean
  requireWriteCapability?: boolean
  repositoryDiscovery?: { owners: string[]; pageSize: number; maxPages: number }
}

type Env = Record<string, string | undefined>

type TokenLabelSpec = {
  field: string
  roleScoped: boolean
}

export const AGENT_ROLES: readonly AgentRole[] = [
  'developer',
  'code-reviewer',
  'security-auditor',
  'qa',
  'architect',
  'orchestrator',
  'project-manager',
]

export const TOKEN_LABELS: Record<TokenLabel, TokenLabelSpec> = {
  kai: {
    field: 'password',
    roleScoped: false,
  },
  taskboard: {
    field: 'password',
    roleScoped: true,
  },
  forgejo: {
    field: 'password',
    roleScoped: true,
  },
  github: {
    field: 'password',
    roleScoped: true,
  },
}

const ROLE_PATH_SEGMENTS: Record<AgentRole, string> = {
  developer: 'agent-developer',
  'code-reviewer': 'agent-code-reviewer',
  'security-auditor': 'agent-security-auditor',
  qa: 'agent-qa',
  architect: 'agent-architect',
  orchestrator: 'agent-orchestrator',
  'project-manager': projectManagerPolicy.expectedLogin,
}

const ROLE_ALIASES: Record<string, AgentRole> = {
  'project-manager': 'project-manager',
  project_manager: 'project-manager',
  'agent-project-manager': 'project-manager',
  developer: 'developer',
  dev: 'developer',
  'agent-developer': 'developer',
  'code-reviewer': 'code-reviewer',
  code_reviewer: 'code-reviewer',
  codereviewer: 'code-reviewer',
  reviewer: 'code-reviewer',
  'agent-code-reviewer': 'code-reviewer',
  'security-auditor': 'security-auditor',
  security_auditor: 'security-auditor',
  securityauditor: 'security-auditor',
  security: 'security-auditor',
  'agent-security-auditor': 'security-auditor',
  qa: 'qa',
  'qa-agent': 'qa',
  qa_agent: 'qa',
  tester: 'qa',
  'agent-qa': 'qa',
  'agent-qa-agent': 'qa',
  architect: 'architect',
  arch: 'architect',
  'agent-architect': 'architect',
  orchestrator: 'orchestrator',
  orch: 'orchestrator',
  'agent-orchestrator': 'orchestrator',
}

const LABEL_ALIASES: Record<string, TokenLabel> = {
  kai: 'kai',
  'kai-token': 'kai',
  kai_token: 'kai',
  taskboard: 'taskboard',
  'taskboard-token': 'taskboard',
  taskboard_token: 'taskboard',
  forgejo: 'forgejo',
  'forgejo-token': 'forgejo',
  forgejo_token: 'forgejo',
  github: 'github',
  'github-token': 'github',
  github_token: 'github',
}

export function parseArgs(argv: string[], env: Env = process.env, policyValue?: unknown): CliOpts {
  const policy = parseVaultMaterializationPolicy(policyValue)
  let explicitTokensPath = !!env.KAI_VAULT_TOKENS_FILE?.trim()
  let explicitOutPath = !!env.KAI_TOKEN_PATH?.trim()
  let tokensPath = env.KAI_VAULT_TOKENS_FILE?.trim() || '/run/bootstrap-vault-tokens.json'
  let outPath = env.KAI_TOKEN_PATH?.trim() || '/run/secrets/kai-token'
  let vaultUrl = env.VAULT_URL?.trim() || policy.url
  let explicitVaultPath = env.KAI_VAULT_PATH?.trim() || env.ALLOYIUM_VAULT_PATH?.trim() || ''
  let explicitVaultField = env.KAI_VAULT_FIELD?.trim() || env.ALLOYIUM_TOKEN_FIELD?.trim() || ''
  let tokenLabel = normalizeTokenLabel(env.ALLOYIUM_TOKEN_LABEL ?? env.KAI_TOKEN_LABEL ?? 'kai')
  let role = normalizeRole(env.ALLOYIUM_AGENT_ROLE ?? env.AGENT_ROLE ?? 'developer')
  let authRoleInput = firstNonBlank(env.ALLOYIUM_VAULT_AUTH_ROLE, env.VAULT_AUTH_ROLE)
  let hostCredentialConfig = firstNonBlank(env.ALLOYIUM_FORGEJO_HOST_CREDENTIAL_CONFIG) ?? ''
  let repositoryPolicyFile = firstNonBlank(env.ALLOYIUM_FORGEJO_REPOSITORY_POLICY_FILE) ?? ''
  let forgejoValidationUrl = firstNonBlank(env.ALLOYIUM_FORGEJO_VALIDATE_URL, env.FORGEJO_VALIDATE_URL) ?? ''
  let forgejoExpectedLogin = firstNonBlank(env.ALLOYIUM_FORGEJO_EXPECTED_LOGIN, env.FORGEJO_EXPECTED_LOGIN) ?? ''
  const forgejoRequiredPushRepos = parseForgejoRepoList(
    firstNonBlank(env.ALLOYIUM_FORGEJO_REQUIRED_PUSH_REPOS, env.FORGEJO_REQUIRED_PUSH_REPOS) ?? '',
  )
  let uid = numberFromEnv(env.CC_UID, process.getuid?.() ?? 1000)
  let gid = numberFromEnv(env.CC_GID, process.getgid?.() ?? 1000)
  let diagnostics = truthy(env.ALLOYIUM_TOKEN_DIAGNOSTICS)

  for (let i = 0; i < argv.length; i++) {
    const arg = argv[i]
    switch (arg) {
      case '--tokens':
        tokensPath = requiredValue(argv, ++i, arg)
        explicitTokensPath = true
        break
      case '--out':
        outPath = requiredValue(argv, ++i, arg)
        explicitOutPath = true
        break
      case '--vault-url':
        vaultUrl = requiredValue(argv, ++i, arg)
        break
      case '--vault-path':
        explicitVaultPath = requiredValue(argv, ++i, arg)
        break
      case '--vault-field':
        explicitVaultField = requiredValue(argv, ++i, arg)
        break
      case '--label':
        tokenLabel = normalizeTokenLabel(requiredValue(argv, ++i, arg))
        break
      case '--target':
      case '--service':
        tokenLabel = normalizeTokenLabel(requiredValue(argv, ++i, arg))
        break
      case '--role':
        role = normalizeRole(requiredValue(argv, ++i, arg))
        break
      case '--auth-role':
        authRoleInput = requiredValue(argv, ++i, arg)
        break
      case '--forgejo-host-credential-config':
        hostCredentialConfig = requiredValue(argv, ++i, arg)
        break
      case '--forgejo-repository-policy-file':
        repositoryPolicyFile = requiredValue(argv, ++i, arg)
        break
      case '--forgejo-url':
        forgejoValidationUrl = requiredValue(argv, ++i, arg)
        break
      case '--forgejo-expected-login':
        forgejoExpectedLogin = requiredValue(argv, ++i, arg)
        break
      case '--forgejo-required-push-repo':
        forgejoRequiredPushRepos.push(normalizeForgejoRepo(requiredValue(argv, ++i, arg)))
        break
      case '--uid':
        uid = parseNumber(requiredValue(argv, ++i, arg), arg)
        break
      case '--gid':
        gid = parseNumber(requiredValue(argv, ++i, arg), arg)
        break
      case '--diagnostics':
        diagnostics = true
        break
      case '--no-diagnostics':
        diagnostics = false
        break
      default:
        if (arg.startsWith('-')) throw new Error(`unknown option ${arg}`)
        throw new Error(`unexpected positional argument ${arg}`)
    }
  }

  const spec = TOKEN_LABELS[tokenLabel]
  const configuredPath = materializedPath(policy.paths[tokenLabel], tokenLabel, role)
  const vaultPath = explicitVaultPath || configuredPath
  vaultUrl = validateVaultOrigin(vaultUrl)
  if (vaultUrl !== policy.url || vaultPath !== configuredPath) throw new Error('vault_config_override_refused')
  const vaultField = explicitVaultField || spec.field
  const authRole = normalizeAuthRole(authRoleInput || (spec.roleScoped ? role : 'bootstrap_master'))
  const forgejoValidation = buildForgejoValidation(
    tokenLabel,
    forgejoValidationUrl,
    forgejoExpectedLogin,
    forgejoRequiredPushRepos,
    role === projectManagerPolicy.role && !!repositoryPolicyFile,
  )
  let forgejoCustody: CliOpts['forgejoCustody']
  if (role === 'project-manager' && tokenLabel === 'forgejo') {
    if (!explicitTokensPath || !explicitOutPath || !authRoleInput) {
      throw new Error('project_manager_dedicated_custody_required')
    }
    if (authRole !== projectManagerPolicy.authRole || resolve(tokensPath) === resolve(outPath)) {
      throw new Error('project_manager_dedicated_reader_required')
    }
    if (vaultPath !== projectManagerPolicy.vaultPath || vaultField !== projectManagerPolicy.vaultField) {
      throw new Error('project_manager_vault_record_override_refused')
    }
    if (!forgejoValidation || forgejoValidation.expectedLogin !== projectManagerPolicy.expectedLogin) {
      throw new Error('project_manager_forgejo_validation_required')
    }
    if (!hostCredentialConfig) throw new Error('project_manager_host_custody_config_required')
    forgejoCustody = projectManagerCustody(hostCredentialConfig)
    if (!isAbsolute(outPath) || resolve(outPath) !== resolve(forgejoCustody.projectManagerOutput)
      || resolve(outPath) === resolve(forgejoCustody.developerOutput)) {
      throw new Error('project_manager_output_binding_mismatch')
    }
    if (!repositoryPolicyFile || forgejoRequiredPushRepos.length) {
      throw new Error('project_manager_repository_discovery_required')
    }
    forgejoValidation.repositoryDiscovery = projectManagerRepositoryPolicy(repositoryPolicyFile)
    forgejoValidation.requireNonAdmin = true
    forgejoValidation.requireWriteCapability = true
  }
  return { tokensPath, outPath, vaultUrl, vaultPath, vaultField, uid, gid, tokenLabel, role, authRole, diagnostics, forgejoValidation, forgejoCustody }
}

export function loadBootstrapMaster(tokensPath: string): string {
  return loadVaultAuthToken(tokensPath, 'bootstrap_master')
}

export function loadVaultAuthToken(tokensPath: string, authRole = 'bootstrap_master'): string {
  const dedicated = authRole === projectManagerPolicy.authRole
  const raw = dedicated ? readPrivateTextFile(tokensPath, 'project_manager_reader_file_custody_invalid') : readFileSync(tokensPath, 'utf8')
  let parsed: unknown
  try {
    parsed = JSON.parse(raw)
  } catch {
    throw new Error('bootstrap token file is not valid JSON')
  }
  if (!parsed || typeof parsed !== 'object' || Array.isArray(parsed)) {
    throw new Error('bootstrap token file must contain a JSON object')
  }
  const role = normalizeAuthRole(authRole)
  if (dedicated) {
    const entries = Object.entries(parsed)
    if (entries.length !== 1 || entries[0][0] !== role
      || typeof entries[0][1] !== 'string' || !entries[0][1].trim()) {
      throw new Error('project_manager_dedicated_reader_entry_required')
    }
    return entries[0][1].trim()
  }
  for (const key of authRoleKeyCandidates(role)) {
    const token = String((parsed as Record<string, unknown>)[key] ?? '').trim()
    if (token) return token
  }
  throw new Error(`${role} token is missing`)
}

function readPrivateTextFile(path: string, errorCode: string): string {
  let fd: number | undefined
  try {
    fd = openSync(path, constants.O_RDONLY | constants.O_NOFOLLOW | constants.O_NONBLOCK)
    const stat = fstatSync(fd)
    if (!stat.isFile() || (stat.mode & 0o077) !== 0
      || stat.uid !== process.getuid?.() || stat.gid !== process.getgid?.()) throw new Error(errorCode)
    return readFileSync(fd, 'utf8')
  } catch {
    throw new Error(errorCode)
  } finally {
    if (fd !== undefined) closeSync(fd)
  }
}

function projectManagerCustody(path: string): NonNullable<CliOpts['forgejoCustody']> {
  // This existing host config contains paths and selectors, not credentials.
  const text = readPrivateTextFile(path, 'project_manager_host_custody_config_invalid')
  const values = text.split(/\r?\n/).filter(line => line.startsWith('FORGEJO_CODEX_GW_PUSH_PAT_PATH='))
  const developerOutput = values[0]?.slice('FORGEJO_CODEX_GW_PUSH_PAT_PATH='.length).trim() ?? ''
  if (values.length !== 1 || !isAbsolute(developerOutput)
    || basename(projectManagerPolicy.outputBasename) !== projectManagerPolicy.outputBasename) {
    throw new Error('project_manager_host_custody_config_invalid')
  }
  return { developerOutput, projectManagerOutput: resolve(dirname(developerOutput), projectManagerPolicy.outputBasename) }
}

function assertProjectManagerCustody(opts: CliOpts): void {
  if (!opts.forgejoCustody) return
  const readerPath = realpathSync(opts.tokensPath)
  const destination = resolve(realpathSync(dirname(opts.outPath)), basename(opts.outPath))
  const developerDestination = resolve(realpathSync(dirname(opts.forgejoCustody.developerOutput)), basename(opts.forgejoCustody.developerOutput))
  if (destination === readerPath || destination === developerDestination) {
    throw new Error('pm_custody_destination_collision')
  }
  const reader = lstatSync(opts.tokensPath)
  try {
    const output = lstatSync(opts.outPath)
    if (!output.isFile() || (output.dev === reader.dev && output.ino === reader.ino)) {
      throw new Error('pm_custody_destination_collision')
    }
  } catch (err) {
    if ((err as NodeJS.ErrnoException).code !== 'ENOENT') throw err
  }
}

function projectManagerRepositoryPolicy(path: string): NonNullable<ForgejoValidation['repositoryDiscovery']> {
  let value: unknown
  try { value = JSON.parse(readFileSync(path, 'utf8')) } catch { throw new Error('project_manager_repository_policy_invalid') }
  const owners = (value as { repo_owners?: unknown })?.repo_owners
  if (!Array.isArray(owners) || !owners.length || owners.some(owner => typeof owner !== 'string' || !/^[A-Za-z0-9_.-]+$/.test(owner))) {
    throw new Error('project_manager_repository_policy_invalid')
  }
  const { repositoryPageSize: pageSize, repositoryMaxPages: maxPages } = projectManagerPolicy
  if (!Number.isSafeInteger(pageSize) || pageSize < 1 || !Number.isSafeInteger(maxPages) || maxPages < 1) {
    throw new Error('project_manager_repository_policy_invalid')
  }
  return { owners: [...new Set(owners.map(owner => owner.toLowerCase()))], pageSize, maxPages }
}

export async function fetchKaiToken(opts: CliOpts, bootstrapToken: string): Promise<string> {
  validateVaultPathTemplate(opts.vaultPath, false)
  const url = vaultFieldUrl(opts.vaultUrl, opts.vaultPath, opts.vaultField)
  let res: Response
  try {
    res = await fetch(url, {
      headers: {
        Authorization: `Bearer ${bootstrapToken}`,
      },
      redirect: 'error',
    })
  } catch (err) {
    if (opts.role === 'project-manager' && opts.tokenLabel === 'forgejo') throw new Error('vault fetch request failed')
    throw new Error(`vault fetch failed: ${redactDiagnostic(errorMessage(err))}`)
  }
  if (!res.ok) {
    throw new Error(`vault fetch failed with status ${res.status} for ${tokenDiagnostic(opts)}`)
  }
  const value = (await res.text()).trim()
  if (!value) throw new Error(`vault returned an empty token for ${tokenDiagnostic(opts)}`)
  return value
}

export async function validateForgejoToken(
  validation: ForgejoValidation,
  token: string,
  fetchImpl: typeof fetch = fetch,
): Promise<void> {
  const base = validatedForgejoBaseUrl(validation.url)
  const expectedLogin = normalizeForgejoExpectedLogin(validation.expectedLogin)
  let requiredPushRepos = [...new Set(validation.requiredPushRepos.map(normalizeForgejoRepo))]
  if (!requiredPushRepos.length && !validation.repositoryDiscovery) throw new Error('forgejo_validation_required_push_repos_missing')
  const headers = {
    Accept: 'application/json',
    Authorization: `token ${token}`,
    'User-Agent': 'alloyium-forgejo-credential-materializer/1',
  }

  const user = await fetchForgejoJson(new URL('/api/v1/user', base), headers, fetchImpl, 'user')
  if (!user || typeof user !== 'object' || Array.isArray(user)) {
    throw new Error('forgejo_validation_user_response_invalid')
  }
  if ((user as Record<string, unknown>).login !== expectedLogin) {
    throw new Error('forgejo_validation_login_mismatch')
  }

  if (validation.requireNonAdmin && (user as Record<string, unknown>).is_admin !== false) {
    throw new Error('forgejo_validation_nonadmin_required')
  }

  if (validation.repositoryDiscovery) {
    requiredPushRepos = await discoverProjectManagerRepos(base, headers, validation.repositoryDiscovery, fetchImpl)
  }
  for (const repo of requiredPushRepos) {
    const [owner, name] = normalizeForgejoRepo(repo).split('/')
    const endpoint = new URL(`/api/v1/repos/${encodeURIComponent(owner)}/${encodeURIComponent(name)}`, base)
    const body = await fetchForgejoJson(endpoint, headers, fetchImpl, 'repo')
    if (!body || typeof body !== 'object' || Array.isArray(body)) {
      throw new Error('forgejo_validation_repo_response_invalid')
    }
    const permissions = (body as Record<string, unknown>).permissions
    if (!permissions || typeof permissions !== 'object' || Array.isArray(permissions)
      || (permissions as Record<string, unknown>).push !== true) {
      throw new Error('forgejo_validation_push_denied')
    }
    if (validation.requireNonAdmin && (permissions as Record<string, unknown>).admin !== false) {
      throw new Error('forgejo_validation_repo_nonadmin_required')
    }
    if (validation.requireWriteCapability) {
      await validateReceivePackDiscovery(base, owner, name, expectedLogin, token, fetchImpl)
    }
  }
}

async function discoverProjectManagerRepos(
  base: URL,
  headers: Record<string, string>,
  policy: NonNullable<ForgejoValidation['repositoryDiscovery']>,
  fetchImpl: typeof fetch,
): Promise<string[]> {
  const repos = new Set<string>()
  const seen = new Set<string>()
  for (let page = 1; page <= policy.maxPages; page++) {
    const endpoint = new URL('/api/v1/user/repos', base)
    endpoint.searchParams.set('limit', String(policy.pageSize))
    endpoint.searchParams.set('page', String(page))
    const body = await fetchForgejoJson(endpoint, headers, fetchImpl, 'repo')
    if (!Array.isArray(body)) throw new Error('project_manager_repository_discovery_invalid')
    if (!body.length) {
      if (!repos.size) throw new Error('project_manager_repository_discovery_empty')
      return [...repos]
    }
    let advanced = false
    for (const item of body) {
      if (!item || typeof item !== 'object' || typeof item.full_name !== 'string'
        || typeof item.permissions?.push !== 'boolean') throw new Error('project_manager_repository_discovery_invalid')
      const repo = normalizeForgejoRepo(item.full_name)
      if (!seen.has(repo)) advanced = true
      seen.add(repo)
      if (!item.permissions.push) continue
      if (!policy.owners.includes(repo.split('/')[0].toLowerCase())) throw new Error('project_manager_repository_owner_unapproved')
      repos.add(repo)
    }
    if (!advanced) throw new Error('project_manager_repository_discovery_stalled')
  }
  throw new Error('project_manager_repository_discovery_incomplete')
}

// Account push permission does not prove PAT write scope. Check the Git
// receive-pack discovery gate without sending a pack or changing a ref.
async function validateReceivePackDiscovery(
  base: URL,
  owner: string,
  name: string,
  login: string,
  token: string,
  fetchImpl: typeof fetch,
): Promise<void> {
  const endpoint = new URL(`/${encodeURIComponent(owner)}/${encodeURIComponent(name)}.git/info/refs`, base)
  endpoint.searchParams.set('service', 'git-receive-pack')
  let response: Response
  try {
    response = await fetchImpl(endpoint, {
      method: 'GET',
      headers: {
        Accept: 'application/x-git-receive-pack-advertisement',
        Authorization: `Basic ${Buffer.from(`${login}:${token}`).toString('base64')}`,
        'Cache-Control': 'no-cache',
        'User-Agent': 'alloyium-forgejo-credential-materializer/1',
      },
      redirect: 'error',
      signal: AbortSignal.timeout(forgejoValidationTimeoutMs()),
    })
  } catch {
    throw new Error('forgejo_validation_receive_pack_request_failed')
  }
  try {
    if (response.status !== 200) throw new Error(`forgejo_validation_receive_pack_http_${response.status}`)
    const mediaType = response.headers.get('Content-Type')?.split(';')[0]?.trim().toLowerCase()
    if (response.redirected || mediaType !== 'application/x-git-receive-pack-advertisement') {
      throw new Error('forgejo_validation_receive_pack_response_invalid')
    }
    const reader = response.body?.getReader()
    if (!reader) throw new Error('forgejo_validation_receive_pack_response_invalid')
    // Read only the fixed service announcement. Ref advertisements can be large.
    const expected = new TextEncoder().encode('001f# service=git-receive-pack\n0000')
    let matched = 0
    try {
      while (matched < expected.length) {
        const { done, value } = await reader.read()
        if (done) break
        for (const byte of value) {
          if (byte !== expected[matched]) throw new Error('invalid service announcement')
          if (++matched === expected.length) break
        }
      }
      if (matched !== expected.length) throw new Error('incomplete service announcement')
    } catch {
      throw new Error('forgejo_validation_receive_pack_response_invalid')
    } finally {
      await reader.cancel().catch(() => {})
      reader.releaseLock()
    }
  } finally {
    if (response.body && !response.body.locked) await response.body.cancel().catch(() => {})
  }
}

function forgejoValidationTimeoutMs(): number {
  const value = Number(process.env.ALLOYIUM_FORGEJO_VALIDATION_TIMEOUT_MS ?? 10_000)
  if (!Number.isInteger(value) || value < 1 || value > 2_147_483_647) {
    throw new Error('forgejo_validation_timeout_invalid')
  }
  return value
}

export function writeSecretFile(outPath: string, value: string, uid: number, gid: number, strictCustody = false): void {
  mkdirSync(dirname(outPath), { recursive: true })
  const tmp = `${outPath}.tmp-${strictCustody ? randomUUID() : process.pid}`
  try {
    writeFileSync(tmp, `${value}\n`, { mode: 0o600, ...(strictCustody ? { flag: 'wx' } : {}) })
    try {
      chownSync(tmp, uid, gid)
    } catch (err) {
      const code = typeof err === 'object' && err != null ? (err as any).code : undefined
      if (code !== 'EPERM' && code !== 'EINVAL') throw err
    }
    chmodSync(tmp, 0o600)
    if (strictCustody) {
      const stat = lstatSync(tmp)
      if (stat.uid !== uid || stat.gid !== gid) throw new Error('project_manager_output_ownership_invalid')
    }
    renameSync(tmp, outPath)
    chmodSync(outPath, 0o600)
  } catch (err) {
    rmSync(tmp, { force: true })
    throw err
  }
}

export async function materializeKaiTokenMain(argv = Bun.argv.slice(2), env: Env = process.env, resolver?: RuntimeConfigResolver | null): Promise<number> {
  let redis: RedisClient | undefined
  let opts: CliOpts | null = null
  try {
    if (resolver === undefined) {
      if (!env.REDIS_URL?.trim()) throw new Error('vault_config_unavailable')
      redis = new RedisClient(env.REDIS_URL)
      resolver = runtimeConfigResolverFromRedis(redis, env)
    }
    const roleIndex = argv.lastIndexOf('--role')
    const subject = env.A2A_AGENT_ID ?? (roleIndex >= 0
      ? normalizeRole(requiredValue(argv, roleIndex + 1, '--role'))
      : env.ALLOYIUM_AGENT_ROLE ?? env.AGENT_ROLE)
    const policy = await readVaultConfig(resolver, subject, VAULT_MATERIALIZATION_CONFIG_KEY)
    opts = parseArgs(argv, env, policy)
    if (opts.diagnostics) {
      console.error(`[materialize-token] ${redactedOptions(opts)}`)
    }
    assertProjectManagerCustody(opts)
    const bootstrapToken = loadVaultAuthToken(opts.tokensPath, opts.authRole)
    const token = await fetchKaiToken(opts, bootstrapToken)
    if (opts.forgejoValidation) {
      await validateForgejoToken(opts.forgejoValidation, token)
    }
    writeSecretFile(opts.outPath, token, opts.uid, opts.gid, opts.role === 'project-manager' && opts.tokenLabel === 'forgejo')
    if (opts.diagnostics) {
      console.error(`[materialize-token] wrote label=${opts.tokenLabel} role=${opts.role} out=${redactPath(opts.outPath)}`)
    }
    return 0
  } catch (err) {
    const prefix = opts ? ` label=${opts.tokenLabel} role=${opts.role}` : ''
    console.error(`[materialize-token] failed${prefix}: ${redactDiagnostic(errorMessage(err))}`)
    return 1
  } finally {
    redis?.close()
  }
}

export function normalizeTokenLabel(input: string | undefined): TokenLabel {
  const key = String(input ?? '').trim().toLowerCase()
  const label = LABEL_ALIASES[key]
  if (!label) throw new Error(`unknown token label ${JSON.stringify(input)}; expected ${Object.keys(TOKEN_LABELS).join(', ')}`)
  return label
}

export function normalizeRole(input: string | undefined): AgentRole {
  const key = String(input ?? '').trim().toLowerCase()
  const role = ROLE_ALIASES[key]
  if (!role) throw new Error(`unknown role ${JSON.stringify(input)}; expected ${AGENT_ROLES.join(', ')}`)
  return role
}

export function normalizeAuthRole(input: string | undefined): string {
  const key = String(input ?? '').trim()
  if (!/^[A-Za-z0-9][A-Za-z0-9_-]{0,63}$/.test(key)) {
    throw new Error(`unknown auth role ${JSON.stringify(input)}`)
  }
  return key
}

export function redactDiagnostic(input: string): string {
  return input
    .replace(/((?:secret|token|value)[_-]?(?:prefix|preview|sample)["']?\s*[:=]\s*["']?)[A-Za-z0-9._~+/=-]{4,}/gi, '$1[redacted]')
    .replace(/(Authorization:\s*(?:Bearer|token)\s+)[^\s'"]+/gi, '$1[redacted]')
    .replace(/(bearer\s+)[A-Za-z0-9._~+/=-]{8,}/gi, '$1[redacted]')
    .replace(/(token=)[^&\s'"]+/gi, '$1[redacted]')
    .replace(/(access_token=)[^&\s'"]+/gi, '$1[redacted]')
    .replace(/(sha1["']?\s*[:=]\s*["']?)[0-9a-f]{8,}/gi, '$1[redacted]')
    .replace(/\/\/([^/@\s]+)@/g, '//[redacted]@')
    .replace(/[A-Za-z0-9_-]{40,}/g, '[redacted]')
}

export function rolePathSegment(label: TokenLabel, role: AgentRole): string {
  if (label === 'taskboard' && role === 'qa') return 'agent-qa-agent'
  return ROLE_PATH_SEGMENTS[role]
}

function materializedPath(template: string, label: TokenLabel, role: AgentRole): string {
  return template.replaceAll('{role}', rolePathSegment(label, role))
}

function vaultFieldUrl(vaultUrl: string, vaultPath: string, vaultField: string): string {
  const base = new URL(vaultUrl)
  const encodedPath = vaultPath.split('/').filter(Boolean).map(encodeURIComponent).join('/')
  const encodedField = encodeURIComponent(vaultField)
  return new URL(`/v1/secrets/${encodedPath}/field/${encodedField}`, base).toString()
}

function redactedOptions(opts: CliOpts): string {
  return [
    `label=${opts.tokenLabel}`,
    `role=${opts.role}`,
    `auth_role=${opts.authRole ?? 'bootstrap_master'}`,
    `vault=configured`,
    `path_label=${tokenPathLabel(opts)}`,
    `field=${opts.vaultField}`,
    `out=${redactPath(opts.outPath)}`,
    `forgejo_validation=${opts.forgejoValidation ? 'enabled' : 'disabled'}`,
    `forgejo_expected_login=${opts.forgejoValidation ? 'required' : 'not-required'}`,
    `forgejo_push_repos=${opts.forgejoValidation?.requiredPushRepos.length ?? 0}`,
    `forgejo_repo_source=${opts.forgejoValidation?.repositoryDiscovery ? 'membership-discovery' : 'explicit'}`,
  ].join(' ')
}

function tokenDiagnostic(opts: CliOpts): string {
  return `label=${opts.tokenLabel} role=${opts.role} path_label=${tokenPathLabel(opts)}`
}

function tokenPathLabel(opts: CliOpts): string {
  const spec = TOKEN_LABELS[opts.tokenLabel]
  return spec.roleScoped ? `${opts.tokenLabel}:${opts.role}:api_token` : `${opts.tokenLabel}:daemon-token`
}

function redactPath(input: string): string {
  const base = input.split('/').filter(Boolean).pop()
  return base ? `.../${base}` : '[redacted-path]'
}

function requiredValue(argv: string[], index: number, flag: string): string {
  const value = argv[index]
  if (value == null || value.startsWith('-')) throw new Error(`option ${flag} needs a value`)
  return value
}

function parseNumber(value: string, flag: string): number {
  const n = Number(value)
  if (!Number.isInteger(n) || n < 0) throw new Error(`option ${flag} needs a non-negative integer`)
  return n
}

function buildForgejoValidation(
  tokenLabel: TokenLabel,
  url: string,
  expectedLogin: string,
  requiredPushRepos: string[],
  allowDiscovery = false,
): ForgejoValidation | undefined {
  const validationRequested = !!(url.trim() || expectedLogin.trim() || requiredPushRepos.length)
  if (!validationRequested) return undefined
  if (tokenLabel !== 'forgejo') throw new Error('Forgejo validation requires --label forgejo')
  if (!url.trim()) throw new Error('Forgejo validation requires --forgejo-url')
  const normalizedUrl = validatedForgejoBaseUrl(url).toString()
  if (!expectedLogin.trim()) throw new Error('Forgejo validation requires --forgejo-expected-login')
  const normalizedExpectedLogin = normalizeForgejoExpectedLogin(expectedLogin)
  const normalizedRepos = [...new Set(requiredPushRepos.map(normalizeForgejoRepo))]
  if (!normalizedRepos.length && !allowDiscovery) throw new Error('Forgejo validation requires --forgejo-required-push-repo')
  return {
    url: normalizedUrl,
    expectedLogin: normalizedExpectedLogin,
    requiredPushRepos: normalizedRepos,
  }
}

function parseForgejoRepoList(input: string): string[] {
  if (!input.trim()) return []
  return input.split(/[\s,]+/).filter(Boolean).map(normalizeForgejoRepo)
}

function normalizeForgejoRepo(input: string): string {
  const repo = String(input).trim()
  if (!/^[A-Za-z0-9_.-]{1,255}\/[A-Za-z0-9_.-]{1,255}$/.test(repo)) {
    throw new Error('invalid Forgejo required push repository')
  }
  return repo
}

function normalizeForgejoExpectedLogin(input: string): string {
  const login = String(input).trim()
  if (!/^[A-Za-z0-9_.-]{1,255}$/.test(login)) {
    throw new Error('invalid Forgejo expected login')
  }
  return login
}

function validatedForgejoBaseUrl(input: string): URL {
  let url: URL
  try {
    url = new URL(input)
  } catch {
    throw new Error('invalid Forgejo validation URL')
  }
  if (!['http:', 'https:'].includes(url.protocol) || url.username || url.password) {
    throw new Error('invalid Forgejo validation URL')
  }
  url.pathname = '/'
  url.search = ''
  url.hash = ''
  return url
}

async function fetchForgejoJson(
  url: URL,
  headers: Record<string, string>,
  fetchImpl: typeof fetch,
  kind: 'user' | 'repo',
): Promise<unknown> {
  let response: Response
  try {
    response = await fetchImpl(url, {
      headers,
      redirect: 'error',
      signal: AbortSignal.timeout(forgejoValidationTimeoutMs()),
    })
  } catch {
    throw new Error(`forgejo_validation_${kind}_request_failed`)
  }
  if (!response.ok) throw new Error(`forgejo_validation_${kind}_http_${response.status}`)
  try {
    return await response.json()
  } catch {
    throw new Error(`forgejo_validation_${kind}_response_invalid`)
  }
}

function numberFromEnv(value: string | undefined, fallback: number): number {
  if (!value?.trim()) return fallback
  const n = Number(value)
  return Number.isInteger(n) && n >= 0 ? n : fallback
}

function firstNonBlank(...values: Array<string | undefined>): string | undefined {
  for (const value of values) {
    const trimmed = value?.trim()
    if (trimmed) return trimmed
  }
  return undefined
}

function truthy(value: string | undefined): boolean {
  return ['1', 'true', 'yes', 'on'].includes(String(value ?? '').trim().toLowerCase())
}

function errorMessage(err: unknown): string {
  return err instanceof Error ? err.message : String(err)
}

function authRoleKeyCandidates(role: string): string[] {
  const candidates = [
    role,
    role.replaceAll('-', '_'),
  ]
  if (role.startsWith('agent-')) {
    const bare = role.replace(/^agent-/, '')
    candidates.push(bare, bare.replaceAll('-', '_'))
  } else {
    const agent = `agent-${role}`
    candidates.push(agent, agent.replaceAll('-', '_'))
  }
  return [...new Set(candidates)]
}

if (import.meta.main) {
  process.exit(await materializeKaiTokenMain())
}
