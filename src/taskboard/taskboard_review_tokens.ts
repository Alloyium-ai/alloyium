import { readFileSync } from 'node:fs'

type Env = Record<string, string | undefined>

export type CanonicalReviewRole = 'code-reviewer' | 'security-auditor' | 'qa'

const REVIEW_ROLE_ALIASES: Record<string, CanonicalReviewRole> = {
  'code-reviewer': 'code-reviewer',
  code_reviewer: 'code-reviewer',
  codereviewer: 'code-reviewer',
  'code-review': 'code-reviewer',
  reviewer: 'code-reviewer',
  'agent-code-reviewer': 'code-reviewer',
  'security-auditor': 'security-auditor',
  security_auditor: 'security-auditor',
  securityauditor: 'security-auditor',
  'security-reviewer': 'security-auditor',
  security: 'security-auditor',
  'agent-security-auditor': 'security-auditor',
  qa: 'qa',
  'qa-agent': 'qa',
  qa_agent: 'qa',
  tester: 'qa',
  'quality-assurance': 'qa',
  'agent-qa': 'qa',
  'agent-qa-agent': 'qa',
}

const REVIEW_TOKEN_PREFIXES = ['TASKBOARD_REVIEW_TOKEN_', 'TASKBOARD_V2_REVIEW_TOKEN_'] as const
const REVIEW_TOKEN_ENV_FILES = [
  'TASKBOARD_REVIEW_TOKENS_ENV',
  'TASKBOARD_REVIEW_TOKENS_ENV_FILE',
  'TASKBOARD_V2_TOKENS_ENV',
  'TASKBOARD_V2_TOKENS_ENV_FILE',
] as const
const GENERIC_V2_TOKEN_KEYS = [
  'TASKBOARD_V2_BEARER_TOKEN',
  'TASKBOARD_V2_API_TOKEN',
  'TASKBOARD_ORG_BEARER_TOKEN',
  'TASKBOARD_ORG_API_TOKEN',
] as const

export function reviewTokenForRole(roleKey: string, tokens: Record<string, string | undefined>): string | null {
  const role = canonicalReviewRole(roleKey)
  if (!role) return null
  const suffix = reviewRoleEnvSuffix(role)
  return tokens[`TASKBOARD_REVIEW_TOKEN_${suffix}`]?.trim() || tokens[`TASKBOARD_V2_REVIEW_TOKEN_${suffix}`]?.trim() || null
}

/** Every accepted review role key and its canonical role, for whole-family checks. */
export function reviewRoleAliasEntries(): Array<[string, CanonicalReviewRole]> {
  return Object.entries(REVIEW_ROLE_ALIASES)
}

export function canonicalReviewRole(roleKey: unknown): CanonicalReviewRole | null {
  if (typeof roleKey !== 'string') return null
  const key = roleKey.trim().toLowerCase()
  return REVIEW_ROLE_ALIASES[key] ?? REVIEW_ROLE_ALIASES[key.replace(/[\s_]+/g, '-')] ?? null
}

export function reviewTokensFromEnv(env: Env = process.env): Record<string, string | undefined> {
  const tokens: Record<string, string | undefined> = {}
  for (const fileTokens of reviewTokenEnvFiles(env)) Object.assign(tokens, fileTokens)
  for (const [key, value] of Object.entries(env)) {
    if (isTaskboardV2TokenMaterialKey(key) && value?.trim()) tokens[key] = value.trim()
  }
  return tokens
}

export function taskboardV2TokenFromEnv(env: Env = process.env, reviewTokens = reviewTokensFromEnv(env)): string {
  // Generic V2 reads and per-role verdict writes are separate authorities. Never promote a
  // role-scoped verdict credential into the generic V2 client merely because no generic token
  // was configured; doing so broadens the credential's use and masks configuration failures.
  for (const key of GENERIC_V2_TOKEN_KEYS) {
    const direct = env[key]?.trim()
    if (direct) return direct
    const fromReviewFile = reviewTokens[key]?.trim()
    if (fromReviewFile) return fromReviewFile
  }
  return ''
}

export function reviewRoleEnvSuffix(roleKey: string): string {
  const canonical = canonicalReviewRole(roleKey)
  return (canonical ?? roleKey).toUpperCase().replace(/[^A-Z0-9]+/g, '_').replace(/^_+|_+$/g, '') || 'UNKNOWN'
}

function isReviewTokenKey(key: string): boolean {
  return REVIEW_TOKEN_PREFIXES.some((prefix) => key.startsWith(prefix))
}

function isGenericV2TokenKey(key: string): boolean {
  return (GENERIC_V2_TOKEN_KEYS as readonly string[]).includes(key)
}

function isTaskboardV2TokenMaterialKey(key: string): boolean {
  return isReviewTokenKey(key) || isGenericV2TokenKey(key)
}
function reviewTokenEnvFiles(env: Env): Array<Record<string, string>> {
  const out: Array<Record<string, string>> = []
  const seen = new Set<string>()
  for (const key of REVIEW_TOKEN_ENV_FILES) {
    const raw = env[key]?.trim()
    if (!raw) continue
    for (const file of raw.split(',').map((part) => part.trim()).filter(Boolean)) {
      if (seen.has(file)) continue
      seen.add(file)
      const parsed = parseEnvFile(file)
      if (parsed) out.push(parsed)
    }
  }
  return out
}

function parseEnvFile(path: string): Record<string, string> | null {
  let raw: string
  try {
    raw = readFileSync(path, 'utf8')
  } catch {
    return null
  }
  const parsed: Record<string, string> = {}
  for (const line of raw.split(/\r?\n/)) {
    const trimmed = line.trim()
    if (!trimmed || trimmed.startsWith('#')) continue
    const assignment = trimmed.startsWith('export ') ? trimmed.slice(7).trim() : trimmed
    const eq = assignment.indexOf('=')
    if (eq <= 0) continue
    const key = assignment.slice(0, eq).trim()
    if (!/^[A-Za-z_][A-Za-z0-9_]*$/.test(key)) continue
    const value = unquoteEnvValue(assignment.slice(eq + 1).trim())
    if (isTaskboardV2TokenMaterialKey(key) && value.trim()) parsed[key] = value.trim()
  }
  return parsed
}

function unquoteEnvValue(value: string): string {
  if (value.length >= 2) {
    const first = value[0]
    const last = value[value.length - 1]
    if ((first === '"' && last === '"') || (first === "'" && last === "'")) return value.slice(1, -1)
  }
  const hash = value.indexOf(' #')
  return hash >= 0 ? value.slice(0, hash).trim() : value
}
