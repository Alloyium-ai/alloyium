// Reviewer-only repository rule shared by scripts/preflight_policy_check.ts and
// scripts/access-canary.ts (ticket 12743, reviews 6592, 6593 and 6594).
//
// config/reviewer-repo-access-contract.dev.json names the repositories, the reviewer roles and
// identities, the permitted verbs and the denied verbs. It is independent of the policy under test.
//
// One rule covers the whole policy: every role, every `agents` entry, every `agent_roles` binding
// and launcher.allowed_scopes is one entry, and no entry may declare a pattern that reaches a
// denied verb on a contract repository. Only reviewer roles, reviewer identities and the launcher
// may reach a permitted verb. A pattern reaches a verb when the issuer's wildcard grammar
// (policyPatternRegExp, the matcher inside scopeMatchesPolicy) matches the verb scope itself or any
// scope below it. So `...:branch:push` covers every branch, and repository and verb wildcards
// (`forgejo:repo:*:branch:push:main`, `forgejo:repo:<repo>:*`) match as the issuer matches them.
// The rule does not apply the issuer's pattern-validity gate: a declared pattern that the issuer
// rejects today still fails, so a later grammar change cannot turn it into a grant unnoticed.
// The issuer decision for each reviewer identity is checked as well.
import { readFileSync } from 'node:fs'
import { evaluatePolicy, policyPatternRegExp, type AccessPolicy, type AccessPolicyAgentEntry } from '../src/access/access_token_issuer.ts'

export type ReviewerRepoContract = {
  repositories: string[]
  reviewer_roles: string[]
  reviewer_identities: string[]
  permitted_verbs: string[]
  denied_verbs: string[]
  /** Roles that may declare `read` only (lead decision G3: PM full access, 2026-11-01). */
  read_only_roles?: string[]
}

export type PolicyEntryKind = 'role' | 'agent' | 'agent_roles' | 'launcher'
export type PolicyEntry = { kind: PolicyEntryKind; subject: string; patterns: string[]; permitted: boolean }
export type EntryViolation = { kind: PolicyEntryKind; subject: string; pattern: string; scope: string; denied: boolean }
export type DecisionViolation = { identity: string; scope: string }

const CONTRACT_LISTS = ['repositories', 'reviewer_roles', 'reviewer_identities', 'permitted_verbs', 'denied_verbs'] as const
const DEFAULT_CONTRACT_FILE = new URL('../config/reviewer-repo-access-contract.dev.json', import.meta.url).pathname

// The issuer's own wildcard probe value: isAllowedPolicyPattern replaces every `*` with it to
// build a concrete scope. Filling the last segment of a pattern the same way gives a member of
// the scope below a verb that the pattern matches, without enumerating any value.
const PROBE_FILL = '1'

// The smallest positive lease. The issuer raises every max_ttl_sec to at least 1, so only the
// scope decides a probe.
const PROBE_TTL_SEC = 1

/** Validate the contract: five non-empty lists of unique strings; permitted and denied verbs are disjoint. */
export function parseReviewerRepoContract(raw: unknown): ReviewerRepoContract {
  if (!raw || typeof raw !== 'object' || Array.isArray(raw)) throw new Error('reviewer repo contract: expected an object')
  const record = raw as Record<string, unknown>
  for (const key of CONTRACT_LISTS) {
    const list = record[key]
    const valid = Array.isArray(list) && list.length > 0 && list.every((item) => typeof item === 'string' && item.length > 0)
    if (!valid || new Set(list as string[]).size !== (list as string[]).length) {
      throw new Error(`reviewer repo contract: ${key} must be a non-empty list of unique strings`)
    }
  }
  const readOnly = record.read_only_roles
  if (readOnly !== undefined && !(Array.isArray(readOnly) && readOnly.length > 0
    && readOnly.every((item) => typeof item === 'string' && item.length > 0) && new Set(readOnly).size === readOnly.length)) {
    throw new Error('reviewer repo contract: read_only_roles must be a non-empty list of unique strings')
  }
  const contract = record as unknown as ReviewerRepoContract
  if (contract.permitted_verbs.some((verb) => contract.denied_verbs.includes(verb))) {
    throw new Error('reviewer repo contract: a verb is both permitted and denied')
  }
  return contract
}

export function loadReviewerRepoContract(file: string = DEFAULT_CONTRACT_FILE): ReviewerRepoContract {
  return parseReviewerRepoContract(JSON.parse(readFileSync(file, 'utf8')))
}

/** The verb scope on a repository, e.g. `forgejo:repo:<repo>:branch:push`. */
export function verbScope(repo: string, verb: string): string {
  return `forgejo:repo:${repo}:${verb}`
}

/** The member below `scope` that `pattern` would match: its last segment with every `*` filled. */
function memberBelow(scope: string, pattern: string): string {
  return `${scope}:${pattern.slice(pattern.lastIndexOf(':') + 1).replaceAll('*', PROBE_FILL)}`
}

/** True when the issuer wildcard grammar of `pattern` matches `scope` or any scope below it. */
export function patternReaches(pattern: string, scope: string): boolean {
  const grammar = policyPatternRegExp(pattern)
  return grammar.test(scope) || grammar.test(memberBelow(scope, pattern))
}

function scopesOf(entry: AccessPolicyAgentEntry | undefined): string[] {
  if (!entry) return []
  return (Array.isArray(entry) ? entry : entry.scopes ?? []).map(String)
}

/** Every role, `agents` entry, `agent_roles` binding and the launcher allowlist of the policy. */
export function policyEntries(policy: AccessPolicy, contract: ReviewerRepoContract): PolicyEntry[] {
  const roles = policy.roles ?? {}
  const ownRole = (name: string) => (Object.hasOwn(roles, name) ? roles[name] : undefined)
  return [
    ...Object.entries(roles).map(([name, entry]) => ({
      kind: 'role' as const, subject: name, patterns: scopesOf(entry), permitted: contract.reviewer_roles.includes(name),
    })),
    ...Object.entries(policy.agents ?? {}).map(([id, entry]) => ({
      kind: 'agent' as const, subject: id, patterns: scopesOf(entry), permitted: contract.reviewer_identities.includes(id),
    })),
    ...Object.entries(policy.agent_roles ?? {}).map(([id, names]) => ({
      kind: 'agent_roles' as const, subject: id,
      patterns: (Array.isArray(names) ? names : []).flatMap((name) => scopesOf(ownRole(String(name)))),
      permitted: contract.reviewer_identities.includes(id),
    })),
    { kind: 'launcher' as const, subject: 'launcher', patterns: (policy.launcher?.allowed_scopes ?? []).map(String), permitted: true },
  ]
}

/** True when the repository segment of a Forgejo pattern is a wildcard (e.g. `forgejo:repo:<org>/*:read`). */
export function repositoryWildcard(pattern: string): boolean {
  const match = /^forgejo:repo:([^:]+):/.exec(pattern)
  return match !== null && match[1]!.includes('*')
}

/**
 * Every entry pattern that reaches a denied verb, or a permitted verb outside the permitted entries.
 * A pattern with a repository wildcard is not a declaration on a contract repository: the custody
 * overlay in the evaluator (access_custody.ts, lead decision G3) decides those scopes per subject,
 * and reviewerIdentityDecisionViolations plus the canaries check the decisions. A role in
 * `read_only_roles` may declare `read`.
 */
export function reviewerRepoViolations(policy: AccessPolicy, contract: ReviewerRepoContract): EntryViolation[] {
  const found: EntryViolation[] = []
  const entries = policyEntries(policy, contract)
  // Repository-wildcard patterns of non-reviewer entries are custody-governed. The launcher lists
  // them because CI Gate 1 makes it the union of the launchable roles, so the same patterns are
  // custody-governed there too; any other launcher or reviewer pattern is checked as declared.
  const governed = new Set(entries.filter((entry) => entry.kind === 'role' && !entry.permitted)
    .flatMap((entry) => entry.patterns.filter(repositoryWildcard)))
  const exempt = (entry: PolicyEntry, pattern: string) => repositoryWildcard(pattern)
    && (entry.kind === 'launcher' ? governed.has(pattern) : !entry.permitted)
  for (const entry of entries) {
    const readOnly = entry.kind === 'role' && (contract.read_only_roles ?? []).includes(entry.subject)
    const verbs = [...contract.denied_verbs, ...(entry.permitted ? [] : contract.permitted_verbs.filter((verb) => !(readOnly && verb === 'read')))]
    for (const repo of contract.repositories) {
      for (const verb of verbs) {
        const scope = verbScope(repo, verb)
        for (const pattern of entry.patterns.filter((candidate) => !exempt(entry, candidate) && patternReaches(candidate, scope))) {
          found.push({ kind: entry.kind, subject: entry.subject, pattern, scope, denied: contract.denied_verbs.includes(verb) })
        }
      }
    }
  }
  return found
}

/**
 * Denied verbs that the issuer grants to a reviewer identity. Each verb is probed with its own
 * scope and with one member below it for every policy pattern that reaches it, so the probe set
 * covers every branch that any pattern can grant.
 */
export async function reviewerIdentityDecisionViolations(policy: AccessPolicy, contract: ReviewerRepoContract): Promise<DecisionViolation[]> {
  const patterns = [...new Set(policyEntries(policy, contract).flatMap((entry) => entry.patterns))]
  const found: DecisionViolation[] = []
  for (const repo of contract.repositories) {
    for (const verb of contract.denied_verbs) {
      const scope = verbScope(repo, verb)
      const fills = patterns.filter((pattern) => patternReaches(pattern, scope)).map((pattern) => memberBelow(scope, pattern))
      for (const identity of contract.reviewer_identities) {
        for (const probe of [...new Set([scope, ...fills])]) {
          if ((await evaluatePolicy(policy, identity, probe, PROBE_TTL_SEC)).ok) found.push({ identity, scope: probe })
        }
      }
    }
  }
  return found
}
