// One canonical Forgejo repository name for every access decision (review #831 SA-1 / G3b-B1).
//
// Forgejo resolves `<repo>.git` to `<repo>` and `<repo>.wiki` to the wiki of `<repo>`, and it matches
// owner and repository names without case. A decision that compares the raw name therefore lets an
// alias escape a rule that names the canonical repository. The scope grammar, the custody matcher and
// the contract validator use the functions of this module, so they cannot disagree on a name.
//
// Rule: the issuer refuses a repository name that is not canonical (a reserved suffix or a Forgejo
// reserved name) with the named error REPOSITORY_NAME_NOT_CANONICAL. It accepts a case variant of a
// canonical name, because Forgejo resolves it to the same repository and policy patterns name owners in
// both cases (`sample-org`, `sample-org`); every comparison uses `canonicalRepositoryKey`.

/** The named refusal of a non-canonical repository name. A protocol error code, not a tunable. */
export const REPOSITORY_NAME_NOT_CANONICAL = 'repository_name_not_canonical'

// Forgejo name rules (models/user ValidateUser, models/repo IsUsableRepoName). These are protocol
// limits of the forge, not tunables: an owner is 1-40 ASCII characters, starts and ends with a letter
// or digit and has no two separators together; a repository is 1-100 ASCII characters.
const OWNER_RE = /^[A-Za-z0-9](?:[A-Za-z0-9_.-]{0,38}[A-Za-z0-9])?$/
const OWNER_SEPARATOR_RUN_RE = /[-._]{2,}/
const REPOSITORY_RE = /^[A-Za-z0-9_.-]{1,100}$/
const RESERVED_REPOSITORY_NAMES = new Set(['.', '..', '-'])
// Forgejo reserved repository-name patterns `*.git`, `*.wiki`, `*.rss`, `*.atom`.
const RESERVED_SUFFIX_RE = /\.(?:git|wiki|rss|atom)$/i
// The suffixes that Forgejo resolves to the parent repository (`.git`) or to its wiki (`.wiki`).
const ALIAS_SUFFIX_RE = /\.(?:git|wiki)$/

/** The `owner/repo` segment of a `forgejo:repo:` scope or pattern, or null for any other text. */
export function scopeRepositoryName(scope: string): string | null {
  const match = /^forgejo:repo:([^:]*):/.exec(scope)
  return match ? match[1]! : null
}

/**
 * The comparison key of a repository name: lower case, every trailing `.git` removed and `<repo>.wiki`
 * mapped to `<repo>`, repeated until stable (`x.wiki.git` -> `x`). Use it on both sides of a compare.
 */
export function canonicalRepositoryKey(fullName: string): string {
  let key = fullName.toLowerCase()
  for (let next = key.replace(ALIAS_SUFFIX_RE, ''); next !== key && next.length > 0; next = key.replace(ALIAS_SUFFIX_RE, '')) key = next
  return key
}

/** True when `owner/repo` follows the Forgejo name rules and carries no reserved name or suffix. */
export function isCanonicalRepositoryName(fullName: string): boolean {
  const parts = fullName.split('/')
  if (parts.length !== 2) return false
  const [owner, repo] = parts as [string, string]
  if (!OWNER_RE.test(owner) || OWNER_SEPARATOR_RUN_RE.test(owner)) return false
  return REPOSITORY_RE.test(repo) && !RESERVED_REPOSITORY_NAMES.has(repo) && !RESERVED_SUFFIX_RE.test(repo)
}

/** The named refusal for a `forgejo:repo:` scope whose repository name is not canonical, else null. */
export function scopeRepositoryRefusal(scope: string): typeof REPOSITORY_NAME_NOT_CANONICAL | null {
  const name = scopeRepositoryName(scope)
  return name !== null && !isCanonicalRepositoryName(name) ? REPOSITORY_NAME_NOT_CANONICAL : null
}
