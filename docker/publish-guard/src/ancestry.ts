// Ticket 13448: ancestry checks. The audited range is merge-base(BASE, HEAD)..HEAD, the commits a
// pull request newly publishes; a range cut from another release line is rejected.
import type { GuardConfig } from './config.ts'
import { listRefs, mergeBase, revList, type Repo } from './git.ts'
import type { Finding } from './report.ts'

/** The audited range, or the ancestry finding that makes it meaningless. */
export type Ancestry = { mergeBase: string | null; count: number; commits: string[]; findings: Finding[] }

/** Translate a branch glob (`*` is the only wildcard, within one path segment) to an anchored RegExp. */
export function globToRegExp(glob: string): RegExp {
  return new RegExp(`^${glob.split('*').map(part => part.replace(/[.+?^${}()|[\]\\]/g, '\\$&')).join('[^/]*')}$`)
}

/** Remote-tracking refs of protected branches, minus the pull request base branch. */
export function otherProtectedRefs(refs: string[], config: GuardConfig, baseRef: string | null): string[] {
  const { remote_ref_prefix: prefix, protected_branch_patterns: patterns } = config.ancestry
  const matchers = patterns.map(globToRegExp)
  return refs.filter(ref => {
    const name = ref.slice(prefix.length)
    return ref.startsWith(prefix) && name !== baseRef && matchers.some(matcher => matcher.test(name))
  })
}

/** Commits of the range that another protected ref already holds, oldest first. */
export function foreignCommits(repo: Repo, range: string, commits: string[], others: string[]): string[] {
  if (others.length === 0) return []
  const own = new Set(revList(repo, [range, '--not', ...others]))
  return commits.filter(commit => !own.has(commit))
}

/** Run the ancestry checks in order; the first failing check ends the run. */
export function checkAncestry(repo: Repo, base: string, head: string, baseRef: string | null, config: GuardConfig): Ancestry {
  const root = mergeBase(repo, base, head)
  if (root === null) {
    return { mergeBase: null, count: 0, commits: [], findings: [{ check: 'ancestry.unrelated', commit: head, detail: 'base and head share no history' }] }
  }
  const range = `${root}..${head}`
  const commits = revList(repo, [range])
  const count = commits.length
  if (count > config.limits.max_commits) {
    const detail = `range exceeds limits.max_commits=${config.limits.max_commits}`
    return { mergeBase: root, count, commits: [], findings: [{ check: 'ancestry.range_too_large', count, detail }] }
  }
  const others = otherProtectedRefs(listRefs(repo, config.ancestry.remote_ref_prefix), config, baseRef)
  const foreign = foreignCommits(repo, range, commits, others)
  if (foreign.length === 0) return { mergeBase: root, count, commits, findings: [] }
  const detail = 'commits of another protected branch (git branch -r --contains <commit>); cut the branch from the pull request base'
  return { mergeBase: root, count, commits, findings: [{ check: 'ancestry.foreign_release_commits', commit: foreign[0], count: foreign.length, detail }] }
}
