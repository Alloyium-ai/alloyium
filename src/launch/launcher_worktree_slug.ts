/**
 * Launcher worktree naming, shared by the launcher (which creates the worktrees) and the GC
 * sweeper (which proves a worktree is the launcher's before it removes one).
 *
 * The names and lengths below define the on-disk protocol. Changing one renames every new
 * worktree and orphans the old ones from the sweeper's identity proof.
 */
import { createHash } from 'node:crypto'
import { basename } from 'node:path'

/** The metadata file the launcher writes at the top of each isolated worktree (protocol name). */
export const WORKTREE_METADATA_FILE = '.a2a-launcher-worktree.json'

/** The worker container label that holds the worktree path inside the worker (protocol name). */
export const WORKTREE_CWD_LABEL = 'ai.alloyium.worktree_cwd'

/** A lower-case, path-safe part of a name, cut to `max` characters. */
export function slugPart(value: string, max = 40): string {
  const s = value.toLowerCase().replace(/[^a-z0-9._-]+/g, '-').replace(/-+/g, '-').replace(/^-|-$/g, '')
  return (s || 'x').slice(0, max).replace(/[.-]$/g, '') || 'x'
}

/** The directory name of an isolated worktree: `<repo>-<base ref>-<branch>-<job>-<hash>`. */
export function buildWorktreeSlug(repo: string, baseRef: string, targetBranch: string, jobId: string): string {
  const hash = createHash('sha256').update(`${repo}\0${baseRef}\0${targetBranch}\0${jobId}`).digest('hex').slice(0, 10)
  return [
    slugPart(basename(repo) || 'repo', 32),
    slugPart(baseRef, 28),
    slugPart(targetBranch, 36),
    slugPart(jobId, 32),
    hash,
  ].join('-')
}
