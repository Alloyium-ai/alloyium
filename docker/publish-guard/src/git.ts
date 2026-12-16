// Ticket 13448: the guard's only git access. Argument arrays (no shell), bounded by guard.json.
import { spawnSync } from 'node:child_process'
import type { Limits } from './config.ts'

/** A repository to audit (work tree or bare git dir) plus the call bounds. */
export type Repo = { dir: string; outputBytes: number; timeoutMs: number }

/** git could not run, or failed where failure is not an answer. The CLI maps it to exit 2. */
export class GitError extends Error {}

export function openRepo(dir: string, limits: Limits): Repo {
  return { dir, outputBytes: limits.git_output_bytes, timeoutMs: limits.git_timeout_ms }
}

function run(repo: Repo, args: string[]): { code: number; stdout: string; stderr: string } {
  const result = spawnSync('git', ['--no-pager', '-C', repo.dir, ...args], {
    encoding: 'utf8',
    maxBuffer: repo.outputBytes,
    timeout: repo.timeoutMs,
    env: { ...process.env, GIT_OPTIONAL_LOCKS: '0', GIT_TERMINAL_PROMPT: '0' },
  })
  if (result.error) throw new GitError(`git ${args[0]}: ${result.error.message}`)
  return { code: result.status ?? 1, stdout: result.stdout, stderr: result.stderr }
}

function lines(repo: Repo, args: string[]): string[] {
  const result = run(repo, args)
  if (result.code !== 0) throw new GitError(`git ${args[0]} exited ${result.code}: ${result.stderr.trim()}`)
  return result.stdout.split('\n').map(line => line.trim()).filter(Boolean)
}

/** Full commit id for `rev`, or null when the repository holds no such commit. */
export function resolveCommit(repo: Repo, rev: string): string | null {
  const result = run(repo, ['rev-parse', '--verify', '--quiet', `${rev}^{commit}`])
  return result.code === 0 ? result.stdout.trim() : null
}

/** Best common ancestor, or null for unrelated histories (git exits 1 with no output). */
export function mergeBase(repo: Repo, a: string, b: string): string | null {
  const result = run(repo, ['merge-base', a, b])
  if (result.code === 0) return result.stdout.trim()
  if (result.code === 1 && result.stdout.trim() === '') return null
  throw new GitError(`git merge-base exited ${result.code}: ${result.stderr.trim()}`)
}

/** Commit ids for a rev-list expression, oldest first. */
export function revList(repo: Repo, revisions: string[]): string[] {
  return lines(repo, ['rev-list', '--reverse', ...revisions])
}

export function listRefs(repo: Repo, prefix: string): string[] {
  return lines(repo, ['for-each-ref', '--format=%(refname)', prefix])
}
