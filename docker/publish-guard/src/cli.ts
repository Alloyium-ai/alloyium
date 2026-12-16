#!/usr/bin/env bun
// Ticket 13448: publish-guard command line, one entry point for the pull request gate (`ci`) and
// the one-shot pre-push call (`range`). Exit 0 = pass, 1 = findings, 2 = usage or environment.
import { parseArgs } from 'node:util'
import { checkAncestry } from './ancestry.ts'
import { ConfigError, guardHome, loadGuardConfig, readVersion } from './config.ts'
import { GitError, openRepo, resolveCommit } from './git.ts'
import { renderJson, renderText, type Report } from './report.ts'

/** Process surface, injected so tests drive main() directly. */
export type Io = { env: Record<string, string | undefined>; cwd: string; out: (line: string) => void; err: (line: string) => void }
export type Request = { repoDir: string; base: string; head: string; baseRef: string | null; json: boolean }

/** A bad argument or environment value. Exit 2. */
export class UsageError extends Error {}

/** A full git object id (SHA-1, 40 hex): git object format invariant. */
const SHA = /^[0-9a-f]{40}$/
const REF_NAME = /^(?!.*\.\.)[A-Za-z0-9._/-]+$/
const USAGE = 'usage: publish-guard ci | range --base <sha> --head <sha> [--git-dir <dir>] [--base-ref <name>] [--json]'
const STR = { type: 'string' } as const
const RANGE_OPTIONS = { base: STR, head: STR, 'git-dir': STR, 'base-ref': STR, json: { type: 'boolean' } } as const

/** Return `value` when it matches `shape`, else raise a UsageError naming the input. */
export function checked(name: string, value: string | undefined, shape: RegExp): string {
  if (value === undefined || !shape.test(value)) throw new UsageError(`${name} is missing or malformed`)
  return value
}

/** `ci`: BASE_SHA, HEAD_SHA, BASE_REF from the environment; the repository is cwd. */
export function ciRequest({ env, cwd }: Io): Request {
  return { repoDir: cwd, base: checked('BASE_SHA', env.BASE_SHA, SHA), head: checked('HEAD_SHA', env.HEAD_SHA, SHA), baseRef: checked('BASE_REF', env.BASE_REF, REF_NAME), json: false }
}

/** `range`: the one-shot call, from flags. */
export function rangeRequest(args: string[], io: Io): Request {
  let v: { base?: string; head?: string; 'git-dir'?: string; 'base-ref'?: string; json?: boolean }
  try {
    v = parseArgs({ args, strict: true, options: RANGE_OPTIONS }).values
  } catch (error) {
    throw new UsageError((error as Error).message)
  }
  const baseRef = v['base-ref'] === undefined ? null : checked('--base-ref', v['base-ref'], REF_NAME)
  return { repoDir: v['git-dir'] ?? io.cwd, base: checked('--base', v.base, SHA), head: checked('--head', v.head, SHA), baseRef, json: v.json === true }
}

/** Audit one range. Raises UsageError when BASE or HEAD is missing from the repository. */
export function runGuard(request: Request, home: string): Report {
  const config = loadGuardConfig(home)
  const repo = openRepo(request.repoDir, config.limits)
  const base = resolveCommit(repo, request.base)
  const head = resolveCommit(repo, request.head)
  if (base === null || head === null) throw new UsageError('base or head commit is not in the repository (fetch full history)')
  const ancestry = checkAncestry(repo, base, head, request.baseRef, config)
  return { version: readVersion(home), base, head, mergeBase: ancestry.mergeBase, commits: ancestry.count, findings: ancestry.findings }
}

function emit(report: Report, json: boolean, io: Io): number {
  for (const line of json ? [renderJson(report)] : renderText(report)) io.out(line)
  return report.findings.length === 0 ? 0 : 1
}

function dispatch([command, ...rest]: string[], io: Io, home: string): number {
  if (command === 'ci' && rest.length === 0) return emit(runGuard(ciRequest(io), home), false, io)
  if (command === 'range') {
    const request = rangeRequest(rest, io)
    return emit(runGuard(request, home), request.json, io)
  }
  throw new UsageError(USAGE)
}

/** Run one command. Every fault is exit 2 with one ERROR line on stderr; nothing fails open. */
export function main(argv: string[], io: Io): number {
  try {
    return dispatch(argv, io, guardHome(io.env))
  } catch (error) {
    const known = error instanceof UsageError || error instanceof ConfigError || error instanceof GitError
    io.err(`ERROR publish-guard: ${known ? (error as Error).message : `internal: ${String(error)}`}`)
    return 2
  }
}

if (import.meta.main) {
  process.exit(main(process.argv.slice(2), { env: process.env, cwd: process.cwd(), out: console.log, err: console.error }))
}
