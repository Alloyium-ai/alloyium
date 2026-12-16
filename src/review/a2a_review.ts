#!/usr/bin/env bun
import { parseArgs } from 'node:util'
import { readFileSync, mkdirSync, openSync, writeFileSync, closeSync, renameSync, unlinkSync, constants } from 'node:fs'
import { join, resolve } from 'node:path'
import { randomUUID } from 'node:crypto'
import { RedisClient } from 'bun'
import { validateContext, type ReviewContext } from '../../lib/a2a_review/contract.ts'
import { forgejoApi, type ForgejoApi } from '../../lib/a2a_review/post.ts'
import { connectReviewBus } from '../../lib/a2a_review/mcp_bus.ts'
import { runReview } from '../../lib/a2a_review/runner.ts'
import type { ReviewBus } from '../../lib/a2a_review/transport.ts'
import type { BlobRedis } from '../transport/output_transport.ts'

/** Parse explicit CLI flags; only existing store connection env is consulted. */
export function reviewArguments(argv: string[]) {
  const strings = ['repo', 'pr', 'head', 'base', 'role', 'brief-file', 'token-file', 'gw', 'timeout', 'job-dir', 'requester', 'shim-bin', 'signing-key-file', 'core-sock', 'forgejo-url']
  const options = Object.fromEntries(strings.map(name => [name, { type: 'string' as const }]))
  const { values } = parseArgs({ args: argv, options: { ...options, 'dry-run': { type: 'boolean', default: false }, help: { type: 'boolean', default: false } }, strict: true })
  if (values.help) return null
  for (const key of strings.filter(k => k !== 'token-file' && k !== 'forgejo-url')) {
    if (!values[key]) throw new Error(`missing --${key}`)
  }
  if (!values['dry-run'] && (!values['token-file'] || !values['forgejo-url'])) throw new Error('posting requires --token-file and --forgejo-url')
  const timeoutMs = Number(values.timeout) * 1000
  if (!Number.isSafeInteger(timeoutMs) || timeoutMs < 1 || timeoutMs > 7_200_000) throw new Error('timeout must be seconds, at most 7200')
  if (!/^[a-z0-9-]{1,64}$/.test(String(values.requester)) || (values.gw !== 'any' && !/^[a-z0-9-]{1,64}$/.test(String(values.gw)))) throw new Error('invalid requester or gateway')
  const c: ReviewContext = { repo: String(values.repo), pr: Number(values.pr), head: String(values.head), base: String(values.base), role: values.role as ReviewContext['role'], brief: readFileSync(String(values['brief-file']), 'utf8') }
  validateContext(c)
  return { values, context: c, timeoutMs }
}

/** Replace a result artifact atomically, without writing through a planted symlink. */
export function writeReviewResult(dir: string, result: unknown): void {
  mkdirSync(dir, { recursive: true, mode: 0o700 })
  const file = join(resolve(dir), 'result.json'), temp = `${file}.${randomUUID()}`
  const fd = openSync(temp, constants.O_WRONLY | constants.O_CREAT | constants.O_EXCL | constants.O_NOFOLLOW, 0o600)
  try { writeFileSync(fd, `${JSON.stringify(result, null, 2)}\n`) }
  finally { closeSync(fd) }
  try { renameSync(temp, file) } catch (e) { unlinkSync(temp); throw e }
}

/**
 * Credential-bearing boundaries of the CLI, injectable so the redaction path below is
 * directly testable. Production wires the real store, shim and Forgejo client; a test
 * substitutes a failing implementation that carries a secret in its thrown error.
 */
export type ReviewCliDeps = {
  redis(url: string): BlobRedis & { close(): void }
  bus(opts: { requester: string; shimBin: string; signingKeyFile: string; coreSock: string }): Promise<ReviewBus & { close(): Promise<void> }>
  api(url: string, tokenFile: string): ForgejoApi
}

const productionDeps: ReviewCliDeps = {
  redis: url => new RedisClient(url),
  bus: connectReviewBus,
  api: forgejoApi,
}

/** Fixed failure artifact. Nothing caught below may reach stdout, stderr or result.json. */
export const REVIEW_FAILURE = Object.freeze({
  error: 'a2a_review_failed',
  message: 'Review failed; verify CLI flags, gateway admission, result contract, and role credential. No approval was confirmed.',
})

/** CLI entrypoint. JSON stdout and job artifact share the same requester-owned result. */
export async function main(argv: string[], deps: ReviewCliDeps = productionDeps): Promise<number> {
  let jobDir: string | undefined
  try {
    const parsed = reviewArguments(argv)
    if (!parsed) {
      console.log('Usage: bun src/review/a2a_review.ts --repo owner/repo --pr N --head SHA --base REF --role code-reviewer|security-auditor --brief-file FILE --token-file FILE --gw PEER|any --timeout SECONDS --job-dir DIR --requester ID --shim-bin PATH --signing-key-file FILE --core-sock PATH --forgejo-url URL [--dry-run]')
      return 0
    }
    const { values: v, context, timeoutMs } = parsed
    jobDir = String(v['job-dir'])
    if (!process.env.REDIS_URL) throw new Error('REDIS_URL store connection is required')
    const redis = deps.redis(process.env.REDIS_URL)
    let bus: (ReviewBus & { close(): Promise<void> }) | undefined
    try {
      bus = await deps.bus({ requester: String(v.requester), shimBin: String(v['shim-bin']), signingKeyFile: String(v['signing-key-file']), coreSock: String(v['core-sock']) })
      const result = await runReview(context, { requester: String(v.requester), gateway: String(v.gw), timeoutMs, dryRun: v['dry-run'] === true }, {
        bus, redis, api: () => deps.api(String(v['forgejo-url']), String(v['token-file'])),
      })
      writeReviewResult(jobDir, result)
      console.log(JSON.stringify(result))
      return 0
    } finally { await bus?.close(); redis.close() }
  } catch {
    // Third-party errors can contain credential-bearing headers. Never print them.
    if (jobDir) writeReviewResult(jobDir, REVIEW_FAILURE)
    console.log(JSON.stringify(REVIEW_FAILURE))
    return 1
  }
}

if (import.meta.main) process.exitCode = await main(process.argv.slice(2))
