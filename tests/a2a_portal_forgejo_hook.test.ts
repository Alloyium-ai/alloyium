// a2a_portal_forgejo_hook.test.ts — the portal's Forgejo webhook receiver (ticket 13577 spec B).
//
// No test here opens a listener, touches the bus or reads a real secret file: the HTTP envelope goes
// straight into `handleDelivery`, the secret comes from an injected provider, the bus from an in-process
// stand-in and the A2A send from a recorder. One describe block at the end does read the repository
// instead: the portal wiring guard, which is what lets a reviewer prove the receiver is reachable from
// its production entrypoint and not only from this file.

import { describe, expect, test } from 'bun:test'
import { existsSync } from 'node:fs'
import { readFileSync } from 'node:fs'
import { dirname, resolve } from 'node:path'
import {
  FORGEJO_EVENT_SCHEMA,
  FORGEJO_HOOK_ENV,
  FORGEJO_HOOK_EVENTS,
  FORGEJO_HOOK_PATH,
  FORGEJO_HOOK_SENT_NAMESPACE,
  DEFAULT_FORGEJO_HOOK_INDEX_MAX,
  DEFAULT_FORGEJO_HOOK_INDEX_TTL_MS,
  DEFAULT_FORGEJO_HOOK_MAX_ATTEMPTS,
  DEFAULT_FORGEJO_HOOK_MAX_BODY_BYTES,
  DEFAULT_FORGEJO_HOOK_RETRY_BASE_MS,
  DEFAULT_FORGEJO_HOOK_SECRET_CACHE_MS,
  MAX_FORGEJO_HOOK_INDEX_MAX,
  MAX_FORGEJO_HOOK_INDEX_TTL_MS,
  MAX_FORGEJO_HOOK_MAX_ATTEMPTS,
  MAX_FORGEJO_HOOK_MAX_BODY_BYTES,
  MAX_FORGEJO_HOOK_RETRY_BUDGET_MS,
  MAX_FORGEJO_HOOK_SECRET_CACHE_MS,
  MIN_FORGEJO_HOOK_INDEX_MAX,
  MIN_FORGEJO_HOOK_INDEX_TTL_MS,
  MIN_FORGEJO_HOOK_MAX_ATTEMPTS,
  MIN_FORGEJO_HOOK_MAX_BODY_BYTES,
  ForgejoHookReceiver,
  JobRequesterIndex,
  buildForgejoEventMessage,
  computeForgejoHookSignature,
  extractForgejoEventParts,
  forgejoDedupeMember,
  forgejoHookSecretProvider,
  forgejoHookSettings,
  normalizeForgejoRepo,
  parseForgejoHookSignature,
  verifyForgejoHookSignature,
  type ForgejoHookResult,
} from '../src/portal/a2a_portal_forgejo_hook.ts'
import { ONESHOT_RELAY_SENT_SUFFIX, ONESHOT_RELAY_SENT_TTL_SEC, type OneShotRelaySendArgs } from '../src/portal/a2a_portal_oneshot_relay.ts'
import type { OneShotRedis } from '../src/portal/a2a_portal_queue.ts'

const ROOT = resolve(import.meta.dir, '..')
const SECRET = 'test-hook-secret'
const NOW = 1_794_080_000_000
const REPO = 'sample-owner/alloyium'
const PR = '822'
const HEAD = '892da55709e0ab12cd34ef5678901234abcd5678'
const REQUESTER = 'agent-code-reviewer'

/** Sign one body the way Forgejo does, so a test can present a signature that verifies. */
function sign(body: string, secret: string = SECRET): string {
  return computeForgejoHookSignature(secret, body)
}

/** A `pull_request` payload in the shape Forgejo posts. */
function prPayload(overrides: Record<string, unknown> = {}): string {
  return JSON.stringify({
    action: 'synchronize',
    number: 822,
    pull_request: {
      number: 822,
      state: 'open',
      title: 'feat(portal): relay terminal job events',
      head: { sha: HEAD, ref: 'feat/13577-oneshot-a2a-terminal-relay' },
      user: { login: 'agent-developer' },
    },
    repository: { full_name: REPO, name: 'alloyium' },
    sender: { login: 'agent-developer' },
    ...overrides,
  })
}

/** A bus stand-in that answers only the hook's own three commands and can fail any of them. */
function fakeRedis(opts: { members?: string[]; failOn?: string[] } = {}): OneShotRedis & { calls: [string, unknown[]][] } {
  const members = new Set(opts.members ?? [])
  const calls: [string, unknown[]][] = []
  return {
    calls,
    async send(command: string, args: readonly unknown[]) {
      calls.push([command, [...args]])
      if (opts.failOn?.includes(command)) throw new Error(`bus down for ${command}`)
      if (command === 'SISMEMBER') return members.has(String(args[1])) ? 1 : 0
      if (command === 'SADD') {
        members.add(String(args[1]))
        return 1
      }
      if (command === 'EXPIRE') return 1
      throw new Error(`unexpected redis command ${command}`)
    },
  }
}

/** A provider with a value the test controls, plus the source it reports. */
function staticProvider(value = SECRET, source: 'file' | 'env' = 'file') {
  let current = value
  return {
    read: () => current,
    source: () => (current ? source : 'none'),
    set(next: string) {
      current = next
    },
  }
}

/** The receiver under test, with every seam injected. */
function makeReceiver(opts: {
  secret?: { read(): string; source(): 'file' | 'env' | 'none' } | null
  redis?: OneShotRedis | null
  known?: string[]
  knownThrows?: boolean
  send?: (args: OneShotRelaySendArgs) => unknown
  defaultAgent?: string
  index?: JobRequesterIndex
  maxAttempts?: number
  retryBaseMs?: number
  maxBodyBytes?: number
  prefix?: string
} = {}) {
  const sent: OneShotRelaySendArgs[] = []
  const slept: number[] = []
  const logs: { level: string; message: string; fields?: Record<string, unknown> }[] = []
  const known = new Set(opts.known ?? [REQUESTER, 'a2a-portal'])
  const receiver = new ForgejoHookReceiver({
    secret: opts.secret === null ? (undefined as never) : (opts.secret ?? staticProvider()),
    redis: opts.redis === undefined ? fakeRedis() : opts.redis,
    knownAgents: () => {
      if (opts.knownThrows) throw new Error('presence read failed')
      return known
    },
    send: opts.send ?? ((args) => { sent.push(args) }),
    defaultAgent: () => opts.defaultAgent ?? 'a2a-portal',
    requesters: opts.index ?? new JobRequesterIndex(),
    maxAttempts: opts.maxAttempts,
    retryBaseMs: opts.retryBaseMs,
    maxBodyBytes: opts.maxBodyBytes,
    prefix: opts.prefix,
    now: () => NOW,
    sleep: async (ms: number) => { slept.push(ms) },
    log: (level, message, fields) => { logs.push({ level, message, fields }) },
  })
  return { receiver, sent, slept, logs }
}

/** One signed delivery. */
function delivery(rawBody: string, opts: { event?: string | null; signature?: string | null; method?: string } = {}) {
  return {
    method: opts.method ?? 'POST',
    headerEvent: opts.event === undefined ? 'pull_request' : opts.event,
    headerSignature: opts.signature === undefined ? sign(rawBody) : opts.signature,
    rawBody,
  }
}

describe('forgejoHookSettings — every tunable from configuration, inside its bounds', () => {
  test('documents the defaults the compose stack ships', () => {
    const settings = forgejoHookSettings({})
    expect(settings.enabled).toBe(false)
    expect(settings.maxBodyBytes).toBe(DEFAULT_FORGEJO_HOOK_MAX_BODY_BYTES)
    expect(settings.maxAttempts).toBe(DEFAULT_FORGEJO_HOOK_MAX_ATTEMPTS)
    expect(settings.retryBaseMs).toBe(DEFAULT_FORGEJO_HOOK_RETRY_BASE_MS)
    expect(settings.indexTtlMs).toBe(DEFAULT_FORGEJO_HOOK_INDEX_TTL_MS)
    expect(settings.indexMax).toBe(DEFAULT_FORGEJO_HOOK_INDEX_MAX)
    expect(settings.secretCacheMs).toBe(DEFAULT_FORGEJO_HOOK_SECRET_CACHE_MS)
    expect(settings.defaultAgent).toBe('')
  })

  test('the env keys it reads are the ones compose.yaml sets', () => {
    expect(Object.values(FORGEJO_HOOK_ENV).sort()).toEqual([
      'A2A_PORTAL_FORGEJO_HOOK_ENABLED',
      'A2A_PORTAL_FORGEJO_HOOK_INDEX_MAX',
      'A2A_PORTAL_FORGEJO_HOOK_INDEX_TTL_MS',
      'A2A_PORTAL_FORGEJO_HOOK_MAX_ATTEMPTS',
      'A2A_PORTAL_FORGEJO_HOOK_MAX_BODY_BYTES',
      'A2A_PORTAL_FORGEJO_HOOK_RETRY_BASE_MS',
      'A2A_PORTAL_FORGEJO_HOOK_SECRET_CACHE_MS',
      'FORGEJO_WEBHOOK_DEFAULT_AGENT',
      'FORGEJO_WEBHOOK_SECRET',
      'FORGEJO_WEBHOOK_SECRET_FILE',
    ])
  })

  test('turns off on 0, false, off or no, in any case', () => {
    for (const flag of ['0', 'false', 'OFF', 'No', ' off ', '', 'unknown']) {
      expect(forgejoHookSettings({ [FORGEJO_HOOK_ENV.enabled]: flag }).enabled).toBe(false)
    }
    for (const flag of ['1', 'true', 'on', ' YES ']) {
      expect(forgejoHookSettings({ [FORGEJO_HOOK_ENV.enabled]: flag }).enabled).toBe(true)
    }
  })

  test('clamps every numeric value at min, max and beyond both', () => {
    const cases: [Exclude<keyof ReturnType<typeof forgejoHookSettings>, 'enabled' | 'defaultAgent'>, number, number][] = [
      ['maxBodyBytes', MIN_FORGEJO_HOOK_MAX_BODY_BYTES, MAX_FORGEJO_HOOK_MAX_BODY_BYTES],
      ['maxAttempts', MIN_FORGEJO_HOOK_MAX_ATTEMPTS, MAX_FORGEJO_HOOK_MAX_ATTEMPTS],
      ['retryBaseMs', 0, 60_000],
      ['indexTtlMs', MIN_FORGEJO_HOOK_INDEX_TTL_MS, MAX_FORGEJO_HOOK_INDEX_TTL_MS],
      ['indexMax', MIN_FORGEJO_HOOK_INDEX_MAX, MAX_FORGEJO_HOOK_INDEX_MAX],
      ['secretCacheMs', 0, MAX_FORGEJO_HOOK_SECRET_CACHE_MS],
    ]
    for (const [key, min, max] of cases) {
      const name = FORGEJO_HOOK_ENV[key]
      expect(forgejoHookSettings({ [name]: '0' })[key]).toBe(min)
      expect(forgejoHookSettings({ [name]: '1' })[key]).toBe(Math.max(1, min))
      expect(forgejoHookSettings({ [name]: String(max) })[key]).toBe(max)
      expect(forgejoHookSettings({ [name]: String(max * 100) })[key]).toBe(max)
      expect(forgejoHookSettings({ [name]: '-5' })[key]).toBe(min)
      expect(forgejoHookSettings({ [name]: '1.7' })[key]).toBe(Math.max(Math.trunc(1.7), min))
      expect(forgejoHookSettings({ [name]: 'not-a-number' })[key]).toBe(forgejoHookSettings({})[key])
      expect(forgejoHookSettings({ [name]: '' })[key]).toBe(forgejoHookSettings({})[key])
      expect(forgejoHookSettings({ [name]: 'Infinity' })[key]).toBe(forgejoHookSettings({})[key])
    }
  })

  test('the settings object carries no secret', () => {
    const settings = forgejoHookSettings({ [FORGEJO_HOOK_ENV.secret]: SECRET })
    expect(JSON.stringify(settings)).not.toContain(SECRET)
    expect(Object.values(settings).flat()).not.toContain(SECRET)
  })

  test('trims the default agent', () => {
    expect(forgejoHookSettings({ [FORGEJO_HOOK_ENV.defaultAgent]: '  agent-orchestrator  ' }).defaultAgent).toBe('agent-orchestrator')
  })
})

describe('forgejoHookSecretProvider — the secret is read on every use, and never defaulted', () => {
  test('reports none and returns nothing when neither knob is set', () => {
    const provider = forgejoHookSecretProvider({})
    expect(provider.read()).toBe('')
    expect(provider.source()).toBe('none')
  })

  test('treats a blank or whitespace-only value as not configured, never as an empty secret', () => {
    for (const blank of ['', '   ', '\n\t ']) {
      const provider = forgejoHookSecretProvider({ [FORGEJO_HOOK_ENV.secret]: blank })
      expect(provider.read()).toBe('')
      expect(provider.source()).toBe('none')
    }
  })

  test('prefers the file over the env value so a Vault-issued file is the production path', () => {
    const provider = forgejoHookSecretProvider(
      { [FORGEJO_HOOK_ENV.secretFile]: '/run/secrets/forgejo-hook', [FORGEJO_HOOK_ENV.secret]: 'from-env' },
      { readFile: () => 'from-file\n' },
    )
    expect(provider.read()).toBe('from-file')
    expect(provider.source()).toBe('file')
  })

  test('falls back to the env value when the file is missing or unreadable', () => {
    const missing = forgejoHookSecretProvider(
      { [FORGEJO_HOOK_ENV.secretFile]: '/nope/absent', [FORGEJO_HOOK_ENV.secret]: 'from-env' },
      { readFile: () => null },
    )
    expect(missing.read()).toBe('from-env')
    expect(missing.source()).toBe('env')
    const blankFile = forgejoHookSecretProvider(
      { [FORGEJO_HOOK_ENV.secretFile]: '/run/secrets/empty', [FORGEJO_HOOK_ENV.secret]: 'from-env' },
      { readFile: () => '  \n' },
    )
    expect(blankFile.read()).toBe('from-env')
  })

  test('reports none, not a stale success, when the only source is an unreadable file', () => {
    const provider = forgejoHookSecretProvider({ [FORGEJO_HOOK_ENV.secretFile]: '/nope/absent' }, { readFile: () => null })
    expect(provider.read()).toBe('')
    expect(provider.source()).toBe('none')
  })

  test('a rotated secret file applies inside the cache window and not before it (hot reload)', () => {
    let onDisk = 'secret-one'
    let clock = NOW
    const provider = forgejoHookSecretProvider(
      { [FORGEJO_HOOK_ENV.secretFile]: '/run/secrets/forgejo-hook' },
      { readFile: () => onDisk, now: () => clock, cacheMs: 60_000 },
    )
    expect(provider.read()).toBe('secret-one')
    onDisk = 'secret-two'
    clock += 59_999
    expect(provider.read()).toBe('secret-one')
    clock += 1
    expect(provider.read()).toBe('secret-two')
  })

  test('cacheMs 0 re-reads the secret on every use', () => {
    let onDisk = 'secret-one'
    const provider = forgejoHookSecretProvider(
      { [FORGEJO_HOOK_ENV.secretFile]: '/run/secrets/forgejo-hook' },
      { readFile: () => onDisk, now: () => NOW, cacheMs: 0 },
    )
    expect(provider.read()).toBe('secret-one')
    onDisk = 'secret-two'
    expect(provider.read()).toBe('secret-two')
  })

  test('a provider that cannot read does not throw on the delivery path', () => {
    const provider = forgejoHookSecretProvider(
      { [FORGEJO_HOOK_ENV.secretFile]: '/run/secrets/forgejo-hook' },
      { readFile: () => { throw new Error('EACCES') } },
    )
    expect(() => provider.read()).not.toThrow()
    expect(provider.read()).toBe('')
  })

  test('the default reader treats a real absent path as no secret', () => {
    const provider = forgejoHookSecretProvider({ [FORGEJO_HOOK_ENV.secretFile]: resolve(ROOT, 'no-such-secret-file-here') })
    expect(provider.read()).toBe('')
  })

  test('the provider never exposes the value through source()', () => {
    const provider = forgejoHookSecretProvider({ [FORGEJO_HOOK_ENV.secret]: SECRET })
    provider.read()
    expect(provider.source()).toBe('env')
    expect(provider.source()).not.toContain(SECRET)
  })
})

describe('the HMAC-SHA256 signature rule', () => {
  test('matches an independently computed HMAC vector', () => {
    // Precomputed with `openssl dgst -sha256 -hmac test-hook-secret`, so the test does not merely
    // agree with the implementation it checks.
    expect(computeForgejoHookSignature(SECRET, '{"action":"opened"}')).toBe(
      'd07abcbea7d58f12a5933fc26dad68f85309cc3ac761d561beaa2a941557742f',
    )
  })

  test('signs the UTF-8 bytes of a multi-byte body, which is what Forgejo signs', () => {
    expect(computeForgejoHookSignature('s3cr3t', 'héllo→世界')).toBe('a6bff803bd4c278242a5a6dc502f59ba235db9d0c47112da80fac88ded6c64d0')
  })

  test('a different secret or a different body is a different digest', () => {
    const base = computeForgejoHookSignature(SECRET, 'a')
    expect(computeForgejoHookSignature('other-secret', 'a')).not.toBe(base)
    expect(computeForgejoHookSignature(SECRET, 'b')).not.toBe(base)
  })

  test('parses a bare hex digest, an upper-case one and the sha256= prefixed form', () => {
    const hex = computeForgejoHookSignature(SECRET, 'a')
    expect(parseForgejoHookSignature(hex)).toBe(hex)
    expect(parseForgejoHookSignature(hex.toUpperCase())).toBe(hex)
    expect(parseForgejoHookSignature(`sha256=${hex}`)).toBe(hex)
    expect(parseForgejoHookSignature(`  ${hex}  `)).toBe(hex)
  })

  test('refuses a missing, blank, truncated, non-hex or wrong-algorithm signature', () => {
    const hex = computeForgejoHookSignature(SECRET, 'a')
    for (const bad of [null, undefined, '', '   ', hex.slice(0, 63), `${hex}aa`, 'sha256=', 'sha256=zz', 'ffff'.repeat(16) + 'zz', 'sha1=abc', `${hex}${hex}`]) {
      expect(parseForgejoHookSignature(bad)).toBe('')
    }
  })

  test('accepts a presented digest that matches the body', () => {
    const body = prPayload()
    expect(verifyForgejoHookSignature(parseForgejoHookSignature(sign(body)), SECRET, body)).toBe('match')
  })

  test('refuses a digest over a different body, and one from a different secret', () => {
    const body = prPayload()
    expect(verifyForgejoHookSignature(parseForgejoHookSignature(sign(body, 'other-secret')), SECRET, body)).toBe('bad_signature')
    const other = prPayload({ action: 'closed' })
    expect(verifyForgejoHookSignature(parseForgejoHookSignature(sign(body)), SECRET, other)).toBe('bad_signature')
  })

  test('reports an unparseable signature as a format fault, and never throws on a short one', () => {
    const body = prPayload()
    expect(verifyForgejoHookSignature('', SECRET, body)).toBe('bad_signature_format')
    expect(verifyForgejoHookSignature('deadbeef', SECRET, body)).toBe('bad_signature_format')
    // A length mismatch must not reach timingSafeEqual, which throws on unequal lengths.
    expect(() => verifyForgejoHookSignature('deadbeef'.repeat(8).slice(0, 63), SECRET, body)).not.toThrow()
  })

  test('the comparison is constant-time, not a string equality', () => {
    // The guard a reviewer can read: the source uses timingSafeEqual and compares lengths first.
    const source = readFileSync(resolve(ROOT, 'src/portal/a2a_portal_forgejo_hook.ts'), 'utf8')
    expect(source).toContain('timingSafeEqual')
    const verifyBody = source.slice(source.indexOf('export function verifyForgejoHookSignature'), source.indexOf('/* ── Payload extraction ── */'))
    expect(verifyBody).toContain('got.length !== want.length')
    expect(verifyBody).toContain('timingSafeEqual(got, want)')
    expect(verifyBody).not.toMatch(/presented === |=== computeForgejoHookSignature|localeCompare/)
  })
})

describe('normalizeForgejoRepo', () => {
  test('lowercases a slug and takes owner/name out of a clone URL', () => {
    expect(normalizeForgejoRepo('Sample-Owner/Alloyium')).toBe('sample-owner/alloyium')
    expect(normalizeForgejoRepo('https://forgejo.example/Sample-Owner/Alloyium.git')).toBe('sample-owner/alloyium')
    expect(normalizeForgejoRepo('git@forgejo.example:sample-owner/alloyium.git')).toBe('sample-owner/alloyium')
    expect(normalizeForgejoRepo('  sample-owner/alloyium/  ')).toBe('sample-owner/alloyium')
  })

  test('returns a single segment unchanged and nothing for a blank input', () => {
    expect(normalizeForgejoRepo('Solo')).toBe('solo')
    for (const blank of ['', '   ', null as unknown as string, undefined as unknown as string]) {
      expect(normalizeForgejoRepo(blank)).toBe('')
    }
  })
})

describe('extractForgejoEventParts', () => {
  test('reads a pull_request event: number, head sha, state and actor', () => {
    const parts = extractForgejoEventParts('pull_request', JSON.parse(prPayload()))
    expect(parts).toEqual({ event: 'pull_request', repo: REPO, pr: PR, head: HEAD, number: PR, state: 'open', actor: 'agent-developer' })
  })

  test('a pull_request comment contributes the COMMENT id as number and the PR as the routing key', () => {
    const payload = {
      action: 'created',
      comment: { id: 4411, body: 'Approved.', user: { login: 'agent-code-reviewer' } },
      pull_request: { number: 822, head: { sha: HEAD } },
      repository: { full_name: REPO },
      sender: { login: 'agent-code-reviewer' },
    }
    const parts = extractForgejoEventParts('pull_request_comment', payload)
    expect(parts.number).toBe('4411')
    expect(parts.pr).toBe(PR)
    expect(parts.head).toBe(HEAD)
    expect(parts.state).toBe('created')
    expect(parts.actor).toBe('agent-code-reviewer')
  })

  test('an actions event carries the run id as number and the run head sha', () => {
    const payload = {
      action: 'completed',
      run: { id: 90210, status: 'success', head_sha: HEAD, pull_requests: [{ number: 822 }], display_actor: 'agent-developer' },
      repository: { full_name: REPO },
      sender: { login: 'agent-developer' },
    }
    const parts = extractForgejoEventParts('actions', payload)
    expect(parts.number).toBe('90210')
    expect(parts.pr).toBe(PR)
    expect(parts.head).toBe(HEAD)
    expect(parts.state).toBe('success')
  })

  test('a missing repository yields no repo rather than a guess', () => {
    const parts = extractForgejoEventParts('pull_request', { pull_request: { number: 1, head: { sha: HEAD } } })
    expect(parts.repo).toBe('')
  })

  test('a non-object payload, a missing field and an unknown event yield blanks, never a throw', () => {
    expect(extractForgejoEventParts('pull_request', null).repo).toBe('')
    expect(extractForgejoEventParts('pull_request', 'a string').pr).toBe('')
    expect(extractForgejoEventParts('pull_request', []).repo).toBe('')
    const unknown = extractForgejoEventParts('workflow_dispatch', { repository: { full_name: REPO } })
    expect(unknown.pr).toBe('')
    expect(unknown.head).toBe('')
    expect(unknown.number).toBe('')
    expect(extractForgejoEventParts('pull_request', { repository: { full_name: 'Owner/Repo' }, pull_request: {} }).head).toBe('')
  })

  test('truncates an oversized field instead of carrying the whole payload', () => {
    const parts = extractForgejoEventParts('pull_request', { repository: { full_name: `owner/${'x'.repeat(5_000)}` } })
    expect(parts.repo.length).toBeLessThanOrEqual(512 + 7)
  })

  test('only the three documented event types are relayed', () => {
    expect([...FORGEJO_HOOK_EVENTS]).toEqual(['pull_request', 'pull_request_comment', 'actions'])
  })
})

describe('the relayed message body', () => {
  test('carries exactly the field set ticket 13577 fixes', () => {
    const message = buildForgejoEventMessage(extractForgejoEventParts('pull_request', JSON.parse(prPayload())), new Date(NOW).toISOString())
    expect(Object.keys(message).sort()).toEqual(['actor', 'event', 'head', 'number', 'repo', 'schema', 'state', 'ts'])
    expect(message.schema).toBe(FORGEJO_EVENT_SCHEMA)
    expect(message.repo).toBe(REPO)
    expect(message.number).toBe(PR)
    expect(message.head).toBe(HEAD)
    expect(message.ts).toBe(new Date(NOW).toISOString())
  })

  test('carries no payload text: a PR title cannot reach an inbox', () => {
    const message = buildForgejoEventMessage(extractForgejoEventParts('pull_request', JSON.parse(prPayload())), new Date(NOW).toISOString())
    expect(JSON.stringify(message)).not.toContain('feat(portal): relay terminal job events')
  })
})

describe('forgejoDedupeMember', () => {
  test('namespaces the member inside the relay dedupe set', () => {
    const member = forgejoDedupeMember(extractForgejoEventParts('pull_request', JSON.parse(prPayload())))
    expect(member).toBe(`${FORGEJO_HOOK_SENT_NAMESPACE}:pull_request:${REPO}#${PR}#${PR}#${HEAD}`)
    expect(member.startsWith('forgejo:')).toBe(true)
  })

  test('a new head or a new comment id is a different member', () => {
    const base = forgejoDedupeMember(extractForgejoEventParts('pull_request', JSON.parse(prPayload())))
    const moved = forgejoDedupeMember(extractForgejoEventParts('pull_request', JSON.parse(prPayload({ pull_request: { number: 822, state: 'open', head: { sha: 'a'.repeat(40) } } }))))
    expect(moved).not.toBe(base)
  })
})

describe('JobRequesterIndex — the tracked review jobs', () => {
  const record = { repo: REPO, pr: PR, head: HEAD, requester: REQUESTER }

  test('remembers and resolves the requester of one exact triple', () => {
    const index = new JobRequesterIndex()
    expect(index.remember(record)).toBe('recorded')
    expect(index.lookup({ repo: REPO, pr: PR, head: HEAD })).toBe(REQUESTER)
    expect(index.size).toBe(1)
  })

  test('matches across case differences in the repo and the head', () => {
    const index = new JobRequesterIndex()
    index.remember(record)
    expect(index.lookup({ repo: 'Sample-Owner/Alloyium', pr: PR, head: HEAD.toUpperCase() })).toBe(REQUESTER)
  })

  test('refuses an incomplete record for every missing part', () => {
    const index = new JobRequesterIndex()
    for (const missing of ['repo', 'pr', 'head', 'requester'] as const) {
      expect(index.remember({ ...record, [missing]: '  ' })).toBe('ignored_incomplete')
    }
    expect(index.remember(null as never)).toBe('ignored_incomplete')
    expect(index.size).toBe(0)
  })

  test('refuses a repo that does not normalize to owner/name', () => {
    const index = new JobRequesterIndex()
    expect(index.remember({ ...record, repo: 'alloyium' })).toBe('ignored_unknown_repo')
    expect(index.size).toBe(0)
  })

  test('never treats a missing part as a wildcard', () => {
    const index = new JobRequesterIndex()
    index.remember(record)
    expect(index.lookup({ repo: REPO, pr: '', head: HEAD })).toBe('')
    expect(index.lookup({ repo: REPO, pr: PR, head: '' })).toBe('')
    expect(index.lookup({ repo: '', pr: PR, head: HEAD })).toBe('')
    expect(index.lookup({ repo: 'other/repo', pr: PR, head: HEAD })).toBe('')
    expect(index.lookup({ repo: REPO, pr: '999', head: HEAD })).toBe('')
    expect(index.lookup({ repo: REPO, pr: PR, head: 'a'.repeat(40) })).toBe('')
    expect(index.lookup(null as never)).toBe('')
  })

  test('re-points a triple whose newer terminal event names a different requester', () => {
    const index = new JobRequesterIndex()
    index.remember(record)
    expect(index.remember({ ...record, requester: 'agent-orchestrator' })).toBe('replaced')
    expect(index.lookup({ repo: REPO, pr: PR, head: HEAD })).toBe('agent-orchestrator')
    expect(index.size).toBe(1)
  })

  test('expires a record past its TTL and keeps one inside it', () => {
    let clock = NOW
    const index = new JobRequesterIndex({ ttlMs: 1_000, now: () => clock })
    index.remember(record)
    clock += 999
    expect(index.lookup({ repo: REPO, pr: PR, head: HEAD })).toBe(REQUESTER)
    clock += 1
    expect(index.lookup({ repo: REPO, pr: PR, head: HEAD })).toBe('')
  })

  test('an expired record cannot be resolved even by a re-write of another triple', () => {
    let clock = NOW
    const index = new JobRequesterIndex({ ttlMs: 1_000, now: () => clock })
    index.remember(record)
    clock += 5_000
    index.remember({ ...record, pr: '823' })
    expect(index.lookup({ repo: REPO, pr: PR, head: HEAD })).toBe('')
    expect(index.lookup({ repo: REPO, pr: '823', head: HEAD })).toBe(REQUESTER)
  })

  test('evicts the oldest record once it is full, so it cannot grow without bound', () => {
    let clock = NOW
    const index = new JobRequesterIndex({ max: 3, now: () => clock })
    for (let i = 0; i < 10; i++) {
      clock += 10
      index.remember({ repo: REPO, pr: String(800 + i), head: HEAD, requester: `agent-${i}` })
    }
    expect(index.size).toBe(3)
    expect(index.lookup({ repo: REPO, pr: '800', head: HEAD })).toBe('')
    expect(index.lookup({ repo: REPO, pr: '809', head: HEAD })).toBe('agent-9')
  })

  test('re-writing a live record does not evict a newer one', () => {
    const index = new JobRequesterIndex({ max: 2 })
    index.remember(record)
    index.remember({ repo: REPO, pr: '823', head: HEAD, requester: 'agent-b' })
    index.remember(record)
    expect(index.size).toBe(2)
    expect(index.lookup({ repo: REPO, pr: '823', head: HEAD })).toBe('agent-b')
  })

  test('clamps its own bounds and clears on demand', () => {
    const index = new JobRequesterIndex({ ttlMs: -1, max: -5 })
    expect(index.size).toBe(0)
    index.remember(record)
    expect(index.size).toBe(1)
    index.clear()
    expect(index.size).toBe(0)
    const huge = new JobRequesterIndex({ ttlMs: 10 ** 12, max: 10 ** 9 })
    expect(() => huge.remember(record)).not.toThrow()
  })
})

describe('ForgejoHookReceiver — the credential is checked before the payload is believed', () => {
  test('refuses every delivery when no secret is configured, and sends nothing', async () => {
    const { receiver, sent } = makeReceiver({ secret: staticProvider('') })
    const result = await receiver.handleDelivery(delivery(prPayload()))
    expect(result.reason).toBe('no_secret')
    expect(result.status).toBe(401)
    expect(result.ok).toBe(false)
    expect(sent).toHaveLength(0)
  })

  test('refuses a delivery with no signature header', async () => {
    const { receiver, sent } = makeReceiver()
    const result = await receiver.handleDelivery(delivery(prPayload(), { signature: null }))
    expect(result.reason).toBe('missing_signature')
    expect(result.status).toBe(401)
    expect(sent).toHaveLength(0)
  })

  test('refuses a wrong signature, and one in an unparseable form', async () => {
    const wrong = await makeReceiver().receiver.handleDelivery(delivery(prPayload(), { signature: 'sha256='.padEnd(71, '0') }))
    expect(wrong.reason).toBe('bad_signature')
    expect(wrong.status).toBe(401)
    const malformed = await makeReceiver().receiver.handleDelivery(delivery(prPayload(), { signature: 'deadbeef' }))
    expect(malformed.reason).toBe('bad_signature_format')
    expect(malformed.status).toBe(401)
  })

  test('checks the signature BEFORE parsing the body: a bad signature wins over broken JSON', async () => {
    const { receiver, sent } = makeReceiver()
    const result = await receiver.handleDelivery(delivery('{"this is not json', { signature: 'a'.repeat(64) }))
    expect(result.reason).toBe('bad_signature')
    expect(result.reason).not.toBe('malformed_body')
    expect(sent).toHaveLength(0)
  })

  test('refuses a non-POST method', async () => {
    const result = await makeReceiver().receiver.handleDelivery(delivery(prPayload(), { method: 'GET' }))
    expect(result.reason).toBe('bad_method')
    expect(result.status).toBe(405)
  })

  test('refuses a body over the cap and accepts one just inside it', async () => {
    const body = prPayload({ filler: 'x'.repeat(2_000) })
    const tooBig = await makeReceiver({ maxBodyBytes: 1_024 }).receiver.handleDelivery(delivery(body))
    expect(tooBig.reason).toBe('body_too_large')
    expect(tooBig.status).toBe(413)
    const justFits = await makeReceiver({ maxBodyBytes: Buffer.byteLength(body, 'utf8') }).receiver.handleDelivery(delivery(body))
    expect(justFits.reason).toBe('delivered')
  })

  test('measures the body cap in bytes, so a multi-byte payload cannot slip past it', async () => {
    const body = JSON.stringify({ repository: { full_name: REPO }, pull_request: { number: 822, head: { sha: HEAD } }, note: '世'.repeat(300) })
    const bytes = Buffer.byteLength(body, 'utf8')
    expect(bytes).toBeGreaterThan(body.length)
    const result = await makeReceiver({ maxBodyBytes: bytes - 1 }).receiver.handleDelivery(delivery(body))
    expect(result.reason).toBe('body_too_large')
  })

  test('refuses a signed delivery with no event header', async () => {
    const result = await makeReceiver().receiver.handleDelivery(delivery(prPayload(), { event: null }))
    expect(result.reason).toBe('missing_event')
    expect(result.status).toBe(400)
  })

  test('acknowledges an event outside the relayed set without sending', async () => {
    const { receiver, sent } = makeReceiver()
    const result = await receiver.handleDelivery(delivery(JSON.stringify({ repository: { full_name: REPO } }), { event: 'push' }))
    expect(result.reason).toBe('ignored_event')
    expect(result.status).toBe(200)
    expect(result.ok).toBe(true)
    expect(sent).toHaveLength(0)
  })

  test('refuses a signed but non-JSON body with a fixed code that quotes nothing', async () => {
    const { receiver, sent, logs } = makeReceiver()
    // The body carries a synthetic secret of its own: it must not surface in a response or a log line.
    const body = '{"leaked":"BODY-MUST-NOT-APPEAR","broken'
    const result = await receiver.handleDelivery(delivery(body))
    expect(result.reason).toBe('malformed_body')
    expect(result.status).toBe(400)
    expect(result.detail).toBeUndefined()
    expect(JSON.stringify(result)).not.toContain('BODY-MUST-NOT-APPEAR')
    expect(JSON.stringify(logs)).not.toContain('BODY-MUST-NOT-APPEAR')
    expect(sent).toHaveLength(0)
  })

  test('refuses an array body and a signed null body', async () => {
    for (const body of ['[]', 'null', '"a string"', '42']) {
      const result = await makeReceiver().receiver.handleDelivery(delivery(body))
      expect(result.reason).toBe('malformed_body')
    }
  })

  test('refuses a signed payload with no repository slug', async () => {
    const { receiver, sent } = makeReceiver()
    const result = await receiver.handleDelivery(delivery(JSON.stringify({ action: 'opened', number: 1 })))
    expect(result.reason).toBe('missing_repo')
    expect(result.status).toBe(400)
    expect(sent).toHaveLength(0)
  })
})

describe('ForgejoHookReceiver — recipient resolution and the verdict signal', () => {
  test('routes a pull_request whose head matches a tracked review job to that job requester', async () => {
    const index = new JobRequesterIndex()
    index.remember({ repo: REPO, pr: PR, head: HEAD, requester: REQUESTER })
    const { receiver, sent } = makeReceiver({ index })
    const result = await receiver.handleDelivery(delivery(prPayload()))
    expect(result.reason).toBe('delivered')
    expect(result.verdict).toBe(true)
    expect(result.to).toBe(REQUESTER)
    expect(sent).toHaveLength(1)
    expect(sent[0]!.to).toBe(REQUESTER)
    expect(receiver.status().verdicts).toBe(1)
  })

  test('falls back to the default agent when nothing is tracked, and is not a verdict', async () => {
    const { receiver, sent } = makeReceiver({ defaultAgent: 'a2a-portal' })
    const result = await receiver.handleDelivery(delivery(prPayload()))
    expect(result.reason).toBe('delivered')
    expect(result.verdict).toBe(false)
    expect(result.to).toBe('a2a-portal')
    expect(sent[0]!.to).toBe('a2a-portal')
  })

  test('a repo-and-PR match on a DIFFERENT head is not a verdict', async () => {
    const index = new JobRequesterIndex()
    index.remember({ repo: REPO, pr: PR, head: HEAD, requester: REQUESTER })
    const payload = JSON.stringify({
      pull_request: { number: 822, state: 'open', head: { sha: 'b'.repeat(40) }, user: { login: 'x' } },
      repository: { full_name: REPO },
      sender: { login: 'x' },
    })
    const { receiver } = makeReceiver({ index })
    const result = await receiver.handleDelivery(delivery(payload))
    expect(result.verdict).toBe(false)
    expect(result.to).toBe('a2a-portal')
  })

  test('a head match on a DIFFERENT repo or PR is not a verdict', async () => {
    const index = new JobRequesterIndex()
    index.remember({ repo: REPO, pr: PR, head: HEAD, requester: REQUESTER })
    const otherRepo = JSON.stringify({ pull_request: { number: 822, head: { sha: HEAD } }, repository: { full_name: 'other/repo' } })
    const otherPr = JSON.stringify({ pull_request: { number: 999, head: { sha: HEAD } }, repository: { full_name: REPO } })
    const a = await makeReceiver({ index }).receiver.handleDelivery(delivery(otherRepo))
    const b = await makeReceiver({ index }).receiver.handleDelivery(delivery(otherPr))
    expect(a.verdict).toBe(false)
    expect(b.verdict).toBe(false)
  })

  test('refuses to relay to a recipient that is not a known A2A agent, and writes no dedupe member', async () => {
    const index = new JobRequesterIndex()
    index.remember({ repo: REPO, pr: PR, head: HEAD, requester: 'agent-ghost' })
    const redis = fakeRedis()
    const { receiver, sent } = makeReceiver({ index, redis, known: ['a2a-portal'] })
    const result = await receiver.handleDelivery(delivery(prPayload()))
    expect(result.reason).toBe('unknown_recipient')
    expect(result.status).toBe(502)
    expect(sent).toHaveLength(0)
    expect(redis.calls.filter((call) => call[0] === 'SADD')).toHaveLength(0)
  })

  test('fails closed when the known-agent lookup itself fails', async () => {
    const { receiver, sent } = makeReceiver({ knownThrows: true })
    const result = await receiver.handleDelivery(delivery(prPayload()))
    expect(result.reason).toBe('unknown_recipient')
    expect(sent).toHaveLength(0)
  })

  test('refuses when nothing is tracked and no default agent is configured', async () => {
    const { receiver, sent } = makeReceiver({ defaultAgent: '' })
    const result = await receiver.handleDelivery(delivery(prPayload()))
    expect(result.reason).toBe('unknown_recipient')
    expect(sent).toHaveLength(0)
  })
})

describe('ForgejoHookReceiver — dedupe and delivery', () => {
  test('acknowledges an event it relayed before without sending again', async () => {
    const member = forgejoDedupeMember(extractForgejoEventParts('pull_request', JSON.parse(prPayload())))
    const { receiver, sent } = makeReceiver({ redis: fakeRedis({ members: [member] }) })
    const result = await receiver.handleDelivery(delivery(prPayload()))
    expect(result.reason).toBe('duplicate')
    expect(result.status).toBe(200)
    expect(sent).toHaveLength(0)
  })

  test('records the member with the relay set key and the relay TTL after a send', async () => {
    const redis = fakeRedis()
    const { receiver } = makeReceiver({ redis })
    const result = await receiver.handleDelivery(delivery(prPayload()))
    expect(result.reason).toBe('delivered')
    const key = `oneshot:${ONESHOT_RELAY_SENT_SUFFIX}`
    const sadd = redis.calls.find((call) => call[0] === 'SADD')
    const expire = redis.calls.find((call) => call[0] === 'EXPIRE')
    expect(sadd?.[1][0]).toBe(key)
    expect(expire?.[1][0]).toBe(key)
    expect(expire?.[1][1]).toBe(String(ONESHOT_RELAY_SENT_TTL_SEC))
  })

  test('honours a custom queue prefix in the set key', () => {
    expect(makeReceiver().receiver.sentKey).toBe(`oneshot:${ONESHOT_RELAY_SENT_SUFFIX}`)
    const scoped = new ForgejoHookReceiver({
      secret: staticProvider(),
      redis: null,
      knownAgents: () => new Set(['a2a-portal']),
      send: () => undefined,
      defaultAgent: () => 'a2a-portal',
      requesters: new JobRequesterIndex(),
      prefix: 'queue:',
    })
    expect(scoped.sentKey).toBe('queue:a2arelay:sent')
  })

  test('still delivers with dedupe off when no queue Redis is configured', async () => {
    const { receiver, sent } = makeReceiver({ redis: null })
    const result = await receiver.handleDelivery(delivery(prPayload()))
    expect(result.reason).toBe('delivered')
    expect(receiver.status().dedupe).toBe(false)
    expect(sent).toHaveLength(1)
  })

  test('a bus fault on the dedupe read costs a possible duplicate, not a lost event', async () => {
    const { receiver, sent } = makeReceiver({ redis: fakeRedis({ failOn: ['SISMEMBER'] }) })
    const result = await receiver.handleDelivery(delivery(prPayload()))
    expect(result.reason).toBe('delivered')
    expect(sent).toHaveLength(1)
  })

  test('a lost dedupe write does not lose a delivered event', async () => {
    const redis = fakeRedis({ failOn: ['SADD', 'EXPIRE'] })
    const { receiver } = makeReceiver({ redis })
    const result = await receiver.handleDelivery(delivery(prPayload()))
    expect(result.reason).toBe('delivered')
    expect(receiver.status().failed).toBe(0)
  })

  test('retries a failed send with a doubling backoff and reports 502 without the member', async () => {
    const redis = fakeRedis()
    let attempts = 0
    const { receiver, slept, logs } = makeReceiver({
      redis,
      maxAttempts: 3,
      retryBaseMs: 500,
      send: () => { attempts += 1; throw new Error('bus down') },
    })
    const result = await receiver.handleDelivery(delivery(prPayload()))
    expect(attempts).toBe(3)
    expect(slept).toEqual([500, 1000])
    expect(result.reason).toBe('send_failed')
    expect(result.status).toBe(502)
    expect(redis.calls.filter((call) => call[0] === 'SADD')).toHaveLength(0)
    expect(JSON.stringify(logs)).not.toContain(SECRET)
  })

  test('succeeds on a later attempt and counts as delivered', async () => {
    let attempts = 0
    const { receiver, sent, slept } = makeReceiver({
      maxAttempts: 3,
      send: (args) => {
        attempts += 1
        if (attempts < 2) throw new Error('transient')
        sent.push(args)
      },
    })
    const result = await receiver.handleDelivery(delivery(prPayload()))
    expect(result.reason).toBe('delivered')
    expect(attempts).toBe(2)
    expect(slept).toEqual([500])
    expect(sent).toHaveLength(1)
  })

  test('one attempt means no retry and no sleep', async () => {
    let attempts = 0
    const { receiver, slept } = makeReceiver({ maxAttempts: 1, retryBaseMs: 500, send: () => { attempts += 1; throw new Error('nope') } })
    const result = await receiver.handleDelivery(delivery(prPayload()))
    expect(attempts).toBe(1)
    expect(slept).toEqual([])
    expect(result.reason).toBe('send_failed')
  })

  test('the retry budget bounds the wait at the worst-case bounds, not the product of them', async () => {
    let attempts = 0
    const { receiver, slept } = makeReceiver({
      maxAttempts: MAX_FORGEJO_HOOK_MAX_ATTEMPTS,
      retryBaseMs: 60_000,
      send: () => { attempts += 1; throw new Error('nope') },
    })
    await receiver.handleDelivery(delivery(prPayload()))
    const total = slept.reduce((sum, ms) => sum + ms, 0)
    expect(total).toBeLessThanOrEqual(MAX_FORGEJO_HOOK_RETRY_BUDGET_MS)
    expect(total).toBeLessThan(60_000 * MAX_FORGEJO_HOOK_MAX_ATTEMPTS)
  })

  test('a throwing send is never allowed to escape as a 200', async () => {
    const { receiver } = makeReceiver({ send: () => { throw new Error('boom') }, maxAttempts: 1 })
    const result = await receiver.handleDelivery(delivery(prPayload()))
    expect(result.ok).toBe(false)
    expect(result.status).toBe(502)
  })
})

describe('ForgejoHookReceiver — construction guards, status and redaction', () => {
  const base = () => ({
    secret: staticProvider(),
    redis: null,
    knownAgents: () => new Set(['a2a-portal']),
    send: () => undefined,
    defaultAgent: () => 'a2a-portal',
    requesters: new JobRequesterIndex(),
  })

  test('refuses a missing secret provider, send, defaultAgent, index and knownAgents', () => {
    expect(() => new ForgejoHookReceiver({ ...base(), secret: undefined as never })).toThrow(TypeError)
    expect(() => new ForgejoHookReceiver({ ...base(), send: undefined as never })).toThrow(TypeError)
    expect(() => new ForgejoHookReceiver({ ...base(), defaultAgent: undefined as never })).toThrow(TypeError)
    expect(() => new ForgejoHookReceiver({ ...base(), requesters: undefined as never })).toThrow(TypeError)
    expect(() => new ForgejoHookReceiver({ ...base(), knownAgents: undefined as never })).toThrow(TypeError)
    expect(() => new ForgejoHookReceiver({ ...base(), prefix: 'nope' })).toThrow(TypeError)
  })

  test('clamps every injected tunable to its documented bound', () => {
    const clamped = new ForgejoHookReceiver({ ...base(), maxAttempts: 999, retryBaseMs: 10 ** 9, maxBodyBytes: 1, sentTtlSec: 0 })
    expect(clamped.status().max_attempts).toBe(MAX_FORGEJO_HOOK_MAX_ATTEMPTS)
    expect(clamped.status().max_body_bytes).toBe(MIN_FORGEJO_HOOK_MAX_BODY_BYTES)
    const big = new ForgejoHookReceiver({ ...base(), maxBodyBytes: 10 ** 12 })
    expect(big.status().max_body_bytes).toBe(MAX_FORGEJO_HOOK_MAX_BODY_BYTES)
  })

  test('status reports the counters, the secret source and never the secret', async () => {
    const { receiver } = makeReceiver()
    await receiver.handleDelivery(delivery(prPayload()))
    await receiver.handleDelivery(delivery(prPayload(), { event: 'push' }))
    await receiver.handleDelivery(delivery(prPayload(), { signature: 'nope' }))
    const status = receiver.status()
    expect(status.listening).toBe(true)
    expect(status.secret_configured).toBe(true)
    expect(status.secret_source).toBe('file')
    expect(status.deliveries).toBe(3)
    expect(status.delivered).toBe(1)
    expect(status.ignored).toBe(1)
    expect(status.refused).toBe(1)
    expect(status.last_event).toBe('pull_request')
    expect(status.last_to).toBe('a2a-portal')
    expect(status.last_delivery_at).toBe(NOW)
    expect(status.requester_index_size).toBe(0)
    expect(JSON.stringify(status)).not.toContain(SECRET)
  })

  test('status reports no secret when none is configured', async () => {
    const { receiver } = makeReceiver({ secret: staticProvider('') })
    const status = receiver.status()
    expect(status.secret_configured).toBe(false)
    expect(status.secret_source).toBe('none')
  })

  test('a delivery whose body is not a string is refused, not crashed', async () => {
    const result = await makeReceiver().receiver.handleDelivery({ method: 'POST', headerEvent: 'pull_request', headerSignature: 'a'.repeat(64), rawBody: undefined as never })
    expect(result.status).toBe(400)
    expect(result.reason).toBe('malformed_body')
  })

  test('an unexpected internal fault becomes a fixed 500, not a thrown error', async () => {
    const receiver = new ForgejoHookReceiver({
      secret: { read: () => SECRET, source: () => 'file' },
      redis: null,
      knownAgents: () => new Set(['a2a-portal']),
      send: () => undefined,
      defaultAgent: () => { throw new Error('default agent exploded') },
      requesters: new JobRequesterIndex(),
    })
    const result: ForgejoHookResult = await receiver.handleDelivery(delivery(prPayload()))
    expect(result.status).toBe(500)
    expect(result.reason).toBe('internal_error')
    expect(result.detail).toBe('hook_processing_failed')
    expect(JSON.stringify(result)).not.toContain('default agent exploded')
  })

  test('no log line and no result carries the secret or the body text', async () => {
    const body = prPayload({ note: 'BODY-MUST-NOT-APPEAR-IN-LOGS' })
    const { logs, receiver } = makeReceiver({ redis: fakeRedis({ failOn: ['SISMEMBER', 'SADD', 'EXPIRE'] }) })
    await receiver.handleDelivery(delivery(body))
    const dump = JSON.stringify(logs) + JSON.stringify(receiver.status())
    expect(dump).not.toContain('BODY-MUST-NOT-APPEAR-IN-LOGS')
    expect(dump).not.toContain(SECRET)
  })

  test('two concurrent deliveries are independent and the counters are exact', async () => {
    const { receiver } = makeReceiver()
    const results = await Promise.all([
      receiver.handleDelivery(delivery(prPayload())),
      receiver.handleDelivery(delivery(prPayload({ action: 'closed' }))),
      receiver.handleDelivery(delivery(prPayload(), { event: 'push' })),
    ])
    expect(results.map((result) => result.reason)).toEqual(['delivered', 'delivered', 'ignored_event'])
    const status = receiver.status()
    expect(status.deliveries).toBe(3)
    expect(status.delivered).toBe(2)
    expect(status.ignored).toBe(1)
  })

  test('a faulty log sink cannot break a delivery', async () => {
    const receiver = new ForgejoHookReceiver({
      secret: staticProvider(),
      redis: null,
      knownAgents: () => new Set(['a2a-portal']),
      send: () => undefined,
      defaultAgent: () => 'a2a-portal',
      requesters: new JobRequesterIndex(),
      log: () => { throw new Error('sink down') },
    })
    const result = await receiver.handleDelivery(delivery(prPayload()))
    expect(result.reason).toBe('delivered')
  })

  test('the route path is the one the README registers in Forgejo', () => {
    expect(FORGEJO_HOOK_PATH).toBe('/api/hooks/forgejo')
  })
})

describe('the portal wires the receiver into its production entrypoint', () => {
  const portal = readFileSync(resolve(ROOT, 'a2a_portal.ts'), 'utf8')

  test('the portal imports the hook module it calls', () => {
    expect(portal).toContain("from './src/portal/a2a_portal_forgejo_hook.ts'")
  })

  test('the portal serves POST on the hook path and reads the two signature headers', () => {
    expect(portal).toContain('p === FORGEJO_HOOK_PATH')
    expect(portal).toContain("req.headers.get('x-forgejo-event')")
    expect(portal).toContain("req.headers.get('x-forgejo-signature')")
    expect(portal).toContain('handleDelivery(')
  })

  test('the portal starts the receiver at boot and reports it in the status route', () => {
    expect(portal).toContain('startForgejoHook()')
    expect(portal).toContain('`${FORGEJO_HOOK_PATH}/status`')
  })

  test('the portal records the relay terminal event triple so a verdict can be routed', () => {
    expect(portal).toContain('forgejoHookRequesters.remember(')
    expect(portal).toContain('rememberForgejoHookRequester(args)')
  })

  test('every relative module the portal and the relay and hook import exists on disk', () => {
    // The regression this guards is real: an earlier build imported ./a2a_portal_forgejo_hook.ts, which
    // was never committed, and nothing in the repository noticed because `bun build --no-bundle` only
    // transpiles the entry file. Import resolution is the check that cannot be skipped.
    const unresolved: string[] = []
    for (const file of ['a2a_portal.ts', 'src/portal/a2a_portal_forgejo_hook.ts', 'src/portal/a2a_portal_oneshot_relay.ts']) {
      const source = readFileSync(resolve(ROOT, file), 'utf8')
      for (const match of source.matchAll(/from\s+['"]((?:\.\.?\/)[^'"]+\.ts)['"]/g)) {
        if (!existsSync(resolve(ROOT, dirname(file), match[1]!))) unresolved.push(`${file} -> ${match[1]}`)
      }
    }
    expect(unresolved).toEqual([])
  })
})
