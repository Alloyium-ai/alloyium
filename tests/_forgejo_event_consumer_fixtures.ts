// Shared fixtures of the Forgejo event consumer suites: a Redis stand-in, a Forgejo stand-in,
// PR and review envelopes, and a test signing key that signs them like the bridge.
import type { EventMessage, HandlerDeps, HandlerSettings, LogFn } from '../src/forgejo/forgejo_event_consumer_handler.ts'
import { makeCounter } from '../src/forgejo/forgejo_event_consumer_handler.ts'
import { canonicalJson, prEventSubject, signingKid, trustedSigners } from '../src/forgejo/forgejo_event_trust.ts'
import { ForgejoReadError, type ForgejoReader, type PullState, type ReviewState } from '../src/forgejo/forgejo_review_state.ts'
import { ReviewIntake } from '../src/review/oneshot_review_intake.ts'
import type { VerdictHandlerDeps, VerdictHandlerSettings } from '../src/forgejo/forgejo_verdict_handler.ts'
import { VerdictBindings, VerdictIntents, type VerdictSend, type VerdictSendResult } from '../src/forgejo/forgejo_verdict_delivery.ts'

/** A Redis stand-in for EXISTS, GET, SET (with NX), XADD and the verdict binding EVAL scripts,
 * with switches that fail writes. The EVAL emulation mirrors the documented semantics of each
 * script (matched by its version marker comment), executed as one atomic step. */
export class FakeRedis {
  readonly strings = new Map<string, { value: string, ex: number }>()
  readonly streams = new Map<string, Array<Record<string, string>>>()
  failXadd = false
  failSet = false
  calls: string[] = []

  private set(key: string, value: string, ex: number, nx = false): string | null {
    if (this.failSet) throw new Error('ERR_REDIS_CONNECTION_CLOSED')
    if (nx && this.strings.has(key)) return null
    this.strings.set(key, { value, ex })
    return 'OK'
  }

  private get(key: string): string | null {
    return this.strings.get(key)?.value ?? null
  }

  /** The verdict-binding register script: one atomic claim/no-op/conflict decision. */
  private evalRegister(keys: string[], argv: string[]): number {
    const [recordKey, ownerKey, markerKey, blockerKey] = keys
    const [ttl, recordJson, owner, markerJson, blockerJson] = argv
    const cur = this.get(ownerKey)
    if (cur == null) {
      if (this.set(ownerKey, owner, Number(ttl), true) == null) return 2
      this.set(recordKey, recordJson, Number(ttl))
      if (this.get(markerKey) == null) this.strings.delete(blockerKey)
      return 1
    }
    if (cur === owner) return 0
    const previous = JSON.parse(this.get(recordKey)!).binding
    const marker = JSON.parse(markerJson)
    marker.candidates.unshift({ environment: previous.environment, repo: previous.repo, pr: previous.pr,
      originAgentId: cur, revision: previous.revision })
    this.set(markerKey, JSON.stringify(marker), Number(ttl))
    this.set(blockerKey, JSON.stringify({ ...JSON.parse(blockerJson), detail: JSON.stringify(marker.candidates) }), Number(ttl))
    return -1
  }

  /** The verdict-binding transfer script: a CAS-authorized ownership advance. */
  private evalTransfer(keys: string[], argv: string[]): number {
    const [recordKey, ownerKey] = keys
    const [ttl, expectedOwner, newOwner, ticket, source, actor, registeredAt] = argv
    const cur = this.get(ownerKey)
    if (cur == null) return 0
    if (cur !== expectedOwner) return -1
    const record = JSON.parse(this.get(recordKey) ?? '{}') as Record<string, any>
    if (!Array.isArray(record.history)) record.history = []
    record.history.push({
      originAgentId: record.binding.originAgentId,
      revision: record.binding.revision,
      source: record.binding.source,
      actor: record.binding.actor,
      registeredAt: record.binding.registeredAt,
    })
    if (record.history.length > 16) record.history = record.history.slice(-16)
    record.binding.originAgentId = newOwner
    record.binding.revision = record.binding.revision + 1
    if (ticket !== '') record.binding.ticket = ticket
    record.binding.source = source
    record.binding.actor = actor
    record.binding.registeredAt = registeredAt
    this.set(recordKey, JSON.stringify(record), Number(ttl))
    this.set(ownerKey, newOwner, Number(ttl))
    return 1
  }

  /** The verdict-binding receipt script: one atomic bounded append on the record. */
  private evalReceipt(keys: string[], argv: string[]): number {
    const [recordKey, ownerKey] = keys
    const [ttl, receiptJson] = argv
    const raw = this.get(recordKey)
    if (raw == null) return 0
    const record = JSON.parse(raw) as Record<string, any>
    if (this.get(ownerKey) !== record.binding.originAgentId) return 0
    const receipts: unknown[] = Array.isArray(record.receipts) ? record.receipts : []
    receipts.push(JSON.parse(receiptJson))
    record.receipts = receipts.slice(-16)
    this.set(recordKey, JSON.stringify(record), Number(ttl))
    this.set(ownerKey, record.binding.originAgentId, Number(ttl))
    return 1
  }

  call = async (command: string, args: string[]): Promise<unknown> => {
    this.calls.push(command)
    if (command === 'EXISTS') return this.strings.has(args[0]) ? 1 : 0
    if (command === 'GET') return this.get(args[0])
    if (command === 'SET') return this.set(args[0], args[1], Number(args[3]), args[4] === 'NX')
    if (command === 'EVAL') {
      const keyCount = Number(args[1])
      const keys = args.slice(2, 2 + keyCount)
      const argv = args.slice(2 + keyCount)
      const script = String(args[0])
      if (script.includes('verdict-binding-register-v1')) return this.evalRegister(keys, argv)
      if (script.includes('verdict-binding-transfer-v1')) return this.evalTransfer(keys, argv)
      if (script.includes('verdict-binding-receipt-v1')) return this.evalReceipt(keys, argv)
      throw new Error('unsupported EVAL script')
    }
    if (command === 'XADD') {
      if (this.failXadd) throw new Error('ERR_REDIS_CONNECTION_CLOSED')
      const entries = this.streams.get(args[0]) ?? []
      entries.push({ [args[2]]: args[3] })
      this.streams.set(args[0], entries)
      return `1-${entries.length}`
    }
    throw new Error(`unexpected command ${command}`)
  }

  /** The specs written to `<prefix>intake`, parsed. */
  intake(prefix = 'oneshot:'): Array<Record<string, unknown>> {
    return (this.streams.get(`${prefix}intake`) ?? []).map((entry) => JSON.parse(entry.spec))
  }
}

export const HEAD_SHA = 'a'.repeat(40)
export const CODE_REVIEWER_LOGIN = 'agent-code-reviewer'
export const PUBLISHER = 'forgejo-event-bridge'
export const SUBJECT_PREFIX = 'forgejo.v1'

/** One forgejo.event.v1 PR envelope, as the bridge publishes it (unsigned); `over` and `pr` replace fields. */
export function prEnvelope(over: Record<string, unknown> = {}, pr: Record<string, unknown> = {}): Uint8Array {
  return new TextEncoder().encode(JSON.stringify({
    schema: 'forgejo.event.v1',
    event_id: 'e1',
    event_type: 'pr.opened',
    repo: { id: 1, full_name: 'example-team/oneshot-sandbox' },
    pr: { number: 7, state: 'open', draft: false, merged: false, base_ref: 'release-01.12.06a', head_ref: 'feat/14432-x', head_sha: HEAD_SHA, ...pr },
    review: null,
    ci: null,
    ref: null,
    ...over,
  }))
}

/**
 * One `review.approved` envelope by the code-reviewer login at the PR head; `review` and `pr`
 * replace fields of the review and PR blocks.
 */
export function approvalEnvelope(review: Record<string, unknown> = {}, pr: Record<string, unknown> = {}): Uint8Array {
  return prEnvelope({
    event_id: 'r1',
    event_type: 'review.approved',
    review: { id: 9, state: 'APPROVED', reviewer: CODE_REVIEWER_LOGIN, commit_id: HEAD_SHA, official: true, stale: false, dismissed: false, ...review },
  }, pr)
}

/**
 * One `review.changes_requested` envelope by the code-reviewer login at the PR head (ticket
 * 14643); `review` and `pr` replace fields of the review and PR blocks.
 */
export function changesRequestedEnvelope(review: Record<string, unknown> = {}, pr: Record<string, unknown> = {}): Uint8Array {
  return prEnvelope({
    event_id: 'r2',
    event_type: 'review.changes_requested',
    review: { id: 11, state: 'REQUEST_CHANGES', reviewer: CODE_REVIEWER_LOGIN, commit_id: HEAD_SHA, official: true, stale: false, dismissed: false, ...review },
  }, pr)
}

/** A test ed25519 key pair of a publisher: the trust settings and a signer like the bridge's. */
export type TestKeys = { publisher: string, publicKey: string, kid: string, sign: (envelope: Record<string, unknown>) => Promise<Record<string, unknown>> }

/** A new test key pair. */
export async function testKeys(publisher = PUBLISHER): Promise<TestKeys> {
  const pair = await crypto.subtle.generateKey({ name: 'Ed25519' }, true, ['sign', 'verify']) as CryptoKeyPair
  const raw = new Uint8Array(await crypto.subtle.exportKey('raw', pair.publicKey))
  const kid = signingKid(publisher, raw)
  return {
    publisher,
    publicKey: Buffer.from(raw).toString('base64'),
    kid,
    sign: async (envelope) => {
      const { sig: _sig, ...unsigned } = envelope
      const value = new Uint8Array(await crypto.subtle.sign({ name: 'Ed25519' }, pair.privateKey, new TextEncoder().encode(canonicalJson(unsigned))))
      return { ...unsigned, sig: { alg: 'ed25519', kid, value: Buffer.from(value).toString('base64url') } }
    },
  }
}

/** The subject the bridge publishes an envelope on. */
export function subjectOf(envelope: Record<string, unknown>, prefix = SUBJECT_PREFIX): string {
  const repo = (envelope.repo as { full_name: string }).full_name
  const pr = (envelope.pr as { number: number }).number
  return prEventSubject(prefix, repo, pr, envelope.event_type as string)
}

/** An envelope signed by `keys`, on the subject of its body. */
export async function signedMessage(bytes: Uint8Array, keys: TestKeys): Promise<EventMessage> {
  const envelope = await keys.sign(JSON.parse(new TextDecoder().decode(bytes)))
  return { subject: subjectOf(envelope), data: new TextEncoder().encode(JSON.stringify(envelope)) }
}

/** A Forgejo stand-in: an open PR at HEAD_SHA and an approval by the code reviewer at that head. */
export class FakeForgejo implements ForgejoReader {
  reviews: ReviewState[] = []
  listReviews = async (): Promise<ReviewState[]> => this.reviews
  pullState: PullState | null = { state: 'open', draft: false, merged: false, head: HEAD_SHA, base: 'release-01.12.06a' }
  reviewState: ReviewState | null = { state: 'APPROVED', login: CODE_REVIEWER_LOGIN, commitId: HEAD_SHA, stale: false, dismissed: false }
  fail: string | null = null
  calls: string[] = []

  pull = async (repo: string, pr: number): Promise<PullState | null> => {
    this.calls.push(`pull ${repo}#${pr}`)
    if (this.fail) throw new ForgejoReadError(this.fail)
    return this.pullState
  }

  review = async (repo: string, pr: number, id: number): Promise<ReviewState | null> => {
    this.calls.push(`review ${repo}#${pr}/${id}`)
    if (this.fail) throw new ForgejoReadError(this.fail)
    return this.reviewState
  }
}

/** Handler settings of the dev scope. */
export function handlerSettingsFixture(over: Partial<HandlerSettings> = {}): HandlerSettings {
  return {
    scope: { repos: ['example-team/oneshot-sandbox'], excludeRepos: [], basePatterns: ['release-*'], codeReviewerLogin: CODE_REVIEWER_LOGIN, securityAuditorLogin: 'agent-security-auditor' },
    subjectPrefix: SUBJECT_PREFIX,
    requester: 'forgejo-event-consumer-dev',
    endpoint: 'east,west',
    recordTtlDays: 30,
    maxDeliver: 3,
    retry: { baseSeconds: 5, maxSeconds: 300 },
    ...over,
  }
}

/** Redis, Forgejo, keys, log lines and the handler clients of one test. */
export async function handlerHarness() {
  const redis = new FakeRedis()
  const forgejo = new FakeForgejo()
  const keys = await testKeys()
  const signers = await trustedSigners({ publisher: keys.publisher, publicKeys: [keys.publicKey] })
  const lines: Array<{ level: string, event: string, fields?: Record<string, unknown> }> = []
  const log: LogFn = (level, event, fields) => { lines.push({ level, event, fields }) }
  const deps: HandlerDeps = {
    intake: new ReviewIntake({ call: redis.call, prefix: 'oneshot:' }),
    forgejo,
    signers: async () => signers,
    log,
    count: makeCounter(),
  }
  return { redis, forgejo, keys, lines, deps, message: (bytes: Uint8Array) => signedMessage(bytes, keys) }
}

/** A sender stand-in: records every directed message; `fail` makes every send fail with the code. */
export class FakeVerdictSender {
  readonly sends: VerdictSend[] = []
  fail: string | null = null
  send = async (message: VerdictSend): Promise<VerdictSendResult> => {
    if (this.fail) return { ok: false, error: this.fail }
    this.sends.push(message)
    return { ok: true }
  }
}

/** Verdict handler settings of the dev scope. */
export function verdictSettingsFixture(over: Partial<VerdictHandlerSettings> = {}): VerdictHandlerSettings {
  return {
    repos: ['example-team/oneshot-sandbox'],
    scope: { repos: ['example-team/oneshot-sandbox'], excludeRepos: [], basePatterns: ['release-*'], codeReviewerLogin: CODE_REVIEWER_LOGIN },
    subjectPrefix: SUBJECT_PREFIX,
    environment: 'dev',
    forgejoUrl: 'https://forgejo.test',
    recordTtlDays: 30,
    maxDeliver: 3,
    retry: { baseSeconds: 5, maxSeconds: 300 },
    ...over,
  }
}

/** Redis, Forgejo, keys, bindings, intents, sender, log lines and the verdict clients of one test. */
export async function verdictHarness() {
  const redis = new FakeRedis()
  const forgejo = new FakeForgejo()
  // The verdict suites deliver changes_requested by default; the approval cases set APPROVED explicitly.
  forgejo.reviewState = { state: 'REQUEST_CHANGES', login: CODE_REVIEWER_LOGIN, commitId: HEAD_SHA, stale: false, dismissed: false }
  const keys = await testKeys()
  const signers = await trustedSigners({ publisher: keys.publisher, publicKeys: [keys.publicKey] })
  const lines: Array<{ level: string, event: string, fields?: Record<string, unknown> }> = []
  const log: LogFn = (level, event, fields) => { lines.push({ level, event, fields }) }
  const sender = new FakeVerdictSender()
  const deps: VerdictHandlerDeps = {
    forgejo,
    signers: async () => signers,
    bindings: new VerdictBindings({ call: redis.call }),
    intents: new VerdictIntents({ call: redis.call }),
    sender: sender.send,
    log,
    count: makeCounter(),
  }
  return { redis, forgejo, keys, lines, sender, deps, message: (bytes: Uint8Array) => signedMessage(bytes, keys) }
}
