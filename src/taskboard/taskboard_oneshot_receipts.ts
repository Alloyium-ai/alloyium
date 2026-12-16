import { createHash } from 'node:crypto'
import type { OneshotIntakeLedger, OneshotIntakeReceipt, OneshotIntakeSpec, OneshotRedis } from './taskboard_oneshot_queue.ts'
import { oneshotOwnerWireSpec } from './taskboard_oneshot_queue.ts'

// Receipt rules (ticket 12749, security review 6597):
// (a) Every event that reaches intake gets its own event receipt before any duplicate answer.
//     An event that finds another event's active receipt is bound to that receipt.
// (b) An accepted receipt is read before any mutable preflight (CLAIM), so a later projection or
//     lookup outage cannot turn a replay of accepted work into a refusal.
// The event receipt survives task completion: a redelivered event never becomes another generation.
// The event receipt survives task completion. A redelivered accepted event must never
// become another generation after the active ticket receipt is released.
// KEYS[1] = active ticket receipt, KEYS[2] = event receipt. ARGV[1] = event receipt retention.
const CLAIM = `
local receipt = redis.call('GET', KEYS[2])
if receipt then return receipt end
local active = redis.call('GET', KEYS[1])
if not active then return false end
redis.call('SET', KEYS[2], active, 'EX', ARGV[1])
return active
`
// KEYS[3] = intake stream. ARGV[1] = stored spec, ARGV[2] = retention, ARGV[3] = prompt cut evidence,
// ARGV[4] = the owner wire spec that enters the stream (no `pr_base`, ticket 13453).
// KEYS[4] = retained generation receipt prefix (13330).
// The same CLAIM rules run first, atomically, for an event that raced another event's acceptance.
const ACCEPT = `
local receipt = redis.call('GET', KEYS[2])
if receipt then return {receipt, 'duplicate'} end
local active = redis.call('GET', KEYS[1])
if active then
  redis.call('SET', KEYS[2], active, 'EX', ARGV[2])
  return {active, 'duplicate'}
end
local id = redis.call('XADD', KEYS[3], '*', 'spec', ARGV[4])
local value = cjson.encode({id=id,spec=cjson.decode(ARGV[1]),prompt=cjson.decode(ARGV[3])})
redis.call('SET', KEYS[1], value)
redis.call('SET', KEYS[2], value, 'EX', ARGV[2])
redis.call('SET', KEYS[4] .. id, value, 'EX', ARGV[2])
return {value, 'new'}
`
// The released generation stays readable by id (KEYS[2]) for late review results (13330).
const RELEASE = `
local value = redis.call('GET', KEYS[1])
if not value or cjson.decode(value).id ~= ARGV[1] then return 0 end
redis.call('SET', KEYS[2], value, 'EX', ARGV[2])
return redis.call('DEL', KEYS[1])
`

export function receiptTtlSec(env: Record<string,string|undefined>): number {
  const raw = env.TASKBOARD_DISPATCH_ONESHOT_RECEIPT_TTL_SEC ?? '2592000'
  const value = /^\d+$/.test(raw) ? Number(raw) : NaN
  if (!Number.isSafeInteger(value) || value < 1 || value > 2147483647) throw Error('oneshot_receipt_ttl_invalid')
  return value
}

/** Decode one stored receipt. Receipts from before ticket 12749 carry no prompt evidence. */
export function parseOneshotIntakeReceipt(raw: unknown): OneshotIntakeReceipt {
  if (typeof raw !== 'string') throw new Error('oneshot_receipt_invalid')
  const receipt = JSON.parse(raw)
  if (!/^[0-9]+-[0-9]+$/.test(receipt?.id) || !receipt.spec || typeof receipt.spec !== 'object') throw new Error('oneshot_receipt_invalid')
  const prompt = receipt.prompt && typeof receipt.prompt === 'object' ? receipt.prompt : {}
  return { id: receipt.id, spec: receipt.spec as OneshotIntakeSpec, promptTruncated: prompt.truncated === true,
    promptNote: typeof prompt.note === 'string' ? prompt.note : '' }
}

/** Receipt key namespace. A protocol invariant shared by every dispatcher of one queue. */
export const ONESHOT_INTAKE_RECEIPT_PREFIX = 'oneshot:taskboard:intake:v2:'

/** Atomic queue acceptance and generation receipts on the queue's Redis. */
export class RedisOneshotIntakeLedger implements OneshotIntakeLedger {
  /**
   * @param redis The queue Redis.
   * @param eventReceiptTtlSec Retention of an accepted event receipt and of a released generation
   *   receipt. The dispatcher passes `receiptTtlSec(env)` (`TASKBOARD_DISPATCH_ONESHOT_RECEIPT_TTL_SEC`).
   * @param prefix Receipt key namespace.
   * @throws Error `oneshot_receipt_ttl_invalid` when the retention is not a positive whole number.
   */
  constructor(private redis: OneshotRedis, private eventReceiptTtlSec: number, private prefix = ONESHOT_INTAKE_RECEIPT_PREFIX) {
    if (!Number.isSafeInteger(eventReceiptTtlSec) || eventReceiptTtlSec <= 0) throw new Error('oneshot_receipt_ttl_invalid')
  }
  // The 13330 receipt calls name the same retention ttlSec.
  private get ttlSec(): number { return this.eventReceiptTtlSec }
  private active(key: string): string { return `${this.prefix}active:${key}` }
  async readActive(key: string) {
    const raw = await this.redis.send("GET", [this.active(key)])
    return raw == null ? null : JSON.parse(raw)
  }
  async readRetained(key: string, id: string) {
    const raw = await this.redis.send('GET', [`${this.prefix}receipt:${key}:${id}`])
    return raw == null ? null : JSON.parse(raw)
  }
  async get(key: string): Promise<string | null> {
    const raw = await this.redis.send('GET', [this.active(key)])
    return raw == null ? null : JSON.parse(raw).id
  }
  async record(): Promise<void> { throw new Error('oneshot_receipt_requires_atomic_accept') }
  async clear(key: string, expected?: string): Promise<boolean> {
    if (!expected) throw new Error('oneshot_receipt_release_identity_required')
    return Number(await this.redis.send('EVAL', [RELEASE, 2, this.active(key), `${this.prefix}receipt:${key}:${expected}`, expected, this.ttlSec])) === 1
  }
  private event(key: string, eventId: string): string {
    return `${this.prefix}event:${createHash('sha256').update(`${key}\0${eventId}`).digest('hex')}`
  }
  /** Rules (a) and (b): this event's receipt, or the active receipt now bound to this event. */
  async claimExisting(key: string, eventId: string): Promise<OneshotIntakeReceipt | null> {
    const raw = await this.redis.send('EVAL', [CLAIM, 2, this.active(key), this.event(key, eventId), this.eventReceiptTtlSec])
    return raw == null ? null : parseOneshotIntakeReceipt(raw)
  }
  async submitAtomic(key: string, eventId: string, stream: string, spec: OneshotIntakeSpec,
    prompt: { truncated: boolean; note: string } = { truncated: false, note: '' }) {
    const reply = await this.redis.send('EVAL', [ACCEPT, 4, this.active(key), this.event(key, eventId), stream,
      `${this.prefix}receipt:${key}:`,
      JSON.stringify(spec), this.eventReceiptTtlSec, JSON.stringify({ truncated: prompt.truncated, note: prompt.note }),
      JSON.stringify(oneshotOwnerWireSpec(spec))])
    if (!Array.isArray(reply) || reply.length !== 2) throw new Error('oneshot_receipt_invalid')
    return { ...parseOneshotIntakeReceipt(reply[0]), duplicate: reply[1] === 'duplicate' }
  }
}
