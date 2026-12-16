// Shared in-memory Redis stand-in for the one-shot queue tests (#12023/#12024).
//
// Lives here rather than inside one test file because both the queue suite and the dispatcher
// wiring suite need the SAME enforced semantics: XREADGROUP against a missing group throws
// NOGROUP, entries are delivered only to the consumer they were assigned to, and keys expire.
// It carries both shapes the feature uses: the sorted sets (await deadlines, the commented-result
// marker, the await-timeout notice marker) and the plain set, which exists so a test can hold a
// LEGACY set at a key the code now writes as a sorted set. A Z* command against such a key throws
// WRONGTYPE here, because that is what a real server does and because the fake keeping two private
// namespaces is exactly why no test could see the #12024 type change break the upgrade.
import {
  ONESHOT_INTAKE_STREAM,
  type OneshotIntakeSpec,
  type OneshotRedis,
} from '../src/taskboard/taskboard_oneshot_queue.ts'

/**
 * In-memory Redis with real stream semantics for the commands this feature uses.
 *
 * The pending-entry list is kept PER CONSUMER with a delivery timestamp, because that is exactly
 * the state a restart orphans: `XREADGROUP ... 0` on a new consumer name must NOT see another
 * consumer's entries, and XAUTOCLAIM must move only the ones idle past the threshold.
 */
export class FakeStreamRedis implements OneshotRedis {
  /** stream name -> ordered entries */
  private entries = new Map<string, Array<{ id: string; fields: string[] }>>()
  /** `<stream>|<group>` -> delivery state */
  private groups = new Map<string, { lastDelivered: number; pending: Map<string, Map<string, number>> }>()
  /** set key -> members: the legacy commented-result marker written by the base release */
  private sets = new Map<string, Set<string>>()
  /** key -> expiry (epoch ms): the idle backstop on the commented-result marker */
  private expiresAt = new Map<string, number>()
  /** sorted-set key -> member -> score: the await watchdog and the commented-result marker */
  private zsets = new Map<string, Map<string, number>>()
  private strings = new Map<string, string>()
  private hashes = new Map<string, Map<string, string>>()
  private seq = 0
  readonly commands: string[] = []
  readonly calls: Array<{ cmd: string; args: string[] }> = []
  /** Movable clock, so a test can make a pending entry old without sleeping. */
  nowMs = 1_700_000_000_000

  constructor(private opts: { failXadd?: boolean } = {}) {}

  now(): number {
    return this.nowMs
  }

  async send(cmd: string, args: Array<string | number>): Promise<any> {
    this.commands.push(cmd)
    this.calls.push({ cmd, args: args.map((value) => String(value)) })
    const text = (value: string | number): string => String(value)
    switch (cmd) {
      case 'HGET': return this.hashes.get(text(args[0]!))?.get(text(args[1]!)) ?? null
      case 'HSET': {
        const hash = this.hashes.get(text(args[0]!)) ?? new Map<string, string>()
        const added = hash.has(text(args[1]!)) ? 0 : 1
        hash.set(text(args[1]!), text(args[2]!))
        this.hashes.set(text(args[0]!), hash)
        return added
      }
      case 'HDEL': return this.hashes.get(text(args[0]!))?.delete(text(args[1]!)) ? 1 : 0
      case 'EVAL': {
        const [script, keyCount, ...rest] = args.map(text)
        // The verdict owner binding scripts, matched by their version marker and
        // executed as one atomic step with the documented semantics (register/transfer/receipt).
        if (script!.includes('verdict-binding-register-v1')) return this.evalVerdictRegister(args.map(text))
        if (script!.includes('verdict-binding-transfer-v1')) return this.evalVerdictTransfer(args.map(text))
        if (script!.includes('verdict-binding-receipt-v1')) return this.evalVerdictReceipt(args.map(text))
        const [, , payloadKey, outboxKey, deliveredKey] = [script, keyCount, ...rest]
        if (script!.includes("redis.call('HSET'")) {
          if (keyCount !== '3') throw new Error('unsupported EVAL key count')
          const [member, value, score] = args.slice(5).map(text)
          if (await this.send('GET', [deliveredKey!]) != null) return 0
          await this.send('HSET', [payloadKey!, member!, value!])
          await this.send('ZADD', [outboxKey!, 'NX', score!, member!])
          return 1
        }
        if (script!.includes("redis.call('HDEL'")) {
          if (keyCount !== '4') throw new Error('unsupported EVAL key count')
          const [refusalKey, member, value, kind] = args.slice(5).map(text)
          await this.send('SET', [deliveredKey!, 'delivered', 'EX', value!])
          if (kind === 'refusal') await this.send('SET', [refusalKey!, 'delivered', 'EX', value!])
          await this.send('HDEL', [payloadKey!, member!])
          await this.send('ZREM', [outboxKey!, member!])
          return 1
        }
        throw new Error('unsupported EVAL script')
      }
      case 'SET': {
        const key = text(args[0]!)
        if (text(args[2]!) !== 'EX') throw new Error('SET requires EX in this fake')
        const seconds = Number(args[3])
        if (!Number.isSafeInteger(seconds) || seconds <= 0) throw new Error('ERR invalid expire time in SET')
        this.sets.delete(key)
        this.zsets.delete(key)
        this.strings.set(key, text(args[1]!))
        this.expiresAt.set(key, this.now() + seconds * 1000)
        return 'OK'
      }
      case 'GET': {
        const key = text(args[0]!)
        this.expireIfNeeded(key)
        if (this.sets.has(key) || this.zsets.has(key)) throw new Error('WRONGTYPE')
        return this.strings.get(key) ?? null
      }
      case 'DEL': {
        let removed = 0
        for (const key of args.map(text)) {
          this.expireIfNeeded(key)
          if (this.strings.delete(key) || this.sets.delete(key) || this.zsets.delete(key)) removed++
          this.expiresAt.delete(key)
        }
        return removed
      }
      case 'XADD': {
        if (this.opts.failXadd) throw new Error('redis down')
        const stream = text(args[0]!)
        if (text(args[1]!) !== '*') throw new Error('only auto-id XADD is supported')
        const list = this.entries.get(stream) ?? []
        this.seq += 1
        const id = `${1_700_000_000_000 + this.seq}-1`
        list.push({ id, fields: args.slice(2).map(text) })
        this.entries.set(stream, list)
        return id
      }
      case 'XGROUP': {
        // XGROUP CREATE <stream> <group> <id> [MKSTREAM]
        const stream = text(args[1]!)
        const group = text(args[2]!)
        const key = `${stream}|${group}`
        if (this.groups.has(key)) throw new Error('BUSYGROUP Consumer Group name already exists')
        this.entries.set(stream, this.entries.get(stream) ?? [])
        this.groups.set(key, { lastDelivered: 0, pending: new Map() })
        return 'OK'
      }
      case 'XREADGROUP': {
        const argv = args.map(text)
        // XREADGROUP GROUP <group> <consumer> [COUNT n] [BLOCK ms] STREAMS <stream> <id>
        const group = argv[1]!
        const consumer = argv[2]!
        const countAt = argv.indexOf('COUNT')
        const count = countAt >= 0 ? Number(argv[countAt + 1]) : 10
        const blockAt = argv.indexOf('BLOCK')
        const blockMs = blockAt >= 0 ? Number(argv[blockAt + 1]) : 0
        const streamsAt = argv.indexOf('STREAMS')
        const stream = argv[streamsAt + 1]!
        const from = argv[streamsAt + 2]!
        const state = this.groups.get(`${stream}|${group}`)
        if (!state) throw new Error(`NOGROUP No such key '${stream}' or consumer group '${group}'`)
        const list = this.entries.get(stream) ?? []
        if (from === '0') {
          const mine = state.pending.get(consumer) ?? new Map<string, number>()
          const delivered = list.filter((entry) => mine.has(entry.id)).slice(0, count)
          return delivered.length ? [[stream, delivered.map((entry) => [entry.id, entry.fields])]] : null
        }
        if (from !== '>') throw new Error('unsupported XREADGROUP id')
        const next = list.slice(state.lastDelivered, state.lastDelivered + count)
        if (!next.length) {
          // A real BLOCK waits for a producer. Without the wait, `run()` would spin.
          if (blockMs > 0) await new Promise((resolve) => setTimeout(resolve, Math.min(blockMs, 5)))
          return null
        }
        state.lastDelivered += next.length
        const owned = this.pendingFor(state, consumer)
        for (const entry of next) owned.set(entry.id, this.now())
        return [[stream, next.map((entry) => [entry.id, entry.fields])]]
      }
      case 'XAUTOCLAIM': {
        // XAUTOCLAIM <stream> <group> <consumer> <min-idle-ms> <cursor> [COUNT n]
        const stream = text(args[0]!)
        const group = text(args[1]!)
        const consumer = text(args[2]!)
        const minIdleMs = Number(args[3]!)
        const cursor = text(args[4]!)
        const argv = args.map(text)
        const countAt = argv.indexOf('COUNT')
        const count = countAt >= 0 ? Number(argv[countAt + 1]) : 100
        const state = this.groups.get(`${stream}|${group}`)
        if (!state) throw new Error(`NOGROUP No such key '${stream}' or consumer group '${group}'`)
        const list = this.entries.get(stream) ?? []
        const owner = new Map<string, string>()
        for (const [name, owned] of state.pending) for (const id of owned.keys()) owner.set(id, name)
        const claimed: Array<{ id: string; fields: string[] }> = []
        const deleted: string[] = []
        let nextCursor = '0-0'
        for (const entry of list) {
          if (!this.afterCursor(entry.id, cursor)) continue
          const holder = owner.get(entry.id)
          if (!holder) continue
          const deliveredAt = state.pending.get(holder)!.get(entry.id)!
          if (this.now() - deliveredAt < minIdleMs) continue
          // The cursor is the first entry that did NOT fit this round, exactly as Redis reports it.
          if (claimed.length >= count) { nextCursor = entry.id; break }
          state.pending.get(holder)!.delete(entry.id)
          this.pendingFor(state, consumer).set(entry.id, this.now())
          claimed.push(entry)
        }
        // Entries pending but gone from the stream are dropped by the server itself.
        for (const [name, owned] of state.pending) {
          for (const id of [...owned.keys()]) {
            if (!list.some((entry) => entry.id === id)) { owned.delete(id); deleted.push(id) }
          }
        }
        return [nextCursor, claimed.map((entry) => [entry.id, entry.fields]), deleted]
      }
      case 'XACK': {
        const stream = text(args[0]!)
        const group = text(args[1]!)
        const ids = args.slice(2).map(text)
        const state = this.groups.get(`${stream}|${group}`)
        if (!state) throw new Error('NOGROUP')
        let acked = 0
        for (const owned of state.pending.values()) {
          for (const id of [...owned.keys()]) {
            if (ids.includes(id)) { owned.delete(id); acked += 1 }
          }
        }
        return acked
      }
      case 'SISMEMBER': {
        const key = text(args[0]!)
        this.expireIfNeeded(key)
        this.assertSet(key)
        const member = text(args[1]!)
        return this.sets.get(key)?.has(member) ? 1 : 0
      }
      case 'SADD': {
        const key = text(args[0]!)
        this.expireIfNeeded(key)
        this.assertSet(key)
        const set = this.sets.get(key) ?? new Set<string>()
        this.sets.set(key, set)
        let added = 0
        for (const member of args.slice(1).map(text)) {
          if (!set.has(member)) { set.add(member); added += 1 }
        }
        return added
      }
      case 'EXPIRE': {
        // EXPIRE <key> <seconds> -> 1 when the key exists and the TTL was set.
        const key = text(args[0]!)
        this.expireIfNeeded(key)
        if (!this.zsets.has(key) && !this.sets.has(key) && !this.strings.has(key)) return 0
        const seconds = Number(args[1]!)
        if (!Number.isFinite(seconds) || seconds < 0) throw new Error('ERR invalid expire time in EXPIRE')
        this.expiresAt.set(key, this.now() + seconds * 1000)
        return 1
      }
      case 'ZADD': {
        // ZADD <key> [NX|XX] <score> <member>.
        // NX anchors the await deadline to the FIRST dispatch of an episode: a redelivered event
        // must not push the bound forward. XX is the mirror: it updates only a member
        // that is ALREADY present, which is what makes the watchdog's failed-hook re-arm unable to
        // resurrect a member removed while the hook was in flight.
        const key = text(args[0]!)
        this.expireIfNeeded(key)
        this.assertZset(key)
        const argv = args.slice(1).map(text)
        const nx = argv[0]?.toUpperCase() === 'NX'
        const xx = !nx && argv[0]?.toUpperCase() === 'XX'
        if (nx || xx) argv.shift()
        const score = Number(argv[0]!)
        if (!Number.isFinite(score)) throw new Error('ERR value is not a valid float')
        const member = argv[1]!
        const zset = this.zsets.get(key) ?? new Map<string, number>()
        this.zsets.set(key, zset)
        if (nx && zset.has(member)) return 0
        if (xx && !zset.has(member)) return 0
        const added = zset.has(member) ? 0 : 1
        zset.set(member, score)
        return added
      }
      case 'ZSCORE': {
        // ZSCORE <key> <member> -> the score as a bulk string, or nil for a missing member.
        const key = text(args[0]!)
        this.expireIfNeeded(key)
        this.assertZset(key)
        const score = this.zsets.get(key)?.get(text(args[1]!))
        return score === undefined ? null : String(score)
      }
      case 'ZREMRANGEBYSCORE': {
        // ZREMRANGEBYSCORE <key> <min> <max> -> number of members dropped.
        const argv = args.map(text)
        this.expireIfNeeded(argv[0]!)
        this.assertZset(argv[0]!)
        const zset = this.zsets.get(argv[0]!)
        if (!zset) return 0
        const min = argv[1] === '-inf' ? -Infinity : Number(argv[1])
        const max = argv[2] === '+inf' || argv[2] === 'inf' ? Infinity : Number(argv[2])
        let removed = 0
        for (const [member, score] of [...zset]) {
          if (score >= min && score <= max) {
            zset.delete(member)
            removed += 1
          }
        }
        return removed
      }
      case 'ZREM': {
        const key = text(args[0]!)
        this.assertZset(key)
        const zset = this.zsets.get(key)
        if (!zset) return 0
        let removed = 0
        for (const member of args.slice(1).map(text)) {
          if (zset.delete(member)) removed += 1
        }
        return removed
      }
      case 'ZCARD': {
        this.expireIfNeeded(text(args[0]!))
        this.assertZset(text(args[0]!))
        return this.zsets.get(text(args[0]!))?.size ?? 0
      }
      case 'ZRANGEBYSCORE': {
        // ZRANGEBYSCORE <key> <min> <max> [WITHSCORES] [LIMIT <offset> <count>]
        const argv = args.map(text)
        const key = argv[0]!
        this.expireIfNeeded(key)
        this.assertZset(key)
        const min = argv[1] === '-inf' ? -Infinity : Number(argv[1])
        const max = argv[2] === '+inf' || argv[2] === 'inf' ? Infinity : Number(argv[2])
        const withScores = argv.includes('WITHSCORES')
        const limitAt = argv.indexOf('LIMIT')
        const offset = limitAt >= 0 ? Number(argv[limitAt + 1]) : 0
        const count = limitAt >= 0 ? Number(argv[limitAt + 2]) : Infinity
        const rows = [...(this.zsets.get(key) ?? new Map<string, number>())]
          .filter(([, score]) => score >= min && score <= max)
          .sort((a, b) => a[1] - b[1] || (a[0] < b[0] ? -1 : 1))
          .slice(offset, Number.isFinite(count) ? offset + count : undefined)
        return withScores ? rows.flatMap(([member, score]) => [member, String(score)]) : rows.map(([member]) => member)
      }
      default:
        throw new Error(`unsupported command ${cmd}`)
    }
  }

  private pendingFor(state: { pending: Map<string, Map<string, number>> }, consumer: string): Map<string, number> {
    const existing = state.pending.get(consumer)
    if (existing) return existing
    const created = new Map<string, number>()
    state.pending.set(consumer, created)
    return created
  }

  /** The verdict-binding register script: one atomic claim/no-op/conflict decision. */
  private evalVerdictRegister(argv: string[]): number {
    const keyCount = Number(argv[1])
    const [recordKey, ownerKey, markerKey, blockerKey] = argv.slice(2, 2 + keyCount)
    const [ttl, recordJson, owner, markerJson, blockerJson] = argv.slice(2 + keyCount)
    this.expireIfNeeded(ownerKey!)
    const cur = this.strings.get(ownerKey!)
    if (cur == null) {
      if (this.strings.has(ownerKey!)) return 2 // defensive: a non-atomic executor lost the NX race
      this.strings.set(ownerKey!, owner!)
      this.expiresAt.set(ownerKey!, this.now() + Number(ttl) * 1000)
      this.strings.set(recordKey!, recordJson!)
      this.expiresAt.set(recordKey!, this.now() + Number(ttl) * 1000)
      return 1
    }
    if (cur === owner) return 0
    const previous = JSON.parse(this.strings.get(recordKey!)!).binding
    const marker = JSON.parse(markerJson!)
    marker.candidates.unshift({ environment: previous.environment, repo: previous.repo, pr: previous.pr,
      originAgentId: cur, revision: previous.revision })
    this.strings.set(markerKey!, JSON.stringify(marker))
    this.expiresAt.set(markerKey!, this.now() + Number(ttl) * 1000)
    this.strings.set(blockerKey!, JSON.stringify({ ...JSON.parse(blockerJson!), detail: JSON.stringify(marker.candidates) }))
    this.expiresAt.set(blockerKey!, this.now() + Number(ttl) * 1000)
    return -1
  }

  /** The verdict-binding transfer script: a CAS-authorized ownership advance. */
  private evalVerdictTransfer(argv: string[]): number {
    const keyCount = Number(argv[1])
    const [recordKey, ownerKey] = argv.slice(2, 2 + keyCount)
    const [ttl, expectedOwner, newOwner, ticket, source, actor, registeredAt] = argv.slice(2 + keyCount)
    this.expireIfNeeded(ownerKey!)
    const cur = this.strings.get(ownerKey!)
    if (cur == null) return 0
    if (cur !== expectedOwner) return -1
    const record = JSON.parse(this.strings.get(recordKey!) ?? '{}') as Record<string, any>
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
    this.strings.set(recordKey!, JSON.stringify(record))
    this.expiresAt.set(recordKey!, this.now() + Number(ttl) * 1000)
    this.strings.set(ownerKey!, newOwner!)
    this.expiresAt.set(ownerKey!, this.now() + Number(ttl) * 1000)
    return 1
  }

  /** The verdict-binding receipt script: one atomic bounded append on the record. */
  private evalVerdictReceipt(argv: string[]): number {
    const keyCount = Number(argv[1])
    const [recordKey, ownerKey] = argv.slice(2, 2 + keyCount)
    const [ttl, receiptJson] = argv.slice(2 + keyCount)
    this.expireIfNeeded(recordKey!)
    const raw = this.strings.get(recordKey!)
    if (raw == null) return 0
    const record = JSON.parse(raw) as Record<string, any>
    this.expireIfNeeded(ownerKey!)
    if (this.strings.get(ownerKey!) !== record.binding.originAgentId) return 0
    const receipts: unknown[] = Array.isArray(record.receipts) ? record.receipts : []
    receipts.push(JSON.parse(receiptJson!))
    record.receipts = receipts.slice(-16)
    this.strings.set(recordKey!, JSON.stringify(record))
    const until = this.now() + Number(ttl) * 1000
    this.expiresAt.set(recordKey!, until)
    this.expiresAt.set(ownerKey!, until)
    return 1
  }

  /**
   * A real Redis refuses a sorted-set command against a key holding another type. Without this the
   * fake silently kept two parallel namespaces, so the SET -> ZSET key change of #12024 could not
   * be seen by any test and the upgrade from the base release looked clean while it was not.
   */
  private assertZset(key: string): void {
    if (this.sets.has(key) || this.strings.has(key)) throw new Error('WRONGTYPE Operation against a key holding the wrong kind of value')
  }

  /** The mirror of {@link assertZset}: SET commands refuse a sorted-set key. */
  private assertSet(key: string): void {
    if (this.zsets.has(key) || this.strings.has(key)) throw new Error('WRONGTYPE Operation against a key holding the wrong kind of value')
  }

  /** Drop a key whose TTL has passed, exactly as a Redis server would before answering. */
  private expireIfNeeded(key: string): void {
    const expiry = this.expiresAt.get(key)
    if (expiry == null || this.now() < expiry) return
    this.zsets.delete(key)
    this.sets.delete(key)
    this.strings.delete(key)
    this.expiresAt.delete(key)
  }

  /** Remaining TTL of one key in seconds: -2 missing key, -1 no expiry. */
  ttl(key: string): number {
    this.expireIfNeeded(key)
    if (!this.zsets.has(key) && !this.sets.has(key) && !this.strings.has(key)) return -2
    const expiry = this.expiresAt.get(key)
    return expiry == null ? -1 : Math.max(0, Math.round((expiry - this.now()) / 1000))
  }

  /** Members of one sorted set with their scores, for the watchdog and the dedupe marker. */
  zMembers(key: string): Array<[string, number]> {
    this.expireIfNeeded(key)
    return [...(this.zsets.get(key) ?? new Map<string, number>())]
  }

  private afterCursor(id: string, cursor: string): boolean {
    if (!cursor || cursor === '0') return true
    const [idMs, idSeq] = id.split('-').map(Number)
    const [cursorMs, cursorSeq] = cursor.split('-').map(Number)
    return idMs! > cursorMs! || (idMs === cursorMs && idSeq! > cursorSeq!)
  }

  /** Raw intake specs pushed to a stream, decoded from the `spec` field. */
  intakeSpecs(stream = ONESHOT_INTAKE_STREAM): OneshotIntakeSpec[] {
    return (this.entries.get(stream) ?? []).map((entry) => {
      const fields = entry.fields
      const at = fields.indexOf('spec')
      return JSON.parse(fields[at + 1]!) as OneshotIntakeSpec
    })
  }

  /** Raw `[field, value, ...]` pairs of one stream, in arrival order. */
  rawFields(stream: string): string[][] {
    return (this.entries.get(stream) ?? []).map((entry) => entry.fields)
  }

  pendingCount(stream: string, group: string): number {
    const state = this.groups.get(`${stream}|${group}`)
    if (!state) return 0
    let total = 0
    for (const owned of state.pending.values()) total += owned.size
    return total
  }

  /** Pending ids currently held by one consumer, in stream order. */
  pendingIds(stream: string, group: string, consumer: string): string[] {
    return [...(this.groups.get(`${stream}|${group}`)?.pending.get(consumer)?.keys() ?? [])]
  }

  /** Simulate lost XACKs: every entry of the stream goes back to one consumer's PEL. */
  loseAcks(stream: string, group: string, consumer: string): void {
    const state = this.groups.get(`${stream}|${group}`)
    if (!state) return
    const owned = this.pendingFor(state, consumer)
    for (const entry of this.entries.get(stream) ?? []) owned.set(entry.id, this.now())
  }

  /** Age every pending entry by `ms` so a reclaim threshold can be crossed without sleeping. */
  agePending(stream: string, group: string, ms: number): void {
    const state = this.groups.get(`${stream}|${group}`)
    if (!state) return
    for (const owned of state.pending.values()) {
      for (const [id, deliveredAt] of owned) owned.set(id, deliveredAt - ms)
    }
  }

  /** A queue-side migration, a flush or an eviction: the group simply stops existing. */
  dropGroup(stream: string, group: string): void {
    this.groups.delete(`${stream}|${group}`)
  }

  groupExists(stream: string, group: string): boolean {
    return this.groups.has(`${stream}|${group}`)
  }

  /** Every argument of every call of one command, for assertions on the wire format. */
  argsFor(cmd: string): string[][] {
    return this.calls.filter((call) => call.cmd === cmd).map((call) => call.args)
  }

  /** Members of one plain (legacy-typed) set. */
  setMembers(key: string): string[] {
    this.expireIfNeeded(key)
    return [...(this.sets.get(key) ?? [])]
  }
}
