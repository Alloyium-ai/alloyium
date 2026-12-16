import { BLOB_KEY_PREFIX, sha256Hex, type BlobRedis } from '../transport/output_transport.ts'
import { parseRealtimeOutputLimit, REALTIME_OUTPUT_BYTES, realtimeUtf8Bytes, hasUnpairedSurrogate } from './realtime_output_buffer.ts'

export const REALTIME_PEER_STORAGE_BYTES = 32 * 1024 * 1024
export const REALTIME_TOTAL_STORAGE_BYTES = 64 * 1024 * 1024
const QUOTA_PREFIX = BLOB_KEY_PREFIX + 'realtime-quota:'
// Charge at least 1KiB per blob, so small values cannot create unbounded
// reference and ledger overhead. Redis commits each blob and its quota together.
export const REALTIME_BLOB_WRITE_LUA = `
local clock = redis.call('TIME')
local now = tonumber(clock[1]) * 1000 + math.floor(tonumber(clock[2]) / 1000)
local function release(ref)
  local record = redis.call('HGET', KEYS[2], ref)
  if record then
    local owner, charge = string.match(record, '^([^:]+):(%d+)$')
    redis.call('HINCRBY', KEYS[3], owner, -tonumber(charge))
    redis.call('HINCRBY', KEYS[3], '@total', -tonumber(charge))
    if tonumber(redis.call('HGET', KEYS[3], owner)) == 0 then redis.call('HDEL', KEYS[3], owner) end
    redis.call('HDEL', KEYS[2], ref)
    redis.call('ZREM', KEYS[1], ref)
  end
end
if ARGV[1] == 'DEL' then
  release(KEYS[4])
  return redis.call('DEL', KEYS[4])
end
for _, ref in ipairs(redis.call('ZRANGEBYSCORE', KEYS[1], '-inf', now)) do release(ref) end
local charge = math.max(string.len(ARGV[2]), 1024)
local peer = tonumber(redis.call('HGET', KEYS[3], ARGV[3]) or '0')
local total = tonumber(redis.call('HGET', KEYS[3], '@total') or '0')
if peer + charge > tonumber(ARGV[5]) or total + charge > tonumber(ARGV[6]) then return 'quota_exceeded' end
local result = redis.call('SET', KEYS[4], ARGV[2], 'NX', 'EX', ARGV[4])
if not result then return false end
redis.call('HSET', KEYS[2], KEYS[4], ARGV[3] .. ':' .. charge)
redis.call('ZADD', KEYS[1], now + tonumber(ARGV[4]) * 1000, KEYS[4])
redis.call('HINCRBY', KEYS[3], ARGV[3], charge)
redis.call('HINCRBY', KEYS[3], '@total', charge)
for i = 1, 3 do redis.call('PEXPIRE', KEYS[i], math.max(tonumber(ARGV[4]) * 1000, redis.call('PTTL', KEYS[i]))) end
return result
`

/** Private gateway wrapper: keep putBlob's timeout and late-write cleanup. */
export function realtimeBlobRedis(redis: BlobRedis, owner: string, maxBytes = REALTIME_OUTPUT_BYTES): BlobRedis {
  const limit = parseRealtimeOutputLimit(maxBytes)
  const ownerKey = sha256Hex(owner)
  const ledger = [QUOTA_PREFIX + 'expiry', QUOTA_PREFIX + 'entries', QUOTA_PREFIX + 'bytes']
  return {
    get: (key) => redis.get(key),
    async send(command, args) {
      if (command === 'SET') {
        if (hasUnpairedSurrogate(args[1]!)) throw new Error('realtime_output_invalid_unicode')
        if (realtimeUtf8Bytes(args[1]!) > limit) throw new Error('realtime_output_too_large')
        const ttl = args[args.indexOf('EX') + 1]!
        const result = await redis.send('EVAL', [REALTIME_BLOB_WRITE_LUA, '4', ...ledger, args[0]!, 'SET', args[1]!, ownerKey, ttl, String(REALTIME_PEER_STORAGE_BYTES), String(REALTIME_TOTAL_STORAGE_BYTES)])
        if (result === 'quota_exceeded') throw new Error('realtime_output_storage_quota')
        return result
      }
      if (command === 'DEL') return redis.send('EVAL', [REALTIME_BLOB_WRITE_LUA, '4', ...ledger, args[0]!, 'DEL'])
      throw new Error('unsupported realtime blob operation')
    },
  }
}
