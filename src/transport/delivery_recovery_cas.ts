import { canonicalJson } from '../runtime/runtime_config_plane.ts'
import { recoveryId, verifyRecoveryReceipt, type RecoveryReferences } from './delivery_recovery.ts'
import { sha256Hex, type BlobRedis } from './output_transport.ts'

export const RECOVERY_SETTLE_LUA = `
local previousAudit = redis.call('GET', KEYS[4])
local currentRaw = redis.call('GET', KEYS[1])
if previousAudit then
  local a = cjson.decode(previousAudit)
  if a.recovery_id ~= ARGV[3] or a.receipt_sha256 ~= ARGV[4] then return 'audit_conflict' end
  if currentRaw then
    local current = cjson.decode(currentRaw)
    local refs = cjson.decode(ARGV[2])
    if current.last_terminal and current.last_terminal.delivered == true and current.last_terminal.job_ref == refs.job_ref and not current.delivery_debt then return 'already_settled' end
  end
end
if redis.call('EXISTS', KEYS[2]) == 1 or redis.call('EXISTS', KEYS[3]) == 1 then return 'worker_owned_or_draining' end
local raw = currentRaw
if not raw or raw ~= ARGV[1] then return 'lifecycle_changed' end
local life = cjson.decode(raw)
local expected = cjson.decode(ARGV[2])
local debt = life.delivery_debt
local terminal = life.last_terminal
if life.state ~= 'error' or life.reason ~= 'terminal-delivery-failed' or life.active_count ~= 0 or life.queue_count ~= 0 or life.state_since ~= expected.state_since then return 'lifecycle_unsafe' end
if not debt or not terminal or debt.delivered ~= false or terminal.delivered ~= false or debt.job_ref ~= expected.job_ref or terminal.job_ref ~= expected.job_ref or debt.at ~= expected.original_at or terminal.at ~= expected.original_at or debt.outcome ~= expected.original_outcome or terminal.outcome ~= expected.original_outcome then return 'debt_mismatch' end
local remaining = redis.call('PTTL', KEYS[1])
if remaining <= 0 then return 'lifecycle_expired' end
life.last_terminal.delivered = true
life.delivery_debt = nil
life.updated_at = ARGV[6]
redis.call('SET', KEYS[4], ARGV[5], 'NX')
redis.call('SET', KEYS[1], cjson.encode(life), 'PX', remaining)
return 'settled'
`
export async function settleRecovery(args: {
  redis: BlobRedis; refs: RecoveryReferences; expectedRaw: string; receipt: unknown; portalPublicKey: Uint8Array
  lifecyclePrefix: string; presencePrefix: string
}): Promise<'settled'|'already_settled'> {
  // Only a verified, requester-signed full-output receipt reaches the CAS.
  const receipt = await verifyRecoveryReceipt(args.receipt, args.refs, args.portalPublicKey)
  const id = recoveryId(args.refs), receiptText = canonicalJson(receipt), receiptHash = sha256Hex(receiptText)
  const now = new Date().toISOString()
  const audit = canonicalJson({ schema: 'alloyium.a2a.delivery-recovery.audit.v1', recovery_id: id, receipt_sha256: receiptHash, receipt, previous_lifecycle_sha256: sha256Hex(args.expectedRaw), operator_id: args.refs.operator_id, at: now })
  const result = await args.redis.send('EVAL', [RECOVERY_SETTLE_LUA, '4', args.lifecyclePrefix + 'lifecycle:' + args.refs.agent_id, args.presencePrefix + args.refs.agent_id, args.lifecyclePrefix + 'drain:' + args.refs.agent_id, args.lifecyclePrefix + 'delivery-recovery:' + id, args.expectedRaw, canonicalJson(args.refs), id, receiptHash, audit, now])
  if (result !== 'settled' && result !== 'already_settled') throw new Error(`recovery_settlement_refused:${String(result)}`)
  return result
}
