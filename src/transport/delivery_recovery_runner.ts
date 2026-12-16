import { canonicalJson } from '../runtime/runtime_config_plane.ts'
import { recoveryReferences, recoveryId, RECOVERY_SCHEMA, assertRecoveryOutput, verifyRecoveryReceipt, parseRecoveryEnvelope, resolveRecoveryOutput, type RecoveryReceipt, type RecoveryEnvelope, type RecoveryReferences } from './delivery_recovery.ts'
import { putBlob, sentOk, sendError, type BlobRedis, type BlobRef, utf8ByteLength, truncateToBytes, delBlob } from './output_transport.ts'
import { realtimeBlobRedis } from '../realtime/realtime_blob_store.ts'
import { settleRecovery } from './delivery_recovery_cas.ts'
import type { Envelope } from './a2a-channel.ts'
import type { RecoveryLimits } from './delivery_recovery_settings.ts'

export type RecoveryAttempt = { recovery_id: string; phase: 'prepared'|'publish_pending'|'published'|'publish_rejected'|'settlement_pending'|'settled'; envelope?: RecoveryEnvelope; receipt?: RecoveryReceipt }
export type RecoveryHooks = {
  redis: BlobRedis; checkInactive: () => Promise<void>; publish: (body: string, corr: string, signal: AbortSignal) => Promise<unknown>
  readReceipt: (id: string, signal: AbortSignal) => Promise<unknown | null>
  readAttempt: () => Promise<RecoveryAttempt | null>; saveAttempt: (attempt: RecoveryAttempt) => Promise<void>
  sleep?: (ms: number) => Promise<void>; portalPublicKey: Uint8Array; lifecyclePrefix: string; presencePrefix: string
  // From delivery_recovery_settings.ts: the configured A2A send limit, preview size and receipt poll interval.
  limits: RecoveryLimits
}
function assertLifecycle(raw: string | null, refs: RecoveryReferences): string {
  if (!raw) throw new Error('recovery_lifecycle_missing')
  const life = JSON.parse(raw)
  if (life.state !== 'error' || life.reason !== 'terminal-delivery-failed' || life.active_count !== 0 || life.queue_count !== 0 || life.state_since !== refs.state_since) throw new Error('recovery_lifecycle_unsafe')
  for (const marker of [life.last_terminal,life.delivery_debt]) if (!marker || marker.delivered !== false || marker.at !== refs.original_at || marker.job_ref !== refs.job_ref || marker.outcome !== refs.original_outcome) throw new Error('recovery_debt_mismatch')
  return raw
}
export function buildRecoveryEnvelope(refs: RecoveryReferences, blob: BlobRef, proof: Envelope, text: string, cap: number, previewMaxBytes: number): RecoveryEnvelope {
  const wrap = (output: string): RecoveryEnvelope => ({ ...refs, ...blob, schema: RECOVERY_SCHEMA, recovery_id: recoveryId(refs), output_preview: true, output, start_proof: proof })
  let lo = 0, hi = Math.min(previewMaxBytes,utf8ByteLength(text)), best: RecoveryEnvelope | null = null
  while (lo <= hi) {
    const mid = Math.floor((lo+hi)/2), body = wrap(truncateToBytes(text,mid).text)
    if (utf8ByteLength(JSON.stringify(body)) <= cap) { best=body; lo=mid+1 } else hi=mid-1
  }
  if (!best) throw new Error('recovery_metadata_exceeds_cap')
  return best
}
export async function runRecovery(refsInput: RecoveryReferences, text: string, proof: Envelope, hooks: RecoveryHooks, signal: AbortSignal): Promise<string> {
  const refs = recoveryReferences(refsInput), id = recoveryId(refs)
  const { envelopeCap, previewMaxBytes, receiptPollMs } = hooks.limits
  assertRecoveryOutput(text,refs)
  const checkDeadline = () => { if (signal.aborted) throw new Error('recovery_deadline') }
  const check = async () => {
    checkDeadline(); await hooks.checkInactive(); checkDeadline()
    if (await hooks.redis.get(hooks.presencePrefix+refs.agent_id) || await hooks.redis.get(hooks.lifecyclePrefix+'drain:'+refs.agent_id)) throw new Error('recovery_worker_owned_or_draining')
    checkDeadline()
  }
  await check()
  let attempt = await hooks.readAttempt()
  if (attempt && attempt.recovery_id !== id) throw new Error('recovery_attempt_mismatch')
  // Receipt lookup comes first on every retry. An ambiguous send never triggers
  // another publication or another blob write.
  let receipt: unknown | null = attempt?.receipt ?? await hooks.readReceipt(id,signal)
  checkDeadline()
  if (!receipt) {
    assertLifecycle(await hooks.redis.get(hooks.lifecyclePrefix+'lifecycle:'+refs.agent_id),refs)
    if (attempt && !['prepared','publish_rejected'].includes(attempt.phase)) throw new Error('recovery_receipt_missing_ambiguous_publish')
    if (!attempt) { attempt={ recovery_id:id,phase:'prepared' }; await hooks.saveAttempt(attempt) }
    let envelope = attempt.envelope
    if (envelope) {
      parseRecoveryEnvelope(envelope)
      if (envelope.recovery_id!==id) throw new Error('recovery_attempt_envelope_mismatch')
      try { await resolveRecoveryOutput(hooks.redis,envelope) } catch {
        checkDeadline();await delBlob(realtimeBlobRedis(hooks.redis,refs.agent_id),envelope.result_ref);envelope=undefined
      }
    }
    if (!envelope) {
      const store = realtimeBlobRedis(hooks.redis,refs.agent_id)
      const blob = await putBlob(store,{text})
      try {
        envelope=buildRecoveryEnvelope(refs,blob,proof,text,envelopeCap,previewMaxBytes)
        attempt={ ...attempt,envelope }
        await hooks.saveAttempt(attempt)
      } catch(error) { await delBlob(store,blob.result_ref);throw error }
    }
    await check()
    assertLifecycle(await hooks.redis.get(hooks.lifecyclePrefix+'lifecycle:'+refs.agent_id),refs)
    attempt={ ...attempt,phase:'publish_pending' }; await hooks.saveAttempt(attempt); checkDeadline()
    const result=await hooks.publish(JSON.stringify(envelope),refs.corr,signal)
    checkDeadline()
    if (!sentOk(result)) {
      if (['rate_limited','body_too_large'].includes(sendError(result))) await hooks.saveAttempt({ ...attempt,phase:'publish_rejected' })
      throw new Error('recovery_publish_not_confirmed')
    }
    attempt={ ...attempt,phase:'published' }; await hooks.saveAttempt(attempt)
    // Poll for the receipt until it arrives or the caller's overall deadline aborts the run.
    while (!receipt) {
      checkDeadline(); receipt=await hooks.readReceipt(id,signal)
      if (!receipt) await (hooks.sleep ?? Bun.sleep)(receiptPollMs)
    }
  }
  checkDeadline()
  const verified=await verifyRecoveryReceipt(receipt,refs,hooks.portalPublicKey)
  await check()
  const expectedRaw=await hooks.redis.get(hooks.lifecyclePrefix+'lifecycle:'+refs.agent_id)
  if (!expectedRaw) throw new Error('recovery_lifecycle_missing')
  await hooks.saveAttempt({ recovery_id:id,phase:'settlement_pending',envelope:attempt?.envelope,receipt:verified })
  checkDeadline()
  const result=await settleRecovery({ redis:hooks.redis,refs,expectedRaw,receipt:verified,portalPublicKey:hooks.portalPublicKey,lifecyclePrefix:hooks.lifecyclePrefix,presencePrefix:hooks.presencePrefix })
  checkDeadline()
  await hooks.saveAttempt({ recovery_id:id,phase:'settled',envelope:attempt?.envelope,receipt:verified })
  return result
}
