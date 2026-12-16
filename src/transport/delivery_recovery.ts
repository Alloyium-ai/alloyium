// Receipt-backed recovery is distinct from the missing historical terminal.
import { canonicalJson } from '../runtime/runtime_config_plane.ts'
import { importEd25519Seed, importEd25519Pub, signCanonical, verifyCanonical, canonical, decryptDirectEnvelopeBody, type Envelope } from './a2a-channel.ts'
import { sha256Hex, utf8ByteLength, getBlob, isCanonicalInputBlobKey, type BlobRedis, type BlobRef } from './output_transport.ts'

export const RECOVERY_SCHEMA = 'codex.turn.recovery.v1'
export const RECEIPT_SCHEMA = 'alloyium.a2a.delivery-recovery.receipt.v1'
export const MAX_RECOVERY_BYTES = 1024 * 1024
export type RecoveryReferences = {
  agent_id: string; requester: string; corr: string; job_ref: string; state_since: string
  session_id: string; thread_id: string; turn_id: string; original_at: string; original_outcome: 'completed'
  original_seq_unavailable: true; evidence_sha256: string; output_sha256: string; output_bytes: number; operator_id: string; start_reply_id: string; start_proof_sha256: string; portal_send_id: string
}
export type RecoveryEnvelope = RecoveryReferences & BlobRef & { schema: typeof RECOVERY_SCHEMA; recovery_id: string; output_preview: true; output: string; start_proof: Envelope }
export type RecoveryReceipt = {
  schema: typeof RECEIPT_SCHEMA; recovery_id: string; references: RecoveryReferences
  reply_id: string; send_id: string; received_at: string; full_output_persisted: true; signature: string
}
const ID = /^[a-zA-Z0-9][a-zA-Z0-9:._-]{0,127}$/
const HASH = /^[a-f0-9]{64}$/
export function recoveryReferences(value: unknown): RecoveryReferences {
  const v = value as Record<string, unknown>
  if (!v || typeof v !== 'object' || Array.isArray(v)) throw new Error('recovery_references_invalid')
  const fields = ['agent_id','requester','corr','job_ref','state_since','session_id','thread_id','turn_id','original_at','evidence_sha256','output_sha256','operator_id','start_reply_id','start_proof_sha256','portal_send_id']
  if (fields.some(k => typeof v[k] !== 'string' || !(v[k] as string).length || (v[k] as string).length > 128)) throw new Error('recovery_references_invalid')
  if (!ID.test(v.agent_id as string) || !ID.test(v.requester as string) || !ID.test(v.operator_id as string) || !HASH.test(v.evidence_sha256 as string) || !HASH.test(v.output_sha256 as string) || !HASH.test(v.start_proof_sha256 as string)) throw new Error('recovery_references_invalid')
  if (v.original_seq_unavailable !== true || 'seq' in v || 'original_seq' in v || v.original_outcome !== 'completed') throw new Error('recovery_historical_sequence_or_outcome_invalid')
  if (!Number.isSafeInteger(v.output_bytes) || Number(v.output_bytes) < 1 || Number(v.output_bytes) > MAX_RECOVERY_BYTES) throw new Error('recovery_output_limit')
  if (!Number.isFinite(Date.parse(v.state_since as string)) || !Number.isFinite(Date.parse(v.original_at as string))) throw new Error('recovery_time_invalid')
  const jobRef = 'job:' + sha256Hex(`realtime:${v.session_id}:${v.corr}`).slice(0,16)
  if (v.job_ref !== jobRef) throw new Error('recovery_job_reference_mismatch')
  return Object.fromEntries([...fields, 'original_outcome','original_seq_unavailable','output_bytes'].map(k => [k,v[k]])) as RecoveryReferences
}
export const recoveryId = (refs: RecoveryReferences): string => sha256Hex(canonicalJson(recoveryReferences(refs)))
export function parseRecoveryEnvelope(value: unknown): RecoveryEnvelope {
  const v = value as RecoveryEnvelope
  const refs = recoveryReferences(v)
  if (v.schema !== RECOVERY_SCHEMA || v.recovery_id !== recoveryId(refs) || v.output_preview !== true || v.sha256 !== refs.output_sha256 || v.len !== refs.output_bytes || v.encoding !== 'utf8' || !isCanonicalInputBlobKey(v.result_ref) || !Number.isFinite(Date.parse(v.expires_at)) || typeof v.output !== 'string' || utf8ByteLength(v.output) > 1024) throw new Error('recovery_envelope_invalid')
  if (!v.start_proof || utf8ByteLength(JSON.stringify(v.start_proof)) > 6144 || sha256Hex(canonical(v.start_proof)) !== refs.start_proof_sha256) throw new Error('recovery_start_proof_invalid')
  return v
}
export function assertRecoveryOutput(text: string, refs: RecoveryReferences): void {
  if (utf8ByteLength(text) !== refs.output_bytes || sha256Hex(text) !== refs.output_sha256) throw new Error('recovery_output_mismatch')
}
export async function resolveRecoveryOutput(redis: BlobRedis, envelope: RecoveryEnvelope): Promise<string> {
  const found = await getBlob(redis, envelope)
  if (!found.ok) throw new Error('recovery_blob_unavailable')
  assertRecoveryOutput(found.text, envelope)
  return found.text
}
export function seedBytes(raw: Uint8Array): Uint8Array {
  if (raw.length === 32) return raw
  const text = Buffer.from(raw).toString('utf8').trim()
  const bytes = Buffer.from(text, /^[a-f0-9]{64}$/i.test(text) ? 'hex' : 'base64')
  if (bytes.length !== 32) throw new Error('recovery_signing_key_invalid')
  return bytes
}
export async function signRecoveryReceipt(unsigned: Omit<RecoveryReceipt,'signature'>, seed: Uint8Array): Promise<RecoveryReceipt> {
  return { ...unsigned, signature: await signCanonical('ed25519', await importEd25519Seed(seedBytes(seed)), canonicalJson(unsigned)) }
}
export async function verifyRecoveryReceipt(value: unknown, refs: RecoveryReferences, pub: Uint8Array): Promise<RecoveryReceipt> {
  const r = value as RecoveryReceipt
  if (!r || r.schema !== RECEIPT_SCHEMA || r.recovery_id !== recoveryId(refs) || canonicalJson(recoveryReferences(r.references)) !== canonicalJson(refs) || r.full_output_persisted !== true || !ID.test(r.reply_id) || !ID.test(r.send_id) || r.send_id !== refs.portal_send_id || !Number.isFinite(Date.parse(r.received_at))) throw new Error('recovery_receipt_mismatch')
  const { signature, ...unsigned } = r
  if (!await verifyCanonical('ed25519', await importEd25519Pub(pub), canonicalJson(unsigned), signature)) throw new Error('recovery_receipt_signature_invalid')
  return r
}

export async function verifyRecoveryStartSignature(proof: Envelope, refs: RecoveryReferences, pub: Uint8Array): Promise<void> {
  if (proof.id !== refs.start_reply_id || proof.from !== refs.agent_id || proof.to !== refs.requester || proof.corr !== refs.corr || proof.type !== 'reply' || proof.alg !== 'ed25519' || !proof.sig || sha256Hex(canonical(proof)) !== refs.start_proof_sha256) throw new Error('recovery_start_route_invalid')
  if (!await verifyCanonical('ed25519', await importEd25519Pub(pub), canonical(proof), proof.sig)) throw new Error('recovery_start_signature_invalid')
}
export async function verifyRecoveryStart(proof: Envelope, refs: RecoveryReferences, pub: Uint8Array, recipientSeed?: Uint8Array): Promise<void> {
  await verifyRecoveryStartSignature(proof,refs,pub)
  const body = proof.enc ? (recipientSeed ? await decryptDirectEnvelopeBody(proof, seedBytes(recipientSeed)) : null) : proof.body
  if (!body) throw new Error('recovery_start_decryption_required')
  const started = JSON.parse(body)
  if (started.schema !== 'codex.turn.started.v1' || started.session_id !== refs.session_id || started.thread_id !== refs.thread_id || started.turn_id !== refs.turn_id) throw new Error('recovery_start_reference_mismatch')
}

export const START_ATTESTATION_SCHEMA='alloyium.a2a.delivery-recovery.start-proof.v1'
export type StartAttestation={schema:typeof START_ATTESTATION_SCHEMA;recovery_id:string;references:RecoveryReferences;verified_at:string;signature:string}
export async function signStartAttestation(refs:RecoveryReferences,seed:Uint8Array):Promise<StartAttestation>{
  const unsigned={schema:START_ATTESTATION_SCHEMA,recovery_id:recoveryId(refs),references:refs,verified_at:new Date().toISOString()}
  return {...unsigned,signature:await signCanonical('ed25519',await importEd25519Seed(seedBytes(seed)),canonicalJson(unsigned))}
}
export async function verifyStartAttestation(value:unknown,refs:RecoveryReferences,pub:Uint8Array):Promise<void>{
  const v=value as StartAttestation
  if(!v||v.schema!==START_ATTESTATION_SCHEMA||v.recovery_id!==recoveryId(refs)||canonicalJson(recoveryReferences(v.references))!==canonicalJson(refs)||!Number.isFinite(Date.parse(v.verified_at)))throw new Error('recovery_start_attestation_mismatch')
  const {signature,...unsigned}=v
  if(!await verifyCanonical('ed25519',await importEd25519Pub(pub),canonicalJson(unsigned),signature))throw new Error('recovery_start_attestation_signature_invalid')
}
