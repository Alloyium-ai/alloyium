import { Database } from 'bun:sqlite'
import { secureRecoveryDatabasePath } from '../transport/recovery_storage.ts'
import { canonicalJson } from '../runtime/runtime_config_plane.ts'
import { parseRecoveryEnvelope, recoveryReferences, resolveRecoveryOutput, signRecoveryReceipt, RECEIPT_SCHEMA, verifyRecoveryStart, signStartAttestation, type RecoveryReceipt } from '../transport/delivery_recovery.ts'
import { type BlobRedis } from '../transport/output_transport.ts'

/** Shares the durable outbox DB: full output, signed receipt and disposition commit together. */
export class PortalDeliveryRecoveryStore {
  private db: Database
  constructor(path: string) {
    secureRecoveryDatabasePath(path)
    this.db = new Database(path)
    this.db.exec('PRAGMA busy_timeout=5000')
    this.db.exec('PRAGMA synchronous=FULL')
    this.db.exec(`CREATE TABLE IF NOT EXISTS portal_delivery_recovery (recovery_id TEXT PRIMARY KEY, receipt_json TEXT NOT NULL, output TEXT NOT NULL,event_pending INTEGER NOT NULL DEFAULT 1)`)
    const columns=this.db.query('PRAGMA table_info(portal_delivery_recovery)').all() as Array<{name:string}>
    if(!columns.some(c=>c.name==='event_pending'))this.db.exec('ALTER TABLE portal_delivery_recovery ADD COLUMN event_pending INTEGER NOT NULL DEFAULT 1')
    secureRecoveryDatabasePath(path)
  }
  read(id: string): RecoveryReceipt | null {
    if (!/^[a-f0-9]{64}$/.test(id)) return null
    const row = this.db.query('SELECT receipt_json FROM portal_delivery_recovery WHERE recovery_id=?').get(id) as { receipt_json: string } | null
    return row ? JSON.parse(row.receipt_json) : null
  }
  output(id: string): string | undefined {
    return (this.db.query('SELECT output FROM portal_delivery_recovery WHERE recovery_id=?').get(id) as { output: string } | null)?.output
  }
  private originalSend(refs: import('../transport/delivery_recovery.ts').RecoveryReferences): any {
    const row=this.db.query('SELECT id,status,payload_json,reply_id,pending_reply_id FROM portal_send_outbox WHERE bus_id=?').get(refs.corr) as any
    if(!row||row.id!==refs.portal_send_id||row.status!=='published')throw new Error('recovery_original_send_invalid')
    const payload=JSON.parse(row.payload_json),request=JSON.parse(payload.args.body)
    if(payload.routed_to!==refs.agent_id||payload.args.to!==refs.agent_id||payload.args.type!=='request'||request.session_id!==refs.session_id||request.thread_key!==refs.session_id||!['codex.session.input.v1','codex.turn.start.v1'].includes(request.schema))throw new Error('recovery_original_request_mismatch')
    return row
  }
  async attestStart(proof: import('../transport/a2a-channel.ts').Envelope, refs: import('../transport/delivery_recovery.ts').RecoveryReferences, seed:Uint8Array,senderPub:Uint8Array):Promise<import('../transport/delivery_recovery.ts').StartAttestation>{
    this.originalSend(refs)
    await verifyRecoveryStart(proof,refs,senderPub,seed)
    return signStartAttestation(refs,seed)
  }
  async acceptVerified(message: { id: string; from: string; to: string; corr?: string; type: string; body: string }, portalId: string, redis: BlobRedis, seed: Uint8Array, senderPub: Uint8Array, appendEvidence: (receipt: RecoveryReceipt) => boolean): Promise<RecoveryReceipt> {
    const envelope = parseRecoveryEnvelope(JSON.parse(message.body))
    const refs = recoveryReferences(envelope)
    if (message.type !== 'reply' || message.from !== refs.agent_id || message.to !== portalId || portalId !== refs.requester || message.corr !== refs.corr) throw new Error('recovery_route_mismatch')
    await verifyRecoveryStart(envelope.start_proof, refs, senderPub, seed)
    const previous = this.read(envelope.recovery_id)
    if (previous) { this.drainEvents(appendEvidence);return previous }
    const row=this.originalSend(refs)
    if(row.reply_id||row.pending_reply_id)throw new Error('recovery_original_send_not_unsettled')
    const output = await resolveRecoveryOutput(redis, envelope)
    const receipt = await signRecoveryReceipt({ schema: RECEIPT_SCHEMA, recovery_id: envelope.recovery_id, references: refs, reply_id: message.id, send_id: row.id, received_at: new Date().toISOString(), full_output_persisted: true }, seed)
    const committed=this.db.transaction(() => {
      const existing = this.read(envelope.recovery_id)
      if (existing) return existing
      const changed = this.db.query(`UPDATE portal_send_outbox SET reply_id=?,reply_status='reply',updated_at=? WHERE id=? AND status='published' AND reply_id IS NULL AND pending_reply_id IS NULL`).run(message.id, receipt.received_at, row.id)
      if (changed.changes !== 1) throw new Error('recovery_outbox_changed')
      this.db.query('INSERT INTO portal_delivery_recovery(recovery_id,receipt_json,output,event_pending) VALUES (?,?,?,1)').run(envelope.recovery_id, canonicalJson(receipt), output)
      return receipt
    }).immediate()
    this.drainEvents(appendEvidence)
    return committed
  }
  drainEvents(append: (receipt: RecoveryReceipt)=>boolean): number {
    const rows=this.db.query('SELECT recovery_id,receipt_json FROM portal_delivery_recovery WHERE event_pending=1 LIMIT 50').all() as Array<{recovery_id:string;receipt_json:string}>
    let emitted=0
    for(const row of rows) {
      try {
        if(!append(JSON.parse(row.receipt_json)))continue
        this.db.query('UPDATE portal_delivery_recovery SET event_pending=0 WHERE recovery_id=? AND event_pending=1').run(row.recovery_id)
        emitted++
      } catch { /* Keep the durable pending event for the next pass. */ }
    }
    return emitted
  }
  close(): void { this.db.close() }
}
