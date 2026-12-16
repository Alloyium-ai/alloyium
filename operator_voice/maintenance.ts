import type {VoicePolicy} from './policy.ts'
import {VoiceStore,CALLBACK_BUDGET_WINDOW_MS} from './store.ts'

/** An absent fresh receipt means uncertainty, never successful or failed peer work. */
export function reconcileRequests(store:VoiceStore,policy:VoicePolicy,now:number):number{
  return store.db.transaction(()=>{
    const rows=store.db.query("SELECT id FROM requests WHERE state IN ('prepared','published','admitted','running') AND evidence_at<=?").all(now-policy.limits.requestStaleMs) as {id:string}[]
    for(const row of rows){store.db.query("UPDATE requests SET state='uncertain' WHERE id=?").run(row.id);store.audit('fleet_stale',row.id,now)}
    return rows.length
  })()
}

/** Run only after a successful snapshot. Retain active calls and all daily-budget evidence. */
export function pruneVoiceState(store:VoiceStore,policy:VoicePolicy,now:number):void{
  const retention=policy.storage.retention
  store.db.transaction(()=>{
    const old=store.db.query("SELECT id FROM requests WHERE updated_at<? AND state IN ('completed','failed','uncertain')").all(now-retention.requestSeconds*1000) as {id:string}[]
    for(const row of old){
      store.db.query('DELETE FROM request_turns WHERE request=?').run(row.id)
      store.db.query('DELETE FROM receipts WHERE request=?').run(row.id)
      store.db.query('DELETE FROM requests WHERE id=?').run(row.id)
    }
    store.db.query('DELETE FROM receipts WHERE created_at<? AND id NOT IN (SELECT admission_receipt FROM request_turns UNION SELECT terminal_receipt FROM request_turns WHERE terminal_receipt IS NOT NULL)').run(now-retention.receiptSeconds*1000)
    store.db.query('DELETE FROM audit WHERE max(at,last_at)<?').run(now-retention.auditSeconds*1000)
    store.db.query('DELETE FROM calls WHERE closed=1 AND updated_at<?').run(now-retention.closedCallSeconds*1000)
    store.db.query('DELETE FROM callback_attempts WHERE at<?').run(now-Math.max(retention.callbackSeconds*1000,CALLBACK_BUDGET_WINDOW_MS))
    const callbacks=store.db.query("SELECT id,event_at,expires FROM callbacks WHERE expires<? AND state IN ('answered','cancelled','expired')").all(now-retention.callbackSeconds*1000) as {id:string;event_at:number;expires:number}[]
    let floor=store.callbackFloor()
    for(const row of callbacks){
      floor=Math.max(floor,row.event_at+1,row.expires+1)
      store.db.query('DELETE FROM decisions WHERE callback=?').run(row.id)
      store.db.query('DELETE FROM callback_receipts WHERE callback=?').run(row.id)
      store.db.query('DELETE FROM callbacks WHERE id=?').run(row.id)
    }
    store.db.query("INSERT INTO voice_metadata(name,value) VALUES ('callback-event-floor',?) ON CONFLICT(name) DO UPDATE SET value=max(value,excluded.value)").run(floor)
  })()
}
