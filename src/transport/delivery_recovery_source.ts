import { createHash } from 'node:crypto'
import { createReadStream } from 'node:fs'
import { canonicalJson } from '../runtime/runtime_config_plane.ts'
import type { RecoveryReferences } from './delivery_recovery.ts'

/** Reconstruct only the selected durable Codex task; never substitute arbitrary text. */
export async function verifyRecoverySource(path: string, refs: RecoveryReferences, output: string): Promise<void> {
  let buffer='', selected=false, complete=false, threadVerified=false
  const hash=createHash('sha256');hash.update('[')
  let records=0, outputBytes=0
  const addEvidence=(row:unknown)=>{if(records++>4098)throw new Error('recovery_source_record_limit');if(records>1)hash.update(',');hash.update(canonicalJson(row))}
  const parts: string[]=[]
  for await(const chunk of createReadStream(path,{encoding:'utf8',highWaterMark:65536})) {
    buffer+=chunk
    if(buffer.length>4*1024*1024)throw new Error('recovery_source_line_limit')
    let newline: number
    while((newline=buffer.indexOf('\n'))>=0){
      const line=buffer.slice(0,newline);buffer=buffer.slice(newline+1)
      if(!line)continue
      const row=JSON.parse(line), payload=row.payload ?? {}
      if(row.type==='session_meta'&&payload.id===refs.thread_id)threadVerified=true
      if(row.type==='event_msg'&&payload.type==='task_started'&&payload.turn_id===refs.turn_id){
        if(selected||complete)throw new Error('recovery_source_duplicate_turn')
        selected=true;addEvidence(row);continue
      }
      if(!selected)continue
      if(row.type==='response_item'&&payload.type==='message'&&payload.role==='assistant'){
        const text=(payload.content ?? []).filter((x:any)=>x.type==='output_text').map((x:any)=>x.text).join('')
        outputBytes+=Buffer.byteLength(text,'utf8');if(outputBytes>1024*1024)throw new Error('recovery_source_output_limit')
        parts.push(text);addEvidence(row)
      }
      if(row.type==='event_msg'&&payload.type==='task_complete'&&payload.turn_id===refs.turn_id){
        if(Math.abs(Date.parse(row.timestamp)-Date.parse(refs.original_at))>2000)throw new Error('recovery_source_terminal_time_mismatch')
        addEvidence(row);selected=false;complete=true
      }
    }
  }
  const text=parts.join('').trim()
  hash.update(']')
  if(!threadVerified||!complete||selected||text!==output||hash.digest('hex')!==refs.evidence_sha256)throw new Error('recovery_source_evidence_mismatch')
}
