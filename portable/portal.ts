/** Use the same private inbox handler and message source as the fleet portal.
 * The API listens only inside this container. Its operator and service tokens
 * are separate and never put on the command line or in the exported source.
 */
import { randomBytes } from 'node:crypto'
import { mkdirSync, readFileSync, writeFileSync, lstatSync, existsSync } from 'node:fs'
import { PortalInboxStore, createPortalInboxHandler } from '../src/portal/portal_inbox_api.ts'
import { migrateA2AInboxDb } from '../src/transport/a2a_inbox_store.ts'
import { Database } from 'bun:sqlite'

const dir = '/var/lib/alloyium/portal/access'
mkdirSync(dir, {recursive:true, mode:0o700})
const check = (path:string, folder=false) => {
  const s = lstatSync(path)
  if ((folder ? !s.isDirectory() : !s.isFile()) || (s.mode & 0o077) || s.uid !== process.getuid?.())
    throw Error('Invalid inbox access file')
}
check(dir, true)
function credential(name:string) {
  const p = dir+'/'+name
  if (!existsSync(p)) writeFileSync(p, randomBytes(32).toString('hex')+'\n',{flag:'wx',mode:0o400})
  check(p)
  const value = readFileSync(p,'utf8').trim()
  if (!/^[0-9a-f]{64}$/.test(value)) throw Error('Invalid inbox credential')
  return value
}
const token = credential('api')
if (credential('operator') === token) throw Error('Operator and service credentials must be distinct')
const db = process.env.A2A_INBOX_DB!
const conn = new Database(db, {create:true})
migrateA2AInboxDb(conn)
conn.close()
const store = new PortalInboxStore(db, db+'.read-state', process.env.A2A_PORTAL_INBOX_AGENT ?? 'a2a-portal')
Bun.serve({hostname:'127.0.0.1',port:8913,fetch:createPortalInboxHandler(store, token)})
await import('../a2a_portal.ts')
