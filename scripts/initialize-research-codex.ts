import { mkdirSync, chownSync, chmodSync, lstatSync } from 'node:fs'
const [uidRaw, gidRaw] = process.argv.slice(2)
const uid = Number(uidRaw), gid = Number(gidRaw)
if (!Number.isInteger(uid) || !Number.isInteger(gid) || uid < 1 || uid > 65535 || gid < 1 || gid > 65535) throw new Error('research_state_owner_invalid')
const roots = ['/runtime', '/core', '/socket', '/requests', '/receipts']
const prepared: string[] = []
function directory(path: string) {
  mkdirSync(path, { recursive: true, mode: 0o700 })
  const stat = lstatSync(path)
  if (!stat.isDirectory() || stat.isSymbolicLink()) throw new Error('research_state_directory_unsafe')
}
try {
  // Reclaim each mounted root before traversal. CHOWN permits this without a filesystem permission bypass.
  for (const path of roots) {
    directory(path); chownSync(path, 0, 0); chmodSync(path, 0o700); prepared.push(path)
  }
  for (const path of ['/runtime/codex', '/runtime/workspace']) {
    directory(path); chmodSync(path, 0o700); chownSync(path, uid, gid)
  }
} finally {
  // Transfer the roots only after all child work. This also restores ownership after a rejected child.
  for (const path of prepared.reverse()) { chmodSync(path, 0o700); chownSync(path, uid, gid) }
}
