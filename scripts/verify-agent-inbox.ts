// Read-only check (ticket 13331): would a core accept each identity's per-agent inbox?
// Usage: bun scripts/verify-agent-inbox.ts <source> <root> (--all | <id>...)
import { errorFields, listRecipients, physicalPath, requireSourceFile, verifyAgentInbox } from '../src/transport/agent_inbox_cutover.ts'
try {
  const [source, root, ...rest] = process.argv.slice(2)
  const all = rest.length === 1 && rest[0] === '--all'
  if (!source || !root || !rest.length || (!all && rest.some(id => id.startsWith('--')))) throw new Error('inbox_migration_usage')
  requireSourceFile(source)
  const physical = physicalPath(root)
  const checks = (all ? listRecipients(source) : rest).map(id => verifyAgentInbox(source, physical, id))
  const notReady = checks.filter(check => !check.ready).length
  for (const check of checks) console.log(JSON.stringify(check))
  console.log(JSON.stringify({ summary: true, ok: notReady === 0, root: physical, ids: checks.length, ready: checks.length - notReady, not_ready: notReady }))
  process.exitCode = notReady ? 1 : 0
} catch (error) {
  console.log(JSON.stringify({ ok: false, summary: true, ...errorFields(error) }))
  process.exitCode = 2
}
