import { readFileSync } from 'node:fs'
import contract from '../config/pm-access-parity.dev.json'
import { parseSecurityReviewPolicy } from '../src/codex/codex_security_review.ts'

/** Prepare a reviewed policy document; installation stays with the runtime owner. */
export function materializePmReviewPolicy(value: unknown): Record<string, unknown> {
  const existing = parseSecurityReviewPolicy(value)
  const result = { ...(value as Record<string, unknown>), requesters: [...new Set([...existing.requesters, ...contract.agent_ids])] }
  parseSecurityReviewPolicy(result)
  return result
}

if (import.meta.main) {
  if (process.argv.length !== 3) throw new Error('review_policy_file_required')
  console.log(JSON.stringify(materializePmReviewPolicy(JSON.parse(readFileSync(process.argv[2]!, 'utf8'))), null, 2))
}
