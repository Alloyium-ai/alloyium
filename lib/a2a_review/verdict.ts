export type ReviewResult = {
  verdict: 'APPROVE' | 'REQUEST_CHANGES' | 'COMMENT'
  summary: string
  findings: { severity: 'CRITICAL' | 'HIGH' | 'MEDIUM' | 'LOW'; location: string; summary: string; blocking: boolean }[]
  gates_run: { command: string; exit_code: number; expect_fail?: boolean }[]
  gates_not_run: { command: string; reason: string }[]
  head_sha?: string
  downgraded_from?: 'APPROVE'
  downgrade_reasons?: string[]
}
const object = (v: unknown): v is Record<string, any> => !!v && typeof v === 'object' && !Array.isArray(v)
const text = (v: unknown): v is string => typeof v === 'string' && !!v.trim()

/** Parse only this run's single final block and fail closed on malformed schemas. */
export function parseVerdict(output: string, nonce: string, head: string): ReviewResult {
  if (!/^[0-9a-f]{32}$/.test(nonce) || !/^[0-9a-f]{40}$/.test(head)) throw new Error('invalid result context')
  if (Buffer.byteLength(output) > 4 * 1024 * 1024) throw new Error('review result too large')
  const lines = output.split('\n').map(l => l.trim())
  const begin = `BEGIN_ONESHOT_RESULT_${nonce}`, end = `END_ONESHOT_RESULT_${nonce}`
  const starts = lines.flatMap((l, i) => l === begin ? [i] : [])
  const ends = lines.flatMap((l, i) => l === end ? [i] : [])
  if (starts.length !== 1 || ends.length !== 1 || ends[0]! <= starts[0]! || lines.slice(ends[0]! + 1).some(Boolean)) {
    throw new Error('expected one final result block')
  }
  const b: unknown = JSON.parse(lines.slice(starts[0]! + 1, ends[0]).join('\n'))
  if (!object(b) || !['APPROVE', 'REQUEST_CHANGES', 'COMMENT'].includes(b.verdict) || !text(b.summary)
    || !Array.isArray(b.findings) || !Array.isArray(b.gates_run) || !Array.isArray(b.gates_not_run)) throw new Error('invalid review schema')
  for (const f of b.findings) {
    if (!object(f) || !['CRITICAL', 'HIGH', 'MEDIUM', 'LOW'].includes(f.severity) || !text(f.location) || !text(f.summary) || typeof f.blocking !== 'boolean') throw new Error('invalid finding')
  }
  for (const g of b.gates_run) {
    if (!object(g) || !text(g.command) || !Number.isInteger(g.exit_code) || g.exit_code < 0 || g.exit_code > 255
      || (g.expect_fail !== undefined && typeof g.expect_fail !== 'boolean')) throw new Error('invalid gate')
  }
  for (const g of b.gates_not_run) {
    if (!object(g) || !text(g.command) || !text(g.reason)) throw new Error('invalid missing gate')
  }
  if (b.head_sha !== undefined && !/^[0-9a-f]{40}$/.test(b.head_sha)) throw new Error('invalid reviewed head')
  if (b.head_sha !== undefined && b.head_sha !== head) throw new Error('reviewed head mismatch')
  // Select known fields: model output cannot forge requester-owned downgrade metadata.
  const result: ReviewResult = { verdict: b.verdict, summary: b.summary, findings: b.findings, gates_run: b.gates_run, gates_not_run: b.gates_not_run, ...(b.head_sha ? { head_sha: b.head_sha } : {}) }
  return downgradeApproval(result, head)
}

/** Mirror the one-shot gate evidence rules; missing head also prevents approval. */
export function downgradeApproval(result: ReviewResult, head: string): ReviewResult {
  if (result.head_sha && result.head_sha !== head) throw new Error('reviewed head mismatch')
  if (result.verdict !== 'APPROVE') return result
  const reasons: string[] = []
  if (result.head_sha !== head) reasons.push('missing reviewed head')
  // Only a BLOCKING finding forbids APPROVED. A finding marked blocking:false is valid
  // follow-up evidence (operator rule) and must not silently fail the review.
  if (result.findings.some(f => f.blocking)) reasons.push('approval requires zero blocking findings')
  if (result.gates_not_run.length) reasons.push('required gates not run')
  if (result.gates_run.some(g => g.expect_fail ? g.exit_code === 0 : g.exit_code !== 0)) reasons.push('failed gate or expected-failure proof')
  if (!result.gates_run.some(g => !g.expect_fail && g.exit_code === 0)) reasons.push('no passing gate')
  return reasons.length ? { ...result, verdict: 'COMMENT', downgraded_from: 'APPROVE', downgrade_reasons: reasons } : result
}
