// Ticket 13448: the guard report. A finding names where a problem is, never what it is: no
// secret, match or line text has a field here, so no credential can reach a CI log.

/** One finding. Every field is a location or a guard-authored label. */
export type Finding = { check: string; rule?: string; commit?: string; file?: string; line?: number; fingerprint?: string; count?: number; detail?: string }

export type Report = { version: string; base: string; head: string; mergeBase: string | null; commits: number; findings: Finding[] }

/** Abbreviated commit id length in the text report: display format only. */
const SHORT = 12

/** One `FAIL <check> key=value ...` line. */
export function renderFinding(f: Finding): string {
  const parts = [`FAIL ${f.check}`]
  if (f.rule) parts.push(`rule=${f.rule}`)
  if (f.commit) parts.push(`commit=${f.commit.slice(0, SHORT)}`)
  if (f.file) parts.push(`file=${f.file}`)
  if (f.line !== undefined) parts.push(`line=${f.line}`)
  if (f.fingerprint) parts.push(`fingerprint=${f.fingerprint}`)
  if (f.count !== undefined) parts.push(`count=${f.count}`)
  if (f.detail) parts.push(`detail=${JSON.stringify(f.detail)}`)
  return parts.join(' ')
}

const verdict = (r: Report) => (r.findings.length === 0 ? 'PASS' : 'FAIL')

/** The text report: one line per finding, then `PASS|FAIL publish-guard version=… base=… head=… commits=N findings=N`. */
export function renderText(r: Report): string[] {
  const summary = `version=${r.version} base=${r.base.slice(0, SHORT)} head=${r.head.slice(0, SHORT)} commits=${r.commits} findings=${r.findings.length}`
  return [...r.findings.map(renderFinding), `${verdict(r)} publish-guard ${summary}`]
}

/** The machine report for the one-shot caller (`--json`). */
export function renderJson(r: Report): string {
  return JSON.stringify({ result: verdict(r), version: r.version, base: r.base, head: r.head, merge_base: r.mergeBase, commits: r.commits, findings: r.findings })
}
