import { repoRoot } from '../harness/registry.ts'
import { actions, diagnose, groups, type Options } from './checks.ts'

const usage = [
  'Usage: bin/alloyium doctor [group] [--target core|full-codex] [--json] [--strict]',
  'Groups: ' + groups.join(', '),
  'Use source for offline checks, or omit the group for a local install report.',
  'Exit 0 for satisfied requirements, 1 for failed checks, 2 for usage or runner errors.',
  'See docs/doctor.md for coverage and limitations.',
].join('\n')

export function parseOptions(args: string[]): Options | null {
  let group: Options['group'] = 'all'
  let target: Options['target'] = 'core'
  const seen = new Set<string>()
  for (let i = 0; i < args.length; i++) {
    const arg = args[i]
    if (seen.has(arg)) return null
    seen.add(arg)
    if (arg === '--json' || arg === '--strict') continue
    if (arg === '--target') {
      const value = args[++i]
      if (value !== 'core' && value !== 'full-codex') return null
      target = value
      continue
    }
    const found = groups.find((g) => g === arg)
    if (!found || group !== 'all') return null
    group = found
  }
  if (target !== 'core' && (group === 'companion' || group === 'review')) return null
  return { group, target, strict: seen.has('--strict') }
}

export function render(report: ReturnType<typeof diagnose>) {
  const lines = [`Alloyium Doctor · ${report.target} · ${report.group}`]
  for (const row of report.checks) {
    lines.push(`${row.status.toUpperCase().padEnd(10)} ${row.id}  ${row.code.replaceAll('_', ' ')} [${row.scope}]`)
    if (row.next) lines.push('           ' + actions[row.next])
  }
  return lines.join('\n')
}

function main(args: string[]) {
  if (args.length === 1 && ['-h', '--help', 'help'].includes(args[0])) {
    console.log(usage)
    return 0
  }
  const json = args.includes('--json')
  const options = parseOptions(args)
  if (options) {
    try {
      const report = diagnose(options, repoRoot, process.env)
      console.log(json ? JSON.stringify(report) : render(report))
      return report.exit_code
    } catch {
      /* Do not echo paths, settings or child errors. */
    }
  }
  const error_code = options ? 'runner_error' : 'invalid_arguments'
  if (json)
    console.log(
      JSON.stringify({
        schema: 'alloyium.doctor.v1',
        target: options?.target ?? null,
        group: options?.group ?? null,
        strict: options?.strict ?? null,
        observed_at: new Date().toISOString(),
        checks: [],
        exit_code: 2,
        error_code,
      }),
    )
  else console.error(options ? 'Doctor could not complete the report.' : usage)
  return 2
}
if (import.meta.main) process.exitCode = main(process.argv.slice(2))
