import { expect, test } from 'bun:test'
import { readFileSync } from 'node:fs'

// Execute argument validation and the Taskboard steps. No credentials, Forgejo preflight or network.
const script = readFileSync(new URL('../scripts/bootstrap-new-project.sh', import.meta.url), 'utf8')
const options = script.slice(0, script.indexOf('ADMIN_TOKEN="'))
const taskboard = script.slice(script.indexOf('GIT_URL="$FORGEJO_URL/'))
const revision = 'a'.repeat(32)
const continuation = 'limit=100&offset=100&revision=' + revision
const projects = Array.from({ length: 103 }, (_, i) => ({ id: i + 1, name: i === 102 ? 'demo' : 'P' + i }))
const epics = Array.from({ length: 103 }, (_, i) => ({ id: i + 1, project_id: 103, title: i === 102 ? 'M0' : 'E' + i }))

function bootstrap(mode: 'existing' | 'create' | 'legacy' | 'changed' | 'ambiguous' | 'partial' | 'unknownParent', title = 'M0') {
  const page = (field: 'projects' | 'epics', offset: number) => {
    const rows = field === 'projects' ? projects : epics
    if (mode === 'legacy') return JSON.stringify([rows[102]])
    if (mode === 'unknownParent' && field === 'epics') return JSON.stringify([{ id: 103, title: 'M0' }])
    if (mode === 'partial') return JSON.stringify({ [field]: [], has_more: true })
    const list = rows.slice(offset, offset + 100)
    if (mode === 'ambiguous' && !offset && field === 'epics') list[0] = { ...epics[102], id: 1 }
    return JSON.stringify({ inventory_version: 1, total: 103, offset, limit: 100, has_more: !offset, [field]: list,
      revision: mode === 'changed' && offset ? 'b'.repeat(32) : revision })
  }
  const harness = `
    set -euo pipefail
    FORGEJO_URL=https://forge.invalid
    TASKBOARD_BASE=https://board.invalid
    project_exists=${Number(mode !== 'create')} epic_exists=${Number(mode !== 'create')}
    say() { echo "$*"; }
    step() { :; }
    die() { echo "$*" >&2; exit 1; }
    taskboard_request() {
      HTTP_CODE=200
      case "$1" in
        -X)
          echo "write $2 $3"
          case "$3" in
            */projects) project_exists=1 ;;
            */epics) epic_exists=1 ;;
            *) exit 1 ;;
          esac ;;
        */api/projects)
          if ((project_exists)); then HTTP_BODY='${page('projects', 0)}'; else HTTP_BODY='[]'; fi ;;
        */api/projects"?${continuation}") HTTP_BODY='${page('projects', 100)}' ;;
        */api/epics"?project_id=103")
          if ((epic_exists)); then HTTP_BODY='${page('epics', 0)}'; else HTTP_BODY='[]'; fi ;;
        */api/epics"?project_id=103&${continuation}") HTTP_BODY='${page('epics', 100)}' ;;
        */api/projects/103)
          HTTP_BODY='{"id":103,"name":"demo","description":"test","git_branch":"main","git_url":"https://forge.invalid/test/demo.git"}' ;;
        */api/epics/103)
          HTTP_BODY="$(python3 -c 'import json, sys; print(json.dumps(dict(id=103, project_id=103,
              title="M0", priority="High", status="Open", description=sys.argv[1])))' "$EPIC_BODY")" ;;
        *) die "Unexpected request $1" ;;
      esac
    }
  `
  const result = Bun.spawnSync(['bash', '-c', options + harness + taskboard, 'bootstrap', '--org', 'test',
    '--name', 'demo', '--description', 'test', '--epic-title', title],
    { env: { PATH: process.env.PATH, HOME: '/nonexistent' } })
  return { code: result.exitCode, output: result.stdout.toString(), error: result.stderr.toString() }
}

test('bootstrap reuses existing projects and M0 epics beyond page one or on legacy boards', () => {
  for (const mode of ['existing', 'legacy'] as const) {
    const result = bootstrap(mode)
    expect(result.error).toBe('')
    expect(result.code).toBe(0)
    expect(result.output).toContain('epic id: 103 (project 103)')
    expect(result.output).not.toContain('write POST')
  }
})

test('bootstrap canonicalizes padded epic titles and rejects invalid ones before creating anything', () => {
  const padded = bootstrap('existing', '  M0\t')
  expect(padded.code).toBe(0)
  expect(padded.output).toContain('epic id: 103 (project 103)')
  expect(padded.output).not.toContain('write POST')
  for (const title of ['', '  \t', '🚀'.repeat(257)]) {
    const result = bootstrap('create', title)
    expect(result.code).toBe(1)
    expect(result.error).toContain('--epic-title')
    expect(result.output).not.toContain('write POST')
  }
})

test('bootstrap verifies both new records on later pages after creation', () => {
  const result = bootstrap('create')
  expect(result.code).toBe(0)
  expect(result.output.match(/^write POST .+$/gm)).toEqual([
    'write POST https://board.invalid/api/projects', 'write POST https://board.invalid/api/epics',
  ])
  expect(result.output).toContain('epic id: 103 (project 103)')
})

test('bootstrap refuses partial, changed or ambiguous lists before writing', () => {
  for (const mode of ['partial', 'changed', 'ambiguous', 'unknownParent'] as const) {
    const result = bootstrap(mode)
    expect(result.code).toBe(1)
    expect(result.error).toContain('incomplete or ambiguous')
    expect(result.output).not.toContain('write POST')
  }
})
