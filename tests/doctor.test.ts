import { test, expect } from 'bun:test'
import { join, resolve } from 'node:path'
import { mkdtempSync, mkdirSync, symlinkSync, writeFileSync, chmodSync, rmSync } from 'node:fs'
import { tmpdir } from 'node:os'
import { diagnose, type Options } from '../src/doctor/checks.ts'
import { parseOptions, render } from '../src/doctor/cli.ts'
import type { Docker } from '../src/doctor/docker.ts'

import { harnessPlan } from '../src/harness/plan.ts'
import { sha } from '../src/harness/registry.ts'

const root = resolve(import.meta.dir, '..')
const canary = 'synthetic-secret-X9'
const options = (group: Options['group'], strict = false): Options => ({ target: 'core', group, strict })
const noDocker: Docker = () => {
  throw new Error('unexpected docker call')
}
const core =
  'core-setup setup identity forge-init project migrate db idp-db authentik worker forgejo alloyium nats redis a2a-core a2a-portal brain vault forge-events sdlc-review queue'.split(
    ' ',
  )
const setup = new Set([...core.slice(0, 6), 'companion-init'])

function service(name: string) {
  return {
    root,
    project: 'alloyium-workspace',
    service: name,
    oneoff: 'False',
    state: setup.has(name) ? 'exited' : 'running',
    exit: 0,
    health: setup.has(name) ? '' : 'healthy',
    queue: name === 'a2a-portal' ? 'local' : '',
  }
}
function fake(rows = core.map(service)): Docker {
  return (args) => {
    expect(args.slice(0, 2)).toEqual(['--host', 'unix:///var/run/docker.sock'])
    switch (args[2]) {
      case 'version':
      case 'compose':
      case 'buildx':
        return 'v1'
      case 'ps':
        return rows.map((_, i) => i.toString(16).padStart(64, '0')).join('\n')
      case 'inspect':
        return rows.map((x) => JSON.stringify(x)).join('\n')
      default:
        throw Error('write or unexpected command')
    }
  }
}
function cli(...args: string[]) {
  const p = Bun.spawnSync(['bash', 'bin/alloyium', ...args], {
    cwd: root,
    env: { PATH: process.env.PATH, HOME: '/nonexistent', DOCKER_CONTEXT: canary, ALLOYIUM_TEST_SECRET: canary },
    stdin: 'ignore',
    stdout: 'pipe',
    stderr: 'pipe',
  })
  const stdout = p.stdout.toString()
  expect(stdout + p.stderr.toString()).not.toContain(canary)
  expect(p.stderr.toString()).toBe('')
  const data = JSON.parse(stdout)
  expect(data.exit_code).toBe(p.exitCode)
  return data
}
test('source checks work offline for both layouts, JSON and errors stay sanitized', () => {
  expect(cli('doctor', 'source', '--strict', '--json').exit_code).toBe(0)
  expect(cli('doctor', '--target', 'full-codex', 'source', '--json').exit_code).toBe(0)
  expect(cli('doctor', canary, '--json').exit_code).toBe(2)
  expect(cli('companion', 'doctor', '--json').group).toBe('companion')
  expect(cli('doctor', 'host', '--json').exit_code).toBe(1)
  for (const args of [['fabric', 'host'], ['--target', 'full-codex', 'companion'], ['--json', '--json'], ['--target']]) {
    expect(parseOptions(args)).toBeNull()
  }
})
test('only explicit opt-in blocks are selectable and delivery remains unverified', () => {
  const env = { ALLOYIUM_LEARNING_PROFILE: 'portable-v1' }
  expect(diagnose(options('learning'), root, env, noDocker).exit_code).toBe(0)
  expect(diagnose(options('learning', true), root, env, noDocker).exit_code).toBe(1)
  for (const name of ['codex-self-learning-c3', canary]) {
    const report = diagnose(options('learning'), root, { ALLOYIUM_LEARNING_PROFILE: name }, noDocker)
    expect(report.exit_code).toBe(1)
    expect(render(report) + JSON.stringify(report)).not.toContain(canary)
  }
  expect(diagnose(options('learning', true), root, { ALLOYIUM_LEARNING_PROFILE: 'off' }, noDocker).exit_code).toBe(0)
})
test('Codex resolves a real role, Claude distinguishes an empty opt-out from a missing file', () => {
  const report = diagnose(
    options('prompts'),
    root,
    { CODEX_AGENT_ROLE: 'developer', CLAUDE_APPEND_SYSTEM_PROMPT_FILE: '' },
    noDocker,
  )
  expect(report.checks.map((r) => r.status)).toEqual(['skip', 'pass', 'unverified'])
  const alternate = diagnose(options('prompts'), root, {
    CODEX_AGENT_ROLE: 'developer', CODEX_AGENT_PROFILE_REQUIRED: '1', CHANNELS: '/' + canary,
  }, noDocker)
  expect(alternate.checks.find(c => c.id === 'prompts.codex')?.status).toBe('fail')
  expect(render(alternate)).not.toContain(canary)
  const errors = diagnose(
    options('prompts'),
    root,
    { CODEX_AGENT_ROLE: canary, CLAUDE_APPEND_SYSTEM_PROMPT_FILE: '/' + canary },
    noDocker,
  )
  expect(errors.checks.map((r) => r.status)).toEqual(['fail', 'fail', 'unverified'])
  expect(render(errors)).not.toContain(canary)
})
test('completed setup and healthy services suffice locally while optional capabilities stay distinct', () => {
  const ok = diagnose(options('all'), root, { HOME: '/nonexistent' }, fake())
  expect(ok.exit_code).toBe(0)
  expect(ok.checks.filter((c) => c.code === 'setup_complete')).toHaveLength(6)
  expect(ok.checks.find((c) => c.id === 'queue.runtime')?.status).toBe('skip')
  const rows = core.map(service)
  rows[0].exit = 1
  rows.find((x) => x.service === 'nats')!.health = 'unhealthy'
  const failed = diagnose(options('all'), root, { HOME: '/nonexistent' }, fake(rows))
  expect(failed.checks.filter((c) => c.status === 'fail').map((c) => c.id)).toEqual(['services.core-setup', 'fabric.nats'])
  expect(diagnose(options('budgets'), root, {}, noDocker).exit_code).toBe(1)
  expect(diagnose(options('history'), root, {}, noDocker).exit_code).toBe(1)
})
test('Redis, Authentik worker and Taskboard dispatcher cannot satisfy a one-shot requirement', () => {
  const rows = [...core, 'a2a-taskboard-dispatcher'].map(service)
  const report = diagnose(options('queue'), root, {}, fake(rows))
  expect(report.exit_code).toBe(1)
  expect(report.checks.find((c) => c.id === 'queue.storage')?.status).toBe('pass')
  expect(report.checks.find((c) => c.id === 'queue.runtime')?.code).toBe('runtime_absent')
  rows.find((x) => x.service === 'a2a-portal')!.queue = ''
  const custom = diagnose(options('queue'), root, {}, fake(rows))
  expect(custom.checks.find((c) => c.id === 'queue.runtime')?.status).toBe('unverified')
})
test('reject remote Docker endpoints before probing and wrong checkout or malformed evidence without leaks', () => {
  const remote = diagnose(options('host'), root, { DOCKER_HOST: 'tcp://' + canary }, noDocker)
  expect(remote.exit_code).toBe(1)
  for (const docker of [fake([{ ...service('nats'), root: canary }]), () => canary, () => null]) {
    const report = diagnose(options('fabric'), root, {}, docker)
    expect(report.exit_code).toBe(1)
    expect(render(report) + JSON.stringify(report)).not.toContain(canary)
  }
})
test('Companion input metadata, client health and hosted discovery remain separate', () => {
  const dir = mkdtempSync(join(tmpdir(), 'doctor-'))
  try {
    const gen = 'inputs.0123456789'
    mkdirSync(join(dir, gen), { mode: 0o700 })
    symlinkSync(gen, join(dir, 'current'))
    for (const [file, value] of [
      ['runtime-access', canary],
      ['tunnel-id', 'tunnel_' + 'a'.repeat(32)],
      ['peers', 'a2a-portal'],
    ]) {
      writeFileSync(join(dir, gen, file), value + '\n', { mode: 0o600 })
    }
    const env = { ALLOYIUM_COMPANION_DIR: dir }
    const docker = fake(['companion-init', 'companion-authority', 'companion-core', 'companion'].map(service))
    const report = diagnose(options('companion'), root, env, docker)
    expect(report.exit_code).toBe(0)
    expect(report.checks.find((c) => c.id === 'companion.workspace')?.status).toBe('unverified')
    expect(diagnose(options('companion', true), root, env, docker).exit_code).toBe(1)
    expect(render(report) + JSON.stringify(report)).not.toContain(canary)
    symlinkSync('missing', join(dir, gen, 'reviews.json'))
    expect(diagnose(options('companion'), root, env, docker).exit_code).toBe(1)
    rmSync(join(dir, gen, 'reviews.json'))
    chmodSync(join(dir, gen, 'runtime-access'), 0o644)
    expect(diagnose(options('companion'), root, env, docker).exit_code).toBe(1)
  } finally {
    rmSync(dir, { recursive: true, force: true })
  }
})
test('portable receipts identify drift without running launch.sh or confirming delivery', () => {
  const dir = mkdtempSync(join(tmpdir(), 'doctor-launch-'))
  try {
    const profile = 'portable-v1'
    const { plan, text } = harnessPlan('claude', profile, 'shim', root)
    const script = 'exit 42\n'
    const env = { ALLOYIUM_LEARNING_PROFILE: profile, ALLOYIUM_DOCTOR_LAUNCH_DIR: dir }
    const check = () => diagnose(options('learning'), root, env, noDocker)
    writeFileSync(join(dir, 'launch.sh'), script)
    writeFileSync(join(dir, '.mcp.json'), '{}')
    const file = join(dir, 'learning-' + plan.block_digest.slice(7) + '.md')
    writeFileSync(file, text)
    writeFileSync(
      join(dir, 'learning-receipt.json'),
      JSON.stringify({
        schema: 'alloyium.launch-receipt.v1',
        scope: 'launch-plan',
        mode: 'shim',
        provider: 'claude',
        profile,
        delivery: 'attached',
        provider_confirmed: false,
        dry_run: true,
        script_digest: sha(script),
        mcp_digest: sha('{}'),
        block_digest: plan.block_digest,
        harness_digest: plan.harness_digest,
      }),
    )
    expect(check().checks.find((r) => r.id === 'learning.receipt')?.code).toBe('plan_digests_match')
    expect(check().checks.find((r) => r.id === 'learning.applied')?.status).toBe('unverified')
    writeFileSync(file, canary)
    expect(check().exit_code).toBe(1)
    expect(render(check()) + JSON.stringify(check())).not.toContain(canary)
  } finally {
    rmSync(dir, { recursive: true, force: true })
  }
})

test('local CLI adapter restricts arguments, strips inherited secrets and ignores Docker stderr', () => {
  const dir = mkdtempSync(join(tmpdir(), 'doctor-bin-'))
  try {
    const docker = join(dir, 'docker')
    writeFileSync(
      docker,
      `#!/bin/sh
echo ${canary} >&2
[ -z "$ALLOYIUM_TEST_SECRET" ] || exit 1
[ "$1" = --host ] && [ "$2" = unix:///var/run/docker.sock ] || exit 1
case "$3" in
  version|compose|buildx) echo v1 ;;
  *) exit 1 ;;
esac
`,
      { mode: 0o700 },
    )
    const p = Bun.spawnSync(['bash', 'bin/alloyium', 'doctor', 'host', '--json'], {
      cwd: root,
      env: { PATH: dir + ':' + process.env.PATH, HOME: dir, ALLOYIUM_TEST_SECRET: canary },
      stdout: 'pipe',
      stderr: 'pipe',
      stdin: 'ignore',
    })
    expect(p.exitCode).toBe(0)
    expect(p.stderr.toString()).toBe('')
    expect(p.stdout.toString()).not.toContain(canary)
    expect(JSON.parse(p.stdout.toString()).checks).toHaveLength(3)
  } finally {
    rmSync(dir, { recursive: true, force: true })
  }
})
