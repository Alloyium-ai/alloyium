// Linux CLI tests. Mock Docker at the executable boundary so no developer stack is touched.
import { expect, test } from 'bun:test'
import { createHash } from 'node:crypto'
import { chmodSync, mkdirSync, mkdtempSync, readFileSync, realpathSync, rmSync, statSync, symlinkSync, unlinkSync, writeFileSync } from 'node:fs'
import { tmpdir } from 'node:os'
import { join } from 'node:path'

const id = 'tunnel_' + 'a'.repeat(32)
const configure = ['configure', '--tunnel-id', id]
const root = join(import.meta.dir, '..')
const read = (file: string) => readFileSync(file, 'utf8')
const mode = (file: string) => statSync(file).mode & 0o777
function harness() {
  const dir = mkdtempSync(join(tmpdir(), 'companion cli-'))
  const config = join(dir, 'settings')
  const docker = join(dir, 'docker')
  const trace = join(dir, 'calls')
  writeFileSync(docker, `#!/usr/bin/env bash
set -eu
printf '%s\\n' "$*" >> "$TRACE"
case "$*" in
  *'ps -q '*|*'ps -a -q companion-'*) echo test-container ;;
  *'redis redis-cli SET '*) echo OK ;;
  *'--pull never companion-core') exit 17 ;;
  'inspect --format {{with .State.Health}}'*)
    echo 'probe 2026-01-01T00:00:01Z 2026-01-01T00:00:21Z -1'
    echo '{"event":"companion_core_probe","state":"running","updated_at":"2026-01-01T00:00:00.000Z"}'
    echo "$PRIVATE_DATA" ;;
  *'logs --tail 30 '*)
    echo '{"error":"companion_core_preflight_failed","cause":"tunnel_projection_unavailable"}'
    echo "$PRIVATE_DATA" ;;
  'inspect --format {{.Config.Image}}'*) echo alloyium-companion:1111111111111111111111111111111111111111 ;;
  'inspect '*) echo "$HEALTH" ;;
  'compose version'|'image inspect '*) ;;
  *)
    [[ "$COMPANION_SOURCE_SHA" =~ ^[0-9a-f]{40}$ ]]
    [[ -n "$ALLOYIUM_COMPANION_DIR" ]]
    ;;
esac
`, { mode: 0o700 })
  function run(args: string[], input = '', env: Record<string, string> = {}) {
    return Bun.spawnSync(['bash', 'bin/alloyium', 'companion', ...args], {
      cwd: root, stdin: Buffer.from(input),
      env: { PATH: dir + ':/usr/bin:/bin', ALLOYIUM_COMPANION_DIR: config, TRACE: trace,
        HOME: dir, HEALTH: 'healthy', ...env },
    })
  }
  return { config, current: join(config, 'current'), run, trace,
    close() { rmSync(dir, { force: true, recursive: true }) } }
}

test('configure keeps a single complete private generation, with no key in output', () => {
  const { config, current, run, close } = harness()
  try {
    const key = 'test-private-' + crypto.randomUUID()
    const result = run(configure, key + '\n')
    expect(result.exitCode).toBe(0)
    expect(result.stdout.toString() + result.stderr.toString()).not.toContain(key)
    const first = realpathSync(current)
    expect(mode(config)).toBe(0o700)
    expect(mode(first)).toBe(0o700)
    for (const file of ['runtime-access', 'peers', 'tunnel-id']) expect(mode(join(first, file))).toBe(0o600)
    expect(read(join(first, 'runtime-access'))).toBe(key + '\n')
    expect(read(join(first, 'peers'))).toBe('a2a-portal\n')
    expect(read(join(first, 'tunnel-id'))).toBe(id + '\n')
    for (const bad of ['', '\n', 'two words', 'one\ntwo', 'one\0two', 'x'.repeat(8193)])
      expect(run(configure, bad).exitCode).not.toBe(0)
    for (const args of [['configure', '--tunnel-id', 'bad'], [...configure, '--peer', '*'],
      [...configure, '--peer', 'abc', '--peer', 'abc'], [...configure, '--key', key]]) {
      const failed = run(args, key)
      expect(failed.exitCode).not.toBe(0)
      expect(failed.stderr.toString()).not.toContain(key)
    }
    expect(realpathSync(current)).toBe(first)
    expect(read(join(first, 'runtime-access'))).toBe(key + '\n')
    expect(run([...configure, '--peer', 'one', '--peer', 'two'], 'replacement').exitCode).toBe(0)
    expect(realpathSync(current)).not.toBe(first)
    expect(() => statSync(first)).toThrow()
    expect(read(join(current, 'peers'))).toBe('one\ntwo\n')
    expect(read(join(current, 'runtime-access'))).toBe('replacement\n')
  } finally { close() }
})

test('refuses settings in the checkout, public files and linked credentials', () => {
  const { current, run, close } = harness()
  try {
    expect(run(configure, 'value', { ALLOYIUM_COMPANION_DIR: join(root, 'data') }).exitCode).not.toBe(0)
    expect(run(configure, 'value').exitCode).toBe(0)
    const key = join(current, 'runtime-access')
    chmodSync(key, 0o644)
    expect(run(['start']).exitCode).not.toBe(0)
    unlinkSync(key)
    symlinkSync('tunnel-id', key)
    expect(run(['start']).exitCode).not.toBe(0)
  } finally { close() }
})

test('build, check the fleet and only replace Companion services', () => {
  const { run, trace, close } = harness()
  try {
    expect(run(['install']).exitCode).toBe(0)
    expect(read(trace)).toMatch(/build --build-arg COMPANION_SOURCE_SHA=[0-9a-f]{40} companion/)
    const key = 'fixture-private-' + crypto.randomUUID()
    expect(run(configure, key).exitCode).toBe(0)
    expect(run(['start'], '', { HEALTH: 'unhealthy' }).exitCode).not.toBe(0)
    expect(read(trace)).not.toMatch(/\b(stop|up|rm)\b/)
    for (const command of ['start', 'verify', 'restart', 'status', 'logs', 'stop'])
      expect(run([command]).exitCode).toBe(0)
    const calls = read(trace)
    expect(calls).not.toContain(key)
    expect(calls).not.toMatch(/\bdown\b|--volumes|--remove-orphans/)
    const stopped = calls.split('\n').filter(line => line.includes(' stop ')).map(line => line.split(' ').at(-1))
    const order = ['companion', 'companion-core', 'companion-authority', 'companion-init']
    expect(stopped).toEqual([...order, ...order, ...order])
    expect(calls).toContain('run --rm -T --no-deps --pull never companion-init --clear-access')
    expect(calls).toContain('exec -T companion bun portable/companion-check.ts')
    expect(calls).toContain('up -d --no-build --pull never --wait')
  } finally { close() }
})

test('messaging requires explicit peers and distinct reviews, then clears grants on rotation', () => {
  const { config, current, run, close } = harness()
  try {
    const dir = config + '-reviews'
    mkdirSync(dir, { mode: 0o700 })
    const options = [...configure, '--enable-messaging', dir]
    const explicit = [...options, '--peer', 'operator']
    expect(run(explicit, 'dummy').exitCode).not.toBe(0)
    const fingerprints: Record<string, string> = {}
    for (const name of ['code_review', 'security_review', 'qa']) {
      const content = crypto.randomUUID()
      writeFileSync(join(dir, name), content, { mode: 0o600 })
      fingerprints[name] = createHash('sha256').update(content).digest('hex').match(/../g)!.join(':')
    }
    expect(run(options, 'dummy').exitCode).not.toBe(0)
    expect(run(explicit, 'dummy').exitCode).toBe(0)
    expect(JSON.parse(read(join(current, 'reviews.json')))).toEqual(fingerprints)
    writeFileSync(join(dir, 'qa'), read(join(dir, 'code_review')))
    expect(run(explicit, 'dummy').exitCode).not.toBe(0)
    expect(run(configure, 'dummy').exitCode).toBe(0)
    expect(() => statSync(join(current, 'reviews.json'))).toThrow()
  } finally { close() }
})

test('smoke retains a failed health status and reports only probe metadata before teardown', () => {
  const { run, trace, close } = harness()
  try {
    const secret = 'fixture-only-' + crypto.randomUUID()
    const probe = run(['smoke'], '', { PRIVATE_DATA: secret })
    const output = probe.stdout.toString() + probe.stderr.toString()
    expect(probe.exitCode, output).toBe(17)
    expect(output).toContain('probe 2026-01-01T00:00:01Z 2026-01-01T00:00:21Z -1')
    expect(output).toContain('"state":"running"')
    expect(output).toContain('tunnel_projection_unavailable')
    expect(output).not.toContain(secret)
    expect(read(trace)).toContain(' down --timeout 8 -v --remove-orphans')
  } finally { close() }
})
