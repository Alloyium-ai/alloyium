import { afterEach, describe, expect, test } from 'bun:test'
import { chmodSync, existsSync, mkdirSync, mkdtempSync, readFileSync, rmSync, writeFileSync } from 'node:fs'
import { tmpdir } from 'node:os'
import { dirname, join } from 'node:path'

const repoRoot = join(import.meta.dir, '..')
const script = join(repoRoot, 'scripts', 'run-codex-a2a-agent.sh')
const cleanup: string[] = []

function write(path: string, value: string, mode = 0o600) {
  mkdirSync(dirname(path), { recursive: true })
  writeFileSync(path, value, { mode })
  chmodSync(path, mode)
}

type Fixture = {
  root: string
  channels: string
  identityDir: string
  remotePub: string
  mintLog: string
  runnerLog: string
  env: Record<string, string | undefined>
}

function createFixture(): Fixture {
  const root = mkdtempSync(join(tmpdir(), 'alloyium-codex-agent-runner-'))
  cleanup.push(root)
  const channels = join(root, 'channels')
  const identityDir = join(root, 'seeds')
  const fakeBin = join(root, 'bin')
  const remotePub = join(root, 'remote-pub')
  const mintLog = join(root, 'mint.log')
  const runnerLog = join(root, 'runner.log')
  const mint = join(root, 'fake-mint.sh')
  const runner = join(root, 'fake-runner.sh')

  mkdirSync(join(channels, 'scripts'), { recursive: true })
  mkdirSync(identityDir, { recursive: true, mode: 0o700 })
  write(join(channels, 'deployment_contract.ts'), '// fixture\n', 0o644)
  write(join(fakeBin, 'bun'), `#!/usr/bin/env bash
if [[ "\${1:-}" == '-e' ]]; then
  exec "$REAL_BUN" "$@"
fi
if [[ "\${2:-}" == 'verify' ]]; then
  exit 0
fi
printf '%s\\n' \\
  'export REDIS_URL=redis://fixture:6379' \\
  'export A2A_PUBKEY_KEY_PREFIX=alloyium:a2a:pubkey:' \\
  'export ALLOYIUM_BUS_ID=fixture-bus' \\
  'export ALLOYIUM_HOST_ID=fixture-host'
`, 0o755)
  write(join(fakeBin, 'redis-cli'), `#!/usr/bin/env bash
if [[ -f "$REMOTE_PUB_FILE" ]]; then
  tr -d '\\r\\n' < "$REMOTE_PUB_FILE"
  printf '\\n'
fi
`, 0o755)
  write(mint, `#!/usr/bin/env bash
set -euo pipefail
id="$1"
shift
dir=''
role='developer'
while (($#)); do
  case "$1" in
    --dir) dir="$2"; shift 2 ;;
    --role) role="$2"; shift 2 ;;
    *) shift ;;
  esac
done
mkdir -p "$dir"
chmod 700 "$dir"
printf 'fixture-seed-%s\\n' "$id" > "$dir/$id.seed"
chmod 600 "$dir/$id.seed"
printf 'fixture-pub-%s\\n' "$id" > "$dir/$id.pub"
chmod 644 "$dir/$id.pub"
printf 'A2A_AGENT_ID=%s\\nA2A_SIGNING_KEY=%s/%s.seed\\nCODEX_AGENT_ROLE=%s\\n' \\
  "$id" "$dir" "$id" "$role" > "$dir/$id.a2a.env"
chmod 600 "$dir/$id.a2a.env"
printf 'fixture-pub-%s\\n' "$id" > "$REMOTE_PUB_FILE"
printf '%s\\t%s\\t%s\\n' "$id" "$role" "$dir" > "$MINT_LOG"
`, 0o755)
  write(runner, `#!/usr/bin/env bash
set -euo pipefail
printf 'id=%s\\nkey=%s\\nargs=' "$A2A_AGENT_ID" "$A2A_SIGNING_KEY"
printf '<%s>' "$@"
printf '\\n'
printf '%s\\n' "$A2A_AGENT_ID" > "$RUNNER_LOG"
`, 0o755)

  return {
    root,
    channels,
    identityDir,
    remotePub,
    mintLog,
    runnerLog,
    env: {
      ...process.env,
      PATH: `${fakeBin}:${process.env.PATH ?? ''}`,
      HOME: root,
      CHANNELS: channels,
      A2A_IDENTITY_DIR: identityDir,
      A2A_MINT_SCRIPT: mint,
      CODEX_A2A_RUNNER: runner,
      A2A_AGENT_BOOTSTRAP_PROMPT_FILE: join(repoRoot, 'templates', 'codex-a2a-peer-bootstrap.md'),
      A2A_AGENT_BOOTSTRAP_ENABLED: undefined,
      REMOTE_PUB_FILE: remotePub,
      MINT_LOG: mintLog,
      RUNNER_LOG: runnerLog,
      REAL_BUN: process.execPath,
      A2A_PROFILE: undefined,
      ALLOYIUM_DEPLOYMENT_ID: undefined,
      A2A_AGENT_ID: undefined,
      A2A_SIGNING_KEY: undefined,
      CODEX_AGENT_ROLE: undefined,
    },
  }
}

function installLocalIdentity(fixture: Fixture, id: string, pub: string, opts: { env?: boolean; seed?: boolean } = {}) {
  const includeSeed = opts.seed !== false
  if (includeSeed) write(join(fixture.identityDir, `${id}.seed`), `fixture-seed-${id}\n`, 0o600)
  write(join(fixture.identityDir, `${id}.pub`), `${pub}\n`, 0o644)
  if (opts.env !== false) {
    write(join(fixture.identityDir, `${id}.a2a.env`), [
      `A2A_AGENT_ID=${id}`,
      `A2A_SIGNING_KEY=${join(fixture.identityDir, `${id}.seed`)}`,
      'CODEX_AGENT_ROLE=developer',
      '',
    ].join('\n'), 0o600)
  }
}

async function run(fixture: Fixture, args: string[]) {
  const proc = Bun.spawn([script, ...args], {
    cwd: repoRoot,
    env: fixture.env,
    stdout: 'pipe',
    stderr: 'pipe',
  })
  const [exitCode, stdout, stderr] = await Promise.all([
    proc.exited,
    new Response(proc.stdout).text(),
    new Response(proc.stderr).text(),
  ])
  return { exitCode, stdout, stderr }
}

afterEach(() => {
  while (cleanup.length) rmSync(cleanup.pop()!, { recursive: true, force: true })
})

describe('run-codex-a2a-agent', () => {
  test('mints an unclaimed id once and launches a first-class peer', async () => {
    const fixture = createFixture()
    const id = 'codex-new-1'
    const result = await run(fixture, [id, '--role', 'developer', '--', 'exec', 'hello'])

    expect(result.exitCode).toBe(0)
    expect(result.stdout).toContain(`==> new identity for ${id}`)
    expect(result.stdout).toContain(`id=${id}`)
    expect(result.stdout).toContain(`key=${join(fixture.identityDir, `${id}.seed`)}`)
    expect(result.stdout).toContain('args=<--peer><-c><developer_instructions=')
    expect(result.stdout).toContain(`first-class Alloyium A2A identity \`${id}\``)
    expect(result.stdout).toContain('<exec><hello>')
    expect(result.stdout).not.toContain('Start the A2A inbox service now')
    expect(readFileSync(fixture.mintLog, 'utf8')).toContain(`${id}\tdeveloper\t${fixture.identityDir}`)
    expect(readFileSync(fixture.remotePub, 'utf8').trim()).toBe(`fixture-pub-${id}`)
  })

  test('reuses a complete identity whose registered public key matches', async () => {
    const fixture = createFixture()
    const id = 'codex-existing-1'
    installLocalIdentity(fixture, id, `fixture-pub-${id}`)
    write(fixture.remotePub, `fixture-pub-${id}\n`, 0o600)

    const result = await run(fixture, [id, '--print'])

    expect(result.exitCode).toBe(0)
    expect(result.stdout).toContain(`==> reusing identity ${id}`)
    expect(result.stdout).toContain('args=<--peer><--print>')
    expect(existsSync(fixture.mintLog)).toBe(false)
  })

  test('starts a fresh peer with persistent A2A instructions and an inbox-loop prompt', async () => {
    const fixture = createFixture()
    const id = 'codex-listener-1'
    installLocalIdentity(fixture, id, `fixture-pub-${id}`)
    write(fixture.remotePub, `fixture-pub-${id}\n`, 0o600)

    const result = await run(fixture, [id, '--prompt', 'Also report whether codex-gw is online.'])

    expect(result.exitCode).toBe(0)
    expect(result.stdout).toContain('bootstrap=enabled')
    expect(result.stdout).toContain('a2a-inbox-messages')
    expect(result.stdout).toContain('action=\\"wait\\"')
    expect(result.stdout).toContain('action=\\"ack\\"')
    expect(result.stdout).toContain('type=\\"reply\\"')
    expect(result.stdout).toContain('Start the A2A inbox service now')
    expect(result.stdout).toContain('Also report whether codex-gw is online.')
  })

  test('allows the automatic A2A bootstrap to be disabled', async () => {
    const fixture = createFixture()
    const id = 'codex-no-bootstrap-1'
    installLocalIdentity(fixture, id, `fixture-pub-${id}`)
    write(fixture.remotePub, `fixture-pub-${id}\n`, 0o600)

    const result = await run(fixture, [id, '--no-a2a-bootstrap', '--prompt', 'Work interactively.'])

    expect(result.exitCode).toBe(0)
    expect(result.stdout).toContain('bootstrap=disabled')
    expect(result.stdout).toContain('args=<--peer><Work interactively.>')
    expect(result.stdout).not.toContain('developer_instructions=')
  })

  test('repairs missing registration with the existing keypair before launch', async () => {
    const fixture = createFixture()
    const id = 'codex-repair-1'
    installLocalIdentity(fixture, id, `fixture-pub-${id}`)

    const result = await run(fixture, [id, '--tool-only', '--', 'resume', '--last'])

    expect(result.exitCode).toBe(0)
    expect(result.stdout).toContain('repairing registration/metadata with the existing keypair')
    expect(result.stdout).toContain('args=<--tool-only><resume><--last>')
    expect(readFileSync(fixture.mintLog, 'utf8')).toContain(`${id}\tdeveloper`)
  })

  test('refuses a remotely claimed id when no local private identity exists', async () => {
    const fixture = createFixture()
    const id = 'codex-claimed-1'
    write(fixture.remotePub, 'someone-elses-pub\n', 0o600)

    const result = await run(fixture, [id])

    expect(result.exitCode).toBe(2)
    expect(result.stderr).toContain('already registered but its private identity is not present locally')
    expect(existsSync(fixture.mintLog)).toBe(false)
    expect(existsSync(fixture.runnerLog)).toBe(false)
  })

  test('refuses mismatched or partial local identity state without rotating', async () => {
    const mismatch = createFixture()
    installLocalIdentity(mismatch, 'codex-mismatch-1', 'local-pub')
    write(mismatch.remotePub, 'remote-pub\n', 0o600)
    const mismatched = await run(mismatch, ['codex-mismatch-1'])
    expect(mismatched.exitCode).toBe(2)
    expect(mismatched.stderr).toContain('different public key')
    expect(existsSync(mismatch.mintLog)).toBe(false)

    const partial = createFixture()
    write(join(partial.identityDir, 'codex-partial-1.seed'), 'seed-only\n', 0o600)
    const incomplete = await run(partial, ['codex-partial-1'])
    expect(incomplete.exitCode).toBe(2)
    expect(incomplete.stderr).toContain('partial identity')
    expect(existsSync(partial.mintLog)).toBe(false)
  })
})
