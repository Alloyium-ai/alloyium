import { afterEach, describe, expect, test } from 'bun:test'
import { spawnSync } from 'node:child_process'
import { chmodSync, mkdirSync, mkdtempSync, readFileSync, rmSync, writeFileSync } from 'node:fs'
import { tmpdir } from 'node:os'
import { dirname, join } from 'node:path'

const repoRoot = join(import.meta.dir, '..')
const script = join(repoRoot, 'scripts', 'run-claude-a2a.sh')
const fixtureCommit = 'a'.repeat(40)
const cleanup: string[] = []

const read = async (path: string) => Bun.file(join(repoRoot, path)).text()

function write(path: string, value: string, mode = 0o600) {
  mkdirSync(dirname(path), { recursive: true })
  writeFileSync(path, value, { mode })
  chmodSync(path, mode)
}

type Fixture = {
  home: string
  releaseDir: string
  shim: string
  manifest: string
  seedDir: string
  stateDir: string
}

/** Fixture HOME with a manifest-pinned release whose shim hash matches. */
function createFixture(): Fixture {
  const home = mkdtempSync(join(tmpdir(), 'alloyium-claude-peer-'))
  cleanup.push(home)
  const releaseDir = join(home, 'alloyium-dev', 'releases', fixtureCommit)
  const shim = join(releaseDir, 'a2a-shim', 'target', 'release', 'a2a-shim')
  write(shim, '#!/bin/sh\nexit 0\n', 0o755)
  const manifest = join(home, '.config', 'alloyium', 'dev', 'release.env')
  const seedDir = join(home, '.config', 'alloyium', 'seeds')
  const stateDir = join(home, '.local', 'state', 'alloyium')
  mkdirSync(seedDir, { recursive: true, mode: 0o700 })
  // Refusal tests stop before invocation, but preflight requires an installed CLI (8f3e55d).
  write(join(home, 'bin', 'claude'), '#!/bin/sh\nexit 97\n', 0o755)
  const fixture = { home, releaseDir, shim, manifest, seedDir, stateDir }
  writeManifest(fixture, releaseDir)
  return fixture
}

function sha256(path: string) {
  return new Bun.CryptoHasher('sha256').update(readFileSync(path)).digest('hex')
}

function writeManifest(fixture: Fixture, releaseDir: string, shimSha256?: string) {
  write(fixture.manifest, [
    'ALLOYIUM_RELEASE_MANIFEST_VERSION=2',
    `ALLOYIUM_RELEASE_DIR=${releaseDir}`,
    `ALLOYIUM_RELEASE_COMMIT=${fixtureCommit}`,
    `ALLOYIUM_RELEASE_SHIM_SHA256=${shimSha256 ?? sha256(fixture.shim)}`,
    '',
  ].join('\n'))
}

async function run(fixture: Fixture, args: string[], env: Record<string, string | undefined> = {}) {
  // No parent-side I/O is needed: capture the refusal synchronously and bound
  // the child itself, so an async pipe/exited wait cannot outlive fixture cleanup.
  const proc = spawnSync(script, args, {
    encoding: 'utf8',
    timeout: 10_000,
    killSignal: 'SIGKILL',
    cwd: repoRoot,
    env: {
      PATH: process.env.PATH,
      HOME: fixture.home,
      CLAUDE_BIN: join(fixture.home, 'bin', 'claude'),
      CLAUDE_CWD: repoRoot,
      ALLOYIUM_HOST_ID: 'host-a',
      CHANNELS: repoRoot,
      ALLOYIUM_SEED_DIR: fixture.seedDir,
      ALLOYIUM_STATE_DIR: fixture.stateDir,
      ALLOYIUM_DEV_CONFIG_DIR: join(fixture.home, '.config', 'alloyium', 'dev'),
      A2A_SHIM_BIN: undefined,
      A2A_CORE_SOCK: undefined,
      A2A_SIGNING_KEY: undefined,
      A2A_AGENT_ID: undefined,
      A2A_TOOL_ONLY: undefined,
      A2A_SHIM_TOOL_ONLY: undefined,
      ALLOYIUM_DEPLOYMENT_ID: undefined,
      ...env,
    },
  })
  return { exitCode: proc.status, stdout: proc.stdout ?? '', stderr: proc.stderr ?? '' }
}

afterEach(() => {
  while (cleanup.length) rmSync(cleanup.pop()!, { recursive: true, force: true })
})

describe('Claude peer preflight', () => {
  test('appends the self-learning block and refuses an explicit unreadable one', async () => {
    const src = await read('scripts/run-claude-a2a.sh')

    expect(src).toContain('.claude/agent-blocks/self-learning-claude-subagent-i1.md')
    expect(src).toContain('claude_args+=(--append-system-prompt "$(<"$CLAUDE_APPEND_SYSTEM_PROMPT_FILE")")')
    expect(src).toContain('append system prompt file is not readable')
  })

  test('accepts a named identity and leaves host binding to the managed seed store', async () => {
    const fixture = createFixture()
    const result = await run(fixture, ['--agent-id', 'named-peer', '--check'], {
      ALLOYIUM_HOST_ID: 'host-a',
    })
    expect(result.exitCode).toBe(2)
    expect(result.stderr).not.toContain('is not an identity of this host')
    expect(result.stderr).not.toContain('agent id ordinal must be a positive integer')
    expect(result.stderr).toContain(join(fixture.seedDir, 'named-peer.seed'))
  })


  test('refuses foreign identities and bad ordinals before opening the bus', async () => {
    const fixture = createFixture()
    for (const id of ['claude-host-shim-other-1', 'claude-host-shim-host-a-0', '../bad']) {
      const r = await run(fixture, ['--agent-id', id, '--check'])
      expect(r.exitCode).toBe(2)
      expect(r.stderr).toMatch(/identity of this host|ordinal must be|invalid agent id/)
    }
  })

  test('fails closed on a named seed with an unsafe mode or an unreadable prompt', async () => {
    const fixture = createFixture()
    const args = ['--agent-id', 'named-peer', '--check']
    write(join(fixture.seedDir, 'named-peer.seed'), 'fixture', 0o644)
    expect((await run(fixture, args)).stderr).toContain('seed mode must be 600')
    const missing = join(fixture.home, 'absent')
    expect((await run(fixture, args, { CLAUDE_APPEND_SYSTEM_PROMPT_FILE: missing })).stderr).toContain('append system prompt file is not readable')
  })
})
