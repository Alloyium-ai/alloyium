import { expect, test, afterEach } from 'bun:test'
import { cpSync, mkdirSync, mkdtempSync, readFileSync, rmSync, writeFileSync, symlinkSync, linkSync } from 'node:fs'
import { tmpdir } from 'node:os'
import { join, dirname } from 'node:path'
import { resolveAgentProfile } from '../src/agents/agent_profile.ts'
import { prepare } from '../portable/launch.ts'
import { inventory, resolveProfile, codexLayers, repoRoot, sha } from '../src/harness/registry.ts'
import { harnessPlan, diffPlans } from '../src/harness/plan.ts'
import { verifySources } from '../src/harness/verify.ts'
import { resolveCodexNativeInstructions } from '../src/codex/codex_native_instructions.ts'

const clean: string[] = []
const temp = () => {
  const path = mkdtempSync(join(tmpdir(), "harness 'local-"))
  clean.push(path)
  return path
}
afterEach(() => { for (const path of clean.splice(0)) rmSync(path, { recursive: true, force: true }) })
const run = (...args: string[]) => Bun.spawnSync(['bash', 'bin/alloyium', 'harness', ...args], {
  cwd: repoRoot, env: { PATH: dirname(process.execPath) + ':' + process.env.PATH, HOME: temp() }
})

test('only reviewed, self-contained profiles can be launched', () => {
  const list = inventory()
  expect(list.filter(b => b.use === 'opt-in').map(b => b.id)).toEqual(['catalog-v1', 'portable-v1', 'portable-report-v1'])
  for (const entry of list.filter(b => b.use === 'reference'))
    expect(() => resolveProfile(entry.id, 'claude')).toThrow()
  expect(() => resolveProfile('../learn-v1', 'claude')).toThrow()
  expect(() => resolveProfile('portable-v1', 'other' as any)).toThrow()
  const root = temp()
  const folder = 'docs/fleet-prompts/self-learning'
  cpSync(join(repoRoot, folder), join(root, folder), { recursive: true })
  const file = join(root, folder, 'portable/learn-v1.md')
  const profile = resolveProfile('portable-v1', 'codex', root)
  writeFileSync(file, profile.text.trimEnd())
  expect(() => resolveProfile('portable-v1', 'codex', root)).toThrow()
  writeFileSync(join(root, folder, 'manifest.json'), '{}')
  expect(() => resolveProfile('portable-v1', 'codex', root)).toThrow()
})

test('plan differences distinguish prompt-only edits and changes to the launcher', () => {
  const result = diffPlans('codex', 'catalog-v1', 'portable-v1', 'shim')
  expect(result.controls_match).toBe(true)
  expect(result.block_changed).toBe(true)
  expect(result.baseline.harness_digest).not.toBe(result.candidate.harness_digest)
  expect(harnessPlan('codex', 'portable-v1', 'shim').plan).toEqual(result.candidate)
  expect(harnessPlan('codex', 'portable-v1', 'webhook').plan.controls_digest).not.toBe(result.candidate.controls_digest)
  expect(harnessPlan('claude', 'portable-v1', 'shim').plan.controls_digest).not.toBe(result.candidate.controls_digest)
  const cli = run('diff', '--provider', 'codex', '--baseline', 'catalog-v1', '--candidate', 'portable-v1')
  expect(cli.exitCode).toBe(0)
  expect(JSON.parse(cli.stdout.toString())).toEqual(result)
  expect(run('inspect', '--profile', 'portable-v1', '--provider', 'codex', '--provider', 'codex').exitCode).toBe(2)
})

test('verify exact bytes in place including ranges, with opaque mismatch results', () => {
  const root = temp()
  const data = 'secret fixture\r\n'
  writeFileSync(join(root, 'private'), data)
  symlinkSync(join(root, 'private'), join(root, 'link'))
  const descriptor = { schema: 'alloyium.local-lock.v1', sources: [
    { file: 'private', sha256: sha('fixture'), start: 7, length: 7 },
    { file: 'private', sha256: sha(data.trim()) },
    { file: 'link', sha256: sha(data) },
    { file: 'absent', sha256: sha(data) },
  ] }
  const result = verifySources(root, descriptor)
  expect(result.ok).toBe(false)
  expect(result.results.map(r => r.status)).toEqual(['matched', 'changed', 'unavailable', 'unavailable'])
  const lock = join(root, 'lock.json')
  writeFileSync(lock, JSON.stringify(descriptor))
  const cli = run('verify', '--root', root, '--lock', lock)
  expect(cli.exitCode).toBe(1)
  expect(cli.stdout.toString() + cli.stderr.toString()).not.toMatch(/secret|private|fixture|absent/)
  writeFileSync(lock, JSON.stringify(descriptor).replace('"sources":', '"sources":[],"sources":'))
  expect(run('verify', '--root', root, '--lock', lock).exitCode).toBe(2)
  expect(run('verify', '--file', join(root, 'private'), '--sha256', sha(data)).exitCode).toBe(0)
  linkSync(join(root, 'private'), join(root, 'hardlink'))
  expect(run('verify', '--file', join(root, 'hardlink'), '--sha256', sha(data)).exitCode).not.toBe(0)
  expect(verifySources(root, descriptor).results[0].status).toBe('unavailable')
  for (const file of ['../escape', '/absolute', 'a/../b']) {
    expect(() => verifySources(root, { ...descriptor, sources: [{ file, sha256: sha(data) }] })).toThrow()
  }
})

test('Codex operator policy survives a pinned append and repeat configuration', async () => {
  const block = resolveProfile('portable-v1', 'codex')
  const append = codexLayers(block.id, block.digest)
  expect(() => codexLayers(block.id, sha('changed'))).toThrow()
  expect(() => codexLayers(block.id)).toThrow()
  const make = (operator: string, learning: readonly string[], toolsEnabled = true) => resolveCodexNativeInstructions(
    async method => {
      expect(method).toBe('config/read')
      return { config: { developer_instructions: operator } }
    }, '/', { agentId: 'fixture', toolsEnabled }, learning)
  const role = resolveAgentProfile({ channelsDir: repoRoot, cwd: repoRoot, env: { CODEX_AGENT_ROLE: 'research-results' } })
  if (!role.enabled) throw new Error('Missing bundled role')
  const limited = await resolveCodexNativeInstructions(async () => ({config:{}}), '/',
    { agentId: 'example', toolsEnabled: true, profile: role.profile }, append)
  expect(limited.developerInstructions).not.toContain(block.text)
  const original = await make('OPERATOR', [])
  const first = await make('OPERATOR', append)
  expect(first.developerInstructions).toBe(original.developerInstructions + '\n\n' + block.text)
  expect(first.revision).not.toBe(original.revision)
  expect((await make('OPERATOR', append)).revision).toBe(first.revision)
  expect((await make('OPERATOR\n' + block.text, append)).developerInstructions.split(block.text)).toHaveLength(2)
  const report = resolveProfile('portable-report-v1', 'codex')
  const layers = codexLayers(report.id, report.digest)
  expect((await make('OPERATOR', layers)).developerInstructions).toBe(original.developerInstructions + '\n\n' + report.text)
  for (const installed of [block.text, report.text]) {
    const { developerInstructions } = await make('OPERATOR\n' + installed, layers)
    for (const layer of layers) expect(developerInstructions.split(layer)).toHaveLength(2)
  }
  expect((await make('OPERATOR', append, false)).developerInstructions).not.toContain(block.text)
})

async function fixture(provider: 'codex' | 'claude', profile?: string, mode = '--shim') {
  const root = temp()
  const env = { HOME: root, ALLOYIUM_WORKSPACE_DIR: root, AGENTS_ROOT: root, REDIS_URL: 'invalid://must-not-connect',
    ALLOYIUM_KNOWLEDGE_DIR: join(repoRoot, 'knowledge'), A2A_DEFAULT_TOPICS: '', A2A_DRY_WIRING: '1',
    ALLOYIUM_LEARNING_PROFILE: profile, CHANNELS: '/alternate' }
  const dir = join(root, 'sample')
  await prepare('sample', provider, [mode], env)
  const script = readFileSync(join(dir, 'launch.sh'), 'utf8')
  const receipt = JSON.parse(readFileSync(join(dir, 'learning-receipt.json'), 'utf8'))
  expect(receipt.provider_confirmed).toBe(false)
  expect(receipt.script_digest).toBe(sha(script))
  expect(JSON.stringify(receipt)).not.toContain(root)
  return { root, dir, script, receipt }
}

test('default catalog and opt-out keep legacy delivery distinct from confirmed application', async () => {
  expect((await fixture('codex')).receipt.delivery).toBe('resolved')
  expect((await fixture('claude')).receipt.delivery).toBe('attached')
  const off = await fixture('claude', 'off')
  expect(off.receipt.delivery).toBe('disabled')
  expect(off.script).not.toContain('--append-system-prompt-file')
  await expect(fixture('codex', 'codex-self-learning-c3')).rejects.toThrow()
})

test('generated Claude script passes the exact block to a stand-in and refuses changed bytes', async () => {
  const { root, dir, script, receipt } = await fixture('claude', 'portable-v1')
  const block = resolveProfile('portable-v1', 'claude')
  expect(receipt.block_digest).toBe(block.digest)
  expect(script).not.toContain(block.text)
  writeFileSync(join(root, 'claude'), '#!/bin/sh\n[ "$3" = "--append-system-prompt-file" ] || exit 11\ncat "$4"\n', { mode: 0o700 })
  const launch = () => Bun.spawnSync(['bash', join(dir, 'launch.sh')], {
    cwd: root, env: { HOME: root, PATH: root + ':/usr/bin:/bin' }
  })
  const good = launch()
  expect(good.exitCode).toBe(0)
  expect(good.stdout.toString()).toBe(block.text)
  const original = readFileSync(join(dir, '.mcp.json'))
  writeFileSync(join(dir, '.mcp.json'), '{}')
  expect(launch().exitCode).toBe(1)
  writeFileSync(join(dir, '.mcp.json'), original)
  writeFileSync(join(dir, 'learning-' + block.digest.slice(7) + '.md'), 'altered')
  const failed = launch()
  expect(failed.exitCode).toBe(1)
  expect(failed.stdout.length).toBe(0)
})

test('opt-in Codex pins the adapter checkout even with an alternate CHANNELS', async () => {
  const { script } = await fixture('codex', 'portable-v1', '--webhook')
  expect(script).toContain("export CHANNELS='" + repoRoot + "'")
  expect((await fixture('codex', 'off', '--webhook')).script).not.toContain('export CHANNELS=')
})

test('generated Codex script requests a checked native layer, with no prompt body in the script', async () => {
  for (const name of ['catalog-v1', 'portable-v1', 'portable-report-v1']) {
    const { receipt, script } = await fixture('codex', name)
    const plan = harnessPlan('codex', name, 'shim')
    expect(receipt.harness_digest).toBe(plan.plan.harness_digest)
    expect(receipt.delivery).toBe('requested')
    expect(script).toContain("export ALLOYIUM_CODEX_PROFILE='" + name + "'")
    expect(script).toContain("export ALLOYIUM_CODEX_PROFILE_DIGEST='" + plan.plan.block_digest + "'")
    expect(script).not.toContain(plan.text)
    expect(script).not.toContain('--append-system-prompt-file')
  }
})
