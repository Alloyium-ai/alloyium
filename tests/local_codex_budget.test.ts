import { afterEach, expect, test } from 'bun:test'
import { copyFileSync, existsSync, mkdtempSync, readFileSync, readdirSync, rmSync, writeFileSync } from 'node:fs'
import { join, resolve } from 'node:path'
import { tmpdir } from 'node:os'
import { parse } from 'yaml'
import { enrollLocalBudget } from '../scripts/local-codex-budget.ts'
import { LOCAL_BUDGET_LIFETIME_MS, openLocalCodexBudget } from '../src/codex/local_codex_budget.ts'

const root = resolve(import.meta.dir, '..')
const scope = 'local-budget-test'
const scratch: string[] = []
afterEach(() => {
  for (const dir of scratch.splice(0)) rmSync(dir, { recursive: true, force: true })
})

function fixture() {
  const home = mkdtempSync(join(tmpdir(), 'alloyium-budget-'))
  scratch.push(home)
  const directory = join(home, 'policy')
  const signer = join(home, 'operator')
  const env = {
    PATH: process.env.PATH!, HOME: home,
    ALLOYIUM_LOCAL_CODEX_BUDGET_DIR: directory, ALLOYIUM_LOCAL_CODEX_BUDGET_SCOPE: scope,
    A2A_LAUNCH_STANDING_AGENT_IDS: 'none',
    NATS_URL: 'nats://127.0.0.1:1', REDIS_URL: 'redis://127.0.0.1:1',
  }
  const enroll = (action: 'init' | 'renew' = 'init', value = 92, now = Date.now()) =>
    enrollLocalBudget(action, signer, directory, scope, value, now)
  const run = (args: string[], extra: Record<string, string> = {}) =>
    Bun.spawnSync([process.execPath, '--no-env-file', ...args], { cwd: root, env: { ...env, ...extra }, timeout: 10_000 })
  return { home, directory, signer, env, enroll, run, file: join(directory, 'policy.json') }
}

test('offline enrollment survives restarts without automatic replacement or renewal', () => {
  const f = fixture()
  const original = f.enroll('init', 87, Date.now() - 1000)
  expect(f.enroll('init', 87)).toEqual(original)
  expect(() => f.enroll('init', 100)).toThrow('renew_required')
  expect(readdirSync(f.directory).sort()).toEqual(['policy.json', 'trust.pem'])
  const read = openLocalCodexBudget(f.env)!
  expect(read()).toBe(87)
  const old = readFileSync(f.file)
  f.enroll('renew', 76)
  expect(read()).toBe(76)
  expect(openLocalCodexBudget(f.env)!()).toBe(76)
  writeFileSync(f.file, old)
  expect(read).toThrow('replayed')
  rmSync(f.file)
  expect(read).toThrow()
  expect(() => f.enroll()).toThrow()
  expect(existsSync(f.file)).toBe(false)
})

test('expired, future, unsigned and cross-project policy cannot authorize a peer', () => {
  const f = fixture()
  const now = Date.now()
  f.enroll('init', 92, now - LOCAL_BUDGET_LIFETIME_MS)
  const read = openLocalCodexBudget(f.env)!
  expect(read).toThrow('expired')
  expect(() => f.enroll()).toThrow('expired')
  f.enroll('renew', 91)
  expect(read()).toBe(91)
  expect(() => openLocalCodexBudget({ ...f.env, ALLOYIUM_LOCAL_CODEX_BUDGET_SCOPE: 'wrong' })!()).toThrow()
  const object = JSON.parse(readFileSync(f.file, 'utf8'))
  object.payload = object.payload.replace('"value":91', '"value":100')
  writeFileSync(f.file, JSON.stringify(object))
  expect(read).toThrow('bad_signature')
  expect(() => f.enroll('renew')).toThrow('bad_signature')
  const future = fixture()
  future.enroll('init', 92, now + 60000)
  expect(openLocalCodexBudget(future.env)!).toThrow('expired')
  for (const invalid of [0, 101, NaN, Infinity]) expect(() => f.enroll('init', invalid)).toThrow('invalid_seed')
})

test('policy signed elsewhere and replacement of the enrolled public key are rejected', () => {
  const a = fixture(), b = fixture()
  a.enroll()
  b.enroll()
  const read = openLocalCodexBudget(a.env)!
  copyFileSync(b.file, a.file)
  expect(read).toThrow('bad_signature')
  copyFileSync(join(b.directory, 'trust.pem'), join(a.directory, 'trust.pem'))
  expect(read).toThrow('trust_changed')
  expect(() => a.enroll()).toThrow('trust_changed')
  rmSync(join(a.signer, 'signer.pem'))
  expect(() => a.enroll()).toThrow()
  expect(readdirSync(a.signer)).toEqual([])
})

test('local mode is explicit and cannot replace managed or enrolled authorities', () => {
  const f = fixture()
  f.enroll()
  expect(openLocalCodexBudget({ CODEX_GW_BUDGET_MAX_PCT: '92' })).toBeUndefined()
  for (const key of ['ALLOYIUM_CONTRACT_REQUIRED', 'ALLOYIUM_DEPLOYMENT_ID', 'ALLOYIUM_BUS_ID', 'ALLOYIUM_HOST_ID',
    'RUNTIME_CONFIG_TRUST_FILE', 'RUNTIME_CONFIG_BOOTSTRAP_FILE', 'RUNTIME_CONFIG_CONSUMER_STATE_FILE']) {
    expect(() => openLocalCodexBudget({ ...f.env, [key]: '1' })).toThrow('authority_conflict')
  }
  expect(() => openLocalCodexBudget({ ...f.env, CODEX_GW_STARTUP_CONFIG_SOURCE: 'signed-store' })).toThrow('authority_conflict')
  expect(() => openLocalCodexBudget({ ...f.env, ALLOYIUM_LOCAL_CODEX_BUDGET_SCOPE: '../test' })).toThrow()
})

test('real CLI and gateway entry points fail closed, including on early import errors', () => {
  const f = fixture()
  const create = f.run(['scripts/local-codex-budget.ts', 'init', f.signer, f.directory])
  expect(create.exitCode).toBe(0)
  const receipt = JSON.parse(create.stdout.toString())
  const cases = [
    ['codex_gateway.ts', 'codex-gw'],
    ['codex_gateway_boot.ts', 'codex-a2a-full-1'],
  ]
  for (const [file, id] of cases) {
    const args = [file, '--check-budget-config']
    const env = { A2A_AGENT_ID: id, ...(file.includes('_boot') ? { CODEX_GW_STARTUP_CONFIG_SOURCE: 'launcher-request' } : {}) }
    const ok = f.run(args, env)
    expect(ok.exitCode).toBe(0)
    expect(JSON.parse(ok.stdout.toString())).toEqual({ ok: true, agent_id: id, key: receipt.key, value: receipt.value })
    for (const extra of [{ ALLOYIUM_LOCAL_CODEX_BUDGET_DIR: join(f.home, 'absent-policy') },
      { RUNTIME_CONFIG_TRUST_FILE: 'private-path' }, { ALLOYIUM_DEPLOYMENT_ID: 'managed' }]) {
      const result = f.run(args, { ...env, ...extra })
      expect(result.exitCode).toBe(1)
      expect(result.stdout.length).toBe(0)
      expect(result.stderr.toString()).not.toMatch(/private-path|absent-policy|uncaughtException/)
    }
  }
  writeFileSync(f.file, 'invalid-policy-input')
  for (const [file] of cases) {
    const result = f.run([file, '--check-budget-config'], { CODEX_GW_BUDGET_MAX_PCT: '99' })
    expect(result.exitCode).toBe(1)
    expect(result.stdout.length).toBe(0)
    expect(result.stderr.toString()).not.toContain('invalid-policy-input')
  }
}, 30000)

test('admission enforces the signed maximum and checks again before every model turn', () => {
  const f = fixture()
  f.enroll()
  // No CLI or network. Call the same last guard used for both types of turn.
  const result = f.run(['-e', `
    import { CodexAppServer, resolveCodexBudgetMaxPct } from './codex_gateway.ts'
    import { unlinkSync } from 'node:fs'
    import assert from 'node:assert/strict'
    const read = (requested) => resolveCodexBudgetMaxPct(null, 'codex-gw', requested)
    assert.equal(await read(100), 92)
    assert.equal(await read(80), 80)
    assert.equal(await read(0), null)
    let usage
    const app = Object.create(CodexAppServer.prototype)
    app.primaryRateLimit = async () => usage
    const start = (cap) => app.checkLocalTurnBudget(cap)
    await assert.rejects(start(), /unknown/)
    usage = { usedPercent: 91, credits: { unlimited: true } }
    await start()
    await assert.rejects(start(80), /budget-shed/)
    usage.usedPercent = 92
    await assert.rejects(start(), /budget-shed/)
    usage.usedPercent = 1
    unlinkSync(process.env.ALLOYIUM_LOCAL_CODEX_BUDGET_DIR + '/policy.json')
    assert.equal(await read(99), null)
    await assert.rejects(start(), /budget-config-unavailable/)
  `])
  expect(result.exitCode).toBe(0)
})

test('authorized dynamic Codex spec inherits only the project read-only public volume', () => {
  const f = fixture()
  const result = f.run(['-e', `
    import { buildDockerContainerSpec } from './a2a_launcher.ts'
    const { body } = buildDockerContainerSpec({ agentId: 'codex-test', mode: 'shim', createdBy: 'codex-gw', allowWrite: true })
    process.stdout.write(JSON.stringify({ mounts: body.HostConfig.Binds.filter(s => s.includes('_codex_budget')),
      vars: body.Env.filter(s => s.includes('LOCAL_CODEX_BUDGET')) }))
  `], { A2A_LAUNCH_LOCAL_CODEX_BUDGET_SCOPE: scope })
  expect(result.exitCode).toBe(0)
  expect(JSON.parse(result.stdout.toString())).toEqual({
    mounts: [scope + '_codex_budget:/run/codex-budget:ro'],
    vars: ['ALLOYIUM_LOCAL_CODEX_BUDGET_DIR=/run/codex-budget', 'ALLOYIUM_LOCAL_CODEX_BUDGET_SCOPE=' + scope],
  })
})

test('public preset enrolls the standing peer and keeps signing material offline', () => {
  const f = fixture()
  const cfg = Bun.spawnSync(['bin/alloyium', 'config', 'full-codex'], {
    cwd: root, env: { HOME: f.home, PATH: process.env.PATH!, DOCKER_HOST: 'unix://' + join(f.home, 'no-daemon'),
      A2A_LAUNCHER_TOKEN: 'render-only', BRAIN_API_TOKEN: 'render-only', COMPOSE_PROJECT_NAME: scope,
      ALLOYIUM_FULL_CODEX_AGENT_ID: 'test-operator' },
  })
  expect(cfg.exitCode).toBe(0)
  const { services, volumes } = parse(cfg.stdout.toString())
  const setup = services['codex-budget-init']
  expect(setup.build.context).toBe(root)
  expect(setup.network_mode).toBe('none')
  expect(setup.environment.ALLOYIUM_LOCAL_CODEX_BUDGET_SCOPE).toBe(scope)
  expect(volumes.codex_budget.name).toBe(scope + '_codex_budget')
  expect(Object.keys(services).filter(id => services[id].volumes?.some((v: any) => v.source === 'codex_budget_signer')))
    .toEqual(['codex-budget-init'])
  for (const id of ['codex-gw', 'codex-gw-b', 'codex-full']) {
    const service = services[id]
    expect(service.depends_on['codex-budget-init']?.condition).toBe('service_completed_successfully')
    expect(service.environment.ALLOYIUM_LOCAL_CODEX_BUDGET_SCOPE).toBe(scope)
    expect(service.environment.CODEX_GW_BUDGET_MAX_PCT).toBeUndefined()
    expect(service.volumes).toContainEqual(expect.objectContaining({
      source: 'codex_budget', target: service.environment.ALLOYIUM_LOCAL_CODEX_BUDGET_DIR, read_only: true,
    }))
  }
  expect(services['a2a-launcher'].environment.A2A_LAUNCH_LOCAL_CODEX_BUDGET_SCOPE).toBe(scope)
  expect(services['codex-full'].depends_on['onboard-codex-full'].condition).toBe('service_completed_successfully')
  expect(services['onboard-codex-full'].environment.ONBOARD_ID).toBe('test-operator')
  expect(services['codex-full'].environment.A2A_AGENT_ID).toBe('test-operator')
  expect(services['codex-full'].environment.A2A_SIGNING_KEY).toBe('/run/secrets/a2a/test-operator.seed')
})
