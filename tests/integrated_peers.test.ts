import { expect, test } from 'bun:test'
import { mkdtempSync, readFileSync, rmSync, writeFileSync } from 'node:fs'
import { tmpdir } from 'node:os'
import { join, resolve } from 'node:path'
import { challengeReceiver, joinPeer } from '../src/workers/integrated_peer.ts'

const root = resolve(import.meta.dir, '..')
const cli = join(root, 'bin/alloyium')
const request = { kind: 'direct', type: 'request', from: 'integration-claude', to: 'integration-codex', id: crypto.randomUUID() }

test('only a local arm plus a signed partner request can invoke the provider, at most once', async () => {
  let calls = 0
  const receiver = challengeReceiver('integration-codex', async token => { calls++; return token.toUpperCase() })
  const challenge = receiver.arm()
  const body = 'exercise ' + challenge
  expect(() => receiver.arm()).toThrow()
  for (const invalid of [{ kind: 'topic' }, { type: 'msg' }, { type: 'reply' }, { from: 'a2a-portal' },
    { from: 'companion-nodeb-1' }, { from: 'integration-codex' }, { to: 'integration-claude' }, { id: '' }]) {
    expect(await receiver.receive(body, { ...request, ...invalid })).toBeUndefined()
  }
  for (const invalid of [body + ' more', 'exercise', 'exercise ' + '1'.repeat(16), 'hello', '{"schema":"codex.job.request.v1"}']) {
    expect(await receiver.receive(invalid, request)).toBeUndefined()
  }
  expect(await receiver.receive('check ' + challenge, request)).toBe('pong ' + challenge)
  expect(calls).toBe(0)
  expect(await receiver.receive(body, request)).toBe('answer ' + challenge.toUpperCase())
  expect(await receiver.receive(body, request)).toBeUndefined()
  expect(calls).toBe(1)
})

test('provider errors and unrelated output cannot leak to a reply or authorize a duplicate turn', async () => {
  for (const model of [async () => { throw new Error('private') }, async () => 'private']) {
    const peer = challengeReceiver('integration-codex', model)
    const body = 'exercise ' + peer.arm()
    expect(await peer.receive(body, request)).toBe('provider_failed')
    expect(await peer.receive(body, request)).toBeUndefined()
  }
})

test('overlay is opt-in, project scoped, and keeps the bus, identities and logins separate', () => {
  const render = (peers: boolean) => {
    const result = Bun.spawnSync(['docker', 'compose', '--env-file', '/dev/null', '-p', 'trial', '-f', 'compose.yaml',
      ...(peers ? ['-f', 'compose.presets/peers.yaml', '--profile', 'peer-login'] : []), 'config', '--format', 'json'],
      { cwd: root, env: { PATH: process.env.PATH, HOME: tmpdir(), DOCKER_HOST: 'unix:///nonexistent',
        NATS_URL: 'nats://foreign:4222', REDIS_URL: 'redis://foreign:6379' } })
    if (result.exitCode !== 0) throw new Error(result.stderr.toString())
    return JSON.parse(result.stdout.toString()).services
  }
  const services = render(true), core = render(false)
  for (const name of Object.keys(core)) expect(services[name]).toEqual(core[name])
  const extra = Object.keys(services).filter(name => !(name in core))
  expect(extra.sort()).toEqual(['codex-budget-init','peer-claude','peer-codex','peer-login-claude','peer-login-codex'])
  for (const name of extra) {
    const service = services[name]
    expect(service.ports).toBeUndefined()
    expect(service.read_only).toBe(true)
    expect(service.volumes.every((v: any) => v.type === 'volume')).toBe(true)
    expect(JSON.stringify(service)).not.toContain('foreign')
  }
  for (const key of ['claude', 'codex']) {
    const service = services['peer-' + key], login = services['peer-login-' + key]
    expect(Object.keys(service.networks)).toEqual(['fabric'])
    expect(service.environment.A2A_AGENT_ID).toBe('integration-' + key)
    expect(service.user).toBe('1000:1000')
    expect(login.image).toBe(service.image)
    expect(Object.keys(login.networks)).toEqual(['peer-login'])
    expect(login.volumes.map((v: any) => v.source)).toEqual(['peer-' + key + '-home'])
    expect(service.volumes.map((v: any) => v.source).sort()).toEqual([
      ...(key === 'codex' ? ['codex_budget'] : []), 'peer-' + key + '-home', 'peer-' + key + '-state'])
  }
  expect(services['codex-budget-init'].network_mode).toBe('none')
  expect(services['codex-budget-init'].environment.ALLOYIUM_LOCAL_CODEX_BUDGET_SCOPE).toBe('trial')
  expect(services['peer-codex'].environment.ALLOYIUM_LOCAL_CODEX_BUDGET_SCOPE).toBe('trial')
  expect(services['peer-codex'].volumes.find((v: any) => v.source === 'codex_budget').read_only).toBe(true)
})

test('CLI refuses remote daemons, foreign stacks and noninteractive login, and stops peers even after a base crash', () => {
  const dir = mkdtempSync(join(tmpdir(), 'alloyium-peer-cli-'))
  const trace = join(dir, 'trace')
  writeFileSync(join(dir, 'docker'), `#!/usr/bin/env bash
set -eu
[[ "$1" = --host && "$2" = unix:///var/run/docker.sock && "$COMPOSE_REMOVE_ORPHANS" = 0 ]] || exit 1
shift 2
case "$1" in
  ps) printf '%064d\\n' 1 ;;
  inspect)
    for s in nats redis a2a-core; do echo "$s|False|$STATE|$PWD|$PWD/$BASE"; done
    echo "peer-claude|False|running|$PWD|$PWD/compose.yaml,$PWD/compose.presets/peers.yaml" ;;
  compose) echo "$*" >> "$TRACE" ;;
esac
`, {mode: 0o700})
  const run = (args: string[], overrides = {}) => Bun.spawnSync([cli, 'peers', ...args], {
    cwd: root, stdin: 'ignore', env: { PATH: dir + ':/usr/bin:/bin', HOME: dir, TRACE: trace,
      STATE: 'running', BASE: 'compose.yaml', COMPOSE_REMOVE_ORPHANS: '1', ...overrides } }).exitCode
  try {
    expect(run(['start'], {DOCKER_HOST:'tcp://other:2376'})).toBe(1)
    expect(run(['start'], {BASE:'compose.providers.yaml'})).toBe(1)
    expect(run(['login','claude'])).toBe(1)
    expect(run(['start'], {STATE:'exited'})).toBe(1)
    expect(run(['start'])).toBe(0)
    expect(run(['stop'], {STATE:'exited'})).toBe(0)
    const lines = readFileSync(trace, 'utf8').trim().split('\n')
    expect(lines).toHaveLength(2)
    expect(lines[0]).toContain('up --no-build --wait --wait-timeout 240 peer-codex peer-claude')
    expect(lines[1]).toEndWith('rm --stop --force peer-codex peer-claude codex-budget-init')
  } finally { rmSync(dir, {recursive:true,force:true}) }
})

// Only run on explicitly provisioned disposable buses. The CI Docker job runs
// the exact production entry points with the check command and no accounts.
test.skipIf(process.env.ALLOYIUM_TEST_PEER_BUS !== '1')('real signed bus round trip and identity reuse', async () => {
  const state = mkdtempSync(join(tmpdir(), 'alloyium-peer-bus-'))
  const redis = process.env.REDIS_URL!, nats = process.env.NATS_URL!
  expect(redis).toMatch(/^redis:\/\/127\.0\.0\.1:\d+$/)
  expect(nats).toMatch(/^nats:\/\/127\.0\.0\.1:\d+$/)
  const model = async () => { throw new Error('offline only') }
  let a, b
  try {
    a = await joinPeer('integration-claude', model, join(state,'claude'), redis, nats)
    b = await joinPeer('integration-codex', model, join(state,'codex'), redis, nats)
    await a.health()
    await b.health()
    expect(await a.probe()).toMatchObject({from:'integration-claude',to:'integration-codex',encrypted:true,inference:false})
    await b.stop()
    b = await joinPeer('integration-codex', model, join(state,'codex'), redis, nats)
    expect(await b.probe()).toMatchObject({from:'integration-codex',to:'integration-claude',encrypted:true,inference:false})
  } finally {
    await a?.stop()
    await b?.stop()
    rmSync(state,{recursive:true,force:true})
  }
}, 45000)

test('provider wrappers enforce sign-in, read-only turns, fresh quota and exact output using CLI fixtures', async () => {
  const dir = mkdtempSync(join(tmpdir(), 'alloyium-test-login-'))
  const env = {
    PATH: dir + ':/usr/bin:/bin', HOME: dir, CODEX_GW_MODEL: 'fixture', CODEX_GW_EFFORT: 'low',
    CODEX_GW_ENABLE_A2A_TOOLS: '0', CODEX_GW_CODEX_SANDBOX: 'read-only',
    ALLOYIUM_LOCAL_CODEX_BUDGET_DIR: join(dir,'policy'), ALLOYIUM_LOCAL_CODEX_BUDGET_SCOPE: 'trial',
  }
  const challenge = 'abc123456789edef'
  const run = (id: string, mode: string) => Bun.spawnSync([
    process.execPath, '--no-env-file', join(root,'portable/integrated-model.ts'), id, challenge,
  ], { cwd: dir, env: { ...env, MODE: mode }, timeout: 10_000 })
  try {
    const { enrollLocalBudget } = await import('../scripts/local-codex-budget.ts')
    enrollLocalBudget('init', join(dir,'signer'), env.ALLOYIUM_LOCAL_CODEX_BUDGET_DIR, 'trial', 70)
    // No real CLI is selected. Both command names resolve to disposable files.
    const fixture = `#!${process.execPath}
const args = process.argv.slice(2)
if (['auth','login'].includes(args[0])) process.exit(process.env.MODE === 'signedout' ? 1 : 0)
const code = '${challenge.toUpperCase()}'
if (args[0] === '-p') {
  if (!args.includes('--strict-mcp-config') || args[args.indexOf('--tools') + 1] !== '') process.exit(2)
  if (!(await Bun.stdin.text()).endsWith(code.toLowerCase())) process.exit(3)
  console.log(JSON.stringify({subtype:'success',result:process.env.MODE === 'bad' ? 'unexpected' : code}))
  process.exit(0)
}
if (args[0] !== 'app-server' || args.some(arg => arg.includes('bypass') || arg.includes('mcp_servers')) ||
    !args.includes('features.shell_tool=false') || !args.includes('features.unified_exec=false')) process.exit(4)
let reads = 0
for await (const line of console) {
  const {id,method,params} = JSON.parse(line)
  if (id == null) continue
  let result = {}
  if (method === 'config/read') result = {config:{}}
  if (method === 'model/list') result = {data:[{model:'fixture',supportedReasoningEfforts:['low']}]}
  if (method === 'account/rateLimits/read') {
    reads++
    const usedPercent = process.env.MODE === 'missing' ? null : process.env.MODE === 'cap' && reads > 1 ? 70 : 1
    result = {rateLimits:{primary: {usedPercent},credits:{unlimited:true,hasCredits:true}}}
  }
  if (method === 'thread/start') {
    if (params.sandbox !== 'read-only' || params.approvalPolicy !== 'never') process.exit(5)
    result = {thread:{id:'th'},sandbox:{type:'readOnly'},model:'fixture'}
  }
  if (method === 'turn/start') {
    if (reads < 2 || !params.input[0].text.endsWith(code.toLowerCase())) process.exit(6)
    console.log(JSON.stringify({id,result:{turn:{id:'t'}}}))
    const info = {threadId:'th',turnId:'t'}
    console.log(JSON.stringify({method:'item/agentMessage/delta',params:{...info,delta:code,itemId:'it'}}))
    console.log(JSON.stringify({method:'turn/completed',params:{...info,turn:{id:'t',status:process.env.MODE === 'bad'?'failed':'completed'}}}))
    continue
  }
  console.log(JSON.stringify({id,result}))
}`
    for (const key of ['codex','claude']) {
      writeFileSync(join(dir,key), fixture, {mode:0o700})
      const id = 'integration-' + key
      const ok = run(id,'ok')
      if (ok.exitCode !== 0 || !ok.stdout.length) throw new Error(id + " " + ok.exitCode + " " + ok.stderr.toString())
      expect(ok.stdout.toString()).toBe(challenge.toUpperCase())
      for (const mode of ['bad','signedout', ...(key === 'codex' ? ['missing','cap'] : [])]) {
        const result = run(id, mode)
        expect(result.exitCode).not.toBe(0)
        expect(result.stdout.toString()).toBe('')
      }
    }
  } finally { rmSync(dir,{recursive:true,force:true}) }
}, 40_000)
