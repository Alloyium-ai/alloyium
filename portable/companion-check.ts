import { existsSync, readFileSync, unlinkSync } from 'node:fs'
import { checkCompanionClientHealth, companionHealthPollAge } from '../src/companion/companion_health.ts'
import { ownerServing, ownerServingAs } from '../src/companion/companion_lifecycle.ts'
import { exitServiceFailure } from '../src/companion/companion_failure.ts'

const root = '/home/dev/.config/alloyium/companion'
const bootstrap = `${root}/peer/bootstrap.json`
const listener = '127.0.0.1:18889'

// Probe the existing connection only. Starting another stdio process here would
// interfere with the live peer's session and its private capsule.
async function verify() {
  requireCheck(await ownerServing(`${root}/state/core/lifecycle.json`), 'core_lifecycle')
  requireCheck(await ownerServingAs(`${root}/state/client/lifecycle.json`, 1), 'client_lifecycle')
  await checkCompanionClientHealth(bootstrap, `http://${listener}`, companionHealthPollAge('30s', '5s'), 1000)
  console.log('Companion core and client are serving with a current lease and a successful control-plane poll.')
}

function requireCheck(value: unknown, code: string): asserts value {
  if (!value) throw new Error('companion_check_' + code)
}

// Exercise the real OpenAI client, stdio bridge, Rust shim and dedicated core.
// All requests go through the client's local, in-memory control plane.
async function checkMcp(url: URL) {
  requireCheck(url.protocol === 'http:' && url.hostname === '127.0.0.1', 'proxy_address')
  let sequence = 0
  async function rpc(method: string, params: object, notification = false) {
    const id = notification ? undefined : ++sequence
    const response = await fetch(url, { method: 'POST', redirect: 'error', signal: AbortSignal.timeout(15000),
      headers: { 'Content-Type': 'application/json' }, body: JSON.stringify({ jsonrpc: '2.0', id, method, params }) })
    requireCheck(response.ok, 'proxy_request')
    if (notification) return
    const reply = await response.json()
    requireCheck(reply.jsonrpc === '2.0' && reply.id === id && reply.result && !reply.error, 'rpc_result')
    return reply.result
  }
  const init = await rpc('initialize', { protocolVersion: '2024-11-05', clientInfo: { name: 'companion-smoke', version: '1' }, capabilities: {} })
  requireCheck(init.serverInfo?.name === 'alloyium-tunnel', 'initialize')
  await rpc('notifications/initialized', {}, true)
  const catalog = await rpc('tools/list', {})
  const names = catalog.tools.map((tool: { name: string }) => tool.name).sort().join(',')
  if (process.env.COMPANION_SMOKE_MESSAGING === '1') {
    requireCheck(names === 'a2a-inbox-messages,a2a_peer_capabilities,a2a_peer_detail,a2a_peers,a2a_send', 'messaging_catalog')
    const { checkMessaging } = await import('./companion-messaging-check.ts')
    await checkMessaging(rpc, 'companion-nodeb-1')
    return
  }
  requireCheck(names === 'a2a_peer_capabilities,a2a_peer_detail,a2a_peers', 'catalog')
  // The integrated CI project runs the two signed peers on this same bus.
  const expected = process.env.COMPANION_SMOKE_PEERS === '1' ? ['integration-claude', 'integration-codex'] : ['a2a-portal']
  async function discover(name: string, ids: string[], args: object) {
    const result = await rpc('tools/call', { name, arguments: args })
    const data = JSON.parse(result.content[0].text)
    requireCheck(!result.isError && data.ok === true && Array.isArray(data.peers) && data.peers.length === ids.length
      && ids.every(id => data.peers.some((peer: { id: string }) => peer.id === id)), 'peer_filter')
  }
  await discover('a2a_peers', expected, {})
  for (const id of expected) {
    await discover('a2a_peer_detail', [id], { agent_id: id })
    await discover('a2a_peer_capabilities', [id], { agent_id: id })
  }
  const denied = await rpc('tools/call', { name: 'a2a_send', arguments: {} })
  requireCheck(denied.isError === true && JSON.parse(denied.content[0].text).error === 'tunnel_tool_denied', 'denied_send')
  console.log('MCP initialization, restricted tool catalog, allowed peer reads and send denial passed.')
}

// Only the disposable smoke project invokes this branch. Use the regular
// service preflight, including manifest validation and exclusive ownership.
async function offline() {
  const { readTunnelSecretFile } = await import('../src/companion/tunnel_secret_file.ts')
  requireCheck(process.env.COMPANION_SMOKE === '1' && process.pid === 1 &&
    await readTunnelSecretFile(`${root}/client/access/runtime-access`) === 'offline-check-only', 'isolated_inputs')
  const { containerClientMain } = await import('../src/companion/companion_container.ts')
  const { requestDrain, requireRestartSafe, writeLifecycle } = await import('../src/companion/companion_lifecycle.ts')
  const { renderClientProfile } = await import('../src/companion/companion_runtime_config.ts')
  const { writeTunnelPrivateFile } = await import('../src/companion/tunnel_shim_config.ts')
  await containerClientMain(`${root}/client/service-bootstrap.json`, { runClient: async service => {
    const { settings, enabled } = service.selection
    requireCheck(enabled, 'activation')
    await requireRestartSafe(settings.lifecycle_file)
    await writeTunnelPrivateFile(settings.profile_file, renderClientProfile(settings).profile)
    const binary = `${settings.package_dir}/bin/tunnel-client`
    const options = { env: { PATH: '/usr/bin:/bin', TMPDIR: settings.temp_dir, HOME: root, ALLOYIUM_COMPANION_LOCAL: '1' },
      stdin: 'ignore', stdout: 'ignore', stderr: 'ignore' } as const
    const doctor = Bun.spawn([binary, 'doctor', '--profile-file', settings.profile_file], options)
    requireCheck(await doctor.exited === 0, 'doctor')
    console.log('The pinned tunnel client accepted the generated profile.')
    const info = `${settings.temp_dir}/proxy-${crypto.randomUUID()}.json`
    await writeLifecycle(settings.lifecycle_file, 'starting')
    const proxy = Bun.spawn([binary, 'dev', 'proxy', '--profile-file', settings.profile_file, '--backend', 'go',
      '--listen', '127.0.0.1:0', '--health-listen-addr', listener, '--url-file', info,
      '--readiness-timeout', '30s', '--duration', '120s'], options)
    try {
      const deadline = Date.now() + 35000
      while (!existsSync(info) && proxy.exitCode === null && Date.now() < deadline) await Bun.sleep(100)
      requireCheck(existsSync(info), 'proxy_start')
      await checkMcp(new URL(JSON.parse(readFileSync(info, 'utf8')).mcp_url))
      await verify()
      await requestDrain(settings.lifecycle_file, settings.lifecycle)
    } finally {
      if (proxy.exitCode === null) proxy.kill('SIGTERM')
      await proxy.exited
      if (existsSync(info)) unlinkSync(info)
    }
    console.log('Companion drained successfully.')
  } })
}

if (import.meta.main) {
  const args = process.argv.slice(2)
  const smoke = args.length === 1 && args[0] === '--offline'
  if (args.length && !smoke) exitServiceFailure(null, 'companion_argument_invalid')
  const timeout = setTimeout(() => exitServiceFailure(null, 'companion_check_timeout'), smoke ? 150000 : 10000)
  try {
    if (smoke) await offline()
    else await verify()
  } catch (error) { exitServiceFailure(error, 'companion_check_failed') }
  clearTimeout(timeout)
  process.exit(0)
}
