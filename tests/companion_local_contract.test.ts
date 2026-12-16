import { expect, test } from 'bun:test'
import { join } from 'node:path'

// Each launch selects its contract once. Exercise the same module initialization
// as separate client, core and authority containers without mutating the test runner.
function probe(local: string, checks: string) {
  const processResult = Bun.spawnSync([process.execPath, '-e', `
    import assert from 'node:assert/strict'
    import { DEPLOYMENT_DEFINITIONS as defs, LOCAL_COMPANION, materializeDeploymentEnv,
      resolveDeploymentContract, ensureRedisDeploymentSentinel } from './deployment_contract.ts'
    const host = hostId => materializeDeploymentEnv({}, {deploymentId:'dev', hostId})
    const core = host('nodeb')
    const authority = host('nodea')
    const resolved = resolveDeploymentContract(core)
    ${checks}
  `], { cwd: join(import.meta.dir, '..'), env: { ALLOYIUM_COMPANION_LOCAL: local } })
  expect(processResult.exitCode, processResult.stderr.toString()).toBe(0)
}

test('Compose authority and isolated Companion use the local fleet with a distinct sentinel', () => {
  probe('1', `
    import { containerCoreEnv } from './src/companion/companion_container.ts'
    assert.equal(LOCAL_COMPANION, true)
    assert.equal(resolved.busId, 'alloyium-compose-v1')
    assert.equal(resolved.effectiveRedisUrl, 'redis://redis:6379')
    assert.equal(resolved.effectiveNatsUrl, 'nats://nats:4222')
    assert.equal(resolved.namespace.A2A_SUBJECT_PREFIX, 'alloyium.a2a.')
    assert.equal(resolved.namespace.A2A_PUBKEY_KEY_PREFIX, 'alloyium:a2a:pubkey:')
    assert.equal(resolved.namespace.A2A_PRESENCE_KEY_PREFIX, 'alloyium:a2a:presence:')
    assert.deepEqual(resolveDeploymentContract(containerCoreEnv({host_id:'nodeb'})).sentinel, resolved.sentinel)
    const issuer = resolveDeploymentContract(authority)
    assert.deepEqual(issuer.sentinel, resolved.sentinel)
    const store = new Map()
    const redis = { get: key => store.get(key), send: (_, [key, value]) => store.set(key,value) }
    await assert.rejects(ensureRedisDeploymentSentinel(redis,resolved,{bootstrapIfMissing:true}), /bootstrap_refused/)
    await ensureRedisDeploymentSentinel(redis,issuer,{bootstrapIfMissing:true})
    await ensureRedisDeploymentSentinel(redis,resolved)
    store.set(resolved.sentinelKey, JSON.stringify({...resolved.sentinel, bus_id:'other'}))
    await assert.rejects(ensureRedisDeploymentSentinel(redis,resolved), /sentinel_mismatch/)
  `)
})

test('Local Companion refuses split endpoints, misplaced bootstraps and managed identities', () => {
  probe('1', `
    import { openTunnelBootstrapValue } from './src/companion/tunnel_bootstrap.ts'
    for (const override of [{NATS_URL:'nats://elsewhere:4222'}, {REDIS_URL:'redis://elsewhere:6379'},
      {ALLOYIUM_BUS_ID:'sample-bus-v1'}, {A2A_STREAM:'other'}]) {
      assert.throws(() => resolveDeploymentContract({...core, ...override}), /mismatch/)
    }
    const bootstrap = {schema:'alloyium.mcp.tunnel.bootstrap.v1', deployment_id:'dev',
      redis_url:resolved.effectiveRedisUrl, subject:'companion-nodeb-1', trust_file:'/trust',
      state_file:'/state', state_key_file:'/key', anchor_file:'/anchor', anchor_key_file:'/anchor-key'}
    for (const override of [{redis_url:'redis://elsewhere:6379'}, {deployment_id:'prod'}]) {
      await assert.rejects(openTunnelBootstrapValue({...bootstrap, ...override}), /tunnel_bootstrap_bus_mismatch/)
    }
    assert.throws(() => materializeDeploymentEnv({}, {deploymentId:'prod',hostId:'nodeb'}), /prod_on_hold/)
  `)
})

test('The existing dev contract remains unchanged without explicit local opt-in', () => {
  probe('0', `
    assert.equal(LOCAL_COMPANION, false)
    assert.equal(resolved.busId, 'sample-bus-v1')
    assert.throws(() => resolveDeploymentContract({...core, NATS_URL:'nats://nats:4222', REDIS_URL:'redis://redis:6379'}), /endpoint_pair_mismatch/)
  `)
})
