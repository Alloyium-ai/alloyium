import { expect, test } from 'bun:test'
import { join } from 'node:path'
import { randomBytes, randomUUID } from 'node:crypto'
import { parse } from 'yaml'
import { buildCompanionProfile, PEER_ID, ROOT, SOCKET } from '../portable/companion-profile.ts'
import { clientProjectionSchema, renderClientProfile } from '../src/companion/companion_runtime_config.ts'
import { tunnelShimSettingsSchema } from '../src/companion/tunnel_shim_config.ts'
import { tunnelPolicySchema, sha256 } from '../src/companion/tunnel_policy.ts'
import { validateRuntimeConfigPublication } from '../src/runtime/runtime_config_plane.ts'

function inputs() {
  return {
    peerPublicKeyB64: randomBytes(32).toString('base64'),
    revision: 1, recordedAt: new Date().toISOString(), requestId: randomUUID(),
    source: randomBytes(20).toString('hex'), peers: ['a2a-portal', 'code-reviewer'],
    tunnelId: 'tunnel_' + randomBytes(16).toString('hex'), digest: randomBytes(32).toString('hex'),
  }
}

test('the operator grant, enrollment, installer and shim bind to one identity and revision', () => {
  const input = inputs()
  const { profile, enrollment, snapshot } = buildCompanionProfile(input)
  expect(validateRuntimeConfigPublication(snapshot)).toEqual([])
  expect(snapshot.parent_revision).toBeNull()
  expect(snapshot.publication.request_id).toBe(input.requestId)
  const update = buildCompanionProfile({ ...input, revision: 2, peers: ['updated'] })
  expect(update.enrollment).toEqual(enrollment)
  expect(update.snapshot.parent_revision).toBe(1)
  expect(enrollment.public_key_sha256).toBe(sha256(Buffer.from(input.peerPublicKeyB64, 'base64')))
  expect(snapshot.config.every(e => e.target_pattern === PEER_ID && e.subject_pattern === PEER_ID)).toBe(true)
  const config = Object.fromEntries(snapshot.config.map(e => [e.key, e.value]))
  expect(clientProjectionSchema.parse(config['mcp.tunnel.client'])).toEqual(profile)
  const policy = tunnelPolicySchema.parse(config['mcp.tunnel.policy'])
  expect(policy.peer_ids).toEqual(input.peers)
  expect(policy.peer_id).toBe(enrollment.peer_id)
  expect(policy.public_key_sha256.replaceAll(':', '')).toBe(enrollment.public_key_sha256)
  const shim = tunnelShimSettingsSchema.parse(config['mcp.tunnel.shim'])
  expect(shim.core_sock).toBe(SOCKET + '/core.sock')
  expect(shim.access_file).toBe(profile.core.receiver!.signing_key_file)
  expect(shim.artifact.path).toBe(profile.package_dir + '/bin/a2a-shim')
  expect(shim.artifact.sha256_fingerprint.replaceAll(':', '')).toBe(input.digest)
  expect(JSON.stringify(snapshot)).not.toContain(input.tunnelId)
  const yaml = parse(renderClientProfile(profile).profile)
  expect(yaml.control_plane.base_url).toBe('https://api.openai.com')
  expect(yaml.control_plane.api_key).toBe('file:' + ROOT + '/client/access/runtime-access')
  expect(yaml.control_plane.tunnel_id).toBe(input.tunnelId)
  expect(yaml.health.listen_addr).toBe('127.0.0.1:18889')
  expect(yaml.mcp.commands).toEqual([{ channel: 'main',
    command: profile.package_dir + '/bin/tunnel-stdio --bootstrap ' + profile.bootstrap_file + ' --lifecycle-file ' + profile.lifecycle_file }])
})

test('valid source revisions always produce publishable shim metadata', () => {
  // These Git prefixes can decode as binary when inspected as standalone configuration strings.
  for (const prefix of ['f4a784a2bf6b', 'ea25b31d5a80']) {
    const source = prefix.padEnd(40, '0')
    const { snapshot } = buildCompanionProfile({ ...inputs(), source })
    expect(validateRuntimeConfigPublication(snapshot)).toEqual([])
    const shim = tunnelShimSettingsSchema.parse(snapshot.config.find(e => e.key === 'mcp.tunnel.shim')!.value)
    expect(shim.proto.app.version.replaceAll(':', '')).toBe(prefix)
    expect(shim.artifact.path).toBe(`/opt/alloyium/companion/${source}/bin/a2a-shim`)
  }
})

test('empty, duplicate, malformed and wildcard peers never expand the grant', () => {
  const input = inputs()
  for (const peers of [[], [''], ['*'], ['a2a-*'], ['a', 'a'], ['alpha', 'beta\nother'],
    ['any.topics'], ['a'.repeat(65)], Array.from({length: 65}, (_, i) => 'agent-' + i)]) {
    expect(() => buildCompanionProfile({ ...input, peers })).toThrow()
  }
  for (const change of [{ source: '../invalid' }, { revision: 0 }, { digest: 'invalid' },
    { peerPublicKeyB64: 'invalid' }, { tunnelId: 'tunnel_invalid' }]) {
    expect(() => buildCompanionProfile({ ...input, ...change })).toThrow()
  }
})

test('only the local deployment accepts a signed discovery grant without managed review', () => {
  for (const local of ['0', '1']) {
    const result = Bun.spawnSync([process.execPath, '-e', `
      import assert from 'node:assert/strict'
      import { buildCompanionProfile } from './portable/companion-profile.ts'
      import { companionActivationAllowed } from './src/companion/companion_discovery.ts'
      import { validateCompanionCoreProfile, validateCompanionPolicyScope } from './src/companion/companion_core_runtime_config.ts'
      import { containerCoreBootstrap } from './src/companion/companion_container.ts'
      import { peerArgument } from './src/companion/companion_fleet_policy.ts'
      const { profile, enrollment, snapshot } = buildCompanionProfile(${JSON.stringify(inputs())})
      const policy = snapshot.config.find(entry => entry.key === 'mcp.tunnel.policy').value
      assert.equal(policy.review_evidence, null)
      assert.deepEqual(policy.tools.map(t => t.name), ['a2a_peers','a2a_peer_detail','a2a_peer_capabilities'])
      assert.equal(peerArgument(policy).safeParse('unlisted').success, false)
      assert.equal(peerArgument(policy).safeParse('a2a-portal').success, true)
      const validate = () => validateCompanionCoreProfile(containerCoreBootstrap(profile), profile,
        { value: policy, revision: 1, sha256: 'test' }, enrollment)
      if (process.env.ALLOYIUM_COMPANION_LOCAL === '1') {
        validate()
        for (const edit of [
          { peer_scope: { mode: 'registered-dev-fleet', deployment_id: 'dev', bus_id: policy.bus_id } },
          { peer_ids: [] }, { peer_ids: ['*'] }, { deployment_id: 'prod' }, { bus_id: 'other' },
          { audit: {...policy.audit, read_failure:'allow-redacted-read'} }, { writes_enabled: true },
          { tools: [...policy.tools, {name:'a2a-inbox-messages'}] },
          { tools: [...policy.tools, {name:'a2a_send'}] },
          { resources: [{uri:'a2a://peer/a2a-portal', peer_id:'a2a-portal', name:'one'}] },
          { peer_export_fields: [...policy.peer_export_fields, 'name'] },
          { review_evidence: {} }, { unknown: true },
        ]) {
          assert.equal(companionActivationAllowed({...policy, ...edit}), false)
          assert.throws(() => validateCompanionPolicyScope({...policy, ...edit}))
        }
      } else {
        assert.throws(validate, /companion_core_scope/)
      }
    `], { cwd: join(import.meta.dir, '..'), env: { ALLOYIUM_COMPANION_LOCAL: local } })
    expect(result.exitCode, result.stderr.toString()).toBe(0)
  }
})

test('messaging requires three independent review fingerprints and exact recipients', () => {
  const input = inputs()
  const fingerprint = () => randomBytes(32).toString('hex').match(/../g)!.join(':')
  const reviews = { code_review: fingerprint(), security_review: fingerprint(), qa: fingerprint() }
  for (const invalid of [null, [], '', { ...reviews, security_review: undefined },
    { ...reviews, qa: 'approved' }, { ...reviews, qa: reviews.security_review }, { ...reviews, other: true }]) {
    expect(() => buildCompanionProfile({ ...input, reviews: invalid })).toThrow()
  }
  const reviewed = buildCompanionProfile({ ...input, reviews })
  expect(reviewed.enrollment).toEqual(buildCompanionProfile({ ...input, reviews: {} }).enrollment)
  expect(reviewed.profile.core.transport_limits?.max_send_bytes).toBe(16384)
  expect(validateRuntimeConfigPublication(reviewed.snapshot)).toEqual([])
  const result = Bun.spawnSync([process.execPath, '-e', `
    import assert from 'node:assert/strict'
    import { buildCompanionProfile } from './portable/companion-profile.ts'
    import { validateCompanionPolicyScope } from './src/companion/companion_core_runtime_config.ts'
    import { validateCompanionMessage } from './src/companion/companion_send.ts'
    const { snapshot } = buildCompanionProfile(${JSON.stringify({ ...input, reviews })})
    const policy = snapshot.config.find(entry => entry.key === 'mcp.tunnel.policy').value
    validateCompanionPolicyScope(policy)
    assert.deepEqual(policy.send.recipients, policy.peer_ids)
    assert.equal(policy.peer_scope, undefined)
    const message = { type:'msg', to:'code-reviewer', message:'status', operation_id:crypto.randomUUID() }
    validateCompanionMessage(message, policy)
    for (const override of [{ to:'outside' }, { to:'*' }, { operation_id:undefined }, { type:'reply' },
      { message:'é'.repeat(2049) }]) {
      assert.throws(() => validateCompanionMessage({...message, ...override}, policy))
    }
    for (const override of [
      { send:{ ...policy.send, recipients:['outside'] } },
      { review_evidence:{ ...policy.review_evidence, qa:policy.review_evidence.code_review } },
      { review_evidence:null },
      { peer_scope:{ mode:'registered-dev-fleet', deployment_id:'dev', bus_id:policy.bus_id } },
      { limits:{ ...policy.limits, max_inflight:1000 } },
    ]) assert.throws(() => validateCompanionPolicyScope({...policy, ...override}))
  `], { cwd: join(import.meta.dir, '..'), env: { ALLOYIUM_COMPANION_LOCAL: '1' } })
  expect(result.exitCode, result.stderr.toString()).toBe(0)
})

test('inbox filtering precedes pagination, reads and acknowledgement', async () => {
  const { A2AChannel } = await import('../src/transport/a2a-channel.ts')
  const { A2AInboxStore } = await import('../src/transport/a2a_inbox_store.ts')
  const store = new A2AInboxStore()
  const channel = new A2AChannel(async () => {}, { agentId: PEER_ID, inboxStore: store, enabled: false })
  ;(channel as any).started = true
  const signal = new AbortController().signal
  const allowed = { signal, inboxSenders: ['code-reviewer'], beforePublish: async () => {} }
  const invoke = async (args: Record<string, unknown>) => JSON.parse((await channel.callTool(
    'a2a-inbox-messages', args, allowed)).content[0].text)
  try {
    for (const [id, from] of [['1', 'code-reviewer'], ['2', 'outside']] as const) {
      store.store({ recipient: PEER_ID, envelope: { id, from, to: PEER_ID, type: 'msg', body: from,
        ts: new Date().toISOString() } })
    }
    expect((await invoke({ action: 'list', limit: 1 })).messages.map((m: any) => m.from)).toEqual(['code-reviewer'])
    expect((await invoke({ action: 'wait', from: 'outside', timeout_ms: 1 })).messages).toEqual([])
    expect((await invoke({ action: 'read', id: '2' })).ok).toBe(false)
    expect((await invoke({ action: 'ack', id: '2', inboxSenders: ['outside'] })).ok).toBe(false)
    expect(store.read(PEER_ID, '2')?.handled).toBe(0)
    expect(store.list({ recipient: PEER_ID, allowedSenders: [] }).messages).toEqual([])
    await expect(channel.callTool('a2a-inbox-messages', { action: 'ack', id: '1' }, {
      ...allowed, beforePublish: async () => { throw new Error('revoked') } })).rejects.toThrow('revoked')
    expect(store.read(PEER_ID, '1')?.handled).toBe(0)
    expect((await invoke({ action: 'ack', id: '1' })).message.handled).toBe(true)
  } finally {
    await channel.stop()
    store.close()
  }
})
