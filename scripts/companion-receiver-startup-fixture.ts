import { createServer } from 'node:https'
import { readFile, writeFile } from 'node:fs/promises'
import { randomBytes, randomUUID } from 'node:crypto'
import { stringify } from 'yaml'
import { connect } from 'nats'
import type { RedisClient } from 'bun'
import { A2AInboxStore } from '../src/transport/a2a_inbox_store.ts'
import { DIRECT_ENC_ALG, importEd25519Pub, signEnvelope, verifyEnvelope } from '../src/transport/a2a-channel.ts'
import { DEPLOYMENT_DEFINITIONS } from '../deployment_contract.ts'
import { buildPeerProtocolDescriptor } from '../src/transport/peer_protocol.ts'
import { readLifecycle, requestDrain } from '../src/companion/companion_lifecycle.ts'
import { COMPANION_SEND_SCHEMA } from '../src/companion/companion_send.ts'
import { webhookSignature } from '../src/companion/companion_webhook.ts'
import { sha256, tunnelKeyPrefix, type TunnelPolicy } from '../src/companion/tunnel_policy.ts'
import type { ClientSettings } from '../src/companion/companion_runtime_config.ts'
import { eventsPolicy } from '../tests/fixtures/companion_events_fixture.ts'

const assert = (value: unknown, error: string) => { if (!value) throw new Error(error) }
async function until(check: () => boolean | Promise<boolean>, error: string): Promise<void> {
  const deadline = Date.now() + 10000
  while (!await check()) { if (Date.now() >= deadline) throw new Error(error); await Bun.sleep(10) }
}

/** Real signed JetStream -> actual Docker entrypoint -> pinned client and Rust -> MCP2, plus real TLS webhooks. */
export async function checkDurableReceiver(redis: RedisClient, profile: ClientSettings, policy: TunnelPolicy,
  peerPublicKey: string, publishSource: () => Promise<void>, restartCore: (beforeStart?: () => Promise<void>) => Promise<void>,
  source: { waitForApplied: () => Promise<void>; checkTransition: (probe: () => Promise<void>) => Promise<void> }): Promise<void> {
  const before = structuredClone(policy), namespace = DEPLOYMENT_DEFINITIONS.dev.namespace
  const priorTransport = profile.core.transport_limits
  const producerId = 'receiver-fixture-peer', keys = await crypto.subtle.generateKey('Ed25519', true, ['sign', 'verify']) as CryptoKeyPair
  const producerPublic = Buffer.from(await crypto.subtle.exportKey('raw', keys.publicKey)).toString('base64')
  await redis.set(`${namespace.A2A_PUBKEY_KEY_PREFIX}${producerId}`, producerPublic)
  await redis.set(`${namespace.A2A_PRESENCE_KEY_PREFIX}${producerId}`, JSON.stringify({ last_seen: Date.now(), version: 'fixture' }))
  await redis.set(`${namespace.A2A_PEER_PROTOCOL_KEY_PREFIX}${producerId}`, JSON.stringify(buildPeerProtocolDescriptor({ agentId: producerId,
    features: ['a2a.envelope.v1', 'a2a.direct.jetstream.v1', 'a2a.sign.ed25519.v1'], runtime: { kind: 'fixture', host: 'nodeb', pid: 1, mcp_path: 'fixture' },
    maxSendBytes: 65536, startedAt: new Date().toISOString(), lastSeen: new Date().toISOString(), ttlS: 600 })))
  const nc = await connect({ servers: DEPLOYMENT_DEFINITIONS.dev.natsUrl }), js = nc.jetstream(), inboxPath = `${profile.core.private_dir}/core/a2a-inbox.sqlite3`
  const published = async (id: string, body: string, type = 'msg', corr?: string) => {
    const envelope: any = { v: 1, id, from: producerId, to: profile.peer_id, type, ts: new Date().toISOString(), body, alg: 'ed25519', ...(corr ? { corr } : {}) }
    envelope.sig = await signEnvelope(envelope, 'ed25519', keys.privateKey)
    return js.publish(`${namespace.A2A_SUBJECT_PREFIX}agent.${profile.peer_id}.inbox`, Buffer.from(JSON.stringify(envelope)))
  }
  const persisted = (id: string) => {
    const database = new A2AInboxStore(inboxPath)
    try { return database.read(profile.peer_id, id) } finally { database.close() }
  }
  const secret = `whsec_${randomBytes(32).toString('base64')}`, packets: any[] = []
  const callback = createServer({ key: await readFile('/fixture-output/callback.key'), cert: await readFile('/fixture-output/callback.crt') }, async (request, response) => {
    const chunks: Buffer[] = []; for await (const chunk of request) chunks.push(Buffer.from(chunk))
    const body = Buffer.concat(chunks).toString('utf8'), value = JSON.parse(body), id = String(request.headers['webhook-id'])
    assert(String(request.headers['webhook-signature']).split(' ').includes(webhookSignature(secret, id, Number(request.headers['webhook-timestamp']), body)), 'fixture_webhook_signature')
    packets.push(value); response.writeHead(200, { 'Content-Type': 'application/json' })
    response.end(JSON.stringify(value.type === 'verification' ? { challenge: value.challenge } : {}))
  })
  await new Promise<void>(resolve => callback.listen(0, '104.18.1.1', resolve))
  const callbackUrl = `https://104.18.1.1:${(callback.address() as any).port}/callback`
  const queue: any[] = [], replies = new Map<string, any>()
  const control = Bun.serve({ hostname: '127.0.0.1', port: 0, async fetch(request) {
    assert(request.headers.get('authorization') === 'Bearer fixture-control-access', 'fixture_control_auth')
    const path = new URL(request.url).pathname
    if (path.endsWith('/poll')) { if (!queue.length) await Bun.sleep(10); return Response.json({ commands: queue.splice(0, 1) }) }
    if (path.endsWith('/response')) { const value: any = await request.json(); replies.set(value.request_id, value); return Response.json({ ok: true }) }
    return Response.json({ id: 'tunnel_aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa', name: 'fixture' })
  } })
  const client = '/fixture-output/tunnel-client', pin = JSON.parse(await readFile('/app/config/companion-upstream-pin.json', 'utf8'))
  assert(sha256(await readFile(client)) === pin.executable_sha256, 'fixture_actual_client_pin')
  const access = `${profile.core.private_dir}/client/receiver-control`, config = `${profile.core.private_dir}/client/receiver-profile.yaml`
  await writeFile(access, 'fixture-control-access', { mode: 0o600 })
  await writeFile(config, stringify({ config_version: 1, control_plane: { base_url: control.url.origin,
    tunnel_id: 'tunnel_aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa', api_key: `file:${access}`, max_inflight_requests: 2, poll_timeout: '1s', poll_deadline_guardrail: '1s' },
    mcp: { commands: [{ channel: 'main', command: `${profile.package_dir}/bin/tunnel-stdio --bootstrap ${profile.bootstrap_file} --lifecycle-file ${profile.lifecycle_file}` }],
      stdio_send_initialized_notification: false, connection_max_ttl: '5m', max_concurrent_requests: 2 },
    health: { listen_addr: '127.0.0.1:0' }, process: { pid_file: `${profile.core.private_dir}/client/receiver-client.pid` },
    log: { level: 'error', format: 'json' }, admin_ui: { allow_remote: false, open_browser: false } }), { mode: 0o600 })
  let child: ReturnType<typeof Bun.spawn> | undefined, serial = 0, stage = 'initial-read'
  const publish = async () => {
    await publishSource()
    // Publication precedes the bridge's fresh capsule. Synchronize the fixture with verified authority.
    if (child && policy.enabled) await source.waitForApplied()
  }
  const startClient = () => { child = Bun.spawn([client, 'run', '--profile-file', config], { stdin: 'ignore', stdout: 'ignore',
    stderr: Bun.file('/fixture-output/receiver-client.err'), env: { HOME: `${profile.core.private_dir}/client`, TMPDIR: profile.temp_dir, PATH: '/usr/bin:/bin' } }) }
  const rpc = async (method: string, params: Record<string, unknown> = {}, expectedError?: string) => {
    const id = `receiver-${++serial}`
    const arguments_ = params.arguments as Record<string, unknown> | undefined
    const metadata = { event: 'fixture_receiver_rpc', stage, id, method, tool: params.name,
      action: method === 'tools/call' ? arguments_?.action : undefined }
    console.log(JSON.stringify(metadata))
    queue.push({ request_id: id, command_type: 'jsonrpc', channel: 'main', shard_token: 'receiver', created_at: new Date().toISOString(), headers: {},
      jsonrpc: { jsonrpc: '2.0', id, method, params: { ...params, _meta: { 'io.modelcontextprotocol/protocolVersion': '2026-07-28',
        'io.modelcontextprotocol/clientCapabilities': {} } } }, response_timeout: '5s' })
    await until(() => replies.has(id), `fixture_actual_tunnel_timeout:${method}`)
    const result = replies.get(id).resp_json
    if (expectedError) {
      assert(result?.error?.message === expectedError && result?.result === undefined, 'fixture_source_transition_not_refused')
      console.log(JSON.stringify({ ...metadata, expected_error: expectedError, code: result.error.code }))
      return
    }
    assert(!result?.error, `fixture_actual_tunnel_error:${JSON.stringify({ ...metadata, code: result?.error?.code,
      error: /^[a-z0-9_]+$/.test(result?.error?.message ?? '') ? result.error.message : 'remote_error' })}`)
    return result.result
  }
  const tool = async (arguments_: Record<string, unknown>) => {
    const result = await rpc('tools/call', { name: 'a2a-inbox-messages', arguments: arguments_ })
    assert(!result.isError, 'fixture_actual_inbox_error'); return JSON.parse(result.content[0].text)
  }
  const disconnect = async () => {
    await requestDrain(profile.lifecycle_file, profile.lifecycle)
    child?.kill('SIGTERM'); if (child) await child.exited
    assert(await readLifecycle(profile.lifecycle_file) === 'drained', 'fixture_actual_client_disconnect')
    child = undefined
  }
  try {
    profile.core.transport_limits = { max_send_bytes: 12288 }
    policy.tools.push({ name: 'a2a-inbox-messages' }, { name: 'a2a_send' }); policy.writes_enabled = true
    policy.peer_scope = { mode: 'registered-dev-fleet', deployment_id: 'dev', bus_id: policy.bus_id }
    policy.send = { recipients: [], message_types: ['msg', 'request', 'reply'], body_schema: COMPANION_SEND_SCHEMA, body_max_bytes: 4096, body_fields: {},
      delegation: { schema: 'alloyium.mcp.tunnel.send-delegation.v1', owner_peer_id: policy.peer_id, delegation_actor: policy.peer_id } }
    policy.events = { ...eventsPolicy().events!, default_ttl_ms: 120000, max_ttl_ms: 300000 }
    await publish()
    assert(await redis.get(`${namespace.A2A_PRESENCE_KEY_PREFIX}${profile.peer_id}`), 'fixture_owning_receiver_presence')
    const completeBody = 'Signed NATS body. token=operator-authorized-result. Unicode: résumé.'
    await published('before-client', completeBody, 'reply', 'native-request')
    await until(() => !!persisted('before-client'), 'fixture_signed_ingress_before_client')
    startClient()
    assert((await rpc('server/discover')).capabilities.events, 'fixture_actual_mcp2_events')
    assert((await tool({ action: 'read', id: 'before-client' })).message.body === completeBody, 'fixture_actual_full_body')
    assert((await tool({ action: 'read', id: 'before-client' })).message.corr === 'native-request', 'fixture_actual_correlation')
    assert((await tool({ action: 'read', id: 'before-client' })).message.handled === false, 'fixture_actual_read_retention')
    stage = 'signed-source-transition'
    await source.checkTransition(async () => { await rpc('tools/call', { name: 'a2a-inbox-messages',
      arguments: { action: 'read', id: 'before-client' } }, 'tunnel_config_unavailable') })
    stage = 'verified-source-recovery'
    assert((await tool({ action: 'read', id: 'before-client' })).message.body === completeBody, 'fixture_source_recovery_body')
    await rpc('events/subscribe', { name: 'a2a.message.received', arguments: {}, delivery: { mode: 'webhook', url: callbackUrl, secret }, cursor: null })
    stage = 'signed-direct-self-roundtrip'
    const selfMessages: Array<{ id: string; body: string; type: string; corr?: string }> = []
    let selfRequestId: string | undefined
    const selfManager = await nc.jetstreamManager()
    for (const type of ['msg', 'request', 'reply']) {
      const operationId = randomUUID(), body = `${completeBody} Self ${type}.`
      const args = { to: profile.peer_id, type, message: body, operation_id: operationId, request_mode: 'raw',
        thread: 'self-roundtrip', direct_encryption: 'required', ...(type === 'reply' ? { corr: selfRequestId } : {}) }
      const sent = await rpc('tools/call', { name: 'a2a_send', arguments: args })
      assert(!sent.isError, `fixture_actual_self_${type}_send`)
      const receipt = JSON.parse(sent.content[0].text)
      assert(receipt.ok && receipt.sender === profile.peer_id && receipt.to === profile.peer_id
        && receipt.operation_id === operationId && receipt.publication === 'durable', 'fixture_actual_self_receipt_binding')
      const envelope = JSON.parse(Buffer.from((await selfManager.streams.getMessage(namespace.A2A_STREAM, { seq: receipt.sequence })).data).toString('utf8'))
      assert(envelope.from === profile.peer_id && envelope.to === profile.peer_id && envelope.type === type
        && envelope.enc?.alg === DIRECT_ENC_ALG && envelope.body !== body && envelope.thread === 'self-roundtrip'
        && (type !== 'reply' || envelope.corr === selfRequestId)
        && await verifyEnvelope(envelope, await importEd25519Pub(Buffer.from(peerPublicKey, 'base64')), 'ed25519'), 'fixture_actual_self_signature_and_body')
      await until(() => !!persisted(receipt.id), 'fixture_actual_self_durable_receiver')
      const retained = (await tool({ action: 'read', id: receipt.id })).message
      assert(retained.from === profile.peer_id && retained.to === profile.peer_id && retained.type === type
        && retained.body === body && (type !== 'reply' || retained.corr === selfRequestId), 'fixture_actual_self_inbox_roundtrip')
      const replay = await rpc('tools/call', { name: 'a2a_send', arguments: args })
      assert(replay.isError && JSON.parse(replay.content[0].text).error === 'tunnel_send_operation_consumed', 'fixture_actual_self_uuid_replay')
      selfMessages.push({ id: receipt.id, body, type, ...(type === 'reply' ? { corr: selfRequestId } : {}) })
      if (type === 'request') selfRequestId = receipt.id
    }
    const invalidOperationId = randomUUID(), invalid = { to: profile.peer_id, type: 'msg', message: completeBody,
      operation_id: invalidOperationId, ttl_ms: 8 * 24 * 3600 * 1000 }
    const nativeFailure = await rpc('tools/call', { name: 'a2a_send', arguments: invalid })
    const failure = JSON.parse(nativeFailure.content[0].text)
    assert(nativeFailure.isError && failure.error === 'tunnel_native_send_bad_ttl'
      && !JSON.stringify(failure).includes(completeBody), 'fixture_actual_sanitized_native_send_error')
    const failedKey = `${tunnelKeyPrefix(policy.deployment_id)}send-operation:${profile.peer_id}:${invalidOperationId}`
    const failedFence = await redis.get(failedKey)
    assert(failedFence, 'fixture_actual_failed_operation_fence')
    const failedReplay = await rpc('tools/call', { name: 'a2a_send', arguments: { ...invalid, ttl_ms: 1000 } })
    assert(failedReplay.isError && JSON.parse(failedReplay.content[0].text).error === 'tunnel_send_operation_consumed'
      && await redis.get(failedKey) === failedFence, 'fixture_actual_failed_uuid_retained')
    stage = 'external-request-through-bus'
    await published('request-through-bus', 'Reply to this signed request.', 'request')
    await until(() => packets.some(packet => packet.data?.id === 'request-through-bus'), 'fixture_actual_signed_webhook_delivery')
    const corePid = JSON.parse(await redis.get(`${namespace.A2A_PEER_PROTOCOL_KEY_PREFIX}${profile.core.agent_id}`) ?? '{}').runtime?.pid
    const receiverToken = JSON.parse(await redis.get(`${namespace.A2A_PRESENCE_KEY_PREFIX}${profile.peer_id}`) ?? '{}').token
    assert(corePid && receiverToken, 'fixture_receiver_identity_evidence_missing')
    const tuning = { ...profile.core.receiver! }
    stage = 'live-tuning-read'
    profile.core.receiver!.nak_backoff_ms = 26; profile.core.receiver!.key_cache_ttl_sec = 1
    await publish()
    await published('after-live-receiver-tuning', completeBody)
    await until(() => !!persisted('after-live-receiver-tuning'), 'fixture_live_receiver_tuning_blocked_ingress')
    assert((await tool({ action: 'read', id: 'after-live-receiver-tuning' })).message.body === completeBody, 'fixture_live_receiver_tuning_body')
    assert(JSON.parse(await redis.get(`${namespace.A2A_PEER_PROTOCOL_KEY_PREFIX}${profile.core.agent_id}`) ?? '{}').runtime?.pid === corePid,
      'fixture_live_receiver_tuning_restarted_core')
    assert(JSON.parse(await redis.get(`${namespace.A2A_PRESENCE_KEY_PREFIX}${profile.peer_id}`) ?? '{}').token === receiverToken,
      'fixture_live_receiver_tuning_replaced_receiver')
    Object.assign(profile.core.receiver!, tuning); await publish(); stage = 'restored-tuning-reply'
    const sent = await rpc('tools/call', { name: 'a2a_send', arguments: { to: producerId, type: 'reply', corr: 'request-through-bus',
      message: 'The receiver read the request.', operation_id: randomUUID() } })
    assert(!sent.isError, 'fixture_actual_correlated_reply')
    const receipt = JSON.parse(sent.content[0].text), manager = await nc.jetstreamManager()
    const envelope = JSON.parse(Buffer.from((await manager.streams.getMessage(namespace.A2A_STREAM, { seq: receipt.sequence })).data).toString('utf8'))
    assert(envelope.from === profile.peer_id && envelope.type === 'reply' && envelope.corr === 'request-through-bus'
      && await verifyEnvelope(envelope, await importEd25519Pub(Buffer.from(peerPublicKey, 'base64')), 'ed25519'), 'fixture_actual_reply_signature')
    await disconnect()
    await published('while-client-offline', completeBody)
    await until(() => !!persisted('while-client-offline'), 'fixture_receiver_depends_on_client')
    await until(() => packets.some(packet => packet.data?.id === 'while-client-offline'), 'fixture_events_depends_on_client')
    stage = 'client-reconnect'; startClient(); await rpc('server/discover')
    assert((await tool({ action: 'read', id: 'while-client-offline' })).message.body === completeBody, 'fixture_actual_reconnect_history')
    await tool({ action: 'ack', id: 'while-client-offline' })
    assert((await tool({ action: 'read', id: 'while-client-offline' })).message.handled === true, 'fixture_actual_ack_retains_body')
    await redis.del(`${namespace.A2A_PUBKEY_KEY_PREFIX}${producerId}`)
    const rejected = await published('revoked-sender', completeBody)
    await until(async () => (await manager.consumers.info(namespace.A2A_STREAM, `claude-a2a-${profile.peer_id}`)).ack_floor.stream_seq >= rejected.seq, 'fixture_revoked_sender_not_processed')
    assert(!persisted('revoked-sender'), 'fixture_revoked_sender_persisted')
    await redis.set(`${namespace.A2A_PUBKEY_KEY_PREFIX}${producerId}`, producerPublic)
    policy.enabled = false; await publish()
    await published('while-peer-revoked', completeBody)
    await Bun.sleep(100)
    assert(!persisted('while-peer-revoked'), 'fixture_revoked_peer_persisted')
    policy.enabled = true; await publish()
    await until(() => !!persisted('while-peer-revoked'), 'fixture_revoked_backlog_lost')
    stage = 'consumer-upgrade-restart'
    const durable = `claude-a2a-${profile.peer_id}`
    let retainedFloor: { consumer_seq: number; stream_seq: number } | undefined
    let retainedCreated: string | undefined
    await disconnect(); await restartCore(async () => {
      await manager.consumers.update(namespace.A2A_STREAM, durable, { max_deliver: 5 })
      const existing = await manager.consumers.info(namespace.A2A_STREAM, durable)
      assert(existing.config.max_deliver === 5, 'fixture_finite_consumer_not_applied')
      retainedFloor = { ...existing.ack_floor }
      retainedCreated = existing.created
      await published('retained-during-consumer-upgrade', completeBody)
      const retained = await manager.consumers.info(namespace.A2A_STREAM, durable)
      assert(retained.num_pending > 0 && retained.ack_floor.stream_seq === retainedFloor.stream_seq,
        'fixture_consumer_upgrade_backlog_missing')
    })
    const upgraded = await manager.consumers.info(namespace.A2A_STREAM, durable)
    assert(upgraded.created === retainedCreated && upgraded.config.max_deliver === -1 && upgraded.ack_floor.stream_seq >= retainedFloor!.stream_seq
      && upgraded.ack_floor.consumer_seq >= retainedFloor!.consumer_seq, 'fixture_consumer_upgrade_reset_cursor')
    await until(() => !!persisted('retained-during-consumer-upgrade'), 'fixture_consumer_upgrade_lost_backlog')
    await published('after-core-restart', completeBody)
    await until(() => !!persisted('after-core-restart'), 'fixture_restart_receiver_missing')
    startClient(); await rpc('server/discover')
    assert((await tool({ action: 'read', id: 'retained-during-consumer-upgrade' })).message.body === completeBody,
      'fixture_actual_consumer_upgrade_body')
    assert((await tool({ action: 'read', id: 'while-client-offline' })).message.handled === true, 'fixture_restart_ack_lost')
    assert((await tool({ action: 'read', id: 'before-client' })).message.body === completeBody, 'fixture_restart_history_lost')
    for (const self of selfMessages) {
      const retained = (await tool({ action: 'read', id: self.id })).message
      assert(retained.body === self.body && retained.type === self.type && (self.type !== 'reply' || retained.corr === self.corr),
        'fixture_actual_self_restart_retention')
    }
    assert(await redis.get(failedKey) === failedFence, 'fixture_actual_failed_uuid_restart_retention')
    await until(() => packets.some(packet => packet.data?.id === 'after-core-restart'), 'fixture_restart_subscription_lost')
    await rpc('events/unsubscribe', { name: 'a2a.message.received', arguments: {}, delivery: { mode: 'webhook', url: callbackUrl } })
    await disconnect()
    console.log(JSON.stringify({ actual_docker_entrypoint_receiver: true, actual_pinned_client_mcp2: true, signed_nats_ingress: true,
      verified_tls_webhooks: true, live_receiver_tuning_without_restart: true, disconnect_receiver: true, complete_body: true, correlation_and_signed_reply: true,
      explicit_ack_retained: true, sender_revocation: true, owner_revocation_backlog: true, in_place_consumer_upgrade_retained_backlog: true,
      signed_source_transition_refused_and_recovered: true, core_restart_history_and_subscription: true,
      signed_direct_self_msg_request_reply: true, pinned_client_self_inbox_roundtrip: true,
      encrypted_self_wire_and_complete_inbox_body: true, self_restart_retention: true,
      sanitized_native_send_error: true, failed_operation_uuid_retained: true }))
  } finally {
    if (child) { try { await disconnect() } catch { child.kill('SIGTERM'); await child.exited } }
    control.stop(true); callback.close(); await nc.close()
    delete policy.events; delete policy.peer_scope; Object.assign(policy, before)
    if (priorTransport) profile.core.transport_limits = priorTransport; else delete profile.core.transport_limits
    await publish()
  }
}
