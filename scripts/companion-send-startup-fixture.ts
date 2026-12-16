import { fixtureInboxPublications } from '../tests/fixtures/companion_bus_evidence.ts'
import type { RedisClient } from 'bun'
import { randomUUID } from 'node:crypto'
import { connect } from 'nats'
import { buildPeerProtocolDescriptor } from '../src/transport/peer_protocol.ts'
import { verifyEnvelope, importEd25519Pub } from '../src/transport/a2a-channel.ts'
import { DEPLOYMENT_DEFINITIONS } from '../deployment_contract.ts'
import { COMPANION_SEND_SCHEMA } from '../src/companion/companion_send.ts'
import { COMPANION_INITIAL_SEND_RECIPIENTS } from '../tests/fixtures/companion_send_targets.ts'
import type { TunnelPolicy } from '../src/companion/tunnel_policy.ts'
import type { ClientSettings } from '../src/companion/companion_runtime_config.ts'
import { checkDedicatedTransport } from './companion-transport-startup-fixture.ts'

const assert = (value: unknown, code: string) => { if (!value) throw new Error(code) }
const decoded = (reply: any) => JSON.parse(reply.result.content[0].text)

/** The parent verifies network-none topology before this helper can run. */
export async function checkScopedSender(redis: RedisClient, policy: TunnelPolicy, profile: ClientSettings, peerPublicKey: string,
  call: (method: string, params: unknown) => Promise<any>, publishAndApply: (transportOverride?: { max_send_bytes: number } | null) => Promise<void>,
  cancellationProbe: (input: Record<string, unknown>) => Promise<void>, serviceProbe: (denied?: boolean) => Promise<void>,
  sourceProof: (fresh: boolean) => Promise<void>): Promise<void> {
  const prior = structuredClone(policy)
  const priorTransport = profile.core.transport_limits
  profile.core.transport_limits = { max_send_bytes: 12288 }
  policy.tools.push({ name: 'a2a_send' }); policy.writes_enabled = true
  policy.send = { recipients: [...COMPANION_INITIAL_SEND_RECIPIENTS], message_types: ['msg', 'request'], body_schema: COMPANION_SEND_SCHEMA,
    body_max_bytes: 4096, body_fields: {}, delegation: { schema: 'alloyium.mcp.tunnel.send-delegation.v1',
      owner_peer_id: policy.peer_id, delegation_actor: policy.peer_id } }
  const namespace = DEPLOYMENT_DEFINITIONS.dev.namespace
  const features = ['a2a.envelope.v1', 'a2a.direct.jetstream.v1', 'a2a.sign.ed25519.v1']
  const date = new Date().toISOString()
  for (const target of COMPANION_INITIAL_SEND_RECIPIENTS) {
    const descriptor = buildPeerProtocolDescriptor({ agentId: target,
      features: [...features, target === 'agent-1' ? 'codex.realtime-session.v1' : 'shim.delivered.v1'],
      runtime: { kind: 'fixture', mcp_path: 'fixture', host: 'nodeb', pid: 1 },
      maxSendBytes: 65536, startedAt: date, lastSeen: date, ttlS: 600 })
    await redis.set(`${namespace.A2A_PEER_PROTOCOL_KEY_PREFIX}${target}`, JSON.stringify(descriptor))
    await redis.set(`${namespace.A2A_PRESENCE_KEY_PREFIX}${target}`, JSON.stringify({ last_seen: Date.now(), execution_policy: {
      schema: 'alloyium.worker.execution-policy.v1', provider: 'codex',
      admission: { ready: true, cwd_source: 'gateway-default', reason: 'ready', default_state: 'one', cwd_ref: 'cwd-' + 'a'.repeat(32) } } }))
  }
  const nc = await connect({ servers: DEPLOYMENT_DEFINITIONS.dev.natsUrl })
  try {
    await publishAndApply()
    const catalog = await call('tools/list', {})
    assert(catalog.result.tools.map((tool: any) => tool.name).sort().join(',') === 'a2a_peer_capabilities,a2a_peer_detail,a2a_peers,a2a_send', 'fixture_sender_catalog')
    const manager = await nc.jetstreamManager(), verifyKey = await importEd25519Pub(Buffer.from(peerPublicKey, 'base64'))
    const stream = namespace.A2A_STREAM, before = await fixtureInboxPublications(manager, stream, namespace.A2A_SUBJECT_PREFIX)
    const envelopeIds: string[] = []
    for (const to of COMPANION_INITIAL_SEND_RECIPIENTS) for (const type of ['msg', 'request']) {
      const input = { to, type, message: 'Fixture status check.', operation_id: randomUUID() }
      const reply = await call('tools/call', { name: 'a2a_send', arguments: input })
      if (reply.error || reply.result?.isError) console.error(JSON.stringify({ sender_fixture_refusal: { to, type }, reply }))
      assert(!reply.error && !reply.result.isError, 'fixture_sender_call_failed')
      const receipt = decoded(reply)
      assert(receipt.publication === 'durable' && receipt.sender === policy.peer_id && receipt.to === to
        && receipt.admission === 'unobserved' && receipt.reply === 'unobserved', 'fixture_sender_receipt')
      const stored = await manager.streams.getMessage(stream, { seq: receipt.sequence })
      const envelope = JSON.parse(new TextDecoder().decode(stored.data))
      assert(stored.subject === `${namespace.A2A_SUBJECT_PREFIX}agent.${to}.inbox`, 'fixture_sender_subject')
      assert(envelope.id === receipt.id && envelope.from === policy.peer_id && envelope.to === to && envelope.type === type
        && await verifyEnvelope(envelope, verifyKey, 'ed25519'), 'fixture_sender_signed_identity')
      if (to === 'agent-1' && type === 'request') {
        const body = JSON.parse(envelope.body)
        assert(body.schema === 'codex.session.input.v1' && body.mode === 'auto' && body.cwd_ref === 'cwd-' + 'a'.repeat(32)
          && body.event_id === input.operation_id && !('sandbox' in body) && !('approval_policy' in body), 'fixture_sender_request_route')
      } else assert(envelope.body === input.message, 'fixture_sender_full_body')
      const replay = await call('tools/call', { name: 'a2a_send', arguments: input })
      assert(decoded(replay).error === 'tunnel_send_operation_consumed', 'fixture_sender_replay')
      envelopeIds.push(envelope.id)
    }
    for (const change of [{ to: 'foreign' }, { to: 'operator-*' }, { to: 'topic:ops' }, { actor: 'operator' }, { confirmed: true },
      { operation_id: 'A1BCDEF0-1234-4ABC-9DEF-0123456789AB' }]) {
      const reply = await call('tools/call', { name: 'a2a_send', arguments: {
        to: 'agent-1', type: 'msg', message: 'Fixture status check.', operation_id: randomUUID(), ...change } })
      assert(reply.error || reply.result?.isError, 'fixture_sender_boundary_failed')
    }
    assert(await fixtureInboxPublications(manager, stream, namespace.A2A_SUBJECT_PREFIX) - before === 8, 'fixture_sender_duplicate_publication')
    const capacityPublications = await checkDedicatedTransport(redis, manager, stream, policy, profile, call, publishAndApply, serviceProbe, sourceProof)
    const cancelledId = randomUUID()
    await cancellationProbe({ to: 'agent-1', type: 'msg', message: 'Fixture cancellation check.', operation_id: cancelledId })
    const cancelledKey = `alloyium:mcp:tunnel:dev:send-operation:${policy.peer_id}:${cancelledId}`
    assert(JSON.parse(await redis.get(cancelledKey) ?? '{}').state === 'pending', 'fixture_sender_cancel_fence')
    assert(await fixtureInboxPublications(manager, stream, namespace.A2A_SUBJECT_PREFIX) - before === 8 + capacityPublications, 'fixture_sender_cancel_published')
    const cancelReplay = await call('tools/call', { name: 'a2a_send', arguments: {
      to: 'agent-1', type: 'msg', message: 'Fixture cancellation check.', operation_id: cancelledId } })
    assert(decoded(cancelReplay).error === 'tunnel_send_operation_consumed', 'fixture_sender_cancel_replayed')
    const key = `${namespace.A2A_PRESENCE_KEY_PREFIX}claude-host-shim-nodeb-1`
    await redis.del(key)
    const offline = await call('tools/call', { name: 'a2a_send', arguments: {
      to: 'claude-host-shim-nodeb-1', type: 'msg', message: 'Fixture status check.', operation_id: randomUUID() } })
    assert(decoded(offline).error === 'tunnel_recipient_unavailable', 'fixture_sender_offline_not_refused')
    console.log(JSON.stringify({ actual_sender_entrypoint: true, rust_stdio_sends: 8, signed_peer_identity: policy.peer_id,
      exact_recipients: [...COMPANION_INITIAL_SEND_RECIPIENTS], envelope_ids: envelopeIds, duplicate_publications: 0,
      foreign_wildcard_topic_identity_denied: true, uuid_alias_denied: true,
      rust_stdio_cancelled_while_signing: true, publications_after_cancel: 0, pending_cancel_fence: true,
      offline_peer_refused: true, admission: 'unobserved' }))
  } finally {
    await nc.close()
    Object.assign(policy, prior)
    if (priorTransport === undefined) delete profile.core.transport_limits
    else profile.core.transport_limits = priorTransport
    await publishAndApply()
  }
}
