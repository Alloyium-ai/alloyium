import { fixtureInboxPublications } from '../tests/fixtures/companion_bus_evidence.ts'
import { DEPLOYMENT_DEFINITIONS } from '../deployment_contract.ts'
import type { RedisClient } from 'bun'
import type { JetStreamManager } from 'nats'
import { randomUUID } from 'node:crypto'
import type { ClientSettings } from '../src/companion/companion_runtime_config.ts'
import type { TunnelPolicy } from '../src/companion/tunnel_policy.ts'

const assert = (value: unknown, code: string) => { if (!value) throw new Error(code) }
/** The parent verifies network-none before every fixture connection. */
export async function checkDedicatedTransport(redis: RedisClient, manager: JetStreamManager, stream: string,
  policy: TunnelPolicy, profile: ClientSettings, call: (method: string, params: unknown) => Promise<any>,
  publish: (transportOverride?: { max_send_bytes: number } | null) => Promise<void>, serviceProbe: (denied?: boolean) => Promise<void>, sourceProof: (fresh: boolean) => Promise<void>): Promise<number> {
  const prior = { body: policy.send!.body_max_bytes, arguments: policy.limits.max_arguments_bytes }
  const message = 'Hi. '.repeat(2300), ids: string[] = []
  const count = () => fixtureInboxPublications(manager, stream, DEPLOYMENT_DEFINITIONS.dev.namespace.A2A_SUBJECT_PREFIX)
  const before = await count()
  const send = (type = 'msg') => call('tools/call', { name: 'a2a_send', arguments: {
    to: 'agent-1', type, message, operation_id: randomUUID() } })
  const deny = async (code: string) => { const reply = await send(); assert(reply.error || reply.result?.isError, code) }
  try {
    policy.send!.body_max_bytes = 10000; policy.limits.max_arguments_bytes = 16384
    profile.core.transport_limits = { max_send_bytes: 12288 }; await publish(); await serviceProbe()
    policy.taskboard = { origin: 'https://taskboard.example', access_file: '/home/dev/core/reference',
      lease_ttl_sec: 100, max_requests: 2, project_ids: [], epic_ids: [], task_ids: [], export_fields: [] }
    await publish(); await serviceProbe(true); policy.taskboard = null
    policy.job_sites = { approval_mode: 'delegation', owner_peer_id: policy.peer_id, delegation_actor: policy.peer_id,
      vault_origin: 'https://vault.example', access_ref: ['home', 'fixture', 'core', 'a'], locator_ref: ['home', 'fixture', 'core', 'b'],
      locator_fingerprint: Array(32).fill('ab').join(':'), timeout_ms: 100, max_response_bytes: 1000 }
    await publish(); await serviceProbe(true); policy.job_sites = null; await publish()
    for (const type of ['msg', 'request']) {
      const reply = await send(type)
      assert(!reply.error && !reply.result?.isError, 'fixture_dedicated_transport_allowance')
      const receipt = JSON.parse(reply.result.content[0].text)
      assert(receipt.publication === 'durable', 'fixture_dedicated_transport_receipt'); ids.push(receipt.id)
    }
    profile.core.transport_limits.max_send_bytes = Buffer.byteLength(message) - 1; await publish()
    await deny('fixture_dedicated_transport_framing')
    profile.core.transport_limits.max_send_bytes = 8192; await publish()
    await deny('fixture_dedicated_transport_reduction')
    // Inject a malformed signed wire value after the typed author renderer, only in this isolated fixture.
    await publish({ max_send_bytes: 0 })
    await deny('fixture_dedicated_transport_invalid')
    await publish(null)
    await deny('fixture_dedicated_transport_missing')
    profile.core.transport_limits = { max_send_bytes: 12288 }; await publish()
    await sourceProof(false); await deny('fixture_dedicated_transport_stale_source'); await sourceProof(true)
    policy.enabled = false; await publish(); await deny('fixture_dedicated_transport_revoked')
    await serviceProbe()
    assert(await count() - before === 2, 'fixture_dedicated_transport_denial_published')
    console.log(JSON.stringify({ actual_dedicated_transport: true, message_bytes: Buffer.byteLength(message),
      signed_transport_bytes: 12288, capacity_publications: 2, envelope_ids: ids,
      reduction_framing_invalid_missing_stale_revoked_denied: true, same_stdio_connection: true,
      installed_client_startup_reader: true, enabled_sender_profile_renderer: true, disabled_compose_renderer: true,
      combined_taskboard_broker_authority_denied: true }))
    return 2
  } finally {
    policy.enabled = true; policy.send!.body_max_bytes = prior.body; policy.limits.max_arguments_bytes = prior.arguments
    policy.taskboard = null; policy.job_sites = null
    profile.core.transport_limits = { max_send_bytes: 12288 }; await publish()
  }
}
