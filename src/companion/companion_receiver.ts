import { createPrivateKey, createPublicKey } from 'node:crypto'
import { A2AChannel, type A2AChannelOpts } from '../transport/a2a-channel.ts'
import type { A2AInboxStore } from '../transport/a2a_inbox_store.ts'
import type { CompanionCoreReader } from './companion_core_runtime_config.ts'
import { readTunnelSecretFile } from './tunnel_secret_file.ts'
import { sha256 } from './tunnel_policy.ts'

/** One owning receiver lives with the Docker core, independently of MCP connections. */
export async function startCompanionReceiver(reader: CompanionCoreReader, inbox: A2AInboxStore,
  options: Partial<A2AChannelOpts>): Promise<A2AChannel> {
  const settings = await reader.read(), policy = (await reader.policy()).value, config = settings.receiver
  if (!config) throw new Error('companion_receiver_configuration_required')
  const encoded = (await readTunnelSecretFile(config.signing_key_file)).trim(), seed = Buffer.from(encoded, 'base64')
  if (seed.length !== 32 || seed.toString('base64') !== encoded) throw new Error('companion_receiver_key_invalid')
  const key = createPrivateKey({ key: Buffer.concat([Buffer.from('302e020100300506032b657004220420', 'hex'), seed]), format: 'der', type: 'pkcs8' })
  const publicSha = sha256(createPublicKey(key).export({ format: 'der', type: 'spki' }).subarray(-32))
  if (publicSha !== policy.public_key_sha256.replaceAll(':', '')) throw new Error('companion_receiver_key_binding')
  let receiver: A2AChannel
  const authorize = async () => {
    const current = await reader.read(), live = (await reader.policy()).value
    if (!live.enabled || current.receiver?.signing_key_file !== config.signing_key_file
      || live.public_key_sha256.replaceAll(':', '') !== publicSha) throw new Error('companion_receiver_authority_unavailable')
    receiver.setVerificationKeyCacheTtl(current.receiver.key_cache_ttl_sec)
    receiver.setInboundRetryBackoff(current.receiver.nak_backoff_ms)
  }
  receiver = new A2AChannel(async () => { throw new Error('companion_receiver_uses_events') }, {
    ...options, enabled: true, agentId: reader.peerId, toolOnly: false, sigAlg: 'ed25519', devNoAuth: false,
    allowSignedDirectSelfMessages: true,
    externalSign: undefined, signingKeyPath: config.signing_key_file, signingSeed: new Uint8Array(seed),
    inboxStore: inbox, inboxInjectPaused: true, keyCacheTtlS: config.key_cache_ttl_sec, beforeDirectReceive: authorize,
    inboxMaxDeliver: config.max_deliver, inboxNakBackoffMs: config.nak_backoff_ms,
    readPublicVerificationTimeoutMs: async () => (await reader.policy()).value.limits.call_timeout_ms,
  })
  seed.fill(0)
  try {
    await receiver.start()
    if (!receiver.isStarted()) throw new Error('companion_receiver_start_failed')
    return receiver
  } catch (error) { await receiver.stop(); throw error }
}
